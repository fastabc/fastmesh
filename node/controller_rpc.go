package node

import (
	"context"
	"fmt"
	"net"

	endpointv1 "github.com/fastabc/fastmesh/api/endpoint/v1"
	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/model"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

func (n *Node) dialOptions(ctx context.Context) ([]grpc.DialOption, error) {
	cfg, err := spiffe.ClientTLSConfig(ctx, n.cfg.Identity, n.cfg.AllowedControllerIDs, n.cfg.TrustDomain)
	if err != nil {
		return nil, err
	}
	return []grpc.DialOption{grpc.WithTransportCredentials(credentials.NewTLS(cfg)), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(max(model.MaxPlanEnvelopeBytes, model.MaxHostConfigEnvelopeBytes)))}, nil
}

func (n *Node) currentNodeID() string {
	n.mu.Lock()
	id := n.nodeID
	n.mu.Unlock()
	return id
}

func (n *Node) controllerConns() []*grpc.ClientConn {
	n.mu.Lock()
	conns := append([]*grpc.ClientConn(nil), n.conns...)
	n.mu.Unlock()
	return conns
}

func (n *Node) controllerAddrs() []string {
	n.mu.Lock()
	addrs := append([]string(nil), n.cfg.ControllerAddrs...)
	n.mu.Unlock()
	return addrs
}

func (n *Node) sessionContext() context.Context {
	n.mu.Lock()
	ctx := n.ctx
	n.mu.Unlock()
	return ctx
}

func (n *Node) controlSession() ([]*grpc.ClientConn, context.Context, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.started || n.closed || n.ctx == nil || len(n.conns) == 0 {
		return nil, nil, fmt.Errorf("node: control channel unavailable: %w", net.ErrClosed)
	}
	conns := append([]*grpc.ClientConn(nil), n.conns...)
	return conns, n.ctx, nil
}

// ControlConn returns a read-only, lifecycle-managed grpc.ClientConnInterface
// backed by the Node's authenticated SPIFFE mTLS control-plane connections.
// Host applications can pass it to generated gRPC clients for custom services
// registered on the Controller via controller.WithGRPCRegistrars without
// modifying fastmesh.plan.v1 or gaining access to Close the shared connections.
func (n *Node) ControlConn() grpc.ClientConnInterface {
	return controlClientConn{node: n}
}

// InvokeControl performs a unary RPC against a custom gRPC service registered
// on the Controller via controller.WithGRPCRegistrars, reusing the Node's
// SPIFFE mTLS credentials, controller list, and lifecycle.
func (n *Node) InvokeControl(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	return n.ControlConn().Invoke(ctx, method, args, reply, opts...)
}

// NewControlStream opens a gRPC stream against a custom service registered on
// the Controller via controller.WithGRPCRegistrars, reusing the Node's SPIFFE
// mTLS credentials, controller list, and lifecycle.
func (n *Node) NewControlStream(ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	return n.ControlConn().NewStream(ctx, desc, method, opts...)
}

type controlClientConn struct {
	node *Node
}

func (c controlClientConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	conns, sessionCtx, err := c.node.controlSession()
	if err != nil {
		return err
	}
	callCtx, cleanup := bindSessionContext(ctx, sessionCtx)
	defer cleanup()

	var lastErr error
	for _, conn := range conns {
		lastErr = conn.Invoke(callCtx, method, args, reply, opts...)
		if lastErr == nil {
			return nil
		}
		if ctx.Err() != nil {
			return lastErr
		}
		if sessionCtx.Err() != nil {
			return fmt.Errorf("node: control channel closed: %w", net.ErrClosed)
		}
		if status.Code(lastErr) != codes.Unavailable {
			return lastErr
		}
	}
	return lastErr
}

func (c controlClientConn) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	conns, sessionCtx, err := c.node.controlSession()
	if err != nil {
		return nil, err
	}
	streamCtx, cleanup := bindSessionContext(ctx, sessionCtx)

	var lastErr error
	for _, conn := range conns {
		stream, err := conn.NewStream(streamCtx, desc, method, opts...)
		if err == nil {
			context.AfterFunc(stream.Context(), cleanup)
			return stream, nil
		}
		lastErr = err
		if ctx.Err() != nil {
			cleanup()
			return nil, lastErr
		}
		if sessionCtx.Err() != nil {
			cleanup()
			return nil, fmt.Errorf("node: control channel closed: %w", net.ErrClosed)
		}
		if status.Code(lastErr) != codes.Unavailable {
			cleanup()
			return nil, lastErr
		}
	}
	cleanup()
	return nil, lastErr
}

func bindSessionContext(ctx, sessionCtx context.Context) (context.Context, context.CancelFunc) {
	derived, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(sessionCtx, cancel)
	return derived, func() {
		stop()
		cancel()
	}
}

func (n *Node) lease(ctx context.Context, call func(context.Context, endpointv1.EndpointRegistryClient) (*endpointv1.EndpointLease, error)) (*endpointv1.EndpointLease, error) {
	var err error = ErrDenied
	for _, conn := range n.controllerConns() {
		callCtx, cancel := context.WithTimeout(ctx, n.cfg.ConnectTimeout)
		var lease *endpointv1.EndpointLease
		lease, err = call(callCtx, endpointv1.NewEndpointRegistryClient(conn))
		cancel()
		if err == nil {
			return lease, nil
		}
		switch status.Code(err) {
		case codes.FailedPrecondition, codes.PermissionDenied, codes.InvalidArgument, codes.NotFound:
			// The leader answered the write. A later follower's Unavailable
			// must not hide a lost generation or an authorization rejection.
			return nil, err
		}
	}
	return nil, err
}
