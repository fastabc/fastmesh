package node

import (
	"context"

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
	return []grpc.DialOption{grpc.WithTransportCredentials(credentials.NewTLS(cfg)), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(model.MaxPlanEnvelopeBytes))}, nil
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
