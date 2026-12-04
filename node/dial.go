package node

import (
	"context"
	"net"
	"time"

	"github.com/fastabc/fastmesh/internal/node/dataplane"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func PeerID(conn net.Conn) (spiffeid.ID, bool) { return dataplane.PeerID(conn) }

func PeerFromContext(ctx context.Context) (spiffeid.ID, bool) {
	return dataplane.PeerFromContext(ctx)
}

// CallerInfo describes the verified peer identity and service metadata for an
// inbound HTTP or gRPC request.
type CallerInfo = dataplane.CallerInfo

// CallerFromContext returns the verified caller metadata for an inbound HTTP
// or gRPC request handled by ServeHTTP, ServeGRPC, or NewGRPCServer.
func CallerFromContext(ctx context.Context) (CallerInfo, bool) {
	return dataplane.CallerFromContext(ctx)
}

// WaitService waits for a locally selectable endpoint, not remote business health.
// Start must have been called. Cancel ctx to stop waiting for a missing service.
func (n *Node) WaitService(ctx context.Context, ref ServiceRef) error {
	n.mu.Lock()
	started, closed, lifetime := n.started, n.closed, n.ctx
	n.mu.Unlock()
	if !started || closed {
		return net.ErrClosed
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(lifetime, cancel)
	defer stop()
	return n.runtime.WaitService(ctx, ref)
}

func (n *Node) Dial(ctx context.Context, service ServiceRef) (net.Conn, error) {
	return n.dialPlan(ctx, service, n.runtime.CurrentPlan())
}

func (n *Node) dialTimeout() time.Duration {
	if n.cfg.DialTimeout > 0 {
		return n.cfg.DialTimeout
	}
	return n.cfg.ConnectTimeout
}

func (n *Node) dialPlan(ctx context.Context, ref ServiceRef, plan *model.Plan) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, n.dialTimeout())
	defer cancel()
	conn, err := n.runtime.DialPlan(ctx, ref, plan)
	if Reason(err) == "denied" && n.runtime.Observer() != nil {
		n.runtime.Observer().ConnDenied(Outbound, ref, spiffeid.ID{}, err.Error())
	}
	return conn, err
}
