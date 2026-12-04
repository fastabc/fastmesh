package node

import (
	"context"
	"maps"
	"net"
	"net/netip"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// ServiceEndpoint is a read-only snapshot of a selectable remote endpoint from
// the node's locally verified signed plan.
type ServiceEndpoint struct {
	InstanceID     string
	Owner          spiffeid.ID
	Address        netip.AddrPort
	Cell           string
	Labels         map[string]string
	Serving        bool
	Terminating    bool
	LeaseExpiresAt time.Time
}

// Endpoints returns a deterministic snapshot of currently selectable endpoints
// for ref from the local signed plan without contacting the controller.
func (n *Node) Endpoints(ref ServiceRef) []ServiceEndpoint {
	p := n.runtime.CurrentPlan()
	eps := n.runtime.SelectableEndpoints(p, ref, time.Now())
	if len(eps) == 0 {
		return nil
	}
	out := make([]ServiceEndpoint, len(eps))
	for i, e := range eps {
		out[i] = toServiceEndpoint(e)
	}
	return out
}

// WatchService returns a channel that emits the initial selectable endpoint
// snapshot for ref and subsequent updates whenever the endpoint set changes.
// The channel closes when ctx is canceled or the Node shuts down.
func (n *Node) WatchService(ctx context.Context, ref ServiceRef) <-chan []ServiceEndpoint {
	ch := make(chan []ServiceEndpoint, 1)
	go func() {
		defer close(ch)
		last := n.Endpoints(ref)
		if !sendLatestEndpoints(ctx, ch, last) {
			return
		}
		for {
			changed, closed := n.runtime.Changed()
			if closed {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-changed:
				next := n.Endpoints(ref)
				if equalServiceEndpoints(last, next) {
					continue
				}
				last = next
				if !sendLatestEndpoints(ctx, ch, next) {
					return
				}
			}
		}
	}()
	return ch
}

// DialInstance opens an authenticated mTLS connection to a specific endpoint
// instance of ref (typically selected from Endpoints or WatchService, e.g. via
// consistent hashing). All signed-plan, owner-SPIFFE-ID, and circuit-breaker
// checks remain enforced.
func (n *Node) DialInstance(ctx context.Context, ref ServiceRef, instanceID string) (net.Conn, error) {
	if instanceID == "" {
		return nil, ErrNoEndpoints
	}
	p := n.runtime.CurrentPlan()
	eps := n.runtime.SelectableEndpoints(p, ref, time.Now())
	for _, ep := range eps {
		if ep.InstanceID == instanceID {
			return n.dialEndpoint(ctx, ref, ep.Address)
		}
	}
	return nil, ErrNoEndpoints
}

func toServiceEndpoint(e model.Endpoint) ServiceEndpoint {
	return ServiceEndpoint{
		InstanceID:     e.InstanceID,
		Owner:          e.Owner,
		Address:        e.Address,
		Cell:           e.Cell,
		Labels:         maps.Clone(e.Labels),
		Serving:        e.Serving,
		Terminating:    e.Terminating,
		LeaseExpiresAt: e.LeaseExpiresAt,
	}
}

func sendLatestEndpoints(ctx context.Context, ch chan []ServiceEndpoint, snap []ServiceEndpoint) bool {
	select {
	case ch <- snap:
		return true
	default:
		select {
		case <-ch:
		default:
		}
		select {
		case ch <- snap:
			return true
		case <-ctx.Done():
			return false
		}
	}
}

func equalServiceEndpoints(a, b []ServiceEndpoint) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].InstanceID != b[i].InstanceID ||
			a[i].Owner != b[i].Owner ||
			a[i].Address != b[i].Address ||
			a[i].Cell != b[i].Cell ||
			a[i].Serving != b[i].Serving ||
			a[i].Terminating != b[i].Terminating ||
			!maps.Equal(a[i].Labels, b[i].Labels) {
			return false
		}
	}
	return true
}
