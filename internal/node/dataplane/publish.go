package dataplane

import (
	"context"
	"net"
	"time"

	"github.com/fastabc/fastmesh/internal/node/breaker"
	"github.com/fastabc/fastmesh/internal/plansign"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// Publish atomically installs a verified plan into the live data plane and
// reconciles active connections and endpoint breakers.
func (r *Runtime) Publish(_ context.Context, _ *plansign.SignedEnvelope, input *model.Plan, restoreNotAfter time.Time) error {
	if input == nil || !input.InputValid() {
		return model.ErrInvalid
	}
	recipient := r.Recipient()
	if recipient.NodeID != "" && (input.NodeID != recipient.NodeID || input.Tenant != recipient.Tenant || input.WorkloadID != recipient.WorkloadID) {
		return model.ErrDenied
	}
	p := r.ExecutionPlan(input, restoreNotAfter)
	if r.x509Source != nil {
		var fedMap map[spiffeid.TrustDomain][][]byte
		if len(p.TrustBundles) > 0 {
			fedMap = make(map[spiffeid.TrustDomain][][]byte, len(p.TrustBundles))
			for _, tb := range p.TrustBundles {
				fedMap[tb.TrustDomain] = tb.Roots
			}
		}
		r.x509Source.SetFederatedBundles(fedMap)
	}
	r.mu.Lock()
	r.plan.Store(input, p)
	r.mu.Unlock()
	if err := r.Reconcile(); err != nil {
		return err
	}
	r.Applied(p)
	return nil
}

func (r *Runtime) CurrentPlan() *model.Plan {
	return r.plan.Load()
}

// Reconcile connections against the already-published tuple.
func (r *Runtime) Reconcile() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return net.ErrClosed
	}
	state := r.state()
	var p *model.Plan
	if state != nil {
		p = state.plan
	}
	circuits := map[endpointKey]*breaker.Breaker{}
	outlierConfigured := map[endpointKey]bool{}
	firstSeen := map[endpointKey]time.Time{}
	now := time.Now()
	if p != nil {
		for i := range p.Outbound {
			out := &p.Outbound[i]
			hasOutlier := out.Traffic != nil && out.Traffic.OutlierDetection != nil
			cfg := breakerConfigFor(out)
			maxPct := maxEjectionPercentFor(out)
			hasCap := maxPct > 0 && maxPct < 100
			for _, endpoint := range out.Endpoints {
				key := keyOf(endpoint)
				circuit := r.circuits[key]
				if circuit == nil {
					circuit = breaker.New(cfg)
				} else if hasOutlier {
					circuit.ConfigureWithCap(cfg, !hasCap)
				} else if r.outlierConfigured[key] {
					circuit.ConfigureWithCap(breaker.Config{}, true)
				}
				if hasOutlier {
					outlierConfigured[key] = true
				}
				circuits[key] = circuit
				if endpoint.Serving {
					if seen, ok := r.endpointFirstSeen[key]; ok {
						firstSeen[key] = seen
					} else {
						firstSeen[key] = now
					}
				}
			}
		}
	}
	r.circuits = circuits
	r.outlierConfigured = outlierConfigured
	r.endpointFirstSeen = firstSeen
	r.signalAvailability()
	var revoked []*Conn
	for c := range r.active {
		if c.ready && !c.allowedState(state) {
			revoked = append(revoked, c)
		}
	}
	r.mu.Unlock()
	for _, c := range revoked {
		_ = c.Close()
	}
	observer := r.Observer()
	for _, c := range revoked {
		if observer != nil {
			dir := model.DirectionInbound
			if c.outbound {
				dir = model.DirectionOutbound
			}
			observer.ConnRevoked(dir, c.ref, c.peer)
		}
	}
	return nil
}
