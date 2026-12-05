package dataplane

import (
	"context"
	"log/slog"
	"net/netip"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// Observer callbacks run synchronously after releasing internal locks. They
// may inspect Status and must return promptly; implementations must be safe
// for concurrent control, dial and listener callbacks.
type Observer interface {
	PlanApplied(rev int64, notAfter time.Time, topologyChanged bool)
	ConnDenied(dir model.Direction, svc model.ServiceRef, peer spiffeid.ID, reason string)
	ConnRevoked(dir model.Direction, svc model.ServiceRef, peer spiffeid.ID)
	DialFailed(svc model.ServiceRef, endpoint netip.AddrPort, err error)
	ControlContact(addr string, err error)
}

// AuditObserver is an optional extension interface that an Observer may
// implement to receive callbacks whenever an AUDIT AuthorizationPolicy matches.
type AuditObserver interface {
	PolicyAudited(dir model.Direction, svc model.ServiceRef, peer spiffeid.ID, allowed bool, detail string)
}

// TrafficEvent captures per-request or per-connection data-plane telemetry
// emitted after internal runtime locks are released.
type TrafficEvent struct {
	Direction     model.Direction
	Protocol      string // "tcp" | "http" | "grpc"
	Service       model.ServiceRef
	EndpointID    string
	HeaderRoute   string
	Attempts      int
	Duration      time.Duration
	Err           error
	RateLimited   bool
	Ejected       bool
	ViaRelay      bool
	FaultInjected bool
}

// TrafficObserver receives per-request/connection data-plane telemetry events.
// Implementations must be concurrency safe and non-blocking.
type TrafficObserver interface {
	ObserveTraffic(ctx context.Context, ev TrafficEvent)
}

func (r *Runtime) Applied(p *model.Plan) {
	observer := r.Observer()
	if p == nil || observer == nil {
		return
	}
	r.mu.Lock()
	changed := r.observedHash != p.TopologyHash
	r.observedHash = p.TopologyHash
	r.mu.Unlock()
	observer.PlanApplied(p.InputRevision, p.NotAfter, changed)
}

func (r *Runtime) denied(c *Conn) {
	if observer := r.Observer(); observer != nil {
		dir := model.DirectionInbound
		if c.outbound {
			dir = model.DirectionOutbound
		}
		observer.ConnDenied(dir, c.ref, c.peer, model.ErrDenied.Error())
	}
}

// RecordAudit notifies an optional AuditObserver and writes a structured audit
// log entry when an AUDIT AuthorizationPolicy matches. Must be called without
// holding internal runtime locks.
func (r *Runtime) RecordAudit(dir model.Direction, ref model.ServiceRef, peer spiffeid.ID, allowed bool, detail string) {
	if obs, ok := r.Observer().(AuditObserver); ok {
		obs.PolicyAudited(dir, ref, peer, allowed, detail)
	}
	slog.Info("fastmesh: policy audited",
		"direction", dir,
		"service", ref.Service,
		"port", ref.Port,
		"peer", peer.String(),
		"allowed", allowed,
		"detail", detail,
	)
}

// RecordTraffic dispatches ev to the configured TrafficObserver (or to the
// configured Observer if it implements TrafficObserver). Must be called without
// holding internal runtime locks.
func (r *Runtime) RecordTraffic(ctx context.Context, ev TrafficEvent) {
	if obs := r.TrafficObserver(); obs != nil {
		obs.ObserveTraffic(ctx, ev)
		return
	}
	if obs, ok := r.Observer().(TrafficObserver); ok {
		obs.ObserveTraffic(ctx, ev)
	}
}
