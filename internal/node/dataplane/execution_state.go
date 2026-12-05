package dataplane

import (
	"sync/atomic"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

const allowIndexThreshold = 16

// planHolder publishes a plan and its derived service/rule indexes together.
// Indexes never enter the signed/persisted model.
type planHolder struct {
	current atomic.Pointer[executionState]
}

type compiledInbound struct {
	service       *model.InboundService
	hasL7         bool
	allowBySource map[spiffeid.ID][]model.InboundAllow
}

type executionState struct {
	source            *model.Plan
	plan              *model.Plan
	inbound           map[model.ServiceRef]*compiledInbound
	outbound          map[model.ServiceRef]*model.OutboundService
	outboundEndpoints map[model.ServiceRef]map[endpointKey]model.Endpoint
}

func (s *executionState) fresh(now time.Time) bool {
	return s != nil && s.plan != nil && now.Before(s.plan.NotAfter)
}

func (s *executionState) inboundEntry(ref model.ServiceRef) *compiledInbound {
	if s == nil {
		return nil
	}
	return s.inbound[ref]
}

func (s *executionState) outboundEntry(ref model.ServiceRef) *model.OutboundService {
	if s == nil {
		return nil
	}
	return s.outbound[ref]
}

func (s *executionState) outboundEndpoint(ref model.ServiceRef, key endpointKey) (model.Endpoint, bool) {
	if s == nil {
		return model.Endpoint{}, false
	}
	ep, ok := s.outboundEndpoints[ref][key]
	return ep, ok
}

func compileInboundEntry(in *model.InboundService) *compiledInbound {
	ci := &compiledInbound{service: in, hasL7: in.RequiresL7 || in.Port.RequiresL7}
	for _, rule := range in.Allow {
		if rule.L7 != nil || rule.GRPC != nil {
			ci.hasL7 = true
			break
		}
	}
	if len(in.Allow) >= allowIndexThreshold {
		ci.allowBySource = make(map[spiffeid.ID][]model.InboundAllow)
		for _, rule := range in.Allow {
			ci.allowBySource[rule.Source] = append(ci.allowBySource[rule.Source], rule)
		}
	}
	return ci
}

func (h *planHolder) Store(source, p *model.Plan) {
	if p == nil {
		h.current.Store(nil)
		return
	}
	next := &executionState{source: source, plan: p}
	if len(p.Inbound) > 0 {
		next.inbound = make(map[model.ServiceRef]*compiledInbound, len(p.Inbound))
		for i := range p.Inbound {
			in := &p.Inbound[i]
			ref := model.ServiceRef{Service: in.Service, Port: in.Port.Name}
			if next.inbound[ref] == nil {
				next.inbound[ref] = compileInboundEntry(in)
			}
		}
	}
	if len(p.Outbound) > 0 {
		next.outbound = make(map[model.ServiceRef]*model.OutboundService, len(p.Outbound)*2)
		next.outboundEndpoints = make(map[model.ServiceRef]map[endpointKey]model.Endpoint, len(p.Outbound)*2)
		for i := range p.Outbound {
			out := &p.Outbound[i]
			idx := make(map[endpointKey]model.Endpoint, len(out.Endpoints))
			for _, ep := range out.Endpoints {
				idx[keyOf(ep)] = ep
			}
			effectiveTenant := out.Tenant
			if effectiveTenant == "" {
				effectiveTenant = p.Tenant
			}
			explicitRef := model.ServiceRef{Tenant: effectiveTenant, Service: out.Service, Port: out.Port.Name}
			if next.outbound[explicitRef] == nil {
				next.outbound[explicitRef] = out
				next.outboundEndpoints[explicitRef] = idx
			}
			// Local-tenant outbound services can also be referenced with empty Tenant.
			if effectiveTenant == p.Tenant {
				localRef := model.ServiceRef{Service: out.Service, Port: out.Port.Name}
				if next.outbound[localRef] == nil {
					next.outbound[localRef] = out
					next.outboundEndpoints[localRef] = idx
				}
			}
		}
	}
	h.current.Store(next)
}

func (h *planHolder) Load() *model.Plan {
	if next := h.current.Load(); next != nil {
		return next.plan
	}
	return nil
}

func (r *Runtime) state() *executionState {
	return r.plan.current.Load()
}

// lookupCompiledInbound returns the compiled entry and handled=true whenever p
// is nil or matches the currently published executionState. A (nil, true) result
// indicates an authoritative negative lookup so callers never fall back to O(N)
// slice scans.
func (r *Runtime) lookupCompiledInbound(p *model.Plan, ref model.ServiceRef) (*compiledInbound, bool) {
	if p == nil {
		return nil, true
	}
	if state := r.plan.current.Load(); state != nil && state.plan == p {
		return state.inbound[ref], true
	}
	return nil, false
}

func (r *Runtime) Inbound(p *model.Plan, ref model.ServiceRef) *model.InboundService {
	if ci, handled := r.lookupCompiledInbound(p, ref); handled {
		if ci == nil {
			return nil
		}
		return ci.service
	}
	// A concurrent publication may supply another immutable plan. Never combine
	// that plan with indexes from a different publication.
	return Inbound(p, ref)
}

func (r *Runtime) Outbound(p *model.Plan, ref model.ServiceRef) *model.OutboundService {
	return r.outbound(p, ref)
}

func (r *Runtime) outbound(p *model.Plan, ref model.ServiceRef) *model.OutboundService {
	if p == nil {
		return nil
	}
	if state := r.plan.current.Load(); state != nil && state.plan == p {
		return state.outbound[ref]
	}
	for i := range p.Outbound {
		out := &p.Outbound[i]
		effectiveTenant := out.Tenant
		if effectiveTenant == "" {
			effectiveTenant = p.Tenant
		}
		targetTenant := ref.Tenant
		if targetTenant == "" {
			targetTenant = p.Tenant
		}
		if effectiveTenant == targetTenant && out.Service == ref.Service && out.Port.Name == ref.Port {
			return out
		}
	}
	return nil
}
