package dataplane

import (
	"sync/atomic"

	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

const (
	serviceIndexThreshold = 16
	allowIndexThreshold   = 16
)

// planHolder publishes a plan and its derived service/rule indexes together.
// Small plans retain slice lookup. Indexes never enter the signed/persisted model.
type planHolder struct {
	current atomic.Pointer[executionState]
}

type compiledInbound struct {
	service       *model.InboundService
	hasL7         bool
	allowBySource map[spiffeid.ID][]model.InboundAllow
}

type executionState struct {
	plan     *model.Plan
	inbound  map[ServiceRef]*compiledInbound
	outbound map[ServiceRef]*model.OutboundService
}

func compileInboundEntry(in *model.InboundService) *compiledInbound {
	ci := &compiledInbound{service: in, hasL7: in.RequiresL7}
	for _, rule := range in.Allow {
		if rule.L7 != nil {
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

func (h *planHolder) Store(p *model.Plan) {
	if p == nil {
		h.current.Store(nil)
		return
	}
	next := &executionState{plan: p}
	if len(p.Inbound) > 0 {
		next.inbound = make(map[ServiceRef]*compiledInbound, len(p.Inbound))
		for i := range p.Inbound {
			in := &p.Inbound[i]
			ref := ServiceRef{Service: in.Service, Port: in.Port.Name}
			if next.inbound[ref] == nil {
				next.inbound[ref] = compileInboundEntry(in)
			}
		}
	}
	if len(p.Outbound) >= serviceIndexThreshold {
		next.outbound = make(map[ServiceRef]*model.OutboundService, len(p.Outbound))
		for i := range p.Outbound {
			out := &p.Outbound[i]
			ref := ServiceRef{Service: out.Service, Port: out.Port.Name}
			if next.outbound[ref] == nil {
				next.outbound[ref] = out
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

func (r *Runtime) compiledInbound(p *model.Plan, ref ServiceRef) *compiledInbound {
	if p == nil {
		return nil
	}
	if state := r.plan.current.Load(); state != nil && state.plan == p {
		return state.inbound[ref]
	}
	return nil
}

func (r *Runtime) Inbound(p *model.Plan, ref ServiceRef) *model.InboundService {
	if ci := r.compiledInbound(p, ref); ci != nil {
		return ci.service
	}
	// A host projection or concurrent publication may supply another immutable
	// plan. Never combine that plan with indexes from a different publication.
	return Inbound(p, ref)
}

func (r *Runtime) Outbound(p *model.Plan, ref ServiceRef) *model.OutboundService {
	return r.outbound(p, ref)
}

func (r *Runtime) outbound(p *model.Plan, ref ServiceRef) *model.OutboundService {
	if p == nil {
		return nil
	}
	if len(p.Outbound) >= serviceIndexThreshold {
		if state := r.plan.current.Load(); state != nil && state.plan == p {
			return state.outbound[ref]
		}
	}
	for i := range p.Outbound {
		out := &p.Outbound[i]
		if out.Service == ref.Service && out.Port.Name == ref.Port {
			return out
		}
	}
	return nil
}
