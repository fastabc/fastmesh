package dataplane

import (
	"net/http"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func Fresh(p *model.Plan) bool {
	if p == nil {
		return false
	}
	return time.Now().Before(p.NotAfter)
}

func Inbound(p *model.Plan, ref ServiceRef) *model.InboundService {
	if p != nil {
		for i := range p.Inbound {
			in := &p.Inbound[i]
			if in.Service == ref.Service && in.Port.Name == ref.Port {
				return in
			}
		}
	}
	return nil
}

func AllowedInbound(p *model.Plan, ref ServiceRef, peer spiffeid.ID, httpMode bool, request *http.Request) bool {
	if request == nil {
		return allowedInbound(Inbound(p, ref), peer, httpMode, false, "", "")
	}
	return allowedInbound(Inbound(p, ref), peer, httpMode, true, request.Method, request.URL.Path)
}

func (r *Runtime) AllowedInbound(p *model.Plan, ref ServiceRef, peer spiffeid.ID, httpMode bool, request *http.Request) bool {
	if request == nil {
		return r.AllowedInboundMethodPath(p, ref, peer, httpMode, false, "", "")
	}
	return r.AllowedInboundMethodPath(p, ref, peer, httpMode, true, request.Method, request.URL.Path)
}

// AllowedInboundMethodPath checks inbound authorization without allocating an http.Request.
func (r *Runtime) AllowedInboundMethodPath(p *model.Plan, ref ServiceRef, peer spiffeid.ID, httpMode, hasRequest bool, method, path string) bool {
	if ci, handled := r.lookupCompiledInbound(p, ref); handled {
		return allowedCompiledInbound(ci, peer, httpMode, hasRequest, method, path)
	}
	return allowedInbound(Inbound(p, ref), peer, httpMode, hasRequest, method, path)
}

func allowedCompiledInbound(ci *compiledInbound, peer spiffeid.ID, httpMode, hasRequest bool, method, path string) bool {
	if ci == nil || ci.service == nil || (ci.service.RequiresL7 && !httpMode) {
		return false
	}
	rules := ci.service.Allow
	if ci.allowBySource != nil {
		rules = ci.allowBySource[peer]
	}
	for _, rule := range rules {
		if rule.Source != peer {
			continue
		}
		if rule.L7 == nil {
			return true
		}
		if httpMode && (!hasRequest || rule.L7.MatchesValidated(method, path)) {
			return true
		}
	}
	return false
}

func allowedInbound(in *model.InboundService, peer spiffeid.ID, httpMode, hasRequest bool, method, path string) bool {
	if in == nil || (in.RequiresL7 && !httpMode) {
		return false
	}
	for _, rule := range in.Allow {
		if rule.Source != peer {
			continue
		}
		if rule.L7 == nil {
			return true
		}
		if httpMode && (!hasRequest || rule.L7.Matches(method, path)) {
			return true
		}
	}
	return false
}

func (c *Conn) allowedState(state *executionState) bool {
	if !c.outbound {
		return allowedCompiledInbound(state.inboundEntry(c.ref), c.peer, c.httpMode, false, "", "")
	}
	if out := state.outboundEntry(c.ref); out != nil {
		for _, owner := range out.Owners {
			if owner == c.peer {
				return true
			}
		}
	}
	return false
}

func (c *Conn) allowed(p *model.Plan) bool {
	if !c.outbound {
		return c.runtime.AllowedInboundMethodPath(p, c.ref, c.peer, c.httpMode, false, "", "")
	}
	if out := c.runtime.outbound(p, c.ref); out != nil {
		for _, owner := range out.Owners {
			if owner == c.peer {
				return true
			}
		}
	}
	return false
}
