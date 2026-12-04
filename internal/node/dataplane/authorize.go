package dataplane

import (
	"net/http"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// AuthzDecision is the outcome of evaluating inbound ALLOW / AUDIT / DENY rules.
type AuthzDecision struct {
	Allowed bool
	Audited bool
}

type authzMode uint8

const (
	authzModeL4 authzMode = iota
	authzModeHTTP
	authzModeGRPC
)

func Fresh(p *model.Plan) bool {
	if p == nil {
		return false
	}
	return time.Now().Before(p.NotAfter)
}

func Inbound(p *model.Plan, ref model.ServiceRef) *model.InboundService {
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

func AllowedInbound(p *model.Plan, ref model.ServiceRef, peer spiffeid.ID, httpMode bool, request *http.Request) bool {
	if request == nil {
		return evaluateInbound(Inbound(p, ref), peer, httpMode, authzModeL4, "", "").Allowed
	}
	return evaluateInbound(Inbound(p, ref), peer, httpMode, authzModeHTTP, request.Method, request.URL.Path).Allowed
}

func (r *Runtime) AllowedInbound(p *model.Plan, ref model.ServiceRef, peer spiffeid.ID, httpMode bool, request *http.Request) bool {
	return r.AuthorizeInbound(p, ref, peer, httpMode, request).Allowed
}

// AuthorizeInbound evaluates inbound authorization for an optional HTTP request
// (or L4 handshake when request == nil), returning both allow and audit flags.
func (r *Runtime) AuthorizeInbound(p *model.Plan, ref model.ServiceRef, peer spiffeid.ID, httpMode bool, request *http.Request) AuthzDecision {
	if request == nil {
		return r.authorize(p, ref, peer, httpMode, authzModeL4, "", "")
	}
	return r.authorize(p, ref, peer, httpMode, authzModeHTTP, request.Method, request.URL.Path)
}

// AuthorizeHTTP evaluates inbound authorization for an HTTP request.
func (r *Runtime) AuthorizeHTTP(p *model.Plan, ref model.ServiceRef, peer spiffeid.ID, method, path string) AuthzDecision {
	return r.authorize(p, ref, peer, true, authzModeHTTP, method, path)
}

// AuthorizeGRPC evaluates inbound authorization for a gRPC fullMethod ("/<service>/<method>").
func (r *Runtime) AuthorizeGRPC(p *model.Plan, ref model.ServiceRef, peer spiffeid.ID, fullMethod string) AuthzDecision {
	return r.authorize(p, ref, peer, true, authzModeGRPC, "POST", fullMethod)
}

// AllowedInboundMethodPath checks inbound authorization without allocating an http.Request.
func (r *Runtime) AllowedInboundMethodPath(p *model.Plan, ref model.ServiceRef, peer spiffeid.ID, httpMode, hasRequest bool, method, path string) bool {
	mode := authzModeL4
	if hasRequest {
		mode = authzModeHTTP
	}
	return r.authorize(p, ref, peer, httpMode, mode, method, path).Allowed
}

func (r *Runtime) authorize(p *model.Plan, ref model.ServiceRef, peer spiffeid.ID, httpMode bool, mode authzMode, method, path string) AuthzDecision {
	if ci, handled := r.lookupCompiledInbound(p, ref); handled {
		return evaluateCompiledInbound(ci, peer, httpMode, mode, method, path)
	}
	return evaluateInbound(Inbound(p, ref), peer, httpMode, mode, method, path)
}

func evaluateCompiledInbound(ci *compiledInbound, peer spiffeid.ID, httpMode bool, mode authzMode, method, path string) AuthzDecision {
	if ci == nil || ci.service == nil || ((ci.service.RequiresL7 || ci.service.Port.RequiresL7) && !httpMode) {
		return AuthzDecision{}
	}
	rules := ci.service.Allow
	if ci.allowBySource != nil {
		rules = ci.allowBySource[peer]
	}
	return evaluateInboundRules(rules, peer, httpMode, mode, method, path, true)
}

func evaluateInbound(in *model.InboundService, peer spiffeid.ID, httpMode bool, mode authzMode, method, path string) AuthzDecision {
	if in == nil || ((in.RequiresL7 || in.Port.RequiresL7) && !httpMode) {
		return AuthzDecision{}
	}
	return evaluateInboundRules(in.Allow, peer, httpMode, mode, method, path, false)
}

func evaluateInboundRules(rules []model.InboundAllow, peer spiffeid.ID, httpMode bool, mode authzMode, method, path string, validated bool) AuthzDecision {
	var allowed, denied, audited bool
	for _, rule := range rules {
		if rule.Source != peer {
			continue
		}
		action := rule.Action.Effective()
		isL4 := rule.L7 == nil && rule.GRPC == nil
		var matched bool
		switch mode {
		case authzModeL4:
			if isL4 {
				matched = true
			} else {
				switch action {
				case model.ActionDeny:
					// Fail closed on raw TCP listeners so L7/gRPC DENY rules cannot be bypassed at L4.
					// On HTTP/gRPC listeners, L7-scoped DENY is enforced per request.
					matched = !httpMode
				case model.ActionAllow:
					// Allow HTTP/gRPC connection handshake so L7 rules can be evaluated per request;
					// raw TCP cannot satisfy an L7/gRPC-scoped ALLOW rule.
					matched = httpMode
				case model.ActionAudit:
					matched = false
				}
			}
		case authzModeHTTP:
			if isL4 {
				matched = true
			} else if rule.GRPC != nil {
				matched = false
			} else if rule.L7 != nil {
				if validated {
					matched = rule.L7.MatchesValidated(method, path)
				} else {
					matched = rule.L7.Matches(method, path)
				}
			}
		case authzModeGRPC:
			if isL4 {
				matched = true
			} else if rule.GRPC != nil {
				if validated {
					matched = rule.GRPC.MatchesValidated(path)
				} else {
					matched = rule.GRPC.Matches(path)
				}
			} else if rule.L7 != nil {
				if validated {
					matched = rule.L7.MatchesValidated("POST", path)
				} else {
					matched = rule.L7.Matches("POST", path)
				}
			}
		}
		if !matched {
			continue
		}
		switch action {
		case model.ActionDeny:
			denied = true
		case model.ActionAllow:
			allowed = true
		case model.ActionAudit:
			audited = true
		}
	}
	return AuthzDecision{
		Allowed: allowed && !denied,
		Audited: audited,
	}
}

func (c *Conn) allowedState(state *executionState) bool {
	if !c.outbound {
		return evaluateCompiledInbound(state.inboundEntry(c.ref), c.peer, c.httpMode, authzModeL4, "", "").Allowed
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
