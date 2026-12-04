package compiler

import (
	"slices"
	"strings"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// ExplainQuery describes a single access evaluation query against a decoded
// tenant state.
type ExplainQuery struct {
	Tenant      string
	Source      spiffeid.ID
	Service     string
	Port        string
	Method      string
	Path        string
	GRPCService string
	GRPCMethod  string
	Now         time.Time
}

// ExplainResult reports the structured authorization and endpoint readiness
// outcome computed with the exact same predicates as CompileWithDeadlines.
type ExplainResult struct {
	Allowed          bool
	Audited          bool
	DeniedByPolicy   bool
	Reason           string
	ServiceExists    bool
	PortExists       bool
	HasAccessRule    bool
	L7Matched        bool
	BindOwners       []spiffeid.ID
	HealthyEndpoints int
	TotalEndpoints   int
}

func isEndpointActive(e model.Endpoint, tenant, service, port string, ownerSet map[spiffeid.ID]struct{}, now time.Time) bool {
	if e.Tenant != tenant || e.Service != service || e.Port != port || !e.Serving || !now.Before(e.LeaseExpiresAt) {
		return false
	}
	_, ok := ownerSet[e.Owner]
	return ok
}

// Explain evaluates whether q is authorized and routable in c using the same
// owner, access-rule, and active-endpoint predicates as CompileWithDeadlines.
func (c State) Explain(q ExplainQuery) ExplainResult {
	var out ExplainResult
	compiledSvc, ok := c.Services[q.Service]
	if !ok {
		out.Reason = "service_not_found"
		return out
	}
	out.ServiceExists = true

	portName := q.Port
	if portName == "" && len(compiledSvc.Spec.Ports) == 1 {
		portName = compiledSvc.Spec.Ports[0].Name
	}
	port, portOK := compiledSvc.Spec.Port(portName)
	if !portOK {
		out.Reason = "port_not_found"
		return out
	}
	out.PortExists = true

	owners, ownerSet := c.ownersFor(q.Tenant, q.Service)
	if len(owners) > 0 {
		out.BindOwners = append([]spiffeid.ID(nil), owners...)
	}

	now := q.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	for _, ep := range compiledSvc.Endpoints {
		if ep.Port != port.Name {
			continue
		}
		out.TotalEndpoints++
		if isEndpointActive(ep, q.Tenant, q.Service, port.Name, ownerSet, now) {
			out.HealthyEndpoints++
		}
	}

	hasHTTPCheck := q.Method != "" || q.Path != ""
	hasGRPCCheck := q.GRPCService != "" || q.GRPCMethod != ""
	grpcFullMethod := ""
	if q.GRPCService != "" && q.GRPCMethod != "" {
		grpcFullMethod = "/" + q.GRPCService + "/" + q.GRPCMethod
	} else if q.GRPCService == "" && strings.HasPrefix(q.GRPCMethod, "/") {
		grpcFullMethod = q.GRPCMethod
	}

	matchRule := func(rule model.AuthorizationPolicy, action model.PolicyAction) bool {
		isL4 := rule.L7 == nil && rule.GRPC == nil
		if isL4 {
			return true
		}
		switch {
		case hasGRPCCheck:
			if rule.GRPC != nil {
				if grpcFullMethod != "" {
					return rule.GRPC.Matches(grpcFullMethod)
				}
				if q.GRPCService != "" && q.GRPCMethod == "" {
					return rule.GRPC.Method == "" && len(rule.GRPC.Methods) == 0 && (rule.GRPC.Service == "" || rule.GRPC.Service == q.GRPCService)
				}
				return false
			}
			if rule.L7 != nil && grpcFullMethod != "" {
				return rule.L7.Matches("POST", grpcFullMethod)
			}
			return false
		case hasHTTPCheck:
			if rule.GRPC != nil {
				if port.Protocol == model.ProtocolGRPC && (q.Method == "" || q.Method == "POST") && q.Path != "" {
					return rule.GRPC.Matches(q.Path)
				}
				return false
			}
			return rule.L7 != nil && rule.L7.Matches(q.Method, q.Path)
		default:
			// L4 query without L7/gRPC request details.
			switch action {
			case model.ActionDeny:
				// Fail-closed L7/gRPC DENY on TCP ports; deferred on HTTP/gRPC ports.
				return port.Protocol == model.ProtocolTCP
			case model.ActionAllow:
				return port.Protocol != model.ProtocolTCP
			default:
				return false
			}
		}
	}

	allowMatched := false
	denyMatched := false
	audited := false
	for _, rule := range c.accessRulesFor(q.Tenant, q.Service) {
		if rule.Port != "" && rule.Port != port.Name {
			continue
		}
		if !slices.Contains(c.members(rule.Source), q.Source) {
			continue
		}
		action := rule.Action.Effective()
		if action == model.ActionAllow {
			out.HasAccessRule = true
		}
		if !matchRule(rule, action) {
			continue
		}
		switch action {
		case model.ActionAllow:
			allowMatched = true
		case model.ActionDeny:
			denyMatched = true
		case model.ActionAudit:
			audited = true
		}
	}

	out.Audited = audited
	out.DeniedByPolicy = denyMatched
	out.L7Matched = allowMatched

	switch {
	case denyMatched:
		out.Reason = "denied_by_policy"
	case !out.HasAccessRule:
		out.Reason = "missing_authorization_policy"
	case !out.L7Matched:
		out.Reason = "l7_rule_mismatch"
	case len(out.BindOwners) == 0:
		out.Reason = "missing_bind_policy"
	case out.HealthyEndpoints == 0:
		out.Reason = "no_healthy_endpoints"
	default:
		out.Allowed = true
		out.Reason = "allowed"
	}
	return out
}
