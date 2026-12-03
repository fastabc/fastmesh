package controller

import (
	"context"
	"sort"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/catalog"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// ExplainRequest asks the control plane why a source workload can or cannot
// reach a target service/port (and optional HTTP/gRPC method+path).
type ExplainRequest struct {
	Tenant  string
	Source  spiffeid.ID
	Service string
	Port    string
	Method  string
	Path    string
}

// AccessExplanation reports a structured control-plane diagnosis without
// leaking catalog topology to untrusted data-plane clients.
type AccessExplanation struct {
	Allowed          bool
	Reason           string
	ServiceExists    bool
	PortExists       bool
	HasAccessRule    bool
	L7Matched        bool
	BindOwners       []spiffeid.ID
	HealthyEndpoints int
	TotalEndpoints   int
}

// ExplainAccess inspects the tenant's catalog and active endpoints to report
// whether req is authorized and routable, or the first missing prerequisite.
func (c *Controller) ExplainAccess(ctx context.Context, req ExplainRequest) (AccessExplanation, error) {
	tenant := req.Tenant
	if tenant == "" {
		tenant = model.DefaultTenant
	}
	if !model.ExactName(tenant) || !model.ExactName(req.Service) || req.Source.IsZero() {
		return AccessExplanation{}, model.ErrInvalid
	}
	ranges := catalog.Ranges(tenant)
	view := store.View{Objects: make(map[store.Range][]store.Object, len(ranges))}
	for _, r := range ranges {
		objs, err := c.objects.ListObjects(ctx, r.Tenant, r.Kind)
		if err != nil {
			return AccessExplanation{}, err
		}
		view.Objects[r] = objs
	}
	cat, err := catalog.Decode(view, tenant)
	if err != nil {
		return AccessExplanation{}, err
	}

	out := AccessExplanation{}
	compiledSvc, ok := cat.Services[req.Service]
	if !ok {
		out.Reason = "service_not_found"
		return out, nil
	}
	out.ServiceExists = true

	portName := req.Port
	if portName == "" && len(compiledSvc.Spec.Ports) == 1 {
		portName = compiledSvc.Spec.Ports[0].Name
	}
	port, portOK := compiledSvc.Spec.Port(portName)
	if !portOK {
		out.Reason = "port_not_found"
		return out, nil
	}
	out.PortExists = true

	// Collect authorized bind owners for this service.
	ownerSet := map[spiffeid.ID]struct{}{}
	for _, g := range cat.Grants {
		if g.Tenant != tenant || g.Service != req.Service {
			continue
		}
		for _, id := range principalMembers(cat, g.Workload) {
			ownerSet[id] = struct{}{}
		}
	}
	for id := range ownerSet {
		out.BindOwners = append(out.BindOwners, id)
	}
	sort.Slice(out.BindOwners, func(i, j int) bool { return out.BindOwners[i].String() < out.BindOwners[j].String() })

	// Count total and healthy endpoints on this port owned by authorized binders.
	now := time.Now()
	for _, ep := range compiledSvc.Endpoints {
		if ep.Port != port.Name {
			continue
		}
		out.TotalEndpoints++
		if ep.Serving && now.Before(ep.LeaseExpiresAt) {
			if _, bound := ownerSet[ep.Owner]; bound {
				out.HealthyEndpoints++
			}
		}
	}

	// Evaluate ServiceAccess rules matching (service, port, source).
	hasL7Check := req.Method != "" || req.Path != ""
	for _, rule := range cat.Access {
		if rule.Tenant != tenant || rule.Service != req.Service {
			continue
		}
		if rule.Port != "" && rule.Port != port.Name {
			continue
		}
		if !principalContains(cat, rule.Source, req.Source) {
			continue
		}
		out.HasAccessRule = true
		if rule.L7 == nil {
			out.L7Matched = true
			break
		}
		if !hasL7Check || rule.L7.Matches(req.Method, req.Path) {
			out.L7Matched = true
			break
		}
	}

	switch {
	case !out.HasAccessRule:
		out.Reason = "missing_service_access"
	case !out.L7Matched:
		out.Reason = "l7_rule_mismatch"
	case len(out.BindOwners) == 0:
		out.Reason = "missing_bind_grant"
	case out.HealthyEndpoints == 0:
		out.Reason = "no_healthy_endpoints"
	default:
		out.Allowed = true
		out.Reason = "allowed"
	}
	return out, nil
}

func principalMembers(cat catalog.Catalog, p model.Principal) []spiffeid.ID {
	if !p.ID.IsZero() {
		return []spiffeid.ID{p.ID}
	}
	return cat.Groups[p.Group].Members
}

func principalContains(cat catalog.Catalog, p model.Principal, target spiffeid.ID) bool {
	for _, id := range principalMembers(cat, p) {
		if id == target {
			return true
		}
	}
	return false
}
