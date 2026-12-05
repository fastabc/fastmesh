package plancache

import (
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/internal/controller/index"
	"github.com/fastabc/fastmesh/internal/protocol/planwire"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"google.golang.org/protobuf/types/known/anypb"
)

// resource refreshes plan validity and, when a lease-only renewal advanced the
// view revision within the same effective epoch, updates endpoint lease deadlines
// without recompiling the compiler.
func resource(p projection, view *index.TenantView, crossViews []*index.TenantView, targetRev int64, typeURL string, now time.Time, validity time.Duration) (*discoveryv1.Resource, model.Plan, error) {
	plan := p.plan
	plan.NotAfter = now.Add(validity).UTC()
	if typeURL != model.PlanTypeURL {
		return nil, plan, model.ErrInvalid
	}
	topology := p.topology
	if view != nil && targetRev != plan.InputRevision {
		plan.InputRevision = targetRev
		var changed bool
		plan.Outbound, changed = refreshEndpointDeadlines(plan.Outbound, view, crossViews)
		if changed {
			var err error
			topology, err = planwire.MarshalTopology(plan)
			if err != nil {
				return nil, plan, err
			}
		}
	}
	body, err := planwire.PackCachedBody(plan, topology)
	if err != nil {
		return nil, plan, err
	}
	return &discoveryv1.Resource{Name: plan.NodeID, Version: plan.TopologyHash, Resource: &anypb.Any{TypeUrl: typeURL, Value: body}}, plan, nil
}

func refreshEndpointDeadlines(outbound []model.OutboundService, view *index.TenantView, crossViews []*index.TenantView) ([]model.OutboundService, bool) {
	var crossByTenant map[string]*index.TenantView
	if len(crossViews) > 0 {
		crossByTenant = make(map[string]*index.TenantView, len(crossViews))
		for _, cv := range crossViews {
			if cv != nil {
				crossByTenant[cv.Tenant] = cv
			}
		}
	}
	var cloned []model.OutboundService
	for i, out := range outbound {
		srcView := view
		if out.Tenant != "" && out.Tenant != view.Tenant {
			srcView = crossByTenant[out.Tenant]
		}
		if srcView == nil {
			continue
		}
		var endpoints []model.Endpoint
		for j, e := range out.Endpoints {
			key := storekeys.Endpoint(e.Tenant, e.Service, e.Owner, e.InstanceID)
			d, ok := srcView.EndpointDeadline(e.Service, key)
			if !ok || d.Equal(e.LeaseExpiresAt) {
				continue
			}
			if cloned == nil {
				cloned = append([]model.OutboundService(nil), outbound...)
			}
			if endpoints == nil {
				endpoints = append([]model.Endpoint(nil), out.Endpoints...)
				cloned[i].Endpoints = endpoints
			}
			endpoints[j].LeaseExpiresAt = d
		}
	}
	if cloned == nil {
		return outbound, false
	}
	return cloned, true
}
