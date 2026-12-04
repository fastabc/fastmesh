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
// view revision within the same TopologyEpoch, updates endpoint lease deadlines
// without recompiling the compiler.
func resource(p projection, view *index.TenantView, typeURL string, now time.Time, validity time.Duration) (*discoveryv1.Resource, model.Plan, error) {
	plan := p.plan
	plan.NotAfter = now.Add(validity).UTC()
	if typeURL != model.PlanTypeURL {
		return nil, plan, model.ErrInvalid
	}
	topology := p.topology
	if view != nil && view.Revision != plan.InputRevision {
		plan.InputRevision = view.Revision
		var changed bool
		plan.Outbound, changed = refreshEndpointDeadlines(plan.Outbound, view)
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

func refreshEndpointDeadlines(outbound []model.OutboundService, view *index.TenantView) ([]model.OutboundService, bool) {
	var cloned []model.OutboundService
	for i, out := range outbound {
		var endpoints []model.Endpoint
		for j, e := range out.Endpoints {
			key := storekeys.Endpoint(e.Tenant, e.Service, e.Owner, e.InstanceID)
			d, ok := view.EndpointDeadline(e.Service, key)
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
