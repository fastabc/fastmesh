package plancache

import (
	"encoding/json"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/internal/controller/index"
	"github.com/fastabc/fastmesh/model"
	"google.golang.org/protobuf/types/known/anypb"
)

// resource refreshes plan validity and, when a lease-only renewal advanced the
// view revision within the same TopologyEpoch, updates endpoint lease deadlines
// without recompiling the catalog.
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
			topology, err = json.Marshal(plan.Wire().Topology)
			if err != nil {
				return nil, plan, err
			}
		}
	}
	header, marshalErr := json.Marshal(plan.Wire().Header)
	if marshalErr != nil {
		return nil, plan, marshalErr
	}
	if len(header)+len(topology)+23 > model.MaxPlanBodyBytes {
		return nil, plan, model.ErrPlanTooLarge
	}
	body := make([]byte, 0, len(header)+len(topology)+24)
	body = append(body, `{"header":`...)
	body = append(body, header...)
	body = append(body, `,"topology":`...)
	body = append(body, topology...)
	body = append(body, '}')
	return &discoveryv1.Resource{Name: plan.NodeID, Version: plan.Hash, Resource: &anypb.Any{TypeUrl: typeURL, Value: body}}, plan, nil
}

func refreshEndpointDeadlines(outbound []model.OutboundService, view *index.TenantView) ([]model.OutboundService, bool) {
	var cloned []model.OutboundService
	for i, out := range outbound {
		var endpoints []model.Endpoint
		for j, e := range out.Endpoints {
			key := model.EndpointKey(e.Tenant, e.Service, e.Owner, e.InstanceID)
			d, ok := view.EndpointDeadline(key)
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
