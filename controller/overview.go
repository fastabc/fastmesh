package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"maps"
	"slices"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
)

// EndpointSummary pairs a live Endpoint with the NodeID recorded at publish time.
type EndpointSummary struct {
	NodeID   string         `json:"node_id,omitempty"`
	Endpoint model.Endpoint `json:"endpoint"`
}

// TenantOverview aggregates consistent cluster-wide tenant state together with
// process-local discovery stream diagnostics for this controller replica.
type TenantOverview struct {
	Tenant        string                 `json:"tenant"`
	TopologyEpoch uint64                 `json:"topology_epoch"`
	GeneratedAt   time.Time              `json:"generated_at"`
	Counts        OverviewCounts         `json:"counts"`
	Services      []ServiceHealthSummary `json:"services"`
	Endpoints     []EndpointSummary      `json:"endpoints"`
	Nodes         NodeSummary            `json:"nodes"`
	// LocalReplica reflects only active discovery streams terminated on this
	// controller replica process.
	LocalReplica LocalStreamSummary `json:"local_replica"`
}

// OverviewCounts reports object and endpoint counts for a tenant.
type OverviewCounts struct {
	PrincipalGroups       int `json:"principal_groups"`
	Services              int `json:"services"`
	BindPolicies          int `json:"bind_policies"`
	AuthorizationPolicies int `json:"authorization_policies"`
	TrafficPolicies       int `json:"traffic_policies"`
	TrustBundles          int `json:"trust_bundles"`
	EndpointsTotal        int `json:"endpoints_total"`
	EndpointsHealthy      int `json:"endpoints_healthy"`
}

// ServiceHealthSummary summarizes endpoints and attached policies for one service.
type ServiceHealthSummary struct {
	Name             string `json:"name"`
	HealthyEndpoints int    `json:"healthy_endpoints"`
	TotalEndpoints   int    `json:"total_endpoints"`
	BindPolicyCount  int    `json:"bind_policy_count"`
	AuthPolicyCount  int    `json:"auth_policy_count"`
	TrafficPolicies  int    `json:"traffic_policies"`
}

// NodeSummary summarizes node states in a tenant.
type NodeSummary struct {
	Total    int `json:"total"`
	Active   int `json:"active"`
	Disabled int `json:"disabled"`
	Stale    int `json:"stale"`
}

// LocalStreamSummary summarizes discovery streams terminated on this replica.
type LocalStreamSummary struct {
	ConnectedNodes int                `json:"connected_nodes"`
	RecentNACKs    []StreamNACKRecord `json:"recent_nacks,omitempty"`
	MaxPlanLag     time.Duration      `json:"max_plan_lag,omitempty"`
}

// StreamNACKRecord captures one NACK received on this controller replica.
type StreamNACKRecord struct {
	NodeID  string    `json:"node_id"`
	Version string    `json:"version"`
	Message string    `json:"message"`
	At      time.Time `json:"at"`
}

// Overview builds a follower-safe tenant overview combining a consistent
// cluster snapshot with this controller replica's local stream diagnostics.
func (c *Controller) Overview(ctx context.Context, tenant string) (TenantOverview, error) {
	if tenant == "" {
		tenant = model.DefaultTenant
	}
	if !model.ExactName(tenant) {
		return TenantOverview{}, model.ErrInvalid
	}
	viewer, ok := c.storeViewer()
	if !ok {
		return TenantOverview{}, store.ErrViewUnsupported
	}
	view, err := viewer.View(ctx, compiler.Ranges(tenant))
	if err != nil {
		return TenantOverview{}, err
	}

	var epoch uint64
	if c.index != nil {
		if tv, ok := c.index.CachedTenantView(tenant); ok && tv != nil {
			epoch = tv.TopologyEpoch
		}
	}

	now := time.Now().UTC()
	overview := TenantOverview{
		Tenant:        tenant,
		TopologyEpoch: epoch,
		GeneratedAt:   now,
		Services:      []ServiceHealthSummary{},
		Endpoints:     []EndpointSummary{},
	}

	svcMap := make(map[string]*ServiceHealthSummary)
	ensureSvc := func(name string) *ServiceHealthSummary {
		s := svcMap[name]
		if s == nil {
			s = &ServiceHealthSummary{Name: name}
			svcMap[name] = s
		}
		return s
	}

	for _, obj := range view.Objects[store.Range{Tenant: tenant, Kind: model.PrincipalGroupKind}] {
		var rec storedSpec[model.PrincipalGroup]
		if json.Unmarshal(obj.Data, &rec) == nil {
			g := rec.Spec
			if g.Name == "" {
				g.Name = obj.Key.Name
			}
			if g.Validate() == nil && g.Tenant == tenant && g.Name == obj.Key.Name {
				overview.Counts.PrincipalGroups++
			}
		}
	}

	for _, obj := range view.Objects[store.Range{Tenant: tenant, Kind: model.TrustBundleKind}] {
		var rec storedSpec[model.TrustBundle]
		if json.Unmarshal(obj.Data, &rec) == nil {
			tb := rec.Spec
			if tb.Validate() == nil && tb.Tenant == tenant && tb.TrustDomain.String() == obj.Key.Name {
				overview.Counts.TrustBundles++
			}
		}
	}

	for _, obj := range view.Objects[store.Range{Tenant: tenant, Kind: model.ServiceKind}] {
		var rec storedSpec[model.Service]
		if json.Unmarshal(obj.Data, &rec) == nil {
			svc := rec.Spec
			if svc.Validate() == nil && svc.Tenant == tenant && svc.Name == obj.Key.Name {
				overview.Counts.Services++
				ensureSvc(svc.Name)
			}
		}
	}

	for _, obj := range view.Objects[store.Range{Tenant: tenant, Kind: model.BindPolicyKind}] {
		var rec storedSpec[model.BindPolicy]
		if json.Unmarshal(obj.Data, &rec) == nil {
			bp := rec.Spec
			if bp.Name == "" {
				bp.Name = obj.Key.Name
			}
			if bp.Validate() == nil && bp.Tenant == tenant {
				overview.Counts.BindPolicies++
				if s, exists := svcMap[bp.Service]; exists {
					s.BindPolicyCount++
				}
			}
		}
	}

	for _, obj := range view.Objects[store.Range{Tenant: tenant, Kind: model.AuthorizationPolicyKind}] {
		var rec storedSpec[model.AuthorizationPolicy]
		if json.Unmarshal(obj.Data, &rec) == nil {
			ap := rec.Spec
			if ap.Name == "" {
				ap.Name = obj.Key.Name
			}
			if ap.Validate() == nil && ap.Tenant == tenant {
				overview.Counts.AuthorizationPolicies++
				if s, exists := svcMap[ap.Service]; exists {
					s.AuthPolicyCount++
				}
			}
		}
	}

	for _, obj := range view.Objects[store.Range{Tenant: tenant, Kind: model.TrafficPolicyKind}] {
		var rec storedSpec[model.TrafficPolicy]
		if json.Unmarshal(obj.Data, &rec) == nil {
			tp := rec.Spec
			if tp.Name == "" {
				tp.Name = obj.Key.Name
			}
			if tp.Validate() == nil && tp.Tenant == tenant {
				overview.Counts.TrafficPolicies++
				if s, exists := svcMap[tp.Service]; exists {
					s.TrafficPolicies++
				}
			}
		}
	}

	for _, obj := range view.Objects[store.Range{Tenant: tenant, Kind: model.EndpointKind}] {
		rec, err := endpoint.Decode(obj)
		if err != nil || !rec.RemovedAt.IsZero() || !now.Before(rec.Endpoint.LeaseExpiresAt) {
			continue
		}
		ep := rec.Endpoint
		ep.Labels = maps.Clone(ep.Labels)
		overview.Endpoints = append(overview.Endpoints, EndpointSummary{
			NodeID:   rec.NodeID,
			Endpoint: ep,
		})
		overview.Counts.EndpointsTotal++
		healthy := ep.Ready && ep.Serving && !ep.Terminating
		if healthy {
			overview.Counts.EndpointsHealthy++
		}
		if s, exists := svcMap[ep.Service]; exists {
			s.TotalEndpoints++
			if healthy {
				s.HealthyEndpoints++
			}
		}
	}

	slices.SortFunc(overview.Endpoints, func(a, b EndpointSummary) int {
		if d := cmp.Compare(a.Endpoint.Service, b.Endpoint.Service); d != 0 {
			return d
		}
		if d := cmp.Compare(a.Endpoint.Port, b.Endpoint.Port); d != 0 {
			return d
		}
		if d := cmp.Compare(a.Endpoint.Owner.String(), b.Endpoint.Owner.String()); d != 0 {
			return d
		}
		return cmp.Compare(a.Endpoint.InstanceID, b.Endpoint.InstanceID)
	})

	for _, s := range svcMap {
		overview.Services = append(overview.Services, *s)
	}
	slices.SortFunc(overview.Services, func(a, b ServiceHealthSummary) int {
		return cmp.Compare(a.Name, b.Name)
	})

	nodes, err := c.ListNodes(ctx, tenant)
	if err != nil {
		return TenantOverview{}, err
	}
	overview.Nodes.Total = len(nodes)
	staleCutoff := now.Add(-c.cfg.EphemeralTTL)
	for _, n := range nodes {
		switch {
		case n.Intent == model.IntentDisabled:
			overview.Nodes.Disabled++
		case n.Ephemeral && !n.Status.LastContact.IsZero() && n.Status.LastContact.Before(staleCutoff):
			overview.Nodes.Stale++
		default:
			overview.Nodes.Active++
		}
	}

	if ds := c.discoverySrv.Load(); ds != nil {
		local := ds.LocalSummary(tenant)
		overview.LocalReplica.ConnectedNodes = local.ConnectedNodes
		overview.LocalReplica.MaxPlanLag = local.MaxPlanLag
		for _, rec := range local.RecentNACKs {
			overview.LocalReplica.RecentNACKs = append(overview.LocalReplica.RecentNACKs, StreamNACKRecord{
				NodeID:  rec.NodeID,
				Version: rec.Version,
				Message: rec.Message,
				At:      rec.At,
			})
		}
	}

	return overview, nil
}
