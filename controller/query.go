package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
)

// ListServices returns all valid services in tenant, or across all tenants when
// tenant is empty, sorted deterministically by (Tenant, Name). It reads
// directly from the underlying object store without leader fencing so standby
// controllers can serve read-only queries.
func (c *Controller) ListServices(ctx context.Context, tenant string) ([]model.Service, error) {
	if tenant != "" && !model.ExactName(tenant) {
		return nil, model.ErrInvalid
	}
	objects, err := c.readObjects()
	if err != nil {
		return nil, err
	}
	raw, err := objects.ListObjects(ctx, tenant, model.ServiceKind)
	if err != nil {
		return nil, err
	}
	out := make([]model.Service, 0, len(raw))
	for _, obj := range raw {
		if obj.Key.Kind != model.ServiceKind || (tenant != "" && obj.Key.Tenant != tenant) {
			continue
		}
		var rec storedSpec[model.Service]
		if err := json.Unmarshal(obj.Data, &rec); err != nil {
			continue
		}
		spec := rec.Spec
		if spec.Validate() != nil || spec.Tenant != obj.Key.Tenant || spec.Name != obj.Key.Name {
			continue
		}
		spec.Ports = slices.Clone(spec.Ports)
		out = append(out, spec)
	}
	slices.SortFunc(out, func(a, b model.Service) int {
		if d := cmp.Compare(a.Tenant, b.Tenant); d != 0 {
			return d
		}
		return cmp.Compare(a.Name, b.Name)
	})
	return out, nil
}

// ListPrincipalGroups returns all valid principal groups in tenant, or across
// all tenants when tenant is empty, sorted deterministically by (Tenant, Name).
func (c *Controller) ListPrincipalGroups(ctx context.Context, tenant string) ([]model.PrincipalGroup, error) {
	if tenant != "" && !model.ExactName(tenant) {
		return nil, model.ErrInvalid
	}
	objects, err := c.readObjects()
	if err != nil {
		return nil, err
	}
	raw, err := objects.ListObjects(ctx, tenant, model.PrincipalGroupKind)
	if err != nil {
		return nil, err
	}
	out := make([]model.PrincipalGroup, 0, len(raw))
	for _, obj := range raw {
		if obj.Key.Kind != model.PrincipalGroupKind || (tenant != "" && obj.Key.Tenant != tenant) {
			continue
		}
		var rec storedSpec[model.PrincipalGroup]
		if err := json.Unmarshal(obj.Data, &rec); err != nil {
			continue
		}
		spec := rec.Spec
		if spec.Name == "" {
			spec.Name = obj.Key.Name
		}
		if spec.Validate() != nil || spec.Tenant != obj.Key.Tenant || spec.Name != obj.Key.Name {
			continue
		}
		spec.Members = slices.Clone(spec.Members)
		out = append(out, spec)
	}
	slices.SortFunc(out, func(a, b model.PrincipalGroup) int {
		if d := cmp.Compare(a.Tenant, b.Tenant); d != 0 {
			return d
		}
		return cmp.Compare(a.Name, b.Name)
	})
	return out, nil
}

// ListBindPolicies returns all valid bind policies in tenant, or across all
// tenants when tenant is empty, sorted deterministically by (Tenant, Name).
func (c *Controller) ListBindPolicies(ctx context.Context, tenant string) ([]model.BindPolicy, error) {
	if tenant != "" && !model.ExactName(tenant) {
		return nil, model.ErrInvalid
	}
	objects, err := c.readObjects()
	if err != nil {
		return nil, err
	}
	raw, err := objects.ListObjects(ctx, tenant, model.BindPolicyKind)
	if err != nil {
		return nil, err
	}
	out := make([]model.BindPolicy, 0, len(raw))
	for _, obj := range raw {
		if obj.Key.Kind != model.BindPolicyKind || (tenant != "" && obj.Key.Tenant != tenant) {
			continue
		}
		var rec storedSpec[model.BindPolicy]
		if err := json.Unmarshal(obj.Data, &rec); err != nil {
			continue
		}
		spec := rec.Spec
		if spec.Name == "" {
			spec.Name = obj.Key.Name
		}
		if spec.Validate() != nil || spec.Tenant != obj.Key.Tenant || spec.Name != obj.Key.Name {
			continue
		}
		out = append(out, spec)
	}
	slices.SortFunc(out, func(a, b model.BindPolicy) int {
		if d := cmp.Compare(a.Tenant, b.Tenant); d != 0 {
			return d
		}
		return cmp.Compare(a.Name, b.Name)
	})
	return out, nil
}

// ListAuthorizationPolicies returns all valid authorization policies in tenant,
// or across all tenants when tenant is empty, sorted deterministically by
// (Tenant, Name).
func (c *Controller) ListAuthorizationPolicies(ctx context.Context, tenant string) ([]model.AuthorizationPolicy, error) {
	if tenant != "" && !model.ExactName(tenant) {
		return nil, model.ErrInvalid
	}
	objects, err := c.readObjects()
	if err != nil {
		return nil, err
	}
	raw, err := objects.ListObjects(ctx, tenant, model.AuthorizationPolicyKind)
	if err != nil {
		return nil, err
	}
	out := make([]model.AuthorizationPolicy, 0, len(raw))
	for _, obj := range raw {
		if obj.Key.Kind != model.AuthorizationPolicyKind || (tenant != "" && obj.Key.Tenant != tenant) {
			continue
		}
		var rec storedSpec[model.AuthorizationPolicy]
		if err := json.Unmarshal(obj.Data, &rec); err != nil {
			continue
		}
		spec := rec.Spec
		if spec.Name == "" {
			spec.Name = obj.Key.Name
		}
		if spec.Validate() != nil || spec.Tenant != obj.Key.Tenant || spec.Name != obj.Key.Name {
			continue
		}
		if spec.L7 != nil {
			l7 := *spec.L7
			l7.Methods = slices.Clone(l7.Methods)
			spec.L7 = &l7
		}
		if spec.GRPC != nil {
			g := *spec.GRPC
			g.Methods = slices.Clone(g.Methods)
			spec.GRPC = &g
		}
		out = append(out, spec)
	}
	slices.SortFunc(out, func(a, b model.AuthorizationPolicy) int {
		if d := cmp.Compare(a.Tenant, b.Tenant); d != 0 {
			return d
		}
		return cmp.Compare(a.Name, b.Name)
	})
	return out, nil
}

// ListTrafficPolicies returns all valid traffic policies in tenant, or across
// all tenants when tenant is empty, sorted deterministically by (Tenant, Name).
func (c *Controller) ListTrafficPolicies(ctx context.Context, tenant string) ([]model.TrafficPolicy, error) {
	if tenant != "" && !model.ExactName(tenant) {
		return nil, model.ErrInvalid
	}
	objects, err := c.readObjects()
	if err != nil {
		return nil, err
	}
	raw, err := objects.ListObjects(ctx, tenant, model.TrafficPolicyKind)
	if err != nil {
		return nil, err
	}
	out := make([]model.TrafficPolicy, 0, len(raw))
	for _, obj := range raw {
		if obj.Key.Kind != model.TrafficPolicyKind || (tenant != "" && obj.Key.Tenant != tenant) {
			continue
		}
		var rec storedSpec[model.TrafficPolicy]
		if err := json.Unmarshal(obj.Data, &rec); err != nil {
			continue
		}
		spec := rec.Spec
		if spec.Name == "" {
			spec.Name = obj.Key.Name
		}
		if spec.Validate() != nil || spec.Tenant != obj.Key.Tenant || spec.Name != obj.Key.Name {
			continue
		}
		spec.TrafficConfig = *spec.TrafficConfig.Clone()
		out = append(out, spec)
	}
	slices.SortFunc(out, func(a, b model.TrafficPolicy) int {
		if d := cmp.Compare(a.Tenant, b.Tenant); d != 0 {
			return d
		}
		return cmp.Compare(a.Name, b.Name)
	})
	return out, nil
}

// ListTrustBundles returns all valid trust bundles in tenant, or across all
// tenants when tenant is empty, sorted deterministically by (Tenant, TrustDomain).
func (c *Controller) ListTrustBundles(ctx context.Context, tenant string) ([]model.TrustBundle, error) {
	if tenant != "" && !model.ExactName(tenant) {
		return nil, model.ErrInvalid
	}
	objects, err := c.readObjects()
	if err != nil {
		return nil, err
	}
	raw, err := objects.ListObjects(ctx, tenant, model.TrustBundleKind)
	if err != nil {
		return nil, err
	}
	out := make([]model.TrustBundle, 0, len(raw))
	for _, obj := range raw {
		if obj.Key.Kind != model.TrustBundleKind || (tenant != "" && obj.Key.Tenant != tenant) {
			continue
		}
		var rec storedSpec[model.TrustBundle]
		if err := json.Unmarshal(obj.Data, &rec); err != nil {
			continue
		}
		spec := rec.Spec
		if spec.Validate() != nil || spec.Tenant != obj.Key.Tenant || spec.TrustDomain.String() != obj.Key.Name {
			continue
		}
		roots := make([][]byte, len(spec.Roots))
		for i, der := range spec.Roots {
			roots[i] = slices.Clone(der)
		}
		spec.Roots = roots
		out = append(out, spec)
	}
	slices.SortFunc(out, func(a, b model.TrustBundle) int {
		if d := cmp.Compare(a.Tenant, b.Tenant); d != 0 {
			return d
		}
		return cmp.Compare(a.TrustDomain.String(), b.TrustDomain.String())
	})
	return out, nil
}

// ExportSpec reconstructs a canonical declarative MeshSpec from a consistent
// snapshot of tenant so that ExportSpec -> Apply / DryRunApply is strictly
// idempotent (producing zero diff).
func (c *Controller) ExportSpec(ctx context.Context, tenant string) (MeshSpec, error) {
	if tenant == "" {
		tenant = model.DefaultTenant
	}
	if !model.ExactName(tenant) {
		return MeshSpec{}, model.ErrInvalid
	}
	viewer, ok := c.storeViewer()
	if !ok {
		return MeshSpec{}, store.ErrViewUnsupported
	}
	view, err := viewer.View(ctx, compiler.Ranges(tenant))
	if err != nil {
		return MeshSpec{}, err
	}

	spec := MeshSpec{Tenant: tenant}

	// Groups
	for _, obj := range view.Objects[store.Range{Tenant: tenant, Kind: model.PrincipalGroupKind}] {
		var rec storedSpec[model.PrincipalGroup]
		if err := json.Unmarshal(obj.Data, &rec); err != nil {
			continue
		}
		g := rec.Spec
		if g.Name == "" {
			g.Name = obj.Key.Name
		}
		if g.Validate() != nil || g.Tenant != tenant || g.Name != obj.Key.Name {
			continue
		}
		g.Members = slices.Clone(g.Members)
		spec.Groups = append(spec.Groups, g)
	}
	slices.SortFunc(spec.Groups, func(a, b model.PrincipalGroup) int {
		return cmp.Compare(a.Name, b.Name)
	})

	// TrustBundles
	for _, obj := range view.Objects[store.Range{Tenant: tenant, Kind: model.TrustBundleKind}] {
		var rec storedSpec[model.TrustBundle]
		if err := json.Unmarshal(obj.Data, &rec); err != nil {
			continue
		}
		tb := rec.Spec
		if tb.Validate() != nil || tb.Tenant != tenant || tb.TrustDomain.String() != obj.Key.Name {
			continue
		}
		roots := make([][]byte, len(tb.Roots))
		for i, der := range tb.Roots {
			roots[i] = slices.Clone(der)
		}
		tb.Roots = roots
		spec.TrustBundles = append(spec.TrustBundles, tb)
	}
	slices.SortFunc(spec.TrustBundles, func(a, b model.TrustBundle) int {
		return cmp.Compare(a.TrustDomain.String(), b.TrustDomain.String())
	})

	// Index BindPolicies, AuthorizationPolicies, and TrafficPolicies by service.
	bindsByService := make(map[string][]model.BindPolicy)
	for _, obj := range view.Objects[store.Range{Tenant: tenant, Kind: model.BindPolicyKind}] {
		var rec storedSpec[model.BindPolicy]
		if err := json.Unmarshal(obj.Data, &rec); err != nil {
			continue
		}
		bp := rec.Spec
		if bp.Name == "" {
			bp.Name = obj.Key.Name
		}
		if bp.Validate() != nil || bp.Tenant != tenant {
			continue
		}
		bindsByService[bp.Service] = append(bindsByService[bp.Service], bp)
	}

	authzByService := make(map[string][]model.AuthorizationPolicy)
	for _, obj := range view.Objects[store.Range{Tenant: tenant, Kind: model.AuthorizationPolicyKind}] {
		var rec storedSpec[model.AuthorizationPolicy]
		if err := json.Unmarshal(obj.Data, &rec); err != nil {
			continue
		}
		ap := rec.Spec
		if ap.Name == "" {
			ap.Name = obj.Key.Name
		}
		if ap.Validate() != nil || ap.Tenant != tenant {
			continue
		}
		authzByService[ap.Service] = append(authzByService[ap.Service], ap)
	}

	trafficByService := make(map[string][]model.TrafficPolicy)
	for _, obj := range view.Objects[store.Range{Tenant: tenant, Kind: model.TrafficPolicyKind}] {
		var rec storedSpec[model.TrafficPolicy]
		if err := json.Unmarshal(obj.Data, &rec); err != nil {
			continue
		}
		tp := rec.Spec
		if tp.Name == "" {
			tp.Name = obj.Key.Name
		}
		if tp.Validate() != nil || tp.Tenant != tenant {
			continue
		}
		trafficByService[tp.Service] = append(trafficByService[tp.Service], tp)
	}

	// Services
	for _, obj := range view.Objects[store.Range{Tenant: tenant, Kind: model.ServiceKind}] {
		var rec storedSpec[model.Service]
		if err := json.Unmarshal(obj.Data, &rec); err != nil {
			continue
		}
		svc := rec.Spec
		if svc.Validate() != nil || svc.Tenant != tenant || svc.Name != obj.Key.Name {
			continue
		}
		svcSpec := ServiceSpec{
			Name:            svc.Name,
			Ports:           slices.Clone(svc.Ports),
			RequiresL7:      svc.RequiresL7,
			ExportToTenants: slices.Clone(svc.ExportToTenants),
		}

		// Providers & ProviderGroups
		var providers, providerGroups []string
		for _, bp := range bindsByService[svc.Name] {
			if bp.Principal.Group != "" {
				providerGroups = append(providerGroups, bp.Principal.Group)
			} else if !bp.Principal.ID.IsZero() {
				providers = append(providers, bp.Principal.ID.String())
			}
		}
		slices.Sort(providers)
		providers = slices.Compact(providers)
		slices.Sort(providerGroups)
		providerGroups = slices.Compact(providerGroups)
		if len(providers) > 0 {
			svcSpec.Providers = providers
		}
		if len(providerGroups) > 0 {
			svcSpec.ProviderGroups = providerGroups
		}

		// Allow rules
		aps := authzByService[svc.Name]
		slices.SortFunc(aps, func(a, b model.AuthorizationPolicy) int {
			return cmp.Compare(a.Name, b.Name)
		})
		for _, ap := range aps {
			rule := AllowRule{
				Name:   ap.Name,
				Port:   ap.Port,
				Action: ap.Action,
			}
			if ap.Source.Group != "" {
				rule.Group = ap.Source.Group
			} else if !ap.Source.ID.IsZero() {
				rule.From = ap.Source.ID.String()
			}
			if ap.L7 != nil {
				rule.Method = ap.L7.Method
				rule.Path = ap.L7.Path
				rule.Methods = slices.Clone(ap.L7.Methods)
				rule.PathPrefix = ap.L7.PathPrefix
			}
			if ap.GRPC != nil {
				rule.GRPCService = ap.GRPC.Service
				rule.GRPCMethod = ap.GRPC.Method
				rule.GRPCMethods = slices.Clone(ap.GRPC.Methods)
			}
			svcSpec.Allow = append(svcSpec.Allow, rule)
		}

		// Traffic & PortTraffic
		tps := trafficByService[svc.Name]
		slices.SortFunc(tps, func(a, b model.TrafficPolicy) int {
			return cmp.Compare(a.Name, b.Name)
		})
		for _, tp := range tps {
			if tp.Port == "" {
				svcSpec.Traffic = tp.TrafficConfig.Clone()
			} else {
				if svcSpec.PortTraffic == nil {
					svcSpec.PortTraffic = make(map[string]*model.TrafficConfig)
				}
				svcSpec.PortTraffic[tp.Port] = tp.TrafficConfig.Clone()
			}
		}

		spec.Services = append(spec.Services, svcSpec)
	}
	slices.SortFunc(spec.Services, func(a, b ServiceSpec) int {
		return cmp.Compare(a.Name, b.Name)
	})

	return spec, nil
}

// ListNodes returns all valid nodes belonging to tenant, or across all tenants
// when tenant is empty, sorted deterministically by (Tenant, ID). Stored nodes
// with an empty tenant are normalized to model.DefaultTenant. It reads directly
// from the underlying object store without leader fencing so standby
// controllers can serve read-only queries.
func (c *Controller) ListNodes(ctx context.Context, tenant string) ([]model.Node, error) {
	if tenant != "" && !model.ExactName(tenant) {
		return nil, model.ErrInvalid
	}
	objects, err := c.readObjects()
	if err != nil {
		return nil, err
	}
	raw, err := objects.ListObjects(ctx, model.SystemTenant, model.NodeKind)
	if err != nil {
		return nil, err
	}
	out := make([]model.Node, 0, len(raw))
	for _, obj := range raw {
		if obj.Key.Tenant != model.SystemTenant || obj.Key.Kind != model.NodeKind {
			continue
		}
		var n model.Node
		if err := json.Unmarshal(obj.Data, &n); err != nil {
			continue
		}
		if n.ID == "" {
			continue
		}
		if n.Tenant == "" {
			n.Tenant = model.DefaultTenant
		}
		if tenant != "" && n.Tenant != tenant {
			continue
		}
		n.ManagedLabels = maps.Clone(n.ManagedLabels)
		n.Status.ReportedLabels = maps.Clone(n.Status.ReportedLabels)
		n.Status.ReportedCapabilities = slices.Clone(n.Status.ReportedCapabilities)
		out = append(out, n)
	}
	slices.SortFunc(out, func(a, b model.Node) int {
		if d := cmp.Compare(a.Tenant, b.Tenant); d != 0 {
			return d
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return out, nil
}

// ListEndpoints returns all live (non-tombstoned, non-expired) endpoints
// matching tenant and service, sorted deterministically by
// (Tenant, Service, Port, Owner, InstanceID). An empty tenant matches all
// tenants, and an empty service matches all services. It reads directly from
// the underlying object store without leader fencing so standby controllers can
// serve read-only queries.
func (c *Controller) ListEndpoints(ctx context.Context, tenant, service string) ([]model.Endpoint, error) {
	if (tenant != "" && !model.ExactName(tenant)) || (service != "" && !model.ExactName(service)) {
		return nil, model.ErrInvalid
	}
	objects, err := c.readObjects()
	if err != nil {
		return nil, err
	}
	raw, err := objects.ListObjects(ctx, tenant, model.EndpointKind)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	out := make([]model.Endpoint, 0, len(raw))
	for _, obj := range raw {
		if obj.Key.Kind != model.EndpointKind || (tenant != "" && obj.Key.Tenant != tenant) {
			continue
		}
		rec, err := endpoint.Decode(obj)
		if err != nil {
			continue
		}
		if !rec.RemovedAt.IsZero() {
			continue
		}
		if !now.Before(rec.Endpoint.LeaseExpiresAt) {
			continue
		}
		if service != "" && rec.Endpoint.Service != service {
			continue
		}
		ep := rec.Endpoint
		ep.Labels = maps.Clone(ep.Labels)
		out = append(out, ep)
	}
	slices.SortFunc(out, func(a, b model.Endpoint) int {
		if d := cmp.Compare(a.Tenant, b.Tenant); d != 0 {
			return d
		}
		if d := cmp.Compare(a.Service, b.Service); d != 0 {
			return d
		}
		if d := cmp.Compare(a.Port, b.Port); d != 0 {
			return d
		}
		if d := cmp.Compare(a.Owner.String(), b.Owner.String()); d != 0 {
			return d
		}
		return cmp.Compare(a.InstanceID, b.InstanceID)
	})
	return out, nil
}

func (c *Controller) readObjects() (store.ObjectStore, error) {
	if c.cfg.Objects != nil {
		return c.cfg.Objects, nil
	}
	if c.objects != nil {
		return c.objects, nil
	}
	return nil, errors.New("controller: object store required")
}
