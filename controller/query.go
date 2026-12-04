package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"time"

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
