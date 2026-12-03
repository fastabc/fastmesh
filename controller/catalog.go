package controller

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/fastabc/fastmesh/controller/enrollment"
	"github.com/fastabc/fastmesh/internal/controller/catalog"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
)

// These are local administration APIs. Applications exposing remote management
// must authorize callers before invoking them, e.g. via product grpcRegistrars.
func (c *Controller) CreateJoinToken(ctx context.Context, req enrollment.CreateRequest) (enrollment.CreateResponse, error) {
	return c.enrollment.Create(ctx, req)
}

type storedSpec[T any] struct {
	Spec T `json:"spec"`
}

func putCatalogSpec[T interface{ Validate() error }](ctx context.Context, objects store.ObjectStore, tenant, kind, name string, spec T) error {
	if err := spec.Validate(); err != nil {
		return err
	}
	if !model.ExactName(name) {
		return model.ErrInvalid
	}
	data, err := json.Marshal(storedSpec[T]{Spec: spec})
	if err != nil {
		return err
	}
	_, err = objects.PutObject(ctx, store.Object{Key: store.ObjectKey{Tenant: tenant, Kind: kind, Name: name}, Data: data})
	return err
}

func (c *Controller) PutService(ctx context.Context, service model.Service) error {
	return putCatalogSpec(ctx, c.objects, service.Tenant, model.ServiceKind, service.Name, service)
}

func (c *Controller) PutBindGrant(ctx context.Context, grant model.BindGrant) error {
	return putCatalogSpec(ctx, c.objects, grant.Tenant, model.BindGrantKind, grant.Name, grant)
}

func (c *Controller) PutServiceAccess(ctx context.Context, access model.ServiceAccess) error {
	return putCatalogSpec(ctx, c.objects, access.Tenant, model.ServiceAccessKind, access.Name, access)
}

// DeleteService removes the Service, its BindGrants, ServiceAccess rules, and
// all Endpoint records belonging to it. Within backend transaction limits all
// deletions commit atomically; beyond the limit they commit in safety order
// (revoking grants/access before retiring the service and endpoints).
func (c *Controller) DeleteService(ctx context.Context, tenant, name string) error {
	if !model.ExactName(tenant) || !model.ExactName(name) {
		return model.ErrInvalid
	}
	viewer, ok := c.storeViewer()
	if !ok {
		return store.ErrViewUnsupported
	}
	ranges := []store.Range{
		{Tenant: tenant, Kind: model.ServiceKind},
		{Tenant: tenant, Kind: model.EndpointKind},
		{Tenant: tenant, Kind: model.BindGrantKind},
		{Tenant: tenant, Kind: model.ServiceAccessKind},
	}
	targetKey := store.ObjectKey{Tenant: tenant, Kind: model.ServiceKind, Name: name}
	for range 8 {
		view, err := viewer.View(ctx, ranges)
		if err != nil {
			return err
		}
		var changes []store.ObjectChange
		var found bool
		for _, obj := range view.Objects[ranges[0]] {
			if obj.Key == targetKey {
				changes = append(changes, store.ObjectChange{Object: obj, Delete: true})
				found = true
				break
			}
		}
		if !found {
			return store.ErrNotFound
		}
		changes = appendDeletes(changes, view.Objects[ranges[1]], func(o store.Object) bool {
			return belongsToService(o, tenant, name)
		})
		changes = appendDeletes(changes, view.Objects[ranges[2]], func(o store.Object) bool {
			g, err := catalog.DecodeBindGrant(o)
			return err == nil && g.Service == name
		})
		changes = appendDeletes(changes, view.Objects[ranges[3]], func(o store.Object) bool {
			var r storedSpec[model.ServiceAccess]
			return json.Unmarshal(o.Data, &r) == nil && r.Spec.Service == name
		})
		err = c.commitChanges(ctx, changes)
		if err == nil {
			return nil
		}
		if !errors.Is(err, store.ErrConflict) {
			return err
		}
		if _, fenced := store.LeaderHint(err); fenced {
			return err
		}
	}
	return store.ErrConflict
}

func appendDeletes(dst []store.ObjectChange, objs []store.Object, match func(store.Object) bool) []store.ObjectChange {
	for _, o := range objs {
		if match(o) {
			dst = append(dst, store.ObjectChange{Object: o, Delete: true})
		}
	}
	return dst
}

func belongsToService(obj store.Object, tenant, service string) bool {
	if obj.Key.Tenant != tenant {
		return false
	}
	var record catalog.EndpointRecord
	return json.Unmarshal(obj.Data, &record) == nil && record.Endpoint.Service == service
}

func (c *Controller) DeleteBindGrant(ctx context.Context, tenant, name string) error {
	if !model.ExactName(tenant) || !model.ExactName(name) {
		return model.ErrInvalid
	}
	return c.objects.DeleteObject(ctx, store.ObjectKey{Tenant: tenant, Kind: model.BindGrantKind, Name: name})
}

func (c *Controller) DeleteServiceAccess(ctx context.Context, tenant, name string) error {
	if !model.ExactName(tenant) || !model.ExactName(name) {
		return model.ErrInvalid
	}
	return c.objects.DeleteObject(ctx, store.ObjectKey{Tenant: tenant, Kind: model.ServiceAccessKind, Name: name})
}

func (c *Controller) PutWorkloadGroup(ctx context.Context, group model.WorkloadGroup) error {
	return putCatalogSpec(ctx, c.objects, group.Tenant, model.WorkloadGroupKind, group.Name, group)
}

func (c *Controller) DeleteWorkloadGroup(ctx context.Context, tenant, name string) error {
	if !model.ExactName(tenant) || !model.ExactName(name) {
		return model.ErrInvalid
	}
	return c.objects.DeleteObject(ctx, store.ObjectKey{Tenant: tenant, Kind: model.WorkloadGroupKind, Name: name})
}
