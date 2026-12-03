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

// DeleteService atomically removes the Service and all Endpoint records
// belonging to it within a single fenced store transaction.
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
		for _, obj := range view.Objects[ranges[1]] {
			if belongsToService(obj, tenant, name) {
				changes = append(changes, store.ObjectChange{Object: obj, Delete: true})
			}
		}
		err = store.ApplyObjects(ctx, c.objects, changes)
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
