package controller

import (
	"context"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
)

func (c *Controller) PutBindPolicy(ctx context.Context, policy model.BindPolicy) error {
	return putSpec(ctx, c.objects, policy.Tenant, model.BindPolicyKind, policy.Name, policy)
}

func (c *Controller) DeleteBindPolicy(ctx context.Context, tenant, name string) error {
	if !model.ExactName(tenant) || !model.ExactName(name) {
		return model.ErrInvalid
	}
	return c.objects.DeleteObject(ctx, store.ObjectKey{Tenant: tenant, Kind: model.BindPolicyKind, Name: name})
}

func (c *Controller) PutAuthorizationPolicy(ctx context.Context, policy model.AuthorizationPolicy) error {
	return putSpec(ctx, c.objects, policy.Tenant, model.AuthorizationPolicyKind, policy.Name, policy)
}

func (c *Controller) DeleteAuthorizationPolicy(ctx context.Context, tenant, name string) error {
	if !model.ExactName(tenant) || !model.ExactName(name) {
		return model.ErrInvalid
	}
	return c.objects.DeleteObject(ctx, store.ObjectKey{Tenant: tenant, Kind: model.AuthorizationPolicyKind, Name: name})
}
