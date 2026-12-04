package controller

import (
	"context"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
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

func (c *Controller) PutPrincipalGroup(ctx context.Context, group model.PrincipalGroup) error {
	return putSpec(ctx, c.objects, group.Tenant, model.PrincipalGroupKind, group.Name, group)
}

func (c *Controller) DeletePrincipalGroup(ctx context.Context, tenant, name string) error {
	if !model.ExactName(tenant) || !model.ExactName(name) {
		return model.ErrInvalid
	}
	return c.objects.DeleteObject(ctx, store.ObjectKey{Tenant: tenant, Kind: model.PrincipalGroupKind, Name: name})
}

func (c *Controller) PutTrafficPolicy(ctx context.Context, policy model.TrafficPolicy) error {
	return putSpec(ctx, c.objects, policy.Tenant, model.TrafficPolicyKind, policy.Name, policy)
}

func (c *Controller) DeleteTrafficPolicy(ctx context.Context, tenant, name string) error {
	if !model.ExactName(tenant) || !model.ExactName(name) {
		return model.ErrInvalid
	}
	return c.objects.DeleteObject(ctx, store.ObjectKey{Tenant: tenant, Kind: model.TrafficPolicyKind, Name: name})
}

func (c *Controller) PutTrustBundle(ctx context.Context, bundle model.TrustBundle) error {
	return putSpec(ctx, c.objects, bundle.Tenant, model.TrustBundleKind, bundle.TrustDomain.String(), bundle)
}

func (c *Controller) DeleteTrustBundle(ctx context.Context, tenant string, trustDomain spiffeid.TrustDomain) error {
	if !model.ExactName(tenant) || trustDomain.IsZero() {
		return model.ErrInvalid
	}
	return c.objects.DeleteObject(ctx, store.ObjectKey{Tenant: tenant, Kind: model.TrustBundleKind, Name: trustDomain.String()})
}
