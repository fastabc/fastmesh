package controller

import (
	"context"

	"github.com/fastabc/fastmesh/controller/enrollment"
)

// CreateRegistrationToken issues a registration token (fmreg.*) for nodes that
// already hold a pre-provisioned mTLS SVID. Applications exposing remote
// management must authorize callers before invoking it.
func (c *Controller) CreateRegistrationToken(ctx context.Context, req enrollment.CreateRequest) (enrollment.CreateResponse, error) {
	return c.enrollment.Create(ctx, req)
}

// RevokeRegistrationToken revokes an existing registration token by ID.
func (c *Controller) RevokeRegistrationToken(ctx context.Context, id string) error {
	return c.enrollment.Revoke(ctx, id)
}
