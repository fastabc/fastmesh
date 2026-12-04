package controller

import (
	"context"

	"github.com/fastabc/fastmesh/internal/controller/onboarding"
)

// CreateRegistrationToken issues a registration token (fmreg.*) for nodes that
// already hold a pre-provisioned mTLS SVID. Applications exposing remote
// management must authorize callers before invoking it.
func (c *Controller) CreateRegistrationToken(ctx context.Context, req RegistrationTokenRequest) (IssuedToken, error) {
	if err := c.requireLeader(); err != nil {
		return IssuedToken{}, err
	}
	issued, err := c.onboarding.CreateRegistration(ctx, onboarding.RegistrationTokenRequest{
		Tenant:      req.Tenant,
		Description: req.Description,
		Labels:      req.Labels,
		TTL:         req.TTL,
		MaxUses:     req.MaxUses,
		Ephemeral:   req.Ephemeral,
	})
	if err != nil {
		return IssuedToken{}, err
	}
	return issuedTokenFromOnboarding(issued), nil
}

// RevokeRegistrationToken revokes an existing registration token by ID.
func (c *Controller) RevokeRegistrationToken(ctx context.Context, id string) error {
	if err := c.requireLeader(); err != nil {
		return err
	}
	return c.onboarding.RevokeRegistration(ctx, id)
}
