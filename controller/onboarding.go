package controller

import (
	"context"
	"errors"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/onboarding"
)

// RegistrationTokenRequest describes a registration token (fmreg.*) for nodes
// that already hold a pre-provisioned mTLS SVID.
type RegistrationTokenRequest struct {
	Tenant      string
	Description string
	Labels      map[string]string
	TTL         time.Duration
	MaxUses     uint64
	Ephemeral   bool
}

// EnrollmentTokenRequest describes a managed HTTPS CSR enrollment token
// (fmenroll.*) bound to one server-assigned workload identity.
type EnrollmentTokenRequest struct {
	Tenant      string
	NodeName    string
	WorkloadID  string
	Description string
	TTL         time.Duration
	Ephemeral   bool
}

// TokenInfo is token metadata returned when issuing an onboarding token.
// Secret material is never included here.
type TokenInfo struct {
	MaxUses     uint64            `json:"max_uses,omitempty"`
	Uses        uint64            `json:"uses,omitempty"`
	Ephemeral   bool              `json:"ephemeral,omitempty"`
	ID          string            `json:"id"`
	Tenant      string            `json:"tenant"`
	Description string            `json:"description,omitempty"`
	Labels      map[string]string `json:"labels,omitempty"`
	CreatedAt   time.Time         `json:"created_at"`
	ExpiresAt   time.Time         `json:"expires_at,omitempty"`
	RevokedAt   time.Time         `json:"revoked_at,omitempty"`
}

// IssuedToken returns token metadata and the one-time raw token secret.
type IssuedToken struct {
	Token TokenInfo
	Raw   string
}

func issuedTokenFromOnboarding(issued onboarding.IssuedToken) IssuedToken {
	return IssuedToken{
		Token: TokenInfo{
			MaxUses:     issued.Token.MaxUses,
			Uses:        issued.Token.Uses,
			Ephemeral:   issued.Token.Ephemeral,
			ID:          issued.Token.ID,
			Tenant:      issued.Token.Tenant,
			Description: issued.Token.Description,
			Labels:      issued.Token.Labels,
			CreatedAt:   issued.Token.CreatedAt,
			ExpiresAt:   issued.Token.ExpiresAt,
			RevokedAt:   issued.Token.RevokedAt,
		},
		Raw: issued.Raw,
	}
}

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

// CreateEnrollmentToken issues a short-lived, single-use enrollment token (fmenroll.*).
// Embedding applications must authorize the requested workload ID and tenant.
func (c *Controller) CreateEnrollmentToken(ctx context.Context, req EnrollmentTokenRequest) (IssuedToken, error) {
	if c.cfg.enrollment == nil {
		return IssuedToken{}, errors.New("controller: managed enrollment is disabled")
	}
	if err := c.requireLeader(); err != nil {
		return IssuedToken{}, err
	}
	svid, ids, err := c.enrollmentIdentity(ctx)
	if err != nil {
		return IssuedToken{}, err
	}
	if _, err := enrollmentWorkload(req.WorkloadID, svid, ids); err != nil {
		return IssuedToken{}, err
	}
	issued, err := c.onboarding.CreateEnrollment(ctx, onboarding.EnrollmentTokenRequest{
		Tenant:      req.Tenant,
		NodeName:    req.NodeName,
		WorkloadID:  req.WorkloadID,
		Description: req.Description,
		TTL:         req.TTL,
		Ephemeral:   req.Ephemeral,
	}, c.cfg.Cell)
	if err != nil {
		return IssuedToken{}, err
	}
	return issuedTokenFromOnboarding(issued), nil
}

// RevokeEnrollmentToken invalidates a token and prevents retrieval of a prior
// enrollment response. Use RevokeNode to remove an already enrolled workload.
func (c *Controller) RevokeEnrollmentToken(ctx context.Context, id string) error {
	if c.cfg.enrollment == nil {
		return errors.New("controller: managed enrollment is disabled")
	}
	if err := c.requireLeader(); err != nil {
		return err
	}
	return c.onboarding.RevokeEnrollment(ctx, id)
}
