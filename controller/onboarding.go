package controller

import (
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
