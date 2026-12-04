package model

import (
	"crypto/x509"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

const TrustBundleKind = "mesh.TrustBundle"

// TrustBundle registers X.509 trust roots for a federated SPIFFE trust domain
// within a tenant so the control plane can project them least-privilege into
// signed Plans.
type TrustBundle struct {
	Tenant      string               `json:"tenant"`
	TrustDomain spiffeid.TrustDomain `json:"trust_domain"`
	Roots       [][]byte             `json:"roots"`
}

func (b TrustBundle) Validate() error {
	if !ExactName(b.Tenant) || b.TrustDomain.IsZero() || len(b.Roots) == 0 {
		return ErrInvalid
	}
	for _, der := range b.Roots {
		if len(der) == 0 {
			return ErrInvalid
		}
		if _, err := x509.ParseCertificate(der); err != nil {
			return ErrInvalid
		}
	}
	return nil
}

// PlanTrustBundle carries a federated trust domain's X.509 root certificates
// projected into a signed Plan for cross-trust-domain mTLS verification.
type PlanTrustBundle struct {
	TrustDomain spiffeid.TrustDomain `json:"trust_domain"`
	Roots       [][]byte             `json:"roots"`
}

func (b PlanTrustBundle) Validate() error {
	if b.TrustDomain.IsZero() || len(b.Roots) == 0 {
		return ErrInvalid
	}
	for _, der := range b.Roots {
		if len(der) == 0 {
			return ErrInvalid
		}
		if _, err := x509.ParseCertificate(der); err != nil {
			return ErrInvalid
		}
	}
	return nil
}
