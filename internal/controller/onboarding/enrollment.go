package onboarding

import (
	"context"
	"crypto"
	"crypto/x509"
	"time"

	eproto "github.com/fastabc/fastmesh/internal/protocol/enrollment"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// EnrollmentTokenRequest identifies the workload authorized to enroll with a CSR.
type EnrollmentTokenRequest struct {
	Tenant, NodeName, WorkloadID string
	Description                  string
	TTL                          time.Duration
	Ephemeral                    bool
}

// EnrollmentIdentity holds the server-assigned identity and cell of an enrollment token.
type EnrollmentIdentity struct {
	NodeName   string `json:"node_name"`
	WorkloadID string `json:"workload_id"`
	Cell       string `json:"cell,omitempty"`
}

// CreateEnrollment issues an expiring enrollment token (fmenroll.*) restricted
// to one registered public key and the controller cell that created it. It
// cannot authorize pre-provisioned registration.
func (m *Manager) CreateEnrollment(ctx context.Context, req EnrollmentTokenRequest, cell string) (IssuedToken, error) {
	if req.Tenant == "" {
		req.Tenant = model.DefaultTenant
	}
	id, err := spiffeid.FromString(req.WorkloadID)
	if err != nil || id.String() != req.WorkloadID || !model.ExactName(req.Tenant) || !model.ExactName(req.NodeName) || req.TTL < 0 || req.TTL > time.Hour {
		return IssuedToken{}, model.ErrInvalid
	}
	if req.TTL == 0 {
		req.TTL = 15 * time.Minute
	}
	return m.create(ctx, RegistrationTokenRequest{
		Tenant: req.Tenant, Description: req.Description, TTL: req.TTL, MaxUses: 1, Ephemeral: req.Ephemeral,
	}, &EnrollmentIdentity{NodeName: req.NodeName, WorkloadID: id.String(), Cell: cell})
}

type managedEnrollment struct {
	cell  string
	key   crypto.PublicKey
	issue func(context.Context, string, crypto.PublicKey) ([][]byte, error)
}

// Enroll proves possession of the CSR key and commits the Node, token use, and
// certificate chain in one transaction. A retry with the same key returns the
// committed chain. The issuer may be called again if commits race.
func (m *Manager) Enroll(
	ctx context.Context, raw, cell string, csr *x509.CertificateRequest,
	build func(Token, EnrollmentIdentity) (model.Node, error),
	issue func(context.Context, string, crypto.PublicKey) ([][]byte, error),
) (model.Node, [][]byte, error) {
	if csr == nil || csr.CheckSignature() != nil {
		return model.Node{}, nil, model.ErrInvalid
	}
	spki, err := x509.MarshalPKIXPublicKey(csr.PublicKey)
	if err != nil {
		return model.Node{}, nil, model.ErrInvalid
	}
	return m.commit(ctx, raw, "", eproto.KeyID(spki), &managedEnrollment{cell: cell, key: csr.PublicKey, issue: issue},
		func(tok storedToken) (model.Node, error) { return build(tok.Token, *tok.Managed) })
}
