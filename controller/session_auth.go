package controller

import (
	"context"
	"crypto/x509"

	"github.com/fastabc/fastmesh/internal/controller/sessionauth"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// AuthorizeOptions configures host-facing node session authorization.
type AuthorizeOptions struct {
	// Tenant, when non-empty, requires the enrolled node to belong to Tenant.
	Tenant string
	// StrictMTLS forces mTLS peer SVID verification even if Controller runs in
	// DevInsecure mode.
	StrictMTLS bool
	// TouchContact refreshes an ephemeral node's LastContact timestamp using
	// the controller's throttled contact interval.
	TouchContact bool
}

// PeerIdentity holds the verified mTLS SPIFFE ID and certificate chain of a
// caller on a controller gRPC session.
type PeerIdentity struct {
	ID        spiffeid.ID
	CertChain []*x509.Certificate
}

// AuthorizeSession verifies that the incoming mTLS peer owns the active,
// non-disabled nodeID enrolled in this controller's cell, enforcing opts.Tenant,
// opts.StrictMTLS, and optional ephemeral LastContact updates.
func (c *Controller) AuthorizeSession(ctx context.Context, nodeID string, opts AuthorizeOptions) (model.Node, error) {
	if opts.Tenant != "" && !model.ExactName(opts.Tenant) {
		return model.Node{}, status.Error(codes.InvalidArgument, "invalid tenant")
	}
	return c.sessionauth.AuthorizeWithOptions(ctx, nodeID, opts.Tenant, opts.StrictMTLS, opts.TouchContact)
}

// AuthenticatePeer extracts and validates the calling mTLS peer's SPIFFE ID,
// trust domain, and certificate chain for host RPCs that do not carry a nodeID.
func (c *Controller) AuthenticatePeer(ctx context.Context) (PeerIdentity, error) {
	id, chain, err := sessionauth.PeerCertChain(ctx)
	if err != nil {
		return PeerIdentity{}, err
	}
	if c.cfg.TrustDomain != "" && id.TrustDomain().String() != c.cfg.TrustDomain {
		return PeerIdentity{}, status.Errorf(codes.PermissionDenied, "peer trust domain %q does not match %q", id.TrustDomain().String(), c.cfg.TrustDomain)
	}
	return PeerIdentity{
		ID:        id,
		CertChain: chain,
	}, nil
}
