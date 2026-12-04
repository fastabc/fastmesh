package node

import (
	"context"
	"crypto/x509"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/internal/plansign"
	"github.com/fastabc/fastmesh/internal/protocol/planwire"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func (n *Node) verifier(ctx context.Context) (plansign.PayloadVerifier, error) {
	v, svid, err := n.payloadVerifier(ctx)
	if err != nil {
		return plansign.PayloadVerifier{}, err
	}
	if svid.ID != n.runtime.Recipient().WorkloadID {
		return plansign.PayloadVerifier{}, ErrDenied
	}
	return v, nil
}

func (n *Node) payloadVerifier(ctx context.Context) (plansign.PayloadVerifier, spiffe.SVID, error) {
	if err := ctx.Err(); err != nil {
		return plansign.PayloadVerifier{}, spiffe.SVID{}, err
	}
	roots, svid, err := n.x509Source.BundlePool()
	if err != nil {
		return plansign.PayloadVerifier{}, spiffe.SVID{}, err
	}
	var rootsForTD func(spiffeid.TrustDomain) (*x509.CertPool, error)
	if len(svid.FederatedBundles) > 0 {
		bundleSet, err := spiffe.BundleSet(svid)
		if err != nil {
			return plansign.PayloadVerifier{}, spiffe.SVID{}, err
		}
		rootsForTD = func(td spiffeid.TrustDomain) (*x509.CertPool, error) {
			b, err := bundleSet.GetX509BundleForTrustDomain(td)
			if err != nil {
				return nil, err
			}
			pool := x509.NewCertPool()
			for _, cert := range b.X509Authorities() {
				pool.AddCert(cert)
			}
			return pool, nil
		}
	}
	return plansign.PayloadVerifier{
		Roots:                roots,
		RootsForTrustDomain:  rootsForTD,
		TrustDomain:          svid.ID.TrustDomain(),
		AllowedControllerIDs: n.cfg.AllowedControllerIDs,
	}, svid, nil
}

// verifyStoredPlan reconstructs execution state solely from the persisted
// SignedEnvelope on startup recovery, preserving any historical signer deadline.
func (n *Node) verifyStoredPlan(ctx context.Context, envelope *plansign.SignedEnvelope) (*model.Plan, time.Time, error) {
	if envelope == nil {
		return nil, time.Time{}, model.ErrInvalid
	}
	v, svid, err := n.payloadVerifier(ctx)
	if err != nil {
		return nil, time.Time{}, err
	}
	restoreNotAfter, err := plansign.StoredPlanBody(ctx, envelope.TypeURL, envelope.Body, envelope.Signature, v)
	if err != nil {
		return nil, time.Time{}, err
	}
	p, err := planwire.DecodePlanBody(envelope.Body)
	if err != nil {
		return nil, time.Time{}, err
	}
	id, err := n.state.LoadNodeID()
	if err != nil {
		return nil, time.Time{}, err
	}
	if svid.ID.IsZero() {
		return nil, time.Time{}, spiffe.ErrInvalidSVID
	}
	highWater, err := n.state.InputRevision()
	if err != nil {
		return nil, time.Time{}, err
	}
	recipient := model.NodeIdentity{Tenant: n.cfg.Tenant, NodeID: id, WorkloadID: svid.ID}
	// Expired input can be restored without admitting new connections. Check
	// every other header invariant while preserving its original deadline.
	if err := plansign.PlanRecipient(p, recipient, highWater, p.NotAfter.Add(-time.Nanosecond)); err != nil {
		return nil, time.Time{}, err
	}
	return &p, restoreNotAfter, nil
}
