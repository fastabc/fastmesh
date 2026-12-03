package node

import (
	"context"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/internal/protocol/planwire"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/policy/snapshot"
	"github.com/fastabc/fastmesh/policy/verify"
)

func (n *Node) verifier(ctx context.Context) (verify.PayloadVerifier, error) {
	v, svid, err := n.payloadVerifier(ctx)
	if err != nil {
		return verify.PayloadVerifier{}, err
	}
	if svid.ID != n.runtime.Recipient().Workload {
		return verify.PayloadVerifier{}, ErrDenied
	}
	return v, nil
}

func (n *Node) payloadVerifier(ctx context.Context) (verify.PayloadVerifier, spiffe.SVID, error) {
	if err := ctx.Err(); err != nil {
		return verify.PayloadVerifier{}, spiffe.SVID{}, err
	}
	if n.x509Source != nil {
		roots, svid, err := n.x509Source.BundlePool()
		if err != nil {
			return verify.PayloadVerifier{}, spiffe.SVID{}, err
		}
		return verify.PayloadVerifier{Roots: roots, TrustDomain: svid.ID.TrustDomain(), AllowedControllerIDs: n.cfg.AllowedControllerIDs}, svid, nil
	}
	svid, err := n.cfg.Identity.GetSVID(ctx)
	if err != nil {
		return verify.PayloadVerifier{}, spiffe.SVID{}, err
	}
	roots, err := spiffe.BundlePool(svid)
	if err != nil {
		return verify.PayloadVerifier{}, spiffe.SVID{}, err
	}
	return verify.PayloadVerifier{Roots: roots, TrustDomain: svid.ID.TrustDomain(), AllowedControllerIDs: n.cfg.AllowedControllerIDs}, svid, nil
}

// verifyStoredPlan reconstructs execution state solely from the persisted
// SignedEnvelope on startup recovery, preserving any historical signer deadline.
func (n *Node) verifyStoredPlan(ctx context.Context, envelope *snapshot.SignedEnvelope) (*model.Plan, time.Time, error) {
	if envelope == nil {
		return nil, time.Time{}, model.ErrInvalid
	}
	v, svid, err := n.payloadVerifier(ctx)
	if err != nil {
		return nil, time.Time{}, err
	}
	restoreNotAfter, err := verify.StoredPlanBody(ctx, envelope.TypeURL, envelope.Body, envelope.Signature, v)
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
	recipient := model.NodeIdentity{Tenant: n.cfg.Tenant, NodeID: id, Workload: svid.ID}
	// Expired input can be restored without admitting new connections. Check
	// every other header invariant while preserving its original deadline.
	if err := verify.PlanRecipient(p, recipient, highWater, p.NotAfter.Add(-time.Nanosecond)); err != nil {
		return nil, time.Time{}, err
	}
	return &p, restoreNotAfter, nil
}
