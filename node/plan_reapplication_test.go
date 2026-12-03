package node

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/node/control"
	"github.com/fastabc/fastmesh/policy/apply"
	"github.com/fastabc/fastmesh/policy/snapshot"
	"github.com/fastabc/fastmesh/policy/verify"
)

func TestVerifyStoredPlanRejectsTamperedEnvelopeBody(t *testing.T) {
	_, signer, identity := historicalIdentities(t)
	envelope, origPlan, _ := historicalRecord(t, signer, "orders", identity)
	n, err := newPlanTestNode(t, Config{Identity: identity, ControllerAddrs: []string{"unused"}, AllowedControllerIDs: []string{signer.svid.ID.String()}, Tenant: origPlan.Tenant, StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.state.SaveNodeID(origPlan.NodeID); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	p, restoreNotAfter, err := n.verifyStoredPlan(ctx, envelope)
	if err != nil {
		t.Fatal(err)
	}
	if p.TopologyHash != "historical-topology" || !restoreNotAfter.IsZero() {
		t.Fatalf("unexpected decoded plan: hash=%q restoreNotAfter=%v", p.TopologyHash, restoreNotAfter)
	}
	envelope.Body[0] ^= 1
	if _, _, err := n.verifyStoredPlan(ctx, envelope); !errors.Is(err, verify.ErrVerificationFailed) {
		t.Fatalf("tampered body bypassed raw signature verification: %v", err)
	}
}

func TestLivePlanApplierSkipsDuplicateVerifyWhileColdRestoreVerifies(t *testing.T) {
	_, signer, identity := historicalIdentities(t)
	_, origPlan, response := historicalRecord(t, signer, "node-live", identity)
	dir := t.TempDir()
	n, err := newPlanTestNode(t, Config{
		Identity:             identity,
		ControllerAddrs:      []string{"unused"},
		AllowedControllerIDs: []string{signer.svid.ID.String()},
		Tenant:               origPlan.Tenant,
		StateDir:             dir,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.state.SaveNodeID(origPlan.NodeID); err != nil {
		t.Fatal(err)
	}
	recipient := model.NodeIdentity{Tenant: origPlan.Tenant, NodeID: origPlan.NodeID, Workload: identity.svid.ID}
	n.runtime.SetRecipient(recipient)

	var storedVerifyCalls atomic.Int32
	verifyWrap := func(ctx context.Context, env *snapshot.SignedEnvelope) (*model.Plan, time.Time, error) {
		storedVerifyCalls.Add(1)
		return n.verifyStoredPlan(ctx, env)
	}
	n.pipeline = apply.NewPipeline(n.state, verifyWrap, n.runtime.Publish)

	applier, err := control.NewPlanApplier(control.PlanApplierConfig{
		Recipient: recipient,
		Pipeline:  n.pipeline,
		HighWater: n.state.InputRevision,
		Verifier:  n.verifier,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := applier.AcceptFull(context.Background(), response); err != nil {
		t.Fatalf("live Full apply: %v", err)
	}
	if got := storedVerifyCalls.Load(); got != 0 {
		t.Fatalf("live verified apply triggered verifyStoredPlan %d times, want 0", got)
	}

	// Simulate cold disk recovery with a fresh pipeline on the same state directory.
	restored := apply.NewPipeline(n.state, verifyWrap, n.runtime.Publish)
	if _, err := restored.Restore(context.Background()); err != nil {
		t.Fatalf("cold Restore: %v", err)
	}
	if got := storedVerifyCalls.Load(); got != 1 {
		t.Fatalf("cold disk Restore triggered verifyStoredPlan %d times, want 1", got)
	}
}
