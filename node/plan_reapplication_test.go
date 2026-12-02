package node

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/fastabc/fastmesh/internal/nodesession"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/node/control"
	"github.com/fastabc/fastmesh/policy/apply"
	"github.com/fastabc/fastmesh/policy/snapshot"
	"github.com/fastabc/fastmesh/policy/verify"
)

func TestAuthenticatedStoredPlanReapplicationPreservesPointer(t *testing.T) {
	_, signer, identity := historicalIdentities(t)
	record, _ := historicalRecord(t, signer, "orders", identity)
	n, err := newPlanTestNode(t, Config{Identity: identity, ControllerAddrs: []string{"unused"}, AllowedControllerIDs: []string{signer.svid.ID.String()}, Tenant: record.Tenant, StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.state.SaveNodeID(record.NodeID); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	record.MeshPlan, err = n.verifyStoredPlan(ctx, record)
	if err != nil {
		t.Fatal(err)
	}
	p, err := n.verifyStoredPlan(ctx, record)
	if err != nil {
		t.Fatal(err)
	}
	if p != record.MeshPlan {
		t.Fatal("verified equal execution input replaced its pointer")
	}
	record.MeshPlan.Hash = "tampered parsed state"
	p, err = n.verifyStoredPlan(ctx, record)
	if err != nil {
		t.Fatal(err)
	}
	if p == record.MeshPlan || p.Hash != "historical-topology" {
		t.Fatal("parsed tampering bypassed raw reconstruction")
	}
	record.MeshPlan = p
	record.MeshPlan.RestoreNotAfter = p.NotAfter
	p, err = n.verifyStoredPlan(ctx, record)
	if err != nil {
		t.Fatal(err)
	}
	if p == record.MeshPlan || !p.RestoreNotAfter.IsZero() {
		t.Fatal("parsed restoration deadline bypassed reconstruction")
	}
	record.MeshPlan = p
	record.MeshPlanEnvelope.Body[0] ^= 1
	if _, err := n.verifyStoredPlan(ctx, record); !errors.Is(err, verify.ErrVerificationFailed) {
		t.Fatalf("pointer reuse bypassed raw signature verification: %v", err)
	}
	if record.MeshPlan.TypeURL != model.PlanTypeURL {
		t.Fatal("reapplication changed contract")
	}
}

func TestLivePlanApplierSkipsDuplicateVerifyWhileColdRestoreVerifies(t *testing.T) {
	_, signer, identity := historicalIdentities(t)
	record, response := historicalRecord(t, signer, "node-live", identity)
	dir := t.TempDir()
	n, err := newPlanTestNode(t, Config{
		Identity:             identity,
		ControllerAddrs:      []string{"unused"},
		AllowedControllerIDs: []string{signer.svid.ID.String()},
		Tenant:               record.Tenant,
		StateDir:             dir,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.state.SaveNodeID(record.NodeID); err != nil {
		t.Fatal(err)
	}
	recipient := nodesession.Session{Tenant: record.Tenant, NodeID: record.NodeID, Workload: identity.svid.ID}
	n.runtime.SetRecipient(recipient)

	var storedVerifyCalls atomic.Int32
	n.runtime.SetStoredPlanVerifier(func(ctx context.Context, snap *snapshot.Snapshot) (*model.Plan, error) {
		storedVerifyCalls.Add(1)
		return n.verifyStoredPlan(ctx, snap)
	})

	applier, err := control.NewPlanApplier(control.PlanApplierConfig{
		Recipient: recipient,
		Pipeline:  n.pipeline,
		HighWater: n.state.InputRevision,
		Verifier:  n.verifier,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := applier.Full(context.Background(), response); err != nil {
		t.Fatalf("live Full apply: %v", err)
	}
	if got := storedVerifyCalls.Load(); got != 0 {
		t.Fatalf("live verified apply triggered verifyStoredPlan %d times, want 0", got)
	}

	// Simulate cold disk recovery with a fresh pipeline on the same state directory.
	restored := apply.NewPipeline(apply.NewHolder(), n.state)
	restored.AddCommitHook(n.runtime)
	if _, err := restored.Restore(); err != nil {
		t.Fatalf("cold Restore: %v", err)
	}
	if got := storedVerifyCalls.Load(); got != 1 {
		t.Fatalf("cold disk Restore triggered verifyStoredPlan %d times, want 1", got)
	}
}
