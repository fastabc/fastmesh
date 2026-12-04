package pipeline

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/node/state"
	"github.com/fastabc/fastmesh/internal/plansign"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/test/fixture"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func testPlan(rev int64, hash string) (*plansign.SignedEnvelope, *model.Plan) {
	p := &model.Plan{
		Tenant:        "default",
		NodeID:        "node-1",
		WorkloadID:    spiffeid.RequireFromString("spiffe://example.org/workload/orders"),
		InputRevision: rev,
		NotAfter:      time.Now().Add(5 * time.Minute),
		TopologyHash:  hash,
	}
	env := &plansign.SignedEnvelope{
		Version:      plansign.EnvelopeVersion,
		TypeURL:      model.PlanTypeURL,
		TopologyHash: hash,
		Body:         []byte(`{"header":{"topology_hash":"` + hash + `"}}`),
	}
	return env, p
}

func seedLastGood(t *testing.T, st *state.Store, env *plansign.SignedEnvelope, rev int64) {
	t.Helper()
	if err := st.SaveApplyPending(env, rev); err != nil {
		t.Fatalf("SaveApplyPending: %v", err)
	}
	if err := st.CommitApply(); err != nil {
		t.Fatalf("CommitApply: %v", err)
	}
	if err := st.CompleteApply(); err != nil {
		t.Fatalf("CompleteApply: %v", err)
	}
}

func TestCommitStoresCurrentAndPersistsLastGood(t *testing.T) {
	dir := t.TempDir()
	st := fixture.OpenState(t, dir)
	var published string
	p := NewPipeline(st, nil, func(_ context.Context, _ *plansign.SignedEnvelope, plan *model.Plan, _ time.Time) error {
		published = plan.TopologyHash
		return nil
	})
	env, plan := testPlan(1, "sha256:r1")
	if err := p.Commit(context.Background(), env, plan); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if published != "sha256:r1" {
		t.Fatalf("published = %q, want sha256:r1", published)
	}
	cur := p.Current()
	if cur == nil || cur.TopologyHash != "sha256:r1" || cur.InputRevision != 1 {
		t.Fatalf("Current() = %+v", cur)
	}
	got, err := st.LoadLastGood()
	if err != nil || got.TopologyHash != "sha256:r1" {
		t.Fatalf("LoadLastGood = (%+v, %v)", got, err)
	}
}

func TestCommitRejectsRevisionRegression(t *testing.T) {
	p := NewPipeline(nil, nil, nil)
	env2, plan2 := testPlan(2, "sha256:r2")
	if err := p.Commit(context.Background(), env2, plan2); err != nil {
		t.Fatal(err)
	}
	env1, plan1 := testPlan(1, "sha256:r1")
	if err := p.Commit(context.Background(), env1, plan1); !errors.Is(err, state.ErrRevisionRegression) {
		t.Fatalf("Commit regressed revision = %v, want ErrRevisionRegression", err)
	}
	if p.Current().TopologyHash != "sha256:r2" {
		t.Fatalf("Current() mutated on regression: %+v", p.Current())
	}
}

func TestCommitPublishFailureAfterDecisionRequiresForwardRecovery(t *testing.T) {
	dir := t.TempDir()
	st := fixture.OpenState(t, dir)
	oldEnv, oldPlan := testPlan(1, "sha256:old")
	seedLastGood(t, st, oldEnv, oldPlan.InputRevision)

	boom := errors.New("publish failed")
	p := NewPipeline(st, nil, func(context.Context, *plansign.SignedEnvelope, *model.Plan, time.Time) error {
		return boom
	})
	targetEnv, targetPlan := testPlan(2, "sha256:target")
	err := p.Commit(context.Background(), targetEnv, targetPlan)
	if !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("Commit error = %v, want ErrRecoveryRequired", err)
	}
	if p.Current() != nil {
		t.Fatalf("Current() advanced despite publish failure: %+v", p.Current())
	}
	journal, err := st.LoadApplyJournal()
	if err != nil || journal.Decision != state.ApplyDecisionCommitted {
		t.Fatalf("journal = (%+v, %v), want committed", journal, err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	var restoredHash string
	restored := NewPipeline(
		fixture.OpenState(t, dir),
		func(_ context.Context, env *plansign.SignedEnvelope) (*model.Plan, time.Time, error) {
			return targetPlan, time.Time{}, nil
		},
		func(_ context.Context, _ *plansign.SignedEnvelope, plan *model.Plan, _ time.Time) error {
			restoredHash = plan.TopologyHash
			return nil
		},
	)
	got, err := restored.Restore(context.Background())
	if err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if got == nil || got.TopologyHash != targetPlan.TopologyHash || restoredHash != targetPlan.TopologyHash {
		t.Fatalf("Restore = (%+v, published=%q), want %q", got, restoredHash, targetPlan.TopologyHash)
	}
}

func TestCommitDoesNotExposePlanWhenPersistFails(t *testing.T) {
	base := t.TempDir()
	st := fixture.OpenState(t, base)
	if err := os.Mkdir(filepath.Join(base, "state.json"), 0o700); err != nil {
		t.Fatal(err)
	}
	published := 0
	p := NewPipeline(st, nil, func(context.Context, *plansign.SignedEnvelope, *model.Plan, time.Time) error {
		published++
		return nil
	})
	env, plan := testPlan(1, "sha256:r1")
	if err := p.Commit(context.Background(), env, plan); err == nil {
		t.Fatal("Commit() = nil, want persistence error")
	}
	if p.Current() != nil || published != 0 {
		t.Fatalf("published=%d current=%+v, want 0/nil", published, p.Current())
	}
}

func TestWaitBlocksUntilCommitFinishes(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	p := NewPipeline(fixture.OpenState(t, t.TempDir()), nil, func(context.Context, *plansign.SignedEnvelope, *model.Plan, time.Time) error {
		close(started)
		<-release
		return nil
	})
	env, plan := testPlan(1, "sha256:wait")
	done := make(chan error, 1)
	go func() { done <- p.Commit(context.Background(), env, plan) }()
	<-started
	waitDone := make(chan struct{})
	go func() {
		p.Wait()
		close(waitDone)
	}()
	select {
	case <-waitDone:
		t.Fatal("Wait returned while Commit was active")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	select {
	case <-waitDone:
	case <-time.After(time.Second):
		t.Fatal("Wait did not return after Commit")
	}
}

// TestRestoreSixStateMatrix covers the P5 6-state startup recovery matrix:
// 1. empty dir
// 2. pending with intact last-good (and pending with missing payload)
// 3. committed with intact payload
// 4. committed or last-good with missing referenced payload
// 5. historical signer verifiable but expired (preserves restoreNotAfter)
// 6. unversioned state dir or unknown state version -> ErrUnsupportedStateFormat
func TestRestoreSixStateMatrix(t *testing.T) {
	t.Run("1-empty-dir", func(t *testing.T) {
		p := NewPipeline(fixture.OpenState(t, t.TempDir()), nil, nil)
		got, err := p.Restore(context.Background())
		if err != nil || got != nil || p.Current() != nil {
			t.Fatalf("Restore(empty) = (%+v, %v), want (nil, nil)", got, err)
		}
	})

	t.Run("2a-pending-discards-and-restores-last-good", func(t *testing.T) {
		st := fixture.OpenState(t, t.TempDir())
		oldEnv, oldPlan := testPlan(1, "sha256:old")
		pendingEnv, _ := testPlan(2, "sha256:pending")
		seedLastGood(t, st, oldEnv, 1)
		if err := st.SaveApplyPending(pendingEnv, 2); err != nil {
			t.Fatal(err)
		}
		p := NewPipeline(st, func(_ context.Context, env *plansign.SignedEnvelope) (*model.Plan, time.Time, error) {
			if env.TopologyHash != oldEnv.TopologyHash {
				t.Fatalf("verified %q, want old %q", env.TopologyHash, oldEnv.TopologyHash)
			}
			return oldPlan, time.Time{}, nil
		}, nil)
		got, err := p.Restore(context.Background())
		if err != nil || got == nil || got.TopologyHash != oldEnv.TopologyHash || got.InputRevision != 1 {
			t.Fatalf("Restore(pending) = (%+v, %v), want old", got, err)
		}
		if _, err := st.LoadApplyJournal(); !errors.Is(err, state.ErrNotFound) {
			t.Fatalf("journal after Restore = %v, want ErrNotFound", err)
		}
	})

	t.Run("2b-pending-missing-payload-falls-back-to-last-good", func(t *testing.T) {
		dir := t.TempDir()
		st := fixture.OpenState(t, dir)
		oldEnv, oldPlan := testPlan(1, "sha256:r1")
		pendingEnv, _ := testPlan(2, "sha256:r2")
		seedLastGood(t, st, oldEnv, 1)
		if err := st.SaveApplyPending(pendingEnv, 2); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(filepath.Join(dir, "plan-2.json.gz")); err != nil {
			t.Fatal(err)
		}
		p := NewPipeline(st, func(_ context.Context, _ *plansign.SignedEnvelope) (*model.Plan, time.Time, error) {
			return oldPlan, time.Time{}, nil
		}, nil)
		got, err := p.Restore(context.Background())
		if err != nil || got == nil || got.TopologyHash != "sha256:r1" {
			t.Fatalf("Restore(pending missing) = (%+v, %v), want sha256:r1", got, err)
		}
	})

	t.Run("3-committed-rolls-forward-and-checkpoints", func(t *testing.T) {
		st := fixture.OpenState(t, t.TempDir())
		targetEnv, targetPlan := testPlan(3, "sha256:committed")
		if err := st.SaveApplyPending(targetEnv, 3); err != nil {
			t.Fatal(err)
		}
		if err := st.CommitApply(); err != nil {
			t.Fatal(err)
		}
		p := NewPipeline(st, func(_ context.Context, _ *plansign.SignedEnvelope) (*model.Plan, time.Time, error) {
			return targetPlan, time.Time{}, nil
		}, nil)
		got, err := p.Restore(context.Background())
		if err != nil || got == nil || got.TopologyHash != "sha256:committed" || got.InputRevision != 3 {
			t.Fatalf("Restore(committed) = (%+v, %v)", got, err)
		}
		if _, err := st.LoadApplyJournal(); !errors.Is(err, state.ErrNotFound) {
			t.Fatalf("journal not checkpointed: %v", err)
		}
	})

	t.Run("4a-committed-missing-payload-fails-and-preserves-state", func(t *testing.T) {
		dir := t.TempDir()
		st := fixture.OpenState(t, dir)
		targetEnv, _ := testPlan(1, "sha256:r1")
		if err := st.SaveApplyPending(targetEnv, 1); err != nil {
			t.Fatal(err)
		}
		if err := st.CommitApply(); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(filepath.Join(dir, "plan-1.json.gz")); err != nil {
			t.Fatal(err)
		}
		p := NewPipeline(st, nil, nil)
		got, err := p.Restore(context.Background())
		if !errors.Is(err, state.ErrMissingPayload) || got != nil || p.Current() != nil {
			t.Fatalf("Restore(committed missing) = (%+v, %v), want ErrMissingPayload", got, err)
		}
	})

	t.Run("4b-last-good-missing-payload-fails-and-preserves-state", func(t *testing.T) {
		dir := t.TempDir()
		st := fixture.OpenState(t, dir)
		env, _ := testPlan(1, "sha256:r1")
		seedLastGood(t, st, env, 1)
		if err := os.Remove(filepath.Join(dir, "plan-1.json.gz")); err != nil {
			t.Fatal(err)
		}
		p := NewPipeline(st, nil, nil)
		got, err := p.Restore(context.Background())
		if !errors.Is(err, state.ErrMissingPayload) || got != nil || p.Current() != nil {
			t.Fatalf("Restore(last-good missing) = (%+v, %v), want ErrMissingPayload", got, err)
		}
	})

	t.Run("5-historical-signer-preserves-expired-restore-deadline", func(t *testing.T) {
		st := fixture.OpenState(t, t.TempDir())
		env, plan := testPlan(4, "sha256:hist")
		seedLastGood(t, st, env, 4)
		expired := time.Now().Add(-time.Minute)
		var gotDeadline time.Time
		p := NewPipeline(
			st,
			func(_ context.Context, _ *plansign.SignedEnvelope) (*model.Plan, time.Time, error) {
				return plan, expired, nil
			},
			func(_ context.Context, _ *plansign.SignedEnvelope, _ *model.Plan, restoreNotAfter time.Time) error {
				gotDeadline = restoreNotAfter
				return nil
			},
		)
		got, err := p.Restore(context.Background())
		if err != nil || got == nil || !got.RestoreNotAfter.Equal(expired) || !gotDeadline.Equal(expired) {
			t.Fatalf("Restore(historical) = (%+v, published=%v, err=%v), want deadline %v", got, gotDeadline, err, expired)
		}
	})

	t.Run("6-unsupported-format-returns-ErrUnsupportedStateFormat", func(t *testing.T) {
		unversionedDir := t.TempDir()
		existingFile := filepath.Join(unversionedDir, "node-id")
		if err := os.WriteFile(existingFile, []byte("node-old\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if st, err := state.Open(unversionedDir); !errors.Is(err, state.ErrUnsupportedStateFormat) {
			if st != nil {
				_ = st.Close()
			}
			t.Fatalf("state.Open(unversioned) = %v, want ErrUnsupportedStateFormat", err)
		}
		if _, statErr := os.Stat(existingFile); statErr != nil {
			t.Fatalf("existing file was removed: %v", statErr)
		}

		dir := t.TempDir()
		st := fixture.OpenState(t, dir)
		statePath := filepath.Join(dir, "state.json")
		if err := os.WriteFile(statePath, []byte(`{"version":99}`), 0o600); err != nil {
			t.Fatal(err)
		}
		p := NewPipeline(st, nil, nil)
		got, err := p.Restore(context.Background())
		if !errors.Is(err, state.ErrUnsupportedStateFormat) || got != nil || p.Current() != nil {
			t.Fatalf("Restore(unknown version) = (%+v, %v), want ErrUnsupportedStateFormat", got, err)
		}
		if _, statErr := os.Stat(statePath); statErr != nil {
			t.Fatalf("state file was removed: %v", statErr)
		}
	})
}

func TestSentinelMessagesUsePackagePrefix(t *testing.T) {
	for err, want := range map[error]string{ErrRecoveryRequired: "pipeline: committed revision requires recovery"} {
		if err.Error() != want {
			t.Errorf("%q, want %q", err, want)
		}
	}
}
