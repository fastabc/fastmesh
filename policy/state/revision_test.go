package state

import (
	"errors"
	"testing"
)

func TestInputRevisionFollowsDurableDecisionAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	st := openState(t, dir)
	env := sampleEnvelope("sha256:rev100")
	if err := st.SaveApplyPending(env, 100); err != nil {
		t.Fatal(err)
	}
	st = reopenState(t, st, dir)
	if got, err := st.InputRevision(); err != nil || got != 0 {
		t.Fatalf("pending raised watermark: %d %v", got, err)
	}
	if err := st.CommitApply(); err != nil {
		t.Fatal(err)
	}
	st = reopenState(t, st, dir)
	if got, err := st.InputRevision(); err != nil || got != 100 {
		t.Fatalf("committed decision lost: %d %v", got, err)
	}
	journal, err := st.LoadApplyJournal()
	if err != nil || journal.InputRevision != 100 {
		t.Fatalf("journal watermark: %+v %v", journal, err)
	}
	if err := st.CompleteApply(); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveApplyPending(sampleEnvelope("sha256:rev98"), 98); !errors.Is(err, ErrRevisionRegression) {
		t.Fatalf("rollback accepted: %v", err)
	}
}
