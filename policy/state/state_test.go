package state

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/fastabc/fastmesh/policy/snapshot"
)

func sampleSnapshot() *snapshot.Snapshot {
	return &snapshot.Snapshot{
		Tenant:   "default",
		NodeID:   "node-1",
		Revision: "sha256:abc",
		Resources: []snapshot.Resource{
			{Ref: snapshot.ResourceRef{Tenant: "default", Type: snapshot.ResourceType("route"), Name: "home"}, Data: []byte(`{"path":"/"}`)},
		},
	}
}

func commitLastGood(t *testing.T, s *Store, snap *snapshot.Snapshot) {
	t.Helper()
	if err := s.SaveApplyPending(snap); err != nil {
		t.Fatalf("SaveApplyPending: %v", err)
	}
	if err := s.CommitApply(); err != nil {
		t.Fatalf("CommitApply: %v", err)
	}
	if err := s.CompleteApply(); err != nil {
		t.Fatalf("CompleteApply: %v", err)
	}
}

func TestSaveLoadLastGoodRoundTrip(t *testing.T) {
	dir := t.TempDir()
	s := openState(t, dir)
	want := sampleSnapshot()
	commitLastGood(t, s, want)
	got, err := s.LoadLastGood()
	if err != nil {
		t.Fatalf("LoadLastGood: %v", err)
	}
	if got.Revision != want.Revision || got.NodeID != want.NodeID {
		t.Errorf("loaded = %+v, want revision %q node %q", got, want.Revision, want.NodeID)
	}
	if len(got.Resources) != 1 || got.Resources[0].Ref.Name != "home" {
		t.Errorf("loaded resources = %+v, want one route 'home'", got.Resources)
	}
	assertMode(t, filepath.Join(dir, stateFile), 0o600)
	assertMode(t, filepath.Join(dir, "plan-1.json.gz"), 0o600)
	assertMode(t, dir, 0o700)
}

func TestLoadLastGoodMissingReturnsNotFound(t *testing.T) {
	s := openState(t, t.TempDir())
	_, err := s.LoadLastGood()
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("LoadLastGood on empty dir = %v, want ErrNotFound", err)
	}
}

func TestCompleteApplyOverwritesLastGood(t *testing.T) {
	s := openState(t, t.TempDir())
	commitLastGood(t, s, sampleSnapshot())
	second := sampleSnapshot()
	second.Revision = "sha256:def"
	commitLastGood(t, s, second)
	got, err := s.LoadLastGood()
	if err != nil {
		t.Fatalf("LoadLastGood: %v", err)
	}
	if got.Revision != "sha256:def" {
		t.Errorf("revision = %q, want sha256:def", got.Revision)
	}
}

func TestApplyJournalSelectsOnlyCommittedTargetAsLastGood(t *testing.T) {
	dir := t.TempDir()
	s := openState(t, dir)
	old := sampleSnapshot()
	old.Revision = "sha256:old"
	target := sampleSnapshot()
	target.Revision = "sha256:target"
	commitLastGood(t, s, old)
	if err := s.SaveApplyPending(target); err != nil {
		t.Fatalf("SaveApplyPending: %v", err)
	}

	got, err := s.LoadLastGood()
	if err != nil {
		t.Fatalf("LoadLastGood(pending): %v", err)
	}
	if got.Revision != old.Revision {
		t.Fatalf("pending journal selected revision %q, want old last-good %q", got.Revision, old.Revision)
	}
	journal, err := s.LoadApplyJournal()
	if err != nil {
		t.Fatalf("LoadApplyJournal(pending): %v", err)
	}
	if journal.Decision != ApplyDecisionPending || journal.Snapshot.Revision != target.Revision {
		t.Fatalf("pending journal = %+v, want target %q", journal, target.Revision)
	}

	if err := s.CommitApply(); err != nil {
		t.Fatalf("CommitApply: %v", err)
	}
	got, err = s.LoadLastGood()
	if err != nil {
		t.Fatalf("LoadLastGood(committed): %v", err)
	}
	if got.Revision != target.Revision {
		t.Fatalf("committed journal selected revision %q, want target %q", got.Revision, target.Revision)
	}
	journal, err = s.LoadApplyJournal()
	if err != nil {
		t.Fatalf("LoadApplyJournal(committed): %v", err)
	}
	if journal.Decision != ApplyDecisionCommitted {
		t.Fatalf("journal decision = %q, want committed", journal.Decision)
	}
	if err := s.CompleteApply(); err != nil {
		t.Fatalf("CompleteApply: %v", err)
	}
	if _, err := s.LoadApplyJournal(); !errors.Is(err, ErrNotFound) {
		t.Fatalf("LoadApplyJournal after completion = %v, want ErrNotFound", err)
	}
	got, err = s.LoadLastGood()
	if err != nil {
		t.Fatalf("LoadLastGood(completed): %v", err)
	}
	if got.Revision != target.Revision {
		t.Fatalf("completed last-good revision = %q, want %q", got.Revision, target.Revision)
	}
}

func TestClearPendingApplyJournalPreservesOldLastGood(t *testing.T) {
	s := openState(t, t.TempDir())
	old := sampleSnapshot()
	old.Revision = "sha256:old"
	target := sampleSnapshot()
	target.Revision = "sha256:target"
	commitLastGood(t, s, old)
	if err := s.SaveApplyPending(target); err != nil {
		t.Fatal(err)
	}
	if err := s.ClearApplyJournal(); err != nil {
		t.Fatalf("ClearApplyJournal: %v", err)
	}
	if _, err := s.LoadApplyJournal(); !errors.Is(err, ErrNotFound) {
		t.Fatalf("LoadApplyJournal after clear = %v, want ErrNotFound", err)
	}
	got, err := s.LoadLastGood()
	if err != nil {
		t.Fatal(err)
	}
	if got.Revision != old.Revision {
		t.Fatalf("last-good revision = %q, want %q", got.Revision, old.Revision)
	}
}

func TestSaveLoadNodeID(t *testing.T) {
	s := openState(t, t.TempDir())
	if err := s.SaveNodeID("node-xyz"); err != nil {
		t.Fatalf("SaveNodeID: %v", err)
	}
	got, err := s.LoadNodeID()
	if err != nil {
		t.Fatalf("LoadNodeID: %v", err)
	}
	if got != "node-xyz" {
		t.Errorf("node id = %q, want node-xyz", got)
	}
}

func TestLoadNodeIDMissingReturnsNotFound(t *testing.T) {
	s := openState(t, t.TempDir())
	_, err := s.LoadNodeID()
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("LoadNodeID on empty dir = %v, want ErrNotFound", err)
	}
}

func TestLoadLastGoodRejectsUnversionedSnapshot(t *testing.T) {
	dir := t.TempDir()
	var compressed bytes.Buffer
	gz := gzip.NewWriter(&compressed)
	if err := json.NewEncoder(gz).Encode(sampleSnapshot()); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, snapshotFile), compressed.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := openState(t, dir).LoadLastGood(); err == nil {
		t.Fatal("accepted unversioned snapshot")
	}
}

func TestSaveApplyPendingRejectsNilSnapshot(t *testing.T) {
	if err := openState(t, t.TempDir()).SaveApplyPending(nil); err == nil {
		t.Fatal("SaveApplyPending(nil) = nil, want error")
	}
}

func TestLoadLastGoodRejectsEnvelopeWithoutSnapshot(t *testing.T) {
	dir := t.TempDir()
	var compressed bytes.Buffer
	gz := gzip.NewWriter(&compressed)
	if _, err := gz.Write([]byte(`{"version":1,"snapshot":null}`)); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, snapshotFile), compressed.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := openState(t, dir).LoadLastGood(); err == nil {
		t.Fatal("LoadLastGood malformed envelope = nil, want error")
	}
}

func assertMode(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != want {
		t.Fatalf("%s mode=%#o want %#o", path, got, want)
	}
}

func TestSentinelMessagesUsePackagePrefix(t *testing.T) {
	for err, want := range map[error]string{ErrNotFound: "state: not found", ErrCommitDecisionUncertain: "state: commit decision durability is uncertain", ErrRevisionRegression: "state: mesh input revision regressed"} {
		if err.Error() != want {
			t.Errorf("%q, want %q", err, want)
		}
	}
}
