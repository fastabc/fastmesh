package state

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/policy/snapshot"
)

func sampleEnvelope(hash string) *snapshot.SignedEnvelope {
	return &snapshot.SignedEnvelope{
		Version:      snapshot.EnvelopeVersion,
		TypeURL:      model.PlanTypeURL,
		TopologyHash: hash,
		Body:         []byte(`{"header":{"topology_hash":"` + hash + `"}}`),
		Signature:    snapshot.Signature{Algorithm: "spiffe-x509-ed25519", KeyID: "spiffe://example.org/controller/a", Value: []byte("sig")},
	}
}

func commitLastGood(t *testing.T, s *Store, env *snapshot.SignedEnvelope, rev int64) {
	t.Helper()
	if err := s.SaveApplyPending(env, rev); err != nil {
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
	want := sampleEnvelope("sha256:abc")
	commitLastGood(t, s, want, 1)
	got, err := s.LoadLastGood()
	if err != nil {
		t.Fatalf("LoadLastGood: %v", err)
	}
	if got.TopologyHash != want.TopologyHash || got.TypeURL != want.TypeURL || !bytes.Equal(got.Body, want.Body) {
		t.Errorf("loaded = %+v, want %+v", got, want)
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
	commitLastGood(t, s, sampleEnvelope("sha256:abc"), 1)
	commitLastGood(t, s, sampleEnvelope("sha256:def"), 2)
	got, err := s.LoadLastGood()
	if err != nil {
		t.Fatalf("LoadLastGood: %v", err)
	}
	if got.TopologyHash != "sha256:def" {
		t.Errorf("topology hash = %q, want sha256:def", got.TopologyHash)
	}
}

func TestApplyJournalSelectsOnlyCommittedTargetAsLastGood(t *testing.T) {
	dir := t.TempDir()
	s := openState(t, dir)
	old := sampleEnvelope("sha256:old")
	target := sampleEnvelope("sha256:target")
	commitLastGood(t, s, old, 1)
	if err := s.SaveApplyPending(target, 2); err != nil {
		t.Fatalf("SaveApplyPending: %v", err)
	}

	got, err := s.LoadLastGood()
	if err != nil {
		t.Fatalf("LoadLastGood(pending): %v", err)
	}
	if got.TopologyHash != old.TopologyHash {
		t.Fatalf("pending journal selected %q, want old last-good %q", got.TopologyHash, old.TopologyHash)
	}
	journal, err := s.LoadApplyJournal()
	if err != nil {
		t.Fatalf("LoadApplyJournal(pending): %v", err)
	}
	if journal.Decision != ApplyDecisionPending || journal.Envelope.TopologyHash != target.TopologyHash {
		t.Fatalf("pending journal = %+v, want target %q", journal, target.TopologyHash)
	}

	if err := s.CommitApply(); err != nil {
		t.Fatalf("CommitApply: %v", err)
	}
	got, err = s.LoadLastGood()
	if err != nil {
		t.Fatalf("LoadLastGood(committed): %v", err)
	}
	if got.TopologyHash != target.TopologyHash {
		t.Fatalf("committed journal selected %q, want target %q", got.TopologyHash, target.TopologyHash)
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
	if got.TopologyHash != target.TopologyHash {
		t.Fatalf("completed last-good = %q, want %q", got.TopologyHash, target.TopologyHash)
	}
}

func TestClearPendingApplyJournalPreservesOldLastGood(t *testing.T) {
	s := openState(t, t.TempDir())
	old := sampleEnvelope("sha256:old")
	target := sampleEnvelope("sha256:target")
	commitLastGood(t, s, old, 1)
	if err := s.SaveApplyPending(target, 2); err != nil {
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
	if got.TopologyHash != old.TopologyHash {
		t.Fatalf("last-good = %q, want %q", got.TopologyHash, old.TopologyHash)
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

func TestLegacyLastGoodFileReturnsUnsupportedStateFormat(t *testing.T) {
	dir := t.TempDir()
	var compressed bytes.Buffer
	gz := gzip.NewWriter(&compressed)
	if err := json.NewEncoder(gz).Encode(sampleEnvelope("sha256:legacy")); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	legacyPath := filepath.Join(dir, legacySnapshotFile)
	if err := os.WriteFile(legacyPath, compressed.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	s := openState(t, dir)
	if _, err := s.LoadLastGood(); !errors.Is(err, ErrUnsupportedStateFormat) {
		t.Fatalf("LoadLastGood on legacy file = %v, want ErrUnsupportedStateFormat", err)
	}
	if _, err := s.LoadApplyJournal(); !errors.Is(err, ErrUnsupportedStateFormat) {
		t.Fatalf("LoadApplyJournal on legacy file = %v, want ErrUnsupportedStateFormat", err)
	}
	if _, err := s.InputRevision(); !errors.Is(err, ErrUnsupportedStateFormat) {
		t.Fatalf("InputRevision on legacy file = %v, want ErrUnsupportedStateFormat", err)
	}
	if _, err := os.Stat(legacyPath); err != nil {
		t.Fatalf("legacy file must be preserved on disk: %v", err)
	}
}

func TestUnknownStateVersionReturnsUnsupportedStateFormat(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, stateFile), []byte(`{"version":99}`), 0o600); err != nil {
		t.Fatal(err)
	}
	s := openState(t, dir)
	if _, err := s.LoadLastGood(); !errors.Is(err, ErrUnsupportedStateFormat) {
		t.Fatalf("LoadLastGood unknown version = %v, want ErrUnsupportedStateFormat", err)
	}
}

func TestSaveApplyPendingRejectsNilEnvelope(t *testing.T) {
	if err := openState(t, t.TempDir()).SaveApplyPending(nil, 1); err == nil {
		t.Fatal("SaveApplyPending(nil) = nil, want error")
	}
}

func TestLoadLastGoodRejectsPayloadWithoutEnvelope(t *testing.T) {
	dir := t.TempDir()
	var compressed bytes.Buffer
	gz := gzip.NewWriter(&compressed)
	if _, err := gz.Write([]byte(`{"version":2,"envelope":null}`)); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "plan-1.json.gz"), compressed.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, stateFile), []byte(`{"version":2,"seq":1,"last_good_file":"plan-1.json.gz","last_good_input_revision":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := openState(t, dir).LoadLastGood(); err == nil {
		t.Fatal("LoadLastGood malformed payload = nil, want error")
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
	for err, want := range map[error]string{
		ErrNotFound:                "state: not found",
		ErrMissingPayload:          "state: referenced payload missing",
		ErrUnsupportedStateFormat:  "state: unsupported state format",
		ErrCommitDecisionUncertain: "state: commit decision durability is uncertain",
		ErrRevisionRegression:      "state: mesh input revision regressed",
	} {
		if err.Error() != want {
			t.Errorf("%q, want %q", err, want)
		}
	}
}
