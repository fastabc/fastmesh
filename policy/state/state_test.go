package state

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/policy/snapshot"
)

func openState(t testing.TB, dir string) *Store {
	t.Helper()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}
func reopenState(t testing.TB, s *Store, dir string) *Store {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	return openState(t, dir)
}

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

func TestEnrollmentRequestSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	id, err := s.RegistrationRequestID("secret-token", "spiffe://test/app")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	again, err := s.RegistrationRequestID("secret-token", "spiffe://test/app")
	if err != nil || id != again {
		t.Fatalf("restart: %q %v", again, err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "registration.json"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "secret-token") {
		t.Fatal("raw token persisted")
	}
	next, err := s.RegistrationRequestID("new-token", "spiffe://test/app")
	if err != nil || id == next {
		t.Fatalf("new token: %q %v", next, err)
	}
	nextPeer, err := s.RegistrationRequestID("new-token", "spiffe://test/other")
	if err != nil || next == nextPeer {
		t.Fatalf("new peer: %q %v", nextPeer, err)
	}
}

func TestMeshGenerationSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	for want := uint64(1); want <= 3; want++ {
		st := openState(t, dir)
		got, err := st.NextMeshGeneration()
		if err := st.Close(); err != nil {
			t.Fatal(err)
		}
		if err != nil || got != want {
			t.Fatalf("generation=%d want=%d err=%v", got, want, err)
		}
	}
}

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

func readTestPayload(t *testing.T, encoded []byte) error {
	t.Helper()
	dir := t.TempDir()
	s := openState(t, dir)
	if err := os.WriteFile(filepath.Join(dir, "plan-1.json.gz"), encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, stateFile), []byte(`{"version":2,"seq":1,"last_good_file":"plan-1.json.gz","last_good_input_revision":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := s.LoadLastGood()
	return err
}

func TestStateDecodedSizeBoundary(t *testing.T) {
	for _, extra := range []int{0, 1} {
		var b bytes.Buffer
		gz := gzip.NewWriter(&b)
		// Valid JSON with whitespace padding avoids expanding a giant string object.
		prefix := `{"version":2,"input_revision":1,"envelope":{"version":1,"type_url":"fastmesh.plan.v1","topology_hash":"sha256:x"}}`
		_, _ = gz.Write([]byte(prefix))
		chunk := bytes.Repeat([]byte(" "), 1<<20)
		left := MaxStateDecodedBytes - len(prefix) + extra
		for left > 0 {
			n := min(left, len(chunk))
			_, _ = gz.Write(chunk[:n])
			left -= n
		}
		if err := gz.Close(); err != nil {
			t.Fatal(err)
		}
		var out map[string]any
		for _, err := range []error{readGzipJSON(bytes.NewReader(b.Bytes()), &out), readTestPayload(t, b.Bytes())} {
			if extra == 0 && err != nil {
				t.Fatal(err)
			}
			if extra == 1 && !errors.Is(err, ErrStateTooLarge) {
				t.Fatalf("oversize: %v", err)
			}
		}
	}
}

func TestStateWriterRejectsBeforeOverflow(t *testing.T) {
	w := stateWriter{writer: io.Discard, written: MaxStateDecodedBytes - 1}
	if _, err := w.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	if n, err := w.Write([]byte("x")); n != 0 || !errors.Is(err, ErrStateTooLarge) {
		t.Fatalf("write: %d %v", n, err)
	}
}

func TestStateRejectsTrailingJSONAndCorruptGzip(t *testing.T) {
	for _, raw := range []string{"{}{}", "{"} {
		var b bytes.Buffer
		gz := gzip.NewWriter(&b)
		_, _ = gz.Write([]byte(raw))
		_ = gz.Close()
		var out any
		if readTestPayload(t, b.Bytes()) == nil || readGzipJSON(&b, &out) == nil {
			t.Fatal("accepted malformed JSON")
		}
	}
	b, err := encodeGzipJSON(map[string]string{"a": "b"})
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)-5] ^= 1
	var out any
	if readTestPayload(t, b) == nil || readGzipJSON(bytes.NewReader(b), &out) == nil {
		t.Fatal("accepted corrupt gzip")
	}
}
