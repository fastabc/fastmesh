package state

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestOpenIsExclusive(t *testing.T) {
	dir := t.TempDir()
	a, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	if other, err := Open(dir); !errors.Is(err, ErrLocked) {
		if other != nil {
			_ = other.Close()
		}
		t.Fatalf("second Open: %v", err)
	}
	seen := map[uint64]bool{}
	for range 200 {
		g, err := a.NextMeshGeneration()
		if err != nil || seen[g] {
			t.Fatalf("generation=%d err=%v", g, err)
		}
		seen[g] = true
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := a.SaveNodeID("closed"); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("closed write: %v", err)
	}
	b, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if g, err := b.NextMeshGeneration(); err != nil || g != 201 {
		t.Fatalf("reopen generation=%d err=%v", g, err)
	}
}

func TestOpenRecoversAfterOwnerProcessDies(t *testing.T) {
	if dir := os.Getenv("FASTMESH_STATE_LOCK_TEST_DIR"); dir != "" {
		s, err := Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		fmt.Println("locked")
		for {
			time.Sleep(time.Hour)
		}
	}
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestOpenRecoversAfterOwnerProcessDies$")
	cmd.Env = append(os.Environ(), "FASTMESH_STATE_LOCK_TEST_DIR="+dir)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	scanner := bufio.NewScanner(out)
	if !scanner.Scan() || scanner.Text() != "locked" {
		t.Fatal("child did not acquire lock")
	}
	if other, err := Open(dir); !errors.Is(err, ErrLocked) {
		if other != nil {
			_ = other.Close()
		}
		t.Fatalf("child ownership: %v", err)
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	s, err := Open(dir)
	if err != nil {
		t.Fatalf("lock survived process death: %v", err)
	}
	_ = s.Close()
}

func TestOpenWritesLayoutOnEmptyDir(t *testing.T) {
	for _, tc := range []struct {
		name string
		dir  func(t *testing.T) string
	}{
		{name: "existing-empty-dir", dir: func(t *testing.T) string { return t.TempDir() }},
		{name: "new-subdir", dir: func(t *testing.T) string { return filepath.Join(t.TempDir(), "nested") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := tc.dir(t)
			s, err := Open(dir)
			if err != nil {
				t.Fatalf("first Open: %v", err)
			}
			raw, err := os.ReadFile(filepath.Join(dir, layoutFile))
			if err != nil {
				t.Fatalf("read %s: %v", layoutFile, err)
			}
			var m layoutMarker
			if err := json.Unmarshal(raw, &m); err != nil || m.Layout != layoutVersion {
				t.Fatalf("layout = %q (err=%v), want layout %d", raw, err, layoutVersion)
			}
			assertMode(t, filepath.Join(dir, layoutFile), 0o600)
			if err := s.SaveNodeID("node-1"); err != nil {
				t.Fatal(err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := Open(dir)
			if err != nil {
				t.Fatalf("second Open: %v", err)
			}
			defer reopened.Close()
			if got, err := reopened.LoadNodeID(); err != nil || got != "node-1" {
				t.Fatalf("LoadNodeID after reopen = (%q, %v), want node-1", got, err)
			}
		})
	}
}

func TestOpenRejectsUnversionedStateDir(t *testing.T) {
	t.Run("missing-layout-marker", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			file    string
			content string
		}{
			{name: "node-id-only", file: nodeIDFile, content: "node-old\n"},
			{name: "state-json-only", file: stateFile, content: `{"version":2}`},
			{name: "other-existing-file", file: "unversioned.dat", content: "legacy"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				existing := filepath.Join(dir, tc.file)
				if err := os.WriteFile(existing, []byte(tc.content), 0o600); err != nil {
					t.Fatal(err)
				}
				s, err := Open(dir)
				if !errors.Is(err, ErrUnsupportedStateFormat) || !strings.Contains(err.Error(), "clean reset required") {
					if s != nil {
						_ = s.Close()
					}
					t.Fatalf("Open(%s) = %v, want ErrUnsupportedStateFormat with clean reset required", tc.name, err)
				}
				// Existing files must be preserved and the lock must be released on failure.
				if got, readErr := os.ReadFile(existing); readErr != nil || string(got) != tc.content {
					t.Fatalf("existing file mutated or removed: %q (%v)", got, readErr)
				}
				if s2, err2 := Open(dir); !errors.Is(err2, ErrUnsupportedStateFormat) {
					if s2 != nil {
						_ = s2.Close()
					}
					t.Fatalf("second Open(%s) = %v, want ErrUnsupportedStateFormat (not ErrLocked)", tc.name, err2)
				}
			})
		}
	})

	t.Run("unsupported-or-corrupt-layout-marker", func(t *testing.T) {
		for _, payload := range []string{`{"layout":2}`, `{"layout":0}`, `{}`, `not-json`, ``} {
			t.Run("payload="+payload, func(t *testing.T) {
				dir := t.TempDir()
				if err := os.WriteFile(filepath.Join(dir, layoutFile), []byte(payload), 0o600); err != nil {
					t.Fatal(err)
				}
				s, err := Open(dir)
				if !errors.Is(err, ErrUnsupportedStateFormat) || !strings.Contains(err.Error(), "clean reset required") {
					if s != nil {
						_ = s.Close()
					}
					t.Fatalf("Open(%q) = %v, want ErrUnsupportedStateFormat with clean reset required", payload, err)
				}
			})
		}
	})
}
