package file

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/store"
)

func TestObjectSaveFailureRollsBack(t *testing.T) {
	for _, operation := range []string{"create", "update", "delete", "bulk", "transaction"} {
		t.Run(operation, func(t *testing.T) {
			ctx := context.Background()
			path := filepath.Join(t.TempDir(), "store.json")
			s, err := Open(path)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			key := store.ObjectKey{Tenant: "default", Kind: "Access", Name: "allow"}
			obj, err := s.PutObject(ctx, store.Object{Key: key, Data: []byte("old")})
			if err != nil {
				t.Fatal(err)
			}
			before, err := s.View(ctx, []store.Range{{}})
			if err != nil {
				t.Fatal(err)
			}
			// A non-empty directory cannot be replaced by a file. The original
			// data remains at path and can be reopened independently.
			blocked := filepath.Join(t.TempDir(), "blocked")
			if err := os.Mkdir(blocked, 0o755); err != nil {
				t.Fatal(err)
			}
			s.path = blocked
			switch operation {
			case "create":
				_, err = s.CreateObject(ctx, store.Object{Key: store.ObjectKey{Tenant: "default", Kind: "Access", Name: "new"}})
			case "update":
				obj.Data = []byte("new")
				_, err = s.PutObject(ctx, obj)
			case "delete":
				err = s.DeleteObject(ctx, key)
			case "transaction":
				obj.Data = []byte("new")
				err = s.ApplyObjects(ctx, []store.ObjectChange{{Object: obj}, {Object: store.Object{Key: store.ObjectKey{Tenant: "default", Kind: "Access", Name: "candidate"}}}})
			case "bulk":
				_, err = s.DeleteObjects(ctx, []store.ObjectKey{key})
			}
			if err == nil || errors.Is(err, store.ErrCommitUncertain) {
				t.Fatalf("expected pre-rename error: %v", err)
			}
			after, err := s.View(ctx, []store.Range{{}})
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(before, after) {
				t.Fatalf("failed write mutated memory: before=%+v after=%+v", before, after)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := Open(path)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = reopened.Close() })
			disk, err := reopened.View(ctx, []store.Range{{}})
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(after, disk) {
				t.Fatal("memory differs from disk")
			}
		})
	}
}

func TestPostRenameFailurePreservesVisibleRevision(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "store.json")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.syncDirectory = func(string) error { return errors.New("injected directory fsync failure") }
	key := store.ObjectKey{Tenant: "default", Kind: "Access", Name: "allow"}
	if _, err := s.PutObject(ctx, store.Object{Key: key}); !errors.Is(err, store.ErrCommitUncertain) {
		t.Fatalf("want uncertain: %v", err)
	}
	before, err := s.View(ctx, []store.Range{{}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	after, err := reopened.View(ctx, []store.Range{{}})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, after) {
		t.Fatal("renamed state rolled back in memory")
	}
	if _, err := reopened.PutObject(ctx, store.Object{Key: key}); err != nil {
		t.Fatal(err)
	}
	next, err := reopened.View(ctx, nil)
	if err != nil || next.Revision <= before.Revision {
		t.Fatalf("revision did not survive restart: %+v %v", next, err)
	}
}

func TestUncertainTransactionPreservesWholeCommit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	path := filepath.Join(t.TempDir(), "store.json")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	baseline, err := s.PutObject(ctx, store.Object{Key: store.ObjectKey{Kind: "Profile", Name: "baseline"}})
	if err != nil {
		t.Fatal(err)
	}
	watch, err := s.WatchRevisions(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	s.syncDirectory = func(string) error { return errors.New("injected directory fsync failure") }
	candidate := store.Object{Key: store.ObjectKey{Kind: "Profile", Name: "candidate"}, Data: []byte("new")}
	err = s.ApplyObjects(ctx, []store.ObjectChange{{Object: baseline, Delete: true}, {Object: candidate}})
	if !errors.Is(err, store.ErrCommitUncertain) {
		t.Fatalf("want uncertain: %v", err)
	}
	select {
	case _, ok := <-watch:
		if ok {
			t.Fatal("uncertain transaction published")
		}
	default:
		t.Fatal("uncertain transaction kept watch open")
	}
	objects, err := s.ListObjects(ctx, "", "Profile")
	if err != nil || len(objects) != 1 || objects[0].Key.Name != "candidate" || string(objects[0].Data) != "new" {
		t.Fatalf("partial transaction: %+v %v", objects, err)
	}
	before, err := s.View(ctx, []store.Range{{}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	after, err := reopened.View(ctx, []store.Range{{}})
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatalf("renamed transaction lost across restart: %v", err)
	}
}

func TestLeasePersistenceFailures(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	for _, operation := range []string{"acquire", "replace", "renew", "release"} {
		for _, fault := range []string{"create-file", "file-sync", "rename", "directory-sync"} {
			t.Run(operation+"/"+fault, func(t *testing.T) {
				s, err := Open(filepath.Join(t.TempDir(), "state.json"))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = s.Close() })
				var lease store.Lease
				for _, name := range []string{"a", "b", "c"} {
					l, ok, err := s.AcquireLease(ctx, store.LeaseRequest{Name: name, Holder: "owner", TTL: time.Minute, Now: now})
					if err != nil || !ok {
						t.Fatalf("lease: %v %v", ok, err)
					}
					if name == "b" {
						lease = l
					}
				}
				before := stateJSON(t, s.state)
				restore := metadataFault(t, s, fault)
				req := store.LeaseRequest{Name: "b", Holder: "owner", Token: lease.Token, TTL: 2 * time.Minute, Now: now}
				switch operation {
				case "acquire":
					req.Name = "d"
					_, _, err = s.AcquireLease(ctx, req)
				case "replace":
					req.Holder = "new-owner"
					req.Now = now.Add(2 * time.Minute)
					_, _, err = s.AcquireLease(ctx, req)
				case "renew":
					_, _, err = s.RenewLease(ctx, req)
				case "release":
					err = s.ReleaseLease(ctx, req)
				}
				assertMetadataFailure(t, s, before, fault, err)
				restore()
			})
		}
	}
}

func stateJSON(t *testing.T, s state) string {
	t.Helper()
	data, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}
func metadataFault(t *testing.T, s *Store, fault string) func() {
	t.Helper()
	path := s.path
	switch fault {
	case "create-file":
		blocked := filepath.Join(t.TempDir(), "blocked")
		if err := os.WriteFile(blocked, []byte("blocked"), 0600); err != nil {
			t.Fatal(err)
		}
		s.path = filepath.Join(blocked, "state.json")
	case "file-sync":
		s.syncFile = func(*os.File) error { return errors.New("injected file sync failure") }
	case "rename":
		s.path = t.TempDir()
	case "directory-sync":
		s.syncDirectory = func(string) error { return errors.New("injected directory sync failure") }
	}
	return func() { s.path = path; s.syncDirectory = nil; s.syncFile = nil }
}
func assertMetadataFailure(t *testing.T, s *Store, before, fault string, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("expected persistence failure")
	}
	if fault == "directory-sync" {
		if !errors.Is(err, store.ErrCommitUncertain) {
			t.Fatalf("expected uncertain commit: %v", err)
		}
		data, err := os.ReadFile(s.path)
		if err != nil {
			t.Fatal(err)
		}
		var disk state
		if err := json.Unmarshal(data, &disk); err != nil {
			t.Fatal(err)
		}
		if stateJSON(t, disk) != stateJSON(t, s.state) || stateJSON(t, s.state) == before {
			t.Fatal("uncertain commit must retain renamed state")
		}
	} else if stateJSON(t, s.state) != before {
		t.Fatal("failed write changed visible state or revision")
	}
}

func TestStoreOwnershipAndClose(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if other, err := Open(path); !errors.Is(err, ErrLocked) {
		if other != nil {
			_ = other.Close()
		}
		t.Fatalf("second owner: %v", err)
	}
	ctx := context.Background()
	initial, err := s.WatchObjects(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	revisions, err := s.WatchRevisions(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case _, ok := <-initial:
		if ok {
			t.Fatal("initial watch open")
		}
	default:
		t.Fatal("initial watch not closed")
	}
	select {
	case _, ok := <-revisions:
		if ok {
			t.Fatal("revision watch open")
		}
	default:
		t.Fatal("revision watch not closed")
	}
	if _, err := s.WatchObjects(ctx, ""); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("closed watch: %v", err)
	}
	if _, err := s.WatchRevisions(ctx, ""); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("closed revision watch: %v", err)
	}
	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	if _, err := s.PutObject(ctx, store.Object{Key: store.ObjectKey{Kind: "test", Name: "ghost"}}); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("closed object write: %v", err)
	}
	if _, err := reopened.GetObject(ctx, store.ObjectKey{Tenant: "default", Kind: "test", Name: "ghost"}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("closed owner mutated successor: %v", err)
	}
}

func TestStoreOwnershipProcess(t *testing.T) {
	if mode := os.Getenv("FASTMESH_FILE_LOCK_TEST_MODE"); mode != "" {
		s, err := Open(os.Getenv("FASTMESH_FILE_LOCK_TEST_PATH"))
		if mode == "busy" {
			if s != nil {
				_ = s.Close()
			}
			if !errors.Is(err, ErrLocked) {
				t.Fatalf("expected lock rejection: %v", err)
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		fmt.Println("locked")
		// The parent kills this process to exercise OS-owned lock release.
		for {
			time.Sleep(time.Hour)
		}
	}
	path := filepath.Join(t.TempDir(), "state.json")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	child := func(mode string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestStoreOwnershipProcess$")
		cmd.Env = append(os.Environ(), "FASTMESH_FILE_LOCK_TEST_MODE="+mode, "FASTMESH_FILE_LOCK_TEST_PATH="+path)
		return cmd
	}
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if out, err := child("busy").CombinedOutput(); err != nil {
		t.Fatalf("second process: %v\n%s", err, out)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	cmd := child("hold")
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	scanner := bufio.NewScanner(out)
	if !scanner.Scan() || scanner.Text() != "locked" {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatal("child did not acquire ownership")
	}
	if other, err := Open(path); !errors.Is(err, ErrLocked) {
		if other != nil {
			_ = other.Close()
		}
		t.Fatalf("child lock: %v", err)
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	reopened, err := Open(path)
	if err != nil {
		t.Fatalf("lock survived process exit: %v", err)
	}
	_ = reopened.Close()
}
