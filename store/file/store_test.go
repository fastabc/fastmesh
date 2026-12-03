package file

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/storetest"
)

func TestWatchConformance(t *testing.T) {
	storetest.RunWatchConformance(t, func(t *testing.T) store.WatchableStore {
		t.Helper()
		s, err := Open(filepath.Join(t.TempDir(), "state.json"))
		if err != nil {
			t.Fatalf("Open returned error: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	})
}

func TestObjectVersionConformance(t *testing.T) {
	storetest.RunObjectVersionConformance(t, func(t *testing.T) store.ObjectStore {
		t.Helper()
		s, err := Open(filepath.Join(t.TempDir(), "state.json"))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	})
}

func TestStorePersistsObjectsAcrossOpen(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "state.json")
	s, err := Open(path)
	if err != nil {
		t.Fatalf("Open returned error: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	key := store.ObjectKey{Tenant: "default", Kind: "Route", Name: "checkout"}
	written, err := s.PutObject(context.Background(), store.Object{
		Key:    key,
		Data:   []byte(`{"path":"/checkout"}`),
		Labels: map[string]string{"app": "shop"},
	})
	if err != nil {
		t.Fatalf("PutObject returned error: %v", err)
	}
	if written.ResourceVersion == 0 {
		t.Fatal("ResourceVersion=0 want non-zero")
	}

	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path)
	if err != nil {
		t.Fatalf("reopen returned error: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	got, err := reopened.GetObject(context.Background(), key)
	if err != nil {
		t.Fatalf("GetObject returned error: %v", err)
	}
	if string(got.Data) != `{"path":"/checkout"}` || got.Labels["app"] != "shop" {
		t.Fatalf("unexpected object: %+v", got)
	}
}

// The whole state is re-encoded and fsynced on every write, so what it costs to
// encode is paid per write. Indentation formats a file nothing reads for a
// human, and formatting it is not free: it is bytes to write and time to
// produce them, on the hot path of every store write.
func TestSavedStateIsCompactJSON(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "state.json")
	s, err := Open(path)
	if err != nil {
		t.Fatalf("Open returned error: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if _, err := s.PutObject(context.Background(), store.Object{
		Key:  store.ObjectKey{Tenant: "default", Kind: "Route", Name: "checkout"},
		Data: []byte(`{"path":"/checkout"}`),
	}); err != nil {
		t.Fatalf("PutObject returned error: %v", err)
	}

	saved, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// One JSON value, one trailing newline from the encoder.
	if lines := bytes.Count(saved, []byte("\n")); lines != 1 {
		t.Errorf("saved state spans %d lines, want one compact value", lines)
	}
	if !json.Valid(saved) {
		t.Error("saved state is not valid JSON")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
}

func TestOpenDoesNotMigrateNamespaces(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "state.json")
	raw, err := json.Marshal(map[string]any{
		"version": 1,
		"objects": []store.Object{{
			Key:  store.ObjectKey{Kind: "route", Name: "home"},
			Data: []byte(`{"path":"/"}`),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	s, err := Open(path)
	if err != nil {
		t.Fatalf("Open returned error: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	objs, err := s.ListObjects(context.Background(), store.DefaultTenant, "route")
	if err != nil {
		t.Fatalf("ListObjects returned error: %v", err)
	}
	if len(objs) != 0 {
		t.Fatalf("objects=%+v, unexpected namespace migration", objs)
	}
}

func TestStorePersistsLeaseAcrossOpen(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "state.json")
	now := time.Date(2026, 5, 28, 12, 0, 0, 0, time.UTC)
	s, err := Open(path)
	if err != nil {
		t.Fatalf("Open returned error: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	lease, ok, err := s.AcquireLease(context.Background(), store.LeaseRequest{
		Name:   "controller",
		Holder: "a",
		TTL:    time.Minute,
		Now:    now,
	})
	if err != nil || !ok {
		t.Fatalf("AcquireLease ok=%v err=%v, want acquired", ok, err)
	}

	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path)
	if err != nil {
		t.Fatalf("reopen returned error: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	got, err := reopened.GetLease(context.Background(), "controller")
	if err != nil {
		t.Fatalf("GetLease returned error: %v", err)
	}
	if got.Token != lease.Token || got.Holder != "a" {
		t.Fatalf("lease=%+v want token=%d holder=a", got, lease.Token)
	}
}

func TestOpenRejectsMissingPath(t *testing.T) {
	t.Parallel()

	if _, err := Open(""); !errors.Is(err, ErrMissingPath) {
		t.Fatalf("Open empty err=%v want ErrMissingPath", err)
	}
}

func TestLeaseExpiryConformance(t *testing.T) {
	storetest.RunLeaseExpiryConformance(t, func(t *testing.T) store.LeaseStore {
		s, err := Open(filepath.Join(t.TempDir(), "state.json"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	})
}

func transactionBackend(t *testing.T) store.ObjectStore {
	s, err := Open(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}
func TestTransactionConformance(t *testing.T) {
	storetest.RunTransactionConformance(t, transactionBackend)
}
func TestConcurrentTransactionView(t *testing.T) {
	storetest.RunConcurrentTransactionView(t, transactionBackend)
}
func TestLargeTransactionConformance(t *testing.T) {
	storetest.RunLargeTransactionConformance(t, transactionBackend)
}

func TestViewConformance(t *testing.T) {
	storetest.RunViewConformance(t, func(t *testing.T) store.ObjectStore {
		st, err := Open(filepath.Join(t.TempDir(), "store.json"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		return st
	})
}

func TestObjectIndexConsistencyAcrossMutationsAndRollback(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.json")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}

	// Populate 50 objects.
	for i := range 50 {
		key := store.ObjectKey{Tenant: "default", Kind: "svc", Name: fmt.Sprintf("item-%02d", i)}
		if _, err := s.PutObject(ctx, store.Object{Key: key, Data: []byte(fmt.Sprintf(`{"i":%d}`, i))}); err != nil {
			t.Fatal(err)
		}
	}
	assertIndexConsistent(t, s)

	// Delete middle and first elements (exercises swap-with-last O(1) delete).
	for _, i := range []int{0, 25, 49, 10} {
		key := store.ObjectKey{Tenant: "default", Kind: "svc", Name: fmt.Sprintf("item-%02d", i)}
		if err := s.DeleteObject(ctx, key); err != nil {
			t.Fatalf("DeleteObject(%v): %v", key, err)
		}
		if _, err := s.GetObject(ctx, key); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("deleted key still found: %v", err)
		}
		assertIndexConsistent(t, s)
	}

	// Bulk delete.
	removed, err := s.DeleteObjects(ctx, []store.ObjectKey{
		{Tenant: "default", Kind: "svc", Name: "item-01"},
		{Tenant: "default", Kind: "svc", Name: "item-02"},
		{Tenant: "default", Kind: "svc", Name: "missing"},
	})
	if err != nil || removed != 2 {
		t.Fatalf("DeleteObjects = %d, %v", removed, err)
	}
	assertIndexConsistent(t, s)

	// Transactional ApplyObjects.
	if err := s.ApplyObjects(ctx, []store.ObjectChange{
		{Object: store.Object{Key: store.ObjectKey{Tenant: "default", Kind: "svc", Name: "txn-new"}, Data: []byte(`{"txn":true}`)}},
	}); err != nil {
		t.Fatal(err)
	}
	assertIndexConsistent(t, s)

	// Failed persist must roll back both slice and index.
	s.syncFile = func(*os.File) error { return errors.New("injected sync failure") }
	failKey := store.ObjectKey{Tenant: "default", Kind: "svc", Name: "rollback-item"}
	if _, err := s.PutObject(ctx, store.Object{Key: failKey, Data: []byte(`{}`)}); err == nil {
		t.Fatal("expected injected sync failure")
	}
	s.syncFile = nil
	if _, err := s.GetObject(ctx, failKey); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("rolled-back key still indexed: %v", err)
	}
	assertIndexConsistent(t, s)

	// Reopen from disk and verify index is rebuilt accurately.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	assertIndexConsistent(t, reopened)
	if _, err := reopened.GetObject(ctx, store.ObjectKey{Tenant: "default", Kind: "svc", Name: "txn-new"}); err != nil {
		t.Fatalf("reopened GetObject(txn-new): %v", err)
	}
}

func assertIndexConsistent(t *testing.T, s *Store) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.objectIdx) != len(s.state.Objects) {
		t.Fatalf("objectIdx len=%d != Objects len=%d", len(s.objectIdx), len(s.state.Objects))
	}
	for i, obj := range s.state.Objects {
		if got, ok := s.objectIdx[obj.Key]; !ok || got != i {
			t.Fatalf("objectIdx[%v] = %d (ok=%v), want %d", obj.Key, got, ok, i)
		}
	}
}

func seedObjects(t *testing.T, s *Store, names ...string) []store.ObjectKey {
	t.Helper()
	keys := make([]store.ObjectKey, 0, len(names))
	for _, name := range names {
		key := store.ObjectKey{Tenant: "default", Kind: "Route", Name: name}
		if _, err := s.PutObject(context.Background(), store.Object{Key: key, Data: []byte(`{}`)}); err != nil {
			t.Fatalf("seed %s: %v", name, err)
		}
		keys = append(keys, key)
	}
	return keys
}

// One bulk delete is one durable transition. This store rewrites and fsyncs its
// whole contents per write, so a bulk delete that saved once per key would cost
// the caller a full rewrite for every object removed - which is the cost the
// primitive exists to avoid.
func TestDeleteObjectsSavesOnce(t *testing.T) {
	t.Parallel()

	s, err := Open(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	keys := seedObjects(t, s, "a", "b", "c", "d")

	before := s.state.Version
	removed, err := s.DeleteObjects(context.Background(), keys)
	if err != nil {
		t.Fatalf("delete objects: %v", err)
	}
	if removed != len(keys) {
		t.Errorf("removed = %d, want %d", removed, len(keys))
	}
	if got := s.state.Version - before; got != 1 {
		t.Errorf("version advanced by %d for one bulk delete of %d keys, want 1", got, len(keys))
	}
}

func TestDeleteObjectsRemovesOnlyTheKeysGiven(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "state.json")
	s, err := Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	keys := seedObjects(t, s, "a", "b", "c")
	if _, err := s.DeleteObjects(context.Background(), keys[:2]); err != nil {
		t.Fatalf("delete objects: %v", err)
	}

	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	for _, key := range keys[:2] {
		if _, err := reopened.GetObject(context.Background(), key); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("%s survived the delete: %v", key.Name, err)
		}
	}
	if _, err := reopened.GetObject(context.Background(), keys[2]); err != nil {
		t.Errorf("c was removed but was not asked for: %v", err)
	}
}

// Deleting an absent key is not an error: an interrupted prune is resumed by
// running it again with the same key set.
func TestDeleteObjectsIgnoresAbsentKeys(t *testing.T) {
	t.Parallel()

	s, err := Open(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	keys := seedObjects(t, s, "a")
	keys = append(keys, store.ObjectKey{Tenant: "default", Kind: "Route", Name: "gone"})

	removed, err := s.DeleteObjects(context.Background(), keys)
	if err != nil {
		t.Fatalf("delete objects: %v", err)
	}
	if removed != 1 {
		t.Errorf("removed = %d, want 1", removed)
	}
}

// A watcher must hear about every object that went away. A bulk delete that
// saved the file but told nobody would leave every subscriber - the ADS push
// path included - believing the objects are still there until the next
// heartbeat rebuild.
func TestDeleteObjectsBroadcastsOneEventPerObject(t *testing.T) {
	t.Parallel()

	s, err := Open(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	keys := seedObjects(t, s, "a", "b")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	events, err := s.WatchObjects(ctx, "default")
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	if _, err := s.DeleteObjects(ctx, keys); err != nil {
		t.Fatalf("delete objects: %v", err)
	}

	seen := map[string]bool{}
	for range keys {
		select {
		case event := <-events:
			if event.Type != store.EventDelete {
				t.Errorf("event type = %v, want delete", event.Type)
			}
			seen[event.Object.Key.Name] = true
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d delete events arrived, want %d", len(seen), len(keys))
		}
	}
	for _, key := range keys {
		if !seen[key.Name] {
			t.Errorf("no delete event for %s", key.Name)
		}
	}
}

func TestFileStoreImplementsBulkObjectDeleter(t *testing.T) {
	t.Parallel()

	s, err := Open(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if _, ok := any(s).(store.BulkObjectDeleter); !ok {
		t.Error("file store does not implement store.BulkObjectDeleter")
	}
}
