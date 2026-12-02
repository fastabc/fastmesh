package file

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/fastabc/fastmesh/store"
)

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
