package storeschema

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"
)

type noViewStore struct {
	*memory.Store
	viewCalls atomic.Int32
}

func (s *noViewStore) View(ctx context.Context, ranges []store.Range) (store.View, error) {
	s.viewCalls.Add(1)
	return s.Store.View(ctx, ranges)
}

type barrierCreateStore struct {
	*memory.Store
	wg        sync.WaitGroup
	conflicts atomic.Int32
}

func (s *barrierCreateStore) CreateObject(ctx context.Context, obj store.Object) (store.Object, error) {
	s.wg.Done()
	s.wg.Wait()
	created, err := s.Store.CreateObject(ctx, obj)
	if errors.Is(err, store.ErrConflict) {
		s.conflicts.Add(1)
	}
	return created, err
}

type interleavedViewStore struct {
	*memory.Store
	onFirstView func(ctx context.Context) error
	once        sync.Once
}

func (s *interleavedViewStore) View(ctx context.Context, ranges []store.Range) (store.View, error) {
	var hookErr error
	s.once.Do(func() {
		if s.onFirstView != nil {
			hookErr = s.onFirstView(ctx)
		}
	})
	if hookErr != nil {
		return store.View{}, hookErr
	}
	return s.Store.View(ctx, ranges)
}

func TestEnsureStoreSchema(t *testing.T) {
	ctx := context.Background()

	t.Run("empty-store-writes-marker", func(t *testing.T) {
		st := memory.New()
		if err := Ensure(ctx, st, st); err != nil {
			t.Fatalf("Ensure(empty) = %v, want nil", err)
		}
		obj, err := st.GetObject(ctx, storekeys.StoreSchema())
		if err != nil {
			t.Fatalf("GetObject(StoreSchema) = %v", err)
		}
		var m marker
		if err := json.Unmarshal(obj.Data, &m); err != nil || m.Version != Version {
			t.Fatalf("marker = %q (err=%v), want version %d", obj.Data, err, Version)
		}
	})

	t.Run("existing-matching-marker-passes-without-scan", func(t *testing.T) {
		backing := memory.New()
		if err := Ensure(ctx, backing, backing); err != nil {
			t.Fatal(err)
		}
		if _, err := backing.PutObject(ctx, store.Object{
			Key:  store.ObjectKey{Tenant: "acme", Kind: model.ServiceKind, Name: "payments"},
			Data: []byte(`{}`),
		}); err != nil {
			t.Fatal(err)
		}
		wrapped := &noViewStore{Store: backing}
		if err := Ensure(ctx, wrapped, wrapped); err != nil {
			t.Fatalf("Ensure(existing) = %v, want nil", err)
		}
		if got := wrapped.viewCalls.Load(); got != 0 {
			t.Fatalf("View called %d times on versioned store, want 0", got)
		}
	})

	t.Run("non-empty-unversioned-store-rejected", func(t *testing.T) {
		cases := []struct {
			name string
			key  store.ObjectKey
		}{
			{
				name: "system-tenant-object",
				key:  storekeys.Node("node-1"),
			},
			{
				name: "app-tenant-object",
				key:  store.ObjectKey{Tenant: "acme", Kind: model.ServiceKind, Name: "payments"},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				st := memory.New()
				if _, err := st.PutObject(ctx, store.Object{Key: tc.key, Data: []byte(`{}`)}); err != nil {
					t.Fatal(err)
				}
				err := Ensure(ctx, st, st)
				if !errors.Is(err, ErrStoreSchema) || !strings.Contains(err.Error(), "clean reset required") {
					t.Fatalf("Ensure(unversioned) = %v, want ErrStoreSchema with clean reset required", err)
				}
				if _, getErr := st.GetObject(ctx, storekeys.StoreSchema()); !errors.Is(getErr, store.ErrNotFound) {
					t.Fatalf("unversioned store unexpectedly wrote StoreSchema: %v", getErr)
				}
			})
		}
	})

	t.Run("mismatched-or-corrupt-marker-rejected", func(t *testing.T) {
		for _, payload := range []string{`{"version":2}`, `{"version":0}`, `{}`, `not-json`, ``} {
			t.Run("payload="+payload, func(t *testing.T) {
				st := memory.New()
				if _, err := st.PutObject(ctx, store.Object{Key: storekeys.StoreSchema(), Data: []byte(payload)}); err != nil {
					t.Fatal(err)
				}
				err := Ensure(ctx, st, st)
				if !errors.Is(err, ErrStoreSchema) || !strings.Contains(err.Error(), "clean reset required") {
					t.Fatalf("Ensure(%q) = %v, want ErrStoreSchema with clean reset required", payload, err)
				}
			})
		}
	})

	t.Run("concurrent-first-start-race", func(t *testing.T) {
		st := memory.New()
		const workers = 16
		start := make(chan struct{})
		errs := make(chan error, workers)
		var wg sync.WaitGroup
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				errs <- Ensure(ctx, st, st)
			}()
		}
		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatalf("concurrent Ensure failed: %v", err)
			}
		}
		obj, err := st.GetObject(ctx, storekeys.StoreSchema())
		if err != nil {
			t.Fatalf("GetObject(StoreSchema) after concurrent start = %v", err)
		}
		var m marker
		if err := json.Unmarshal(obj.Data, &m); err != nil || m.Version != Version {
			t.Fatalf("marker = %q (err=%v), want version %d", obj.Data, err, Version)
		}
	})

	t.Run("concurrent-create-conflict-retries-and-validates", func(t *testing.T) {
		const workers = 4
		st := &barrierCreateStore{Store: memory.New()}
		st.wg.Add(workers)
		errs := make(chan error, workers)
		var wg sync.WaitGroup
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs <- Ensure(ctx, st, st)
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatalf("barrier Ensure failed: %v", err)
			}
		}
		if got := st.conflicts.Load(); got != workers-1 {
			t.Fatalf("CreateObject conflicts = %d, want %d", got, workers-1)
		}
	})

	t.Run("concurrent-init-between-get-and-view-succeeds", func(t *testing.T) {
		backing := memory.New()
		st := &interleavedViewStore{
			Store: backing,
			onFirstView: func(ctx context.Context) error {
				if err := Ensure(ctx, backing, backing); err != nil {
					return err
				}
				_, err := backing.PutObject(ctx, store.Object{
					Key:  store.ObjectKey{Tenant: "acme", Kind: model.ServiceKind, Name: "payments"},
					Data: []byte(`{}`),
				})
				return err
			},
		}
		if err := Ensure(ctx, st, st); err != nil {
			t.Fatalf("Ensure with concurrent init before View = %v, want nil", err)
		}
	})
}
