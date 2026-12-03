package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/fastabc/fastmesh/store/storetest"
)

func seed(t *testing.T, objects store.ObjectStore, names ...string) []store.ObjectKey {
	t.Helper()
	keys := make([]store.ObjectKey, 0, len(names))
	for _, name := range names {
		key := store.ObjectKey{Tenant: "default", Kind: "Route", Name: name}
		if _, err := objects.PutObject(context.Background(), store.Object{Key: key, Data: []byte("{}")}); err != nil {
			t.Fatalf("seed %s: %v", name, err)
		}
		keys = append(keys, key)
	}
	return keys
}

func TestDeleteObjectsFallsBackToPerKeyDeletes(t *testing.T) {
	t.Parallel()

	objects := memory.New()
	keys := seed(t, objects, "a", "b", "c")

	removed, err := store.DeleteObjects(context.Background(), objects, keys)
	if err != nil {
		t.Fatalf("delete objects: %v", err)
	}
	if removed != 3 {
		t.Errorf("removed = %d, want 3", removed)
	}
	for _, key := range keys {
		if _, err := objects.GetObject(context.Background(), key); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("%s survived the delete: %v", key.Name, err)
		}
	}
}

// A key that is already gone is not an error. The prune tool is resumable: an
// interrupted run leaves some keys deleted, and the next run must not fail on
// the ones it already removed.
func TestDeleteObjectsIgnoresKeysThatAreAlreadyGone(t *testing.T) {
	t.Parallel()

	objects := memory.New()
	keys := seed(t, objects, "a", "b")
	absent := store.ObjectKey{Tenant: "default", Kind: "Route", Name: "gone"}

	removed, err := store.DeleteObjects(context.Background(), objects, append(keys, absent))
	if err != nil {
		t.Fatalf("delete objects: %v", err)
	}
	if removed != 2 {
		t.Errorf("removed = %d, want 2 (the absent key must not be counted)", removed)
	}
}

type bulkStore struct {
	store.ObjectStore
	calls int
	batch []int
}

func (s *bulkStore) DeleteObjects(ctx context.Context, keys []store.ObjectKey) (int, error) {
	s.calls++
	s.batch = append(s.batch, len(keys))
	removed := 0
	for _, key := range keys {
		switch err := s.ObjectStore.DeleteObject(ctx, key); {
		case err == nil:
			removed++
		case errors.Is(err, store.ErrNotFound):
		default:
			return removed, err
		}
	}
	return removed, nil
}

// The whole point of the primitive is that a backend which rewrites its entire
// state per write pays that cost once rather than once per key. A helper that
// looped over DeleteObject even when the backend offered a bulk path would
// reintroduce exactly the O(store)-per-write behaviour the prune tool exists to
// clean up after.
func TestDeleteObjectsUsesTheBulkPrimitiveInOneCall(t *testing.T) {
	t.Parallel()

	objects := &bulkStore{ObjectStore: memory.New()}
	keys := seed(t, objects, "a", "b", "c")

	removed, err := store.DeleteObjects(context.Background(), objects, keys)
	if err != nil {
		t.Fatalf("delete objects: %v", err)
	}
	if removed != 3 {
		t.Errorf("removed = %d, want 3", removed)
	}
	if objects.calls != 1 {
		t.Errorf("bulk primitive called %d times, want 1 (batches=%v)", objects.calls, objects.batch)
	}
}

func TestDeleteObjectsWithoutKeysLeavesTheStoreAlone(t *testing.T) {
	t.Parallel()

	objects := &bulkStore{ObjectStore: memory.New()}
	removed, err := store.DeleteObjects(context.Background(), objects, nil)
	if err != nil {
		t.Fatalf("delete objects: %v", err)
	}
	if removed != 0 {
		t.Errorf("removed = %d, want 0", removed)
	}
	if objects.calls != 0 {
		t.Errorf("bulk primitive called %d times for an empty key set, want 0", objects.calls)
	}
}

func TestFencedWriteRejectedAfterTakeover(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := memory.New()
	now := time.Now().UTC()
	first, ok, err := st.AcquireLease(ctx, store.LeaseRequest{
		Name:   "controller",
		Holder: "c1",
		TTL:    time.Minute,
		Now:    now,
	})
	if err != nil || !ok {
		t.Fatalf("AcquireLease c1 ok=%v err=%v, want acquired", ok, err)
	}
	c1 := store.Fenced(st, st, "controller", "c1", first.Token)
	key := store.ObjectKey{Tenant: store.DefaultTenant, Kind: "Route", Name: "home"}
	written, err := c1.PutObject(ctx, store.Object{Key: key, Data: []byte(`{"path":"/"}`)})
	if err != nil {
		t.Fatalf("fenced PutObject before takeover returned error: %v", err)
	}

	_, ok, err = st.AcquireLease(ctx, store.LeaseRequest{
		Name:       "controller",
		Holder:     "c2",
		LeaderHint: "controller-b:7443",
		TTL:        time.Minute,
		Now:        now.Add(2 * time.Minute),
	})
	if err != nil || !ok {
		t.Fatalf("AcquireLease c2 ok=%v err=%v, want takeover", ok, err)
	}

	if _, err := c1.PutObject(ctx, store.Object{
		Key:             key,
		ResourceVersion: written.ResourceVersion,
		Data:            []byte(`{"path":"/stale"}`),
	}); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("stale fenced PutObject err=%v want ErrConflict", err)
	} else if hint, ok := store.LeaderHint(err); !ok || hint != "controller-b:7443" {
		t.Fatalf("leader hint=(%q, %v), want controller-b:7443", hint, ok)
	}
	got, err := st.GetObject(ctx, key)
	if err != nil {
		t.Fatalf("GetObject after rejected write returned error: %v", err)
	}
	if string(got.Data) != `{"path":"/"}` {
		t.Fatalf("object data=%s want original", got.Data)
	}
	if err := c1.DeleteObject(ctx, key); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("stale fenced DeleteObject err=%v want ErrConflict", err)
	}
}

func TestFencedWriteRejectedAfterLeaseExpiry(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := memory.New()
	expiredAt := time.Now().UTC().Add(-2 * time.Second)
	lease, ok, err := st.AcquireLease(ctx, store.LeaseRequest{
		Name:       "controller",
		Holder:     "c1",
		LeaderHint: "controller-a:7443",
		TTL:        time.Second,
		Now:        expiredAt,
	})
	if err != nil || !ok {
		t.Fatalf("AcquireLease ok=%v err=%v, want acquired", ok, err)
	}
	c1 := store.Fenced(st, st, "controller", "c1", lease.Token)
	key := store.ObjectKey{Tenant: store.DefaultTenant, Kind: "Route", Name: "expired"}
	_, err = c1.PutObject(ctx, store.Object{Key: key, Data: []byte(`{"path":"/expired"}`)})
	var notLeader *store.NotLeaderError
	if !errors.As(err, &notLeader) {
		t.Fatalf("expired fenced PutObject err=%v, want *store.NotLeaderError", err)
	}
	if _, err := st.GetObject(ctx, key); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expired fenced PutObject wrote object: err=%v", err)
	}
}

func TestFencedWatchObjectsDelegates(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := memory.New()
	lease, ok, err := st.AcquireLease(ctx, store.LeaseRequest{
		Name:   "controller",
		Holder: "c1",
		TTL:    time.Minute,
		Now:    time.Now().UTC(),
	})
	if err != nil || !ok {
		t.Fatalf("AcquireLease ok=%v err=%v, want acquired", ok, err)
	}
	fenced := store.Fenced(st, st, "controller", "c1", lease.Token)
	watchable, ok := fenced.(store.WatchableStore)
	if !ok {
		t.Fatal("fenced store does not implement WatchableStore")
	}
	watchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	events, err := watchable.WatchObjects(watchCtx, store.DefaultTenant, "Route")
	if err != nil {
		t.Fatalf("WatchObjects: %v", err)
	}
	if _, err := fenced.PutObject(ctx, store.Object{
		Key:  store.ObjectKey{Tenant: store.DefaultTenant, Kind: "Route", Name: "home"},
		Data: []byte(`{"path":"/"}`),
	}); err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	select {
	case ev := <-events:
		if ev.Object.Key.Name != "home" {
			t.Fatalf("watch event key=%+v, want home", ev.Object.Key)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for watch event")
	}
}

func TestRevisionWatchWrappers(t *testing.T) {
	t.Run("metered", func(t *testing.T) {
		recorder := &fakeRecorder{}
		storetest.RunRevisionWatchConformance(t, func(*testing.T) store.RevisionWatcher { return store.NewMetered(memory.New(), recorder) })
		if recorder.count("watch_revisions", "ok") != 2 {
			t.Fatalf("watch measurements: %+v", recorder.ops)
		}
	})
	t.Run("fenced", func(t *testing.T) {
		backend := memory.New()
		ctx := context.Background()
		lease, ok, err := backend.AcquireLease(ctx, store.LeaseRequest{Name: "controller", Holder: "owner", TTL: time.Minute})
		if err != nil || !ok {
			t.Fatalf("lease: %v %v", ok, err)
		}
		storetest.RunRevisionWatchConformance(t, func(*testing.T) store.RevisionWatcher {
			return store.Fenced(backend, backend, "controller", "owner", lease.Token).(store.RevisionWatcher)
		})
	})
}

func TestRevisionWatchUnsupportedWrappers(t *testing.T) {
	backend := struct{ store.ObjectStore }{memory.New()}
	metered := store.NewMetered(backend, nil)
	if _, err := metered.WatchRevisions(context.Background(), ""); !errors.Is(err, store.ErrWatchUnsupported) {
		t.Fatalf("metered unsupported: %v", err)
	}
	fenced := store.Fenced(backend, memory.New(), "", "", 0).(store.RevisionWatcher)
	if _, err := fenced.WatchRevisions(context.Background(), ""); !errors.Is(err, store.ErrWatchUnsupported) {
		t.Fatalf("fenced unsupported: %v", err)
	}
}

type updateStore struct {
	*memory.Store
	calls    int
	failures int
	failure  error
}

func (s *updateStore) PutObject(ctx context.Context, o store.Object) (store.Object, error) {
	s.calls++
	if s.failures > 0 {
		s.failures--
		return store.Object{}, s.failure
	}
	return s.Store.PutObject(ctx, o)
}
func (s *updateStore) CreateObject(ctx context.Context, o store.Object) (store.Object, error) {
	s.calls++
	if s.failures > 0 {
		s.failures--
		return store.Object{}, s.failure
	}
	return s.Store.CreateObject(ctx, o)
}

func TestUpdateJSONRetriesConflictsButNotFencing(t *testing.T) {
	type value struct {
		N int `json:"n"`
	}
	key := store.ObjectKey{Tenant: "acme", Kind: "test", Name: "one"}
	for _, mode := range []string{"create", "retry", "fencing", "callback", "exhausted"} {
		t.Run(mode, func(t *testing.T) {
			s := &updateStore{Store: memory.New(), failure: store.ErrConflict}
			if mode == "retry" {
				s.failures = 1
			}
			if mode == "fencing" {
				s.failures = 1
				s.failure = &store.NotLeaderError{Hint: "new-leader"}
			}
			if mode == "exhausted" {
				s.failures = 10
			}
			callbackErr := errors.New("mutation rejected")
			calls := 0
			_, err := store.UpdateJSON(context.Background(), s, key, 3, func(v *value, exists bool) error {
				calls++
				if exists {
					t.Error("missing object reported as existing")
				}
				if mode == "callback" {
					return callbackErr
				}
				v.N = 1
				return nil
			})
			switch mode {
			case "create":
				if err != nil || calls != 1 || s.calls != 1 {
					t.Fatalf("create: %v calls=%d/%d", err, calls, s.calls)
				}
			case "retry":
				if err != nil || calls != 2 {
					t.Fatalf("retry: %v calls=%d", err, calls)
				}
			case "fencing":
				var fenced *store.NotLeaderError
				if !errors.As(err, &fenced) || calls != 1 {
					t.Fatalf("fencing retried: %v calls=%d", err, calls)
				}
			case "callback":
				if !errors.Is(err, callbackErr) || s.calls != 0 {
					t.Fatalf("callback wrote: %v calls=%d", err, s.calls)
				}
			case "exhausted":
				if !errors.Is(err, store.ErrConflict) || calls != 3 {
					t.Fatalf("exhaustion: %v calls=%d", err, calls)
				}
			}
		})
	}
}

func TestSentinelMessagesUsePackagePrefix(t *testing.T) {
	for err, want := range map[error]string{
		store.ErrNotFound:                     "store: not found",
		store.ErrConflict:                     "store: conflict",
		store.ErrConditionalDeleteUnsupported: "store: conditional delete unsupported",
		store.ErrAtomicCreateUnsupported:      "store: atomic create unsupported",
		(&store.NotLeaderError{Hint: "a"}):    "store: conflict: leader is a",
	} {
		if err.Error() != want {
			t.Errorf("%q, want %q", err, want)
		}
	}
}
