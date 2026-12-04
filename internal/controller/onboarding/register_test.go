package onboarding

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	etcdstore "github.com/fastabc/fastmesh/store/etcd"
	filestore "github.com/fastabc/fastmesh/store/file"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/fastabc/fastmesh/test/fixture"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type registrationFault struct {
	store.ObjectStore
	failure error
	after   bool
}

func (s *registrationFault) ApplyObjects(ctx context.Context, changes []store.ObjectChange) error {
	if s.failure != nil && !s.after {
		return s.failure
	}
	if err := store.ApplyObjects(ctx, s.ObjectStore, changes); err != nil {
		return err
	}
	return s.failure
}
func registrationBackend(t *testing.T, backend string) store.ObjectStore {
	t.Helper()
	switch backend {
	case "memory":
		return memory.New()
	case "file":
		s, err := filestore.Open(filepath.Join(t.TempDir(), "store.json"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	default:
		endpoints := fixture.EtcdEndpoints(t)
		if endpoints == "" {
			t.Skip("set FASTMESH_ETCD_ENDPOINTS for registration transactions")
		}
		client, err := clientv3.New(clientv3.Config{Endpoints: strings.Split(endpoints, ","), DialTimeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = client.Close() })
		return etcdstore.New(client, ("/fastmesh-register-test/" + strings.ReplaceAll(t.Name(), "/", "-") + "/" + time.Now().Format("150405.000000000")))
	}
}

func TestRegistrationAtomicityAndRetry(t *testing.T) {
	for _, backend := range []string{"memory", "file", "etcd"} {
		t.Run(backend, func(t *testing.T) {
			objects := registrationBackend(t, backend)
			fault := &registrationFault{ObjectStore: objects}
			m := New(fault)
			ctx := context.Background()
			token, err := m.CreateRegistration(ctx, RegistrationTokenRequest{Tenant: "acme", MaxUses: 1})
			if err != nil {
				t.Fatal(err)
			}
			id := "0123456789abcdef0123456789abcdef"
			workload := "spiffe://test/app"
			build := func(tok Token) (model.Node, error) {
				return model.Node{ID: "node-one", Tenant: tok.Tenant, WorkloadID: spiffeid.RequireFromString(workload), Intent: model.IntentActive, Status: model.NodeStatus{ReportedCapabilities: []string{model.PlanCapability}}}, nil
			}
			fault.failure = errors.New("before commit")
			if _, err := m.Register(ctx, token.Raw, workload, id, build); !errors.Is(err, fault.failure) {
				t.Fatal(err)
			}
			if tok, err := m.Get(ctx, token.Token.ID); err != nil || tok.Uses != 0 {
				t.Fatalf("token consumed: %+v %v", tok, err)
			}
			if _, err := objects.GetObject(ctx, storekeys.Node("node-one")); !errors.Is(err, store.ErrNotFound) {
				t.Fatal(err)
			}
			fault.failure = store.ErrCommitUncertain
			fault.after = true
			if _, err := m.Register(ctx, token.Raw, workload, id, build); !errors.Is(err, store.ErrCommitUncertain) {
				t.Fatal(err)
			}
			fault.failure = nil
			node, err := m.Register(ctx, token.Raw, workload, id, func(Token) (model.Node, error) { t.Fatal("retry rebuilt registration"); return model.Node{}, nil })
			if err != nil || node.ID != "node-one" || len(node.Status.ReportedCapabilities) != 1 {
				t.Fatalf("retry: %+v %v", node, err)
			}
			tok, err := m.Get(ctx, token.Token.ID)
			if err != nil || tok.Uses != 1 {
				t.Fatalf("uses: %+v %v", tok, err)
			}
			n, _ := objects.GetObject(ctx, storekeys.Node(node.ID))
			tk, _ := objects.GetObject(ctx, store.ObjectKey{Tenant: model.SystemTenant, Kind: KindRegistrationToken, Name: tok.ID})
			if n.ResourceVersion != tk.ResourceVersion {
				t.Fatal("node and token not in one revision")
			}
			if _, err := m.Register(ctx, token.Raw, "spiffe://test/other", id, build); !errors.Is(err, ErrExhaustedToken) {
				t.Fatalf("cross workload replay: %v", err)
			}
			if err := m.RevokeRegistration(ctx, tok.ID); err != nil {
				t.Fatal(err)
			}
			if _, err := m.Register(ctx, token.Raw, workload, id, build); !errors.Is(err, ErrRevokedToken) {
				t.Fatalf("revoked replay: %v", err)
			}
		})
	}
}

func TestRegistrationConcurrentReplays(t *testing.T) {
	m := New(memory.New())
	ctx := context.Background()
	token, err := m.CreateRegistration(ctx, RegistrationTokenRequest{MaxUses: 1})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 100 {
		wg.Go(func() {
			node, err := m.Register(ctx, token.Raw, "spiffe://test/app", "0123456789abcdef0123456789abcdef", func(tok Token) (model.Node, error) {
				return model.Node{ID: "one", Tenant: tok.Tenant, WorkloadID: spiffeid.RequireFromString("spiffe://test/app"), Intent: model.IntentActive}, nil
			})
			if err != nil || node.ID != "one" {
				t.Errorf("replay: %+v %v", node, err)
			}
		})
	}
	wg.Wait()
	tok, err := m.Get(ctx, token.Token.ID)
	if err != nil || tok.Uses != 1 {
		t.Fatalf("uses=%d err=%v", tok.Uses, err)
	}
}

func TestRegistrationDistinctAttemptsCannotExceedTokenUses(t *testing.T) {
	objects := memory.New()
	m := New(objects)
	ctx := context.Background()
	token, err := m.CreateRegistration(ctx, RegistrationTokenRequest{MaxUses: 1})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var successes atomic.Int64
	for i := range 100 {
		wg.Go(func() {
			_, err := m.Register(ctx, token.Raw, "spiffe://test/app", fmt.Sprintf("%032x", i), func(tok Token) (model.Node, error) {
				return model.Node{ID: fmt.Sprint(i), Tenant: tok.Tenant, WorkloadID: spiffeid.RequireFromString("spiffe://test/app"), Intent: model.IntentActive}, nil
			})
			if err == nil {
				successes.Add(1)
			} else if !errors.Is(err, ErrExhaustedToken) {
				t.Errorf("registration: %v", err)
			}
		})
	}
	wg.Wait()
	nodes, err := objects.ListObjects(ctx, model.SystemTenant, model.NodeKind)
	if err != nil || len(nodes) != 1 || successes.Load() != 1 {
		t.Fatalf("nodes=%d successes=%d err=%v", len(nodes), successes.Load(), err)
	}
}

func TestRegistrationReplayFailsClosed(t *testing.T) {
	for _, change := range []string{"expired", "deleted", "disabled", "invalid_request"} {
		t.Run(change, func(t *testing.T) {
			ctx := context.Background()
			now := time.Now()
			objects := memory.New()
			m := New(objects, WithClock(func() time.Time { return now }))
			token, err := m.CreateRegistration(ctx, RegistrationTokenRequest{TTL: time.Minute, MaxUses: 1})
			if err != nil {
				t.Fatal(err)
			}
			id := "0123456789abcdef0123456789abcdef"
			build := func(tok Token) (model.Node, error) {
				return model.Node{ID: "one", Tenant: tok.Tenant, WorkloadID: spiffeid.RequireFromString("spiffe://test/app"), Intent: model.IntentActive}, nil
			}
			if _, err := m.Register(ctx, token.Raw, "spiffe://test/app", id, build); err != nil {
				t.Fatal(err)
			}
			var want error
			switch change {
			case "expired":
				now = now.Add(time.Minute)
				want = ErrExpiredToken
			case "deleted":
				if err := objects.DeleteObject(ctx, storekeys.Node("one")); err != nil {
					t.Fatal(err)
				}
				want = store.ErrNotFound
			case "disabled":
				_, err := store.UpdateJSON(ctx, objects, storekeys.Node("one"), 1, func(n *model.Node, _ bool) error { n.Intent = model.IntentDisabled; return nil })
				if err != nil {
					t.Fatal(err)
				}
				want = model.ErrDenied
			case "invalid_request":
				id = "invalid"
				want = ErrInvalidToken
			}
			if _, err := m.Register(ctx, token.Raw, "spiffe://test/app", id, build); !errors.Is(err, want) {
				t.Fatalf("replay error %v, want %v", err, want)
			}
			tok, err := m.Get(ctx, token.Token.ID)
			if err != nil || tok.Uses != 1 {
				t.Fatalf("uses=%d err=%v", tok.Uses, err)
			}
		})
	}
}

func TestRegistrationRejectsLostFence(t *testing.T) {
	for _, backend := range []string{"memory", "file", "etcd"} {
		t.Run(backend, func(t *testing.T) {
			objects := registrationBackend(t, backend)
			leases := objects.(store.LeaseStore)
			ctx := context.Background()
			first, ok, err := leases.AcquireLease(ctx, store.LeaseRequest{Name: "leader", Holder: "old", TTL: time.Minute})
			if err != nil || !ok {
				t.Fatalf("acquire: %v", err)
			}
			fenced := store.Fenced(objects, leases, "leader", "old", first.Token)
			m := New(fenced)
			token, err := m.CreateRegistration(ctx, RegistrationTokenRequest{MaxUses: 1})
			if err != nil {
				t.Fatal(err)
			}
			if err := leases.ReleaseLease(ctx, store.LeaseRequest{Name: "leader", Holder: "old", Token: first.Token}); err != nil {
				t.Fatal(err)
			}
			if _, ok, err := leases.AcquireLease(ctx, store.LeaseRequest{Name: "leader", Holder: "new", TTL: time.Minute}); err != nil || !ok {
				t.Fatalf("new lease: %v", err)
			}
			_, err = m.Register(ctx, token.Raw, "spiffe://test/app", "0123456789abcdef0123456789abcdef", func(tok Token) (model.Node, error) {
				return model.Node{ID: "one", Tenant: tok.Tenant, WorkloadID: spiffeid.RequireFromString("spiffe://test/app"), Intent: model.IntentActive}, nil
			})
			var lost *store.NotLeaderError
			if !errors.As(err, &lost) {
				t.Fatalf("stale fence: %v", err)
			}
			if tok, err := m.Get(ctx, token.Token.ID); err != nil || tok.Uses != 0 {
				t.Fatalf("token consumed: %+v %v", tok, err)
			}
			if _, err := objects.GetObject(ctx, storekeys.Node("one")); !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("partial node: %v", err)
			}
		})
	}
}

func TestEnrollmentIdentityJSONRoundTrip(t *testing.T) {
	in := EnrollmentIdentity{
		NodeName:   "payments-01",
		WorkloadID: "spiffe://example.org/workload/payments",
		Cell:       "cell-a",
	}
	encoded, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(encoded), `"cell":"cell-a"`) {
		t.Fatalf("expected cell field in json, got %s", encoded)
	}
	if strings.Contains(string(encoded), `"region"`) {
		t.Fatalf("unexpected region field in json: %s", encoded)
	}

	var decoded EnrollmentIdentity
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("unmarshal cell: %v", err)
	}
	if decoded != in {
		t.Fatalf("round-trip mismatch: got %+v, want %+v", decoded, in)
	}
}

func TestSharedTokenConcurrentRegister64(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	backing := memory.New()
	m := New(backing)
	created, err := m.CreateRegistration(ctx, RegistrationTokenRequest{Tenant: "default", MaxUses: 64})
	if err != nil {
		t.Fatal(err)
	}

	const workers = 64
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			var reqID [16]byte
			_, _ = rand.Read(reqID[:])
			workload := spiffeid.RequireFromString(fmt.Sprintf("spiffe://test/worker-%02d", idx))
			<-start
			_, err := m.Register(ctx, created.Raw, workload.String(), hex.EncodeToString(reqID[:]), func(tok Token) (model.Node, error) {
				return model.Node{
					ID:         fmt.Sprintf("node-%02d", idx),
					Tenant:     tok.Tenant,
					WorkloadID: workload,
					Intent:     model.IntentActive,
				}, nil
			})
			errs <- err
		}(i)
	}
	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent registration failed: %v", err)
		}
	}
	tok, err := m.Get(ctx, created.Token.ID)
	if err != nil {
		t.Fatal(err)
	}
	if tok.Uses != workers {
		t.Fatalf("token uses = %d, want %d", tok.Uses, workers)
	}
}

type listCountingStore struct {
	*memory.Store
	listCalls atomic.Int64
}

func (s *listCountingStore) ListObjects(ctx context.Context, tenant, kind string) ([]store.Object, error) {
	s.listCalls.Add(1)
	return s.Store.ListObjects(ctx, tenant, kind)
}

func TestPruneExpiredThrottlesRangeScans(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	backing := &listCountingStore{Store: memory.New()}
	m := New(backing, WithClock(func() time.Time { return now }), WithPruneInterval(time.Minute))
	ctx := context.Background()

	// 60 consecutive PruneExpired calls within one PruneInterval should trigger only 1 scan (3 ListObjects: RegistrationToken + EnrollmentToken + OnboardingResult).
	for range 60 {
		if err := m.PruneExpired(ctx); err != nil {
			t.Fatalf("PruneExpired: %v", err)
		}
	}
	if got := backing.listCalls.Load(); got != 3 {
		t.Fatalf("listCalls across 60 calls = %d, want 3 (1 scan round)", got)
	}

	// Creating a short-TTL token pulls nextPrune forward so it is pruned promptly after expiry.
	created, err := m.CreateRegistration(ctx, RegistrationTokenRequest{Tenant: "default", TTL: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(6 * time.Second)
	if err := m.PruneExpired(ctx); err != nil {
		t.Fatalf("PruneExpired after expiry: %v", err)
	}
	if _, err := m.Get(ctx, created.Token.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expired short-TTL token survived prune: err=%v", err)
	}
}

type batchPruneStore struct {
	*memory.Store
	maxTxn      int
	mu          sync.Mutex
	listCalls   int
	batchSizes  []int
	singleDels  int
	beforeApply func(call int, changes []store.ObjectChange) error
}

func (s *batchPruneStore) MaxTransactionChanges() int {
	return s.maxTxn
}

func (s *batchPruneStore) ListObjects(ctx context.Context, tenant, kind string) ([]store.Object, error) {
	s.mu.Lock()
	s.listCalls++
	s.mu.Unlock()
	return s.Store.ListObjects(ctx, tenant, kind)
}

func (s *batchPruneStore) ApplyObjects(ctx context.Context, changes []store.ObjectChange) error {
	s.mu.Lock()
	call := len(s.batchSizes) + 1
	s.batchSizes = append(s.batchSizes, len(changes))
	hook := s.beforeApply
	s.mu.Unlock()
	if s.maxTxn > 0 && len(changes) > s.maxTxn {
		return fmt.Errorf("%w: %d > %d", store.ErrTransactionTooLarge, len(changes), s.maxTxn)
	}
	if hook != nil {
		if err := hook(call, changes); err != nil {
			return err
		}
	}
	return s.Store.ApplyObjects(ctx, changes)
}

func (s *batchPruneStore) DeleteObjectIfVersion(ctx context.Context, key store.ObjectKey, rv int64) error {
	s.mu.Lock()
	s.singleDels++
	s.mu.Unlock()
	return s.Store.DeleteObjectIfVersion(ctx, key, rv)
}

func TestPruneExpiredBatchesAndCapsPerPass(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	backing := &batchPruneStore{Store: memory.New(), maxTxn: 64}
	m := New(backing, WithClock(func() time.Time { return now }), WithPruneInterval(time.Minute))

	// Create 320 expired records (200 registration tokens + 100 enrollment tokens + 20 onboarding results)
	// plus 5 unexpired registration tokens that must survive every pass.
	for range 200 {
		if _, err := m.CreateRegistration(ctx, RegistrationTokenRequest{Tenant: "default", TTL: 5 * time.Second}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 100 {
		if _, err := m.CreateEnrollment(ctx, EnrollmentTokenRequest{
			Tenant:     "default",
			NodeName:   fmt.Sprintf("node-%d", i),
			WorkloadID: fmt.Sprintf("spiffe://test/workload-%d", i),
			TTL:        5 * time.Second,
		}, ""); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 20 {
		raw, _ := json.Marshal(onboardingRecord{NodeID: fmt.Sprintf("node-%d", i), ExpiresAt: now.Add(5 * time.Second)})
		if _, err := backing.PutObject(ctx, store.Object{
			Key:  store.ObjectKey{Tenant: model.SystemTenant, Kind: KindOnboardingResult, Name: fmt.Sprintf("res-%d", i)},
			Data: raw,
		}); err != nil {
			t.Fatal(err)
		}
	}
	for range 5 {
		if _, err := m.CreateRegistration(ctx, RegistrationTokenRequest{Tenant: "default", TTL: time.Hour}); err != nil {
			t.Fatal(err)
		}
	}

	countAll := func() (reg, enroll, results int) {
		t.Helper()
		r, err := backing.Store.ListObjects(ctx, model.SystemTenant, KindRegistrationToken)
		if err != nil {
			t.Fatal(err)
		}
		e, err := backing.Store.ListObjects(ctx, model.SystemTenant, KindEnrollmentToken)
		if err != nil {
			t.Fatal(err)
		}
		o, err := backing.Store.ListObjects(ctx, model.SystemTenant, KindOnboardingResult)
		if err != nil {
			t.Fatal(err)
		}
		return len(r), len(e), len(o)
	}

	// Advance past the 5s TTL.
	now = now.Add(10 * time.Second)

	// Pass 1: capped at maxPrunePerPass (256), chunked into 4 batches of 64.
	if err := m.PruneExpired(ctx); err != nil {
		t.Fatalf("PruneExpired pass 1: %v", err)
	}
	reg, enroll, results := countAll()
	remaining := reg + enroll + results
	if remaining != (320-maxPrunePerPass)+5 {
		t.Fatalf("after pass 1 remaining=%d (reg=%d enroll=%d results=%d), want %d", remaining, reg, enroll, results, (320-maxPrunePerPass)+5)
	}
	backing.mu.Lock()
	if len(backing.batchSizes) != 4 || backing.singleDels != 0 {
		t.Fatalf("pass 1 batches=%v singleDels=%d, want 4 batches of 64 and 0 single deletes", backing.batchSizes, backing.singleDels)
	}
	for _, sz := range backing.batchSizes {
		if sz != 64 {
			t.Fatalf("pass 1 batch size=%d, want 64", sz)
		}
	}
	backing.mu.Unlock()

	// Pass 2 immediately at the same timestamp drains the remaining 64 expired records.
	if err := m.PruneExpired(ctx); err != nil {
		t.Fatalf("PruneExpired pass 2: %v", err)
	}
	reg, enroll, results = countAll()
	if reg != 5 || enroll != 0 || results != 0 {
		t.Fatalf("after pass 2 reg=%d enroll=%d results=%d, want 5/0/0", reg, enroll, results)
	}
	backing.mu.Lock()
	if len(backing.batchSizes) != 5 || backing.batchSizes[4] != 64 || backing.singleDels != 0 {
		t.Fatalf("pass 2 batches=%v singleDels=%d, want 5th batch of 64 and 0 single deletes", backing.batchSizes, backing.singleDels)
	}
	listsAfterPass2 := backing.listCalls
	backing.mu.Unlock()

	// Pass 3 immediately at the same timestamp is throttled again once caught up.
	if err := m.PruneExpired(ctx); err != nil {
		t.Fatalf("PruneExpired pass 3: %v", err)
	}
	backing.mu.Lock()
	if backing.listCalls != listsAfterPass2 {
		t.Fatalf("pass 3 was not throttled: listCalls=%d, want %d", backing.listCalls, listsAfterPass2)
	}
	backing.mu.Unlock()
}

func TestPruneExpiredFallsBackToSingleDeleteOnBatchConflict(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	backing := &batchPruneStore{Store: memory.New(), maxTxn: 10}
	m := New(backing, WithClock(func() time.Time { return now }), WithPruneInterval(time.Minute))

	for range 20 {
		if _, err := m.CreateRegistration(ctx, RegistrationTokenRequest{Tenant: "default", TTL: 5 * time.Second}); err != nil {
			t.Fatal(err)
		}
	}

	// Mutate the first token in batch 1 right before ApplyObjects so batch 1
	// hits store.ErrConflict and falls back to per-item conditional deletes,
	// while batch 2 still commits atomically in a single transaction.
	var conflictingKey store.ObjectKey
	backing.beforeApply = func(call int, changes []store.ObjectChange) error {
		if call != 1 {
			return nil
		}
		conflictingKey = changes[0].Object.Key
		cur, err := backing.Store.GetObject(ctx, conflictingKey)
		if err != nil {
			return err
		}
		_, err = backing.Store.PutObject(ctx, cur)
		return err
	}

	now = now.Add(10 * time.Second)
	if err := m.PruneExpired(ctx); err != nil {
		t.Fatalf("PruneExpired with batch conflict: %v", err)
	}
	objs, err := backing.Store.ListObjects(ctx, model.SystemTenant, KindRegistrationToken)
	if err != nil {
		t.Fatal(err)
	}
	if len(objs) != 1 || objs[0].Key != conflictingKey {
		t.Fatalf("remaining objects=%d, want only conflicting key %+v", len(objs), conflictingKey)
	}
	backing.mu.Lock()
	if len(backing.batchSizes) != 2 || backing.singleDels != 10 {
		t.Fatalf("batches=%v singleDels=%d, want 2 batch attempts and 10 single-item fallbacks", backing.batchSizes, backing.singleDels)
	}
	backing.mu.Unlock()

	// Next pass deletes the previously-conflicting token cleanly.
	backing.beforeApply = nil
	now = now.Add(2 * time.Minute)
	if err := m.PruneExpired(ctx); err != nil {
		t.Fatalf("PruneExpired follow-up pass: %v", err)
	}
	objs, err = backing.Store.ListObjects(ctx, model.SystemTenant, KindRegistrationToken)
	if err != nil {
		t.Fatal(err)
	}
	if len(objs) != 0 {
		t.Fatalf("remaining objects after follow-up=%d, want 0", len(objs))
	}

	// Fencing errors (*store.NotLeaderError) must abort immediately without single-item fallback.
	if _, err := m.CreateRegistration(ctx, RegistrationTokenRequest{Tenant: "default", TTL: 5 * time.Second}); err != nil {
		t.Fatal(err)
	}
	backing.mu.Lock()
	singleBefore := backing.singleDels
	backing.beforeApply = func(int, []store.ObjectChange) error {
		return &store.NotLeaderError{Hint: "leader:9443"}
	}
	backing.mu.Unlock()
	now = now.Add(10 * time.Second)
	var notLeader *store.NotLeaderError
	if err := m.PruneExpired(ctx); !errors.As(err, &notLeader) {
		t.Fatalf("fenced PruneExpired err=%v, want *store.NotLeaderError", err)
	}
	backing.mu.Lock()
	if backing.singleDels != singleBefore {
		t.Fatalf("fenced PruneExpired performed %d single-item fallbacks, want 0", backing.singleDels-singleBefore)
	}
	backing.mu.Unlock()
}
