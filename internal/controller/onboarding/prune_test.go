package onboarding

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"
)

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
