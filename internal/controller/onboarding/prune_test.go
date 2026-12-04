package onboarding

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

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
