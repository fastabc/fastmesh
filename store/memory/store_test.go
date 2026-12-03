package memory

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/storetest"
)

func TestWatchConformance(t *testing.T) {
	storetest.RunWatchConformance(t, func(t *testing.T) store.WatchableStore {
		t.Helper()
		return New()
	})
}

func TestObjectVersionConformance(t *testing.T) {
	storetest.RunObjectVersionConformance(t, func(t *testing.T) store.ObjectStore {
		t.Helper()
		return New()
	})
}

func TestLeaseAcquireRenewRelease(t *testing.T) {
	t.Parallel()

	s := New()
	now := time.Date(2026, 5, 28, 12, 0, 0, 0, time.UTC)
	lease, ok, err := s.AcquireLease(context.Background(), store.LeaseRequest{
		Name:   "controller",
		Holder: "a",
		TTL:    time.Second,
		Now:    now,
	})
	if err != nil || !ok {
		t.Fatalf("AcquireLease ok=%v err=%v, want acquired", ok, err)
	}

	_, ok, err = s.AcquireLease(context.Background(), store.LeaseRequest{
		Name:   "controller",
		Holder: "b",
		TTL:    time.Second,
		Now:    now,
	})
	if err != nil {
		t.Fatalf("AcquireLease contender err=%v", err)
	}
	if ok {
		t.Fatal("contender acquired unexpired lease")
	}

	renewed, ok, err := s.RenewLease(context.Background(), store.LeaseRequest{
		Name:   "controller",
		Holder: "a",
		Token:  lease.Token,
		TTL:    time.Second,
		Now:    now.Add(500 * time.Millisecond),
	})
	if err != nil || !ok {
		t.Fatalf("RenewLease ok=%v err=%v, want renewed", ok, err)
	}
	if !renewed.ExpiresAt.After(lease.ExpiresAt) {
		t.Fatalf("renewed expiry %v did not extend %v", renewed.ExpiresAt, lease.ExpiresAt)
	}

	if err := s.ReleaseLease(context.Background(), store.LeaseRequest{Name: "controller", Holder: "a", Token: lease.Token}); err != nil {
		t.Fatalf("ReleaseLease returned error: %v", err)
	}
}

func TestLeaseExpiryConformance(t *testing.T) {
	storetest.RunLeaseExpiryConformance(t, func(t *testing.T) store.LeaseStore { return New() })
}

func transactionBackend(t *testing.T) store.ObjectStore { return New() }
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
	storetest.RunViewConformance(t, func(t *testing.T) store.ObjectStore { return New() })
}

func revisionBackend(t *testing.T) *Store { t.Helper(); return New() }
func TestRevisionWatchConformance(t *testing.T) {
	storetest.RunRevisionWatchConformance(t, func(t *testing.T) store.RevisionWatcher { return revisionBackend(t) })
}
func TestRevisionWatchOverflowCloses(t *testing.T) {
	st := revisionBackend(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	batches, err := st.WatchRevisions(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < revisionWatchBuffer+64; i++ {
		if _, err := st.PutObject(ctx, store.Object{Key: store.ObjectKey{Kind: "Service", Name: fmt.Sprint(i)}}); err != nil {
			t.Fatal(err)
		}
	}
	if st.DroppedWatchEvents() == 0 {
		t.Fatal("overflow did not record dropped watch events")
	}
	deadline := time.After(5 * time.Second)
	for {
		select {
		case _, ok := <-batches:
			if !ok {
				return
			}
		case <-deadline:
			t.Fatal("overflow did not close watch")
		}
	}
}
