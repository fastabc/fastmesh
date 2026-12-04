package controller

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"
)

type transientLeaseStore struct {
	*memory.Store
	failFirst int32
	attempts  atomic.Int32
	err       error
}

func (s *transientLeaseStore) AcquireLease(ctx context.Context, req store.LeaseRequest) (store.Lease, bool, error) {
	if s.attempts.Add(1) <= s.failFirst {
		if s.err != nil {
			return store.Lease{}, false, s.err
		}
		return store.Lease{}, false, errors.New("temporary lease store outage")
	}
	return s.Store.AcquireLease(ctx, req)
}

func TestServeStartsAsStandbyAndRecoversFromTransientInitialElectionError(t *testing.T) {
	backing := memory.New()
	leases := &transientLeaseStore{
		Store:     backing,
		failFirst: 2, // Fail both Serve's and Run's initial TryAcquire so runElection must recover.
	}
	c, err := New(Config{
		ID:                "serve-standby-recovery",
		Objects:           backing,
		Leases:            leases,
		DevInsecure:       true,
		LeaseTTL:          30 * time.Millisecond,
		ReconcileInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	serveCtx, stopServe := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- c.Serve(serveCtx, lis) }()

	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	for !c.Active() {
		select {
		case err := <-done:
			t.Fatalf("Serve exited instead of starting as standby on transient election error: %v", err)
		case <-deadline.C:
			t.Fatalf("controller did not recover leadership via runElection (attempts=%d)", leases.attempts.Load())
		case <-time.After(5 * time.Millisecond):
		}
	}
	if attempts := leases.attempts.Load(); attempts < 3 {
		t.Fatalf("AcquireLease attempts=%d, want >= 3", attempts)
	}
	if hint := c.elector.Lease().LeaderHint; hint != lis.Addr().String() {
		t.Fatalf("LeaderHint=%q, want %q", hint, lis.Addr().String())
	}

	stopServe()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Serve shutdown: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("Serve did not exit after cancellation")
	}
}

func TestServeReturnsContextErrorOnInitialElectionCancellation(t *testing.T) {
	backing := memory.New()
	serveCtx, cancel := context.WithCancel(context.Background())
	leases := &transientLeaseStore{
		Store:     backing,
		failFirst: 1,
		err:       context.DeadlineExceeded,
	}
	c, err := New(Config{
		ID:          "serve-ctx-cancel",
		Objects:     backing,
		Leases:      leases,
		DevInsecure: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	defer cancel()

	if err := c.Serve(serveCtx, lis); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Serve err=%v, want context.DeadlineExceeded", err)
	}
}
