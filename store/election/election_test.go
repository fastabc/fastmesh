package election

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/store/memory"
)

func TestElectorActivePassiveTakeoverAfterExpiry(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 5, 28, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	backend := memory.New()

	active := New(backend, Config{Holder: "controller-a", Advertise: "controller-a:7443", TTL: time.Second, Clock: clock})
	standby := New(backend, Config{Holder: "controller-b", TTL: time.Second, Clock: clock})

	ok, err := active.TryAcquire(context.Background())
	if err != nil || !ok {
		t.Fatalf("active.TryAcquire() ok=%v err=%v, want active", ok, err)
	}
	if active.Lease().LeaderHint != "controller-a:7443" {
		t.Fatalf("leader hint=%q", active.Lease().LeaderHint)
	}
	ok, err = standby.TryAcquire(context.Background())
	if err != nil {
		t.Fatalf("standby.TryAcquire() err=%v", err)
	}
	if ok {
		t.Fatal("standby acquired lease before active expired")
	}

	now = now.Add(2 * time.Second)
	ok, err = standby.TryAcquire(context.Background())
	if err != nil || !ok {
		t.Fatalf("standby.TryAcquire() after expiry ok=%v err=%v, want active", ok, err)
	}
}

func TestElectorRenewRequiresToken(t *testing.T) {
	t.Parallel()

	backend := memory.New()
	a := New(backend, Config{Holder: "controller-a", TTL: time.Second})
	if ok, err := a.TryAcquire(context.Background()); err != nil || !ok {
		t.Fatalf("TryAcquire() ok=%v err=%v, want active", ok, err)
	}
	if ok, err := a.Renew(context.Background()); err != nil || !ok {
		t.Fatalf("Renew() ok=%v err=%v, want active", ok, err)
	}
}

func TestElectorSetAdvertiseConcurrentWithAcquireAndRenew(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := memory.New()
	e := New(st, Config{
		LeaseName: "controller",
		Holder:    "c1",
		Advertise: "127.0.0.1:7443",
		TTL:       time.Minute,
	})

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := range 100 {
			e.SetAdvertise(fmt.Sprintf("127.0.0.1:%d", 8000+i))
		}
	}()
	go func() {
		defer wg.Done()
		for range 50 {
			_, _ = e.TryAcquire(ctx)
			_, _ = e.Renew(ctx)
		}
	}()
	wg.Wait()
}

// Each controller cell has with its own leader lease.
// Two cells contending for one lease would elect one leader across cells,
// rather than one independent leader per cell.
func TestLeaseNameIsScopedByCell(t *testing.T) {
	if got := LeaseNameFor("cn"); got == LeaseNameFor("us") {
		t.Fatalf("cn and us share the lease %q", got)
	}
	if got := LeaseNameFor("cn"); got != DefaultLeaseName+"/cn" {
		t.Fatalf("lease=%q", got)
	}
}

// A deployment that never configured cells keeps the lease it already holds.
// A new name here would make an upgrade look like a leaderless control plane
// to the offline tooling that reads this lease, and to the operator watching
// two processes both believe they are active during the changeover.
func TestUncelledLeaseKeepsItsName(t *testing.T) {
	if got := LeaseNameFor(""); got != DefaultLeaseName {
		t.Fatalf("lease=%q, want the name a single-cell deployment already uses", got)
	}
	if got := LeaseNameFor("   "); got != DefaultLeaseName {
		t.Fatalf("lease=%q, want blank treated as uncelled", got)
	}
}
