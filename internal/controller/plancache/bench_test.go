package plancache

import (
	"context"
	"encoding/json"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/internal/controller/index"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// Each miss operation is a batch of eight requests against a fresh cache.
// State decoding is warmed separately; signatures, I/O and store updates are excluded.
func BenchmarkCache(b *testing.B) {
	f, snapshots := newCacheFixture(b, 8, 100)
	for _, s := range snapshots {
		if _, err := s.DecodedState(); err != nil {
			b.Fatal(err)
		}
	}
	for _, mode := range []string{"Hit", "MissSameRecipient", "MissSameTenant", "MissManyTenants"} {
		b.Run(mode, func(b *testing.B) {
			var cache Cache
			var compiles atomic.Int64
			record := func(time.Duration, error) { compiles.Add(1) }
			call := func(c *Cache, worker int) {
				s := snapshots[0]
				if mode == "MissManyTenants" {
					s = snapshots[worker]
				}
				id := "node"
				if mode == "MissSameTenant" {
					id = fmt.Sprintf("node-%d", worker)
				}
				if _, _, err := c.Resource(context.Background(), s, model.NodeIdentity{Tenant: s.Tenant, NodeID: id, WorkloadID: f.owner}, model.PlanTypeURL, f.now, time.Minute, record); err != nil {
					b.Error(err)
				}
			}
			call(&cache, 0)
			compiles.Store(0)
			b.ReportAllocs()
			b.ResetTimer()
			if mode == "Hit" {
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						call(&cache, 0)
					}
				})
			} else {
				for range b.N {
					var batch Cache
					var wg sync.WaitGroup
					for worker := range 8 {
						wg.Go(func() { call(&batch, worker) })
					}
					wg.Wait()
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(compiles.Load())/float64(b.N), "compiles/op")
		})
	}
	// Capture a real lease-only revision, then a real bind policy revocation.
	e := f.endpoint(snapshots[0].Tenant, "service-0")
	e.LeaseExpiresAt = e.LeaseExpiresAt.Add(time.Minute)
	revision := f.put(e.Tenant, model.EndpointKind, storekeys.Endpoint(e.Tenant, e.Service, e.Owner, e.InstanceID).Name, endpoint.Record{Endpoint: e})
	lease := f.capture(e.Tenant, revision)
	if err := f.objects.DeleteObject(context.Background(), store.ObjectKey{Tenant: e.Tenant, Kind: model.BindPolicyKind, Name: e.Service}); err != nil {
		b.Fatal(err)
	}
	topology := f.capture(e.Tenant, revision+1)
	for name, next := range map[string]*index.TenantView{"LeaseRevision": lease, "RevocationRevision": topology} {
		b.Run(name, func(b *testing.B) {
			if _, err := next.DecodedState(); err != nil {
				b.Fatal(err)
			}
			recipient := model.NodeIdentity{Tenant: next.Tenant, NodeID: "node", WorkloadID: f.owner}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var cache Cache
				for _, s := range []*index.TenantView{snapshots[0], next} {
					if _, _, err := cache.Resource(context.Background(), s, recipient, model.PlanTypeURL, f.now, time.Minute, nil); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}

func BenchmarkCacheCapacity(b *testing.B) {
	for _, services := range []int{100, 1000} {
		b.Run(fmt.Sprint(services), func(b *testing.B) {
			f, snaps := newCacheFixture(b, 1, services)
			s := snaps[0]
			if _, err := s.DecodedState(); err != nil {
				b.Fatal(err)
			}
			var peak uint64
			for range b.N {
				c := &Cache{MaxEntries: 16, MaxPending: 64, Parallelism: 8}
				start := time.Now()
				var wg sync.WaitGroup
				for i := range 32 {
					wg.Go(func() {
						recipient := model.NodeIdentity{Tenant: s.Tenant, NodeID: fmt.Sprint(i), WorkloadID: f.owner}
						for range 2 {
							if _, _, err := c.Resource(context.Background(), s, recipient, model.PlanTypeURL, f.now, time.Minute, nil); err != nil {
								b.Error(err)
							}
						}
					})
				}
				wg.Wait()
				stats := c.Stats()
				if stats.Entries > 16 || stats.Pending != 0 || stats.Running != 0 || time.Since(start) > 10*time.Second {
					b.Fatalf("capacity budget: %+v", stats)
				}
				var mem runtime.MemStats
				runtime.ReadMemStats(&mem)
				peak = max(peak, mem.HeapAlloc)
				b.ReportMetric(float64(stats.QueueWait.Nanoseconds()), "queue-ns/batch")
				b.ReportMetric(float64(stats.Rejected), "rejected/batch")
				b.ReportMetric(float64(stats.Hits), "hits/batch")
			}
			b.ReportMetric(float64(peak), "sampled-heap-bytes")
		})
	}
}

func seedBenchIndex(tb testing.TB) (*index.TenantView, model.NodeIdentity) {
	tb.Helper()
	ctx := context.Background()
	s := memory.New()
	svc := model.Service{
		Tenant: "default",
		Name:   "payments",
		Ports:  []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}},
	}
	svcData, _ := json.Marshal(struct {
		Spec model.Service `json:"spec"`
	}{Spec: svc})
	if _, err := s.PutObject(ctx, store.Object{
		Key:  store.ObjectKey{Tenant: "default", Kind: model.ServiceKind, Name: "payments"},
		Data: svcData,
	}); err != nil {
		tb.Fatal(err)
	}
	idx := index.New(s, s)
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- idx.Run(runCtx) }()
	tb.Cleanup(func() { cancel(); <-done })
	view, err := idx.TenantView(ctx, "default")
	if err != nil {
		tb.Fatal(err)
	}
	recipient := model.NodeIdentity{
		Tenant:     "default",
		NodeID:     "node-1",
		WorkloadID: spiffeid.RequireFromString("spiffe://test/orders"),
	}
	return view, recipient
}

func TestResourceSignatureCacheHit(t *testing.T) {
	view, recipient := seedBenchIndex(t)
	var cache Cache
	now := time.Now().UTC().Truncate(time.Second)
	res1, _, sig1, err := cache.ResourceWithSignature(context.Background(), view, recipient, model.PlanTypeURL, now, time.Minute, nil)
	if err != nil {
		t.Fatal(err)
	}
	wantSig := &discoveryv1.SnapshotSignature{Algorithm: "ES256", KeyId: "k1", Value: []byte("sig")}
	sig1.Store(wantSig)

	res2, _, sig2, err := cache.ResourceWithSignature(context.Background(), view, recipient, model.PlanTypeURL, now, time.Minute, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res1 != res2 || sig2.Load() != wantSig {
		t.Fatalf("same-second hit did not reuse resource and signature")
	}
}

func BenchmarkResourceSameSecond(b *testing.B) {
	view, recipient := seedBenchIndex(b)
	var cache Cache
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	if _, _, err := cache.Resource(ctx, view, recipient, model.PlanTypeURL, now, time.Minute, nil); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, _, err := cache.Resource(ctx, view, recipient, model.PlanTypeURL, now, time.Minute, nil); err != nil {
			b.Fatal(err)
		}
	}
}
