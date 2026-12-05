package quota

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quotav1 "github.com/fastabc/fastmesh/internal/api/quota/v1"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store/memory"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeObserver struct {
	syncCalls       atomic.Int64
	expiredCalls    atomic.Int64
	reclaimedTotal  atomic.Int64
	checkpointCalls atomic.Int64
}

func (o *fakeObserver) RecordQuotaSync(_, _ string, _, _ int64, _ bool, _ time.Duration) {
	o.syncCalls.Add(1)
}
func (o *fakeObserver) RecordQuotaLeaseExpired(_, _ string, reclaimed int64) {
	o.expiredCalls.Add(1)
	o.reclaimedTotal.Add(reclaimed)
}
func (o *fakeObserver) RecordQuotaCheckpoint(_, _ string, _ error) {
	o.checkpointCalls.Add(1)
}

func TestManagerAdaptiveChunkingAndExhaustionBroadcast(t *testing.T) {
	ctx := context.Background()
	st := memory.New()
	obs := &fakeObserver{}
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)

	mgr := NewManager(st, st, Config{
		DefaultChunk:       400,
		MinChunk:           50,
		DefaultLeaseTTL:    20 * time.Second,
		MinLeaseTTL:        2 * time.Second,
		CheckpointInterval: 30 * time.Second,
		Observer:           obs,
	})
	mgr.now = func() time.Time { return now }

	subCh, err := mgr.Subscribe(ctx, "acme")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	if err := mgr.ApplyPolicy(ctx, model.QuotaPolicy{
		Tenant:       "acme",
		Metric:       "relay.bytes",
		Limit:        1000,
		DefaultChunk: 400,
		MinChunk:     50,
		LeaseTTL:     20 * time.Second,
		MinLeaseTTL:  2 * time.Second,
	}); err != nil {
		t.Fatalf("ApplyPolicy: %v", err)
	}
	// Policy apply should notify subscribers.
	select {
	case <-subCh:
	case <-time.After(time.Second):
		t.Fatal("expected policy apply notification")
	}

	// 1. Abundant headroom (1000/1000 = 100%): grants full DefaultChunk=400, TTL=20s.
	grants, err := mgr.SyncQuota("node-1", "acme", []*quotav1.QuotaUsageDelta{{
		Tenant:        "acme",
		Metric:        "relay.bytes",
		ConsumedDelta: 0,
		RequestCredit: 400,
		SeqId:         1,
	}})
	if err != nil {
		t.Fatalf("SyncQuota #1: %v", err)
	}
	if len(grants) != 1 || grants[0].GrantedCredit != 400 || grants[0].LeaseTtlMs != 20000 || grants[0].Exhausted {
		t.Fatalf("unexpected grant #1: %+v", grants[0])
	}

	// 2. Consume 400 and request more (600/1000 = 60% -> still >= 50% -> 400).
	grants, err = mgr.SyncQuota("node-1", "acme", []*quotav1.QuotaUsageDelta{{
		Tenant:        "acme",
		Metric:        "relay.bytes",
		ConsumedDelta: 400,
		RequestCredit: 400,
		SeqId:         2,
	}})
	if err != nil {
		t.Fatalf("SyncQuota #2: %v", err)
	}
	if grants[0].GrantedCredit != 400 || grants[0].RemainingGlobal != 200 {
		t.Fatalf("unexpected grant #2: %+v", grants[0])
	}

	// 3. Another node requests while only 200/1000 (20%) remains -> adaptive chunk shrinks to DefaultChunk/2=200, TTL=10s.
	grants, err = mgr.SyncQuota("node-2", "acme", []*quotav1.QuotaUsageDelta{{
		Tenant:        "acme",
		Metric:        "relay.bytes",
		ConsumedDelta: 0,
		RequestCredit: 400,
		SeqId:         1,
	}})
	if err != nil {
		t.Fatalf("SyncQuota #3: %v", err)
	}
	if grants[0].GrantedCredit != 200 || grants[0].LeaseTtlMs != 10000 {
		t.Fatalf("expected adaptive shrink (200, 10000ms), got %+v", grants[0])
	}

	// 4. Consume remaining 600 across nodes -> hits limit 1000 -> exhausted=true + broadcast.
	grants, err = mgr.SyncQuota("node-1", "acme", []*quotav1.QuotaUsageDelta{{
		Tenant:        "acme",
		Metric:        "relay.bytes",
		ConsumedDelta: 400,
		RequestCredit: 400,
		SeqId:         3,
	}})
	if err != nil {
		t.Fatalf("SyncQuota #4: %v", err)
	}
	if grants[0].Exhausted {
		t.Fatalf("should not be exhausted at 800/1000: %+v", grants[0])
	}

	grants, err = mgr.SyncQuota("node-2", "acme", []*quotav1.QuotaUsageDelta{{
		Tenant:        "acme",
		Metric:        "relay.bytes",
		ConsumedDelta: 200,
		RequestCredit: 400,
		SeqId:         2,
	}})
	if err != nil {
		t.Fatalf("SyncQuota #5: %v", err)
	}
	if !grants[0].Exhausted || grants[0].GrantedCredit != 0 {
		t.Fatalf("expected exhausted grant at 1000/1000, got %+v", grants[0])
	}
	select {
	case <-subCh:
	case <-time.After(time.Second):
		t.Fatal("expected exhaustion broadcast notification")
	}

	// Verify BuildSnapshot includes exhausted metric.
	_, _, res, _, err := mgr.BuildSnapshot(ctx, "acme", nil)
	if err != nil {
		t.Fatalf("BuildSnapshot: %v", err)
	}
	var snap model.QuotaStateSnapshot
	if err := json.Unmarshal(res.GetResource().GetValue(), &snap); err != nil {
		t.Fatalf("unmarshal snapshot: %v", err)
	}
	if len(snap.Exhausted) != 1 || snap.Exhausted[0] != "relay.bytes" {
		t.Fatalf("unexpected exhausted set in snapshot: %+v", snap.Exhausted)
	}
	if obs.syncCalls.Load() != 5 {
		t.Fatalf("expected 5 observer sync calls, got %d", obs.syncCalls.Load())
	}
}

func TestManagerIdempotentSeqAndTTLReclaim(t *testing.T) {
	ctx := context.Background()
	st := memory.New()
	obs := &fakeObserver{}
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)

	mgr := NewManager(st, st, Config{
		DefaultChunk:    100,
		MinChunk:        10,
		DefaultLeaseTTL: 10 * time.Second,
		MinLeaseTTL:     2 * time.Second,
		Observer:        obs,
	})
	mgr.now = func() time.Time { return now }

	if err := mgr.ApplyPolicy(ctx, model.QuotaPolicy{
		Tenant:       "acme",
		Metric:       "req.count",
		Limit:        150,
		DefaultChunk: 100,
		MinChunk:     10,
		LeaseTTL:     10 * time.Second,
		MinLeaseTTL:  2 * time.Second,
	}); err != nil {
		t.Fatal(err)
	}

	delta := &quotav1.QuotaUsageDelta{
		Tenant:        "acme",
		Metric:        "req.count",
		ConsumedDelta: 20,
		RequestCredit: 100,
		SeqId:         1,
	}
	g1, err := mgr.SyncQuota("node-a", "acme", []*quotav1.QuotaUsageDelta{delta})
	if err != nil {
		t.Fatal(err)
	}
	// Retry exact same seq_id=1 (simulating dropped network response).
	g1Retry, err := mgr.SyncQuota("node-a", "acme", []*quotav1.QuotaUsageDelta{delta})
	if err != nil {
		t.Fatal(err)
	}
	if g1[0].GrantedCredit != g1Retry[0].GrantedCredit || g1[0].AckSeqId != g1Retry[0].AckSeqId {
		t.Fatalf("idempotent retry mismatch: %+v vs %+v", g1[0], g1Retry[0])
	}
	usage, ok := mgr.GetUsage("acme", "req.count")
	if !ok || usage.Used != 20 || usage.Leased != 100 || usage.Remaining != 30 {
		t.Fatalf("expected Used=20, Leased=100, Remaining=30 after idempotent retry; got %+v", usage)
	}

	// Simulate node-a crashing: advance clock past TTL and prune.
	now = now.Add(11 * time.Second)
	if pruned := mgr.PruneExpiredLeases(now); pruned != 1 {
		t.Fatalf("expected 1 pruned lease, got %d", pruned)
	}
	if obs.reclaimedTotal.Load() != 100 {
		t.Fatalf("expected 100 reclaimed credit recorded, got %d", obs.reclaimedTotal.Load())
	}
	usage, _ = mgr.GetUsage("acme", "req.count")
	if usage.Used != 20 || usage.Leased != 0 || usage.Remaining != 130 {
		t.Fatalf("expected reclaimed pool Remaining=130, got %+v", usage)
	}

	// node-b can now lease from the reclaimed pool and release cleanly on close.
	g2, err := mgr.SyncQuota("node-b", "acme", []*quotav1.QuotaUsageDelta{{
		Tenant:        "acme",
		Metric:        "req.count",
		ConsumedDelta: 0,
		RequestCredit: 100,
		SeqId:         1,
	}})
	if err != nil || g2[0].GrantedCredit != 100 {
		t.Fatalf("node-b lease after reclaim = (%+v, %v)", g2, err)
	}
	_, err = mgr.SyncQuota("node-b", "acme", []*quotav1.QuotaUsageDelta{{
		Tenant:        "acme",
		Metric:        "req.count",
		ConsumedDelta: 30,
		RequestCredit: 0,
		SeqId:         2,
		ReleaseLease:  true,
	}})
	if err != nil {
		t.Fatal(err)
	}
	usage, _ = mgr.GetUsage("acme", "req.count")
	if usage.Used != 50 || usage.Leased != 0 || usage.Remaining != 100 {
		t.Fatalf("expected Used=50, Leased=0, Remaining=100 after ReleaseLease, got %+v", usage)
	}
}

func TestManagerCheckpointAndLeaderFailover(t *testing.T) {
	ctx := context.Background()
	st := memory.New()
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)

	leader1 := NewManager(st, st, Config{CheckpointInterval: 30 * time.Second})
	leader1.now = func() time.Time { return now }

	if err := leader1.ApplyPolicy(ctx, model.QuotaPolicy{
		Tenant:       "acme",
		Metric:       "bytes",
		Limit:        1000,
		DefaultChunk: 200,
		MinChunk:     50,
	}); err != nil {
		t.Fatal(err)
	}

	// Node reports seq 1 (consumed 150) and seq 2 (consumed 100).
	if _, err := leader1.SyncQuota("n1", "acme", []*quotav1.QuotaUsageDelta{{
		Tenant: "acme", Metric: "bytes", ConsumedDelta: 150, RequestCredit: 200, SeqId: 1,
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := leader1.SyncQuota("n1", "acme", []*quotav1.QuotaUsageDelta{{
		Tenant: "acme", Metric: "bytes", ConsumedDelta: 100, RequestCredit: 200, SeqId: 2,
	}}); err != nil {
		t.Fatal(err)
	}
	// Force checkpoint flush (e.g. periodic or graceful shutdown).
	if err := leader1.FlushCheckpoints(ctx, true); err != nil {
		t.Fatalf("FlushCheckpoints: %v", err)
	}

	// New Leader starts and loads from ObjectStore.
	leader2 := NewManager(st, st, Config{CheckpointInterval: 30 * time.Second})
	leader2.now = func() time.Time { return now.Add(time.Second) }
	if err := leader2.LoadFromStore(ctx); err != nil {
		t.Fatalf("LoadFromStore: %v", err)
	}

	usage, ok := leader2.GetUsage("acme", "bytes")
	if !ok || usage.Used != 250 || usage.Leased != 0 {
		t.Fatalf("unexpected usage after failover load: %+v", usage)
	}

	// Node replays seq 2 (already checkpointed): must NOT double-count!
	gReplay, err := leader2.SyncQuota("n1", "acme", []*quotav1.QuotaUsageDelta{{
		Tenant: "acme", Metric: "bytes", ConsumedDelta: 100, RequestCredit: 200, SeqId: 2,
	}})
	if err != nil {
		t.Fatal(err)
	}
	if gReplay[0].AckSeqId != 2 || gReplay[0].GrantedCredit != 0 {
		t.Fatalf("unexpected replay grant after failover: %+v", gReplay[0])
	}
	usage, _ = leader2.GetUsage("acme", "bytes")
	if usage.Used != 250 {
		t.Fatalf("replayed seq 2 double-counted: Used=%d", usage.Used)
	}

	// Node sends uncheckpointed seq 3 (consumed 120): applied cleanly.
	g3, err := leader2.SyncQuota("n1", "acme", []*quotav1.QuotaUsageDelta{{
		Tenant: "acme", Metric: "bytes", ConsumedDelta: 120, RequestCredit: 200, SeqId: 3,
	}})
	if err != nil {
		t.Fatal(err)
	}
	if g3[0].AckSeqId != 3 || g3[0].GrantedCredit <= 0 {
		t.Fatalf("unexpected seq 3 grant: %+v", g3[0])
	}
	usage, _ = leader2.GetUsage("acme", "bytes")
	if usage.Used != 370 {
		t.Fatalf("expected Used=370 after seq 3, got %d", usage.Used)
	}
}

func TestManagerTenantIsolationAndResetAndConcurrency(t *testing.T) {
	ctx := context.Background()
	st := memory.New()
	mgr := NewManager(st, st, Config{})

	if err := mgr.ApplyPolicy(ctx, model.QuotaPolicy{
		Tenant:       "acme",
		Metric:       "bytes",
		Limit:        1000,
		DefaultChunk: 100,
		MinChunk:     10,
	}); err != nil {
		t.Fatal(err)
	}

	// Cross-tenant sync must be rejected.
	_, err := mgr.SyncQuota("n1", "other", []*quotav1.QuotaUsageDelta{{
		Tenant: "acme", Metric: "bytes", ConsumedDelta: 10, RequestCredit: 10, SeqId: 1,
	}})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for cross-tenant sync, got %v", err)
	}

	// Concurrent multi-node consumption under -race.
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			nodeID := "node-" + string(rune('a'+idx))
			for seq := int64(1); seq <= 20; seq++ {
				_, err := mgr.SyncQuota(nodeID, "acme", []*quotav1.QuotaUsageDelta{{
					Tenant: "acme", Metric: "bytes", ConsumedDelta: 10, RequestCredit: 50, SeqId: seq,
				}})
				if err != nil {
					t.Errorf("SyncQuota(%s, %d): %v", nodeID, seq, err)
					return
				}
			}
		}(i)
	}
	wg.Wait()

	usage, ok := mgr.GetUsage("acme", "bytes")
	if !ok || usage.Used != 1600 || !usage.Exhausted {
		t.Fatalf("unexpected concurrent usage: %+v", usage)
	}

	// ResetUsage clears usage and exhaustion.
	subCh, err := mgr.Subscribe(ctx, "acme")
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.ResetUsage(ctx, "acme", "bytes"); err != nil {
		t.Fatalf("ResetUsage: %v", err)
	}
	select {
	case <-subCh:
	case <-time.After(time.Second):
		t.Fatal("expected notification after ResetUsage")
	}
	usage, _ = mgr.GetUsage("acme", "bytes")
	if usage.Used != 0 || usage.Exhausted {
		t.Fatalf("expected cleared usage after ResetUsage, got %+v", usage)
	}
}
