package node

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/controller"
	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store/memory"
)

type testQuotaObserver struct {
	syncs       atomic.Int64
	expirations atomic.Int64
	checkpoints atomic.Int64
}

func (o *testQuotaObserver) RecordQuotaSync(_, _ string, _, _ int64, _ bool, _ time.Duration) {
	o.syncs.Add(1)
}
func (o *testQuotaObserver) RecordQuotaLeaseExpired(_, _ string, _ int64) {
	o.expirations.Add(1)
}
func (o *testQuotaObserver) RecordQuotaCheckpoint(_, _ string, _ error) {
	o.checkpoints.Add(1)
}

func TestUsageQuotaMultiNodeExhaustionBroadcastAndReset(t *testing.T) {
	issue, _ := lifecycleIssuer(t)
	node1Cert, node2Cert, controllerID := issue("quota-n1", 2), issue("quota-n2", 3), issue("controller", 4)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	backing := memory.New()
	obs := &testQuotaObserver{}
	c, err := controller.New(
		controller.Config{
			ID:                "quota-ctrl",
			Cell:              "us-west",
			Objects:           backing,
			Leases:            backing,
			Identity:          controllerID,
			TrustDomain:       "test",
			EndpointTTL:       3 * time.Second,
			PlanValidity:      5 * time.Second,
			ReconcileInterval: 50 * time.Millisecond,
		},
		controller.WithDiscovery(controller.DiscoveryConfig{
			HeartbeatInterval: 200 * time.Millisecond,
			CoalesceWindow:    10 * time.Millisecond,
		}),
		controller.WithQuotaConfig(controller.QuotaConfig{
			DefaultChunk:       200,
			MinChunk:           25,
			DefaultLeaseTTL:    10 * time.Second,
			MinLeaseTTL:        time.Second,
			CheckpointInterval: 200 * time.Millisecond,
		}),
		controller.WithQuotaObserver(obs),
	)
	if err != nil {
		t.Fatal(err)
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctrlCtx, stopCtrl := context.WithCancel(ctx)
	ctrlDone := make(chan error, 1)
	go func() { ctrlDone <- c.Serve(ctrlCtx, lis) }()
	t.Cleanup(func() {
		stopCtrl()
		if err := <-ctrlDone; err != nil {
			t.Errorf("controller.Serve: %v", err)
		}
	})
	waitUntil(t, ctx, c.Active)

	if err := c.ApplyQuotaPolicy(ctx, model.QuotaPolicy{
		Tenant:        "default",
		Metric:        "relay.bytes",
		Limit:         1000,
		DefaultChunk:  200,
		MinChunk:      25,
		LeaseTTL:      10 * time.Second,
		MinLeaseTTL:   time.Second,
		MaxConcurrent: 2,
	}); err != nil {
		t.Fatalf("ApplyQuotaPolicy: %v", err)
	}

	tok1, err := c.CreateRegistrationToken(ctx, controller.RegistrationTokenRequest{Tenant: "default"})
	if err != nil {
		t.Fatal(err)
	}
	tok2, err := c.CreateRegistrationToken(ctx, controller.RegistrationTokenRequest{Tenant: "default"})
	if err != nil {
		t.Fatal(err)
	}

	n1, err := Open(ctx, node1Cert,
		WithController(lis.Addr().String(), controllerID.svid.ID.String()),
		WithTenant("default"),
		WithRegistrationToken(tok1.Raw),
		WithStateDir(t.TempDir()),
		WithControlOnly(),
		WithTimeouts(300*time.Millisecond, 300*time.Millisecond, time.Second),
		WithQuotaClient(QuotaClientConfig{
			SyncInterval:   100 * time.Millisecond,
			RenewWatermark: 0.30,
			RPCTimeout:     time.Second,
		}),
	)
	if err != nil {
		t.Fatalf("node1 Open: %v", err)
	}
	t.Cleanup(func() { _ = n1.Close() })

	n2, err := Open(ctx, node2Cert,
		WithController(lis.Addr().String(), controllerID.svid.ID.String()),
		WithTenant("default"),
		WithRegistrationToken(tok2.Raw),
		WithStateDir(t.TempDir()),
		WithControlOnly(),
		WithTimeouts(300*time.Millisecond, 300*time.Millisecond, time.Second),
		WithQuotaClient(QuotaClientConfig{
			SyncInterval:   100 * time.Millisecond,
			RenewWatermark: 0.30,
			RPCTimeout:     time.Second,
		}),
	)
	if err != nil {
		t.Fatalf("node2 Open: %v", err)
	}
	t.Cleanup(func() { _ = n2.Close() })

	// Wait until both nodes receive the initial fastmesh.quota.v1 snapshot.
	waitUntil(t, ctx, func() bool {
		return n1.Quota().snapshotReceived.Load() && n2.Quota().snapshotReceived.Load()
	})

	// 1. Verify local MaxConcurrent=2 enforcement without network calls.
	rel1, err := n1.Quota().Acquire(ctx, "default", "relay.bytes")
	if err != nil {
		t.Fatalf("Acquire #1: %v", err)
	}
	rel2, err := n1.Quota().Acquire(ctx, "default", "relay.bytes")
	if err != nil {
		t.Fatalf("Acquire #2: %v", err)
	}
	if _, err := n1.Quota().Acquire(ctx, "default", "relay.bytes"); !errors.Is(err, model.ErrQuotaExceeded) {
		t.Fatalf("Acquire #3 err=%v, want ErrQuotaExceeded", err)
	}
	rel1()
	rel2()

	// 2. Concurrent multi-node consumption until global exhaustion.
	var consumedTotal atomic.Int64
	var wg sync.WaitGroup
	for _, qc := range []*QuotaClient{n1.Quota(), n2.Quota()} {
		for range 4 {
			wg.Add(1)
			go func(client *QuotaClient) {
				defer wg.Done()
				for range 60 {
					if err := client.Consume(ctx, "default", "relay.bytes", 10); err == nil {
						consumedTotal.Add(10)
					} else {
						return
					}
				}
			}(qc)
		}
	}
	wg.Wait()

	// Flush pending deltas so controller observes full consumption.
	_ = n1.Quota().Flush(ctx)
	_ = n2.Quota().Flush(ctx)

	// Both nodes must receive global exhausted cutoff via fastmesh.quota.v1 in < 500ms.
	cutoffStart := time.Now()
	waitUntil(t, ctx, func() bool {
		return n1.Quota().IsExhausted("default", "relay.bytes") && n2.Quota().IsExhausted("default", "relay.bytes")
	})
	if elapsed := time.Since(cutoffStart); elapsed > 500*time.Millisecond {
		t.Fatalf("global exhaustion broadcast took %v, want < 500ms", elapsed)
	}
	if err := n2.Quota().Consume(ctx, "default", "relay.bytes", 1); !errors.Is(err, model.ErrQuotaExceeded) {
		t.Fatalf("Consume after exhaustion err=%v, want ErrQuotaExceeded", err)
	}

	usage, ok := c.GetQuotaUsage("default", "relay.bytes")
	if !ok || !usage.Exhausted || usage.Used < 1000 {
		t.Fatalf("unexpected controller usage after exhaustion: %+v (ok=%v)", usage, ok)
	}
	// Adaptive chunking bounds concurrent overshoot tightly relative to 1000 limit.
	if consumedTotal.Load() < 1000 || consumedTotal.Load() > 1400 {
		t.Fatalf("unexpected total consumed=%d (limit=1000)", consumedTotal.Load())
	}

	// 3. ResetQuotaUsage clears exhaustion and broadcasts recovery < 500ms.
	resetStart := time.Now()
	if err := c.ResetQuotaUsage(ctx, "default", "relay.bytes"); err != nil {
		t.Fatalf("ResetQuotaUsage: %v", err)
	}
	waitUntil(t, ctx, func() bool {
		return !n1.Quota().IsExhausted("default", "relay.bytes") && !n2.Quota().IsExhausted("default", "relay.bytes")
	})
	if elapsed := time.Since(resetStart); elapsed > 500*time.Millisecond {
		t.Fatalf("reset recovery broadcast took %v, want < 500ms", elapsed)
	}
	if err := n1.Quota().Consume(ctx, "default", "relay.bytes", 10); err != nil {
		t.Fatalf("Consume after reset failed: %v", err)
	}

	// 4. Admin Suspended=true broadcasts immediate cutoff < 500ms.
	suspendStart := time.Now()
	if err := c.ApplyQuotaPolicy(ctx, model.QuotaPolicy{
		Tenant:    "default",
		Metric:    "relay.bytes",
		Limit:     1000,
		Suspended: true,
	}); err != nil {
		t.Fatalf("ApplyQuotaPolicy(Suspended): %v", err)
	}
	waitUntil(t, ctx, func() bool {
		return n1.Quota().IsExhausted("default", "relay.bytes") && n2.Quota().IsExhausted("default", "relay.bytes")
	})
	if elapsed := time.Since(suspendStart); elapsed > 500*time.Millisecond {
		t.Fatalf("suspend broadcast took %v, want < 500ms", elapsed)
	}

	if obs.syncs.Load() == 0 {
		t.Fatal("expected controller quota observer to record syncs")
	}
}

func TestUsageQuotaCloseFlushAndUnreachableModes(t *testing.T) {
	issue, _ := lifecycleIssuer(t)
	nodeCert, controllerID := issue("quota-offline", 2), issue("controller", 3)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	backing := memory.New()
	c, err := controller.New(
		controller.Config{
			ID:                "quota-ctrl-off",
			Cell:              "us-west",
			Objects:           backing,
			Leases:            backing,
			Identity:          controllerID,
			TrustDomain:       "test",
			EndpointTTL:       3 * time.Second,
			PlanValidity:      5 * time.Second,
			ReconcileInterval: 50 * time.Millisecond,
		},
		controller.WithDiscovery(controller.DiscoveryConfig{
			HeartbeatInterval: 200 * time.Millisecond,
			CoalesceWindow:    10 * time.Millisecond,
		}),
	)
	if err != nil {
		t.Fatal(err)
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctrlCtx, stopCtrl := context.WithCancel(ctx)
	ctrlDone := make(chan error, 1)
	go func() { ctrlDone <- c.Serve(ctrlCtx, lis) }()
	waitUntil(t, ctx, c.Active)

	// Two metrics: strict "deny" and "allow_grace" with GraceAllowance=30.
	if err := c.ApplyQuotaPolicy(ctx, model.QuotaPolicy{
		Tenant:        "default",
		Metric:        "strict.bytes",
		Limit:         1000,
		DefaultChunk:  100,
		MinChunk:      20,
		OnUnreachable: model.QuotaOnUnreachableDeny,
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.ApplyQuotaPolicy(ctx, model.QuotaPolicy{
		Tenant:         "default",
		Metric:         "grace.bytes",
		Limit:          1000,
		DefaultChunk:   100,
		MinChunk:       20,
		OnUnreachable:  model.QuotaOnUnreachableAllowGrace,
		GraceAllowance: 30,
	}); err != nil {
		t.Fatal(err)
	}

	tok, err := c.CreateRegistrationToken(ctx, controller.RegistrationTokenRequest{Tenant: "default"})
	if err != nil {
		t.Fatal(err)
	}

	n, err := Open(ctx, nodeCert,
		WithController(lis.Addr().String(), controllerID.svid.ID.String()),
		WithTenant("default"),
		WithRegistrationToken(tok.Raw),
		WithStateDir(t.TempDir()),
		WithControlOnly(),
		WithTimeouts(300*time.Millisecond, 300*time.Millisecond, time.Second),
		WithQuotaClient(QuotaClientConfig{
			SyncInterval:      10 * time.Second,
			RPCTimeout:        250 * time.Millisecond,
			CloseFlushTimeout: time.Second,
		}),
	)
	if err != nil {
		t.Fatal(err)
	}

	waitUntil(t, ctx, func() bool {
		return n.Quota().snapshotReceived.Load()
	})

	// Acquire initial leases (100 each) and consume 50 locally (above 30% watermark).
	if err := n.Quota().Consume(ctx, "default", "strict.bytes", 50); err != nil {
		t.Fatalf("strict initial consume: %v", err)
	}
	if err := n.Quota().Consume(ctx, "default", "grace.bytes", 50); err != nil {
		t.Fatalf("grace initial consume: %v", err)
	}

	// Shut down controller so control plane becomes unreachable.
	stopCtrl()
	if err := <-ctrlDone; err != nil {
		t.Fatalf("controller.Serve: %v", err)
	}

	// Drain remaining 50 locally leased credit on each metric while offline.
	if err := n.Quota().Consume(ctx, "default", "strict.bytes", 50); err != nil {
		t.Fatalf("strict drain local lease: %v", err)
	}
	if err := n.Quota().Consume(ctx, "default", "grace.bytes", 50); err != nil {
		t.Fatalf("grace drain local lease: %v", err)
	}

	// strict.bytes must fail closed with ErrQuotaUnreachable once local credit is depleted.
	if err := n.Quota().Consume(ctx, "default", "strict.bytes", 10); !errors.Is(err, model.ErrQuotaUnreachable) {
		t.Fatalf("strict offline consume err=%v, want ErrQuotaUnreachable", err)
	}

	// grace.bytes allows up to GraceAllowance=30, then fails with ErrQuotaExceeded.
	if err := n.Quota().Consume(ctx, "default", "grace.bytes", 20); err != nil {
		t.Fatalf("grace offline consume 20: %v", err)
	}
	if err := n.Quota().Consume(ctx, "default", "grace.bytes", 10); err != nil {
		t.Fatalf("grace offline consume +10: %v", err)
	}
	if err := n.Quota().Consume(ctx, "default", "grace.bytes", 1); !errors.Is(err, model.ErrQuotaExceeded) {
		t.Fatalf("grace offline consume over allowance err=%v, want ErrQuotaExceeded", err)
	}

	if err := n.Close(); err != nil {
		t.Fatalf("node.Close: %v", err)
	}
}

func TestUsageQuotaLeaderFailoverCheckpointAndNodeReplay(t *testing.T) {
	issue, _ := lifecycleIssuer(t)
	nodeCert, ctrl1ID, ctrl2ID := issue("quota-failover-node", 2), issue("ctrl-1", 3), issue("ctrl-2", 4)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Shared ObjectStore and LeaseStore across Leader 1 and Leader 2.
	shared := memory.New()
	lis1, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	lis2, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	allAddrs := []string{lis1.Addr().String(), lis2.Addr().String()}
	newCtrl := func(id string, cert spiffe.Source) *controller.Controller {
		c, err := controller.New(
			controller.Config{
				ID:                id,
				Cell:              "us-west",
				Objects:           shared,
				Leases:            shared,
				Identity:          cert,
				TrustDomain:       "test",
				ControllerAddrs:   allAddrs,
				LeaseTTL:          300 * time.Millisecond,
				EndpointTTL:       3 * time.Second,
				PlanValidity:      5 * time.Second,
				ReconcileInterval: 30 * time.Millisecond,
			},
			controller.WithDiscovery(controller.DiscoveryConfig{
				HeartbeatInterval: 200 * time.Millisecond,
				CoalesceWindow:    10 * time.Millisecond,
			}),
			controller.WithQuotaConfig(controller.QuotaConfig{
				DefaultChunk:       100,
				MinChunk:           20,
				DefaultLeaseTTL:    5 * time.Second,
				MinLeaseTTL:        time.Second,
				CheckpointInterval: 100 * time.Millisecond,
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}

	c1 := newCtrl("ctrl-1", ctrl1ID)
	c1Ctx, stopC1 := context.WithCancel(ctx)
	c1Done := make(chan error, 1)
	go func() { c1Done <- c1.Serve(c1Ctx, lis1) }()
	waitUntil(t, ctx, c1.Active)

	if err := c1.ApplyQuotaPolicy(ctx, model.QuotaPolicy{
		Tenant:       "default",
		Metric:       "api.requests",
		Limit:        1000,
		DefaultChunk: 100,
		MinChunk:     20,
	}); err != nil {
		t.Fatal(err)
	}

	tok, err := c1.CreateRegistrationToken(ctx, controller.RegistrationTokenRequest{Tenant: "default"})
	if err != nil {
		t.Fatal(err)
	}

	// Start standby Leader 2 on the same shared store so node knows both addresses.
	c2 := newCtrl("ctrl-2", ctrl2ID)
	c2Ctx, stopC2 := context.WithCancel(ctx)
	c2Done := make(chan error, 1)
	go func() { c2Done <- c2.Serve(c2Ctx, lis2) }()
	t.Cleanup(func() {
		stopC2()
		if err := <-c2Done; err != nil {
			t.Errorf("c2.Serve: %v", err)
		}
	})

	n, err := Open(ctx, nodeCert,
		WithController(lis1.Addr().String(), ctrl1ID.svid.ID.String()),
		WithController(lis2.Addr().String(), ctrl2ID.svid.ID.String()),
		WithTenant("default"),
		WithRegistrationToken(tok.Raw),
		WithStateDir(t.TempDir()),
		WithControlOnly(),
		WithTimeouts(300*time.Millisecond, 300*time.Millisecond, time.Second),
		WithQuotaClient(QuotaClientConfig{
			SyncInterval:      100 * time.Millisecond,
			RPCTimeout:        500 * time.Millisecond,
			CloseFlushTimeout: time.Second,
		}),
	)
	if err != nil {
		t.Fatal(err)
	}

	waitUntil(t, ctx, func() bool {
		return n.Quota().snapshotReceived.Load()
	})

	// Consume 150 while Leader 1 is active and flush so Leader 1 records 150.
	if err := n.Quota().Consume(ctx, "default", "api.requests", 80); err != nil {
		t.Fatalf("consume 80 on leader1: %v", err)
	}
	if err := n.Quota().Consume(ctx, "default", "api.requests", 70); err != nil {
		t.Fatalf("consume 70 on leader1: %v", err)
	}
	if err := n.Quota().Flush(ctx); err != nil {
		t.Fatalf("flush on leader1: %v", err)
	}
	usage1, ok := c1.GetQuotaUsage("default", "api.requests")
	if !ok || usage1.Used != 150 {
		t.Fatalf("leader1 usage = %+v (ok=%v), want Used=150", usage1, ok)
	}

	// Shut down Leader 1 (triggers graceful checkpoint flush + lease release).
	stopC1()
	if err := <-c1Done; err != nil {
		t.Fatalf("c1.Serve: %v", err)
	}

	// Wait for Leader 2 to acquire leadership and load checkpoints from ObjectStore.
	waitUntil(t, ctx, func() bool {
		if !c2.Active() {
			return false
		}
		u, ok := c2.GetQuotaUsage("default", "api.requests")
		return ok && u.Used == 150
	})

	// Consume 90 more against Leader 2 and close node (testing graceful Close flush too).
	if err := n.Quota().Consume(ctx, "default", "api.requests", 90); err != nil {
		t.Fatalf("consume 90 on leader2: %v", err)
	}
	if err := n.Close(); err != nil {
		t.Fatalf("node.Close: %v", err)
	}

	// Leader 2 must have exact cumulative Used=240 and Leased=0 after node Close flush!
	waitUntil(t, ctx, func() bool {
		u, ok := c2.GetQuotaUsage("default", "api.requests")
		return ok && u.Used == 240 && u.Leased == 0
	})
}
