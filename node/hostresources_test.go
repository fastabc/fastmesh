package node

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/controller"
	telemetryv1 "github.com/fastabc/fastmesh/internal/api/telemetry/v1"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type writeCountingStore struct {
	*memory.Store
	writes atomic.Int64
}

func (s *writeCountingStore) PutObject(ctx context.Context, obj store.Object) (store.Object, error) {
	s.writes.Add(1)
	return s.Store.PutObject(ctx, obj)
}

func (s *writeCountingStore) CreateObject(ctx context.Context, obj store.Object) (store.Object, error) {
	s.writes.Add(1)
	return s.Store.CreateObject(ctx, obj)
}

func (s *writeCountingStore) DeleteObject(ctx context.Context, key store.ObjectKey) error {
	s.writes.Add(1)
	return s.Store.DeleteObject(ctx, key)
}

func (s *writeCountingStore) DeleteObjectIfVersion(ctx context.Context, key store.ObjectKey, resourceVersion int64) error {
	s.writes.Add(1)
	return s.Store.DeleteObjectIfVersion(ctx, key, resourceVersion)
}

func TestHostResourceTelemetryPeriodicEdgeZeroStoreWriteAndAuth(t *testing.T) {
	issue, _ := lifecycleIssuer(t)
	node1Cert, node2Cert, controllerID := issue("edge-res-1", 2), issue("edge-res-2", 3), issue("controller", 4)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	backing := &writeCountingStore{Store: memory.New()}
	c, err := controller.New(
		controller.Config{
			ID:                "res-ctrl",
			Cell:              "us-west",
			Objects:           backing,
			Leases:            backing,
			Identity:          controllerID,
			TrustDomain:       "test",
			EndpointTTL:       3 * time.Second,
			PlanValidity:      5 * time.Second,
			ReconcileInterval: 20 * time.Millisecond,
		},
		controller.WithDiscovery(controller.DiscoveryConfig{
			HeartbeatInterval: 200 * time.Millisecond,
			CoalesceWindow:    10 * time.Millisecond,
		}),
		controller.WithResourceTelemetry(controller.ResourceConfig{
			TTL:          2 * time.Minute,
			RingCapacity: 16,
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
	t.Cleanup(func() {
		stopCtrl()
		if err := <-ctrlDone; err != nil {
			t.Errorf("controller.Serve: %v", err)
		}
	})
	waitUntil(t, ctx, c.Active)

	tok1, err := c.CreateRegistrationToken(ctx, controller.RegistrationTokenRequest{Tenant: "default"})
	if err != nil {
		t.Fatal(err)
	}
	tok2, err := c.CreateRegistrationToken(ctx, controller.RegistrationTokenRequest{Tenant: "default"})
	if err != nil {
		t.Fatal(err)
	}

	// Node 1: regular mode, fast periodic reporting.
	var cpu1 atomic.Int64
	cpu1.Store(25)
	n1, err := Open(ctx, node1Cert,
		WithController(lis.Addr().String(), controllerID.svid.ID.String()),
		WithTenant("default"),
		WithRegistrationToken(tok1.Raw),
		WithStateDir(t.TempDir()),
		WithTimeouts(300*time.Millisecond, 300*time.Millisecond, time.Second),
		WithHostResourceReporter(model.HostResourceCollectorFunc(func(context.Context) (model.HostResourceSnapshot, error) {
			return model.HostResourceSnapshot{
				CapturedAt:     time.Now().UTC(),
				CPUPercent:     float64(cpu1.Load()),
				CPUCores:       4,
				MemTotalBytes:  8 << 30,
				MemUsedBytes:   2 << 30,
				MemUsedPercent: 25,
				FDUsed:         100,
				FDLimit:        1024,
			}, nil
		}), HostResourceReporterConfig{
			Interval:         80 * time.Millisecond,
			SampleInterval:   40 * time.Millisecond,
			HighWaterPercent: 85,
		}),
	)
	if err != nil {
		t.Fatalf("node1 Open: %v", err)
	}
	t.Cleanup(func() { _ = n1.Close() })

	// Node 2: ControlOnly mode, long periodic interval (30s) + fast edge sampling (40ms).
	var spike2 atomic.Bool
	n2, err := Open(ctx, node2Cert,
		WithController(lis.Addr().String(), controllerID.svid.ID.String()),
		WithTenant("default"),
		WithRegistrationToken(tok2.Raw),
		WithStateDir(t.TempDir()),
		WithControlOnly(),
		WithTimeouts(300*time.Millisecond, 300*time.Millisecond, time.Second),
		WithHostResourceReporter(model.HostResourceCollectorFunc(func(context.Context) (model.HostResourceSnapshot, error) {
			memPct := 30.0
			if spike2.Load() {
				memPct = 91.5
			}
			return model.HostResourceSnapshot{
				CapturedAt:     time.Now().UTC(),
				CPUPercent:     20,
				CPUCores:       2,
				MemTotalBytes:  4 << 30,
				MemUsedPercent: memPct,
				FDUsed:         50,
				FDLimit:        1024,
			}, nil
		}), HostResourceReporterConfig{
			Interval:         30 * time.Second,
			SampleInterval:   40 * time.Millisecond,
			HighWaterPercent: 85,
			EdgeCooldown:     100 * time.Millisecond,
		}),
	)
	if err != nil {
		t.Fatalf("node2 Open: %v", err)
	}
	t.Cleanup(func() { _ = n2.Close() })

	id1 := n1.Status().NodeID
	id2 := n2.Status().NodeID

	// 1. Verify periodic reporting populates both Controller and Node.LastHostResources().
	waitUntil(t, ctx, func() bool {
		v1, ok1 := c.GetNodeResources(id1)
		v2, ok2 := c.GetNodeResources(id2)
		return ok1 && len(v1.History) >= 2 && ok2 && len(v2.History) >= 1
	})
	last1, ok := n1.LastHostResources()
	if !ok || last1.CPUPercent != 25 || last1.NodeID != id1 {
		t.Fatalf("unexpected n1.LastHostResources: (%+v, %v)", last1, ok)
	}
	tenantList := c.ListTenantResources("default")
	if len(tenantList) != 2 {
		t.Fatalf("ListTenantResources got %d entries, want 2", len(tenantList))
	}

	// 2. Verify ObjectStore receives ZERO writes during telemetry reporting.
	// Allow initial registration/plan contact writes to settle, then sample writes.
	time.Sleep(150 * time.Millisecond)
	writesBefore := backing.writes.Load()
	histBefore := func() int { v, _ := c.GetNodeResources(id1); return len(v.History) }()
	waitUntil(t, ctx, func() bool {
		v, ok := c.GetNodeResources(id1)
		return ok && len(v.History) >= histBefore+3
	})
	if writesAfter := backing.writes.Load(); writesAfter != writesBefore {
		t.Fatalf("ReportHostResources mutated ObjectStore: writes %d -> %d", writesBefore, writesAfter)
	}

	// 3. Verify high-water (>=85%) edge-triggered report arrives within <= 1s
	// even though n2's periodic interval is 30s.
	spikeStart := time.Now()
	spike2.Store(true)
	waitUntil(t, ctx, func() bool {
		v, ok := c.GetNodeResources(id2)
		return ok && v.Latest.MemUsedPercent >= 90
	})
	if elapsed := time.Since(spikeStart); elapsed > time.Second {
		t.Fatalf("high-water edge report took %v, want <= 1s", elapsed)
	}

	// 4. Verify authorization rejection: node2 cannot report for node1's ID.
	telClient := telemetryv1.NewTelemetryServiceClient(n2.ControlConn())
	_, err = telClient.ReportHostResources(ctx, &telemetryv1.ReportHostResourcesRequest{
		NodeId: id1,
		Snapshot: telemetryv1.ToProto(model.HostResourceSnapshot{
			CapturedAt: time.Now().UTC(),
			CPUPercent: 10,
		}),
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("cross-node ReportHostResources err=%v (code=%v), want PermissionDenied", err, status.Code(err))
	}

	// 5. Verify invalid snapshot is rejected with InvalidArgument.
	_, err = telClient.ReportHostResources(ctx, &telemetryv1.ReportHostResourcesRequest{
		NodeId: id2,
		Snapshot: telemetryv1.ToProto(model.HostResourceSnapshot{
			CapturedAt: time.Now().UTC(),
			CPUPercent: 150,
		}),
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid snapshot ReportHostResources err=%v (code=%v), want InvalidArgument", err, status.Code(err))
	}
}
