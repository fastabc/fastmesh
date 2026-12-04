package controller

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/internal/controller/storeschema"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/election"
	"github.com/fastabc/fastmesh/store/memory"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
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

func TestServeRejectsUnversionedStore(t *testing.T) {
	ctx := context.Background()

	t.Run("unversioned-non-empty-store", func(t *testing.T) {
		backing := memory.New()
		if _, err := backing.PutObject(ctx, store.Object{
			Key:  store.ObjectKey{Tenant: "acme", Kind: model.ServiceKind, Name: "payments"},
			Data: []byte(`{}`),
		}); err != nil {
			t.Fatal(err)
		}
		c, err := New(Config{
			ID:          "ctrl-unversioned",
			Objects:     backing,
			Leases:      backing,
			DevInsecure: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		lis := bufconn.Listen(1 << 20)
		defer lis.Close()

		err = c.Serve(ctx, lis)
		if !errors.Is(err, storeschema.ErrStoreSchema) || !errors.Is(err, ErrStoreSchema) || !strings.Contains(err.Error(), "clean reset required") {
			t.Fatalf("Serve(unversioned) = %v, want ErrStoreSchema with clean reset required", err)
		}
		if c.Active() {
			t.Fatal("controller became active despite unversioned store")
		}
		if _, leaseErr := backing.GetLease(ctx, election.LeaseNameFor("")); !errors.Is(leaseErr, store.ErrNotFound) {
			t.Fatalf("lease acquired before schema check: %v", leaseErr)
		}
		if runErr := c.Run(ctx); !errors.Is(runErr, storeschema.ErrStoreSchema) {
			t.Fatalf("Run(unversioned) = %v, want ErrStoreSchema", runErr)
		}
	})

	t.Run("mismatched-schema-version", func(t *testing.T) {
		backing := memory.New()
		if _, err := backing.PutObject(ctx, store.Object{
			Key:  storekeys.StoreSchema(),
			Data: []byte(`{"version":99}`),
		}); err != nil {
			t.Fatal(err)
		}
		c, err := New(Config{
			ID:          "ctrl-bad-schema",
			Objects:     backing,
			Leases:      backing,
			DevInsecure: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		lis := bufconn.Listen(1 << 20)
		defer lis.Close()

		err = c.Serve(ctx, lis)
		if !errors.Is(err, storeschema.ErrStoreSchema) || !strings.Contains(err.Error(), "clean reset required") {
			t.Fatalf("Serve(mismatched schema) = %v, want ErrStoreSchema with clean reset required", err)
		}
	})
}

func TestDiscoveryUnsupportedPlanTypeUnimplemented(t *testing.T) {
	controllerID, workloadID, _ := lifecycleIdentities(t)
	backing := memory.New()

	c, err := New(Config{
		ID:          "ctrl-discovery-v1",
		Objects:     backing,
		Leases:      backing,
		Identity:    controllerID,
		TrustDomain: "test",
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	lis := bufconn.Listen(1 << 20)
	done := make(chan error, 1)
	go func() { done <- c.Serve(ctx, lis) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	for !c.Active() {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}

	n := model.Node{
		ID:         "node-v1",
		Name:       "payments",
		Tenant:     model.DefaultTenant,
		WorkloadID: workloadID.svid.ID,
		Intent:     model.IntentActive,
		Status: model.NodeStatus{
			ReportedCapabilities: []string{model.PlanCapability},
		},
	}
	nodeData, err := json.Marshal(n)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := backing.PutObject(ctx, store.Object{Key: storekeys.Node(n.ID), Data: nodeData}); err != nil {
		t.Fatal(err)
	}

	tlsConfig, err := spiffe.ClientTLSConfig(ctx, workloadID, []string{controllerID.svid.ID.String()}, "test")
	if err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient(
		"passthrough:///controller",
		grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	client := discoveryv1.NewDiscoveryClient(conn)
	unsupportedTypeURL := "fastmesh.plan.v0"
	if unsupportedTypeURL == model.PlanTypeURL {
		t.Fatalf("unexpected collision with current PlanTypeURL %q", model.PlanTypeURL)
	}

	// Positive control: current plan type succeeds on the same node session.
	if _, err := client.FetchSnapshot(ctx, &discoveryv1.FetchSnapshotRequest{
		Node:    &discoveryv1.Node{Id: n.ID},
		TypeUrl: model.PlanTypeURL,
	}); err != nil {
		t.Fatalf("FetchSnapshot(%q) = %v, want nil", model.PlanTypeURL, err)
	}

	// Unary FetchSnapshot with an unsupported typeURL must return Unimplemented.
	if _, err := client.FetchSnapshot(ctx, &discoveryv1.FetchSnapshotRequest{
		Node:    &discoveryv1.Node{Id: n.ID},
		TypeUrl: unsupportedTypeURL,
	}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("FetchSnapshot(%q) = %v (code %s), want Unimplemented", unsupportedTypeURL, err, status.Code(err))
	}

	// Streaming watch with an unsupported typeURL must also return Unimplemented.
	stream, err := client.StreamAggregatedResources(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&discoveryv1.DiscoveryRequest{
		Node:    &discoveryv1.Node{Id: n.ID},
		TypeUrl: unsupportedTypeURL,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); status.Code(err) != codes.Unimplemented {
		t.Fatalf("StreamAggregatedResources(%q) = %v (code %s), want Unimplemented", unsupportedTypeURL, err, status.Code(err))
	}
}
