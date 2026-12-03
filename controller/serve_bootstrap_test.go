package controller

import (
	"context"
	"encoding/json"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"net"
	"net/netip"
	"strings"
	"testing"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/controller/enrollment"
	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/internal/controller/catalog"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestServeRejectsWildcardListenerWithoutControllerAddrs(t *testing.T) {
	backing := memory.New()
	c, err := New(Config{
		ID:          "ctrl-wildcard",
		Objects:     backing,
		Leases:      backing,
		DevInsecure: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()

	err = c.Serve(context.Background(), lis)
	if err == nil || !strings.Contains(err.Error(), "wildcard listener requires explicit ControllerAddrs") {
		t.Fatalf("Serve on wildcard without ControllerAddrs = %v, want wildcard error", err)
	}
}

func TestServeAllowsWildcardListenerWithExplicitControllerAddrsAndGracefulStop(t *testing.T) {
	backing := memory.New()
	c, err := New(Config{
		ID:              "ctrl-wildcard-explicit",
		Objects:         backing,
		Leases:          backing,
		DevInsecure:     true,
		ControllerAddrs: []string{"127.0.0.1:18443"},
	})
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Serve(ctx, lis) }()
	for !c.Active() {
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Serve shutdown returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Serve did not stop promptly")
	}
}

func TestBootstrapReadsDynamicControllerAddresses(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	backing := memory.New()
	c, err := New(Config{
		ID:          "ctrl-dyn",
		Objects:     backing,
		Leases:      backing,
		DevInsecure: true,
		TrustDomain: "test",
	})
	if err != nil {
		t.Fatal(err)
	}
	// Register services BEFORE ControllerAddrs is set (embedded product pattern).
	gs := grpc.NewServer()
	c.RegisterServices(gs)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()

	// Now acquire leadership and dynamically populate ControllerAddrs.
	if _, err := c.elector.TryAcquire(ctx); err != nil {
		t.Fatal(err)
	}
	c.addressesMu.Lock()
	c.cfg.ControllerAddrs = []string{lis.Addr().String()}
	c.addressesMu.Unlock()

	tok, err := c.CreateJoinToken(ctx, enrollment.CreateRequest{Tenant: "default"})
	if err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	resp, err := discoveryv1.NewBootstrapClient(conn).Register(ctx, &discoveryv1.RegisterRequest{
		JoinToken: tok.Raw,
		NodeName:  "dyn-node",
		RequestId: "0123456789abcdef0123456789abcdef",
	})
	if err != nil {
		t.Fatalf("Bootstrap.Register failed: %v", err)
	}
	if len(resp.ControllerAddresses) != 1 || resp.ControllerAddresses[0] != lis.Addr().String() {
		t.Fatalf("ControllerAddresses = %v, want [%s]", resp.ControllerAddresses, lis.Addr().String())
	}
}

func TestExpireObjectAtUsesUnifiedClock(t *testing.T) {
	ctx := context.Background()
	backing := memory.New()
	owner := spiffeid.RequireFromString("spiffe://test/owner")
	svc := model.Service{Tenant: "default", Name: "api", Ports: []model.ServicePort{{Name: "http", Number: 80, Protocol: "http"}}}
	svcBytes, _ := json.Marshal(storedSpec[model.Service]{Spec: svc})
	if _, err := backing.PutObject(ctx, store.Object{Key: store.ObjectKey{Tenant: "default", Kind: model.ServiceKind, Name: "api"}, Data: svcBytes}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	ep := model.Endpoint{
		Tenant:         "default",
		Service:        "api",
		Port:           "http",
		InstanceID:     "inst-1",
		Owner:          owner,
		Address:        netip.MustParseAddrPort("127.0.0.1:8080"),
		Generation:     1,
		Ready:          true,
		Serving:        true,
		LeaseExpiresAt: deadline,
	}
	epBytes, _ := json.Marshal(catalog.EndpointRecord{NodeID: "node-1", Endpoint: ep})
	saved, err := backing.PutObject(ctx, store.Object{
		Key:  storekeys.Endpoint(ep.Tenant, ep.Service, ep.Owner, ep.InstanceID),
		Data: epBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Manager's internal clock is behind deadline, simulating clock skew.
	mgr := &endpoint.Manager{
		Objects: backing,
		Viewer:  backing,
		TTL:     30 * time.Second,
		Now:     func() time.Time { return deadline.Add(-5 * time.Second) },
		CanBind: func(context.Context, string, string, string) (bool, error) { return true, nil },
	}
	// Passing the exact unified reconcile timestamp `deadline` must tombstone the endpoint.
	if err := mgr.ExpireObjectAt(ctx, saved, deadline); err != nil {
		t.Fatalf("ExpireObjectAt: %v", err)
	}
	after, err := backing.GetObject(ctx, saved.Key)
	if err != nil {
		t.Fatal(err)
	}
	var rec catalog.EndpointRecord
	if err := json.Unmarshal(after.Data, &rec); err != nil {
		t.Fatal(err)
	}
	if rec.RemovedAt.IsZero() {
		t.Fatal("expected endpoint to be tombstoned at unified clock deadline")
	}
	if rec.NodeID != "node-1" {
		t.Fatalf("tombstone lost NodeID: got %q", rec.NodeID)
	}
}
