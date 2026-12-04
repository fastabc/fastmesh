package controller

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/netip"
	"net/url"
	"strings"
	"testing"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	endpointv1 "github.com/fastabc/fastmesh/api/endpoint/v1"
	registrationv1 "github.com/fastabc/fastmesh/api/registration/v1"
	"github.com/fastabc/fastmesh/controller/discovery"
	"github.com/fastabc/fastmesh/controller/enrollment"
	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/internal/protocol/planwire"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/policy/snapshot"
	"github.com/fastabc/fastmesh/policy/verify"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/election"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestControllerDurationValidation(t *testing.T) {
	fields := map[string]func(*Config, time.Duration){
		"lease":     func(c *Config, d time.Duration) { c.LeaseTTL = d },
		"endpoint":  func(c *Config, d time.Duration) { c.EndpointTTL = d },
		"ephemeral": func(c *Config, d time.Duration) { c.EphemeralTTL = d },
		"plan":      func(c *Config, d time.Duration) { c.PlanValidity = d },
	}
	for name, set := range fields {
		for _, injected := range []bool{false, true} {
			for _, duration := range []time.Duration{-1, 0, 1, 2, 3, time.Second} {
				t.Run(name+"/"+duration.String()+"/"+map[bool]string{false: "owned", true: "injected"}[injected], func(t *testing.T) {
					st := memory.New()
					cfg := Config{ID: "test", Objects: st, Leases: st, DevInsecure: true}
					if injected {
						cfg.Elector = election.New(st, election.Config{Holder: "test", TTL: time.Second})
					}
					set(&cfg, duration)
					c, err := New(cfg)
					if duration > 0 && duration < 3*time.Nanosecond {
						if err == nil {
							t.Fatal("accepted duration with zero derived interval")
						}
						return
					}
					if err != nil {
						t.Fatal(err)
					}
					ctx, cancel := context.WithCancel(context.Background())
					cancel()
					_ = c.Run(ctx) // Even cancellation must not hide a zero-ticker panic.
				})
			}
		}
	}
}

func TestCacheConfigReachesBuiltInCompiler(t *testing.T) {
	st := memory.New()
	cfg := Config{ID: "test", Objects: st, Leases: st, DevInsecure: true, Cache: CacheConfig{MaxEntries: 3, MaxPending: 2, Parallelism: 1, MaxTopologyBytes: 4096}}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if c.plans.MaxEntries != 3 || c.plans.MaxPending != 2 || c.plans.Parallelism != 1 || c.plans.MaxTopologyBytes != 4096 {
		t.Fatal("cache limits not installed")
	}
	if c.CacheStats() != (CacheStats{}) {
		t.Fatal("nonempty initial stats")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	done := make(chan error, 1)
	go func() { done <- c.index.Run(ctx) }()
	defer func() { cancel(); <-done }()
	for i := range 5 {
		_, err := c.build(ctx, discovery.BuildRequest{TypeURL: model.PlanTypeURL, Session: discovery.Session{Identity: model.NodeIdentity{Tenant: "default", NodeID: fmt.Sprint("node-", i), WorkloadID: spiffeid.RequireFromString("spiffe://test/workload")}}})
		if err != nil {
			t.Fatal(err)
		}
	}
	if stats := c.CacheStats(); stats.Entries != 3 || stats.Evictions != 2 || stats.Misses != 5 || stats.TopologyBytes == 0 || stats.TopologyBytes > 4096 {
		t.Fatalf("public limits/stats not effective: %+v", stats)
	}

	cfg.Cache.MaxEntries = -1
	if _, err := New(cfg); err == nil {
		t.Fatal("negative cache limit accepted")
	}
}

// A store exposing individual events cannot guarantee complete transaction
// snapshots. Reject it before starting background controller work.
type objectEventStore struct {
	store.Viewer
	store.WatchableStore
}

func TestControllerRequiresRevisionWatches(t *testing.T) {
	backing := memory.New()
	_, err := New(Config{ID: "test", Objects: objectEventStore{Viewer: backing, WatchableStore: backing}, Leases: backing, DevInsecure: true})
	if !errors.Is(err, store.ErrWatchUnsupported) {
		t.Fatalf("unsupported backend: %v", err)
	}
}

func TestWithDiscoveryMergesFieldsAcrossOptions(t *testing.T) {
	st := memory.New()
	called := false
	builder := discovery.BuilderFunc(func(context.Context, discovery.BuildRequest) (discovery.Artifact, error) {
		called = true
		return discovery.Artifact{Revision: "ext-1"}, nil
	})
	c, err := New(
		Config{ID: "test", Objects: st, Leases: st, DevInsecure: true},
		WithDiscovery(discovery.Config{Builder: builder}),
		WithDiscovery(discovery.Config{MaxStreams: 64}),
	)
	if err != nil {
		t.Fatal(err)
	}
	if c.cfg.discovery.MaxStreams != 64 {
		t.Fatalf("MaxStreams = %d, want 64", c.cfg.discovery.MaxStreams)
	}
	if _, err := c.build(context.Background(), discovery.BuildRequest{TypeURL: "example.ext.v1"}); err != nil {
		t.Fatalf("custom builder lost after WithDiscovery: %v", err)
	}
	if !called {
		t.Fatal("custom builder was not invoked")
	}
}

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

	tok, err := c.CreateRegistrationToken(ctx, enrollment.CreateRequest{Tenant: "default"})
	if err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	resp, err := registrationv1.NewRegistrationServiceClient(conn).RegisterNode(ctx, &registrationv1.RegisterNodeRequest{
		RegistrationToken: tok.Raw,
		NodeName:          "dyn-node",
		RequestId:         "0123456789abcdef0123456789abcdef",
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
	epBytes, _ := json.Marshal(compiler.EndpointRecord{NodeID: "node-1", Endpoint: ep})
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
		TTL:     30 * time.Second,
		Now:     func() time.Time { return deadline.Add(-5 * time.Second) },
		CanBind: func(context.Context, string, string, spiffeid.ID) (bool, error) { return true, nil },
	}
	// Passing the exact unified reconcile timestamp `deadline` must tombstone the endpoint.
	if err := mgr.ExpireObjectAt(ctx, saved, deadline); err != nil {
		t.Fatalf("ExpireObjectAt: %v", err)
	}
	after, err := backing.GetObject(ctx, saved.Key)
	if err != nil {
		t.Fatal(err)
	}
	var rec compiler.EndpointRecord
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

type lifecycleIdentity struct{ svid spiffe.SVID }

func (s lifecycleIdentity) GetSVID(context.Context) (spiffe.SVID, error) { return s.svid, nil }

func lifecycleIdentities(t *testing.T) (lifecycleIdentity, lifecycleIdentity, *x509.CertPool) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	ca, err = x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	issue := func(path string, serial int64) lifecycleIdentity {
		pub, leafKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		uri, err := url.Parse("spiffe://test/" + path)
		if err != nil {
			t.Fatal(err)
		}
		leaf := &x509.Certificate{SerialNumber: big.NewInt(serial), NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}, URIs: []*url.URL{uri}}
		der, err := x509.CreateCertificate(rand.Reader, leaf, ca, pub, key)
		if err != nil {
			t.Fatal(err)
		}
		id, err := spiffeid.FromString(uri.String())
		if err != nil {
			t.Fatal(err)
		}
		return lifecycleIdentity{spiffe.SVID{ID: id, NotBefore: leaf.NotBefore, NotAfter: leaf.NotAfter, CertChain: [][]byte{der}, Bundle: [][]byte{ca.Raw}, Key: leafKey}}
	}
	return issue("controller", 2), issue("payments", 3), roots
}

func TestStandaloneControllerLifecycle(t *testing.T) {
	controllerID, workloadID, roots := lifecycleIdentities(t)
	backing := memory.New()

	c, err := New(Config{ID: "controller-a", Objects: backing, Leases: backing, Identity: controllerID, TrustDomain: "test", EndpointTTL: 150 * time.Millisecond, ReconcileInterval: 10 * time.Millisecond})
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
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(time.Second):
			t.Error("controller did not stop")
		}
		if c.Active() {
			t.Error("controller retained leadership after shutdown")
		}
	})
	for !c.Active() {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	token, err := c.CreateRegistrationToken(ctx, enrollment.CreateRequest{Tenant: "acme"})
	if err != nil {
		t.Fatal(err)
	}
	tlsConfig, err := spiffe.ClientTLSConfig(ctx, workloadID, []string{controllerID.svid.ID.String()}, "test")
	if err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient("passthrough:///controller", grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	register, err := registrationv1.NewRegistrationServiceClient(conn).RegisterNode(ctx, &registrationv1.RegisterNodeRequest{RequestId: "0123456789abcdef0123456789abcdef", RegistrationToken: token.Raw, NodeName: "payments", Capabilities: []string{model.PlanCapability, model.PlanCapability}})
	if err != nil {
		t.Fatal(err)
	}
	owner := spiffeid.RequireFromString(workloadID.svid.ID.String())
	if err := c.PutService(ctx, model.Service{Tenant: "acme", Name: "payments", Ports: []model.ServicePort{{Name: "api", Number: 8443, Protocol: "tcp"}}}); err != nil {
		t.Fatal(err)
	}
	if err := c.PutBindPolicy(ctx, model.BindPolicy{Tenant: "acme", Name: "payments", Service: "payments", Principal: model.Principal{ID: owner}}); err != nil {
		t.Fatal(err)
	}
	if err := c.PutAuthorizationPolicy(ctx, model.AuthorizationPolicy{Tenant: "acme", Name: "self", Service: "payments", Source: model.Principal{ID: owner}}); err != nil {
		t.Fatal(err)
	}
	catalogClient := endpointv1.NewEndpointRegistryClient(conn)
	endpoint := &endpointv1.RegisterEndpointRequest{NodeId: register.NodeId, Service: "payments", Port: "api", InstanceId: "payments-1", Generation: 1, Address: "127.0.0.1:8443", Ready: true}
	lease, err := catalogClient.RegisterEndpoint(ctx, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	if lease.OwnerWorkloadId != owner.String() {
		t.Fatalf("owner=%q", lease.OwnerWorkloadId)
	}
	discovery := discoveryv1.NewDiscoveryClient(conn)
	response, err := discovery.FetchSnapshot(ctx, &discoveryv1.FetchSnapshotRequest{Node: &discoveryv1.Node{Id: register.NodeId}, TypeUrl: model.PlanTypeURL})
	if err != nil {
		t.Fatal(err)
	}
	sig := response.SnapshotSignature
	if err := verify.PlanBody(ctx, model.PlanTypeURL, response.Snapshot, snapshot.Signature{Algorithm: sig.Algorithm, KeyID: sig.KeyId, Value: sig.Value, CertChain: sig.CertChain}, verify.PayloadVerifier{Roots: roots, TrustDomain: spiffeid.RequireTrustDomainFromString("test"), AllowedControllerIDs: []string{controllerID.svid.ID.String()}}); err != nil {
		t.Fatal(err)
	}
	plan, err := planwire.DecodePlanBody(response.Snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Outbound) != 1 || len(plan.Outbound[0].Owners) != 1 || plan.Outbound[0].Owners[0] != owner {
		t.Fatalf("incomplete plan: %+v", plan)
	}
	endpoint.NodeId = "forged"
	if _, err := catalogClient.RegisterEndpoint(ctx, endpoint); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("forged catalog peer: %v", err)
	}
	if _, err := discovery.FetchSnapshot(ctx, &discoveryv1.FetchSnapshotRequest{Node: &discoveryv1.Node{Id: register.NodeId}, Tenant: "other", TypeUrl: model.PlanTypeURL}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("cross-tenant fetch: %v", err)
	}
	for {
		obj, err := backing.GetObject(ctx, storekeys.Endpoint("acme", "payments", owner, endpoint.InstanceId))
		if err != nil {
			t.Fatal(err)
		}
		var record compiler.EndpointRecord
		if err := json.Unmarshal(obj.Data, &record); err != nil {
			t.Fatal(err)
		}
		if !record.RemovedAt.IsZero() {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("lease was not reconciled")
		case <-time.After(10 * time.Millisecond):
		}
	}
}
