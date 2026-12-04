package node

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	endpointv1 "github.com/fastabc/fastmesh/api/endpoint/v1"
	registrationv1 "github.com/fastabc/fastmesh/api/registration/v1"
	"github.com/fastabc/fastmesh/controller"
	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/identity/spiffe/workloadapi"
	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/internal/controller/onboarding"
	"github.com/fastabc/fastmesh/internal/controller/registration"
	"github.com/fastabc/fastmesh/internal/node/dataplane"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/internal/node/state"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/fastabc/fastmesh/test/fixture"
	workloadpb "github.com/spiffe/go-spiffe/v2/proto/spiffe/workload"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestFirstRegistrationAdoptsControllerAddresses(t *testing.T) {
	issue, _ := lifecycleIssuer(t)
	nodeIdentity, controllerIdentity := issue("payments", 2), issue("controller", 3)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	advertised := lis.Addr().String()
	_, port, _ := net.SplitHostPort(advertised)
	backing := memory.New()
	c, err := controller.New(controller.Config{ID: "enroll", Objects: backing, Leases: backing, Identity: controllerIdentity, TrustDomain: "test", ControllerAddrs: []string{advertised}, ReconcileInterval: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	cctx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- c.Serve(cctx, lis) }()
	defer func() { stop(); <-done }()
	for !c.Active() {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	token, err := c.CreateRegistrationToken(ctx, controller.RegistrationTokenRequest{Tenant: "default"})
	if err != nil {
		t.Fatal(err)
	}
	n, err := New(Config{Identity: nodeIdentity, ControllerAddrs: []string{net.JoinHostPort("localhost", port)}, AllowedControllerIDs: []string{controllerIdentity.svid.ID.String()}, TrustDomain: "test", Tenant: "default", RegistrationToken: token.Raw, StateDir: t.TempDir(), ConnectTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	if err := n.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(n.cfg.ControllerAddrs, []string{advertised}) {
		t.Fatalf("controllers = %v, want %v", n.cfg.ControllerAddrs, advertised)
	}
	if len(n.conns) != 1 || n.conns[0].Target() != advertised {
		t.Fatalf("connections were not replaced with registration addresses")
	}
	if id, err := n.state.LoadNodeID(); err != nil || id != n.nodeID {
		t.Fatalf("persisted node id = %q, %v; want %q", id, err, n.nodeID)
	}
}

func TestSecondNodeOnSameStateDirFailsToStart(t *testing.T) {
	client, _, _, ctx := startNodePair(t, false)
	cfg := client.cfg
	second, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if err := second.Start(ctx); !errors.Is(err, state.ErrLocked) {
		t.Fatalf("second Start: %v", err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if err := second.Start(ctx); err != nil {
		t.Fatalf("Start after owner closes: %v", err)
	}
}

func TestFailedStartReleasesStateOwnership(t *testing.T) {
	controller, identity, _ := lifecycleIdentities(t)
	cfg := Config{Identity: identity, ControllerAddrs: []string{"127.0.0.1:1"}, AllowedControllerIDs: []string{controller.svid.ID.String()}, Tenant: "default", StateDir: t.TempDir(), ConnectTimeout: time.Millisecond}
	n, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := n.Start(ctx); err == nil {
		t.Fatal("Start without enrollment succeeded")
	}
	s, err := state.Open(cfg.StateDir)
	if err != nil {
		t.Fatalf("failed Start leaked lock: %v", err)
	}
	_ = s.Close()
}

func TestRegistrationResponseLossSurvivesRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	backing := memory.New()
	tokens := onboarding.New(backing)
	token, err := tokens.CreateRegistration(ctx, onboarding.RegistrationTokenRequest{MaxUses: 1})
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	gs := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		result, err := handler(ctx, req)
		if err == nil && calls.Add(1) == 1 {
			return nil, status.Error(codes.Unavailable, "lost committed response")
		}
		return result, err
	}))
	registrationv1.RegisterRegistrationServiceServer(gs, &registration.Server{Tokens: tokens, DevInsecure: true})
	lis := bufconn.Listen(1 << 20)
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()
	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) })}
	conn, err := grpc.NewClient("passthrough:///registration", opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	dir := t.TempDir()
	st := fixture.OpenState(t, dir)
	n := &Node{state: st, cfg: Config{Tenant: model.DefaultTenant, RegistrationToken: token.Raw, ConnectTimeout: time.Second}, conns: []*grpc.ClientConn{conn}}
	if err := n.register(ctx, spiffeid.RequireFromString("spiffe://test/app"), opts); status.Code(err) != codes.Unavailable {
		t.Fatalf("first attempt: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st, err = state.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	n = &Node{state: st, cfg: n.cfg, conns: []*grpc.ClientConn{conn}}
	if err := n.register(ctx, spiffeid.RequireFromString("spiffe://test/app"), opts); err != nil {
		t.Fatal(err)
	}
	nodes, err := backing.ListObjects(ctx, model.SystemTenant, model.NodeKind)
	if err != nil || len(nodes) != 1 {
		t.Fatalf("nodes=%d err=%v", len(nodes), err)
	}
	if id, err := st.LoadNodeID(); err != nil || id != nodes[0].Key.Name {
		t.Fatalf("id=%q err=%v", id, err)
	}
	tok, err := tokens.Get(ctx, token.Token.ID)
	if err != nil || tok.Uses != 1 {
		t.Fatalf("token=%+v err=%v", tok, err)
	}
}

type rotatingIdentity struct {
	mu    sync.RWMutex
	value lifecycleIdentity
}

func (s *rotatingIdentity) GetSVID(ctx context.Context) (spiffe.SVID, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.value.GetSVID(ctx)
}

func (s *rotatingIdentity) set(value lifecycleIdentity) {
	s.mu.Lock()
	s.value = value
	s.mu.Unlock()
}

func TestEmbeddedNodesRenewReconnectAndOperateWithoutController(t *testing.T) {
	issue, _ := lifecycleIssuer(t)
	controllerIdentity, ordersIdentity, paymentsIdentity := issue("controller", 2), issue("orders", 3), issue("payments", 4)
	controllerSource, ordersSource, paymentsSource := &rotatingIdentity{value: controllerIdentity}, &rotatingIdentity{value: ordersIdentity}, &rotatingIdentity{value: paymentsIdentity}
	backing := memory.New()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	address := "127.0.0.1:0"
	startController := func(id string) (*controller.Controller, context.CancelFunc, <-chan error) {
		t.Helper()
		lis, err := net.Listen("tcp", address)
		if err != nil {
			t.Fatal(err)
		}
		address = lis.Addr().String()
		c, err := controller.New(controller.Config{ID: id, Objects: backing, Leases: backing, Identity: controllerSource, TrustDomain: "test", PlanValidity: 3 * time.Second, EndpointTTL: 400 * time.Millisecond, ReconcileInterval: 20 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		cctx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- c.Serve(cctx, lis) }()
		for !c.Active() {
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(time.Millisecond):
			}
		}
		return c, stop, done
	}
	c, stopController, controllerDone := startController("one")
	controllerStopped := false
	defer func() {
		if !controllerStopped {
			stopController()
			<-controllerDone
		}
	}()
	ordersID, paymentsID := spiffeid.RequireFromString(ordersIdentity.svid.ID.String()), spiffeid.RequireFromString(paymentsIdentity.svid.ID.String())
	if err := c.PutService(ctx, model.Service{Tenant: "default", Name: "payments", RequiresL7: true, Ports: []model.ServicePort{{Name: "api", Number: 8443, Protocol: "http"}}}); err != nil {
		t.Fatal(err)
	}
	if err := c.PutBindPolicy(ctx, model.BindPolicy{Tenant: "default", Name: "payments", Service: "payments", Principal: model.Principal{ID: paymentsID}}); err != nil {
		t.Fatal(err)
	}
	if err := c.PutAuthorizationPolicy(ctx, model.AuthorizationPolicy{Tenant: "default", Name: "orders", Service: "payments", Source: model.Principal{ID: ordersID}, L7: &model.HTTPMatch{Method: "GET", Path: "/pay"}}); err != nil {
		t.Fatal(err)
	}
	newNode := func(identity spiffe.Source, dir string) *Node {
		t.Helper()
		token, err := c.CreateRegistrationToken(ctx, controller.RegistrationTokenRequest{Tenant: "default"})
		if err != nil {
			t.Fatal(err)
		}
		n, err := New(Config{Identity: identity, ControllerAddrs: []string{address}, AllowedControllerIDs: []string{controllerIdentity.svid.ID.String()}, TrustDomain: "test", Tenant: "default", RegistrationToken: token.Raw, StateDir: dir, ConnectTimeout: 300 * time.Millisecond, DrainTimeout: 50 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Start(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Close() })
		return n
	}
	orders, payments := newNode(ordersSource, t.TempDir()), newNode(paymentsSource, t.TempDir())
	ref := ServiceRef{Service: "payments", Port: "api"}
	listener, err := payments.ServeHTTP(ctx, ref, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if peer, ok := PeerFromContext(req.Context()); !ok || peer != ordersID {
			t.Errorf("HTTPHandler peer=%s verified=%v", peer, ok)
		}
		_, _ = io.WriteString(w, "paid")
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	client := orders.HTTPClient(ref)
	defer client.CloseIdleConnections()
	request := func(path string) (int, error) {
		response, err := client.Get("https://payments" + path)
		if err != nil {
			return 0, err
		}
		_, err = io.Copy(io.Discard, response.Body)
		_ = response.Body.Close()
		return response.StatusCode, err
	}
	for {
		if code, err := request("/pay"); err == nil && code == http.StatusOK {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("nodes did not converge")
		case <-time.After(10 * time.Millisecond):
		}
	}
	if code, err := request("/other"); err != nil || code != http.StatusForbidden {
		t.Fatalf("L7 deny status=%d err=%v", code, err)
	}
	readEndpoint := func() model.Endpoint {
		t.Helper()
		objects, err := backing.ListObjects(ctx, "default", model.EndpointKind)
		if err != nil {
			t.Fatal(err)
		}
		var live []model.Endpoint
		for _, obj := range objects {
			var record endpoint.Record
			if err := json.Unmarshal(obj.Data, &record); err != nil {
				t.Fatal(err)
			}
			if record.RemovedAt.IsZero() {
				live = append(live, record.Endpoint)
			}
		}
		if len(live) == 0 {
			return model.Endpoint{}
		}
		if len(live) != 1 {
			t.Fatalf("endpoint count=%d", len(live))
		}
		return live[0]
	}
	first := readEndpoint()
	if first.InstanceID == "" {
		t.Fatal("registered endpoint missing")
	}
	// Observe an actual renewal without topology/generation replacement.
	for {
		e := readEndpoint()
		if e.LeaseExpiresAt.After(first.LeaseExpiresAt) {
			if e.Generation != first.Generation {
				t.Fatal("renewal replaced topology")
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("endpoint not renewed")
		case <-time.After(10 * time.Millisecond):
		}
	}
	stopController()
	if err := <-controllerDone; err != nil {
		t.Fatal(err)
	}
	controllerStopped = true
	// Clear idle connections to prove a fresh call uses the local plan and
	// directory without contacting the controller on the request path.
	client.CloseIdleConnections()
	if code, err := request("/pay"); err != nil || code != http.StatusOK {
		t.Fatalf("offline call status=%d err=%v", code, err)
	}
	// Let the endpoint expire, then restart a controller over the same store.
	timer := time.NewTimer(500 * time.Millisecond)
	select {
	case <-ctx.Done():
		timer.Stop()
		t.Fatal(ctx.Err())
	case <-timer.C:
	}
	c, stopController, controllerDone = startController("two")
	controllerStopped = false
	for {
		e := readEndpoint()
		if e.Generation > first.Generation {
			if e.InstanceID != first.InstanceID {
				t.Fatal("re-registration changed instance")
			}
			break
		}

		select {
		case <-ctx.Done():
			t.Fatal("instance not republished")
		case <-time.After(10 * time.Millisecond):
		}
	}
	for {
		client.CloseIdleConnections()
		if code, err := request("/pay"); err == nil && code == http.StatusOK {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("reconnected nodes did not converge")
		case <-time.After(10 * time.Millisecond):
		}
	}
	// Process restart restores NodeID and the durable generation counter.
	previous := readEndpoint()
	previousNodeID := payments.nodeID
	_ = listener.Close()
	_ = payments.Close()
	restarted, err := New(payments.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := restarted.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = restarted.Close() })
	listener, err = restarted.ServeHTTP(ctx, ref, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) { _, _ = io.WriteString(w, "paid") }))
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	afterRestart := readEndpoint()
	if restarted.nodeID != previousNodeID || afterRestart.InstanceID != previous.InstanceID || afterRestart.Generation <= previous.Generation {
		t.Fatal("process restart lost node/instance generation")
	}
	// Reissue all three SVIDs twice, reconnect control streams, and inspect
	// fresh data handshakes to ensure live sources replace the actual leaves.
	for rotation := int64(0); rotation < 2; rotation++ {
		serial := 10 + rotation*3
		controllerSource.set(issue("controller", serial))
		ordersSource.set(issue("orders", serial+1))
		paymentsSource.set(issue("payments", serial+2))
		stopController()
		if err := <-controllerDone; err != nil {
			t.Fatal(err)
		}
		controllerStopped = true
		c, stopController, controllerDone = startController("rotated")
		controllerStopped = false
		for {
			conn, err := orders.Dial(ctx, ref)
			if err == nil {
				state := conn.(*dataplane.Conn).TLSState()
				_ = conn.Close()
				if state.PeerCertificates[0].SerialNumber.Int64() != serial+2 {
					t.Fatal("handshake used stale SVID")
				}
				break
			}
			select {
			case <-ctx.Done():
				t.Fatal("rotated nodes did not reconnect")
			case <-time.After(10 * time.Millisecond):
			}
		}
		// The new controller's signer must reach the node on the reconnected
		// ADS stream, rather than merely relying on its last-good data plan.
		before := orders.runtime.CurrentPlan().NotAfter
		for !orders.runtime.CurrentPlan().NotAfter.After(before) {
			select {
			case <-ctx.Done():
				t.Fatal("rotated control stream did not renew")
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
}

type fakeWorkloadAPI struct {
	workloadpb.UnimplementedSpiffeWorkloadAPIServer
	svid   spiffe.SVID
	starts atomic.Int32
}

func (s *fakeWorkloadAPI) FetchX509SVID(_ *workloadpb.X509SVIDRequest, stream workloadpb.SpiffeWorkloadAPI_FetchX509SVIDServer) error {
	s.starts.Add(1)
	key, err := x509.MarshalPKCS8PrivateKey(s.svid.Key)
	if err != nil {
		return err
	}
	var chain, bundle []byte
	for _, b := range s.svid.CertChain {
		chain = append(chain, b...)
	}
	for _, b := range s.svid.Bundle {
		bundle = append(bundle, b...)
	}
	if err := stream.Send(&workloadpb.X509SVIDResponse{Svids: []*workloadpb.X509SVID{{SpiffeId: s.svid.ID.String(), X509Svid: chain, X509SvidKey: key, Bundle: bundle}}}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return stream.Context().Err()
}
func TestSPIRESourceRebuildsNodeAfterFirstContextCancellation(t *testing.T) {
	client, _, _, ctx := startNodePair(t, false)
	cfg := client.cfg
	svid, err := cfg.Identity.GetSVID(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_ = client.Close()
	dir, err := os.MkdirTemp("/tmp", "fm-s3-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	socket := filepath.Join(dir, "api.sock")
	lis, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	api := &fakeWorkloadAPI{svid: svid}
	gs := grpc.NewServer()
	workloadpb.RegisterSpiffeWorkloadAPIServer(gs, api)
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()
	source := &workloadapi.SPIRESource{Addr: "unix://" + socket, TrustDomain: spiffeid.RequireTrustDomainFromString("test")}
	defer source.Close()
	cfg.Identity = source
	for range 2 {
		n, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Start(ctx); err != nil {
			t.Fatal(err)
		}
		_ = n.Close()
		if _, err := source.GetSVID(ctx); err != nil {
			t.Fatalf("node closed its shared source: %v", err)
		}
	}
	if api.starts.Load() != 1 {
		t.Fatalf("node restart recreated shared source: %d", api.starts.Load())
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	if err := source.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if api.starts.Load() != 2 {
		t.Fatal("explicit Close/Start failed to recreate source")
	}
}

func TestAdvertiseAddressWithWildcardListen(t *testing.T) {
	_, server, _, ctx := startNodePair(t, false)
	server.cfg.ListenAddress = "0.0.0.0:0"
	server.cfg.AdvertiseAddress = "127.0.0.1:0"
	lis, err := server.Listen(ctx, ServiceRef{Service: "payments", Port: "api"})
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	a, err := netip.ParseAddrPort(lis.advertiseAddress())
	if err != nil || a.Addr().String() != "127.0.0.1" || a.Port() == 0 {
		t.Fatalf("advertised %s %v", a, err)
	}
	cfg := server.cfg
	cfg.AdvertiseAddress = ""
	if _, err := New(cfg); err == nil {
		t.Fatal("wildcard address can be published")
	}
}

func TestDisabledNodeCannotKeepUnackedDiscoveryOrUseEndpointRegistry(t *testing.T) {
	client, server, c, ctx := startNodePair(t, false)
	ref := ServiceRef{Service: "payments", Port: "api"}
	lis, err := server.Listen(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	discovery := discoveryv1.NewDiscoveryClient(client.conns[0])
	full, err := discovery.StreamAggregatedResources(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := full.Send(&discoveryv1.DiscoveryRequest{Node: &discoveryv1.Node{Id: client.nodeID}, TypeUrl: model.PlanTypeURL}); err != nil {
		t.Fatal(err)
	}
	if _, err := full.Recv(); err != nil {
		t.Fatal(err)
	} // Intentionally never ACK.
	started := time.Now()
	if err := c.DisableNode(ctx, client.nodeID); err != nil {
		t.Fatal(err)
	}
	if _, err := full.Recv(); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("unacked full remained admitted: %v", err)
	}
	if time.Since(started) > time.Second {
		t.Fatal("revocation missed heartbeat bound")
	}
	if _, err := discovery.FetchSnapshot(ctx, &discoveryv1.FetchSnapshotRequest{Node: &discoveryv1.Node{Id: client.nodeID}, TypeUrl: model.PlanTypeURL}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("disabled fetch=%v", err)
	}
	if _, err := endpointv1.NewEndpointRegistryClient(client.conns[0]).RenewEndpoint(ctx, &endpointv1.EndpointRequest{NodeId: client.nodeID, Service: ref.Service, InstanceId: "anything", Generation: 1}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("disabled endpoint registry=%v", err)
	}
	// Revoke removes only the server's node-owned endpoints.
	if err := c.RevokeNode(ctx, server.nodeID); err != nil {
		t.Fatal(err)
	}
	if _, err := discoveryv1.NewDiscoveryClient(server.conns[0]).FetchSnapshot(ctx, &discoveryv1.FetchSnapshotRequest{Node: &discoveryv1.Node{Id: server.nodeID}, TypeUrl: model.PlanTypeURL}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("revoked fetch=%v", err)
	}
}

type gatedIdentity struct {
	inner   spiffe.Source
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (g *gatedIdentity) GetSVID(ctx context.Context) (spiffe.SVID, error) {
	blocked := false
	g.once.Do(func() {
		close(g.entered)
		blocked = true
	})
	if blocked {
		select {
		case <-g.release:
		case <-ctx.Done():
			return spiffe.SVID{}, ctx.Err()
		}
	}
	return g.inner.GetSVID(ctx)
}

func TestStartAndConcurrentListenHasNoRace(t *testing.T) {
	issue, _ := lifecycleIssuer(t)
	controllerIdentity, serverIdentity := issue("controller", 2), issue("payments", 3)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	advertised := lis.Addr().String()
	backing := memory.New()
	c, err := controller.New(controller.Config{
		ID:                "start-race",
		Objects:           backing,
		Leases:            backing,
		Identity:          controllerIdentity,
		TrustDomain:       "test",
		ControllerAddrs:   []string{advertised},
		EndpointTTL:       3 * time.Second,
		PlanValidity:      5 * time.Second,
		ReconcileInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	cctx, stop := context.WithCancel(ctx)
	ctrlDone := make(chan error, 1)
	go func() { ctrlDone <- c.Serve(cctx, lis) }()
	defer func() {
		stop()
		if err := <-ctrlDone; err != nil {
			t.Error(err)
		}
	}()
	for !c.Active() {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}

	serverID := spiffeid.RequireFromString(serverIdentity.svid.ID.String())
	if err := c.PutService(ctx, model.Service{
		Tenant: "default",
		Name:   "payments",
		Ports:  []model.ServicePort{{Name: "api", Number: 8443, Protocol: "tcp"}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.PutBindPolicy(ctx, model.BindPolicy{
		Tenant:    "default",
		Name:      "payments",
		Service:   "payments",
		Principal: model.Principal{ID: serverID},
	}); err != nil {
		t.Fatal(err)
	}

	ref := ServiceRef{Service: "payments", Port: "api"}
	runConcurrentStartListen := func(t *testing.T, stateDir, regToken string) string {
		t.Helper()
		gate := &gatedIdentity{
			inner:   serverIdentity,
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		n, err := New(Config{
			Identity:             gate,
			ControllerAddrs:      []string{advertised},
			AllowedControllerIDs: []string{controllerIdentity.svid.ID.String()},
			TrustDomain:          "test",
			Tenant:               "default",
			RegistrationToken:    regToken,
			StateDir:             stateDir,
			ConnectTimeout:       2 * time.Second,
			DrainTimeout:         500 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer n.Close()

		startErr := make(chan error, 1)
		go func() { startErr <- n.Start(ctx) }()

		select {
		case <-gate.entered:
		case <-ctx.Done():
			t.Fatal("Start did not enter prepareSession")
		}

		// While Start is still in starting/prepareSession, Listen, WaitService,
		// and duplicate Start must reject cleanly without racing on nodeID/conns.
		if _, err := n.Listen(ctx, ref); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("Listen while starting err=%v, want net.ErrClosed", err)
		}
		if err := n.WaitService(ctx, ref); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("WaitService while starting err=%v, want net.ErrClosed", err)
		}
		if err := n.Start(ctx); err == nil {
			t.Fatal("duplicate Start while starting succeeded")
		}

		stopHammer := make(chan struct{})
		var boundMu sync.Mutex
		var bound *Listener
		var wg sync.WaitGroup
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stopHammer:
						return
					default:
					}
					_ = n.Status()
					l, err := n.Listen(ctx, ref)
					if err == nil {
						boundMu.Lock()
						if bound == nil {
							bound = l
						} else {
							_ = l.Close()
						}
						boundMu.Unlock()
					}
				}
			}()
		}

		close(gate.release)
		if err := <-startErr; err != nil {
			close(stopHammer)
			wg.Wait()
			t.Fatalf("Start: %v", err)
		}
		close(stopHammer)
		wg.Wait()

		nodeID := n.currentNodeID()
		if nodeID == "" {
			t.Fatal("nodeID is empty after Start")
		}
		if len(n.controllerConns()) == 0 {
			t.Fatal("controllerConns is empty after Start")
		}
		wantSum := sha256.Sum256([]byte(nodeID + "\x00" + ref.Service + "\x00" + ref.Port))
		wantInstance := fmt.Sprintf("mesh-%x", wantSum[:16])

		if bound == nil {
			bound, err = n.Listen(ctx, ref)
			if err != nil {
				t.Fatalf("Listen after Start: %v", err)
			}
		}
		defer bound.Close()
		if bound.instance != wantInstance {
			t.Fatalf("listener instance=%q, want %q (nodeID=%q)", bound.instance, wantInstance, nodeID)
		}
		return nodeID
	}

	token, err := c.CreateRegistrationToken(ctx, controller.RegistrationTokenRequest{Tenant: "default"})
	if err != nil {
		t.Fatal(err)
	}
	stateDir := t.TempDir()
	firstNodeID := runConcurrentStartListen(t, stateDir, token.Raw)

	// Restart against the same StateDir (with persisted last-good plan) to also
	// exercise concurrent Listen while prepareSession restores a fresh plan.
	secondNodeID := runConcurrentStartListen(t, stateDir, "")
	if secondNodeID != firstNodeID {
		t.Fatalf("restarted nodeID=%q, want %q", secondNodeID, firstNodeID)
	}

	t.Run("close during starting phase aborts cleanly", func(t *testing.T) {
		dir := t.TempDir()
		gate := &gatedIdentity{
			inner:   serverIdentity,
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		n, err := New(Config{
			Identity:             gate,
			ControllerAddrs:      []string{advertised},
			AllowedControllerIDs: []string{controllerIdentity.svid.ID.String()},
			TrustDomain:          "test",
			Tenant:               "default",
			StateDir:             dir,
			ConnectTimeout:       2 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		startErr := make(chan error, 1)
		go func() { startErr <- n.Start(ctx) }()
		select {
		case <-gate.entered:
		case <-ctx.Done():
			t.Fatal("Start did not enter prepareSession")
		}
		if err := n.Close(); err != nil {
			t.Fatalf("Close during starting: %v", err)
		}
		select {
		case err := <-startErr:
			if err == nil {
				t.Fatal("Start succeeded after Close during starting phase")
			}
		case <-ctx.Done():
			t.Fatal("Start did not return after Close")
		}
		st, err := state.Open(dir)
		if err != nil {
			t.Fatalf("state lock leaked after Close during starting: %v", err)
		}
		_ = st.Close()
	})
}

type tenantRegistrationServer struct {
	registrationv1.UnimplementedRegistrationServiceServer
	tenant   string
	requests chan string
}

func (s *tenantRegistrationServer) RegisterNode(_ context.Context, req *registrationv1.RegisterNodeRequest) (*registrationv1.RegisterNodeResponse, error) {
	s.requests <- req.GetExpectedTenant()
	return &registrationv1.RegisterNodeResponse{
		NodeId:      "node-mismatch",
		TrustDomain: "test",
		Tenant:      s.tenant,
	}, nil
}

func TestRegisterRejectsTenantMismatch(t *testing.T) {
	buf := bufconn.Listen(1024 * 1024)
	gs := grpc.NewServer()
	requests := make(chan string, 1)
	registrationv1.RegisterRegistrationServiceServer(gs, &tenantRegistrationServer{tenant: "other-tenant", requests: requests})
	go func() { _ = gs.Serve(buf) }()
	defer gs.Stop()

	cc, err := grpc.NewClient("passthrough:///registration",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return buf.Dial() }))
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()

	st, err := state.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	n := &Node{
		cfg: Config{
			Tenant:            "acme",
			RegistrationToken: "fmreg.id.secret",
			ConnectTimeout:    time.Second,
		},
		state: st,
		conns: []*grpc.ClientConn{cc},
	}
	err = n.register(context.Background(), spiffeid.RequireFromString("spiffe://test/orders"), nil)
	if !errors.Is(err, ErrDenied) {
		t.Fatalf("register with mismatched tenant err=%v, want ErrDenied", err)
	}
	if got := <-requests; got != "acme" {
		t.Fatalf("expected tenant = %q, want acme", got)
	}
	if _, err := st.LoadNodeID(); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("mismatched registration persisted node ID: err=%v", err)
	}
}
