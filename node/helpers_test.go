package node

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"io"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	endpointv1 "github.com/fastabc/fastmesh/api/endpoint/v1"
	registrationv1 "github.com/fastabc/fastmesh/api/registration/v1"
	"github.com/fastabc/fastmesh/controller"
	"github.com/fastabc/fastmesh/controller/discovery"
	"github.com/fastabc/fastmesh/controller/enrollment"
	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/internal/node/dataplane"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/policy/apply"
	"github.com/fastabc/fastmesh/policy/snapshot"
	"github.com/fastabc/fastmesh/policy/state"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/fastabc/fastmesh/test/fixture"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type lifecycleIdentity struct{ svid spiffe.SVID }

func (s lifecycleIdentity) GetSVID(context.Context) (spiffe.SVID, error) { return s.svid, nil }

func lifecycleIssuer(t testing.TB) (func(string, int64) lifecycleIdentity, *x509.CertPool) {
	issue, roots := fixture.Issuer(t)
	return func(path string, serial int64) lifecycleIdentity { return lifecycleIdentity{issue(path, serial)} }, roots
}

func lifecycleIdentities(t *testing.T) (lifecycleIdentity, lifecycleIdentity, *x509.CertPool) {
	issue, roots := lifecycleIssuer(t)
	return issue("controller", 2), issue("payments", 3), roots
}

// Plan-only tests restore/apply without starting a Node. Production ownership
// starts at Start; these fixtures own a locked test store until it is closed before Start.
func newPlanTestNode(t testing.TB, cfg Config, options ...Option) (*Node, error) {
	t.Helper()
	n, err := New(cfg, options...)
	if err == nil {
		n.state = fixture.OpenState(t, cfg.StateDir)
		n.pipeline = apply.NewPipeline(n.state, n.verifyStoredPlan, n.runtime.Publish)
	}
	return n, err
}

func saveLastGood(t testing.TB, st *state.Store, env *snapshot.SignedEnvelope, rev int64) {
	t.Helper()
	if err := st.SaveApplyPending(env, rev); err != nil {
		t.Fatal(err)
	}
	if err := st.CommitApply(); err != nil {
		t.Fatal(err)
	}
	if err := st.CompleteApply(); err != nil {
		t.Fatal(err)
	}
}

func installPlan(t testing.TB, r *dataplane.Runtime, p model.Plan) {
	t.Helper()
	data, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	var cloned model.Plan
	if err := json.Unmarshal(data, &cloned); err != nil {
		t.Fatal(err)
	}
	p = cloned
	for i := range p.Outbound {
		if p.Outbound[i].Owners == nil {
			for _, endpoint := range p.Outbound[i].Endpoints {
				p.Outbound[i].Owners = append(p.Outbound[i].Owners, endpoint.Owner)
			}
		}
	}
	p.TopologyHash = compiler.ComputeTopologyHash(p)
	pipeline := apply.NewPipeline(nil, nil, r.Publish)
	env := &snapshot.SignedEnvelope{Version: snapshot.EnvelopeVersion, TypeURL: model.PlanTypeURL, TopologyHash: p.TopologyHash}
	if err := pipeline.Commit(context.Background(), env, &p); err != nil {
		t.Fatal(err)
	}
}

func runtimePlans(clientID, serverID spiffeid.ID) (model.Plan, model.Plan) {
	base := model.Plan{Tenant: "default", NodeID: "server", WorkloadID: serverID, InputRevision: 1, NotAfter: time.Now().Add(time.Minute)}
	base.Inbound = []model.InboundService{{Service: "payments", Port: model.ServicePort{Name: "api", Number: 8443, Protocol: "tcp"}, Allow: []model.InboundAllow{{Source: clientID}}}}
	client := base
	client.NodeID, client.WorkloadID, client.Inbound = "client", clientID, nil
	return client, base
}

func startNodePair(t *testing.T, preEnrolled bool) (*Node, *Node, *controller.Controller, context.Context) {
	return startNodePairWithObserver(t, preEnrolled, nil)
}

func startNodePairWithObserver(t *testing.T, preEnrolled bool, observer controller.Observer) (*Node, *Node, *controller.Controller, context.Context) {
	t.Helper()
	issue, _ := lifecycleIssuer(t)
	clientIdentity, serverIdentity, controllerIdentity := issue("orders", 2), issue("payments", 3), issue("controller", 4)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	backing := memory.New()
	c, err := controller.New(controller.Config{Observer: observer, ID: "drain", Objects: backing, Leases: backing, Identity: controllerIdentity, TrustDomain: "test", EndpointTTL: 3 * time.Second, PlanValidity: 5 * time.Second, ReconcileInterval: 10 * time.Millisecond}, controller.WithDiscovery(discovery.Config{HeartbeatInterval: 50 * time.Millisecond}))
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cctx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- c.Serve(cctx, lis) }()
	t.Cleanup(func() {
		stop()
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
	clientID, serverID := spiffeid.RequireFromString(clientIdentity.svid.ID.String()), spiffeid.RequireFromString(serverIdentity.svid.ID.String())
	if err := c.PutService(ctx, model.Service{Tenant: "default", Name: "payments", Ports: []model.ServicePort{{Name: "api", Number: 8443, Protocol: "http"}}}); err != nil {
		t.Fatal(err)
	}
	if err := c.PutBindPolicy(ctx, model.BindPolicy{Tenant: "default", Name: "payments", Service: "payments", Principal: model.Principal{ID: serverID}}); err != nil {
		t.Fatal(err)
	}
	if err := c.PutAuthorizationPolicy(ctx, model.AuthorizationPolicy{Tenant: "default", Name: "orders", Service: "payments", Source: model.Principal{ID: clientID}}); err != nil {
		t.Fatal(err)
	}
	newNode := func(identity lifecycleIdentity) *Node {
		t.Helper()
		token, err := c.CreateRegistrationToken(ctx, enrollment.CreateRequest{Tenant: "default"})
		if err != nil {
			t.Fatal(err)
		}
		n, err := newPlanTestNode(t, Config{Identity: identity, ControllerAddrs: []string{lis.Addr().String()}, AllowedControllerIDs: []string{controllerIdentity.svid.ID.String()}, TrustDomain: "test", Tenant: "default", RegistrationToken: token.Raw, StateDir: t.TempDir(), ConnectTimeout: 300 * time.Millisecond, DrainTimeout: 2 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		preEnrolledNodeID := ""
		if preEnrolled {
			opts, err := n.dialOptions(ctx)
			if err != nil {
				t.Fatal(err)
			}
			conn, err := grpc.NewClient(lis.Addr().String(), opts...)
			if err != nil {
				t.Fatal(err)
			}
			registration, err := registrationv1.NewRegistrationServiceClient(conn).RegisterNode(ctx, &registrationv1.RegisterNodeRequest{RequestId: "0123456789abcdef0123456789abcdef", RegistrationToken: token.Raw, NodeName: identity.svid.ID.String(), Capabilities: []string{model.PlanCapability}})
			_ = conn.Close()
			if err != nil {
				t.Fatal(err)
			}
			if err := n.state.SaveNodeID(registration.NodeId); err != nil {
				t.Fatal(err)
			}
			preEnrolledNodeID = registration.NodeId
		}
		if err := n.state.Close(); err != nil {
			t.Fatal(err)
		}
		if err := n.Start(ctx); err != nil {
			t.Fatal(err)
		}
		if preEnrolled && n.nodeID != preEnrolledNodeID {
			t.Fatalf("upgrade enrolled a new node: got=%s old=%s", n.nodeID, preEnrolledNodeID)
		}
		t.Cleanup(func() { _ = n.Close() })
		if n.runtime.CurrentPlan() == nil {
			t.Fatalf("preEnrolled=%v did not install a plan", preEnrolled)
		}
		return n
	}
	return newNode(clientIdentity), newNode(serverIdentity), c, ctx
}

type countingObserver struct {
	applied, changed, denied, revoked, failed, contacts atomic.Int32
	inspect                                             func()
}

func (o *countingObserver) PlanApplied(_ int64, _ time.Time, changed bool) {
	o.applied.Add(1)
	if changed {
		o.changed.Add(1)
	}
	if o.inspect != nil {
		o.inspect()
	}
}

func (o *countingObserver) ConnDenied(Direction, ServiceRef, spiffeid.ID, string) { o.denied.Add(1) }

func (o *countingObserver) ConnRevoked(Direction, ServiceRef, spiffeid.ID) { o.revoked.Add(1) }

func (o *countingObserver) DialFailed(ServiceRef, netip.AddrPort, error) { o.failed.Add(1) }

func (o *countingObserver) ControlContact(_ string, err error) {
	if err == nil {
		o.contacts.Add(1)
	}
}

type fakeCatalogServer struct {
	endpointv1.UnimplementedEndpointRegistryServer
	mu                      sync.Mutex
	attempts, registrations int
	generations             []uint64
	failure                 codes.Code
	done                    chan struct{}
	doneOnce                sync.Once
}

func (s *fakeCatalogServer) RenewEndpoint(_ context.Context, r *endpointv1.EndpointRequest) (*endpointv1.EndpointLease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.attempts++
	s.generations = append(s.generations, r.Generation)
	if s.attempts <= 3 {
		return nil, status.Error(s.failure, "injected renewal failure")
	}
	if s.attempts == 4 {
		s.doneOnce.Do(func() { close(s.done) })
	}
	return &endpointv1.EndpointLease{ExpiresAt: timestamppb.New(time.Now().Add(3 * time.Second))}, nil
}

func (s *fakeCatalogServer) RegisterEndpoint(_ context.Context, r *endpointv1.RegisterEndpointRequest) (*endpointv1.EndpointLease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.registrations++
	s.generations = append(s.generations, r.Generation)
	s.doneOnce.Do(func() { close(s.done) })
	return &endpointv1.EndpointLease{ExpiresAt: timestamppb.New(time.Now().Add(3 * time.Second))}, nil
}

func waitUntil(t *testing.T, ctx context.Context, check func() bool) {
	t.Helper()
	for !check() {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
}
func waitForPortProtocol(t *testing.T, client, server *Node, ctx context.Context, protocol string) {
	t.Helper()
	waitUntil(t, ctx, func() bool {
		p := server.runtime.CurrentPlan()
		return p != nil && len(p.Inbound) > 0 && p.Inbound[0].Port.Protocol == protocol
	})
	waitUntil(t, ctx, func() bool {
		p := client.runtime.CurrentPlan()
		return p != nil && len(p.Outbound) > 0 && p.Outbound[0].Port.Protocol == protocol
	})
}

// A real TLS echo pair exercises connection revocation, not just the predicate.
func runtimeNodePair(t *testing.T, timeout time.Duration, httpMode bool) (*Node, *Node, *dataplane.Listener, model.Plan) {
	t.Helper()
	clientIdentity, serverIdentity, _ := lifecycleIdentities(t)
	clientPlan, serverPlan := runtimePlans(spiffeid.RequireFromString(clientIdentity.svid.ID.String()), spiffeid.RequireFromString(serverIdentity.svid.ID.String()))
	if httpMode {
		serverPlan.Inbound[0].Port.Protocol = "http"
	}
	clientRuntime, serverRuntime := dataplane.New(testX509Source(clientIdentity), timeout), dataplane.New(testX509Source(serverIdentity), timeout)
	installPlan(t, serverRuntime, serverPlan)
	ref := ServiceRef{Service: "payments", Port: "api"}
	lis, err := serverRuntime.Listen(context.Background(), ref, "127.0.0.1:0", httpMode)
	if err != nil {
		t.Fatal(err)
	}
	e := model.Endpoint{Tenant: "default", Service: ref.Service, Port: ref.Port, InstanceID: "one", Owner: serverPlan.WorkloadID, Address: netip.MustParseAddrPort(lis.Addr().String()), Ready: true, Serving: true, Generation: 1, LeaseExpiresAt: time.Now().Add(time.Minute)}
	clientPlan.Outbound = []model.OutboundService{{Service: ref.Service, Port: serverPlan.Inbound[0].Port, Endpoints: []model.Endpoint{e}}}
	installPlan(t, clientRuntime, clientPlan)
	client := &Node{cfg: Config{Identity: clientIdentity, ConnectTimeout: timeout}, runtime: clientRuntime}
	server := &Node{cfg: Config{Identity: serverIdentity, ConnectTimeout: timeout}, runtime: serverRuntime}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_ = clientRuntime.Shutdown(ctx)
		_ = serverRuntime.Shutdown(ctx)
	})
	return client, server, lis, clientPlan
}

func assertEcho(t *testing.T, c net.Conn) {
	t.Helper()
	_ = c.SetDeadline(time.Now().Add(time.Second))
	if _, err := c.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err := io.ReadFull(c, b[:]); err != nil || b[0] != 'x' {
		t.Fatalf("echo=%q err=%v", b, err)
	}
}

func serveEcho(l net.Listener) {
	for {
		c, err := l.Accept()
		if err != nil {
			return
		}
		go func() { _, _ = io.Copy(c, c); _ = c.Close() }()
	}
}

func testX509Source(s spiffe.Source) *spiffe.X509Source {
	return spiffe.NewX509Source(context.Background(), s)
}
