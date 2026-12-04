package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"reflect"
	"testing"
	"time"

	endpointv1 "github.com/fastabc/fastmesh/api/endpoint/v1"
	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/internal/node/dataplane"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestDialSharesBudgetAcrossCandidates(t *testing.T) {
	client, _, lis, p := runtimeNodePair(t, 400*time.Millisecond, false)
	go serveEcho(lis)
	stalled, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer stalled.Close()
	go func() {
		c, err := stalled.Accept()
		if err == nil {
			defer c.Close()
			_, _ = io.Copy(io.Discard, c)
		}
	}()
	bad := p.Outbound[0].Endpoints[0]
	bad.InstanceID = "stalled"
	bad.Address = netip.MustParseAddrPort(stalled.Addr().String())
	p.Outbound[0].Endpoints = append([]model.Endpoint{bad}, p.Outbound[0].Endpoints...)
	installPlan(t, client.runtime, p)
	client.cfg.DialTimeout = 400 * time.Millisecond
	start := time.Now()
	c, err := client.Dial(context.Background(), ServiceRef{Service: "payments", Port: "api"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	assertEcho(t, c)
	if time.Since(start) >= client.cfg.DialTimeout {
		t.Fatal("Dial exceeded total budget")
	}
}

type delayedDialIdentity struct{ spiffe.Source }

func (s delayedDialIdentity) GetSVID(ctx context.Context) (spiffe.SVID, error) {
	select {
	case <-time.After(30 * time.Millisecond):
		return s.Source.GetSVID(ctx)
	case <-ctx.Done():
		return spiffe.SVID{}, ctx.Err()
	}
}

func TestDialBudgetExcludesUnavailableTail(t *testing.T) {
	for _, reason := range []string{"expired", "breaker-open"} {
		t.Run(reason, func(t *testing.T) {
			client, _, lis, p := runtimeNodePair(t, 500*time.Millisecond, false)
			go serveEcho(lis)
			client.runtime = dataplane.New(testX509Source(delayedDialIdentity{client.cfg.Identity}), 500*time.Millisecond)
			for i := range 80 {
				tail := p.Outbound[0].Endpoints[0]
				tail.InstanceID = fmt.Sprintf("tail-%d", i)
				if reason == "expired" {
					tail.LeaseExpiresAt = time.Now().Add(-time.Second)
				}
				p.Outbound[0].Endpoints = append(p.Outbound[0].Endpoints, tail)
			}
			installPlan(t, client.runtime, p)
			if reason == "breaker-open" {
				for _, e := range p.Outbound[0].Endpoints[1:] {
					circuit := client.runtime.Circuit(e)
					for range 5 {
						circuit.OnFailure()
					}
				}
			}
			c, err := client.Dial(context.Background(), ServiceRef{Service: "payments", Port: "api"})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			assertEcho(t, c)
		})
	}
}

func TestExplicitClientBeforePlanAndProtocolMismatch(t *testing.T) {
	n := &Node{runtime: dataplane.New(nil, time.Second)}
	ref := ServiceRef{Service: "payments", Port: "api"}
	client := n.HTTPClient(ref, WithHTTPVersion(HTTP2))
	defer client.CloseIdleConnections()
	_, err := client.Get("http://payments/pay")
	if !errors.Is(err, ErrPlanUnavailable) {
		t.Fatal(err)
	}
	p, _ := runtimePlans(spiffeid.RequireFromString("spiffe://test/client"), spiffeid.RequireFromString("spiffe://test/server"))
	p.Outbound = []model.OutboundService{{Service: ref.Service, Port: model.ServicePort{Name: ref.Port, Protocol: model.ProtocolHTTP}}}
	installPlan(t, n.runtime, p)
	_, err = client.Get("http://payments/pay")
	if !errors.Is(err, ErrProtocolMismatch) {
		t.Fatal(err)
	}
	bad := n.HTTPClient(ref, WithHTTPVersion(HTTPVersion(99)))
	if _, err = bad.Get("http://payments/pay"); !errors.Is(err, ErrProtocolMismatch) {
		t.Fatal(err)
	}
}

func TestExplicitClientWaitsForLateEndpoint(t *testing.T) {
	client, server, _, ctx := startNodePair(t, false)
	ref := ServiceRef{Service: "payments", Port: "api"}
	hc := client.HTTPClient(ref, WithHTTPVersion(HTTP1))
	defer hc.CloseIdleConnections()
	short, stop := context.WithTimeout(ctx, 10*time.Millisecond)
	defer stop()
	if err := client.WaitService(short, ref); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("missing endpoint=%v", err)
	}
	lis, err := server.ServeHTTP(ctx, ref, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	if err := client.WaitService(ctx, ref); err != nil {
		t.Fatal(err)
	}
	resp, err := hc.Get("http://payments/pay")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 204 {
		t.Fatal(resp.StatusCode)
	}
	bs := server.Status().Bindings[ref]
	if !bs.Serving || !bs.LeaseValid {
		t.Fatalf("binding=%+v", bs)
	}
	if err := lis.SetServing(false); err != nil {
		t.Fatal(err)
	}
	if server.Status().Bindings[ref].Serving {
		t.Fatal("stale serving status")
	}
}

func TestErrorReasonsClassifyDenialsAndTransientErrors(t *testing.T) {
	for _, err := range []error{ErrPlanUnavailable, ErrServiceUnavailable, ErrNoEndpoints} {
		if !errors.Is(err, ErrDenied) || Reason(err) == "denied" {
			t.Fatalf("classification %v", err)
		}
	}
	if Reason(context.Canceled) != "canceled" || Reason(ErrCircuitOpen) != "circuit_open" ||
		Reason(ErrRecoveryRequired) != "recovery_required" ||
		Reason(ErrStateTooLarge) != "state_too_large" ||
		Reason(ErrUnsupportedStateFormat) != "unsupported_state_format" {
		t.Fatal("wrong reason")
	}
}

func TestDialFromCapturedPlanCannotBypassLiveRevocation(t *testing.T) {
	clientIdentity, serverIdentity, _ := lifecycleIdentities(t)
	clientID := spiffeid.RequireFromString(clientIdentity.svid.ID.String())
	serverID := spiffeid.RequireFromString(serverIdentity.svid.ID.String())
	clientPlan, serverPlan := runtimePlans(clientID, serverID)
	server, client := dataplane.New(testX509Source(serverIdentity), time.Second), dataplane.New(testX509Source(clientIdentity), time.Second)
	ctx := context.Background()
	defer func() {
		stop, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		_ = client.Shutdown(stop)
		_ = server.Shutdown(stop)
	}()
	installPlan(t, server, serverPlan)
	ref := ServiceRef{Service: "payments", Port: "api"}
	lis, err := server.Listen(ctx, ref, "127.0.0.1:0", false)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			go func() { _, _ = io.Copy(conn, conn); _ = conn.Close() }()
		}
	}()
	endpoint := model.Endpoint{Tenant: "default", Service: "payments", Port: "api", InstanceID: "one", Owner: serverID, Address: netip.MustParseAddrPort(lis.Addr().String()), Ready: true, Serving: true, Generation: 1, LeaseExpiresAt: time.Now().Add(time.Minute)}
	clientPlan.Outbound = []model.OutboundService{{Service: "payments", Port: serverPlan.Inbound[0].Port, Endpoints: []model.Endpoint{endpoint}}}
	installPlan(t, client, clientPlan)
	captured := client.CurrentPlan()
	n := &Node{cfg: Config{ConnectTimeout: time.Second}, runtime: client}
	observer := &countingObserver{}
	client.SetObserver(observer)
	conn, err := n.dialPlan(ctx, ref, captured)
	if err != nil {
		t.Fatal(err)
	}
	if got := reflect.TypeOf(conn).String(); got != "*dataplane.Conn" {
		t.Fatalf("connection type = %s", got)
	}
	_ = conn.Close()
	clientPlan.Outbound = nil
	installPlan(t, client, clientPlan)
	if conn, err := n.dialPlan(ctx, ref, captured); !errors.Is(err, ErrDenied) {
		if conn != nil {
			_ = conn.Close()
		}
		t.Fatalf("retired view bypassed revoked live plan: %v", err)
	}
	if _, err := n.dialPlan(ctx, ref, nil); !errors.Is(err, ErrDenied) {
		t.Fatalf("unloaded plan: %v", err)
	}
	if got := observer.denied.Load(); got != 1 {
		t.Fatalf("denials = %d, want only the live-policy revocation", got)
	}
}

func TestDialAvailabilityAndCancellationAreNotDenials(t *testing.T) {
	identity, _, _ := lifecycleIdentities(t)
	r := dataplane.New(testX509Source(identity), time.Second)
	o := &countingObserver{}
	r.SetObserver(o)
	n := &Node{cfg: Config{ConnectTimeout: time.Second}, runtime: r}
	ref := ServiceRef{Service: "payments", Port: "api"}
	p := model.Plan{NotAfter: time.Now().Add(time.Minute), Outbound: []model.OutboundService{{Service: ref.Service, Port: model.ServicePort{Name: ref.Port}}}}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		name string
		ctx  context.Context
		plan *model.Plan
		want error
	}{
		{"no plan", context.Background(), nil, ErrPlanUnavailable},
		{"absent service", context.Background(), &model.Plan{NotAfter: p.NotAfter}, ErrServiceUnavailable},
		{"no endpoints", context.Background(), &p, ErrNoEndpoints},
		{"canceled", canceled, &p, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := n.dialPlan(tc.ctx, ref, tc.plan); !errors.Is(err, tc.want) {
				t.Fatalf("dial error = %v, want %v", err, tc.want)
			}
		})
	}
	if got := o.denied.Load(); got != 0 {
		t.Fatalf("availability failures counted as denials: %d", got)
	}
}

func TestLeaderGenerationErrorIsNotHiddenByFollower(t *testing.T) {
	n := &Node{cfg: Config{ConnectTimeout: time.Second}}
	servers := []*fakeEndpointServer{{failure: codes.FailedPrecondition, done: make(chan struct{})}, {failure: codes.Unavailable, done: make(chan struct{})}}
	for _, server := range servers {
		lis := bufconn.Listen(1 << 20)
		gs := grpc.NewServer()
		endpointv1.RegisterEndpointRegistryServer(gs, server)
		go func() { _ = gs.Serve(lis) }()
		t.Cleanup(gs.Stop)
		conn, err := grpc.NewClient("passthrough:///endpoints", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		n.conns = append(n.conns, conn)
	}
	_, err := n.lease(context.Background(), func(ctx context.Context, client endpointv1.EndpointRegistryClient) (*endpointv1.EndpointLease, error) {
		return client.RenewEndpoint(ctx, &endpointv1.EndpointRequest{Generation: 1})
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("leader's lost-generation result hidden: %v", err)
	}
	servers[1].mu.Lock()
	defer servers[1].mu.Unlock()
	if len(servers[1].generations) != 0 {
		t.Fatal("semantic leader response retried on follower")
	}
}

func TestHTTPClientCompletesStreamingBeyondConnectTimeout(t *testing.T) {
	timeout := 100 * time.Millisecond
	client, server, lis, _ := runtimeNodePair(t, timeout, true)
	ref := ServiceRef{Service: "payments", Port: "api"}
	srv := &http.Server{ConnContext: dataplane.PeerContext, Handler: server.runtime.HTTPHandler(ref, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for range 4 {
			_, _ = io.WriteString(w, "x")
			w.(http.Flusher).Flush()
			time.Sleep(timeout)
		}
	}))}
	go func() { _ = srv.Serve(lis) }()
	defer srv.Close()
	hc := client.HTTPClient(ref)
	defer hc.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", "http://payments/", nil)
	response, err := hc.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil || string(body) != "xxxx" {
		t.Fatalf("body=%q err=%v", body, err)
	}
}
