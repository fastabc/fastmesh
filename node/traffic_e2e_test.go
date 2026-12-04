package node

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/controller"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

type flakyHealthServer struct {
	healthpb.HealthServer
	attempts atomic.Int32
	failN    int32
}

func (s *flakyHealthServer) Check(ctx context.Context, req *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	if s.attempts.Add(1) <= s.failN {
		return nil, status.Error(codes.Unavailable, "transient failure")
	}
	return s.HealthServer.Check(ctx, req)
}

func TestE2ETrafficPolicyHTTPRetriesTimeoutsAndGRPC(t *testing.T) {
	client, server, c, ctx := startNodePair(t, false)
	httpRef := ServiceRef{Service: "payments", Port: "api"}
	grpcRef := ServiceRef{Service: "payments", Port: "rpc"}

	err := c.Apply(ctx, controller.MeshSpec{
		Tenant: "default",
		Services: []controller.ServiceSpec{
			{
				Name: "payments",
				Ports: []model.ServicePort{
					{Name: "api", Protocol: model.ProtocolHTTP},
					{Name: "rpc", Protocol: model.ProtocolGRPC},
				},
				Providers: []string{"spiffe://test/payments"},
				Allow: []controller.AllowRule{
					{Name: "orders-all", From: "spiffe://test/orders"},
				},
				Traffic: &model.TrafficConfig{
					Timeout: &model.TimeoutPolicy{
						Connect: time.Second,
						Request: 2 * time.Second,
						PerTry:  500 * time.Millisecond,
					},
					Retry: &model.RetryPolicy{
						MaxAttempts: 3,
						Backoff:     5 * time.Millisecond,
						MaxBackoff:  20 * time.Millisecond,
						RetryOn:     []string{"503", "connect-failure"},
					},
					OutlierDetection: &model.OutlierDetection{
						ConsecutiveErrors: 5,
						BaseEjectionTime:  time.Second,
					},
				},
				PortTraffic: map[string]*model.TrafficConfig{
					"rpc": {
						Retry: &model.RetryPolicy{
							MaxAttempts: 3,
							Backoff:     5 * time.Millisecond,
							MaxBackoff:  20 * time.Millisecond,
							RetryOn:     []string{"unavailable"},
						},
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply failed: %v", err)
	}

	waitUntil(t, ctx, func() bool {
		p := client.runtime.CurrentPlan()
		outHTTP := client.runtime.Outbound(p, httpRef)
		outGRPC := client.runtime.Outbound(p, grpcRef)
		return outHTTP != nil && outHTTP.Traffic != nil && outGRPC != nil && outGRPC.Traffic != nil && outGRPC.Traffic.Retry != nil && len(outGRPC.Traffic.Retry.RetryOn) == 1 && outGRPC.Traffic.Retry.RetryOn[0] == "unavailable"
	})

	// 1. HTTP idempotent GET retries 503 and succeeds on 3rd attempt; POST does NOT retry by default.
	var getAttempts, postAttempts, stalledAttempts atomic.Int32
	httpLis, err := server.ServeHTTP(ctx, httpRef, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/flaky-get":
			if getAttempts.Add(1) < 3 {
				http.Error(w, "busy", http.StatusServiceUnavailable)
				return
			}
			_, _ = io.WriteString(w, "recovered")
		case "/stalled-503":
			if stalledAttempts.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				select {
				case <-time.After(3 * time.Second):
				case <-r.Context().Done():
				}
				return
			}
			_, _ = io.WriteString(w, "recovered-stalled")
		case "/flaky-post":
			postAttempts.Add(1)
			http.Error(w, "busy", http.StatusServiceUnavailable)
		case "/slow":
			select {
			case <-time.After(2 * time.Second):
			case <-r.Context().Done():
			}
		}
	}))
	if err != nil {
		t.Fatalf("ServeHTTP failed: %v", err)
	}
	defer httpLis.Close()

	waitUntil(t, ctx, func() bool { return client.Status().Dialable[httpRef] == 1 })

	hc := client.HTTPClient(httpRef)
	defer hc.CloseIdleConnections()

	resp, err := hc.Get("http://payments/flaky-get")
	if err != nil {
		t.Fatalf("GET /flaky-get failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "recovered" || getAttempts.Load() != 3 {
		t.Fatalf("GET /flaky-get status=%d body=%q attempts=%d, want 200 recovered 3", resp.StatusCode, body, getAttempts.Load())
	}

	// Stalled 503 response body must not block retry until PerTry timeout.
	stalledStart := time.Now()
	stalledResp, err := hc.Get("http://payments/stalled-503")
	if err != nil {
		t.Fatalf("GET /stalled-503 failed: %v", err)
	}
	stalledBody, _ := io.ReadAll(stalledResp.Body)
	_ = stalledResp.Body.Close()
	if stalledResp.StatusCode != http.StatusOK || string(stalledBody) != "recovered-stalled" || stalledAttempts.Load() != 2 {
		t.Fatalf("GET /stalled-503 status=%d body=%q attempts=%d, want 200 recovered-stalled 2", stalledResp.StatusCode, stalledBody, stalledAttempts.Load())
	}
	if elapsed := time.Since(stalledStart); elapsed > 400*time.Millisecond {
		t.Fatalf("GET /stalled-503 took %v, expected immediate retry without draining stalled body", elapsed)
	}

	postResp, err := hc.Post("http://payments/flaky-post", "text/plain", strings.NewReader("payload"))
	if err != nil {
		t.Fatalf("POST /flaky-post failed: %v", err)
	}
	_ = postResp.Body.Close()
	if postResp.StatusCode != http.StatusServiceUnavailable || postAttempts.Load() != 1 {
		t.Fatalf("POST /flaky-post status=%d attempts=%d, want 503 with 1 attempt (IdempotentOnly=true)", postResp.StatusCode, postAttempts.Load())
	}

	// PerTry/Request timeout aborts slow request promptly.
	start := time.Now()
	if r, err := hc.Get("http://payments/slow"); err == nil {
		_ = r.Body.Close()
		t.Fatal("expected /slow to time out")
	}
	if elapsed := time.Since(start); elapsed > 1500*time.Millisecond {
		t.Fatalf("/slow took %v, expected PerTry timeout (~500ms)", elapsed)
	}

	// 2. gRPC unary retry recovers after 2 Unavailable errors.
	gs, grpcLis, err := server.NewGRPCServer(ctx, grpcRef)
	if err != nil {
		t.Fatalf("NewGRPCServer failed: %v", err)
	}
	defer grpcLis.Close()
	flaky := &flakyHealthServer{HealthServer: health.NewServer(), failN: 2}
	healthpb.RegisterHealthServer(gs, flaky)
	go func() { _ = gs.Serve(grpcLis) }()
	defer gs.Stop()

	waitUntil(t, ctx, func() bool { return client.Status().Dialable[grpcRef] == 1 })

	conn, err := grpc.NewClient("passthrough:///payments", client.GRPCDialOptions(grpcRef)...)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	gClient := healthpb.NewHealthClient(conn)
	if _, err := gClient.Check(ctx, &healthpb.HealthCheckRequest{}); err != nil {
		t.Fatalf("gRPC Check retry failed: %v", err)
	}
	if flaky.attempts.Load() != 3 {
		t.Fatalf("gRPC attempts=%d, want 3", flaky.attempts.Load())
	}

	// 3. DeleteService cascades TrafficPolicy deletion cleanly.
	if err := c.DeleteService(ctx, "default", "payments"); err != nil {
		t.Fatalf("DeleteService failed: %v", err)
	}
}

func TestEndpointsWatchServiceAndDialInstance(t *testing.T) {
	client, server1, _, ctx := startNodePair(t, false)
	ref := ServiceRef{Service: "payments", Port: "api"}

	watchCtx, cancelWatch := context.WithCancel(ctx)
	defer cancelWatch()
	updates := client.WatchService(watchCtx, ref)

	select {
	case snap := <-updates:
		if len(snap) != 0 {
			t.Fatalf("initial endpoints = %d, want 0", len(snap))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial WatchService snapshot")
	}

	lis1, err := server1.Listen(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	defer lis1.Close()
	go func() {
		for {
			conn, err := lis1.Accept()
			if err != nil {
				return
			}
			_, _ = io.WriteString(conn, "backend-1")
			_ = conn.Close()
		}
	}()

	var firstEP ServiceEndpoint
	deadline := time.After(5 * time.Second)
	for {
		select {
		case snap := <-updates:
			if len(snap) == 1 {
				firstEP = snap[0]
				goto gotFirst
			}
		case <-deadline:
			t.Fatal("timed out waiting for WatchService scale-up")
		}
	}
gotFirst:

	eps := client.Endpoints(ref)
	if len(eps) != 1 || eps[0].InstanceID != firstEP.InstanceID {
		t.Fatalf("Endpoints() = %+v, want [%s]", eps, firstEP.InstanceID)
	}

	conn, err := client.DialInstance(ctx, ref, firstEP.InstanceID)
	if err != nil {
		t.Fatalf("DialInstance: %v", err)
	}
	payload, err := io.ReadAll(conn)
	_ = conn.Close()
	if err != nil || string(payload) != "backend-1" {
		t.Fatalf("DialInstance payload = %q (err=%v), want backend-1", payload, err)
	}

	if _, err := client.DialInstance(ctx, ref, "missing-instance"); !errors.Is(err, ErrNoEndpoints) {
		t.Fatalf("DialInstance(missing) = %v, want ErrNoEndpoints", err)
	}

	_ = lis1.Close()
	deadline = time.After(5 * time.Second)
	for {
		select {
		case snap := <-updates:
			if len(snap) == 0 {
				goto gotRemoved
			}
		case <-deadline:
			t.Fatal("timed out waiting for WatchService removal")
		}
	}
gotRemoved:

	cancelWatch()
	for range updates {
	}
}

func TestCallerFromContextHTTPAndGRPC(t *testing.T) {
	client, server, c, ctx := startNodePair(t, false)
	ordersID := spiffeid.RequireFromString("spiffe://test/orders")
	httpRef := ServiceRef{Service: "payments", Port: "api"}

	var httpCaller atomic.Pointer[CallerInfo]
	httpLis, err := server.ServeHTTP(ctx, httpRef, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		info, ok := CallerFromContext(r.Context())
		if !ok {
			http.Error(w, "missing caller", http.StatusInternalServerError)
			return
		}
		httpCaller.Store(&info)
		_, _ = io.WriteString(w, "ok")
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer httpLis.Close()
	waitUntil(t, ctx, func() bool { return client.Status().Dialable[httpRef] == 1 })

	hc := client.MeshHTTPClient()
	defer hc.CloseIdleConnections()
	resp, err := hc.Get("http://payments.mesh/check")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	gotHTTP := httpCaller.Load()
	if gotHTTP == nil || gotHTTP.WorkloadID != ordersID || gotHTTP.TrustDomain.String() != "test" || gotHTTP.Service != httpRef || gotHTTP.RemoteAddr == nil {
		t.Fatalf("HTTP CallerFromContext = %+v, want workload=%s service=%+v", gotHTTP, ordersID, httpRef)
	}

	grpcRef := ServiceRef{Service: "payments", Port: "rpc"}
	if err := c.PutService(ctx, model.Service{
		Tenant: "default",
		Name:   "payments",
		Ports: []model.ServicePort{
			{Name: "api", Protocol: model.ProtocolHTTP},
			{Name: "rpc", Protocol: model.ProtocolGRPC},
		},
	}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, ctx, func() bool {
		return server.runtime.Inbound(server.runtime.CurrentPlan(), grpcRef) != nil &&
			client.runtime.Outbound(client.runtime.CurrentPlan(), grpcRef) != nil
	})
	var grpcCaller atomic.Pointer[CallerInfo]
	gs, grpcLis, err := server.ServeGRPC(ctx, grpcRef, func(gs *grpc.Server) {
		healthpb.RegisterHealthServer(gs, inspectingHealthServer{
			HealthServer: health.NewServer(),
			inspect: func(sctx context.Context) {
				if info, ok := CallerFromContext(sctx); ok {
					grpcCaller.Store(&info)
				}
			},
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	defer gs.Stop()
	defer grpcLis.Close()
	waitUntil(t, ctx, func() bool { return client.Status().Dialable[grpcRef] == 1 })

	conn, err := client.GRPCClient(grpcRef)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{}); err != nil {
		t.Fatal(err)
	}
	gotGRPC := grpcCaller.Load()
	if gotGRPC == nil || gotGRPC.WorkloadID != ordersID || gotGRPC.TrustDomain.String() != "test" || gotGRPC.Service != grpcRef || gotGRPC.RemoteAddr == nil {
		t.Fatalf("gRPC CallerFromContext = %+v, want workload=%s service=%+v", gotGRPC, ordersID, grpcRef)
	}
}

func TestHeaderRoutesAndRateLimitHTTPAndGRPC(t *testing.T) {
	client, stableServer, c, ctx := startNodePair(t, false)
	ref := ServiceRef{Service: "payments", Port: "api"}

	canaryToken, err := c.CreateRegistrationToken(ctx, controller.RegistrationTokenRequest{
		Tenant: "default",
		Labels: map[string]string{"lane": "canary"},
	})
	if err != nil {
		t.Fatal(err)
	}
	canaryServer, err := Open(ctx, stableServer.cfg.Identity,
		WithController(stableServer.cfg.ControllerAddrs[0], stableServer.cfg.AllowedControllerIDs[0]),
		WithTrustDomain(stableServer.cfg.TrustDomain),
		WithTenant(stableServer.cfg.Tenant),
		WithRegistrationToken(canaryToken.Raw),
		WithStateDir(t.TempDir()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer canaryServer.Close()

	if err := c.PutTrafficPolicy(ctx, model.TrafficPolicy{
		Tenant:  "default",
		Name:    "payments-lane-routing",
		Service: ref.Service,
		Port:    ref.Port,
		TrafficConfig: model.TrafficConfig{
			HeaderRoutes: []model.HeaderRoute{
				{Header: "X-Lane", Exact: "canary", MatchLabels: map[string]string{"lane": "canary"}},
				{Header: "X-Env", Prefix: "stg-", MatchLabels: map[string]string{"lane": "canary"}},
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	waitUntil(t, ctx, func() bool {
		out := client.runtime.Outbound(client.runtime.CurrentPlan(), ref)
		return out != nil && out.Traffic != nil && len(out.Traffic.HeaderRoutes) == 2 &&
			canaryServer.runtime.Inbound(canaryServer.runtime.CurrentPlan(), ref) != nil
	})

	stableLis, err := stableServer.ServeHTTP(ctx, ref, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "stable")
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer stableLis.Close()

	canaryLis, err := canaryServer.ServeHTTP(ctx, ref, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "canary")
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer canaryLis.Close()

	waitUntil(t, ctx, func() bool { return client.Status().Dialable[ref] == 2 })

	hc := client.MeshHTTPClient()
	defer hc.CloseIdleConnections()

	for range 5 {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://payments.mesh/pay", nil)
		req.Header.Set("X-Lane", "canary")
		resp, err := hc.Do(req)
		if err != nil {
			t.Fatalf("canary exact header request: %v", err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if string(body) != "canary" {
			t.Fatalf("canary exact header routed to %q, want canary", body)
		}
	}

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://payments.mesh/pay", nil)
	req.Header.Set("X-Env", "stg-us-west")
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatalf("canary prefix header request: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != "canary" {
		t.Fatalf("canary prefix header routed to %q, want canary", body)
	}

	if err := c.PutTrafficPolicy(ctx, model.TrafficPolicy{
		Tenant:  "default",
		Name:    "payments-lane-routing",
		Service: ref.Service,
		Port:    ref.Port,
		TrafficConfig: model.TrafficConfig{
			RateLimit: &model.RateLimitPolicy{RequestsPerSecond: 0.5, Burst: 2},
		},
	}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, ctx, func() bool {
		out := client.runtime.Outbound(client.runtime.CurrentPlan(), ref)
		return out != nil && out.Traffic != nil && out.Traffic.RateLimit != nil
	})

	for i := range 2 {
		r, err := hc.Get("http://payments.mesh/pay")
		if err != nil {
			t.Fatalf("burst request %d failed: %v", i, err)
		}
		_ = r.Body.Close()
	}
	if _, err := hc.Get("http://payments.mesh/pay"); !errors.Is(err, ErrRateLimited) || Reason(err) != "rate_limited" {
		t.Fatalf("3rd request err = %v (reason=%s), want ErrRateLimited", err, Reason(err))
	}

	grpcRef := ServiceRef{Service: "payments", Port: "rpc"}
	if err := c.PutService(ctx, model.Service{
		Tenant: "default",
		Name:   "payments",
		Ports: []model.ServicePort{
			{Name: "api", Protocol: model.ProtocolHTTP},
			{Name: "rpc", Protocol: model.ProtocolGRPC},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.PutTrafficPolicy(ctx, model.TrafficPolicy{
		Tenant:  "default",
		Name:    "payments-grpc-rl",
		Service: "payments",
		Port:    "rpc",
		TrafficConfig: model.TrafficConfig{
			RateLimit: &model.RateLimitPolicy{RequestsPerSecond: 0.5, Burst: 1},
		},
	}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, ctx, func() bool {
		out := client.runtime.Outbound(client.runtime.CurrentPlan(), grpcRef)
		return out != nil && out.Traffic != nil && out.Traffic.RateLimit != nil &&
			stableServer.runtime.Inbound(stableServer.runtime.CurrentPlan(), grpcRef) != nil
	})
	gs, grpcLis, err := stableServer.ServeGRPC(ctx, grpcRef, func(gs *grpc.Server) {
		healthpb.RegisterHealthServer(gs, health.NewServer())
	})
	if err != nil {
		t.Fatal(err)
	}
	defer gs.Stop()
	defer grpcLis.Close()
	waitUntil(t, ctx, func() bool { return client.Status().Dialable[grpcRef] == 1 })

	conn, err := client.GRPCClient(grpcRef)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	hclient := healthpb.NewHealthClient(conn)
	if _, err := hclient.Check(ctx, &healthpb.HealthCheckRequest{}); err != nil {
		t.Fatalf("first gRPC burst call failed: %v", err)
	}
	if _, err := hclient.Check(ctx, &healthpb.HealthCheckRequest{}); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("second gRPC call err = %v, want ResourceExhausted", err)
	}
}
