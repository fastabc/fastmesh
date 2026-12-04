package node

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/controller"
	"github.com/fastabc/fastmesh/model"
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
