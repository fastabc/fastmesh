package node

import (
	"context"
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

type failingStreamHealthServer struct {
	healthpb.HealthServer
	onWatch func(context.Context) error
}

func (s failingStreamHealthServer) Watch(req *healthpb.HealthCheckRequest, stream healthpb.Health_WatchServer) error {
	if s.onWatch != nil {
		if err := s.onWatch(stream.Context()); err != nil {
			return err
		}
	}
	return s.HealthServer.Watch(req, stream)
}

func TestGRPCClientResolverDistributesAcrossBackendsAndTracksChanges(t *testing.T) {
	client, server1, c, ctx := startNodePair(t, false)
	ref := ServiceRef{Service: "payments", Port: "api"}
	if err := c.PutService(ctx, model.Service{
		Tenant: "default",
		Name:   ref.Service,
		Ports:  []model.ServicePort{{Name: ref.Port, Protocol: model.ProtocolGRPC}},
	}); err != nil {
		t.Fatal(err)
	}

	// Start a second provider node with the same payments SPIFFE ID.
	// Reuse server1's identity and controller settings with a fresh StateDir.
	server2Token, err := c.CreateRegistrationToken(ctx, controller.RegistrationTokenRequest{Tenant: "default"})
	if err != nil {
		t.Fatal(err)
	}
	server2, err := Open(ctx, server1.cfg.Identity,
		WithController(server1.cfg.ControllerAddrs[0], server1.cfg.AllowedControllerIDs[0]),
		WithTrustDomain(server1.cfg.TrustDomain),
		WithTenant(server1.cfg.Tenant),
		WithRegistrationToken(server2Token.Raw),
		WithStateDir(t.TempDir()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer server2.Close()

	waitForPortProtocol(t, client, server1, ctx, model.ProtocolGRPC)
	waitUntil(t, ctx, func() bool {
		p := server2.runtime.CurrentPlan()
		in := server2.runtime.Inbound(p, ref)
		return in != nil && in.Port.Protocol == model.ProtocolGRPC
	})

	var hits1, hits2 atomic.Int32
	gs1, lis1, err := server1.ServeGRPC(ctx, ref, func(gs *grpc.Server) {
		healthpb.RegisterHealthServer(gs, inspectingHealthServer{
			HealthServer: health.NewServer(),
			inspect:      func(context.Context) { hits1.Add(1) },
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	defer gs1.Stop()
	defer lis1.Close()

	gs2, lis2, err := server2.ServeGRPC(ctx, ref, func(gs *grpc.Server) {
		healthpb.RegisterHealthServer(gs, inspectingHealthServer{
			HealthServer: health.NewServer(),
			inspect:      func(context.Context) { hits2.Add(1) },
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	defer gs2.Stop()
	defer lis2.Close()

	waitUntil(t, ctx, func() bool { return client.Status().Dialable[ref] == 2 })

	conn, err := client.GRPCClient(ref)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	hc := healthpb.NewHealthClient(conn)
	// Send enough unary RPCs for round_robin to connect both SubConns and balance.
	waitUntil(t, ctx, func() bool {
		_, err := hc.Check(ctx, &healthpb.HealthCheckRequest{})
		return err == nil && hits1.Load() > 0 && hits2.Load() > 0
	})

	// Close backend 2 and verify the resolver shifts traffic cleanly to backend 1.
	_ = lis2.Close()
	waitUntil(t, ctx, func() bool { return client.Status().Dialable[ref] == 1 })

	before1 := hits1.Load()
	for range 5 {
		if _, err := hc.Check(ctx, &healthpb.HealthCheckRequest{}); err != nil {
			t.Fatalf("Check after backend 2 removed: %v", err)
		}
	}
	if hits1.Load() < before1+5 {
		t.Fatalf("expected backend 1 to serve all calls after removal: before=%d after=%d", before1, hits1.Load())
	}
}

func TestGRPCStreamClientInterceptorTimeoutAndOutlierDetection(t *testing.T) {
	client, server, c, ctx := startNodePair(t, false)
	ref := ServiceRef{Service: "payments", Port: "api"}
	if err := c.PutService(ctx, model.Service{
		Tenant: "default",
		Name:   ref.Service,
		Ports:  []model.ServicePort{{Name: ref.Port, Protocol: model.ProtocolGRPC}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.PutTrafficPolicy(ctx, model.TrafficPolicy{
		Tenant:  "default",
		Name:    "payments-stream-gov",
		Service: ref.Service,
		Port:    ref.Port,
		TrafficConfig: model.TrafficConfig{
			Timeout: &model.TimeoutPolicy{Request: 150 * time.Millisecond},
			OutlierDetection: &model.OutlierDetection{
				ConsecutiveErrors: 1,
				BaseEjectionTime:  2 * time.Second,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	ordersID := spiffeid.RequireFromString("spiffe://test/orders")
	if err := c.PutAuthorizationPolicy(ctx, model.AuthorizationPolicy{
		Tenant:  "default",
		Name:    "orders-grpc-watch",
		Service: ref.Service,
		Source:  model.Principal{ID: ordersID},
		GRPC:    &model.GRPCMatch{Service: "grpc.health.v1.Health", Method: "Watch"},
	}); err != nil {
		t.Fatal(err)
	}

	waitForPortProtocol(t, client, server, ctx, model.ProtocolGRPC)
	waitUntil(t, ctx, func() bool {
		out := client.runtime.Outbound(client.runtime.CurrentPlan(), ref)
		return out != nil && out.Traffic != nil && out.Traffic.Timeout != nil && out.Traffic.OutlierDetection != nil
	})

	gs, lis, err := server.ServeGRPC(ctx, ref, func(gs *grpc.Server) {
		healthpb.RegisterHealthServer(gs, failingStreamHealthServer{
			HealthServer: health.NewServer(),
			onWatch: func(sctx context.Context) error {
				<-sctx.Done()
				return status.Error(codes.DeadlineExceeded, "timed out")
			},
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	defer gs.Stop()
	defer lis.Close()

	waitUntil(t, ctx, func() bool { return client.Status().Dialable[ref] == 1 })

	conn, err := client.GRPCClient(ref)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	stream, err := healthpb.NewHealthClient(conn).Watch(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = stream.Recv()
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("stream Recv err = %v, want DeadlineExceeded", err)
	}
	// Stream failure must be reported to outlier detection, ejecting the endpoint.
	waitUntil(t, ctx, func() bool { return client.Status().Dialable[ref] == 0 })
}
