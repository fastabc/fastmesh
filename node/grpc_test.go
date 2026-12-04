package node

import (
	"context"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/node/dataplane"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

func TestGRPCIdentityMethodAuthorizationAndStreams(t *testing.T) {
	for _, safe := range []bool{false, true} {
		t.Run(map[bool]string{false: "manual", true: "safe_constructor"}[safe], func(t *testing.T) { testGRPCAuthorization(t, safe) })
	}
}

type inspectingHealthServer struct {
	healthpb.HealthServer
	inspect func(context.Context)
}

func (s inspectingHealthServer) Check(ctx context.Context, req *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	s.inspect(ctx)
	return s.HealthServer.Check(ctx, req)
}
func testGRPCAuthorization(t *testing.T, safe bool) {
	client, server, c, ctx := startNodePair(t, false)
	ref := ServiceRef{Service: "payments", Port: "api"}
	if err := c.PutService(ctx, model.Service{Tenant: "default", Name: ref.Service, RequiresL7: true, Ports: []model.ServicePort{{Name: ref.Port, Protocol: "grpc"}}}); err != nil {
		t.Fatal(err)
	}
	id := spiffeid.RequireFromString("spiffe://test/orders")
	if err := c.PutAuthorizationPolicy(ctx, model.AuthorizationPolicy{Tenant: "default", Name: "orders", Service: ref.Service, Source: model.Principal{ID: id}, L7: &model.HTTPMatch{Method: "POST", Path: healthpb.Health_Check_FullMethodName}}); err != nil {
		t.Fatal(err)
	}
	waitForPortProtocol(t, client, server, ctx, "grpc")
	var gs *grpc.Server
	var lis *Listener
	var err error
	if safe {
		gs, lis, err = server.NewGRPCServer(ctx, ref)
	} else {
		lis, err = server.GRPCListen(ctx, ref)
		unary, stream := server.GRPCAuthorizer(ref)
		gs = grpc.NewServer(grpc.Creds(server.GRPCServerCredentials()), grpc.UnaryInterceptor(unary), grpc.StreamInterceptor(stream))
	}
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	var calls atomic.Int32
	hserver := health.NewServer()
	healthpb.RegisterHealthServer(gs, inspectingHealthServer{HealthServer: hserver, inspect: func(ctx context.Context) {
		if peer, ok := PeerFromContext(ctx); !ok || peer != id {
			t.Errorf("unverified gRPC peer %s %v", peer, ok)
		}
		calls.Add(1)
	}})
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()
	waitUntil(t, ctx, func() bool { return client.Status().Dialable[ref] == 1 })
	conn, err := grpc.NewClient("passthrough:///payments", client.GRPCDialOptions(ref)...)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	h := healthpb.NewHealthClient(conn)
	if _, err := h.Check(ctx, &healthpb.HealthCheckRequest{}); err != nil {
		t.Fatal(err)
	}
	watch, err := h.Watch(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = watch.Recv(); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("denied stream=%v", err)
	}
	// Revoke just Check, preserving the established transport for Watch.
	if err := c.PutAuthorizationPolicy(ctx, model.AuthorizationPolicy{Tenant: "default", Name: "orders", Service: ref.Service, Source: model.Principal{ID: id}, L7: &model.HTTPMatch{Methods: []string{"POST"}, PathPrefix: healthpb.Health_Watch_FullMethodName}}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, ctx, func() bool {
		in := dataplane.Inbound(server.runtime.CurrentPlan(), ref)
		return in != nil && len(in.Allow) == 1 && in.Allow[0].L7.PathPrefix != ""
	})
	if _, err = h.Check(ctx, &healthpb.HealthCheckRequest{}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("method bypass: %v", err)
	}
	watch, err = h.Watch(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = watch.Recv(); err != nil {
		t.Fatal(err)
	}
	// A stream established while authorized must recheck before its next send.
	if err := c.PutAuthorizationPolicy(ctx, model.AuthorizationPolicy{Tenant: "default", Name: "orders", Service: ref.Service, Source: model.Principal{ID: id}, L7: &model.HTTPMatch{Method: "POST", Path: healthpb.Health_Check_FullMethodName}}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, ctx, func() bool {
		in := dataplane.Inbound(server.runtime.CurrentPlan(), ref)
		return in != nil && len(in.Allow) == 1 && in.Allow[0].L7.Path == healthpb.Health_Check_FullMethodName
	})
	hserver.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
	// grpc/health translates a failed Send into Canceled. Both codes close
	// the stream without delivering the forbidden message.
	if _, err = watch.Recv(); status.Code(err) != codes.PermissionDenied && status.Code(err) != codes.Canceled {
		t.Fatalf("revoked stream: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("denied unary reached handler %d times", calls.Load())
	}
	if _, _, err := server.GRPCServerCredentials().ServerHandshake(nil); err == nil {
		t.Fatal("accepted a connection without mesh TLS")
	}
}

func TestH2CReusesConnectionAndServingKeepsGeneration(t *testing.T) {
	client, server, c, ctx := startNodePair(t, false)
	ref := ServiceRef{Service: "payments", Port: "api"}
	hc := client.HTTPClient(ref, WithHTTPVersion(HTTP2))
	defer hc.CloseIdleConnections()
	if err := c.PutService(ctx, model.Service{Tenant: "default", Name: ref.Service, Ports: []model.ServicePort{{Name: ref.Port, Protocol: "grpc"}}}); err != nil {
		t.Fatal(err)
	}
	waitForPortProtocol(t, client, server, ctx, "grpc")
	var calls atomic.Int32
	lis, err := server.ServeHTTP(ctx, ref, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Errorf("protocol=%s", r.Proto)
		}
		if _, ok := PeerFromContext(r.Context()); !ok {
			t.Error("missing HTTP/2 peer")
		}
		calls.Add(1)
		_, _ = io.WriteString(w, "paid")
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	generation := lis.generation
	waitUntil(t, ctx, func() bool { return client.Status().Dialable[ref] == 1 })
	if err := client.WaitService(ctx, ref); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		r, err := hc.Get("http://payments/pay")
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
	}
	connections := client.runtime.ActiveConnections()
	if calls.Load() != 5 || connections != 1 {
		t.Fatalf("calls=%d connections=%d", calls.Load(), connections)
	}
	if err := lis.SetServing(false); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, ctx, func() bool { return client.Status().Dialable[ref] == 0 })
	if lis.generation != generation {
		t.Fatal("readiness changed generation")
	}
	// Existing HTTP/2 transport survives readiness changes.
	r, err := hc.Get("http://payments/pay")
	if err != nil {
		t.Fatal(err)
	}
	_ = r.Body.Close()
	if err := lis.SetServing(true); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, ctx, func() bool { return client.Status().Dialable[ref] == 1 })
	if lis.generation != generation {
		t.Fatal("serving restored with another generation")
	}
}

type blockedReceive struct {
	grpc.ServerStream
	entered, release chan struct{}
}

func (s blockedReceive) RecvMsg(any) error { close(s.entered); <-s.release; return nil }
func TestGRPCRevocationWhileReceiveBlocked(t *testing.T) {
	var revoked atomic.Bool
	underlying := blockedReceive{entered: make(chan struct{}), release: make(chan struct{})}
	stream := authorizedStream{ServerStream: underlying, check: func() error {
		if revoked.Load() {
			return status.Error(codes.PermissionDenied, "revoked")
		}
		return nil
	}}
	done := make(chan error, 1)
	go func() { done <- stream.RecvMsg(new(int)) }()
	<-underlying.entered
	revoked.Store(true)
	close(underlying.release)
	select {
	case err := <-done:
		if status.Code(err) != codes.PermissionDenied {
			t.Fatalf("message crossed revocation boundary: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("receive did not exit")
	}
}
