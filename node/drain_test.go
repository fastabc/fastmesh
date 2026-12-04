package node

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/model"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health/grpc_health_v1"
)

func TestNodeCloseDrainsHTTPAndStopsSelectingTerminatingInstance(t *testing.T) {
	client, server, _, ctx := startNodePair(t, false)
	ref := ServiceRef{Service: "payments", Port: "api"}
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	_, err := server.ServeHTTP(ctx, ref, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		_, _ = io.WriteString(w, "drained")
	}))
	if err != nil {
		t.Fatal(err)
	}
	for {
		p := client.runtime.CurrentPlan()
		if len(p.Outbound) == 1 && len(p.Outbound[0].Endpoints) == 1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	httpClient := client.HTTPClient(ref)
	defer httpClient.CloseIdleConnections()
	response := make(chan error, 1)
	go func() {
		r, err := httpClient.Get("https://payments/pay")
		if err == nil {
			var data []byte
			data, err = io.ReadAll(r.Body)
			_ = r.Body.Close()
			if err == nil && string(data) != "drained" {
				err = io.ErrUnexpectedEOF
			}
		}
		response <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	closed := make(chan error, 1)
	closeStart := time.Now()
	go func() { closed <- server.Close() }()
	// Wait for the signed terminating publication while the handler is blocked.
	for {
		p := client.runtime.CurrentPlan()
		if len(p.Outbound) == 1 && len(p.Outbound[0].Endpoints) == 1 && p.Outbound[0].Endpoints[0].Terminating {
			break
		}
		select {
		case err := <-closed:
			t.Fatalf("Close returned before request drained: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	if conn, err := client.Dial(ctx, ref); err == nil {
		_ = conn.Close()
		t.Fatal("new connection selected terminating instance")
	}
	once.Do(func() { close(release) })
	select {
	case err := <-response:
		if err != nil {
			t.Fatal(err)
		}
		if time.Since(closeStart) >= server.cfg.DrainTimeout {
			t.Fatal("request completed beyond DrainTimeout")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestExistingEnrollmentPreservesNodeID(t *testing.T) {
	client, server, _, ctx := startNodePair(t, true)
	ref := ServiceRef{Service: "payments", Port: "api"}
	_, err := server.ServeHTTP(ctx, ref, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "v1") }))
	if err != nil {
		t.Fatal(err)
	}
	httpClient := client.HTTPClient(ref)
	defer httpClient.CloseIdleConnections()
	for {
		r, err := httpClient.Get("https://payments/")
		if err == nil {
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	persisted, err := client.state.LoadNodeID()
	if err != nil || persisted != client.nodeID {
		t.Fatalf("persistent node ID changed: %s %v", persisted, err)
	}

}

func TestNodeBindRevocationClosesRealConnectionWithinOneSecond(t *testing.T) {
	client, server, controller, ctx := startNodePair(t, false)
	ref := ServiceRef{Service: "payments", Port: "api"}
	lis, err := server.Listen(ctx, ref)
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
	var conn net.Conn
	for {
		conn, err = client.Dial(ctx, ref)
		if err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	if _, err := conn.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err := io.ReadFull(conn, b[:]); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := controller.DeleteBindPolicy(ctx, "default", "payments"); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(start.Add(time.Second))
	if _, err := conn.Read(b[:]); err == nil || time.Since(start) >= time.Second {
		t.Fatalf("revocation close latency=%v err=%v", time.Since(start), err)
	}
}

func TestNodeCloseForcesHTTPConnectionClosedAtDrainTimeout(t *testing.T) {
	client, server, _, ctx := startNodePair(t, false)
	server.cfg.DrainTimeout = 100 * time.Millisecond
	ref := ServiceRef{Service: "payments", Port: "api"}
	started, release, handled := make(chan struct{}), make(chan struct{}), make(chan struct{})
	t.Cleanup(func() {
		close(release)
		select {
		case <-handled:
		case <-time.After(time.Second):
		}
	})
	_, err := server.ServeHTTP(ctx, ref, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		defer close(handled)
		close(started)
		<-release
		_, _ = io.WriteString(w, "late")
	}))
	if err != nil {
		t.Fatal(err)
	}
	for len(client.runtime.CurrentPlan().Outbound[0].Endpoints) == 0 {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	httpClient := client.HTTPClient(ref)
	defer httpClient.CloseIdleConnections()
	response := make(chan error, 1)
	go func() {
		r, err := httpClient.Get("https://payments/pay")
		if err == nil {
			_ = r.Body.Close()
		}
		response <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	start := time.Now()
	if err := server.Close(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close=%v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("Close exceeded drain budget")
	}
	select {
	case err := <-response:
		if err == nil {
			t.Fatal("connection survived drain timeout")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out HTTP connection stayed open")
	}
}

func TestEnrollmentRejectsForeignPersistentNodeID(t *testing.T) {
	client, server, _, _ := startNodePair(t, true)
	cfg := server.cfg
	cfg.StateDir = t.TempDir()
	n, err := newPlanTestNode(t, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.state.SaveNodeID(client.nodeID); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer stop()
	if err := n.Start(ctx); err == nil {
		t.Fatal("foreign enrollment accepted")
	}
	if n.runtime.CurrentPlan() != nil {
		t.Fatal("identity rejection published a plan")
	}
}

type blockingHealthServer struct {
	grpc_health_v1.UnimplementedHealthServer
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *blockingHealthServer) Check(_ context.Context, _ *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	s.once.Do(func() { close(s.started) })
	<-s.release
	return &grpc_health_v1.HealthCheckResponse{Status: grpc_health_v1.HealthCheckResponse_SERVING}, nil
}

func TestServeGRPCDrainsInFlightRPCOnNodeClose(t *testing.T) {
	client, server, ctrl, ctx := startNodePair(t, false)
	if err := ctrl.PutService(ctx, model.Service{
		Tenant: "default",
		Name:   "payments",
		Ports:  []model.ServicePort{{Name: "api", Number: 8080, Protocol: model.ProtocolGRPC}},
	}); err != nil {
		t.Fatal(err)
	}
	ref := ServiceRef{Service: "payments", Port: "api"}
	// Wait for gRPC protocol plan to arrive on both nodes.
	for {
		p := server.runtime.CurrentPlan()
		if p != nil && len(p.Inbound) == 1 && p.Inbound[0].Port.Protocol == model.ProtocolGRPC {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}

	healthSrv := &blockingHealthServer{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(healthSrv.release) }) })

	_, _, err := server.ServeGRPC(ctx, ref, func(gs *grpc.Server) {
		grpc_health_v1.RegisterHealthServer(gs, healthSrv)
	})
	if err != nil {
		t.Fatalf("ServeGRPC: %v", err)
	}

	for {
		p := client.runtime.CurrentPlan()
		if len(p.Outbound) == 1 && p.Outbound[0].Port.Protocol == model.ProtocolGRPC && len(p.Outbound[0].Endpoints) == 1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}

	conn, err := grpc.NewClient("passthrough:///payments", client.GRPCDialOptions(ref)...)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer conn.Close()

	rpcErrCh := make(chan error, 1)
	go func() {
		resp, err := grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
		if err == nil && resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
			err = io.ErrUnexpectedEOF
		}
		rpcErrCh <- err
	}()

	select {
	case <-healthSrv.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	closeErrCh := make(chan error, 1)
	go func() { closeErrCh <- server.Close() }()

	// Give GracefulStop a moment to begin; Close must not return while the RPC is in flight.
	select {
	case err := <-closeErrCh:
		t.Fatalf("Node.Close returned before in-flight gRPC RPC drained: %v", err)
	case <-time.After(80 * time.Millisecond):
	}

	releaseOnce.Do(func() { close(healthSrv.release) })

	select {
	case err := <-rpcErrCh:
		if err != nil {
			t.Fatalf("in-flight gRPC RPC failed during drain: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	select {
	case err := <-closeErrCh:
		if err != nil {
			t.Fatalf("Node.Close: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestListenerCloseUsesDrainTimeoutNotConnectTimeout(t *testing.T) {
	client, server, _, ctx := startNodePair(t, false)
	// ConnectTimeout is shorter than the in-flight handler duration; DrainTimeout is comfortably longer.
	server.cfg.ConnectTimeout = 80 * time.Millisecond
	server.cfg.DrainTimeout = 2 * time.Second

	ref := ServiceRef{Service: "payments", Port: "api"}
	started, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })

	lis, err := server.ServeHTTP(ctx, ref, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(started)
		<-release
		_, _ = io.WriteString(w, "ok-drain")
	}))
	if err != nil {
		t.Fatal(err)
	}

	for {
		p := client.runtime.CurrentPlan()
		if len(p.Outbound) == 1 && len(p.Outbound[0].Endpoints) == 1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}

	httpClient := client.HTTPClient(ref)
	defer httpClient.CloseIdleConnections()

	reqErrCh := make(chan error, 1)
	go func() {
		resp, err := httpClient.Get("https://payments/slow")
		if err == nil {
			body, readErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if readErr != nil {
				err = readErr
			} else if string(body) != "ok-drain" {
				err = io.ErrUnexpectedEOF
			}
		}
		reqErrCh <- err
	}()

	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	closeErrCh := make(chan error, 1)
	go func() { closeErrCh <- lis.Close() }()

	// Wait longer than ConnectTimeout (80ms) before releasing the handler.
	time.Sleep(180 * time.Millisecond)
	releaseOnce.Do(func() { close(release) })

	select {
	case err := <-reqErrCh:
		if err != nil {
			t.Fatalf("HTTP request interrupted before DrainTimeout: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	select {
	case err := <-closeErrCh:
		if err != nil {
			t.Fatalf("Listener.Close: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	// Endpoint should also be deregistered promptly using the fresh ConnectTimeout budget.
	for {
		p := client.runtime.CurrentPlan()
		if len(p.Outbound) == 1 && len(p.Outbound[0].Endpoints) == 0 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("endpoint was not deregistered after Listener.Close")
		case <-time.After(10 * time.Millisecond):
		}
	}
}
