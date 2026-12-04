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

	"github.com/fastabc/fastmesh/controller"
	"github.com/fastabc/fastmesh/controller/discovery"
	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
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

type contextSensitiveSource struct {
	svid     spiffe.SVID
	mu       sync.Mutex
	calls    int
	canceled int
}

func (s *contextSensitiveSource) GetSVID(ctx context.Context) (spiffe.SVID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if err := ctx.Err(); err != nil {
		s.canceled++
		return spiffe.SVID{}, err
	}
	return s.svid, nil
}

func (s *contextSensitiveSource) counts() (calls, canceled int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls, s.canceled
}

func TestNodeCloseKeepsIdentityContextAliveDuringDrain(t *testing.T) {
	issue, _ := lifecycleIssuer(t)
	clientIdentity, serverIdentity, controllerIdentity := issue("orders", 2), issue("payments", 3), issue("controller", 4)
	serverSource := &contextSensitiveSource{svid: serverIdentity.svid}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	backing := memory.New()
	ctrl, err := controller.New(
		controller.Config{
			ID:                "drain-identity",
			Objects:           backing,
			Leases:            backing,
			Identity:          controllerIdentity,
			TrustDomain:       "test",
			EndpointTTL:       3 * time.Second,
			PlanValidity:      5 * time.Second,
			ReconcileInterval: 10 * time.Millisecond,
		},
		controller.WithDiscovery(discovery.Config{HeartbeatInterval: 50 * time.Millisecond}),
	)
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cctx, stopCtrl := context.WithCancel(ctx)
	ctrlDone := make(chan error, 1)
	go func() { ctrlDone <- ctrl.Serve(cctx, lis) }()
	t.Cleanup(func() {
		stopCtrl()
		if err := <-ctrlDone; err != nil {
			t.Error(err)
		}
	})
	waitUntil(t, ctx, ctrl.Active)

	clientID := spiffeid.RequireFromString(clientIdentity.svid.ID.String())
	serverID := spiffeid.RequireFromString(serverIdentity.svid.ID.String())
	// payments/api (HTTP): hosted by server, called by client.
	if err := ctrl.PutService(ctx, model.Service{
		Tenant: "default",
		Name:   "payments",
		Ports:  []model.ServicePort{{Name: "api", Number: 8443, Protocol: model.ProtocolHTTP}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := ctrl.PutBindPolicy(ctx, model.BindPolicy{
		Tenant:    "default",
		Name:      "payments",
		Service:   "payments",
		Principal: model.Principal{ID: serverID},
	}); err != nil {
		t.Fatal(err)
	}
	if err := ctrl.PutAuthorizationPolicy(ctx, model.AuthorizationPolicy{
		Tenant:  "default",
		Name:    "orders-to-payments",
		Service: "payments",
		Source:  model.Principal{ID: clientID},
	}); err != nil {
		t.Fatal(err)
	}
	// ledger/api (TCP): hosted by client, dialed by server during drain to prove
	// fresh mTLS handshakes using server's context-sensitive source still succeed.
	if err := ctrl.PutService(ctx, model.Service{
		Tenant: "default",
		Name:   "ledger",
		Ports:  []model.ServicePort{{Name: "api", Number: 8444, Protocol: model.ProtocolTCP}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := ctrl.PutBindPolicy(ctx, model.BindPolicy{
		Tenant:    "default",
		Name:      "ledger",
		Service:   "ledger",
		Principal: model.Principal{ID: clientID},
	}); err != nil {
		t.Fatal(err)
	}
	if err := ctrl.PutAuthorizationPolicy(ctx, model.AuthorizationPolicy{
		Tenant:  "default",
		Name:    "payments-to-ledger",
		Service: "ledger",
		Source:  model.Principal{ID: serverID},
	}); err != nil {
		t.Fatal(err)
	}

	startNode := func(id spiffe.Source) *Node {
		t.Helper()
		tok, err := ctrl.CreateRegistrationToken(ctx, controller.RegistrationTokenRequest{Tenant: "default"})
		if err != nil {
			t.Fatal(err)
		}
		n, err := New(Config{
			Identity:             id,
			ControllerAddrs:      []string{lis.Addr().String()},
			AllowedControllerIDs: []string{controllerIdentity.svid.ID.String()},
			TrustDomain:          "test",
			Tenant:               "default",
			RegistrationToken:    tok.Raw,
			StateDir:             t.TempDir(),
			ConnectTimeout:       time.Second,
			DrainTimeout:         3 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Start(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Close() })
		return n
	}

	client := startNode(clientIdentity)
	server := startNode(serverSource)

	paymentsRef := ServiceRef{Service: "payments", Port: "api"}
	ledgerRef := ServiceRef{Service: "ledger", Port: "api"}

	ledgerLis, err := client.Listen(ctx, ledgerRef)
	if err != nil {
		t.Fatal(err)
	}
	defer ledgerLis.Close()
	go serveEcho(ledgerLis)

	inHandler := make(chan struct{})
	draining := make(chan struct{})
	drainHandshakeErr := make(chan error, 1)
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(draining) }) })

	_, err = server.ServeHTTP(ctx, paymentsRef, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(inHandler)
		<-draining
		// During drain, baseCtx must remain active so SVID retrieval and real
		// mTLS handshakes succeed with a context-sensitive SPIRE-like source.
		if _, err := server.x509Source.GetX509SVID(); err != nil {
			drainHandshakeErr <- err
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		conn, err := server.Dial(ctx, ledgerRef)
		if err != nil {
			drainHandshakeErr <- err
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = conn.SetDeadline(time.Now().Add(time.Second))
		if _, err := conn.Write([]byte("z")); err != nil {
			_ = conn.Close()
			drainHandshakeErr <- err
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		var b [1]byte
		if _, err := io.ReadFull(conn, b[:]); err != nil || b[0] != 'z' {
			_ = conn.Close()
			if err == nil {
				err = io.ErrUnexpectedEOF
			}
			drainHandshakeErr <- err
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = conn.Close()
		drainHandshakeErr <- nil
		_, _ = io.WriteString(w, "drained")
	}))
	if err != nil {
		t.Fatal(err)
	}

	waitUntil(t, ctx, func() bool {
		p := client.runtime.CurrentPlan()
		if p == nil {
			return false
		}
		for _, out := range p.Outbound {
			if out.Service == paymentsRef.Service && len(out.Endpoints) == 1 {
				return true
			}
		}
		return false
	})
	waitUntil(t, ctx, func() bool {
		p := server.runtime.CurrentPlan()
		if p == nil {
			return false
		}
		for _, out := range p.Outbound {
			if out.Service == ledgerRef.Service && len(out.Endpoints) == 1 {
				return true
			}
		}
		return false
	})

	httpClient := client.HTTPClient(paymentsRef)
	defer httpClient.CloseIdleConnections()
	respErr := make(chan error, 1)
	go func() {
		resp, err := httpClient.Get("https://payments/pay")
		if err == nil {
			body, readErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if readErr != nil {
				err = readErr
			} else if resp.StatusCode != http.StatusOK || string(body) != "drained" {
				err = io.ErrUnexpectedEOF
			}
		}
		respErr <- err
	}()

	select {
	case <-inHandler:
	case <-ctx.Done():
		t.Fatal("request did not reach server handler")
	}

	closeErr := make(chan error, 1)
	go func() { closeErr <- server.Close() }()

	// Wait until client observes Terminating=true, confirming server.Close is
	// actively in the bindings drain phase.
	waitUntil(t, ctx, func() bool {
		select {
		case err := <-closeErr:
			t.Fatalf("Node.Close returned before in-flight request drained: %v", err)
		default:
		}
		p := client.runtime.CurrentPlan()
		if p == nil {
			return false
		}
		for _, out := range p.Outbound {
			if out.Service == paymentsRef.Service && len(out.Endpoints) == 1 && out.Endpoints[0].Terminating {
				return true
			}
		}
		return false
	})

	// Snapshot counts once control stream has stopped and drain is active.
	callsBeforeDrain, canceledBeforeDrain := serverSource.counts()

	// Release handler to execute SVID retrieval and real mTLS dial during drain.
	releaseOnce.Do(func() { close(draining) })

	select {
	case err := <-drainHandshakeErr:
		if err != nil {
			t.Fatalf("handshake/SVID retrieval failed during Node.Close drain: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	select {
	case err := <-respErr:
		if err != nil {
			t.Fatalf("in-flight HTTP request failed during drain: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	select {
	case err := <-closeErr:
		if err != nil {
			t.Fatalf("Node.Close: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	// Verify DeregisterEndpoint completed cleanly as well.
	waitUntil(t, ctx, func() bool {
		p := client.runtime.CurrentPlan()
		if p == nil {
			return false
		}
		for _, out := range p.Outbound {
			if out.Service == paymentsRef.Service && len(out.Endpoints) == 0 {
				return true
			}
		}
		return false
	})

	callsAfterClose, canceledAfterClose := serverSource.counts()
	if callsAfterClose <= callsBeforeDrain || canceledAfterClose != canceledBeforeDrain {
		t.Fatalf("drain source calls=%d->%d canceled=%d->%d, want calls to increase with zero new cancellations",
			callsBeforeDrain, callsAfterClose, canceledBeforeDrain, canceledAfterClose)
	}

	// After Node.Close finishes, deferred baseCancel must have canceled the
	// identity context so subsequent SVID retrieval fails with context.Canceled.
	if _, err := server.x509Source.GetX509SVID(); !errors.Is(err, context.Canceled) {
		t.Fatalf("post-Close GetX509SVID err=%v, want context.Canceled", err)
	}
	if _, canceledAfterPostClose := serverSource.counts(); canceledAfterPostClose != canceledAfterClose+1 {
		t.Fatalf("post-Close canceled count=%d, want %d", canceledAfterPostClose, canceledAfterClose+1)
	}
}
