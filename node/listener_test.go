package node

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	endpointv1 "github.com/fastabc/fastmesh/api/endpoint/v1"
	"github.com/fastabc/fastmesh/internal/node/dataplane"
	"github.com/fastabc/fastmesh/test/fixture"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestGenerationOnlyPlanPreservesConnectionAndBreaker(t *testing.T) {
	client, _, lis, p := runtimeNodePair(t, time.Second, false)
	go serveEcho(lis)
	c, err := client.Dial(context.Background(), ServiceRef{Service: "payments", Port: "api"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	assertEcho(t, c)
	before := client.runtime.Circuit(p.Outbound[0].Endpoints[0])
	p.Outbound[0].Endpoints[0].Generation++
	installPlan(t, client.runtime, p)
	assertEcho(t, c)
	if client.runtime.Circuit(p.Outbound[0].Endpoints[0]) != before {
		t.Fatal("generation discarded breaker")
	}
}

func TestSlowClientHelloDoesNotBlockAccept(t *testing.T) {
	timeout := time.Second
	client, _, lis, _ := runtimeNodePair(t, timeout, false)
	go serveEcho(lis)
	for range 100 {
		c, err := net.Dial("tcp", lis.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	start := time.Now()
	c, err := client.Dial(ctx, ServiceRef{Service: "payments", Port: "api"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	assertEcho(t, c)
	if time.Since(start) >= timeout {
		t.Fatal("legal client exceeded ConnectTimeout")
	}
}

func TestTransientRenewalsKeepGenerationAndConnection(t *testing.T) {
	for _, code := range []codes.Code{codes.Unavailable, codes.Aborted} {
		t.Run(code.String(), func(t *testing.T) {
			client, server, lis, p := runtimeNodePair(t, time.Second, false)
			go serveEcho(lis)
			c, err := client.Dial(context.Background(), ServiceRef{Service: "payments", Port: "api"})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			fake := &fakeEndpointServer{failure: code, done: make(chan struct{})}
			buf := bufconn.Listen(1024 * 1024)
			gs := grpc.NewServer()
			endpointv1.RegisterEndpointRegistryServer(gs, fake)
			go func() { _ = gs.Serve(buf) }()
			defer gs.Stop()
			cc, err := grpc.NewClient("passthrough:///endpoints", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return buf.Dial() }))
			if err != nil {
				t.Fatal(err)
			}
			defer cc.Close()
			server.conns = []*grpc.ClientConn{cc}
			server.state = fixture.OpenState(t, t.TempDir())
			server.nodeID = "server"
			b := &Listener{listener: lis, node: server, instance: "one", generation: 1, done: make(chan struct{})}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			go b.renew(ctx, &endpointv1.EndpointLease{ExpiresAt: timestamppb.New(time.Now().Add(2 * time.Second))})
			select {
			case <-fake.done:
			case <-time.After(3 * time.Second):
				t.Fatal("three failures not retried with same lease")
			}
			cancel()
			<-b.done
			fake.mu.Lock()
			defer fake.mu.Unlock()
			if fake.registrations != 0 || b.generation != 1 {
				t.Fatalf("registers=%d generation=%d", fake.registrations, b.generation)
			}
			for _, generation := range fake.generations {
				if generation != 1 {
					t.Fatalf("renewed generation=%d", generation)
				}
			}
			// Each eventual signed renewal keeps the established outbound session usable.
			p.Outbound[0].Endpoints[0].Generation = b.generation
			installPlan(t, client.runtime, p)
			assertEcho(t, c)
		})
	}
}

func TestPeerFromOrdinaryContextIsAbsent(t *testing.T) {
	if _, ok := PeerFromContext(context.Background()); ok {
		t.Fatal("unverified context has peer")
	}
	if _, ok := PeerID(nil); ok {
		t.Fatal("unverified connection has peer")
	}
}

func TestLostLeaseReservesNewGeneration(t *testing.T) {
	for _, test := range []struct {
		name string
		code codes.Code
		ttl  time.Duration
	}{
		{"failed-precondition", codes.FailedPrecondition, 2 * time.Second},
		{"local-expiry", codes.Unavailable, 80 * time.Millisecond},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, server, lis, _ := runtimeNodePair(t, time.Second, false)
			fake := &fakeEndpointServer{failure: test.code, done: make(chan struct{})}
			buf := bufconn.Listen(1024 * 1024)
			gs := grpc.NewServer()
			endpointv1.RegisterEndpointRegistryServer(gs, fake)
			go func() { _ = gs.Serve(buf) }()
			defer gs.Stop()
			cc, err := grpc.NewClient("passthrough:///endpoints", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return buf.Dial() }))
			if err != nil {
				t.Fatal(err)
			}
			defer cc.Close()
			server.conns = []*grpc.ClientConn{cc}
			server.state = fixture.OpenState(t, t.TempDir())
			server.nodeID = "server"
			generation, err := server.state.NextMeshGeneration()
			if err != nil {
				t.Fatal(err)
			}
			b := &Listener{listener: lis, node: server, instance: "one", generation: generation, done: make(chan struct{})}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			go b.renew(ctx, &endpointv1.EndpointLease{ExpiresAt: timestamppb.New(time.Now().Add(test.ttl))})
			select {
			case <-fake.done:
			case <-time.After(2 * time.Second):
				t.Fatal("lost lease not registered")
			}
			cancel()
			<-b.done
			fake.mu.Lock()
			defer fake.mu.Unlock()
			if fake.registrations != 1 || b.generation <= generation {
				t.Fatalf("registers=%d generation=%d", fake.registrations, b.generation)
			}
		})
	}
}

func TestListenerClosesPendingHandshakesAndEnforcesLimit(t *testing.T) {
	_, server, lis, _ := runtimeNodePair(t, 5*time.Second, false)
	accepted := make(chan error, 1)
	go func() { _, err := lis.Accept(); accepted <- err }()
	for range dataplane.MaxPendingHandshakes + 20 {
		c, err := net.Dial("tcp", lis.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
	}
	deadline := time.Now().Add(time.Second)
	for {
		count := lis.PendingCount()
		if count > dataplane.MaxPendingHandshakes {
			t.Fatal("pending handshake limit exceeded")
		}
		if count == dataplane.MaxPendingHandshakes {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("pending handshakes were not accepted")
		}
		time.Sleep(time.Millisecond)
	}
	start := time.Now()
	if err := lis.Close(); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("Close waited for handshake timeout")
	}
	select {
	case err := <-accepted:
		if err == nil {
			t.Fatal("closed listener accepted")
		}
	case <-time.After(time.Second):
		t.Fatal("Accept remained blocked")
	}
	if count := server.runtime.ActiveConnections(); count != 0 {
		t.Fatalf("%d pending connections leaked", count)
	}
}

type recordingEndpointServer struct {
	endpointv1.UnimplementedEndpointRegistryServer
	mu        sync.Mutex
	registers []*endpointv1.RegisterEndpointRequest
	deregs    int
}

func (s *recordingEndpointServer) RegisterEndpoint(_ context.Context, req *endpointv1.RegisterEndpointRequest) (*endpointv1.EndpointLease, error) {
	s.mu.Lock()
	s.registers = append(s.registers, req)
	s.mu.Unlock()
	return &endpointv1.EndpointLease{ExpiresAt: timestamppb.New(time.Now().Add(time.Minute))}, nil
}

func (s *recordingEndpointServer) SetEndpointServing(_ context.Context, _ *endpointv1.EndpointRequest) (*endpointv1.EndpointLease, error) {
	return &endpointv1.EndpointLease{ExpiresAt: timestamppb.New(time.Now().Add(time.Minute))}, nil
}

func (s *recordingEndpointServer) DeregisterEndpoint(_ context.Context, _ *endpointv1.EndpointRequest) (*emptypb.Empty, error) {
	s.mu.Lock()
	s.deregs++
	s.mu.Unlock()
	return &emptypb.Empty{}, nil
}

func TestListenerCloseRespectsNotServing(t *testing.T) {
	_, server, lis, _ := runtimeNodePair(t, time.Second, false)
	rec := &recordingEndpointServer{}
	buf := bufconn.Listen(1024 * 1024)
	gs := grpc.NewServer()
	endpointv1.RegisterEndpointRegistryServer(gs, rec)
	go func() { _ = gs.Serve(buf) }()
	defer gs.Stop()
	cc, err := grpc.NewClient("passthrough:///endpoints", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return buf.Dial() }))
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	server.conns = []*grpc.ClientConn{cc}
	server.state = fixture.OpenState(t, t.TempDir())
	server.nodeID = "server"
	server.ctx = context.Background()
	server.cfg.ConnectTimeout = time.Second
	server.cfg.DrainTimeout = time.Second

	_, cancel := context.WithCancel(context.Background())
	b := &Listener{listener: lis, node: server, instance: "one", generation: 1, serving: true, cancel: cancel, done: make(chan struct{})}
	close(b.done)

	if err := b.SetServing(false); err != nil {
		t.Fatalf("SetServing(false): %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	for _, req := range rec.registers {
		if req.GetServing() {
			t.Fatalf("Close re-registered Serving=true after SetServing(false): %+v", req)
		}
	}
	if rec.deregs == 0 {
		t.Fatal("Close did not deregister endpoint")
	}
}
