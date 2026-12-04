package dataplane

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/internal/node/breaker"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestDialFallsBackWhenHealthyPeersCircuitOpen(t *testing.T) {
	clientIdentity, serverIdentity, _ := lifecycleIdentities(t)
	clientID := spiffeid.RequireFromString(clientIdentity.svid.ID.String())
	serverID := spiffeid.RequireFromString(serverIdentity.svid.ID.String())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Start server B (draining / terminating but still healthy and accepting).
	clientPlan, serverPlan := runtimePlans(clientID, serverID)
	serverRuntime := New(testX509Source(serverIdentity), time.Second)
	installPlan(t, serverRuntime, serverPlan)
	defer serverRuntime.Shutdown(context.Background())

	lisB, err := serverRuntime.Listen(ctx, model.ServiceRef{Service: "payments", Port: "api"}, "127.0.0.1:0", false)
	if err != nil {
		t.Fatal(err)
	}
	defer lisB.Close()
	go func() {
		for {
			c, err := lisB.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				_, _ = io.Copy(c, c)
			}()
		}
	}()

	epA := model.Endpoint{
		Tenant: "default", Service: "payments", Port: "api", Owner: serverID,
		InstanceID: "ep-a", Generation: 1,
		Address:        netip.MustParseAddrPort("127.0.0.1:1"),
		Ready:          true,
		Serving:        true,
		Terminating:    false,
		LeaseExpiresAt: time.Now().Add(time.Minute),
	}
	epB := model.Endpoint{
		Tenant: "default", Service: "payments", Port: "api", Owner: serverID,
		InstanceID: "ep-b", Generation: 1,
		Address:        netip.MustParseAddrPort(lisB.Addr().String()),
		Ready:          false,
		Serving:        true,
		Terminating:    true,
		LeaseExpiresAt: time.Now().Add(time.Minute),
	}
	clientPlan.Outbound = []model.OutboundService{{
		Service:   "payments",
		Port:      serverPlan.Inbound[0].Port,
		Owners:    []spiffeid.ID{serverID},
		Endpoints: []model.Endpoint{epA, epB},
	}}

	clientRuntime := New(testX509Source(clientIdentity), time.Second)
	installPlan(t, clientRuntime, clientPlan)
	defer clientRuntime.Shutdown(context.Background())

	// Trip endpoint A's circuit breaker so no non-terminating endpoint can be attempted.
	cbA := clientRuntime.Circuit(epA)
	for cbA.State() != breaker.StateOpen {
		cbA.OnFailure()
	}

	ref := model.ServiceRef{Service: "payments", Port: "api"}
	if counts := clientRuntime.DialableCounts(clientRuntime.CurrentPlan(), time.Now()); counts[ref] != 1 {
		t.Fatalf("DialableCounts = %d, want 1 (terminating fallback B)", counts[ref])
	}

	conn, err := clientRuntime.Dial(ctx, ref)
	if err != nil {
		t.Fatalf("Dial with A circuit-open and B terminating failed: %v", err)
	}
	defer conn.Close()
	assertEcho(t, conn)
}

func TestAdmitRejectsTerminatingFallbackAfterHealthyPeerPublishes(t *testing.T) {
	clientID := spiffeid.RequireFromString("spiffe://test/client")
	serverID := spiffeid.RequireFromString("spiffe://test/server")
	clientPlan, _ := runtimePlans(clientID, serverID)

	epHealthy := model.Endpoint{
		Tenant: "default", Service: "payments", Port: "api", Owner: serverID,
		InstanceID: "ep-healthy", Generation: 1,
		Address:        netip.MustParseAddrPort("127.0.0.1:9001"),
		Ready:          true,
		Serving:        true,
		Terminating:    false,
		LeaseExpiresAt: time.Now().Add(time.Minute),
	}
	epTerminating := model.Endpoint{
		Tenant: "default", Service: "payments", Port: "api", Owner: serverID,
		InstanceID: "ep-draining", Generation: 1,
		Address:        netip.MustParseAddrPort("127.0.0.1:9002"),
		Ready:          false,
		Serving:        true,
		Terminating:    true,
		LeaseExpiresAt: time.Now().Add(time.Minute),
	}
	clientPlan.Outbound = []model.OutboundService{{
		Service:   "payments",
		Port:      model.ServicePort{Name: "api", Number: 8080, Protocol: "tcp"},
		Owners:    []spiffeid.ID{serverID},
		Endpoints: []model.Endpoint{epHealthy, epTerminating},
	}}

	r := New(nil, time.Second)
	r.plan.Store(&clientPlan, &clientPlan)

	p1, p2 := net.Pipe()
	defer p1.Close()
	defer p2.Close()

	ref := model.ServiceRef{Service: "payments", Port: "api"}
	c := &Conn{
		conn: p1, runtime: r, ref: ref, peer: serverID,
		outbound: true, endpoint: epTerminating, ready: true,
	}
	if err := r.admit(c); err != model.ErrDenied {
		t.Fatalf("admit(terminating while healthy peer exists) = %v, want ErrDenied", err)
	}
}

func BenchmarkAdmit512Endpoints(b *testing.B) {
	clientID := spiffeid.RequireFromString("spiffe://test/client")
	serverID := spiffeid.RequireFromString("spiffe://test/server")
	clientPlan, _ := runtimePlans(clientID, serverID)
	eps := make([]model.Endpoint, 512)
	for i := range eps {
		eps[i] = model.Endpoint{
			Tenant: "default", Service: "payments", Port: "api", Owner: serverID,
			InstanceID:     fmt.Sprintf("ep-%03d", i),
			Generation:     1,
			Address:        netip.MustParseAddrPort(fmt.Sprintf("127.0.0.1:%d", 10000+i)),
			Ready:          true,
			Serving:        true,
			LeaseExpiresAt: time.Now().Add(time.Hour),
		}
	}
	clientPlan.Outbound = []model.OutboundService{{
		Service:   "payments",
		Port:      model.ServicePort{Name: "api", Number: 8080, Protocol: "tcp"},
		Owners:    []spiffeid.ID{serverID},
		Endpoints: eps,
	}}
	r := New(nil, time.Second)
	r.plan.Store(&clientPlan, &clientPlan)

	target := eps[511]
	ref := model.ServiceRef{Service: "payments", Port: "api"}
	p1, p2 := net.Pipe()
	defer p1.Close()
	defer p2.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		c := &Conn{conn: p1, runtime: r, ref: ref, peer: serverID, outbound: true, endpoint: target, ready: true}
		if err := r.admit(c); err != nil {
			b.Fatal(err)
		}
		r.mu.Lock()
		delete(r.active, c)
		delete(r.connections, keyOf(target))
		if len(r.active) == 0 {
			close(r.zero)
		}
		r.mu.Unlock()
	}
}
