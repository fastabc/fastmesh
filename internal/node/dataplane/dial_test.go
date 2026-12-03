package dataplane

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/node/breaker"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestWaitServicePublicationExpiryAndCooldown(t *testing.T) {
	r := New(nil, time.Second)
	ref := model.ServiceRef{Service: "payments", Port: "api"}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- r.WaitService(ctx, ref) }()
	p := &model.Plan{NotAfter: time.Now().Add(time.Minute), Outbound: []model.OutboundService{{Service: ref.Service, Port: model.ServicePort{Name: ref.Port}, Endpoints: []model.Endpoint{{Service: ref.Service, Port: ref.Port, Serving: true, LeaseExpiresAt: time.Now().Add(time.Minute)}}}}}
	e := p.Outbound[0].Endpoints[0]
	circuit := breaker.New(breaker.Config{FailureThreshold: 1, Cooldown: 30 * time.Millisecond})
	circuit.OnFailure()
	r.mu.Lock()
	r.circuits[keyOf(e)] = circuit
	r.mu.Unlock()
	r.plan.Store(p, p)
	if err := r.Reconcile(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	expired := *p
	expired.NotAfter = time.Now().Add(-time.Second)
	r.plan.Store(&expired, &expired)
	short, stop := context.WithTimeout(ctx, 10*time.Millisecond)
	defer stop()
	if err := r.WaitService(short, ref); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expired=%v", err)
	}
	r.plan.Store(nil, nil)
	go func() { done <- r.WaitService(ctx, ref) }()
	if err := r.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, net.ErrClosed) {
		t.Fatalf("closed=%v", err)
	}
}

func TestP2CBalancesActiveConnectionsAndFiltersCandidates(t *testing.T) {
	clientIdentity, serverIdentity, _ := lifecycleIdentities(t)
	clientID, serverID := spiffeid.RequireFromString(clientIdentity.svid.ID.String()), spiffeid.RequireFromString(serverIdentity.svid.ID.String())
	cp, sp := runtimePlans(clientID, serverID)
	client, server := New(testX509Source(clientIdentity), time.Second), New(testX509Source(serverIdentity), time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = client.Shutdown(ctx)
		_ = server.Shutdown(ctx)
	})
	installPlan(t, server, sp)
	ref := model.ServiceRef{Service: "payments", Port: "api"}
	endpoints := make([]model.Endpoint, 2)
	for n := range endpoints {
		lis, err := server.Listen(ctx, ref, "127.0.0.1:0", false)
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			for {
				c, err := lis.Accept()
				if err != nil {
					return
				}
				go func() { _, _ = io.Copy(c, c); _ = c.Close() }()
			}
		}()
		endpoints[n] = model.Endpoint{Tenant: "default", Service: ref.Service, Port: ref.Port, InstanceID: []string{"one", "two"}[n], Owner: serverID, Address: netip.MustParseAddrPort(lis.Addr().String()), Ready: true, Serving: true, Generation: 1, LeaseExpiresAt: time.Now().Add(time.Minute)}
	}
	cp.Outbound = []model.OutboundService{{Service: ref.Service, Port: sp.Inbound[0].Port, Owners: []spiffeid.ID{serverID}, Endpoints: endpoints}}
	installPlan(t, client, cp)
	var connections []net.Conn
	for range 20 {
		c, err := client.Dial(ctx, ref)
		if err != nil {
			t.Fatal(err)
		}
		connections = append(connections, c)
	}
	client.mu.Lock()
	a, b := client.connections[keyOf(endpoints[0])], client.connections[keyOf(endpoints[1])]
	client.mu.Unlock()
	if a != 10 || b != 10 {
		t.Fatalf("P2C load=%d/%d", a, b)
	}
	for _, c := range connections {
		_ = c.Close()
		_ = c.Close()
	}
	client.mu.Lock()
	remaining := len(client.connections)
	client.mu.Unlock()
	if remaining != 0 {
		t.Fatal("closed connections retained in P2C load")
	}
	dialInstance := func(want string) {
		t.Helper()
		c, err := client.Dial(ctx, ref)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		if c.(*Conn).endpoint.InstanceID != want {
			t.Fatalf("selected %s, want %s", c.(*Conn).endpoint.InstanceID, want)
		}
	}
	endpoints[0].Terminating = true
	endpoints[0].Ready = false
	installPlan(t, client, cp)
	for range 10 {
		dialInstance("two")
	}
	// Breaker-open normal targets do not turn a draining instance into fallback.
	client.mu.Lock()
	circuit := client.circuits[keyOf(endpoints[1])]
	client.mu.Unlock()
	for range 5 {
		circuit.OnFailure()
	}
	if c, err := client.Dial(ctx, ref); err == nil {
		_ = c.Close()
		t.Fatal("selected draining fallback while a normal instance exists")
	}
	endpoints[1].Terminating = true
	endpoints[1].Ready = false
	installPlan(t, client, cp)
	dialInstance("one")
	endpoints[0].LeaseExpiresAt = time.Now().Add(-time.Second)
	installPlan(t, client, cp)
	if c, err := client.Dial(ctx, ref); err == nil {
		_ = c.Close()
		t.Fatal("selected expired or breaker-open instance")
	}
}

func TestCanceledDialDoesNotOpenCircuits(t *testing.T) {
	r := New(nil, time.Second)
	ref := model.ServiceRef{Service: "payments", Port: "api"}
	e := model.Endpoint{Service: ref.Service, Port: ref.Port, Address: netip.MustParseAddrPort("127.0.0.1:1"), Serving: true, LeaseExpiresAt: time.Now().Add(time.Minute)}
	p := &model.Plan{NotAfter: time.Now().Add(time.Minute), Outbound: []model.OutboundService{{Service: ref.Service, Port: model.ServicePort{Name: ref.Port}, Endpoints: []model.Endpoint{e}}}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for range 5 {
		if _, err := r.DialPlan(ctx, ref, p); !errors.Is(err, context.Canceled) {
			t.Fatalf("error=%v", err)
		}
	}
	if r.Circuit(e).State() != breaker.StateClosed {
		t.Fatal("canceled requests opened circuit")
	}
}

type blockingRevocationObserver struct {
	Observer
	entered, release chan struct{}
}

func (o *blockingRevocationObserver) ConnRevoked(model.Direction, model.ServiceRef, spiffeid.ID) {
	select {
	case o.entered <- struct{}{}:
	default:
	}
	<-o.release
}

func TestRevocationClosesAllBeforeObserver(t *testing.T) {
	r := New(nil, time.Second)
	var peers []net.Conn
	for range 3 {
		a, b := net.Pipe()
		defer a.Close()
		defer b.Close()
		r.active[&Conn{conn: a, runtime: r, ready: true}] = struct{}{}
		peers = append(peers, b)
	}
	r.zero = make(chan struct{})
	p := &model.Plan{NotAfter: time.Now().Add(time.Minute)}
	r.plan.Store(p, p)
	o := &blockingRevocationObserver{entered: make(chan struct{}, 1), release: make(chan struct{})}
	r.SetObserver(o)
	done := make(chan error, 1)
	go func() { done <- r.Reconcile() }()
	<-o.entered
	defer func() {
		close(o.release)
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	for _, p := range peers {
		_ = p.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		var b [1]byte
		_, err := p.Read(b[:])
		if e, ok := err.(net.Error); ok && e.Timeout() {
			t.Error("revoked connection remains open during callback")
		}
	}
}

func TestDialCancellationDuringHandshakeAndEndpointTimeout(t *testing.T) {
	for _, mode := range []string{"cancel", "parent_timeout", "endpoint_timeout"} {
		t.Run(mode, func(t *testing.T) {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer lis.Close()
			accepted := make(chan net.Conn, 1)
			go func() {
				c, err := lis.Accept()
				if err == nil {
					accepted <- c
				}
			}()
			r := New(nil, 30*time.Millisecond)
			e := model.Endpoint{Service: "payments", Port: "api", Address: netip.MustParseAddrPort(lis.Addr().String()), Serving: true, LeaseExpiresAt: time.Now().Add(time.Minute)}
			circuit := breaker.New(breaker.Config{FailureThreshold: 1, Cooldown: time.Nanosecond})
			if mode != "endpoint_timeout" {
				circuit.OnFailure()
			}
			r.circuits[keyOf(e)] = circuit
			p := &model.Plan{NotAfter: time.Now().Add(time.Minute), Outbound: []model.OutboundService{{Service: e.Service, Port: model.ServicePort{Name: e.Port}, Endpoints: []model.Endpoint{e, e}}}}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if mode == "parent_timeout" {
				var stop context.CancelFunc
				ctx, stop = context.WithTimeout(ctx, 10*time.Millisecond)
				defer stop()
				r.timeout = time.Second
			}
			done := make(chan error, 1)
			go func() { _, err := r.DialPlan(ctx, model.ServiceRef{Service: e.Service, Port: e.Port}, p); done <- err }()
			var conn net.Conn
			select {
			case conn = <-accepted:
				defer conn.Close()
			case <-time.After(time.Second):
				t.Fatal("no attempt")
			}
			if mode == "cancel" {
				cancel()
			}
			err = <-done
			if mode == "endpoint_timeout" {
				if circuit.State() != breaker.StateOpen {
					t.Fatalf("state=%v error=%v", circuit.State(), err)
				}
			} else {
				if !errors.Is(err, ctx.Err()) {
					t.Fatalf("error=%v context=%v", err, ctx.Err())
				}
				if circuit.State() != breaker.StateHalfOpen || !circuit.CanAttempt() {
					t.Fatalf("abandoned probe not released: %v", circuit.State())
				}
			}
		})
	}
}
