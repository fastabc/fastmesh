package dataplane

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"github.com/spiffe/go-spiffe/v2/spiffetls/tlsconfig"
)

func assertEcho(t *testing.T, c net.Conn) {
	t.Helper()
	_ = c.SetDeadline(time.Now().Add(time.Second))
	if _, err := c.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err := io.ReadFull(c, b[:]); err != nil || b[0] != 'x' {
		t.Fatalf("echo=%q err=%v", b, err)
	}
}

func TestSaturatedHandshakeCompletionCannotBeEvicted(t *testing.T) {
	peerID := spiffeid.RequireFromString("spiffe://test/client")
	_, plan := runtimePlans(peerID, spiffeid.RequireFromString("spiffe://test/server"))
	r := New(nil, time.Second)
	installPlan(t, r, plan)
	defer r.Shutdown(context.Background())
	for range 100 {
		l := &Listener{runtime: r}
		local, remote := net.Pipe()
		c := &Conn{conn: local, runtime: r, ref: model.ServiceRef{Service: "payments", Port: "api"}}
		if err := r.admit(c); err != nil {
			t.Fatal(err)
		}
		l.addPending(c)
		for range MaxPendingHandshakes - 1 {
			l.addPending(&Conn{})
		}
		start := make(chan struct{})
		finished := make(chan bool, 1)
		evicted := make(chan *Conn, 1)
		go func() { <-start; finished <- l.finishHandshake(c, peerID) }()
		go func() { <-start; evicted <- l.addPending(&Conn{}) }()
		close(start)
		ready, victim := <-finished, <-evicted
		if ready {
			if victim == c {
				t.Fatal("completed handshake selected for eviction")
			}
			// Once ready, later saturation must keep this application connection.
			for range MaxPendingHandshakes + 1 {
				if l.addPending(&Conn{}) == c {
					t.Fatal("ready connection remained pending")
				}
			}
			go func() { _, _ = io.Copy(remote, remote) }()
			assertEcho(t, c)
		} else {
			if victim != c || c.ready {
				t.Fatal("evicted handshake became ready")
			}
			// The eviction owner may close after the completion attempt; this window
			// must not allow the selected victim to be handed to the application.
			if l.finishHandshake(c, peerID) {
				t.Fatal("evicted handshake reclaimed delivery")
			}
		}
		_ = c.Close()
		_ = remote.Close()
	}
}

type handshakeObserver struct {
	rejected chan struct{}
}

func (o *handshakeObserver) ConnDenied(model.Direction, model.ServiceRef, spiffeid.ID, string) {
	close(o.rejected)
}

func TestRevocationBetweenTLSAuthorizationAndHandshakeCompletion(t *testing.T) {
	clientIdentity, serverIdentity, _ := lifecycleIdentities(t)
	clientID := spiffeid.RequireFromString(clientIdentity.svid.ID.String())
	serverID := spiffeid.RequireFromString(serverIdentity.svid.ID.String())
	_, plan := runtimePlans(clientID, serverID)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	runtime := New(testX509Source(serverIdentity), time.Second)
	observer := &handshakeObserver{rejected: make(chan struct{})}
	runtime.SetObserver(observer)
	installPlan(t, runtime, plan)
	lis, err := runtime.Listen(ctx, model.ServiceRef{Service: "payments", Port: "api"}, "127.0.0.1:0", false)
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	authorized, resume := make(chan struct{}), make(chan struct{})
	var release sync.Once
	defer release.Do(func() { close(resume) })
	// crypto/tls calls VerifyConnection after the existing peer-certificate
	// authorization callback, but before HandshakeContext returns.
	lis.config.VerifyConnection = func(tls.ConnectionState) error {
		close(authorized)
		select {
		case <-resume:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	accepted := make(chan net.Conn, 1)
	go func() { conn, _ := lis.Accept(); accepted <- conn }()
	defer func() {
		_ = lis.Close()
		if conn := <-accepted; conn != nil {
			_ = conn.Close()
			t.Error("connection admitted after its authorization was revoked")
		}
	}()
	native := spiffe.NewX509Source(ctx, clientIdentity)
	dialer := tls.Dialer{Config: tlsconfig.MTLSClientConfig(native, native, tlsconfig.AuthorizeID(serverID))}
	dialed := make(chan struct{})
	go func() {
		defer close(dialed)
		conn, err := dialer.DialContext(ctx, "tcp", lis.Addr().String())
		if err == nil {
			defer conn.Close()
			<-ctx.Done()
		}
	}()
	defer func() {
		release.Do(func() { close(resume) })
		cancel()
		<-dialed
	}()
	select {
	case <-authorized:
	case <-ctx.Done():
		t.Fatal("TLS authorization did not reach barrier")
	}
	plan.Inbound = nil
	installPlan(t, runtime, plan)
	release.Do(func() { close(resume) })
	select {
	case <-observer.rejected:
	case <-ctx.Done():
		t.Fatal("completed handshake was not rejected after revocation")
	}
}

func (*handshakeObserver) PlanApplied(int64, time.Time, bool)                         {}
func (*handshakeObserver) ConnRevoked(model.Direction, model.ServiceRef, spiffeid.ID) {}
func (*handshakeObserver) DialFailed(model.ServiceRef, netip.AddrPort, error)         {}
func (*handshakeObserver) ControlContact(string, error)                               {}
