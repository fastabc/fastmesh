package dataplane

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/node/breaker"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/test/fixture"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// pipeNetwork is a pure in-memory underlay Transport backed by net.Pipe.
// It uses zero OS sockets while letting FastMesh run full SPIFFE mTLS,
// owner verification, circuit breaking, and connection admission on top.
type pipeNetwork struct {
	mu        sync.Mutex
	listeners map[string]*pipeListener
	nextPort  uint16
	dialCount atomic.Int32
	failDials atomic.Bool
}

func newPipeNetwork() *pipeNetwork {
	return &pipeNetwork{
		listeners: map[string]*pipeListener{},
		nextPort:  20000,
	}
}

func (p *pipeNetwork) Listen(_ context.Context, _, addr string) (net.Listener, error) {
	ap, err := netip.ParseAddrPort(addr)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if ap.Port() == 0 {
		p.nextPort++
		ap = netip.AddrPortFrom(ap.Addr(), p.nextPort)
	}
	key := ap.String()
	if _, exists := p.listeners[key]; exists {
		return nil, fmt.Errorf("pipe address %s already in use", key)
	}
	lis := &pipeListener{
		net:    p,
		addr:   pipeAddr(key),
		accept: make(chan net.Conn, 16),
		closed: make(chan struct{}),
	}
	p.listeners[key] = lis
	return lis, nil
}

func (p *pipeNetwork) DialContext(ctx context.Context, _, addr string) (net.Conn, error) {
	p.dialCount.Add(1)
	if p.failDials.Load() {
		return nil, errors.New("injected underlay dial failure")
	}
	p.mu.Lock()
	lis := p.listeners[addr]
	p.mu.Unlock()
	if lis == nil {
		return nil, fmt.Errorf("pipe address %s not listening", addr)
	}
	clientConn, serverConn := net.Pipe()
	select {
	case lis.accept <- serverConn:
		return clientConn, nil
	case <-lis.closed:
		_ = clientConn.Close()
		_ = serverConn.Close()
		return nil, net.ErrClosed
	case <-ctx.Done():
		_ = clientConn.Close()
		_ = serverConn.Close()
		return nil, ctx.Err()
	}
}

type pipeAddr string

func (a pipeAddr) Network() string { return "pipe" }
func (a pipeAddr) String() string  { return string(a) }

type pipeListener struct {
	net       *pipeNetwork
	addr      pipeAddr
	accept    chan net.Conn
	closed    chan struct{}
	closeOnce sync.Once
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.accept:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Close() error {
	l.closeOnce.Do(func() {
		l.net.mu.Lock()
		delete(l.net.listeners, string(l.addr))
		l.net.mu.Unlock()
		close(l.closed)
		for {
			select {
			case c := <-l.accept:
				_ = c.Close()
			default:
				return
			}
		}
	})
	return nil
}

func (l *pipeListener) Addr() net.Addr { return l.addr }

func TestPluggableTransportPipeMTLSOwnerAndBreaker(t *testing.T) {
	issue, _ := fixture.Issuer(t)
	clientIdentity := lifecycleIdentity{issue("orders", 2)}
	serverIdentity := lifecycleIdentity{issue("payments", 3)}
	rogueIdentity := lifecycleIdentity{issue("rogue", 4)}
	clientSrc := testX509Source(clientIdentity)
	serverSrc := testX509Source(serverIdentity)
	rogueSrc := testX509Source(rogueIdentity)
	clientID := clientIdentity.svid.ID
	serverID := serverIdentity.svid.ID
	rogueID := rogueIdentity.svid.ID
	overlay := newPipeNetwork()

	serverRT := New(serverSrc, time.Second)
	serverRT.SetTransport(overlay)
	clientRT := New(clientSrc, time.Second)
	clientRT.SetTransport(overlay)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = clientRT.Shutdown(ctx)
		_ = serverRT.Shutdown(ctx)
	})

	ref := model.ServiceRef{Service: "payments", Port: "api"}
	serverPlan := model.Plan{
		Tenant:        "default",
		NodeID:        "server",
		WorkloadID:    serverID,
		InputRevision: 1,
		NotAfter:      time.Now().Add(time.Minute),
		Inbound: []model.InboundService{{
			Service: "payments",
			Port:    model.ServicePort{Name: "api", Number: 8443, Protocol: "tcp"},
			Allow:   []model.InboundAllow{{Source: clientID}},
		}},
	}
	installPlan(t, serverRT, serverPlan)

	lis, err := serverRT.Listen(context.Background(), ref, "10.244.0.10:0", false)
	if err != nil {
		t.Fatalf("serverRT.Listen over pipe transport: %v", err)
	}
	defer lis.Close()

	go func() {
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _ = io.Copy(conn, conn)
			}(c)
		}
	}()

	epAddr := netip.MustParseAddrPort(lis.Addr().String())
	makeClientPlan := func(owner spiffeid.ID) model.Plan {
		ep := model.Endpoint{
			Tenant:         "default",
			Service:        ref.Service,
			Port:           ref.Port,
			InstanceID:     "ep-1",
			Owner:          owner,
			Address:        epAddr,
			Ready:          true,
			Serving:        true,
			Generation:     1,
			LeaseExpiresAt: time.Now().Add(time.Minute),
		}
		return model.Plan{
			Tenant:        "default",
			NodeID:        "client",
			WorkloadID:    clientID,
			InputRevision: 1,
			NotAfter:      time.Now().Add(time.Minute),
			Outbound: []model.OutboundService{{
				Service:   ref.Service,
				Port:      model.ServicePort{Name: "api", Number: 8443, Protocol: "tcp"},
				Owners:    []spiffeid.ID{owner},
				Endpoints: []model.Endpoint{ep},
				Traffic: &model.TrafficConfig{
					OutlierDetection: &model.OutlierDetection{
						ConsecutiveErrors:  2,
						BaseEjectionTime:   time.Minute,
						MaxEjectionPercent: 100,
					},
				},
			}},
		}
	}

	// 1. Authorized mTLS echo succeeds over pure net.Pipe transport.
	validPlan := makeClientPlan(serverID)
	installPlan(t, clientRT, validPlan)
	conn, err := clientRT.Dial(context.Background(), ref)
	if err != nil {
		t.Fatalf("clientRT.Dial over pipe transport: %v", err)
	}
	if gotPeer, ok := PeerID(conn); !ok || gotPeer != serverID {
		t.Fatalf("PeerID=%v ok=%v, want %v", gotPeer, ok, serverID)
	}
	if clientRT.ActiveConnections() != 1 {
		t.Fatalf("ActiveConnections=%d, want 1", clientRT.ActiveConnections())
	}
	if _, err := conn.Write([]byte("ping")); err != nil {
		t.Fatalf("write: %v", err)
	}
	var buf [4]byte
	if _, err := io.ReadFull(conn, buf[:]); err != nil || string(buf[:]) != "ping" {
		t.Fatalf("echo=%q err=%v", buf, err)
	}
	_ = conn.Close()
	if clientRT.ActiveConnections() != 0 {
		t.Fatalf("ActiveConnections after Close=%d, want 0", clientRT.ActiveConnections())
	}
	if overlay.dialCount.Load() == 0 {
		t.Fatal("expected custom Transport.DialContext to be invoked")
	}

	// 2. Owner identity mismatch MUST still fail mTLS handshake over custom transport.
	wrongOwnerPlan := makeClientPlan(rogueID)
	installPlan(t, clientRT, wrongOwnerPlan)
	if _, err := clientRT.Dial(context.Background(), ref); err == nil {
		t.Fatal("expected mTLS owner verification failure over custom transport")
	}

	// 3. Unauthorized client workload MUST still be rejected by server mTLS authz.
	rogueRT := New(rogueSrc, time.Second)
	rogueRT.SetTransport(overlay)
	defer rogueRT.Shutdown(context.Background())
	roguePlan := makeClientPlan(serverID)
	roguePlan.WorkloadID = rogueID
	installPlan(t, rogueRT, roguePlan)
	if c, err := rogueRT.Dial(context.Background(), ref); err == nil {
		// TLS 1.3 server alert may arrive on first Read.
		_, readErr := c.Read(buf[:])
		_ = c.Close()
		if readErr == nil {
			t.Fatal("expected unauthorized workload to be denied over custom transport")
		}
	}

	// 4. Circuit breaker MUST still trip on underlay dial failures.
	installPlan(t, clientRT, validPlan)
	overlay.failDials.Store(true)
	for range 2 {
		if _, err := clientRT.Dial(context.Background(), ref); err == nil {
			t.Fatal("expected injected underlay failure")
		}
	}
	if _, err := clientRT.Dial(context.Background(), ref); !errors.Is(err, breaker.ErrOpen) {
		t.Fatalf("expected breaker.ErrOpen after consecutive underlay failures, got %v", err)
	}
}
