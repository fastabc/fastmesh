package node

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/controller"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

type memOverlayTransport struct {
	mu          sync.Mutex
	listeners   map[string]*memOverlayListener
	nextPort    uint16
	listenCount atomic.Int32
	dialCount   atomic.Int32
}

func newMemOverlayTransport() *memOverlayTransport {
	return &memOverlayTransport{
		listeners: map[string]*memOverlayListener{},
		nextPort:  31000,
	}
}

func (m *memOverlayTransport) Listen(_ context.Context, _, addr string) (net.Listener, error) {
	ap, err := netip.ParseAddrPort(addr)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if ap.Port() == 0 {
		m.nextPort++
		ap = netip.AddrPortFrom(ap.Addr(), m.nextPort)
	}
	key := ap.String()
	lis := &memOverlayListener{
		overlay: m,
		addr:    memOverlayAddr(key),
		accept:  make(chan net.Conn, 16),
		closed:  make(chan struct{}),
	}
	m.listeners[key] = lis
	m.listenCount.Add(1)
	return lis, nil
}

func (m *memOverlayTransport) DialContext(ctx context.Context, _, addr string) (net.Conn, error) {
	m.dialCount.Add(1)
	m.mu.Lock()
	lis := m.listeners[addr]
	m.mu.Unlock()
	if lis == nil {
		return nil, fmt.Errorf("overlay address %s not found", addr)
	}
	c1, c2 := net.Pipe()
	select {
	case lis.accept <- c2:
		return c1, nil
	case <-lis.closed:
		_ = c1.Close()
		_ = c2.Close()
		return nil, net.ErrClosed
	case <-ctx.Done():
		_ = c1.Close()
		_ = c2.Close()
		return nil, ctx.Err()
	}
}

type memOverlayAddr string

func (a memOverlayAddr) Network() string { return "overlay" }
func (a memOverlayAddr) String() string  { return string(a) }

type memOverlayListener struct {
	overlay   *memOverlayTransport
	addr      memOverlayAddr
	accept    chan net.Conn
	closed    chan struct{}
	closeOnce sync.Once
}

func (l *memOverlayListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.accept:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *memOverlayListener) Close() error {
	l.closeOnce.Do(func() {
		l.overlay.mu.Lock()
		delete(l.overlay.listeners, string(l.addr))
		l.overlay.mu.Unlock()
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

func (l *memOverlayListener) Addr() net.Addr { return l.addr }

func TestNodeWithTransportEndToEndOverlayMTLS(t *testing.T) {
	issue, _ := lifecycleIssuer(t)
	clientID, serverID, controllerID := issue("orders", 2), issue("payments", 3), issue("controller", 4)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	backing := memory.New()
	c, err := controller.New(
		controller.Config{
			ID:                "transport-ctrl",
			Objects:           backing,
			Leases:            backing,
			Identity:          controllerID,
			TrustDomain:       "test",
			EndpointTTL:       3 * time.Second,
			PlanValidity:      5 * time.Second,
			ReconcileInterval: 10 * time.Millisecond,
		},
		controller.WithDiscovery(controller.DiscoveryConfig{HeartbeatInterval: 50 * time.Millisecond}),
	)
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cctx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- c.Serve(cctx, lis) }()
	t.Cleanup(func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	waitUntil(t, ctx, c.Active)

	if err := c.Apply(ctx, controller.MeshSpec{
		Services: []controller.ServiceSpec{{
			Name:       "payments",
			RequiresL7: true,
			Ports:      []model.ServicePort{{Name: "http", Number: 8443, Protocol: model.ProtocolHTTP}},
			Providers:  []string{serverID.svid.ID.String()},
			Allow: []controller.AllowRule{{
				Name:   "orders-pay",
				From:   clientID.svid.ID.String(),
				Port:   "http",
				Method: http.MethodGet,
				Path:   "/pay",
			}},
		}},
	}); err != nil {
		t.Fatal(err)
	}

	// Both nodes share a pure in-memory overlay transport with synthetic 10.244.x.y addresses
	// that do not exist on the host OS, proving data-plane traffic flows 100% through WithTransport.
	overlay := newMemOverlayTransport()

	openOverlayNode := func(id lifecycleIdentity, listenAddr, advertiseAddr string) *Node {
		t.Helper()
		token, err := c.CreateRegistrationToken(ctx, controller.RegistrationTokenRequest{Tenant: "default"})
		if err != nil {
			t.Fatal(err)
		}
		opts := []Option{
			WithController(lis.Addr().String(), controllerID.svid.ID.String()),
			WithTrustDomain("test"),
			WithTenant("default"),
			WithRegistrationToken(token.Raw),
			WithStateDir(t.TempDir()),
			WithTimeouts(500*time.Millisecond, time.Second, time.Second),
			WithTransport(overlay),
		}
		if listenAddr != "" {
			opts = append(opts, WithListenAddr(listenAddr))
		}
		if advertiseAddr != "" {
			opts = append(opts, WithAdvertiseAddr(advertiseAddr))
		}
		n, err := Open(ctx, id, opts...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Close() })
		return n
	}

	serverNode := openOverlayNode(serverID, "10.244.0.20:0", "10.244.0.20:0")
	clientNode := openOverlayNode(clientID, "", "")

	ref := ServiceRef{Service: "payments", Port: "http"}
	bound, err := serverNode.ServeHTTP(ctx, ref, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		caller, ok := CallerFromContext(r.Context())
		if !ok {
			http.Error(w, "missing caller", http.StatusInternalServerError)
			return
		}
		_, _ = fmt.Fprintf(w, "overlay:%s", caller.WorkloadID.String())
	}))
	if err != nil {
		t.Fatalf("ServeHTTP over overlay transport: %v", err)
	}
	defer bound.Close()

	if err := clientNode.WaitService(ctx, ref); err != nil {
		t.Fatalf("WaitService: %v", err)
	}

	hc := clientNode.HTTPClient(ref, WithHTTPVersion(HTTP1))
	defer hc.CloseIdleConnections()

	// Allowed L7 path succeeds over in-memory overlay mTLS.
	resp, err := hc.Get("https://payments/pay")
	if err != nil {
		t.Fatalf("GET /pay over overlay: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	want := "overlay:" + spiffeid.RequireFromString(clientID.svid.ID.String()).String()
	if resp.StatusCode != http.StatusOK || string(body) != want {
		t.Fatalf("status=%d body=%q, want 200 %q", resp.StatusCode, string(body), want)
	}

	// Disallowed L7 path is still rejected with 403 over custom transport.
	denied, err := hc.Get("https://payments/admin")
	if err != nil {
		t.Fatalf("GET /admin over overlay: %v", err)
	}
	_ = denied.Body.Close()
	if denied.StatusCode != http.StatusForbidden {
		t.Fatalf("GET /admin status=%d, want 403", denied.StatusCode)
	}

	if overlay.listenCount.Load() == 0 || overlay.dialCount.Load() == 0 {
		t.Fatalf("expected custom overlay transport to be used: listen=%d dial=%d",
			overlay.listenCount.Load(), overlay.dialCount.Load())
	}
}
