package relay

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/node"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"golang.org/x/net/http2"
)

const defaultPoolSizePerRelay = 2

// TransportConfig configures a relay-capable node.Transport.
type TransportConfig struct {
	Identity         spiffe.Source
	TrustDomain      string
	AllowedRelayIDs  []string
	RelayAddrs       []string
	PoolSizePerRelay int
	DialTimeout      time.Duration
}

// Transport implements node.Transport: direct "tcp" dials pass through to the
// standard TCP stack, while "relay" dials use a per-relay pool of HTTP/2 SPIFFE
// mTLS connections with active-active failover across multiple RelayAddrs.
type Transport struct {
	cfg      TransportConfig
	mu       sync.Mutex
	pools    map[string][]*http.Client
	rr       atomic.Uint64
	dialer   net.Dialer
	listener net.ListenConfig
}

var _ node.Transport = (*Transport)(nil)

// NewTransport constructs a relay-capable node.Transport.
func NewTransport(cfg TransportConfig) (*Transport, error) {
	if cfg.Identity == nil {
		return nil, errors.New("relay: identity source required")
	}
	if cfg.TrustDomain == "" {
		return nil, errors.New("relay: trust domain required")
	}
	if cfg.PoolSizePerRelay <= 0 {
		cfg.PoolSizePerRelay = defaultPoolSizePerRelay
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 5 * time.Second
	}
	return &Transport{
		cfg:    cfg,
		pools:  make(map[string][]*http.Client),
		dialer: net.Dialer{Timeout: cfg.DialTimeout},
	}, nil
}

// RelayAddrs returns a copy of the configured relay server addresses.
func (t *Transport) RelayAddrs() []string {
	return slices.Clone(t.cfg.RelayAddrs)
}

// DialContext dials either a direct TCP address ("tcp") or a canonical
// relay://<slot>?owner=...&relay=... target ("relay").
func (t *Transport) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	if network != "relay" && !strings.HasPrefix(address, "relay://") {
		return t.dialer.DialContext(ctx, network, address)
	}
	owner, slot, addrs, err := ParseRelayTarget(address)
	if err != nil {
		return nil, err
	}
	if len(addrs) == 0 {
		addrs = t.cfg.RelayAddrs
	}
	if len(addrs) == 0 {
		return nil, errors.New("relay: no relay addresses configured")
	}

	var lastErr error
	start := int(t.rr.Add(1)) % len(addrs)
	for i := 0; i < len(addrs); i++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		addr := addrs[(start+i)%len(addrs)]
		conn, err := t.dialOneRelay(ctx, addr, owner, slot)
		if err == nil {
			return conn, nil
		}
		lastErr = err
	}
	return nil, lastErr
}

// Listen delegates direct TCP listeners to the standard net.ListenConfig.
// NAT-behind providers can additionally accept relayed streams via ListenSlot.
func (t *Transport) Listen(ctx context.Context, network, address string) (net.Listener, error) {
	return t.listener.Listen(ctx, network, address)
}

// ListenSlot registers a provider slot across all configured RelayAddrs and
// returns a net.Listener yielding full-duplex relayed connections (ready for
// FastMesh's inner SPIFFE mTLS server handshake).
func (t *Transport) ListenSlot(ctx context.Context, slot string) (net.Listener, error) {
	if len(t.cfg.RelayAddrs) == 0 {
		return nil, errors.New("relay: no relay addresses configured for ListenSlot")
	}
	lnCtx, cancel := context.WithCancel(ctx)
	rl := &relayListener{
		transport: t,
		slot:      slot,
		addr:      relayAddr("relay://" + slot),
		acceptCh:  make(chan net.Conn, 64),
		ctx:       lnCtx,
		cancel:    cancel,
	}
	for _, relayAddr := range t.cfg.RelayAddrs {
		rl.wg.Add(1)
		go rl.watchRelay(relayAddr)
	}
	return rl, nil
}

func (t *Transport) clientFor(ctx context.Context, relayAddr string) (*http.Client, error) {
	t.mu.Lock()
	pool := t.pools[relayAddr]
	if len(pool) == 0 {
		pool = make([]*http.Client, 0, t.cfg.PoolSizePerRelay)
		for range t.cfg.PoolSizePerRelay {
			c, err := t.newH2Client(ctx)
			if err != nil {
				t.mu.Unlock()
				return nil, err
			}
			pool = append(pool, c)
		}
		t.pools[relayAddr] = pool
	}
	t.mu.Unlock()
	idx := int(t.rr.Add(1)) % len(pool)
	return pool[idx], nil
}

func (t *Transport) newH2Client(ctx context.Context) (*http.Client, error) {
	tlsCfg, err := spiffe.ClientTLSConfig(ctx, t.cfg.Identity, t.cfg.AllowedRelayIDs, t.cfg.TrustDomain)
	if err != nil {
		return nil, err
	}
	tlsCfg.NextProtos = []string{"h2"}
	h2Tr := &http2.Transport{
		TLSClientConfig: tlsCfg,
		DialTLSContext: func(ctx context.Context, network, addr string, cfg *tls.Config) (net.Conn, error) {
			raw, err := t.dialer.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			tlsConn := tls.Client(raw, cfg)
			if err := tlsConn.HandshakeContext(ctx); err != nil {
				_ = raw.Close()
				return nil, err
			}
			return tlsConn, nil
		},
	}
	return &http.Client{Transport: h2Tr}, nil
}

func (t *Transport) dialOneRelay(ctx context.Context, relayAddr, owner, slot string) (net.Conn, error) {
	client, err := t.clientFor(ctx, relayAddr)
	if err != nil {
		return nil, err
	}
	pr, pw := io.Pipe()
	streamCtx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(streamCtx, http.MethodPost, "https://"+relayAddr+PathDial, pr)
	if err != nil {
		cancel()
		_ = pw.Close()
		return nil, err
	}
	req.Header.Set(HeaderOwner, owner)
	req.Header.Set(HeaderSlot, slot)

	type dialRes struct {
		resp *http.Response
		err  error
	}
	resCh := make(chan dialRes, 1)
	go func() {
		resp, err := client.Do(req)
		resCh <- dialRes{resp: resp, err: err}
	}()

	select {
	case <-ctx.Done():
		cancel()
		_ = pw.Close()
		return nil, ctx.Err()
	case res := <-resCh:
		if res.err != nil {
			cancel()
			_ = pw.Close()
			return nil, res.err
		}
		if res.resp.StatusCode != http.StatusOK {
			reason := res.resp.Header.Get(HeaderRelayReason)
			_ = res.resp.Body.Close()
			cancel()
			_ = pw.Close()
			return nil, fmt.Errorf("relay: dial failed (%d %s)", res.resp.StatusCode, reason)
		}
		return &relayConn{
			reader: res.resp.Body,
			writer: pw,
			cancel: cancel,
			local:  relayAddrVal("local"),
			remote: relayAddrVal("relay://" + relayAddr + "/" + slot),
		}, nil
	}
}

func (t *Transport) acceptOneSession(ctx context.Context, relayAddr, sessionID, slot string) (net.Conn, error) {
	client, err := t.clientFor(ctx, relayAddr)
	if err != nil {
		return nil, err
	}
	pr, pw := io.Pipe()
	streamCtx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(streamCtx, http.MethodPost, "https://"+relayAddr+PathAccept, pr)
	if err != nil {
		cancel()
		_ = pw.Close()
		return nil, err
	}
	req.Header.Set(HeaderSession, sessionID)

	resp, err := client.Do(req)
	if err != nil {
		cancel()
		_ = pw.Close()
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		reason := resp.Header.Get(HeaderRelayReason)
		_ = resp.Body.Close()
		cancel()
		_ = pw.Close()
		return nil, fmt.Errorf("relay: accept failed (%d %s)", resp.StatusCode, reason)
	}
	return &relayConn{
		reader: resp.Body,
		writer: pw,
		cancel: cancel,
		local:  relayAddrVal("relay://" + slot),
		remote: relayAddrVal("relay://" + relayAddr + "/" + sessionID),
	}, nil
}

// relayConn adapts a full-duplex HTTP/2 stream to net.Conn with full
// CloseWrite() half-close semantics (closing io.PipeWriter sends H2 END_STREAM
// while keeping the response body open for reading).
type relayConn struct {
	reader    io.ReadCloser
	writer    *io.PipeWriter
	cancel    context.CancelFunc
	local     net.Addr
	remote    net.Addr
	closeOnce sync.Once
}

func (c *relayConn) Read(p []byte) (int, error)  { return c.reader.Read(p) }
func (c *relayConn) Write(p []byte) (int, error) { return c.writer.Write(p) }

// CloseWrite half-closes the write direction (emitting HTTP/2 END_STREAM) while
// keeping the read direction open.
func (c *relayConn) CloseWrite() error {
	return c.writer.Close()
}

func (c *relayConn) Close() error {
	var err error
	c.closeOnce.Do(func() {
		wErr := c.writer.Close()
		rErr := c.reader.Close()
		c.cancel()
		err = errors.Join(wErr, rErr)
	})
	return err
}

func (c *relayConn) LocalAddr() net.Addr                { return c.local }
func (c *relayConn) RemoteAddr() net.Addr               { return c.remote }
func (c *relayConn) SetDeadline(time.Time) error        { return nil }
func (c *relayConn) SetReadDeadline(time.Time) error    { return nil }
func (c *relayConn) SetWriteDeadline(time.Time) error   { return nil }

type relayAddrVal string

func (a relayAddrVal) Network() string { return "relay" }
func (a relayAddrVal) String() string  { return string(a) }

type relayAddr string

func (a relayAddr) Network() string { return "relay" }
func (a relayAddr) String() string  { return string(a) }

type relayListener struct {
	transport *Transport
	slot      string
	addr      net.Addr
	acceptCh  chan net.Conn
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closeOnce sync.Once
}

func (l *relayListener) watchRelay(relayAddr string) {
	defer l.wg.Done()
	backoff := 200 * time.Millisecond
	for l.ctx.Err() == nil {
		client, err := l.transport.clientFor(l.ctx, relayAddr)
		if err != nil {
			select {
			case <-l.ctx.Done():
				return
			case <-time.After(backoff):
				continue
			}
		}
		req, err := http.NewRequestWithContext(l.ctx, http.MethodPost, "https://"+relayAddr+PathListen, nil)
		if err != nil {
			return
		}
		req.Header.Set(HeaderSlot, l.slot)
		resp, err := client.Do(req)
		if err != nil {
			select {
			case <-l.ctx.Done():
				return
			case <-time.After(backoff):
				backoff = min(backoff*2, 5*time.Second)
				continue
			}
		}
		if resp.StatusCode != http.StatusOK {
			_ = resp.Body.Close()
			select {
			case <-l.ctx.Done():
				return
			case <-time.After(backoff):
				backoff = min(backoff*2, 5*time.Second)
				continue
			}
		}
		backoff = 200 * time.Millisecond
		scanner := bufio.NewScanner(resp.Body)
		for scanner.Scan() {
			var msg controlMessage
			if json.Unmarshal(scanner.Bytes(), &msg) != nil {
				continue
			}
			switch msg.Type {
			case "accept":
				go func(sessID string) {
					conn, err := l.transport.acceptOneSession(l.ctx, relayAddr, sessID, l.slot)
					if err != nil {
						return
					}
					select {
					case l.acceptCh <- conn:
					case <-l.ctx.Done():
						_ = conn.Close()
					}
				}(msg.SessionID)
			case "drain":
				_ = resp.Body.Close()
			}
		}
		_ = resp.Body.Close()
	}
}

func (l *relayListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.acceptCh:
		return conn, nil
	case <-l.ctx.Done():
		return nil, net.ErrClosed
	}
}

func (l *relayListener) Close() error {
	l.closeOnce.Do(func() {
		l.cancel()
		l.wg.Wait()
		for {
			select {
			case conn := <-l.acceptCh:
				_ = conn.Close()
			default:
				return
			}
		}
	})
	return nil
}

func (l *relayListener) Addr() net.Addr { return l.addr }

var _ spiffeid.ID
