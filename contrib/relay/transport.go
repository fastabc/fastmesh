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
	"os"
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
// mTLS connections with health-scored active-active failover across RelayAddrs.
type Transport struct {
	cfg        TransportConfig
	baseCtx    context.Context
	baseCancel context.CancelFunc
	mu         sync.Mutex
	pools      map[string][]*http.Client
	health     map[string]*relayHealth
	rr         atomic.Uint64
	dialer     net.Dialer
	listener   net.ListenConfig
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
	baseCtx, baseCancel := context.WithCancel(context.Background())
	return &Transport{
		cfg:        cfg,
		baseCtx:    baseCtx,
		baseCancel: baseCancel,
		pools:      make(map[string][]*http.Client),
		health:     make(map[string]*relayHealth),
		dialer:     net.Dialer{Timeout: cfg.DialTimeout},
	}, nil
}

// Close releases background contexts and idle HTTP/2 connections owned by t.
func (t *Transport) Close() error {
	t.baseCancel()
	t.mu.Lock()
	pools := t.pools
	t.pools = make(map[string][]*http.Client)
	t.mu.Unlock()
	for _, pool := range pools {
		for _, c := range pool {
			c.CloseIdleConnections()
		}
	}
	return nil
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

	ordered := t.orderedRelayAddrs(addrs)
	var lastErr error
	for _, addr := range ordered {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		started := time.Now()
		conn, draining, err := t.dialOneRelay(ctx, addr, owner, slot)
		if err == nil {
			t.healthFor(addr).recordSuccess(time.Since(started))
			return conn, nil
		}
		if ctx.Err() == nil {
			t.healthFor(addr).recordFailure(draining)
		}
		lastErr = err
	}
	return nil, lastErr
}

// Listen routes "relay" network requests to ListenSlot and delegates direct TCP
// listeners to the standard net.ListenConfig.
func (t *Transport) Listen(ctx context.Context, network, address string) (net.Listener, error) {
	if network == "relay" {
		return t.ListenSlot(ctx, address)
	}
	return t.listener.Listen(ctx, network, address)
}

// ListenSlot registers a provider slot across all configured RelayAddrs and
// returns a net.Listener yielding full-duplex relayed connections (ready for
// FastMesh's inner SPIFFE mTLS server handshake).
func (t *Transport) ListenSlot(ctx context.Context, slot string) (net.Listener, error) {
	if len(t.cfg.RelayAddrs) == 0 {
		return nil, errors.New("relay: no relay addresses configured for ListenSlot")
	}
	lnCtx, cancel := context.WithCancel(t.baseCtx)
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

func (t *Transport) clientFor(relayAddr string) (*http.Client, error) {
	t.mu.Lock()
	pool := t.pools[relayAddr]
	if len(pool) == 0 {
		pool = make([]*http.Client, 0, t.cfg.PoolSizePerRelay)
		for range t.cfg.PoolSizePerRelay {
			c, err := t.newH2Client()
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

func (t *Transport) newH2Client() (*http.Client, error) {
	tlsCfg, err := spiffe.ClientTLSConfig(t.baseCtx, t.cfg.Identity, t.cfg.AllowedRelayIDs, t.cfg.TrustDomain)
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

func (t *Transport) dialOneRelay(ctx context.Context, relayAddr, owner, slot string) (net.Conn, bool, error) {
	client, err := t.clientFor(relayAddr)
	if err != nil {
		return nil, false, err
	}
	pr, pw := io.Pipe()
	streamCtx, cancel := context.WithCancel(t.baseCtx)
	req, err := http.NewRequestWithContext(streamCtx, http.MethodPost, "https://"+relayAddr+PathDial, pr)
	if err != nil {
		cancel()
		_ = pw.Close()
		return nil, false, err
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
		return nil, false, ctx.Err()
	case res := <-resCh:
		if res.err != nil {
			cancel()
			_ = pw.Close()
			return nil, false, res.err
		}
		if res.resp.StatusCode != http.StatusOK {
			reason := res.resp.Header.Get(HeaderRelayReason)
			draining := res.resp.StatusCode == http.StatusServiceUnavailable && reason == "draining"
			_ = res.resp.Body.Close()
			cancel()
			_ = pw.Close()
			return nil, draining, fmt.Errorf("relay: dial failed (%d %s)", res.resp.StatusCode, reason)
		}
		return newRelayConn(
			res.resp.Body,
			pw,
			cancel,
			relayAddrVal("local"),
			relayAddrVal("relay://"+relayAddr+"/"+slot),
		), false, nil
	}
}

func (t *Transport) acceptOneSession(ctx context.Context, relayAddr, sessionID, slot string) (net.Conn, error) {
	client, err := t.clientFor(relayAddr)
	if err != nil {
		return nil, err
	}
	pr, pw := io.Pipe()
	streamCtx, cancel := context.WithCancel(t.baseCtx)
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
	return newRelayConn(
		resp.Body,
		pw,
		cancel,
		relayAddrVal("relay://"+slot),
		relayAddrVal("relay://"+relayAddr+"/"+sessionID),
	), nil
}

// connDeadline manages a net.Conn read or write deadline with zero steady-state
// goroutine overhead when no deadline is set.
type connDeadline struct {
	mu       sync.Mutex
	deadline time.Time
	timer    *time.Timer
	expired  chan struct{}
}

func (d *connDeadline) set(t time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.timer != nil {
		d.timer.Stop()
		d.timer = nil
	}
	d.deadline = t
	if t.IsZero() {
		d.expired = nil
		return
	}
	ch := make(chan struct{})
	d.expired = ch
	delay := time.Until(t)
	if delay <= 0 {
		close(ch)
		return
	}
	d.timer = time.AfterFunc(delay, func() {
		close(ch)
	})
}

func (d *connDeadline) channel() <-chan struct{} {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.expired
}

func (d *connDeadline) isExpired() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return !d.deadline.IsZero() && !time.Now().Before(d.deadline)
}

func (d *connDeadline) stop() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.timer != nil {
		d.timer.Stop()
		d.timer = nil
	}
}

// relayConn adapts a full-duplex HTTP/2 stream to net.Conn with full
// CloseWrite() half-close semantics and real Set*Deadline support.
type relayConn struct {
	reader    io.ReadCloser
	writer    *io.PipeWriter
	cancel    context.CancelFunc
	local     net.Addr
	remote    net.Addr
	readDL    connDeadline
	writeDL   connDeadline
	closeOnce sync.Once
}

func newRelayConn(r io.ReadCloser, w *io.PipeWriter, cancel context.CancelFunc, local, remote net.Addr) *relayConn {
	return &relayConn{
		reader: r,
		writer: w,
		cancel: cancel,
		local:  local,
		remote: remote,
	}
}

func (c *relayConn) Read(p []byte) (int, error) {
	if c.readDL.isExpired() {
		return 0, os.ErrDeadlineExceeded
	}
	if dlCh := c.readDL.channel(); dlCh != nil {
		type readRes struct {
			n   int
			err error
		}
		resCh := make(chan readRes, 1)
		go func() {
			n, err := c.reader.Read(p)
			resCh <- readRes{n: n, err: err}
		}()
		select {
		case res := <-resCh:
			return res.n, res.err
		case <-dlCh:
			_ = c.Close()
			return 0, os.ErrDeadlineExceeded
		}
	}
	return c.reader.Read(p)
}

func (c *relayConn) Write(p []byte) (int, error) {
	if c.writeDL.isExpired() {
		return 0, os.ErrDeadlineExceeded
	}
	if dlCh := c.writeDL.channel(); dlCh != nil {
		type writeRes struct {
			n   int
			err error
		}
		resCh := make(chan writeRes, 1)
		go func() {
			n, err := c.writer.Write(p)
			resCh <- writeRes{n: n, err: err}
		}()
		select {
		case res := <-resCh:
			return res.n, res.err
		case <-dlCh:
			_ = c.Close()
			return 0, os.ErrDeadlineExceeded
		}
	}
	return c.writer.Write(p)
}

// CloseWrite half-closes the write direction (emitting HTTP/2 END_STREAM) while
// keeping the read direction open.
func (c *relayConn) CloseWrite() error {
	return c.writer.Close()
}

func (c *relayConn) Close() error {
	var err error
	c.closeOnce.Do(func() {
		c.readDL.stop()
		c.writeDL.stop()
		wErr := c.writer.Close()
		rErr := c.reader.Close()
		c.cancel()
		err = errors.Join(wErr, rErr)
	})
	return err
}

func (c *relayConn) LocalAddr() net.Addr  { return c.local }
func (c *relayConn) RemoteAddr() net.Addr { return c.remote }
func (c *relayConn) SetDeadline(t time.Time) error {
	c.readDL.set(t)
	c.writeDL.set(t)
	return nil
}
func (c *relayConn) SetReadDeadline(t time.Time) error {
	c.readDL.set(t)
	return nil
}
func (c *relayConn) SetWriteDeadline(t time.Time) error {
	c.writeDL.set(t)
	return nil
}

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
		client, err := l.transport.clientFor(relayAddr)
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
