package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"strings"
	"sync"
	"time"
)

// Tunnel manages a transparent bidirectional TCP bridge between a local
// non-mesh TCP endpoint and an authenticated FastMesh service.
type Tunnel struct {
	node      *Node
	listener  net.Listener
	dial      func(context.Context) (net.Conn, error)
	ctx       context.Context
	cancel    context.CancelFunc
	mu        sync.Mutex
	closed    bool
	active    map[*tunnelPair]struct{}
	wg        sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

type tunnelPair struct {
	a, b net.Conn
}

func (p *tunnelPair) closeBoth() {
	_ = p.a.Close()
	_ = p.b.Close()
}

// ForwardInbound exposes a local TCP service (such as a non-Go daemon on
// 127.0.0.1:<port>) as an authenticated FastMesh service. Incoming SPIFFE mTLS
// connections accepted via Node.Listen are transparently forwarded to
// localTarget with half-close propagation and bounded graceful draining.
func (n *Node) ForwardInbound(ctx context.Context, service ServiceRef, localTarget string) (*Tunnel, error) {
	if err := validateTCPTarget(localTarget); err != nil {
		return nil, err
	}
	lis, err := n.Listen(ctx, service)
	if err != nil {
		return nil, err
	}
	dialer := &net.Dialer{Timeout: n.cfg.ConnectTimeout}
	t, err := n.startTunnel(lis, func(dialCtx context.Context) (net.Conn, error) {
		return dialer.DialContext(dialCtx, "tcp", localTarget)
	})
	if err != nil {
		_ = lis.Close()
		return nil, err
	}
	return t, nil
}

// ForwardOutbound listens on a local loopback address (defaulting to
// 127.0.0.1:0 when empty) and transparently forwards accepted TCP connections
// over SPIFFE mTLS to the remote FastMesh service via Node.Dial.
func (n *Node) ForwardOutbound(ctx context.Context, listenAddr string, service ServiceRef) (*Tunnel, error) {
	if strings.TrimSpace(listenAddr) == "" {
		listenAddr = "127.0.0.1:0"
	}
	if err := validateLoopbackListenAddr(listenAddr); err != nil {
		return nil, err
	}
	n.mu.Lock()
	ready := n.started && !n.closed && n.ctx != nil
	n.mu.Unlock()
	if !ready {
		return nil, net.ErrClosed
	}
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", listenAddr)
	if err != nil {
		return nil, err
	}
	t, err := n.startTunnel(lis, func(dialCtx context.Context) (net.Conn, error) {
		return n.Dial(dialCtx, service)
	})
	if err != nil {
		_ = lis.Close()
		return nil, err
	}
	return t, nil
}

func (n *Node) startTunnel(lis net.Listener, dial func(context.Context) (net.Conn, error)) (*Tunnel, error) {
	n.mu.Lock()
	if !n.started || n.closed || n.ctx == nil {
		n.mu.Unlock()
		return nil, net.ErrClosed
	}
	if n.tunnels == nil {
		n.tunnels = map[*Tunnel]struct{}{}
	}
	tctx, cancel := context.WithCancel(n.ctx)
	t := &Tunnel{
		node:     n,
		listener: lis,
		dial:     dial,
		ctx:      tctx,
		cancel:   cancel,
		active:   map[*tunnelPair]struct{}{},
	}
	n.tunnels[t] = struct{}{}
	n.mu.Unlock()

	t.wg.Add(1)
	go t.acceptLoop()
	return t, nil
}

// Addr returns the listening network address of the tunnel.
func (t *Tunnel) Addr() net.Addr {
	return t.listener.Addr()
}

// ActiveConnections returns the number of currently bridged connection pairs.
func (t *Tunnel) ActiveConnections() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.active)
}

// Close stops accepting new connections, drains active bridged connections up
// to the Node's DrainTimeout, force-closes any remaining connections, and waits
// for all forwarding goroutines to exit.
func (t *Tunnel) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), t.node.cfg.DrainTimeout)
	defer cancel()
	return t.close(ctx)
}

func (t *Tunnel) close(ctx context.Context) error {
	t.closeOnce.Do(func() {
		t.mu.Lock()
		t.closed = true
		t.mu.Unlock()
		t.cancel()
		t.closeErr = t.listener.Close()

		done := make(chan struct{})
		go func() {
			t.wg.Wait()
			close(done)
		}()

		select {
		case <-done:
		case <-ctx.Done():
			t.mu.Lock()
			pairs := make([]*tunnelPair, 0, len(t.active))
			for p := range t.active {
				pairs = append(pairs, p)
			}
			t.mu.Unlock()
			for _, p := range pairs {
				p.closeBoth()
			}
			<-done
			if t.closeErr == nil {
				t.closeErr = ctx.Err()
			}
		}

		t.node.mu.Lock()
		delete(t.node.tunnels, t)
		t.node.mu.Unlock()
	})
	return t.closeErr
}

func (t *Tunnel) acceptLoop() {
	defer t.wg.Done()
	var delay time.Duration
	for {
		src, err := t.listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) || t.ctx.Err() != nil {
				return
			}
			delay = min(max(2*delay, 5*time.Millisecond), time.Second)
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-t.ctx.Done():
				timer.Stop()
				return
			}
			continue
		}
		delay = 0
		t.wg.Add(1)
		go t.handleConn(src)
	}
}

func (t *Tunnel) handleConn(src net.Conn) {
	defer t.wg.Done()
	dst, err := t.dial(t.ctx)
	if err != nil {
		_ = src.Close()
		return
	}
	pair := &tunnelPair{a: src, b: dst}
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		pair.closeBoth()
		return
	}
	t.active[pair] = struct{}{}
	t.mu.Unlock()
	defer func() {
		pair.closeBoth()
		t.mu.Lock()
		delete(t.active, pair)
		t.mu.Unlock()
	}()

	bridgeConns(src, dst)
}

func bridgeConns(a, b net.Conn) {
	var wg sync.WaitGroup
	wg.Add(2)
	copyDir := func(dst, src net.Conn) {
		defer wg.Done()
		if _, err := io.Copy(dst, src); err != nil {
			_ = dst.Close()
			_ = src.Close()
			return
		}
		closeWrite(dst)
	}
	go copyDir(b, a)
	go copyDir(a, b)
	wg.Wait()
}

func closeWrite(c net.Conn) {
	if cw, ok := c.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
		return
	}
	_ = c.Close()
}

func validateTCPTarget(target string) error {
	host, port, err := net.SplitHostPort(target)
	if err != nil || strings.TrimSpace(host) == "" || strings.TrimSpace(port) == "" {
		return fmt.Errorf("node: invalid local target address %q", target)
	}
	return nil
}

func validateLoopbackListenAddr(addr string) error {
	if ap, err := netip.ParseAddrPort(addr); err == nil {
		if !ap.Addr().IsLoopback() {
			return fmt.Errorf("node: outbound tunnel listen address %q must be loopback", addr)
		}
		return nil
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil || strings.TrimSpace(port) == "" {
		return fmt.Errorf("node: invalid outbound tunnel listen address %q", addr)
	}
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	return fmt.Errorf("node: outbound tunnel listen address %q must be loopback", addr)
}
