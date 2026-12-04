package node

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

func TestTunnelInboundOutboundAndHalfClose(t *testing.T) {
	client, server, _, ctx := startNodePair(t, false)
	ref := ServiceRef{Service: "payments", Port: "api"}

	// Start a plain local TCP backend simulating a non-Go service that reads
	// until client half-close (EOF) and then sends back a reply before closing.
	backendLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = backendLis.Close() })

	backendDone := make(chan struct{})
	go func() {
		defer close(backendDone)
		for {
			conn, err := backendLis.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				req, err := io.ReadAll(c)
				if err != nil {
					return
				}
				_, _ = c.Write(append([]byte("reply:"), req...))
			}(conn)
		}
	}()

	inbound, err := server.ForwardInbound(ctx, ref, backendLis.Addr().String())
	if err != nil {
		t.Fatalf("ForwardInbound: %v", err)
	}
	t.Cleanup(func() { _ = inbound.Close() })

	if err := client.WaitService(ctx, ref); err != nil {
		t.Fatalf("WaitService: %v", err)
	}

	outbound, err := client.ForwardOutbound(ctx, "127.0.0.1:0", ref)
	if err != nil {
		t.Fatalf("ForwardOutbound: %v", err)
	}
	t.Cleanup(func() { _ = outbound.Close() })

	// Connect as a legacy plain-TCP client to the local outbound bridge.
	raw, err := net.DialTimeout("tcp", outbound.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial outbound tunnel: %v", err)
	}
	tcpConn, ok := raw.(*net.TCPConn)
	if !ok {
		t.Fatalf("expected *net.TCPConn, got %T", raw)
	}
	defer tcpConn.Close()
	_ = tcpConn.SetDeadline(time.Now().Add(3 * time.Second))

	payload := []byte("hello-legacy-tcp-service")
	if _, err := tcpConn.Write(payload); err != nil {
		t.Fatalf("write payload: %v", err)
	}
	// Half-close write side: backend only responds after seeing EOF through
	// client -> outbound tunnel -> mTLS mesh -> inbound tunnel -> backend.
	if err := tcpConn.CloseWrite(); err != nil {
		t.Fatalf("CloseWrite: %v", err)
	}

	resp, err := io.ReadAll(tcpConn)
	if err != nil {
		t.Fatalf("ReadAll response: %v", err)
	}
	want := append([]byte("reply:"), payload...)
	if !bytes.Equal(resp, want) {
		t.Fatalf("response=%q, want %q", resp, want)
	}

	waitUntil(t, ctx, func() bool {
		return outbound.ActiveConnections() == 0 && inbound.ActiveConnections() == 0
	})

	_ = backendLis.Close()
	<-backendDone
}

func TestTunnelGracefulDrainAndForceClose(t *testing.T) {
	client, server, _, ctx := startNodePair(t, false)
	ref := ServiceRef{Service: "payments", Port: "api"}

	// Backend holds a connection open until released, testing both graceful
	// drain (release within DrainTimeout) and bounded force-close (stalled).
	backendLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = backendLis.Close() })

	release := make(chan struct{})
	backendAccepted := make(chan struct{}, 2)
	go func() {
		for {
			conn, err := backendLis.Accept()
			if err != nil {
				return
			}
			backendAccepted <- struct{}{}
			go func(c net.Conn) {
				defer c.Close()
				<-release
				_, _ = c.Write([]byte("drained"))
			}(conn)
		}
	}()

	inbound, err := server.ForwardInbound(ctx, ref, backendLis.Addr().String())
	if err != nil {
		t.Fatalf("ForwardInbound: %v", err)
	}
	if err := client.WaitService(ctx, ref); err != nil {
		t.Fatalf("WaitService: %v", err)
	}
	outbound, err := client.ForwardOutbound(ctx, "", ref)
	if err != nil {
		t.Fatalf("ForwardOutbound: %v", err)
	}

	conn, err := net.DialTimeout("tcp", outbound.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial outbound: %v", err)
	}
	defer conn.Close()

	select {
	case <-backendAccepted:
	case <-ctx.Done():
		t.Fatal("backend did not accept bridged connection")
	}

	// Start graceful close while connection is active.
	closeDone := make(chan error, 1)
	go func() { closeDone <- outbound.Close() }()

	// New connections must be rejected promptly once Close begins.
	waitUntil(t, ctx, func() bool {
		c, dialErr := net.DialTimeout("tcp", outbound.Addr().String(), 100*time.Millisecond)
		if dialErr == nil {
			_ = c.Close()
			return false
		}
		return true
	})

	// Release the active connection before DrainTimeout expires.
	close(release)
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	got, err := io.ReadAll(conn)
	_ = conn.Close()
	if err != nil {
		t.Fatalf("read drained response: %v", err)
	}
	if string(got) != "drained" {
		t.Fatalf("got %q, want %q", got, "drained")
	}
	if err := <-closeDone; err != nil {
		t.Fatalf("graceful outbound.Close: %v", err)
	}
	if outbound.ActiveConnections() != 0 {
		t.Fatalf("active=%d, want 0", outbound.ActiveConnections())
	}

	// Now verify bounded force-close when a connection stalls past DrainTimeout.
	// Re-create outbound with a short DrainTimeout on client.
	client.cfg.DrainTimeout = 80 * time.Millisecond
	outbound2, err := client.ForwardOutbound(ctx, "127.0.0.1:0", ref)
	if err != nil {
		t.Fatalf("ForwardOutbound 2: %v", err)
	}
	// Open a connection and leave it completely idle/stalled.
	stalledClient, err := net.DialTimeout("tcp", outbound2.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial stalled: %v", err)
	}
	defer stalledClient.Close()
	waitUntil(t, ctx, func() bool { return outbound2.ActiveConnections() == 1 })

	// Close must return within bounded time with DeadlineExceeded and zero active connections.
	start := time.Now()
	err = outbound2.Close()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("stalled Close err=%v, want context.DeadlineExceeded", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("stalled Close took too long: %v", time.Since(start))
	}
	if outbound2.ActiveConnections() != 0 {
		t.Fatalf("active after force close=%d, want 0", outbound2.ActiveConnections())
	}

	if err := inbound.Close(); err != nil {
		t.Fatalf("inbound.Close: %v", err)
	}
}

func TestTunnelValidationAndNodeClose(t *testing.T) {
	client, server, _, ctx := startNodePair(t, false)
	ref := ServiceRef{Service: "payments", Port: "api"}

	if _, err := server.ForwardInbound(ctx, ref, "not-an-addr"); err == nil {
		t.Fatal("expected error for invalid localTarget")
	}
	if _, err := client.ForwardOutbound(ctx, "0.0.0.0:0", ref); err == nil {
		t.Fatal("expected error for non-loopback listenAddr")
	}

	outbound, err := client.ForwardOutbound(ctx, "127.0.0.1:0", ref)
	if err != nil {
		t.Fatalf("ForwardOutbound: %v", err)
	}
	// Closing Node must automatically close registered tunnels.
	if err := client.Close(); err != nil {
		t.Fatalf("client.Close: %v", err)
	}
	if c, err := net.DialTimeout("tcp", outbound.Addr().String(), 200*time.Millisecond); err == nil {
		_ = c.Close()
		t.Fatal("expected outbound tunnel listener to be closed after Node.Close")
	}
	if _, err := client.ForwardOutbound(ctx, "127.0.0.1:0", ref); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("ForwardOutbound after Close err=%v, want net.ErrClosed", err)
	}
}
