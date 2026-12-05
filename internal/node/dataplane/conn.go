package dataplane

import (
	"crypto/tls"
	"net"
	"sync"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// Connection gating maintains a closed-when-zero channel for bounded shutdown.
// Verified peer/service metadata permits selective synchronous revocation.
func (r *Runtime) admit(c *Conn) error {
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	state := r.state()
	if r.closed {
		return net.ErrClosed
	}
	if c.ready && (!state.fresh(now) || !c.allowedState(state)) {
		return model.ErrDenied
	}
	if c.outbound {
		ep, ok := state.outboundEndpoint(c.ref, keyOf(c.endpoint))
		if !ok || ep.Owner != c.peer || !ep.Serving || !now.Before(ep.LeaseExpiresAt) {
			return model.ErrDenied
		}
		if ep.Terminating {
			out := state.outboundEntry(c.ref)
			if out == nil || !needsDrainFallback(out.Endpoints, r.circuits, now) {
				return model.ErrDenied
			}
		}
	}
	if len(r.active) == 0 {
		r.zero = make(chan struct{})
	}
	r.active[c] = struct{}{}
	if c.outbound {
		r.connections[keyOf(c.endpoint)]++
	}
	return nil
}

type Conn struct {
	conn                      net.Conn
	runtime                   *Runtime
	ref                       model.ServiceRef
	peer                      spiffeid.ID
	outbound, httpMode, ready bool
	viaRelay                  bool
	endpoint                  model.Endpoint
	once                      sync.Once
}

func (c *Conn) Close() error {
	err := c.conn.Close()
	c.once.Do(func() {
		c.runtime.mu.Lock()
		defer c.runtime.mu.Unlock()
		delete(c.runtime.active, c)
		if c.outbound {
			key := keyOf(c.endpoint)
			c.runtime.connections[key]--
			if c.runtime.connections[key] == 0 {
				delete(c.runtime.connections, key)
			}
		}
		if len(c.runtime.active) == 0 {
			close(c.runtime.zero)
		}
	})
	return err
}

// PeerID returns only the identity verified by this node's TLS handshake.
func PeerID(conn net.Conn) (spiffeid.ID, bool) {
	c, ok := conn.(*Conn)
	if !ok || !c.ready {
		return spiffeid.ID{}, false
	}
	return c.peer, true
}

func (c *Conn) Service() model.ServiceRef          { return c.ref }
func (c *Conn) Outbound() bool                     { return c.outbound }
func (c *Conn) ViaRelay() bool                     { return c.viaRelay }
func (c *Conn) Endpoint() model.Endpoint           { return c.endpoint }
func (c *Conn) Read(b []byte) (int, error)         { return c.conn.Read(b) }
func (c *Conn) Write(b []byte) (int, error)        { return c.conn.Write(b) }
func (c *Conn) LocalAddr() net.Addr                { return c.conn.LocalAddr() }
func (c *Conn) RemoteAddr() net.Addr               { return c.conn.RemoteAddr() }
func (c *Conn) SetDeadline(t time.Time) error      { return c.conn.SetDeadline(t) }
func (c *Conn) SetReadDeadline(t time.Time) error  { return c.conn.SetReadDeadline(t) }
func (c *Conn) SetWriteDeadline(t time.Time) error { return c.conn.SetWriteDeadline(t) }

// CloseWrite shuts down the write side of the underlying connection (for
// example sending TLS close_notify) when supported.
func (c *Conn) CloseWrite() error {
	if cw, ok := c.conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return c.conn.Close()
}

// TLSState returns a TLS snapshot without exposing the mutable socket.
func (c *Conn) TLSState() tls.ConnectionState {
	if conn, ok := c.conn.(*tls.Conn); ok {
		return conn.ConnectionState()
	}
	return tls.ConnectionState{}
}
