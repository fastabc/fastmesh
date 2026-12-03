package node

import (
	"context"
	"errors"
	"net"
	"net/http"

	"github.com/fastabc/fastmesh/internal/node/dataplane"
	"github.com/fastabc/fastmesh/model"
)

// HTTPVersion selects the HTTP wire protocol carried over mesh mTLS.
type HTTPVersion uint8

const (
	// HTTPAuto selects HTTP/1.1 or unencrypted HTTP/2 from the active plan.
	HTTPAuto HTTPVersion = iota
	// HTTP1 pins the client to HTTP/1.1 for "http" service ports.
	HTTP1
	// HTTP2 pins the client to h2c over mesh mTLS for "grpc" service ports.
	HTTP2
)

// HTTPClientOption configures a mesh-scoped HTTP client.
type HTTPClientOption func(*httpClientConfig)

type httpClientConfig struct {
	version HTTPVersion
}

// WithHTTPVersion pins the client transport independently of plan timing and
// enforces port protocol compatibility on every RoundTrip.
func WithHTTPVersion(v HTTPVersion) HTTPClientOption {
	return func(c *httpClientConfig) { c.version = v }
}

// ServeHTTP binds an HTTP-only listener and serves handler after per-request
// authorization. Close the returned listener to unpublish the endpoint.
func (n *Node) ServeHTTP(ctx context.Context, service ServiceRef, handler http.Handler) (*Listener, error) {
	if handler == nil {
		return nil, errors.New("mesh node: HTTP handler required")
	}
	l, err := n.listen(ctx, service, true)
	if err != nil {
		return nil, err
	}
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	server := &http.Server{Protocols: protocols, Handler: n.runtime.HTTPHandler(service, handler), ConnContext: dataplane.PeerContext, ReadHeaderTimeout: n.cfg.ConnectTimeout}
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		_ = l.Close()
		return nil, net.ErrClosed
	}
	l.httpServer = server
	n.mu.Unlock()
	go func() { _ = server.Serve(l.listener) }()
	return l, nil
}

// HTTPClient is scoped to service; both HTTP and HTTPS URLs use authenticated
// mesh connections. HTTPAuto dynamically selects HTTP/1.1 or h2c from the
// active plan on each request and rejects non-HTTP/gRPC ports. Pass
// WithHTTPVersion to pin HTTP/1.1 or h2c explicitly.
// The caller owns the standard transport's idle lifecycle.
func (n *Node) HTTPClient(service ServiceRef, opts ...HTTPClientOption) *http.Client {
	var cfg httpClientConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.version != HTTPAuto && cfg.version != HTTP1 && cfg.version != HTTP2 {
		return &http.Client{Transport: errRoundTripper{err: ErrProtocolMismatch}}
	}
	tr := &autoTransport{
		node: n,
		ref:  service,
		ver:  cfg.version,
	}
	if cfg.version != HTTP2 {
		tr.h1 = n.httpTransport(service, model.ProtocolHTTP)
	}
	if cfg.version != HTTP1 {
		tr.h2 = n.httpTransport(service, model.ProtocolGRPC)
	}
	return &http.Client{Transport: tr}
}

type errRoundTripper struct{ err error }

func (e errRoundTripper) RoundTrip(*http.Request) (*http.Response, error) { return nil, e.err }

type autoTransport struct {
	node *Node
	ref  ServiceRef
	ver  HTTPVersion
	h1   *http.Transport
	h2   *http.Transport
}

func (t *autoTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	p := t.node.runtime.CurrentPlan()
	if !dataplane.Fresh(p) {
		return nil, ErrPlanUnavailable
	}
	out := t.node.runtime.Outbound(p, t.ref)
	if out == nil {
		return nil, ErrServiceUnavailable
	}
	switch out.Port.Protocol {
	case model.ProtocolHTTP:
		if t.ver == HTTP2 {
			return nil, ErrProtocolMismatch
		}
		return t.h1.RoundTrip(req)
	case model.ProtocolGRPC:
		if t.ver == HTTP1 {
			return nil, ErrProtocolMismatch
		}
		return t.h2.RoundTrip(req)
	default:
		return nil, ErrProtocolMismatch
	}
}

func (t *autoTransport) CloseIdleConnections() {
	if t.h1 != nil {
		t.h1.CloseIdleConnections()
	}
	if t.h2 != nil {
		t.h2.CloseIdleConnections()
	}
}

func (n *Node) httpTransport(ref ServiceRef, protocol string) *http.Transport {
	protocols := new(http.Protocols)
	protocols.SetHTTP1(protocol == model.ProtocolHTTP)
	protocols.SetUnencryptedHTTP2(protocol == model.ProtocolGRPC)
	dial := func(ctx context.Context, _, _ string) (net.Conn, error) { return n.Dial(ctx, ref) }
	return &http.Transport{Protocols: protocols, DialContext: dial, DialTLSContext: dial}
}
