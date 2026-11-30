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
// mesh connections. Pass WithHTTPVersion to construct a pooled client before a
// plan arrives and enforce the declared port protocol on each request.
// The caller owns the standard transport's idle lifecycle.
func (n *Node) HTTPClient(service ServiceRef, opts ...HTTPClientOption) *http.Client {
	var cfg httpClientConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.version != HTTPAuto {
		protocol, ok := httpVersionProtocol(cfg.version)
		if !ok {
			return &http.Client{Transport: errRoundTripper{err: ErrProtocolMismatch}}
		}
		transport := n.httpTransport(service, protocol)
		return &http.Client{Transport: &protocolTransport{Transport: transport, node: n, ref: service, protocol: protocol}}
	}
	protocol := model.ProtocolHTTP
	if p := n.runtime.CurrentPlan(); p != nil {
		if out := n.runtime.Outbound(p, service); out != nil && out.Port.Protocol == model.ProtocolGRPC {
			protocol = model.ProtocolGRPC
		}
	}
	return &http.Client{Transport: n.httpTransport(service, protocol)}
}

func httpVersionProtocol(v HTTPVersion) (string, bool) {
	switch v {
	case HTTP1:
		return model.ProtocolHTTP, true
	case HTTP2:
		return model.ProtocolGRPC, true
	default:
		return "", false
	}
}

type errRoundTripper struct{ err error }

func (e errRoundTripper) RoundTrip(*http.Request) (*http.Response, error) { return nil, e.err }

type protocolTransport struct {
	*http.Transport
	node     *Node
	ref      ServiceRef
	protocol string
}

func (t *protocolTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	p := t.node.runtime.CurrentPlan()
	if !dataplane.Fresh(p) {
		return nil, ErrPlanUnavailable
	}
	out := t.node.runtime.Outbound(p, t.ref)
	if out == nil {
		return nil, ErrServiceUnavailable
	}
	if out.Port.Protocol != t.protocol {
		return nil, ErrProtocolMismatch
	}
	return t.Transport.RoundTrip(req)
}

func (n *Node) httpTransport(ref ServiceRef, protocol string) *http.Transport {
	protocols := new(http.Protocols)
	protocols.SetHTTP1(protocol == model.ProtocolHTTP)
	protocols.SetUnencryptedHTTP2(protocol == model.ProtocolGRPC)
	dial := func(ctx context.Context, _, _ string) (net.Conn, error) { return n.Dial(ctx, ref) }
	return &http.Transport{Protocols: protocols, DialContext: dial, DialTLSContext: dial}
}
