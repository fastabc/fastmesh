package dataplane

import (
	"context"
	"net"
)

// Transport abstracts underlay network dialing and listening beneath
// FastMesh's mandatory SPIFFE mTLS handshake, owner identity verification,
// circuit breaking, and connection admission.
type Transport interface {
	DialContext(ctx context.Context, network, addr string) (net.Conn, error)
	Listen(ctx context.Context, network, addr string) (net.Listener, error)
}

type stdTransport struct{}

func (stdTransport) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, network, addr)
}

func (stdTransport) Listen(ctx context.Context, network, addr string) (net.Listener, error) {
	return (&net.ListenConfig{}).Listen(ctx, network, addr)
}
