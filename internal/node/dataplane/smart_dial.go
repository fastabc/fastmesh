package dataplane

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/url"
	"time"

	"github.com/fastabc/fastmesh/model"
)

// ErrNoReachablePath is returned when an endpoint has neither a valid direct
// address nor a valid relay path.
var ErrNoReachablePath = errors.New("fastmesh: endpoint has no reachable direct or relay path")

// encodeRelayTarget encodes the target owner, slot, and candidate relay
// addresses into a canonical relay:// URI passed to Transport.DialContext.
func encodeRelayTarget(owner, slot string, relayAddrs []string) string {
	q := url.Values{}
	q.Set("owner", owner)
	for _, addr := range relayAddrs {
		q.Add("relay", addr)
	}
	return "relay://" + slot + "?" + q.Encode()
}

// dialEndpointUnderlay selects direct TCP vs. relay underlay based on cell
// locality and endpoint path availability:
//   - Same cell (or unknown cell) with direct addr: try direct TCP first with a
//     bounded fast-probe timeout; if direct fails and relay paths exist, fall
//     back seamlessly to relay.
//   - Cross cell or NAT-behind (no direct addr): dial relay directly.
func (r *Runtime) dialEndpointUnderlay(ctx context.Context, localCell string, ep model.Endpoint, connectTimeout time.Duration) (net.Conn, bool, error) {
	if connectTimeout <= 0 {
		connectTimeout = r.timeout
	}
	preferDirect := ep.HasDirectAddr() && (ep.Cell == "" || ep.Cell == localCell || !ep.HasRelayPath())

	if preferDirect {
		directTimeout := min(connectTimeout/2, 1500*time.Millisecond)
		if !ep.HasRelayPath() {
			directTimeout = connectTimeout
		}
		if directTimeout <= 0 {
			directTimeout = connectTimeout
		}
		dctx, cancel := context.WithTimeout(ctx, directTimeout)
		conn, err := r.underlay().DialContext(dctx, "tcp", ep.Address.String())
		cancel()
		if err == nil {
			return conn, false, nil
		}
		if !ep.HasRelayPath() || ctx.Err() != nil {
			return nil, false, err
		}
		// Same-cell direct attempt failed (e.g. firewall/VLAN); fall back to relay.
	}

	if !ep.HasRelayPath() {
		return nil, false, ErrNoReachablePath
	}
	relayTarget := encodeRelayTarget(ep.Owner.String(), ep.RelaySlot, ep.RelayAddrs)
	conn, err := r.underlay().DialContext(ctx, "relay", relayTarget)
	if err != nil {
		return nil, true, err
	}
	return conn, true, nil
}

func (r *Runtime) dialEndpointMTLS(ctx context.Context, localCell string, ep model.Endpoint, tlsCfg *tls.Config, connectTimeout time.Duration) (net.Conn, bool, error) {
	raw, viaRelay, err := r.dialEndpointUnderlay(ctx, localCell, ep, connectTimeout)
	if err != nil {
		return nil, viaRelay, err
	}
	tlsConn := tls.Client(raw, tlsCfg)
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		_ = raw.Close()
		return nil, viaRelay, err
	}
	return tlsConn, viaRelay, nil
}
