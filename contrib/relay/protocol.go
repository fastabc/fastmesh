// Package relay implements FastMesh's stateless HTTP/2 full-duplex blind relay
// with dual-layer SPIFFE mTLS, half-close propagation, and host quota hooks.
package relay

import (
	"errors"
	"net/url"
	"strings"

	"github.com/fastabc/fastmesh/model"
)

const (
	PathListen = "/fastmesh.relay.v1/listen"
	PathDial   = "/fastmesh.relay.v1/dial"
	PathAccept = "/fastmesh.relay.v1/accept"

	HeaderSlot        = "X-Fastmesh-Slot"
	HeaderOwner       = "X-Fastmesh-Owner"
	HeaderSession     = "X-Fastmesh-Session"
	HeaderRelayReason = "X-Fastmesh-Relay-Reason"
)

type controlMessage struct {
	Type      string `json:"type"` // "accept" | "ping" | "drain"
	SessionID string `json:"session_id,omitempty"`
	PeerID    string `json:"peer_id,omitempty"`
}

// ParseRelayTarget decodes a canonical relay:// target URI encoded by
// FastMesh's Smart Dialer.
func ParseRelayTarget(raw string) (owner, slot string, relayAddrs []string, err error) {
	if !strings.HasPrefix(raw, "relay://") {
		return "", "", nil, errors.New("relay: invalid relay target scheme")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", "", nil, err
	}
	slot = strings.TrimPrefix(u.Host+u.Path, "/")
	if !model.ValidRelaySlot(slot) {
		return "", "", nil, errors.New("relay: invalid relay slot")
	}
	q := u.Query()
	owner = q.Get("owner")
	if owner == "" {
		return "", "", nil, errors.New("relay: missing owner in relay target")
	}
	relayAddrs = q["relay"]
	return owner, slot, relayAddrs, nil
}
