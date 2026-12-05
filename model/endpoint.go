package model

import (
	"net/netip"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

const (
	EndpointKind      = "mesh.Endpoint"
	MaxRelaySlotBytes = 128
)

type Endpoint struct {
	Tenant         string            `json:"tenant"`
	Service        string            `json:"service"`
	Port           string            `json:"port"`
	InstanceID     string            `json:"instance_id"`
	Owner          spiffeid.ID       `json:"owner"`
	// Address is the direct IP:port reachable within the same network/cell.
	// NAT-behind providers may leave Address zero when RelayAddrs + RelaySlot are set.
	Address        netip.AddrPort    `json:"address,omitempty"`
	RelayAddrs     []string          `json:"relay_addrs,omitempty"`
	RelaySlot      string            `json:"relay_slot,omitempty"`
	Ready          bool              `json:"ready"`
	Serving        bool              `json:"serving,omitempty"`
	Terminating    bool              `json:"terminating,omitempty"`
	LeaseExpiresAt time.Time         `json:"lease_expires_at"`
	Generation     uint64            `json:"generation"`
	Cell           string            `json:"cell,omitempty"`
	Labels         map[string]string `json:"labels,omitempty"`
}

// HasDirectAddr reports whether e advertises a valid concrete direct IP:port.
func (e Endpoint) HasDirectAddr() bool {
	return e.Address.IsValid() && e.Address.Port() != 0 &&
		!e.Address.Addr().IsUnspecified() && !e.Address.Addr().IsMulticast()
}

// HasRelayPath reports whether e advertises at least one relay address and a
// valid canonical relay slot.
func (e Endpoint) HasRelayPath() bool {
	if len(e.RelayAddrs) == 0 || !ValidRelaySlot(e.RelaySlot) {
		return false
	}
	for _, addr := range e.RelayAddrs {
		if addr == "" {
			return false
		}
	}
	return true
}

// ValidRelaySlot validates a canonical relay slot identifier ([a-z0-9._/-], max 128B).
func ValidRelaySlot(slot string) bool {
	if len(slot) == 0 || len(slot) > MaxRelaySlotBytes {
		return false
	}
	for i := 0; i < len(slot); i++ {
		c := slot[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '/' || c == '-' {
			continue
		}
		return false
	}
	return true
}
