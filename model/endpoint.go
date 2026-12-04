package model

import (
	"net/netip"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

const EndpointKind = "mesh.Endpoint"

type Endpoint struct {
	Tenant         string            `json:"tenant"`
	Service        string            `json:"service"`
	Port           string            `json:"port"`
	InstanceID     string            `json:"instance_id"`
	Owner          spiffeid.ID       `json:"owner"`
	Address        netip.AddrPort    `json:"address"`
	Ready          bool              `json:"ready"`
	Serving        bool              `json:"serving,omitempty"`
	Terminating    bool              `json:"terminating,omitempty"`
	LeaseExpiresAt time.Time         `json:"lease_expires_at"`
	Generation     uint64            `json:"generation"`
	Cell           string            `json:"cell,omitempty"`
	Labels         map[string]string `json:"labels,omitempty"`
}
