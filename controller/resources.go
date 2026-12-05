package controller

import (
	"time"

	"github.com/fastabc/fastmesh/model"
)

// ResourceConfig tunes the controller's pure in-memory host resource telemetry
// ring buffer. Snapshots are never persisted to store.ObjectStore.
type ResourceConfig struct {
	// TTL is how long snapshots remain valid before eviction. Defaults to 5m.
	TTL time.Duration
	// RingCapacity is the maximum number of snapshots retained per node. Defaults to 32.
	RingCapacity int
	// MaxNodes caps the number of tracked nodes in memory. Defaults to 10,000.
	MaxNodes int
}

// WithResourceTelemetry configures the controller's in-memory host resource
// telemetry ring buffer. Non-zero fields override defaults.
func WithResourceTelemetry(cfg ResourceConfig) Option {
	return func(c *Config) {
		if cfg.TTL > 0 {
			c.resources.TTL = cfg.TTL
		}
		if cfg.RingCapacity > 0 {
			c.resources.RingCapacity = cfg.RingCapacity
		}
		if cfg.MaxNodes > 0 {
			c.resources.MaxNodes = cfg.MaxNodes
		}
	}
}

// NodeResourceView is the read-only control-plane view of a node's recent host
// resource snapshots.
type NodeResourceView struct {
	NodeID    string
	Tenant    string
	Latest    model.HostResourceSnapshot
	History   []model.HostResourceSnapshot
	UpdatedAt time.Time
}

// GetNodeResources returns the latest non-expired host resource snapshot and
// chronological history for nodeID.
func (c *Controller) GetNodeResources(nodeID string) (NodeResourceView, bool) {
	if c.resources == nil || nodeID == "" {
		return NodeResourceView{}, false
	}
	hist, ok := c.resources.Get(nodeID)
	if !ok {
		return NodeResourceView{}, false
	}
	return NodeResourceView{
		NodeID:    hist.NodeID,
		Tenant:    hist.Tenant,
		Latest:    hist.Latest,
		History:   hist.History,
		UpdatedAt: hist.UpdatedAt,
	}, true
}

// ListTenantResources returns the latest non-expired host resource snapshot
// for every active reporting node in tenant, sorted by NodeID.
func (c *Controller) ListTenantResources(tenant string) []model.HostResourceSnapshot {
	if c.resources == nil {
		return nil
	}
	return c.resources.ListTenant(tenant)
}
