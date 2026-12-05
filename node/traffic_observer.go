package node

import "github.com/fastabc/fastmesh/internal/node/dataplane"

// TrafficEvent captures per-request or per-connection data-plane telemetry
// emitted synchronously after releasing internal runtime locks.
type TrafficEvent = dataplane.TrafficEvent

// TrafficObserver receives per-request/connection data-plane telemetry events.
// Implementations must be concurrency safe and return promptly.
type TrafficObserver = dataplane.TrafficObserver

// WithTrafficObserver configures a TrafficObserver on the Node.
func WithTrafficObserver(o TrafficObserver) Option {
	return func(c *Config) error {
		c.TrafficObserver = o
		return nil
	}
}
