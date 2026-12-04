package controller

import (
	"time"

	"google.golang.org/grpc"
)

// DiscoveryConfig configures pacing, timeouts, and concurrency caps for the
// embedded Discovery service. Zero values preserve existing or default settings.
type DiscoveryConfig struct {
	DefaultTypeURL      string
	HeartbeatInterval   time.Duration
	CoalesceWindow      time.Duration
	FirstRequestTimeout time.Duration
	AckTimeout          time.Duration
	MaxStreams          int
	MaxStreamsPerNode   int
}

// WithDiscovery configures the embedded Discovery service. Non-zero fields
// merge into any previously applied discovery configuration.
func WithDiscovery(cfg DiscoveryConfig) Option {
	return func(c *Config) {
		if cfg.DefaultTypeURL != "" {
			c.discovery.DefaultTypeURL = cfg.DefaultTypeURL
		}
		if cfg.HeartbeatInterval > 0 {
			c.discovery.HeartbeatInterval = cfg.HeartbeatInterval
		}
		if cfg.CoalesceWindow > 0 {
			c.discovery.CoalesceWindow = cfg.CoalesceWindow
		}
		if cfg.FirstRequestTimeout > 0 {
			c.discovery.FirstRequestTimeout = cfg.FirstRequestTimeout
		}
		if cfg.AckTimeout > 0 {
			c.discovery.AckTimeout = cfg.AckTimeout
		}
		if cfg.MaxStreams > 0 {
			c.discovery.MaxStreams = cfg.MaxStreams
		}
		if cfg.MaxStreamsPerNode > 0 {
			c.discovery.MaxStreamsPerNode = cfg.MaxStreamsPerNode
		}
	}
}

// WithGRPCRegistrars adds host-owned services to the controller server.
func WithGRPCRegistrars(registrars ...func(*grpc.Server)) Option {
	return func(c *Config) { c.grpcRegistrars = append(c.grpcRegistrars, registrars...) }
}
