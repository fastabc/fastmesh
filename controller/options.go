package controller

import (
	"github.com/fastabc/fastmesh/controller/discovery"
	"google.golang.org/grpc"
)

// WithDiscovery configures the embedded Discovery service without clobbering
// fields set by orthogonal options such as WithBuilder.
func WithDiscovery(cfg discovery.Config) Option {
	return func(c *Config) {
		if cfg.Authorize != nil {
			c.discovery.Authorize = cfg.Authorize
		}
		if cfg.Watch != nil {
			c.discovery.Watch = cfg.Watch
		}
		if cfg.Builder != nil {
			c.discovery.Builder = cfg.Builder
		}
		if cfg.DefaultTypeURL != "" {
			c.discovery.DefaultTypeURL = cfg.DefaultTypeURL
		}
		if cfg.HeartbeatInterval > 0 {
			c.discovery.HeartbeatInterval = cfg.HeartbeatInterval
		}
		if cfg.CoalesceWindow > 0 {
			c.discovery.CoalesceWindow = cfg.CoalesceWindow
		}
		if cfg.Metrics != nil {
			c.discovery.Metrics = cfg.Metrics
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

// WithBuilder installs the product compiler/codec for non-mesh TypeURLs.
func WithBuilder(builder discovery.Builder) Option {
	return func(c *Config) { c.discovery.Builder = builder }
}
