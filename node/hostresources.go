package node

import (
	"context"
	"fmt"
	"math"
	"time"

	telemetryv1 "github.com/fastabc/fastmesh/internal/api/telemetry/v1"
	"github.com/fastabc/fastmesh/model"
)

const (
	defaultHostResourceInterval         = 15 * time.Second
	defaultHostResourceSampleInterval   = 500 * time.Millisecond
	defaultHostResourceHighWaterPercent = 85.0
	defaultHostResourceEdgeCooldown     = 2 * time.Second
	defaultHostResourceRPCTimeout       = 5 * time.Second
	minHostResourceSampleInterval       = 10 * time.Millisecond
)

// HostResourceReporterConfig configures periodic and high-water edge-triggered
// host resource telemetry reporting over the Node's shared ControlConn().
type HostResourceReporterConfig struct {
	// Interval is the periodic reporting cadence. Defaults to 15s.
	Interval time.Duration
	// SampleInterval is how frequently the collector is sampled to detect
	// high-water edge crossings within 1s. Defaults to 500ms (clamped to <= Interval).
	SampleInterval time.Duration
	// HighWaterPercent triggers an immediate edge-triggered report when host CPU,
	// memory, or file descriptor utilization rises to or above this percentage.
	// Defaults to 85.
	HighWaterPercent float64
	// EdgeCooldown bounds consecutive edge-triggered reports on rapid oscillation.
	// Defaults to 2s.
	EdgeCooldown time.Duration
	// RPCTimeout bounds each ReportHostResources unary RPC. Defaults to 5s.
	RPCTimeout time.Duration
}

// DefaultHostResourceReporterConfig returns the recommended host resource
// reporter configuration (15s periodic, 500ms edge sampling, 85% high-water).
func DefaultHostResourceReporterConfig() HostResourceReporterConfig {
	return HostResourceReporterConfig{
		Interval:         defaultHostResourceInterval,
		SampleInterval:   defaultHostResourceSampleInterval,
		HighWaterPercent: defaultHostResourceHighWaterPercent,
		EdgeCooldown:     defaultHostResourceEdgeCooldown,
		RPCTimeout:       defaultHostResourceRPCTimeout,
	}
}

type hostResourceReporterConfig struct {
	collector model.HostResourceCollector
	cfg       HostResourceReporterConfig
}

// WithHostResourceReporter enables periodic and high-water edge-triggered host
// resource reporting over the Node's shared SPIFFE mTLS ControlConn().
// If collector is nil, the built-in zero-dependency model.GoRuntimeCollector is used.
func WithHostResourceReporter(collector model.HostResourceCollector, cfg HostResourceReporterConfig) Option {
	return func(c *Config) error {
		if math.IsNaN(cfg.HighWaterPercent) || math.IsInf(cfg.HighWaterPercent, 0) || cfg.HighWaterPercent < 0 || cfg.HighWaterPercent > 100 {
			return fmt.Errorf("node: invalid host resource high_water_percent %v", cfg.HighWaterPercent)
		}
		if collector == nil {
			collector = model.GoRuntimeCollector{}
		}
		c.hostResourceReporter = &hostResourceReporterConfig{
			collector: collector,
			cfg:       normalizeHostResourceReporterConfig(cfg),
		}
		return nil
	}
}

func normalizeHostResourceReporterConfig(cfg HostResourceReporterConfig) HostResourceReporterConfig {
	if cfg.Interval <= 0 {
		cfg.Interval = defaultHostResourceInterval
	}
	if cfg.SampleInterval <= 0 {
		cfg.SampleInterval = defaultHostResourceSampleInterval
	}
	if cfg.SampleInterval > cfg.Interval {
		cfg.SampleInterval = cfg.Interval
	}
	if cfg.SampleInterval < minHostResourceSampleInterval {
		cfg.SampleInterval = minHostResourceSampleInterval
	}
	if cfg.HighWaterPercent == 0 {
		cfg.HighWaterPercent = defaultHostResourceHighWaterPercent
	}
	if cfg.EdgeCooldown <= 0 {
		cfg.EdgeCooldown = defaultHostResourceEdgeCooldown
	}
	if cfg.RPCTimeout <= 0 {
		cfg.RPCTimeout = defaultHostResourceRPCTimeout
	}
	return cfg
}

// LastHostResources returns the most recently collected host resource snapshot,
// if the host resource reporter has sampled at least once.
func (n *Node) LastHostResources() (model.HostResourceSnapshot, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.hasLastHostRes {
		return model.HostResourceSnapshot{}, false
	}
	return n.lastHostRes, true
}

func (n *Node) setLastHostResources(snap model.HostResourceSnapshot) {
	n.mu.Lock()
	n.lastHostRes = snap
	n.hasLastHostRes = true
	n.mu.Unlock()
}

func (n *Node) startHostResourceReporter(recipient model.NodeIdentity) {
	rc := n.cfg.hostResourceReporter
	if rc == nil || rc.collector == nil {
		return
	}
	n.hrWG.Add(1)
	go func() {
		defer n.hrWG.Done()
		n.runHostResourceReporter(n.ctx, recipient, rc.collector, rc.cfg)
	}()
}

func (n *Node) runHostResourceReporter(ctx context.Context, recipient model.NodeIdentity, collector model.HostResourceCollector, cfg HostResourceReporterConfig) {
	client := telemetryv1.NewTelemetryServiceClient(n.ControlConn())
	var (
		lastReport     time.Time
		lastEdgeReport time.Time
		wasHigh        bool
	)

	sampleAndMaybeReport := func(forcePeriodic bool) {
		sampleCtx, cancelSample := context.WithTimeout(ctx, cfg.RPCTimeout)
		snap, err := collector.Collect(sampleCtx)
		cancelSample()
		if err != nil {
			return
		}
		now := time.Now().UTC()
		if snap.CapturedAt.IsZero() {
			snap.CapturedAt = now
		}
		snap.NodeID = recipient.NodeID
		snap.Tenant = recipient.Tenant
		if err := snap.Validate(); err != nil {
			return
		}
		n.setLastHostResources(snap)

		high := isHostResourceHighWater(snap, cfg.HighWaterPercent)
		risingEdge := high && !wasHigh && (lastEdgeReport.IsZero() || now.Sub(lastEdgeReport) >= cfg.EdgeCooldown)
		periodicDue := forcePeriodic || lastReport.IsZero() || now.Sub(lastReport) >= cfg.Interval
		wasHigh = high

		if !risingEdge && !periodicDue {
			return
		}
		rpcCtx, cancelRPC := context.WithTimeout(ctx, cfg.RPCTimeout)
		_, err = client.ReportHostResources(rpcCtx, &telemetryv1.ReportHostResourcesRequest{
			NodeId:        recipient.NodeID,
			Snapshot:      telemetryv1.ToProto(snap),
			EdgeTriggered: risingEdge,
		})
		cancelRPC()
		if err == nil {
			lastReport = now
			if risingEdge {
				lastEdgeReport = now
			}
		}
	}

	// Emit an initial snapshot promptly on startup.
	sampleAndMaybeReport(true)

	ticker := time.NewTicker(cfg.SampleInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sampleAndMaybeReport(false)
		}
	}
}

func isHostResourceHighWater(snap model.HostResourceSnapshot, threshold float64) bool {
	return snap.CPUPercent >= threshold ||
		snap.MemUsedPercent >= threshold ||
		snap.FDUsedPercent() >= threshold
}
