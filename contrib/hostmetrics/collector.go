package hostmetrics

import (
	"context"
	"sync"
	"time"

	"github.com/fastabc/fastmesh/model"
)

// Config configures the cross-platform host resource collector.
type Config struct {
	// DiskPath is the filesystem path checked for disk capacity and free bytes
	// (typically the Node's StateDir). Defaults to ".".
	DiskPath string
}

// Collector samples host, container (cgroup v1/v2 on Linux), process, and Go
// runtime resource utilization into compact model.HostResourceSnapshot values.
type Collector struct {
	cfg      Config
	mu       sync.Mutex
	platform platformState
}

// Default returns a Collector with default settings.
func Default() *Collector {
	return New(Config{})
}

// New returns a Collector configured with cfg.
func New(cfg Config) *Collector {
	if cfg.DiskPath == "" {
		cfg.DiskPath = "."
	}
	return &Collector{cfg: cfg}
}

// Collect samples host and process resource metrics.
func (c *Collector) Collect(ctx context.Context) (model.HostResourceSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return model.HostResourceSnapshot{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now().UTC()
	snap := model.HostResourceSnapshot{
		CapturedAt: now,
	}
	if err := c.collectPlatform(ctx, now, &snap); err != nil {
		return model.HostResourceSnapshot{}, err
	}
	model.PopulateGoRuntime(&snap)
	return snap, nil
}
