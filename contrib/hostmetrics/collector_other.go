//go:build !linux && !darwin && !windows

package hostmetrics

import (
	"context"
	"runtime"
	"time"

	"github.com/fastabc/fastmesh/model"
)

type platformState struct{}

func (c *Collector) collectPlatform(_ context.Context, _ time.Time, snap *model.HostResourceSnapshot) error {
	snap.CPUCores = float64(runtime.NumCPU())
	return nil
}
