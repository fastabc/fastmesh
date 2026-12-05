package model

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"slices"
	"time"
)

// HostResourceSnapshot is a compact, low-cardinality point-in-time snapshot of
// host and process resource utilization (serialized wire size <= 1 KiB).
type HostResourceSnapshot struct {
	// NodeID and Tenant are populated by the control plane upon ingestion.
	NodeID     string    `json:"node_id,omitempty"`
	Tenant     string    `json:"tenant,omitempty"`
	CapturedAt time.Time `json:"captured_at"`

	// CPU utilization and effective capacity.
	CPUPercent float64 `json:"cpu_percent"` // Host/container CPU utilization [0, 100]
	ProcessCPU float64 `json:"process_cpu"` // Current process CPU utilization [0, 100]
	CPUCores   float64 `json:"cpu_cores"`   // Effective CPU cores (cgroup-aware when limited)
	Load1      float64 `json:"load1"`
	Load5      float64 `json:"load5"`
	Load15     float64 `json:"load15"`

	// Memory utilization in bytes.
	MemTotalBytes     uint64  `json:"mem_total_bytes"`
	MemUsedBytes      uint64  `json:"mem_used_bytes"`
	MemAvailableBytes uint64  `json:"mem_available_bytes"`
	MemUsedPercent    float64 `json:"mem_used_percent"` // [0, 100]
	ProcessRSSBytes   uint64  `json:"process_rss_bytes"`

	// Network throughput and socket summary.
	NetRxBytesPerSec  uint64 `json:"net_rx_bytes_per_sec"`
	NetTxBytesPerSec  uint64 `json:"net_tx_bytes_per_sec"`
	ActiveConnections uint32 `json:"active_connections"`
	NetErrors         uint64 `json:"net_errors"`
	NetDrops          uint64 `json:"net_drops"`

	// Disk (StateDir filesystem) and file descriptor capacity.
	DiskFreeBytes  uint64 `json:"disk_free_bytes"`
	DiskTotalBytes uint64 `json:"disk_total_bytes"`
	FDUsed         uint32 `json:"fd_used"`
	FDLimit        uint32 `json:"fd_limit"`

	// Go runtime metrics.
	Goroutines   uint32 `json:"goroutines"`
	HeapAlloc    uint64 `json:"heap_alloc"`
	GCPauseP99Ns uint64 `json:"gc_pause_p99_ns"`

	// CgroupLimited indicates container cgroup CPU or memory limits were
	// detected and applied to the effective capacity fields.
	CgroupLimited bool `json:"cgroup_limited,omitempty"`
}

// Validate checks that numeric resource gauges are finite and within valid ranges.
func (s HostResourceSnapshot) Validate() error {
	if !finiteRange(s.CPUPercent, 0, 100) {
		return fmt.Errorf("%w: cpu_percent out of range [0,100]", ErrInvalid)
	}
	if !finiteMin(s.ProcessCPU, 0) {
		return fmt.Errorf("%w: process_cpu must be finite and >= 0", ErrInvalid)
	}
	if !finiteMin(s.CPUCores, 0) {
		return fmt.Errorf("%w: cpu_cores must be finite and >= 0", ErrInvalid)
	}
	if !finiteMin(s.Load1, 0) || !finiteMin(s.Load5, 0) || !finiteMin(s.Load15, 0) {
		return fmt.Errorf("%w: load averages must be finite and >= 0", ErrInvalid)
	}
	if !finiteRange(s.MemUsedPercent, 0, 100) {
		return fmt.Errorf("%w: mem_used_percent out of range [0,100]", ErrInvalid)
	}
	if s.NodeID != "" && !ExactName(s.NodeID) {
		return fmt.Errorf("%w: invalid node_id", ErrInvalid)
	}
	if s.Tenant != "" && !ExactName(s.Tenant) {
		return fmt.Errorf("%w: invalid tenant", ErrInvalid)
	}
	return nil
}

// FDUsedPercent returns file descriptor utilization in [0, 100], or 0 if FDLimit is unset.
func (s HostResourceSnapshot) FDUsedPercent() float64 {
	if s.FDLimit == 0 {
		return 0
	}
	pct := (float64(s.FDUsed) / float64(s.FDLimit)) * 100
	if pct > 100 {
		return 100
	}
	return pct
}

// DiskUsedPercent returns disk utilization in [0, 100], or 0 if DiskTotalBytes is unset.
func (s HostResourceSnapshot) DiskUsedPercent() float64 {
	if s.DiskTotalBytes == 0 {
		return 0
	}
	if s.DiskFreeBytes >= s.DiskTotalBytes {
		return 0
	}
	return (float64(s.DiskTotalBytes-s.DiskFreeBytes) / float64(s.DiskTotalBytes)) * 100
}

func finiteRange(v, lo, hi float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= lo && v <= hi
}

func finiteMin(v, lo float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= lo
}

// HostResourceCollector samples point-in-time host and process resource metrics.
// Implementations must be concurrency-safe and honor ctx cancellation.
type HostResourceCollector interface {
	Collect(ctx context.Context) (HostResourceSnapshot, error)
}

// HostResourceCollectorFunc adapts a function to HostResourceCollector.
type HostResourceCollectorFunc func(ctx context.Context) (HostResourceSnapshot, error)

func (f HostResourceCollectorFunc) Collect(ctx context.Context) (HostResourceSnapshot, error) {
	return f(ctx)
}

// GoRuntimeCollector is a zero-dependency built-in collector that samples Go
// runtime statistics (goroutines, heap allocation, GC pause P99) and effective
// GOMAXPROCS without external system libraries.
type GoRuntimeCollector struct{}

// Collect samples Go runtime metrics into a HostResourceSnapshot.
func (GoRuntimeCollector) Collect(ctx context.Context) (HostResourceSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return HostResourceSnapshot{}, err
	}
	snap := HostResourceSnapshot{
		CapturedAt: time.Now().UTC(),
		CPUCores:   float64(runtime.GOMAXPROCS(0)),
	}
	PopulateGoRuntime(&snap)
	return snap, nil
}

// PopulateGoRuntime fills the Go runtime fields (Goroutines, HeapAlloc,
// GCPauseP99Ns) on snap. Platform collectors in contrib/hostmetrics reuse this
// helper to avoid duplicating runtime sampling logic.
func PopulateGoRuntime(snap *HostResourceSnapshot) {
	if snap == nil {
		return
	}
	if g := runtime.NumGoroutine(); g > 0 {
		snap.Goroutines = uint32(g)
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	snap.HeapAlloc = ms.HeapAlloc
	snap.GCPauseP99Ns = gcPauseP99(&ms)
}

func gcPauseP99(ms *runtime.MemStats) uint64 {
	n := int(min(ms.NumGC, uint32(len(ms.PauseNs))))
	if n == 0 {
		return 0
	}
	var buf [256]uint64
	pauses := buf[:n]
	if ms.NumGC >= uint32(len(ms.PauseNs)) {
		copy(pauses, ms.PauseNs[:])
	} else {
		// PauseNs is a circular buffer indexed by (NumGC+255)%256.
		for i := range n {
			pauses[i] = ms.PauseNs[i]
		}
	}
	slices.Sort(pauses)
	idx := int(math.Ceil(0.99*float64(n))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= n {
		idx = n - 1
	}
	return pauses[idx]
}
