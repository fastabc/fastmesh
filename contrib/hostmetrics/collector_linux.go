//go:build linux

package hostmetrics

import (
	"context"
	"math"
	"os"
	"runtime"
	"time"

	"github.com/fastabc/fastmesh/model"
	"golang.org/x/sys/unix"
)

const linuxClockTicksPerSec = 100.0

type platformState struct {
	hasPrevCPU      bool
	prevCPU         procCPUStat
	hasPrevCgroup   bool
	prevCgroupUsec  uint64
	prevCgroupAt    time.Time
	hasPrevProc     bool
	prevProcTicks   uint64
	prevProcAt      time.Time
	hasPrevNet      bool
	prevNet         procNetCounters
	prevNetAt       time.Time
}

func (c *Collector) collectPlatform(_ context.Context, now time.Time, snap *model.HostResourceSnapshot) error {
	hostCores := float64(runtime.NumCPU())
	snap.CPUCores = hostCores

	// Host memory from /proc/meminfo.
	var hostMemTotal uint64
	if f, err := os.Open("/proc/meminfo"); err == nil {
		if total, avail, ok := parseProcMeminfo(f); ok {
			hostMemTotal = total
			snap.MemTotalBytes = total
			snap.MemAvailableBytes = avail
			if total >= avail {
				snap.MemUsedBytes = total - avail
			}
			if total > 0 {
				snap.MemUsedPercent = clampPercent(float64(snap.MemUsedBytes) / float64(total) * 100)
			}
		}
		_ = f.Close()
	}

	// Detect container cgroup v2/v1 limits and override effective capacity when constrained.
	cg := detectCgroupLimits("/sys/fs/cgroup", "/proc/self/cgroup", hostCores, hostMemTotal)
	if cg.cpuLimited && cg.cpuCores > 0 {
		snap.CPUCores = cg.cpuCores
		snap.CgroupLimited = true
	}
	if cg.memLimited && cg.memLimitBytes > 0 {
		snap.CgroupLimited = true
		snap.MemTotalBytes = cg.memLimitBytes
		if cg.hasMemUsage {
			used := cg.memUsedBytes
			if used > cg.memLimitBytes {
				used = cg.memLimitBytes
			}
			snap.MemUsedBytes = used
			snap.MemAvailableBytes = cg.memLimitBytes - used
			snap.MemUsedPercent = clampPercent(float64(used) / float64(cg.memLimitBytes) * 100)
		}
	}

	// CPU utilization: prefer cgroup usage delta when CPU-limited, otherwise /proc/stat delta.
	usedCgroupCPU := false
	if cg.cpuLimited && cg.hasCPUUsage && cg.cpuCores > 0 {
		if c.platform.hasPrevCgroup {
			elapsedUsec := float64(now.Sub(c.platform.prevCgroupAt).Microseconds())
			if elapsedUsec > 0 && cg.cpuUsageUsec >= c.platform.prevCgroupUsec {
				deltaUsec := float64(cg.cpuUsageUsec - c.platform.prevCgroupUsec)
				snap.CPUPercent = clampPercent((deltaUsec / (elapsedUsec * cg.cpuCores)) * 100)
			}
		}
		c.platform.hasPrevCgroup = true
		c.platform.prevCgroupUsec = cg.cpuUsageUsec
		c.platform.prevCgroupAt = now
		usedCgroupCPU = true
	}
	if !usedCgroupCPU {
		if f, err := os.Open("/proc/stat"); err == nil {
			if cur, ok := parseProcStat(f); ok {
				if c.platform.hasPrevCPU && cur.total > c.platform.prevCPU.total {
					dTotal := cur.total - c.platform.prevCPU.total
					var dIdle uint64
					if cur.idle >= c.platform.prevCPU.idle {
						dIdle = cur.idle - c.platform.prevCPU.idle
					}
					if dTotal > 0 && dTotal >= dIdle {
						snap.CPUPercent = clampPercent(float64(dTotal-dIdle) / float64(dTotal) * 100)
					}
				}
				c.platform.hasPrevCPU = true
				c.platform.prevCPU = cur
			}
			_ = f.Close()
		}
	}

	// Process CPU utilization from /proc/self/stat.
	if raw, err := os.ReadFile("/proc/self/stat"); err == nil {
		if ticks, ok := parseProcSelfStatCPUTicks(string(raw)); ok {
			if c.platform.hasPrevProc && ticks >= c.platform.prevProcTicks {
				elapsed := now.Sub(c.platform.prevProcAt).Seconds()
				if elapsed > 0 && snap.CPUCores > 0 {
					cpuSec := float64(ticks-c.platform.prevProcTicks) / linuxClockTicksPerSec
					snap.ProcessCPU = clampPercent((cpuSec / (elapsed * snap.CPUCores)) * 100)
				}
			}
			c.platform.hasPrevProc = true
			c.platform.prevProcTicks = ticks
			c.platform.prevProcAt = now
		}
	}

	// Process RSS from /proc/self/status.
	if f, err := os.Open("/proc/self/status"); err == nil {
		snap.ProcessRSSBytes = parseProcSelfStatusRSS(f)
		_ = f.Close()
	}

	// Load averages from /proc/loadavg.
	if raw, err := os.ReadFile("/proc/loadavg"); err == nil {
		if l1, l5, l15, ok := parseProcLoadavg(string(raw)); ok {
			snap.Load1, snap.Load5, snap.Load15 = l1, l5, l15
		}
	}

	// Network throughput, errors, drops from /proc/net/dev.
	if f, err := os.Open("/proc/net/dev"); err == nil {
		cur := parseProcNetDev(f)
		_ = f.Close()
		snap.NetErrors = cur.errors
		snap.NetDrops = cur.drops
		if c.platform.hasPrevNet {
			elapsed := now.Sub(c.platform.prevNetAt).Seconds()
			if elapsed > 0 {
				if cur.rxBytes >= c.platform.prevNet.rxBytes {
					snap.NetRxBytesPerSec = uint64(float64(cur.rxBytes-c.platform.prevNet.rxBytes) / elapsed)
				}
				if cur.txBytes >= c.platform.prevNet.txBytes {
					snap.NetTxBytesPerSec = uint64(float64(cur.txBytes-c.platform.prevNet.txBytes) / elapsed)
				}
			}
		}
		c.platform.hasPrevNet = true
		c.platform.prevNet = cur
		c.platform.prevNetAt = now
	}

	// Active established TCP sockets.
	var conns uint32
	if f, err := os.Open("/proc/net/tcp"); err == nil {
		conns += countEstablishedTCP(f)
		_ = f.Close()
	}
	if f, err := os.Open("/proc/net/tcp6"); err == nil {
		conns += countEstablishedTCP(f)
		_ = f.Close()
	}
	snap.ActiveConnections = conns

	// Disk usage for StateDir / DiskPath.
	var st unix.Statfs_t
	if err := unix.Statfs(c.cfg.DiskPath, &st); err == nil && st.Bsize > 0 {
		bsize := uint64(st.Bsize)
		snap.DiskTotalBytes = st.Blocks * bsize
		snap.DiskFreeBytes = st.Bavail * bsize
	}

	// File descriptors.
	if entries, err := os.ReadDir("/proc/self/fd"); err == nil {
		snap.FDUsed = uint32(len(entries))
	}
	var rl unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_NOFILE, &rl); err == nil {
		if rl.Cur > math.MaxUint32 {
			snap.FDLimit = math.MaxUint32
		} else {
			snap.FDLimit = uint32(rl.Cur)
		}
	}

	return nil
}
