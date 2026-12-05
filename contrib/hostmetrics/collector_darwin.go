//go:build darwin

package hostmetrics

import (
	"context"
	"encoding/binary"
	"math"
	"os"
	"runtime"
	"time"

	"github.com/fastabc/fastmesh/model"
	"golang.org/x/sys/unix"
)

type platformState struct {
	hasPrevProc   bool
	prevProcCPU   time.Duration
	prevProcAt    time.Time
}

func (c *Collector) collectPlatform(_ context.Context, now time.Time, snap *model.HostResourceSnapshot) error {
	cores := float64(runtime.NumCPU())
	if n, err := unix.SysctlUint32("hw.logicalcpu"); err == nil && n > 0 {
		cores = float64(n)
	}
	snap.CPUCores = cores

	// Load averages via vm.loadavg (struct loadavg { uint32 ldavg[3]; long fscale; }).
	if raw, err := unix.SysctlRaw("vm.loadavg"); err == nil {
		if l1, l5, l15, ok := parseDarwinLoadavg(raw); ok {
			snap.Load1, snap.Load5, snap.Load15 = l1, l5, l15
		}
	}

	// Process CPU and RSS via getrusage(RUSAGE_SELF).
	var ru unix.Rusage
	if err := unix.Getrusage(unix.RUSAGE_SELF, &ru); err == nil {
		if ru.Maxrss > 0 {
			snap.ProcessRSSBytes = uint64(ru.Maxrss)
		}
		procCPU := time.Duration(ru.Utime.Sec)*time.Second + time.Duration(ru.Utime.Usec)*time.Microsecond +
			time.Duration(ru.Stime.Sec)*time.Second + time.Duration(ru.Stime.Usec)*time.Microsecond
		if c.platform.hasPrevProc && procCPU >= c.platform.prevProcCPU {
			elapsed := now.Sub(c.platform.prevProcAt).Seconds()
			if elapsed > 0 && cores > 0 {
				delta := (procCPU - c.platform.prevProcCPU).Seconds()
				snap.ProcessCPU = clampPercent((delta / (elapsed * cores)) * 100)
			}
		}
		c.platform.hasPrevProc = true
		c.platform.prevProcCPU = procCPU
		c.platform.prevProcAt = now
	}

	// Host CPU utilization estimate (pure Go, CGO-free) derived from 1-min load
	// normalized by logical CPU cores, floored by measured process CPU.
	if cores > 0 {
		est := clampPercent((snap.Load1 / cores) * 100)
		if snap.ProcessCPU > est {
			est = snap.ProcessCPU
		}
		snap.CPUPercent = est
	}

	// Memory total via hw.memsize; free/available estimated via vm.page_free_count if exposed.
	if total, err := unix.SysctlUint64("hw.memsize"); err == nil && total > 0 {
		snap.MemTotalBytes = total
		pageSize := uint64(os.Getpagesize())
		if freePages, err := unix.SysctlUint32("vm.page_free_count"); err == nil && freePages > 0 {
			avail := uint64(freePages) * pageSize
			if avail > total {
				avail = total
			}
			snap.MemAvailableBytes = avail
			snap.MemUsedBytes = total - avail
			snap.MemUsedPercent = clampPercent(float64(snap.MemUsedBytes) / float64(total) * 100)
		} else if snap.ProcessRSSBytes > 0 && snap.ProcessRSSBytes <= total {
			snap.MemUsedBytes = snap.ProcessRSSBytes
			snap.MemAvailableBytes = total - snap.ProcessRSSBytes
			snap.MemUsedPercent = clampPercent(float64(snap.MemUsedBytes) / float64(total) * 100)
		}
	}

	// Disk usage for DiskPath.
	var st unix.Statfs_t
	if err := unix.Statfs(c.cfg.DiskPath, &st); err == nil && st.Bsize > 0 {
		bsize := uint64(st.Bsize)
		snap.DiskTotalBytes = st.Blocks * bsize
		snap.DiskFreeBytes = st.Bavail * bsize
	}

	// Open file descriptors and RLIMIT_NOFILE.
	if entries, err := os.ReadDir("/dev/fd"); err == nil {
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

func parseDarwinLoadavg(raw []byte) (l1, l5, l15 float64, ok bool) {
	if len(raw) < 16 {
		return 0, 0, 0, false
	}
	a1 := binary.LittleEndian.Uint32(raw[0:4])
	a5 := binary.LittleEndian.Uint32(raw[4:8])
	a15 := binary.LittleEndian.Uint32(raw[8:12])
	var fscale float64
	if len(raw) >= 24 {
		fscale = float64(binary.LittleEndian.Uint64(raw[16:24]))
	} else {
		fscale = float64(binary.LittleEndian.Uint32(raw[12:16]))
	}
	if fscale <= 0 {
		return 0, 0, 0, false
	}
	return float64(a1) / fscale, float64(a5) / fscale, float64(a15) / fscale, true
}
