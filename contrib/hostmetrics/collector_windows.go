//go:build windows

package hostmetrics

import (
	"context"
	"runtime"
	"time"
	"unsafe"

	"github.com/fastabc/fastmesh/model"
	"golang.org/x/sys/windows"
)

var (
	modKernel32               = windows.NewLazySystemDLL("kernel32.dll")
	procGetSystemTimes        = modKernel32.NewProc("GetSystemTimes")
	procGlobalMemoryStatusEx  = modKernel32.NewProc("GlobalMemoryStatusEx")
	procGetProcessHandleCount = modKernel32.NewProc("GetProcessHandleCount")

	modPsapi                 = windows.NewLazySystemDLL("psapi.dll")
	procGetProcessMemoryInfo = modPsapi.NewProc("GetProcessMemoryInfo")
)

type memoryStatusEx struct {
	Length               uint32
	MemoryLoad           uint32
	TotalPhys            uint64
	AvailPhys            uint64
	TotalPageFile        uint64
	AvailPageFile        uint64
	TotalVirtual         uint64
	AvailVirtual         uint64
	AvailExtendedVirtual uint64
}

type processMemoryCounters struct {
	CB                         uint32
	PageFaultCount             uint32
	PeakWorkingSetSize         uintptr
	WorkingSetSize             uintptr
	QuotaPeakPagedPoolUsage    uintptr
	QuotaPagedPoolUsage        uintptr
	QuotaPeakNonPagedPoolUsage uintptr
	QuotaNonPagedPoolUsage     uintptr
	PagefileUsage              uintptr
	PeakPagefileUsage          uintptr
}

type platformState struct {
	hasPrevSys  bool
	prevIdle    uint64
	prevTotal   uint64
	hasPrevProc bool
	prevProc    uint64
	prevProcAt  time.Time
}

func filetimeToUint64(ft windows.Filetime) uint64 {
	return uint64(ft.HighDateTime)<<32 | uint64(ft.LowDateTime)
}

func (c *Collector) collectPlatform(_ context.Context, now time.Time, snap *model.HostResourceSnapshot) error {
	cores := float64(runtime.NumCPU())
	snap.CPUCores = cores

	// System CPU utilization via GetSystemTimes.
	var idleFT, kernelFT, userFT windows.Filetime
	if r1, _, _ := procGetSystemTimes.Call(
		uintptr(unsafe.Pointer(&idleFT)),
		uintptr(unsafe.Pointer(&kernelFT)),
		uintptr(unsafe.Pointer(&userFT)),
	); r1 != 0 {
		idle := filetimeToUint64(idleFT)
		// kernelFT includes idle time on Windows.
		total := filetimeToUint64(kernelFT) + filetimeToUint64(userFT)
		if c.platform.hasPrevSys && total > c.platform.prevTotal {
			dTotal := total - c.platform.prevTotal
			var dIdle uint64
			if idle >= c.platform.prevIdle {
				dIdle = idle - c.platform.prevIdle
			}
			if dTotal > 0 && dTotal >= dIdle {
				snap.CPUPercent = clampPercent(float64(dTotal-dIdle) / float64(dTotal) * 100)
			}
		}
		c.platform.hasPrevSys = true
		c.platform.prevIdle = idle
		c.platform.prevTotal = total
	}

	// Process CPU utilization via GetProcessTimes.
	var creation, exit, pKernel, pUser windows.Filetime
	if err := windows.GetProcessTimes(windows.CurrentProcess(), &creation, &exit, &pKernel, &pUser); err == nil {
		// Filetime units are 100-nanosecond intervals.
		procUnits := filetimeToUint64(pKernel) + filetimeToUint64(pUser)
		if c.platform.hasPrevProc && procUnits >= c.platform.prevProc {
			elapsed := now.Sub(c.platform.prevProcAt).Seconds()
			if elapsed > 0 && cores > 0 {
				cpuSec := float64(procUnits-c.platform.prevProc) / 1e7
				snap.ProcessCPU = clampPercent((cpuSec / (elapsed * cores)) * 100)
			}
		}
		c.platform.hasPrevProc = true
		c.platform.prevProc = procUnits
		c.platform.prevProcAt = now
	}

	// System memory via GlobalMemoryStatusEx.
	var mem memoryStatusEx
	mem.Length = uint32(unsafe.Sizeof(mem))
	if r1, _, _ := procGlobalMemoryStatusEx.Call(uintptr(unsafe.Pointer(&mem))); r1 != 0 && mem.TotalPhys > 0 {
		snap.MemTotalBytes = mem.TotalPhys
		snap.MemAvailableBytes = mem.AvailPhys
		if mem.TotalPhys >= mem.AvailPhys {
			snap.MemUsedBytes = mem.TotalPhys - mem.AvailPhys
		}
		snap.MemUsedPercent = clampPercent(float64(snap.MemUsedBytes) / float64(mem.TotalPhys) * 100)
	}

	// Process RSS (WorkingSetSize) via GetProcessMemoryInfo.
	var pmc processMemoryCounters
	pmc.CB = uint32(unsafe.Sizeof(pmc))
	if r1, _, _ := procGetProcessMemoryInfo.Call(
		uintptr(windows.CurrentProcess()),
		uintptr(unsafe.Pointer(&pmc)),
		uintptr(pmc.CB),
	); r1 != 0 {
		snap.ProcessRSSBytes = uint64(pmc.WorkingSetSize)
	}

	// Disk space via GetDiskFreeSpaceEx.
	if pathPtr, err := windows.UTF16PtrFromString(c.cfg.DiskPath); err == nil {
		var freeAvail, totalBytes, totalFree uint64
		if err := windows.GetDiskFreeSpaceEx(pathPtr, &freeAvail, &totalBytes, &totalFree); err == nil {
			snap.DiskTotalBytes = totalBytes
			snap.DiskFreeBytes = freeAvail
		}
	}

	// Open handle count as FDUsed equivalent.
	var handles uint32
	if r1, _, _ := procGetProcessHandleCount.Call(
		uintptr(windows.CurrentProcess()),
		uintptr(unsafe.Pointer(&handles)),
	); r1 != 0 {
		snap.FDUsed = handles
	}

	return nil
}
