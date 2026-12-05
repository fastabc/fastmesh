package telemetryv1

import (
	"github.com/fastabc/fastmesh/model"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ToProto converts a model.HostResourceSnapshot into its wire representation.
func ToProto(s model.HostResourceSnapshot) *HostResourceSnapshot {
	p := &HostResourceSnapshot{
		CpuPercent:        s.CPUPercent,
		ProcessCpu:        s.ProcessCPU,
		CpuCores:          s.CPUCores,
		Load1:             s.Load1,
		Load5:             s.Load5,
		Load15:            s.Load15,
		MemTotalBytes:     s.MemTotalBytes,
		MemUsedBytes:      s.MemUsedBytes,
		MemAvailableBytes: s.MemAvailableBytes,
		MemUsedPercent:    s.MemUsedPercent,
		ProcessRssBytes:   s.ProcessRSSBytes,
		NetRxBytesPerSec:  s.NetRxBytesPerSec,
		NetTxBytesPerSec:  s.NetTxBytesPerSec,
		ActiveConnections: s.ActiveConnections,
		NetErrors:         s.NetErrors,
		NetDrops:          s.NetDrops,
		DiskFreeBytes:     s.DiskFreeBytes,
		DiskTotalBytes:    s.DiskTotalBytes,
		FdUsed:            s.FDUsed,
		FdLimit:           s.FDLimit,
		Goroutines:        s.Goroutines,
		HeapAlloc:         s.HeapAlloc,
		GcPauseP99Ns:      s.GCPauseP99Ns,
		CgroupLimited:     s.CgroupLimited,
	}
	if !s.CapturedAt.IsZero() {
		p.CapturedAt = timestamppb.New(s.CapturedAt.UTC())
	}
	return p
}

// FromProto converts a wire HostResourceSnapshot into a model.HostResourceSnapshot.
func FromProto(p *HostResourceSnapshot) model.HostResourceSnapshot {
	if p == nil {
		return model.HostResourceSnapshot{}
	}
	snap := model.HostResourceSnapshot{
		CPUPercent:        p.GetCpuPercent(),
		ProcessCPU:        p.GetProcessCpu(),
		CPUCores:          p.GetCpuCores(),
		Load1:             p.GetLoad1(),
		Load5:             p.GetLoad5(),
		Load15:            p.GetLoad15(),
		MemTotalBytes:     p.GetMemTotalBytes(),
		MemUsedBytes:      p.GetMemUsedBytes(),
		MemAvailableBytes: p.GetMemAvailableBytes(),
		MemUsedPercent:    p.GetMemUsedPercent(),
		ProcessRSSBytes:   p.GetProcessRssBytes(),
		NetRxBytesPerSec:  p.GetNetRxBytesPerSec(),
		NetTxBytesPerSec:  p.GetNetTxBytesPerSec(),
		ActiveConnections: p.GetActiveConnections(),
		NetErrors:         p.GetNetErrors(),
		NetDrops:          p.GetNetDrops(),
		DiskFreeBytes:     p.GetDiskFreeBytes(),
		DiskTotalBytes:    p.GetDiskTotalBytes(),
		FDUsed:            p.GetFdUsed(),
		FDLimit:           p.GetFdLimit(),
		Goroutines:        p.GetGoroutines(),
		HeapAlloc:         p.GetHeapAlloc(),
		GCPauseP99Ns:      p.GetGcPauseP99Ns(),
		CgroupLimited:     p.GetCgroupLimited(),
	}
	if ts := p.GetCapturedAt(); ts != nil && ts.IsValid() {
		snap.CapturedAt = ts.AsTime().UTC()
	}
	return snap
}
