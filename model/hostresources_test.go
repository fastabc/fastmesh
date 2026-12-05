package model

import (
	"context"
	"encoding/json"
	"math"
	"runtime"
	"testing"
	"time"
)

func TestHostResourceSnapshotValidate(t *testing.T) {
	valid := HostResourceSnapshot{
		NodeID:            "node-1",
		Tenant:            "acme",
		CapturedAt:        time.Now().UTC(),
		CPUPercent:        42.5,
		ProcessCPU:        12.3,
		CPUCores:          4,
		Load1:             1.2,
		Load5:             0.9,
		Load15:            0.7,
		MemTotalBytes:     8 << 30,
		MemUsedBytes:      4 << 30,
		MemAvailableBytes: 4 << 30,
		MemUsedPercent:    50,
		ProcessRSSBytes:   128 << 20,
		DiskTotalBytes:    100 << 30,
		DiskFreeBytes:     40 << 30,
		FDUsed:            64,
		FDLimit:           1024,
		Goroutines:        32,
		HeapAlloc:         16 << 20,
		GCPauseP99Ns:      250_000,
		CgroupLimited:     true,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("expected valid snapshot, got %v", err)
	}
	raw, err := json.Marshal(valid)
	if err != nil {
		t.Fatalf("json marshal: %v", err)
	}
	if len(raw) > 1024 {
		t.Fatalf("serialized snapshot exceeds 1 KiB: %d bytes", len(raw))
	}

	if got := valid.FDUsedPercent(); math.Abs(got-6.25) > 0.01 {
		t.Fatalf("FDUsedPercent = %v, want 6.25", got)
	}
	if got := valid.DiskUsedPercent(); math.Abs(got-60.0) > 0.01 {
		t.Fatalf("DiskUsedPercent = %v, want 60.0", got)
	}

	cases := []struct {
		name   string
		mutate func(*HostResourceSnapshot)
	}{
		{"cpu_negative", func(s *HostResourceSnapshot) { s.CPUPercent = -1 }},
		{"cpu_over_100", func(s *HostResourceSnapshot) { s.CPUPercent = 100.1 }},
		{"cpu_nan", func(s *HostResourceSnapshot) { s.CPUPercent = math.NaN() }},
		{"process_cpu_inf", func(s *HostResourceSnapshot) { s.ProcessCPU = math.Inf(1) }},
		{"cores_negative", func(s *HostResourceSnapshot) { s.CPUCores = -2 }},
		{"load_negative", func(s *HostResourceSnapshot) { s.Load5 = -0.1 }},
		{"mem_over_100", func(s *HostResourceSnapshot) { s.MemUsedPercent = 120 }},
		{"bad_node_id", func(s *HostResourceSnapshot) { s.NodeID = "bad/node" }},
		{"bad_tenant", func(s *HostResourceSnapshot) { s.Tenant = "bad tenant" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := valid
			tc.mutate(&s)
			if err := s.Validate(); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestGoRuntimeCollector(t *testing.T) {
	runtime.GC()
	var c GoRuntimeCollector
	snap, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if err := snap.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if snap.CapturedAt.IsZero() {
		t.Fatal("expected CapturedAt to be set")
	}
	if snap.CPUCores <= 0 {
		t.Fatalf("expected CPUCores > 0, got %v", snap.CPUCores)
	}
	if snap.Goroutines == 0 {
		t.Fatal("expected Goroutines > 0")
	}
	if snap.HeapAlloc == 0 {
		t.Fatal("expected HeapAlloc > 0")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Collect(ctx); err == nil {
		t.Fatal("expected error on canceled context")
	}
}
