package hostmetrics

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestCollectorNativePlatform(t *testing.T) {
	c := New(Config{DiskPath: t.TempDir()})
	snap1, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("first Collect: %v", err)
	}
	if err := snap1.Validate(); err != nil {
		t.Fatalf("first Validate: %v", err)
	}
	if snap1.CPUCores <= 0 {
		t.Fatalf("expected CPUCores > 0, got %v", snap1.CPUCores)
	}
	if snap1.Goroutines == 0 || snap1.HeapAlloc == 0 {
		t.Fatalf("expected Go runtime metrics populated: %+v", snap1)
	}
	if runtime.GOOS == "darwin" || runtime.GOOS == "linux" {
		if snap1.MemTotalBytes == 0 {
			t.Fatal("expected MemTotalBytes > 0")
		}
		if snap1.DiskTotalBytes == 0 {
			t.Fatal("expected DiskTotalBytes > 0")
		}
		if snap1.FDLimit == 0 {
			t.Fatal("expected FDLimit > 0")
		}
	}

	time.Sleep(15 * time.Millisecond)
	snap2, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("second Collect: %v", err)
	}
	if err := snap2.Validate(); err != nil {
		t.Fatalf("second Validate: %v", err)
	}
	if !snap2.CapturedAt.After(snap1.CapturedAt) {
		t.Fatalf("expected monotonic CapturedAt: %v <= %v", snap2.CapturedAt, snap1.CapturedAt)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Collect(ctx); err == nil {
		t.Fatal("expected error on canceled context")
	}
}

func TestLinuxProcParsers(t *testing.T) {
	stat1, ok := parseProcStat(strings.NewReader("cpu  100 10 50 800 40 0 0 0 0 0\ncpu0 50 5 25 400 20 0 0 0 0 0\n"))
	if !ok || stat1.total != 1000 || stat1.idle != 840 {
		t.Fatalf("unexpected parseProcStat: %+v ok=%v", stat1, ok)
	}

	memTotal, memAvail, ok := parseProcMeminfo(strings.NewReader("MemTotal:       16384000 kB\nMemFree:         2048000 kB\nMemAvailable:    8192000 kB\n"))
	if !ok || memTotal != 16384000*1024 || memAvail != 8192000*1024 {
		t.Fatalf("unexpected parseProcMeminfo: total=%d avail=%d ok=%v", memTotal, memAvail, ok)
	}

	l1, l5, l15, ok := parseProcLoadavg("1.25 0.85 0.50 2/345 12345\n")
	if !ok || math.Abs(l1-1.25) > 1e-6 || math.Abs(l5-0.85) > 1e-6 || math.Abs(l15-0.50) > 1e-6 {
		t.Fatalf("unexpected parseProcLoadavg: %v %v %v ok=%v", l1, l5, l15, ok)
	}

	netDev := `Inter-|   Receive                                                |  Transmit
 face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed
    lo: 9999999   1000    0    0    0     0          0         0  9999999   1000    0    0    0     0       0          0
  eth0: 1048576    500    2    3    0     0          0         0  2097152    600    4    5    0     0       0          0
`
	nc := parseProcNetDev(strings.NewReader(netDev))
	if nc.rxBytes != 1048576 || nc.txBytes != 2097152 || nc.errors != 6 || nc.drops != 8 {
		t.Fatalf("unexpected parseProcNetDev: %+v", nc)
	}

	tcpTable := `  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: 0100007F:1F90 00000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 12345
   1: 0100007F:1F90 0100007F:C350 01 00000000:00000000 00:00000000 00000000     0        0 12346
   2: 0100007F:C350 0100007F:1F90 01 00000000:00000000 00:00000000 00000000     0        0 12347
`
	if conns := countEstablishedTCP(strings.NewReader(tcpTable)); conns != 2 {
		t.Fatalf("countEstablishedTCP = %d, want 2", conns)
	}

	procStat := "42 (fastmesh (worker)) S 1 42 42 0 -1 4194304 100 0 0 0 120 30 0 0 20 0 10 0 1000 0 0"
	ticks, ok := parseProcSelfStatCPUTicks(procStat)
	if !ok || ticks != 150 {
		t.Fatalf("parseProcSelfStatCPUTicks = %d ok=%v, want 150", ticks, ok)
	}

	rss := parseProcSelfStatusRSS(strings.NewReader("Name:\tfastmesh\nVmSize:\t512000 kB\nVmRSS:\t65536 kB\n"))
	if rss != 65536*1024 {
		t.Fatalf("parseProcSelfStatusRSS = %d, want %d", rss, 65536*1024)
	}
}

func TestCgroupV2QuotaDetection(t *testing.T) {
	root := t.TempDir()
	cgDir := filepath.Join(root, "kubepods", "pod1")
	if err := os.MkdirAll(cgDir, 0o755); err != nil {
		t.Fatal(err)
	}
	mustWrite(t, filepath.Join(cgDir, "cgroup.controllers"), "cpu memory\n")
	mustWrite(t, filepath.Join(cgDir, "cpu.max"), "200000 100000\n")
	mustWrite(t, filepath.Join(cgDir, "cpu.stat"), "usage_usec 1234567\n")
	mustWrite(t, filepath.Join(cgDir, "memory.max"), "1073741824\n")     // 1 GiB
	mustWrite(t, filepath.Join(cgDir, "memory.current"), "536870912\n")  // 512 MiB
	mustWrite(t, filepath.Join(cgDir, "memory.stat"), "inactive_file 67108864\n") // 64 MiB

	procCgroup := filepath.Join(t.TempDir(), "cgroup")
	mustWrite(t, procCgroup, "0::/kubepods/pod1\n")

	cg := detectCgroupLimits(root, procCgroup, 8, 16<<30)
	if !cg.cpuLimited || math.Abs(cg.cpuCores-2.0) > 1e-6 {
		t.Fatalf("expected cgroup v2 cpu limit 2.0 cores, got %+v", cg)
	}
	if !cg.hasCPUUsage || cg.cpuUsageUsec != 1234567 {
		t.Fatalf("expected cpuUsageUsec=1234567, got %+v", cg)
	}
	if !cg.memLimited || cg.memLimitBytes != 1<<30 {
		t.Fatalf("expected cgroup v2 mem limit 1GiB, got %+v", cg)
	}
	wantUsed := uint64(536870912 - 67108864)
	if !cg.hasMemUsage || cg.memUsedBytes != wantUsed {
		t.Fatalf("expected memUsedBytes=%d, got %+v", wantUsed, cg)
	}
}

func TestCgroupV1QuotaDetection(t *testing.T) {
	root := t.TempDir()
	cpuDir := filepath.Join(root, "cpu,cpuacct", "docker", "abc")
	memDir := filepath.Join(root, "memory", "docker", "abc")
	if err := os.MkdirAll(cpuDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(memDir, 0o755); err != nil {
		t.Fatal(err)
	}
	mustWrite(t, filepath.Join(cpuDir, "cpu.cfs_quota_us"), "150000\n")
	mustWrite(t, filepath.Join(cpuDir, "cpu.cfs_period_us"), "100000\n")
	mustWrite(t, filepath.Join(cpuDir, "cpuacct.usage"), "9876543000\n")
	mustWrite(t, filepath.Join(memDir, "memory.limit_in_bytes"), "2147483648\n") // 2 GiB
	mustWrite(t, filepath.Join(memDir, "memory.usage_in_bytes"), "1073741824\n") // 1 GiB
	mustWrite(t, filepath.Join(memDir, "memory.stat"), "total_inactive_file 134217728\n")

	procCgroup := filepath.Join(t.TempDir(), "cgroup")
	mustWrite(t, procCgroup, "5:cpu,cpuacct:/docker/abc\n6:memory:/docker/abc\n")

	cg := detectCgroupLimits(root, procCgroup, 8, 16<<30)
	if !cg.cpuLimited || math.Abs(cg.cpuCores-1.5) > 1e-6 {
		t.Fatalf("expected cgroup v1 cpu limit 1.5 cores, got %+v", cg)
	}
	if !cg.hasCPUUsage || cg.cpuUsageUsec != 9876543 {
		t.Fatalf("expected cpuUsageUsec=9876543, got %+v", cg)
	}
	if !cg.memLimited || cg.memLimitBytes != 2<<30 {
		t.Fatalf("expected cgroup v1 mem limit 2GiB, got %+v", cg)
	}
	wantUsed := uint64(1073741824 - 134217728)
	if !cg.hasMemUsage || cg.memUsedBytes != wantUsed {
		t.Fatalf("expected memUsedBytes=%d, got %+v", wantUsed, cg)
	}
}

func mustWrite(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}
