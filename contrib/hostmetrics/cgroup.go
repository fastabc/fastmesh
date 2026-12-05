package hostmetrics

import (
	"bufio"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// cgroupLimits summarizes container CPU and memory quotas and usage detected
// from Linux cgroup v2 or v1 hierarchies.
type cgroupLimits struct {
	cpuLimited    bool
	cpuCores      float64
	cpuUsageUsec  uint64
	hasCPUUsage   bool
	memLimited    bool
	memLimitBytes uint64
	memUsedBytes  uint64
	hasMemUsage   bool
}

// detectCgroupLimits inspects cgroupRoot (typically "/sys/fs/cgroup") and
// procCgroupPath (typically "/proc/self/cgroup") for cgroup v2 first, then
// cgroup v1 CPU and memory limits.
func detectCgroupLimits(cgroupRoot, procCgroupPath string, hostCores float64, hostMemBytes uint64) cgroupLimits {
	var out cgroupLimits
	if cgroupRoot == "" {
		return out
	}

	// Check cgroup v2 unified hierarchy first.
	v2Rel := resolveCgroupV2Path(procCgroupPath)
	v2Dir := filepath.Join(cgroupRoot, strings.TrimPrefix(v2Rel, "/"))
	if _, err := os.Stat(filepath.Join(v2Dir, "cgroup.controllers")); err == nil {
		readCgroupV2CPU(v2Dir, hostCores, &out)
		readCgroupV2Memory(v2Dir, hostMemBytes, &out)
		return out
	}
	// Also check root directly (some container runtimes mount cgroup2 namespace directly at /sys/fs/cgroup).
	if _, err := os.Stat(filepath.Join(cgroupRoot, "cgroup.controllers")); err == nil {
		readCgroupV2CPU(cgroupRoot, hostCores, &out)
		readCgroupV2Memory(cgroupRoot, hostMemBytes, &out)
		return out
	}

	// Fallback to cgroup v1 hierarchies.
	v1Paths := resolveCgroupV1Paths(procCgroupPath)
	readCgroupV1CPU(cgroupRoot, v1Paths, hostCores, &out)
	readCgroupV1Memory(cgroupRoot, v1Paths, hostMemBytes, &out)
	return out
}

func resolveCgroupV2Path(procCgroupPath string) string {
	f, err := os.Open(procCgroupPath)
	if err != nil {
		return ""
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		// Format: 0::/kubepods/pod123
		parts := strings.SplitN(sc.Text(), ":", 3)
		if len(parts) == 3 && parts[0] == "0" && parts[1] == "" {
			return strings.TrimSpace(parts[2])
		}
	}
	return ""
}

func resolveCgroupV1Paths(procCgroupPath string) map[string]string {
	paths := make(map[string]string)
	f, err := os.Open(procCgroupPath)
	if err != nil {
		return paths
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		parts := strings.SplitN(sc.Text(), ":", 3)
		if len(parts) != 3 || parts[1] == "" {
			continue
		}
		rel := strings.TrimSpace(parts[2])
		for _, sub := range strings.Split(parts[1], ",") {
			if sub != "" {
				paths[sub] = rel
			}
		}
	}
	return paths
}

func readCgroupV2CPU(dir string, hostCores float64, out *cgroupLimits) {
	if raw, err := os.ReadFile(filepath.Join(dir, "cpu.max")); err == nil {
		fields := strings.Fields(string(raw))
		if len(fields) >= 2 && fields[0] != "max" {
			quota, err1 := strconv.ParseFloat(fields[0], 64)
			period, err2 := strconv.ParseFloat(fields[1], 64)
			if err1 == nil && err2 == nil && quota > 0 && period > 0 {
				cores := quota / period
				if hostCores <= 0 || cores < hostCores {
					out.cpuLimited = true
					out.cpuCores = cores
				}
			}
		}
	}
	if raw, err := os.ReadFile(filepath.Join(dir, "cpu.stat")); err == nil {
		sc := bufio.NewScanner(strings.NewReader(string(raw)))
		for sc.Scan() {
			fields := strings.Fields(sc.Text())
			if len(fields) == 2 && fields[0] == "usage_usec" {
				if v, err := strconv.ParseUint(fields[1], 10, 64); err == nil {
					out.cpuUsageUsec = v
					out.hasCPUUsage = true
				}
				break
			}
		}
	}
}

func readCgroupV2Memory(dir string, hostMemBytes uint64, out *cgroupLimits) {
	rawMax, err := os.ReadFile(filepath.Join(dir, "memory.max"))
	if err != nil {
		return
	}
	s := strings.TrimSpace(string(rawMax))
	if s == "" || s == "max" {
		return
	}
	limit, err := strconv.ParseUint(s, 10, 64)
	if err != nil || limit == 0 || (hostMemBytes > 0 && limit >= hostMemBytes) {
		return
	}
	out.memLimited = true
	out.memLimitBytes = limit

	if rawCur, err := os.ReadFile(filepath.Join(dir, "memory.current")); err == nil {
		if cur, err := strconv.ParseUint(strings.TrimSpace(string(rawCur)), 10, 64); err == nil {
			inactiveFile := readKeyedUint64(filepath.Join(dir, "memory.stat"), "inactive_file")
			if cur > inactiveFile {
				cur -= inactiveFile
			}
			out.memUsedBytes = cur
			out.hasMemUsage = true
		}
	}
}

func readCgroupV1CPU(cgroupRoot string, v1Paths map[string]string, hostCores float64, out *cgroupLimits) {
	cpuDir := firstExistingDir(
		filepath.Join(cgroupRoot, "cpu", strings.TrimPrefix(v1Paths["cpu"], "/")),
		filepath.Join(cgroupRoot, "cpu,cpuacct", strings.TrimPrefix(v1Paths["cpu"], "/")),
		filepath.Join(cgroupRoot, "cpu"),
		filepath.Join(cgroupRoot, "cpu,cpuacct"),
	)
	if cpuDir != "" {
		quota, okQ := readInt64File(filepath.Join(cpuDir, "cpu.cfs_quota_us"))
		period, okP := readInt64File(filepath.Join(cpuDir, "cpu.cfs_period_us"))
		if okQ && okP && quota > 0 && period > 0 {
			cores := float64(quota) / float64(period)
			if hostCores <= 0 || cores < hostCores {
				out.cpuLimited = true
				out.cpuCores = cores
			}
		}
	}
	acctDir := firstExistingDir(
		filepath.Join(cgroupRoot, "cpuacct", strings.TrimPrefix(v1Paths["cpuacct"], "/")),
		filepath.Join(cgroupRoot, "cpu,cpuacct", strings.TrimPrefix(v1Paths["cpuacct"], "/")),
		filepath.Join(cgroupRoot, "cpuacct"),
		filepath.Join(cgroupRoot, "cpu,cpuacct"),
	)
	if acctDir != "" {
		if ns, ok := readUint64File(filepath.Join(acctDir, "cpuacct.usage")); ok {
			out.cpuUsageUsec = ns / 1000
			out.hasCPUUsage = true
		}
	}
}

func readCgroupV1Memory(cgroupRoot string, v1Paths map[string]string, hostMemBytes uint64, out *cgroupLimits) {
	memDir := firstExistingDir(
		filepath.Join(cgroupRoot, "memory", strings.TrimPrefix(v1Paths["memory"], "/")),
		filepath.Join(cgroupRoot, "memory"),
	)
	if memDir == "" {
		return
	}
	limit, ok := readUint64File(filepath.Join(memDir, "memory.limit_in_bytes"))
	// Ignore kernel sentinel "unlimited" values (commonly >= 1<<60).
	if !ok || limit == 0 || limit >= (1<<60) || (hostMemBytes > 0 && limit >= hostMemBytes) {
		return
	}
	out.memLimited = true
	out.memLimitBytes = limit

	if cur, ok := readUint64File(filepath.Join(memDir, "memory.usage_in_bytes")); ok {
		inactive := readKeyedUint64(filepath.Join(memDir, "memory.stat"), "total_inactive_file")
		if cur > inactive {
			cur -= inactive
		}
		out.memUsedBytes = cur
		out.hasMemUsage = true
	}
}

func firstExistingDir(candidates ...string) string {
	for _, dir := range candidates {
		if info, err := os.Stat(dir); err == nil && info.IsDir() {
			return dir
		}
	}
	return ""
}

func readInt64File(path string) (int64, bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	v, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

func readUint64File(path string) (uint64, bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	v, err := strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

func readKeyedUint64(path, key string) uint64 {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	sc := bufio.NewScanner(strings.NewReader(string(raw)))
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) == 2 && fields[0] == key {
			if v, err := strconv.ParseUint(fields[1], 10, 64); err == nil {
				return v
			}
			return 0
		}
	}
	return 0
}
