package hostmetrics

import (
	"bufio"
	"io"
	"math"
	"strconv"
	"strings"
)

// procCPUStat represents aggregate CPU ticks from /proc/stat.
type procCPUStat struct {
	total uint64
	idle  uint64
}

// parseProcStat parses the first "cpu ..." aggregate line of /proc/stat.
func parseProcStat(r io.Reader) (procCPUStat, bool) {
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "cpu ") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 5 {
			return procCPUStat{}, false
		}
		var vals [10]uint64
		n := min(len(fields)-1, len(vals))
		var total uint64
		for i := range n {
			v, err := strconv.ParseUint(fields[i+1], 10, 64)
			if err != nil {
				return procCPUStat{}, false
			}
			vals[i] = v
			total += v
		}
		// idle (index 3) + iowait (index 4 if present)
		idle := vals[3] + vals[4]
		return procCPUStat{total: total, idle: idle}, true
	}
	return procCPUStat{}, false
}

// parseProcMeminfo parses MemTotal, MemAvailable (or MemFree+Buffers+Cached) in bytes.
func parseProcMeminfo(r io.Reader) (totalBytes, availableBytes uint64, ok bool) {
	var memTotal, memFree, memAvail, buffers, cached uint64
	var hasTotal, hasAvail bool
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		line := sc.Text()
		colon := strings.IndexByte(line, ':')
		if colon <= 0 {
			continue
		}
		key := line[:colon]
		fields := strings.Fields(line[colon+1:])
		if len(fields) == 0 {
			continue
		}
		val, err := strconv.ParseUint(fields[0], 10, 64)
		if err != nil {
			continue
		}
		// /proc/meminfo reports values in KiB.
		bytes := val * 1024
		switch key {
		case "MemTotal":
			memTotal = bytes
			hasTotal = true
		case "MemAvailable":
			memAvail = bytes
			hasAvail = true
		case "MemFree":
			memFree = bytes
		case "Buffers":
			buffers = bytes
		case "Cached":
			cached = bytes
		}
	}
	if !hasTotal || memTotal == 0 {
		return 0, 0, false
	}
	if !hasAvail {
		memAvail = memFree + buffers + cached
	}
	if memAvail > memTotal {
		memAvail = memTotal
	}
	return memTotal, memAvail, true
}

// parseProcLoadavg parses the 1, 5, and 15 minute load averages from /proc/loadavg.
func parseProcLoadavg(s string) (l1, l5, l15 float64, ok bool) {
	fields := strings.Fields(s)
	if len(fields) < 3 {
		return 0, 0, 0, false
	}
	v1, err1 := strconv.ParseFloat(fields[0], 64)
	v5, err5 := strconv.ParseFloat(fields[1], 64)
	v15, err15 := strconv.ParseFloat(fields[2], 64)
	if err1 != nil || err5 != nil || err15 != nil {
		return 0, 0, 0, false
	}
	return max(0, v1), max(0, v5), max(0, v15), true
}

// procNetCounters holds cumulative non-loopback network counters from /proc/net/dev.
type procNetCounters struct {
	rxBytes uint64
	txBytes uint64
	errors  uint64
	drops   uint64
}

// parseProcNetDev sums rx/tx bytes, errors, and drops across non-loopback interfaces.
func parseProcNetDev(r io.Reader) procNetCounters {
	var out procNetCounters
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		line := sc.Text()
		colon := strings.IndexByte(line, ':')
		if colon <= 0 {
			continue
		}
		iface := strings.TrimSpace(line[:colon])
		if iface == "" || iface == "lo" {
			continue
		}
		fields := strings.Fields(line[colon+1:])
		if len(fields) < 12 {
			continue
		}
		rxBytes, _ := strconv.ParseUint(fields[0], 10, 64)
		rxErrs, _ := strconv.ParseUint(fields[2], 10, 64)
		rxDrop, _ := strconv.ParseUint(fields[3], 10, 64)
		txBytes, _ := strconv.ParseUint(fields[8], 10, 64)
		txErrs, _ := strconv.ParseUint(fields[10], 10, 64)
		txDrop, _ := strconv.ParseUint(fields[11], 10, 64)
		out.rxBytes += rxBytes
		out.txBytes += txBytes
		out.errors += rxErrs + txErrs
		out.drops += rxDrop + txDrop
	}
	return out
}

// countEstablishedTCP counts lines with socket state "01" (TCP_ESTABLISHED)
// from /proc/net/tcp or /proc/net/tcp6.
func countEstablishedTCP(r io.Reader) uint32 {
	var count uint32
	sc := bufio.NewScanner(r)
	first := true
	for sc.Scan() {
		if first {
			first = false
			continue
		}
		fields := strings.Fields(sc.Text())
		if len(fields) >= 4 && fields[3] == "01" {
			count++
		}
	}
	return count
}

// parseProcSelfStatCPUTicks extracts utime + stime clock ticks from /proc/self/stat.
func parseProcSelfStatCPUTicks(s string) (uint64, bool) {
	// comm field is enclosed in parentheses and may contain spaces; find the last ')'.
	idx := strings.LastIndexByte(s, ')')
	if idx < 0 || idx+2 >= len(s) {
		return 0, false
	}
	// Fields after ") ": index 0 is state (field 3), so field 14 (utime) is index 11
	// and field 15 (stime) is index 12.
	fields := strings.Fields(s[idx+2:])
	if len(fields) < 13 {
		return 0, false
	}
	utime, err1 := strconv.ParseUint(fields[11], 10, 64)
	stime, err2 := strconv.ParseUint(fields[12], 10, 64)
	if err1 != nil || err2 != nil {
		return 0, false
	}
	return utime + stime, true
}

// parseProcSelfStatusRSS extracts VmRSS in bytes from /proc/self/status.
func parseProcSelfStatusRSS(r io.Reader) uint64 {
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "VmRSS:") {
			continue
		}
		fields := strings.Fields(line[len("VmRSS:"):])
		if len(fields) == 0 {
			return 0
		}
		kb, err := strconv.ParseUint(fields[0], 10, 64)
		if err != nil {
			return 0
		}
		return kb * 1024
	}
	return 0
}

func clampPercent(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return 0
	}
	if v > 100 {
		return 100
	}
	return v
}
