package telemetry

import (
	"strconv"
	"strings"
)

const (
	MaxProtocolCPUCores  uint32 = 64
	MaxProtocolMemoryMiB uint32 = 1048576
)

// ParseMeminfo parses Linux /proc/meminfo content and returns MemTotal and
// MemAvailable in MiB, clamped to protocol bounds (1..1048576 MiB when > 0).
// If MemAvailable is absent, zero, or malformed, ok is false (fail-closed:
// never substitutes MemTotal or MemFree for MemAvailable).
func ParseMeminfo(raw string) (totalMiB, availMiB uint32, ok bool) {
	var totalKiB, availKiB uint64
	var hasTotal, hasAvail bool
	for _, line := range strings.Split(raw, "\n") {
		key, rest, found := strings.Cut(line, ":")
		if !found {
			continue
		}
		key = strings.TrimSpace(key)
		if key != "MemTotal" && key != "MemAvailable" {
			continue
		}
		fields := strings.Fields(rest)
		if len(fields) != 2 || fields[1] != "kB" {
			continue
		}
		v, err := strconv.ParseUint(fields[0], 10, 64)
		if err != nil {
			continue
		}
		if key == "MemTotal" {
			totalKiB, hasTotal = v, true
		} else {
			availKiB, hasAvail = v, true
		}
	}
	if !hasAvail {
		if hasTotal {
			totalMiB = clampMemMiB(totalKiB / 1024)
		}
		return totalMiB, 0, false
	}
	if hasTotal {
		totalMiB = clampMemMiB(totalKiB / 1024)
	}
	availMiB = clampMemMiB(availKiB / 1024)
	if availMiB == 0 {
		return totalMiB, 0, false
	}
	return totalMiB, availMiB, true
}

func clampCPU(n int) uint32 {
	if n < 1 {
		return 0
	}
	if uint64(n) > uint64(MaxProtocolCPUCores) {
		return MaxProtocolCPUCores
	}
	return uint32(n)
}

func clampMemMiB(mib uint64) uint32 {
	if mib == 0 {
		return 0
	}
	if mib > uint64(MaxProtocolMemoryMiB) {
		return MaxProtocolMemoryMiB
	}
	return uint32(mib)
}
