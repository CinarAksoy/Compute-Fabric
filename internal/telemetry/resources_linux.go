//go:build linux

package telemetry

import (
	"os"
	"runtime"
)

func resources() (uint32, uint32) {
	data, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0, 0
	}
	_, availMiB, ok := ParseMeminfo(string(data))
	if !ok || availMiB == 0 {
		return 0, 0
	}
	cpus := clampCPU(runtime.NumCPU())
	if cpus == 0 {
		return 0, 0
	}
	return cpus, availMiB
}
