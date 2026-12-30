//go:build !windows

package main

import (
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"
)

type procSample struct {
	at        time.Time
	cpuTime   time.Duration
	rssBytes  uint64
	privBytes uint64
}

func sampleProcess(pid int) (procSample, error) {
	if runtime.GOOS != "linux" {
		return procSample{}, fmt.Errorf("process sampling unsupported on %s", runtime.GOOS)
	}
	if pid <= 0 {
		return procSample{}, fmt.Errorf("invalid pid %d", pid)
	}
	statRaw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return procSample{}, err
	}
	closeIdx := strings.LastIndexByte(string(statRaw), ')')
	if closeIdx < 0 || closeIdx+2 >= len(statRaw) {
		return procSample{}, fmt.Errorf("malformed /proc/%d/stat", pid)
	}
	fields := strings.Fields(string(statRaw[closeIdx+2:]))
	if len(fields) < 13 {
		return procSample{}, fmt.Errorf("short /proc/%d/stat", pid)
	}
	utime, err1 := strconv.ParseUint(fields[11], 10, 64)
	stime, err2 := strconv.ParseUint(fields[12], 10, 64)
	if err1 != nil || err2 != nil {
		return procSample{}, fmt.Errorf("unparseable cpu ticks")
	}
	// USER_HZ is 100 on standard Linux kernels.
	cpuTime := time.Duration(utime+stime) * 10 * time.Millisecond

	var rssBytes uint64
	if statusRaw, serr := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid)); serr == nil {
		for _, line := range strings.Split(string(statusRaw), "\n") {
			if strings.HasPrefix(line, "VmRSS:") {
				parts := strings.Fields(line)
				if len(parts) >= 2 {
					if kb, perr := strconv.ParseUint(parts[1], 10, 64); perr == nil {
						rssBytes = kb << 10
					}
				}
			}
		}
	}
	return procSample{at: time.Now(), cpuTime: cpuTime, rssBytes: rssBytes, privBytes: rssBytes}, nil
}

func hostMemoryMiB() (totalMiB, availMiB uint64) {
	raw, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0, 0
	}
	for _, line := range strings.Split(string(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		kb, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			continue
		}
		switch fields[0] {
		case "MemTotal:":
			totalMiB = kb >> 10
		case "MemAvailable:":
			availMiB = kb >> 10
		}
	}
	return totalMiB, availMiB
}
