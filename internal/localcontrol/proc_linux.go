//go:build linux

package localcontrol

import (
	"os"
	"strconv"
	"strings"
	"syscall"
)

func samePath(a, b string) bool { return a == b }

func openReadShared(path string) (*os.File, error) { return os.Open(path) }

// ProcessAlive reports whether pid refers to a live, non-zombie Linux process.
func ProcessAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	if err := syscall.Kill(pid, 0); err != nil && err != syscall.EPERM {
		return false
	}
	data, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return false
	}
	s := strings.TrimSpace(string(data))
	idx := strings.LastIndexByte(s, ')')
	if idx < 0 || idx+1 >= len(s) {
		return false
	}
	fields := strings.Fields(s[idx+1:])
	if len(fields) == 0 || len(fields[0]) == 0 {
		return false
	}
	state := fields[0][0]
	return state != 'Z' && state != 'X' && state != 'x'
}
