//go:build !windows && !linux

package localcontrol

import (
	"os"
	"syscall"
)

func samePath(a, b string) bool { return a == b }

func openReadShared(path string) (*os.File, error) { return os.Open(path) }

// ProcessAlive checks whether pid is alive on non-Windows, non-Linux platforms.
func ProcessAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	return syscall.Kill(pid, 0) == nil
}
