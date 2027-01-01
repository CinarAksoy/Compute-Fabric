//go:build !windows

package main

import (
	"os/exec"
	"syscall"
)

func detachDaemonCmd(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Setpgid: true,
	}
}
