//go:build linux

package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	exitTimeout  = 124
	exitLeaseEnd = 137
)

func main() {
	controlDir := flag.String("control-dir", "/run/fabric-control", "read-only control directory containing deadline and stop markers")
	maxRuntimeMs := flag.Int64("max-runtime-ms", 60000, "maximum elapsed runtime in milliseconds")
	pollMs := flag.Int64("poll-ms", 100, "watchdog polling interval in milliseconds")
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 || *maxRuntimeMs <= 0 {
		fmt.Fprintln(os.Stderr, "watchdog: invalid arguments")
		os.Exit(2)
	}
	if *pollMs < 20 || *pollMs > 1000 {
		*pollMs = 100
	}

	deadlineFile := filepath.Join(*controlDir, "deadline")
	stopFile := filepath.Join(*controlDir, "stop")

	// Pre-flight check: do not start the workload if stop is already set or deadline already passed.
	if fileExists(stopFile) || deadlineExpired(deadlineFile, time.Now().UnixMilli()) {
		os.Exit(exitLeaseEnd)
	}

	cmd := exec.Command(args[0], args[1:]...)
	cmd.Stdin = nil
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	started := time.Now()
	maxRuntime := time.Duration(*maxRuntimeMs) * time.Millisecond

	if err := cmd.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "watchdog: start failed: %v\n", err)
		os.Exit(127)
	}

	pgid := cmd.Process.Pid
	done := make(chan error, 1)
	go func() {
		done <- cmd.Wait()
	}()

	ticker := time.NewTicker(time.Duration(*pollMs) * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case err := <-done:
			// Clean up any stray descendants in the child's process group before exiting.
			_ = syscall.Kill(-pgid, syscall.SIGKILL)
			if err == nil {
				os.Exit(0)
			}
			var ee *exec.ExitError
			if errors.As(err, &ee) {
				if ws, ok := ee.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
					os.Exit(128 + int(ws.Signal()))
				}
				os.Exit(ee.ExitCode())
			}
			os.Exit(1)
		case <-ticker.C:
			if fileExists(stopFile) || deadlineExpired(deadlineFile, time.Now().UnixMilli()) {
				_ = syscall.Kill(-pgid, syscall.SIGKILL)
				// Exiting PID 1 causes the Linux kernel to SIGKILL every remaining
				// process and descendant in this container's PID namespace.
				os.Exit(exitLeaseEnd)
			}
			if time.Since(started) >= maxRuntime {
				_ = syscall.Kill(-pgid, syscall.SIGKILL)
				os.Exit(exitTimeout)
			}
		}
	}
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func deadlineExpired(path string, nowMs int64) bool {
	raw, err := os.ReadFile(path)
	if err != nil {
		// Missing or unreadable deadline file fails closed.
		return true
	}
	v, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil || v <= 0 {
		return true
	}
	return nowMs >= v
}
