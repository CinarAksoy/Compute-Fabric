//go:build linux

package localcontrol

import (
	"os/exec"
	"testing"
	"time"
)

func TestProcessAliveTreatsZombieAsDead(t *testing.T) {
	cmd := exec.Command("/bin/sh", "-c", "exit 0")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer cmd.Wait()
	// Wait briefly until the unreaped child enters zombie (Z) state.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if !ProcessAlive(cmd.Process.Pid) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("expected exited unreaped zombie pid %d to be reported dead", cmd.Process.Pid)
}
