//go:build linux

package execution

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
)

func allowGuard() Guard {
	return Guard{
		Launch:   func() bool { return true },
		Continue: func() bool { return true },
	}
}

func testRunner(t *testing.T, script string) Runner {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("must run as non-root to verify non-root Ready() path")
	}
	state := t.TempDir()
	ws := t.TempDir()
	exe := filepath.Join(t.TempDir(), "child.sh")
	if err := os.WriteFile(exe, []byte("#!/bin/sh\n"+script+"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	return Runner{State: state, Executable: exe, Workspace: ws}
}

func waitForPIDFile(t *testing.T, path string, timeout time.Duration) int {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		raw, err := os.ReadFile(path)
		if err == nil {
			pid, perr := strconv.Atoi(strings.TrimSpace(string(raw)))
			if perr == nil && pid > 0 {
				return pid
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for pid file %s", path)
	return 0
}

func pidIsAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	if err := syscall.Kill(pid, 0); err != nil {
		return false
	}
	st, err := readProcStat(pid)
	if err != nil {
		return false
	}
	return st.State != 'Z' && st.State != 'X'
}

func waitPIDDead(pid int, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if !pidIsAlive(pid) {
			return true
		}
		time.Sleep(15 * time.Millisecond)
	}
	return !pidIsAlive(pid)
}

func TestLinuxClockMonotonicAndReadyNonRoot(t *testing.T) {
	c1 := Clock()
	time.Sleep(25 * time.Millisecond)
	c2 := Clock()
	if c2 <= c1 {
		t.Fatalf("clock did not advance: %v -> %v", c1, c2)
	}
	r := testRunner(t, "echo ok")
	if !r.Ready() {
		t.Fatalf("expected non-root Runner.Ready() == true (euid=%d)", os.Geteuid())
	}
	mode := r.SupervisionMode()
	if mode != SupervisionCgroupV2 && mode != SupervisionPGIDOnly {
		t.Fatalf("unexpected supervision mode: %q", mode)
	}
	t.Logf("linux supervision mode=%s euid=%d", mode, os.Geteuid())
}

func TestLinuxMinimalEnvAndBoundedOutput(t *testing.T) {
	t.Setenv("FABRIC_SECRET_TOKEN", "should-never-leak-12345")
	t.Setenv("FABRIC_ENROLL_TOKEN", "should-never-leak-67890")
	r := testRunner(t, `
env
head -c 20000 /dev/zero | tr '\0' 'A'
`)
	res, err := r.Run(context.Background(), nil, "A1", 10*time.Second, allowGuard())
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if res.Outcome != pb.ResultOutcome_RESULT_OUTCOME_EXITED || res.GetExitCode() != 0 {
		t.Fatalf("unexpected outcome: %v code=%v stderr=%s", res.Outcome, res.GetExitCode(), res.Stderr.Data)
	}
	out := string(res.Stdout.Data)
	if strings.Contains(out, "FABRIC_") || strings.Contains(out, "should-never-leak") {
		t.Fatalf("child leaked FABRIC_* environment variable: %q", out)
	}
	if !res.Stdout.GetTruncated() || len(res.Stdout.Data) != 16384 {
		t.Fatalf("expected bounded 16384-byte truncated stdout, got len=%d truncated=%v", len(res.Stdout.Data), res.Stdout.GetTruncated())
	}
	if _, err := os.Stat(r.journal()); !os.IsNotExist(err) {
		t.Fatalf("expected active-job journal removed, err=%v", err)
	}
}

func TestLinuxGrandchildCleanupOnTimeoutAndLocalStop(t *testing.T) {
	for _, tc := range []struct {
		name      string
		stopAfter time.Duration
		timeout   time.Duration
		want      pb.ResultOutcome
	}{
		{"timeout", 0, 500 * time.Millisecond, pb.ResultOutcome_RESULT_OUTCOME_TIMED_OUT},
		{"local_stop", 300 * time.Millisecond, 10 * time.Second, pb.ResultOutcome_RESULT_OUTCOME_LOCAL_STOP},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pidFile := filepath.Join(t.TempDir(), "grandchild.pid")
			r := testRunner(t, fmt.Sprintf(`
(sleep 30) &
echo $! > %q
wait
`, pidFile))
			var stopped atomic.Bool
			if tc.stopAfter > 0 {
				time.AfterFunc(tc.stopAfter, func() { stopped.Store(true) })
			}
			guard := Guard{
				Launch:   func() bool { return true },
				Continue: func() bool { return !stopped.Load() },
			}
			res, err := r.Run(context.Background(), nil, "A2-"+tc.name, tc.timeout, guard)
			if err != nil {
				t.Fatalf("Run failed: %v", err)
			}
			if res.Outcome != tc.want {
				t.Fatalf("outcome=%v, want %v", res.Outcome, tc.want)
			}
			grandPID := waitForPIDFile(t, pidFile, 2*time.Second)
			if !waitPIDDead(grandPID, 2*time.Second) {
				_ = syscall.Kill(grandPID, syscall.SIGKILL)
				t.Fatalf("grandchild pid %d survived %s cleanup", grandPID, tc.name)
			}
		})
	}
}

func TestLinuxCooperativeCheckpointAndGraceExpiry(t *testing.T) {
	t.Run("cooperative_exit", func(t *testing.T) {
		reqFile := filepath.Join(t.TempDir(), "checkpoint.req")
		r := testRunner(t, fmt.Sprintf(`
while [ ! -f %q ]; do sleep 0.02; done
cat %q
exit 75
`, reqFile, reqFile))
		var signaled atomic.Bool
		var callbackReason atomic.Value
		time.AfterFunc(150*time.Millisecond, func() { signaled.Store(true) })
		guard := Guard{
			Launch:         func() bool { return true },
			Continue:       func() bool { return true },
			CheckpointFile: reqFile,
			CheckpointRequested: func() (string, time.Duration, bool) {
				if signaled.Load() {
					return "MANUAL", 3 * time.Second, true
				}
				return "", 0, false
			},
			OnCheckpointSignal: func(reason string) {
				callbackReason.Store(reason)
			},
		}
		res, err := r.Run(context.Background(), nil, "A3-cp", 10*time.Second, guard)
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if res.Outcome != pb.ResultOutcome_RESULT_OUTCOME_EXITED || res.GetExitCode() != 75 {
			t.Fatalf("expected exit 75, got %v code=%d stderr=%s", res.Outcome, res.GetExitCode(), res.Stderr.Data)
		}
		if !strings.Contains(string(res.Stdout.Data), "MANUAL") {
			t.Fatalf("expected MANUAL checkpoint reason in stdout, got %q", string(res.Stdout.Data))
		}
	})

	t.Run("grace_expiry_escalates_owner_activity", func(t *testing.T) {
		reqFile := filepath.Join(t.TempDir(), "checkpoint-hang.req")
		pidFile := filepath.Join(t.TempDir(), "grand.pid")
		r := testRunner(t, fmt.Sprintf(`
(sleep 30) &
echo $! > %q
sleep 30
`, pidFile))
		var phase atomic.Int32
		time.AfterFunc(100*time.Millisecond, func() { phase.Store(1) })
		time.AfterFunc(200*time.Millisecond, func() { phase.Store(2) })
		guard := Guard{
			Launch:         func() bool { return true },
			Continue:       func() bool { return true },
			CheckpointFile: reqFile,
			CheckpointRequested: func() (string, time.Duration, bool) {
				switch phase.Load() {
				case 1:
					return "MANUAL", 15 * time.Second, true
				case 2:
					return "OWNER_ACTIVITY", 250 * time.Millisecond, true
				default:
					return "", 0, false
				}
			},
		}
		start := time.Now()
		res, err := r.Run(context.Background(), nil, "A3-grace", 20*time.Second, guard)
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if res.Outcome != pb.ResultOutcome_RESULT_OUTCOME_LOCAL_STOP {
			t.Fatalf("expected LOCAL_STOP on tightened grace expiry, got %v", res.Outcome)
		}
		if elapsed > 4*time.Second {
			t.Fatalf("expected grace tightening to terminate quickly, elapsed=%v", elapsed)
		}
		grandPID := waitForPIDFile(t, pidFile, 2*time.Second)
		if !waitPIDDead(grandPID, 2*time.Second) {
			_ = syscall.Kill(grandPID, syscall.SIGKILL)
			t.Fatalf("grandchild pid %d survived grace expiry", grandPID)
		}
	})
}

func TestLinuxRecoverCleanupPIDReuseAndCorruptJournal(t *testing.T) {
	r := testRunner(t, "echo ok")
	hash := linuxStateHash(r.State)

	// 1. Corrupt journal fails closed with ErrUncertain and preserves the file.
	if err := os.WriteFile(r.journal(), []byte("{corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := r.Recover(); !errors.Is(err, ErrUncertain) {
		t.Fatalf("expected ErrUncertain for corrupt journal, got %v", err)
	}
	if _, err := os.Stat(r.journal()); err != nil {
		t.Fatalf("corrupt journal must not be removed: %v", err)
	}

	// 2. Launching journal with pid==0 and no cgroup fails closed.
	launching, _ := json.Marshal(linuxJobJournal{
		Version:         linuxJournalVersion,
		WorkerStateHash: hash,
		AttemptID:       "A4-launch",
		Phase:           linuxPhaseLaunching,
		BootID:          readBootID(),
	})
	if err := os.WriteFile(r.journal(), launching, 0600); err != nil {
		t.Fatal(err)
	}
	if err := r.Recover(); !errors.Is(err, ErrUncertain) {
		t.Fatalf("expected ErrUncertain for ambiguous launching journal, got %v", err)
	}

	// 3. PID-reuse guard: wrong start_ticks must NOT kill victim process.
	victim := exec.Command("/bin/sh", "-c", "sleep 30")
	victim.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := victim.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = syscall.Kill(-victim.Process.Pid, syscall.SIGKILL)
		_ = victim.Wait()
	}()
	vst, err := readProcStat(victim.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	reuseJournal, _ := json.Marshal(linuxJobJournal{
		Version:         linuxJournalVersion,
		WorkerStateHash: hash,
		AttemptID:       "A4-reuse",
		Phase:           linuxPhaseRunning,
		PID:             victim.Process.Pid,
		PGID:            vst.PGRP,
		StartTicks:      vst.StartTicks + 99999,
		BootID:          readBootID(),
	})
	if err := os.WriteFile(r.journal(), reuseJournal, 0600); err != nil {
		t.Fatal(err)
	}
	if err := r.Recover(); err != nil {
		t.Fatalf("Recover failed on PID reuse case: %v", err)
	}
	if !pidIsAlive(victim.Process.Pid) {
		t.Fatalf("Recover killed unrelated victim pid %d despite start_ticks mismatch", victim.Process.Pid)
	}

	// 4. Boot-ID mismatch must NOT kill victim process.
	bootJournal, _ := json.Marshal(linuxJobJournal{
		Version:         linuxJournalVersion,
		WorkerStateHash: hash,
		AttemptID:       "A4-boot",
		Phase:           linuxPhaseRunning,
		PID:             victim.Process.Pid,
		PGID:            vst.PGRP,
		StartTicks:      vst.StartTicks,
		BootID:          "00000000-0000-0000-0000-000000000000",
	})
	if err := os.WriteFile(r.journal(), bootJournal, 0600); err != nil {
		t.Fatal(err)
	}
	if err := r.Recover(); err != nil {
		t.Fatalf("Recover failed on boot_id mismatch: %v", err)
	}
	if !pidIsAlive(victim.Process.Pid) {
		t.Fatalf("Recover killed victim pid %d despite boot_id mismatch", victim.Process.Pid)
	}

	// 5. Real matching leader + grandchild group MUST be terminated by Recover().
	grandFile := filepath.Join(t.TempDir(), "recover-grand.pid")
	target := exec.Command("/bin/sh", "-c", fmt.Sprintf("(sleep 30) & echo $! > %q; wait", grandFile))
	target.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := target.Start(); err != nil {
		t.Fatal(err)
	}
	defer target.Wait()
	grandPID := waitForPIDFile(t, grandFile, 2*time.Second)
	tst, err := readProcStat(target.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	liveJournal, _ := json.Marshal(linuxJobJournal{
		Version:         linuxJournalVersion,
		WorkerStateHash: hash,
		AttemptID:       "A4-live",
		Phase:           linuxPhaseRunning,
		PID:             target.Process.Pid,
		PGID:            tst.PGRP,
		StartTicks:      tst.StartTicks,
		BootID:          readBootID(),
	})
	if err := os.WriteFile(r.journal(), liveJournal, 0600); err != nil {
		t.Fatal(err)
	}
	if err := r.Recover(); err != nil {
		t.Fatalf("Recover failed on matching live tree: %v", err)
	}
	if !waitPIDDead(target.Process.Pid, 2*time.Second) || !waitPIDDead(grandPID, 2*time.Second) {
		_ = syscall.Kill(-target.Process.Pid, syscall.SIGKILL)
		t.Fatalf("Recover left survivors: leader=%v grand=%v", pidIsAlive(target.Process.Pid), pidIsAlive(grandPID))
	}
	if _, err := os.Stat(r.journal()); !os.IsNotExist(err) {
		t.Fatalf("expected active-job journal removed after successful Recover, err=%v", err)
	}
}

func TestLinuxCgroupV2FallbackWhenRootUnwritable(t *testing.T) {
	r := testRunner(t, "echo ok")
	r.CgroupRoot = filepath.Join(t.TempDir(), "nonexistent-cgroup")
	if got := r.SupervisionMode(); got != SupervisionPGIDOnly {
		t.Fatalf("expected pgid_only fallback when cgroup root unavailable, got %q", got)
	}
	res, err := r.Run(context.Background(), nil, "A5-fallback", 5*time.Second, allowGuard())
	if err != nil || res.Outcome != pb.ResultOutcome_RESULT_OUTCOME_EXITED || res.GetExitCode() != 0 {
		t.Fatalf("fallback Run failed: res=%+v err=%v", res, err)
	}
}
