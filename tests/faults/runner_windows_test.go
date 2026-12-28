package faults

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"golang.org/x/sys/windows"
)

func allow() bool { return true }

func helper(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "process.exe")
	c := exec.Command("go", "build", "-o", p, "./tests/helpers/process")
	c.Dir = "../.."
	if out, err := c.CombinedOutput(); err != nil {
		t.Fatalf("build helper: %v %s", err, out)
	}
	return p
}
func pids(t *testing.T, dir string) []uint32 {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		data, _ := os.ReadFile(filepath.Join(dir, "pids"))
		fields := strings.Fields(string(data))
		if len(fields) >= 2 {
			var ids []uint32
			for _, f := range fields {
				n, err := strconv.ParseUint(f, 10, 32)
				if err != nil {
					t.Fatal(err)
				}
				ids = append(ids, uint32(n))
			}
			return ids
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("fixture did not record process IDs")
	return nil
}
func assertExited(t *testing.T, ids []uint32) {
	t.Helper()
	for _, id := range ids {
		h, err := windows.OpenProcess(windows.SYNCHRONIZE, false, id)
		if err == windows.ERROR_INVALID_PARAMETER {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		event, err := windows.WaitForSingleObject(h, 2000)
		windows.CloseHandle(h)
		if err != nil || event != windows.WAIT_OBJECT_0 {
			t.Fatalf("process %d survived: event %d err %v", id, event, err)
		}
	}
	t.Logf("confirmed exited process IDs %v", ids)
}
func TestWindowsProcessTree(t *testing.T) {
	r := execution.Runner{State: t.TempDir(), Workspace: t.TempDir(), Executable: helper(t)}
	if !r.Ready() {
		t.Fatal("Windows Job Object adapter unavailable")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	var outcome *pb.Result
	var err error
	go func() {
		outcome, err = r.Run(ctx, []string{"1", "100"}, "A1", time.Minute, execution.Guard{Launch: allow, Continue: allow})
		close(done)
	}()
	ids := pids(t, r.Workspace)
	stop := time.Now()
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("runner did not exit")
	}
	if err != nil || outcome.GetOutcome() != pb.ResultOutcome_RESULT_OUTCOME_LOCAL_STOP {
		t.Fatalf("outcome %v err %v", outcome, err)
	}
	assertExited(t, ids)
	t.Logf("owner stop to confirmed process tree exit: %v", time.Since(stop))
}
func TestWindowsOutputAndTimeout(t *testing.T) {
	r := execution.Runner{State: t.TempDir(), Workspace: t.TempDir(), Executable: helper(t)}
	out, err := r.Run(context.Background(), []string{"2", "100"}, "A1", 5*time.Second, execution.Guard{Launch: allow, Continue: allow})
	if err != nil || out.GetExitCode() != 0 || out.GetOutcome() != pb.ResultOutcome_RESULT_OUTCOME_EXITED || len(out.GetStdout().GetData()) != 16384 || len(out.GetStderr().GetData()) != 16384 || !out.GetStdout().GetTruncated() || !out.GetStderr().GetTruncated() || out.GetStdout().Data[0] != 255 || out.GetStdout().Data[1] != 0 {
		t.Fatalf("unexpected capture/outcome: %v", err)
	}
	started := time.Now()
	out, err = r.Run(context.Background(), []string{"1", "100"}, "A2", 700*time.Millisecond, execution.Guard{Launch: allow, Continue: allow})
	if err != nil || out.GetOutcome() != pb.ResultOutcome_RESULT_OUTCOME_TIMED_OUT {
		t.Fatalf("timeout result %v error %v", out, err)
	}
	assertExited(t, pids(t, r.Workspace))
	t.Logf("timeout 700ms; observed cleanup %v", time.Since(started))
	r.Executable = filepath.Join(r.Workspace, "missing.exe")
	out, err = r.Run(context.Background(), nil, "A3", time.Second, execution.Guard{Launch: allow, Continue: allow})
	if err != nil || out.GetOutcome() != pb.ResultOutcome_RESULT_OUTCOME_START_FAILED {
		t.Fatalf("missing executable result %v error %v", out, err)
	}
}
func TestCrashHarness(t *testing.T) {
	if os.Getenv("FABRIC_CRASH_TEST") != "1" {
		return
	}
	r := execution.Runner{State: os.Getenv("CRASH_STATE"), Workspace: os.Getenv("CRASH_WORKSPACE"), Executable: os.Getenv("CRASH_EXE")}
	_, err := r.Run(context.Background(), []string{"1", "100"}, "A1", time.Minute, execution.Guard{Launch: allow, Continue: allow})
	if err != nil {
		t.Fatal(err)
	}
}
func TestAbruptWorkerExit(t *testing.T) {
	r := execution.Runner{State: t.TempDir(), Workspace: t.TempDir(), Executable: helper(t)}
	cmd := exec.Command(os.Args[0], "-test.run=^TestCrashHarness$")
	cmd.Env = append(os.Environ(), "FABRIC_CRASH_TEST=1", "CRASH_STATE="+r.State, "CRASH_WORKSPACE="+r.Workspace, "CRASH_EXE="+r.Executable)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { cmd.Process.Kill(); cmd.Wait() }()
	ids := pids(t, r.Workspace)
	started := time.Now()
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	assertExited(t, ids)
	if err := r.Recover(); err != nil {
		t.Fatal(err)
	}
	t.Logf("abrupt supervisor termination and recovery: %v", time.Since(started))
	if _, err := os.Stat(filepath.Join(r.State, "active-job")); !os.IsNotExist(err) {
		t.Fatal(fmt.Sprintf("unexpected journal status: %v", err))
	}
}

func TestElapsedGapCleanup(t *testing.T) {
	r := execution.Runner{State: t.TempDir(), Workspace: t.TempDir(), Executable: helper(t)}
	var elapsedGap atomic.Int64
	deadline := execution.Clock() + 25*time.Second
	guard := execution.Guard{Launch: allow, Continue: func() bool { return execution.Clock()+time.Duration(elapsedGap.Load()) < deadline }}
	done := make(chan struct{})
	var out *pb.Result
	var err error
	go func() {
		out, err = r.Run(context.Background(), []string{"1", "100"}, "A1", time.Minute, guard)
		close(done)
	}()
	ids := pids(t, r.Workspace)
	start := time.Now()
	// Model the elapsed-time jump observed after a sleep longer than a grant.
	elapsedGap.Store(int64(time.Minute))
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("cleanup did not follow elapsed-time gap")
	}
	if err != nil || out.GetOutcome() != pb.ResultOutcome_RESULT_OUTCOME_LOCAL_STOP {
		t.Fatalf("resume-like gap result %v, %v", out, err)
	}
	assertExited(t, ids)
	t.Logf("simulated elapsed-time jump to confirmed tree exit: %v", time.Since(start))
}

func TestActivityBetweenCreationAndResume(t *testing.T) {
	r := execution.Runner{State: t.TempDir(), Workspace: t.TempDir(), Executable: helper(t)}
	checks := 0
	out, err := r.Run(context.Background(), []string{"3", "100"}, "A1", time.Minute, execution.Guard{Launch: func() bool { checks++; return checks == 1 }, Continue: allow})
	if err != nil || out.GetOutcome() != pb.ResultOutcome_RESULT_OUTCOME_LOCAL_STOP || checks != 2 {
		t.Fatalf("unexpected post-create guard result %v %v", out, err)
	}
	if _, err := os.Stat(filepath.Join(r.Workspace, "launches")); !os.IsNotExist(err) {
		t.Fatal("suspended process executed")
	}
	if _, err := os.Stat(filepath.Join(r.State, "active-job")); !os.IsNotExist(err) {
		t.Fatal("suspended process cleanup not confirmed")
	}
}
