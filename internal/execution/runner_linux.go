//go:build linux

package execution

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"golang.org/x/sys/unix"
)

var origin = time.Now()

// Clock measures monotonic elapsed time including host suspend on Linux.
func Clock() time.Duration {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_BOOTTIME, &ts); err != nil {
		if err2 := unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts); err2 != nil {
			return time.Since(origin)
		}
	}
	return time.Duration(ts.Sec)*time.Second + time.Duration(ts.Nsec)
}

func (r Runner) Ready() bool {
	return os.Geteuid() != 0 && (runtime.GOARCH == "amd64" || runtime.GOARCH == "arm64") && r.Configured()
}

func (r Runner) journal() string { return filepath.Join(r.State, "active-job") }

func readBootID() string {
	data, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(data))
}

func readProcStat(pid int) (procStatFields, error) {
	data, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "stat"))
	if err != nil {
		return procStatFields{}, err
	}
	return parseProcStat(string(data))
}

func pgidHasLiveProcesses(pgid int) (bool, error) {
	err := syscall.Kill(-pgid, 0)
	if errors.Is(err, syscall.ESRCH) {
		return false, nil
	}
	if errors.Is(err, syscall.EPERM) {
		return true, ErrUncertain
	}
	entries, rerr := os.ReadDir("/proc")
	if rerr != nil {
		return true, ErrUncertain
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		pid, perr := strconv.Atoi(entry.Name())
		if perr != nil || pid <= 0 {
			continue
		}
		st, serr := readProcStat(pid)
		if serr != nil {
			// Process exited mid-scan.
			if os.IsNotExist(serr) {
				continue
			}
			continue
		}
		if st.PGRP == pgid && st.State != 'Z' && st.State != 'X' {
			return true, nil
		}
	}
	return false, nil
}

func cleanupPGID(pgid int) error {
	if pgid <= 0 {
		return nil
	}
	if err := syscall.Kill(-pgid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
		if errors.Is(err, syscall.EPERM) {
			return ErrUncertain
		}
	}
	deadline := Clock() + 4*time.Second
	for Clock() < deadline {
		alive, err := pgidHasLiveProcesses(pgid)
		if err != nil {
			return ErrUncertain
		}
		if !alive {
			return nil
		}
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
		time.Sleep(10 * time.Millisecond)
	}
	return ErrUncertain
}

func (r Runner) writeJournal(j linuxJobJournal) error {
	data, err := json.Marshal(j)
	if err != nil {
		return err
	}
	return localstate.Write(r.journal(), data)
}

func (r Runner) Recover() error {
	data, err := os.ReadFile(r.journal())
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	var j linuxJobJournal
	if json.Unmarshal(data, &j) != nil {
		return ErrUncertain
	}
	hash := linuxStateHash(r.State)
	if j.Version != linuxJournalVersion || j.WorkerStateHash != hash || !validAttemptToken(j.AttemptID) {
		return ErrUncertain
	}
	if j.Phase != linuxPhaseLaunching && j.Phase != linuxPhaseRunning {
		return ErrUncertain
	}
	// If the host rebooted, ephemeral PIDs/PGIDs and cgroupfs dirs are gone.
	if j.BootID != "" {
		if curBoot := readBootID(); curBoot != "" && j.BootID != curBoot {
			if err := os.Remove(r.journal()); err != nil && !os.IsNotExist(err) {
				return ErrUncertain
			}
			return nil
		}
	}
	if j.CgroupPath != "" {
		allowedRoot := strings.TrimSpace(r.CgroupRoot)
		if allowedRoot == "" {
			allowedRoot = strings.TrimSpace(os.Getenv("FABRIC_CGROUP_ROOT"))
		}
		if !validateCgroupChildPath(j.CgroupPath, allowedRoot, hash) {
			return ErrUncertain
		}
		if err := cleanupCgroupDir(j.CgroupPath); err != nil {
			return ErrUncertain
		}
		if j.Phase == linuxPhaseLaunching && j.PID == 0 {
			if err := os.Remove(r.journal()); err != nil && !os.IsNotExist(err) {
				return ErrUncertain
			}
			return nil
		}
	}
	if j.Phase == linuxPhaseLaunching && j.PID == 0 && j.CgroupPath == "" {
		// Worker crashed between pre-launch journal write and cmd.Start() return
		// in pgid_only mode; fail closed rather than guessing no child launched.
		return ErrUncertain
	}
	if j.PID > 0 && j.PGID > 0 && j.StartTicks > 0 {
		st, serr := readProcStat(j.PID)
		if os.IsNotExist(serr) {
			// Leader already exited and was reaped; never blindly signal a
			// possibly reused PGID (cgroup cleanup above already handled cgroup_v2).
			if err := os.Remove(r.journal()); err != nil && !os.IsNotExist(err) {
				return ErrUncertain
			}
			return nil
		}
		if serr != nil {
			return ErrUncertain
		}
		if st.StartTicks != j.StartTicks || st.PGRP != j.PGID {
			// PID was reused by an unrelated process; do not kill it.
			slog.Warn("skipping journaled pid after start_ticks mismatch", "attempt", j.AttemptID, "pid", j.PID)
			if err := os.Remove(r.journal()); err != nil && !os.IsNotExist(err) {
				return ErrUncertain
			}
			return nil
		}
		if err := cleanupPGID(j.PGID); err != nil {
			return ErrUncertain
		}
	}
	if err := os.Remove(r.journal()); err != nil && !os.IsNotExist(err) {
		return ErrUncertain
	}
	return nil
}

func minimalLinuxEnv(workspace string) []string {
	return []string{
		"PATH=/usr/local/bin:/usr/bin:/bin",
		"HOME=" + workspace,
		"LANG=C.UTF-8",
	}
}

func waitExitCode(ps *os.ProcessState) int32 {
	if ps == nil {
		return 1
	}
	if code := ps.ExitCode(); code >= 0 {
		return int32(code)
	}
	if ws, ok := ps.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return int32(128 + ws.Signal())
	}
	return 1
}

func (r Runner) run(ctx context.Context, args []string, attempt string, timeout time.Duration, guard Guard) (out *pb.Result, err error) {
	stdout := capture{onWrite: guard.OnStdout}
	stderr := capture{onWrite: guard.OnStderr}
	outcome := pb.ResultOutcome_RESULT_OUTCOME_START_FAILED
	failure := func() *pb.Result { return result(outcome, nil, &stdout, &stderr) }
	if !r.Ready() {
		return failure(), nil
	}
	if !validAttemptToken(attempt) {
		return failure(), nil
	}
	if ctx.Err() != nil || !guard.Launch() || !guard.Continue() {
		return nil, ErrNotLaunched
	}

	hash := linuxStateHash(r.State)
	bootID := readBootID()
	cg, cgErr := r.createAttemptCgroup(attempt, hash)
	if cgErr != nil {
		return failure(), nil
	}
	defer cg.close()

	mode := SupervisionPGIDOnly
	cgPath := ""
	if cg != nil {
		mode = SupervisionCgroupV2
		cgPath = cg.path
	}

	journal := linuxJobJournal{
		Version:         linuxJournalVersion,
		WorkerStateHash: hash,
		AttemptID:       attempt,
		Phase:           linuxPhaseLaunching,
		BootID:          bootID,
		CgroupPath:      cgPath,
	}
	if err = r.writeJournal(journal); err != nil {
		if cg != nil {
			_ = cleanupCgroupDir(cg.path)
		}
		return nil, ErrUncertain
	}

	journalRemoved := false
	pgidToKill := 0
	cleanupConfirmed := false
	defer func() {
		if !cleanupConfirmed {
			cleanErr := error(nil)
			if cg != nil {
				if cerr := cleanupCgroupDir(cg.path); cerr != nil {
					cleanErr = cerr
				}
			}
			if pgidToKill > 0 {
				if perr := cleanupPGID(pgidToKill); perr != nil {
					cleanErr = perr
				}
			}
			if cleanErr != nil {
				out, err = nil, ErrUncertain
				return
			}
			if !journalRemoved {
				if rerr := os.Remove(r.journal()); rerr != nil && !os.IsNotExist(rerr) {
					out, err = nil, ErrUncertain
				}
			}
		}
	}()

	if ctx.Err() != nil || !guard.Continue() {
		if cg != nil {
			if cerr := cleanupCgroupDir(cg.path); cerr != nil {
				return nil, ErrUncertain
			}
		}
		if rerr := os.Remove(r.journal()); rerr != nil && !os.IsNotExist(rerr) {
			return nil, ErrUncertain
		}
		journalRemoved = true
		cleanupConfirmed = true
		return nil, ErrNotLaunched
	}

	devNull, e := os.OpenFile(os.DevNull, os.O_RDONLY, 0)
	if e != nil {
		return failure(), nil
	}
	stdoutR, stdoutW, e := os.Pipe()
	if e != nil {
		devNull.Close()
		return failure(), nil
	}
	stderrR, stderrW, e := os.Pipe()
	if e != nil {
		devNull.Close()
		stdoutR.Close()
		stdoutW.Close()
		return failure(), nil
	}
	closeParentWrites := func() {
		if devNull != nil {
			devNull.Close()
			devNull = nil
		}
		if stdoutW != nil {
			stdoutW.Close()
			stdoutW = nil
		}
		if stderrW != nil {
			stderrW.Close()
			stderrW = nil
		}
	}
	defer func() {
		closeParentWrites()
		if stdoutR != nil {
			stdoutR.Close()
		}
		if stderrR != nil {
			stderrR.Close()
		}
	}()

	procEnv := minimalLinuxEnv(r.Workspace)
	if len(r.Env) > 0 {
		procEnv = append([]string(nil), r.Env...)
	}
	cmd := exec.Command(r.Executable, args...)
	cmd.Dir = r.Workspace
	cmd.Env = procEnv
	cmd.Stdin = devNull
	cmd.Stdout = stdoutW
	cmd.Stderr = stderrW
	sysAttr := &syscall.SysProcAttr{Setpgid: true}
	usedCgroupFD := false
	if cg != nil && cg.dirFD >= 0 {
		sysAttr.UseCgroupFD = true
		sysAttr.CgroupFD = cg.dirFD
		usedCgroupFD = true
	}
	cmd.SysProcAttr = sysAttr

	started := Clock()
	startErr := cmd.Start()
	if startErr != nil && usedCgroupFD {
		// Some kernels or delegated setups disallow CLONE_INTO_CGROUP; retry
		// once with plain Setpgid and attach via cgroup.procs after start.
		sysAttr.UseCgroupFD = false
		sysAttr.CgroupFD = 0
		usedCgroupFD = false
		cmd = exec.Command(r.Executable, args...)
		cmd.Dir = r.Workspace
		cmd.Env = procEnv
		cmd.Stdin = devNull
		cmd.Stdout = stdoutW
		cmd.Stderr = stderrW
		cmd.SysProcAttr = sysAttr
		started = Clock()
		startErr = cmd.Start()
	}
	closeParentWrites()
	if startErr != nil {
		if cg != nil {
			if cerr := cleanupCgroupDir(cg.path); cerr != nil {
				return nil, ErrUncertain
			}
		}
		if rerr := os.Remove(r.journal()); rerr != nil && !os.IsNotExist(rerr) {
			return nil, ErrUncertain
		}
		journalRemoved = true
		cleanupConfirmed = true
		return failure(), nil
	}

	pid := cmd.Process.Pid
	pgidToKill = pid
	if cg != nil && !usedCgroupFD {
		if aerr := attachPIDToCgroup(cg.path, pid); aerr != nil {
			// Child may have already exited (ENOENT/ESRCH) before we moved it.
			if !errors.Is(aerr, syscall.ESRCH) && !os.IsNotExist(aerr) {
				slog.Warn("cgroup.procs attach failed; continuing with pgid cleanup", "attempt", attempt, "pid", pid, "error", aerr.Error())
			}
		}
	}

	var startTicks uint64
	if st, serr := readProcStat(pid); serr == nil {
		startTicks = st.StartTicks
	}
	journal.Phase = linuxPhaseRunning
	journal.PID = pid
	journal.PGID = pid
	journal.StartTicks = startTicks
	if jerr := r.writeJournal(journal); jerr != nil {
		// Keep pgidToKill set so deferred cleanup kills the group and fails closed.
		_ = cmd.Wait()
		return nil, ErrUncertain
	}

	var drains sync.WaitGroup
	var stdoutErr, stderrErr error
	drainsDone := make(chan struct{})
	drains.Add(2)
	go func() { defer drains.Done(); _, stdoutErr = io.Copy(&stdout, stdoutR) }()
	go func() { defer drains.Done(); _, stderrErr = io.Copy(&stderr, stderrR) }()
	go func() { drains.Wait(); close(drainsDone) }()

	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()

	slog.Info("process launched", "attempt", attempt, "pid", pid, "pgid", pid, "supervision_mode", mode)

	leaderExited := false
	outcome = pb.ResultOutcome_RESULT_OUTCOME_EXITED
	var checkpointSignaled bool
	var checkpointDeadline time.Duration
	var checkpointReason string
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()

loop:
	for {
		if ctx.Err() != nil || !guard.Continue() {
			outcome = pb.ResultOutcome_RESULT_OUTCOME_LOCAL_STOP
			break loop
		}
		now := Clock()
		if now >= started+timeout {
			outcome = pb.ResultOutcome_RESULT_OUTCOME_TIMED_OUT
			break loop
		}
		if !checkpointSignaled && guard.CheckpointRequested != nil && guard.CheckpointFile != "" {
			if reason, grace, ok := guard.CheckpointRequested(); ok {
				checkpointSignaled = true
				checkpointReason = reason
				checkpointDeadline = min(now+grace, started+timeout-time.Second)
				reqFile := guard.CheckpointFile
				onSignal := guard.OnCheckpointSignal
				go func() {
					if werr := localstate.Write(reqFile, []byte(reason)); werr != nil {
						slog.Warn("checkpoint signal write failed", "attempt", attempt, "error", werr.Error())
					}
					if onSignal != nil {
						onSignal(reason)
					}
				}()
				slog.Info("checkpoint signaled", "attempt", attempt, "reason", reason, "grace_ms", grace.Milliseconds())
			}
		}
		if checkpointSignaled && checkpointReason == "MANUAL" && guard.CheckpointRequested != nil {
			if reason, grace, ok := guard.CheckpointRequested(); ok && reason == "OWNER_ACTIVITY" {
				checkpointReason = reason
				checkpointDeadline = min(checkpointDeadline, now+grace)
			}
		}
		if checkpointSignaled && now >= checkpointDeadline {
			slog.Warn("checkpoint save deadline exceeded; terminating process tree", "attempt", attempt, "reason", checkpointReason)
			outcome = pb.ResultOutcome_RESULT_OUTCOME_LOCAL_STOP
			break loop
		}
		select {
		case <-waitCh:
			leaderExited = true
			break loop
		case <-ticker.C:
		}
	}

	// Confirmed teardown: kill cgroup (when active) and negative-PGID, reap
	// direct child, and verify zero live non-zombie survivors remain.
	var cleanErr error
	if cg != nil {
		if cerr := cleanupCgroupDir(cg.path); cerr != nil {
			cleanErr = cerr
		}
	}
	if perr := cleanupPGID(pgidToKill); perr != nil {
		cleanErr = perr
	}
	if !leaderExited {
		select {
		case <-waitCh:
			leaderExited = true
		case <-time.After(4 * time.Second):
			cleanErr = ErrUncertain
		}
	}
	if cleanErr != nil {
		return nil, ErrUncertain
	}
	if cg != nil {
		if cerr := cleanupCgroupDir(cg.path); cerr != nil {
			return nil, ErrUncertain
		}
	}

	select {
	case <-drainsDone:
	case <-time.After(2 * time.Second):
		// An escaped process may still hold a stdout/stderr write end open.
		// Unblock drain goroutines and fail closed.
		stdoutR.Close()
		stderrR.Close()
		stdoutR = nil
		stderrR = nil
		<-drainsDone
		return nil, ErrUncertain
	}
	if stdoutErr != nil || stderrErr != nil {
		return nil, ErrUncertain
	}
	if rerr := os.Remove(r.journal()); rerr != nil && !os.IsNotExist(rerr) {
		return nil, ErrUncertain
	}
	journalRemoved = true
	cleanupConfirmed = true

	slog.Info("process tree exited", "attempt", attempt, "pid", pid, "supervision_mode", mode, "outcome", outcome.String(), "elapsed_ms", (Clock() - started).Milliseconds())
	if outcome == pb.ResultOutcome_RESULT_OUTCOME_EXITED {
		code := waitExitCode(cmd.ProcessState)
		return result(outcome, &code, &stdout, &stderr), nil
	}
	return result(outcome, nil, &stdout, &stderr), nil
}
