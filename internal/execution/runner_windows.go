package execution

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"golang.org/x/sys/windows"
)

const jobListAttribute = 0x0002000D

var tickCount = windows.NewLazySystemDLL("kernel32.dll").NewProc("GetTickCount64")

// Clock measures elapsed time including time spent suspended on Windows.
func Clock() time.Duration {
	value, _, _ := tickCount.Call()
	return time.Duration(value) * time.Millisecond
}
func (r Runner) Ready() bool {
	if windows.GetCurrentProcessToken().IsElevated() || windows.RtlGetVersion().MajorVersion < 10 || runtime.GOARCH != "amd64" || !r.Configured() {
		return false
	}
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return false
	}
	defer windows.CloseHandle(job)
	return configureJob(job) == nil
}
func (r Runner) SupervisionMode() string { return "job_object" }
func configureJob(job windows.Handle) error {
	limits := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{}
	limits.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	_, err := windows.SetInformationJobObject(job, windows.JobObjectExtendedLimitInformation, uintptr(unsafe.Pointer(&limits)), uint32(unsafe.Sizeof(limits)))
	return err
}

type accounting struct {
	TotalUserTime, TotalKernelTime, ThisPeriodUserTime, ThisPeriodKernelTime       int64
	TotalPageFaultCount, TotalProcesses, ActiveProcesses, TotalTerminatedProcesses uint32
}

func empty(job windows.Handle) (bool, error) {
	var a accounting
	err := windows.QueryInformationJobObject(job, windows.JobObjectBasicAccountingInformation, uintptr(unsafe.Pointer(&a)), uint32(unsafe.Sizeof(a)), nil)
	return a.ActiveProcesses == 0, err
}
func cleanup(job windows.Handle) error {
	done, err := empty(job)
	if err != nil {
		return ErrUncertain
	}
	if done {
		return nil
	}
	if err = windows.TerminateJobObject(job, 1); err != nil {
		return ErrUncertain
	}
	deadline := Clock() + 4*time.Second
	for Clock() < deadline {
		done, err = empty(job)
		if err != nil {
			return ErrUncertain
		}
		if done {
			return nil
		}
		time.Sleep(10 * time.Millisecond)
	}
	return ErrUncertain
}
func (r Runner) journal() string { return filepath.Join(r.State, "active-job") }
func (r Runner) jobPrefix() string {
	digest := sha256.Sum256([]byte(strings.ToLower(r.State)))
	return "Global\\Fabric-" + hex.EncodeToString(digest[:]) + "-"
}
func (r Runner) Recover() error {
	data, err := os.ReadFile(r.journal())
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	name := string(data)
	if !strings.HasPrefix(name, r.jobPrefix()) || len(name) > 150 {
		return ErrUncertain
	}
	p, err := windows.UTF16PtrFromString(name)
	if err != nil {
		return err
	}
	job, err := windows.CreateJobObject(nil, p)
	if err != nil {
		return err
	}
	defer windows.CloseHandle(job)
	if err = cleanup(job); err != nil {
		return err
	}
	return os.Remove(r.journal())
}
func pipe() (read, write windows.Handle, err error) {
	sa := windows.SecurityAttributes{Length: uint32(unsafe.Sizeof(windows.SecurityAttributes{})), InheritHandle: 1}
	if err = windows.CreatePipe(&read, &write, &sa, 0); err != nil {
		return
	}
	if err = windows.SetHandleInformation(read, windows.HANDLE_FLAG_INHERIT, 0); err != nil {
		windows.CloseHandle(read)
		windows.CloseHandle(write)
	}
	return
}
func (r Runner) run(ctx context.Context, args []string, attempt string, timeout time.Duration, guard Guard) (out *pb.Result, err error) {
	stdout := capture{onWrite: guard.OnStdout}
	stderr := capture{onWrite: guard.OnStderr}
	outcome := pb.ResultOutcome_RESULT_OUTCOME_START_FAILED
	failure := func() *pb.Result { return result(outcome, nil, &stdout, &stderr) }
	if !r.Ready() {
		return failure(), nil
	}
	name := r.jobPrefix() + attempt
	if err = localstate.Write(r.journal(), []byte(name)); err != nil {
		return nil, ErrUncertain
	}
	jobName, e := windows.UTF16PtrFromString(name)
	if e != nil {
		return nil, ErrUncertain
	}
	job, e := windows.CreateJobObject(nil, jobName)
	if e != nil {
		return nil, ErrUncertain
	}
	defer windows.CloseHandle(job)
	defer func() {
		if cleanup(job) != nil {
			out, err = nil, ErrUncertain
			return
		}
		if e := os.Remove(r.journal()); e != nil {
			out, err = nil, ErrUncertain
		}
	}()
	if configureJob(job) != nil {
		return failure(), nil
	}
	stdoutR, stdoutW, e := pipe()
	if e != nil {
		return failure(), nil
	}
	defer func() {
		if stdoutW != 0 {
			windows.CloseHandle(stdoutW)
		}
	}()
	stdoutFile := os.NewFile(uintptr(stdoutR), "stdout")
	defer stdoutFile.Close()
	stderrR, stderrW, e := pipe()
	if e != nil {
		return failure(), nil
	}
	defer func() {
		if stderrW != 0 {
			windows.CloseHandle(stderrW)
		}
	}()
	stderrFile := os.NewFile(uintptr(stderrR), "stderr")
	defer stderrFile.Close()
	sa := windows.SecurityAttributes{Length: uint32(unsafe.Sizeof(windows.SecurityAttributes{})), InheritHandle: 1}
	nul, _ := windows.UTF16PtrFromString("NUL")
	stdin, e := windows.CreateFile(nul, windows.GENERIC_READ, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE, &sa, windows.OPEN_EXISTING, 0, 0)
	if e != nil {
		return failure(), nil
	}
	defer windows.CloseHandle(stdin)
	attrs, e := windows.NewProcThreadAttributeList(2)
	if e != nil {
		return failure(), nil
	}
	defer attrs.Delete()
	handles := []windows.Handle{stdin, stdoutW, stderrW}
	if e = attrs.Update(windows.PROC_THREAD_ATTRIBUTE_HANDLE_LIST, unsafe.Pointer(&handles[0]), uintptr(len(handles))*unsafe.Sizeof(handles[0])); e != nil {
		return failure(), nil
	}
	if e = attrs.Update(jobListAttribute, unsafe.Pointer(&job), unsafe.Sizeof(job)); e != nil {
		return failure(), nil
	}
	si := windows.StartupInfoEx{StartupInfo: windows.StartupInfo{Cb: uint32(unsafe.Sizeof(windows.StartupInfoEx{})), Flags: windows.STARTF_USESTDHANDLES, StdInput: stdin, StdOutput: stdoutW, StdErr: stderrW}, ProcThreadAttributeList: attrs.List()}
	exe, e := windows.UTF16PtrFromString(r.Executable)
	if e != nil {
		return failure(), nil
	}
	command, e := windows.UTF16PtrFromString(windows.ComposeCommandLine(append([]string{r.Executable}, args...)))
	if e != nil {
		return failure(), nil
	}
	dir, e := windows.UTF16PtrFromString(r.Workspace)
	if e != nil {
		return failure(), nil
	}
	// Use a minimal or explicitly scrubbed environment instead of inheriting any Fabric credentials.
	systemRoot := os.Getenv("SystemRoot")
	if systemRoot == "" {
		return failure(), nil
	}
	var env []uint16
	if len(r.Env) > 0 {
		hasSysRoot := false
		for _, kv := range r.Env {
			if strings.HasPrefix(strings.ToUpper(kv), "SYSTEMROOT=") {
				hasSysRoot = true
			}
			u16, err := windows.UTF16FromString(kv)
			if err != nil {
				return failure(), nil
			}
			env = append(env, u16...)
		}
		if !hasSysRoot {
			u16, err := windows.UTF16FromString("SystemRoot=" + systemRoot)
			if err != nil {
				return failure(), nil
			}
			env = append(env, u16...)
		}
		env = append(env, 0)
	} else {
		env = append(windows.StringToUTF16("SystemRoot="+systemRoot), 0)
	}
	if ctx.Err() != nil || !guard.Launch() || !guard.Continue() {
		return nil, ErrNotLaunched
	}
	var pi windows.ProcessInformation
	started := Clock()
	if e = windows.CreateProcess(exe, command, nil, nil, true, windows.CREATE_SUSPENDED|windows.CREATE_UNICODE_ENVIRONMENT|windows.EXTENDED_STARTUPINFO_PRESENT|windows.CREATE_NO_WINDOW, &env[0], dir, &si.StartupInfo, &pi); e != nil {
		return failure(), nil
	}
	defer windows.CloseHandle(pi.Process)
	defer windows.CloseHandle(pi.Thread)
	// Close the parent copies before starting concurrent readers.
	windows.CloseHandle(stdoutW)
	stdoutW = 0
	windows.CloseHandle(stderrW)
	stderrW = 0
	var drains sync.WaitGroup
	var stdoutErr, stderrErr error
	drains.Add(2)
	go func() { defer drains.Done(); _, stdoutErr = io.Copy(&stdout, stdoutFile) }()
	go func() { defer drains.Done(); _, stderrErr = io.Copy(&stderr, stderrFile) }()
	if ctx.Err() != nil || !guard.Launch() || !guard.Continue() {
		outcome = pb.ResultOutcome_RESULT_OUTCOME_LOCAL_STOP
	} else {
		started = Clock()
		_, e = windows.ResumeThread(pi.Thread)
	}
	if e == nil && outcome != pb.ResultOutcome_RESULT_OUTCOME_LOCAL_STOP {
		slog.Info("process launched", "attempt", attempt, "pid", pi.ProcessId)
		outcome = pb.ResultOutcome_RESULT_OUTCOME_EXITED
		var checkpointSignaled bool
		var checkpointDeadline time.Duration
		var checkpointReason string
		for {
			if ctx.Err() != nil || !guard.Continue() {
				outcome = pb.ResultOutcome_RESULT_OUTCOME_LOCAL_STOP
				break
			}
			now := Clock()
			if now >= started+timeout {
				outcome = pb.ResultOutcome_RESULT_OUTCOME_TIMED_OUT
				break
			}
			if !checkpointSignaled && guard.CheckpointRequested != nil && guard.CheckpointFile != "" {
				if reason, grace, ok := guard.CheckpointRequested(); ok {
					checkpointSignaled = true
					checkpointReason = reason
					checkpointDeadline = min(now+grace, started+timeout-time.Second)
					reqFile := guard.CheckpointFile
					onSignal := guard.OnCheckpointSignal
					go func() {
						if err := localstate.Write(reqFile, []byte(reason)); err != nil {
							slog.Warn("checkpoint signal write failed", "attempt", attempt, "error", err.Error())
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
				break
			}
			event, e := windows.WaitForSingleObject(pi.Process, 25)
			if e != nil {
				return nil, ErrUncertain
			}
			if event == windows.WAIT_OBJECT_0 {
				break
			}
		}
	}
	if e = cleanup(job); e != nil {
		return nil, e
	}
	drains.Wait()
	if stdoutErr != nil || stderrErr != nil {
		return nil, ErrUncertain
	}
	slog.Info("process tree exited", "attempt", attempt, "pid", pi.ProcessId, "outcome", outcome.String(), "elapsed_ms", (Clock() - started).Milliseconds())
	if outcome == pb.ResultOutcome_RESULT_OUTCOME_EXITED {
		var exit uint32
		if windows.GetExitCodeProcess(pi.Process, &exit) != nil {
			return nil, ErrUncertain
		}
		code := int32(exit)
		return result(outcome, &code, &stdout, &stderr), nil
	}
	return result(outcome, nil, &stdout, &stderr), nil
}
