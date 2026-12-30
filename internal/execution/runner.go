package execution

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"time"

	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
)

type Runner struct {
	State, Executable, Workspace string
	CgroupRoot                   string // Optional Linux delegated cgroup v2 root override.
	CgroupMemoryMaxMiB           uint32 // Optional Linux per-attempt cgroup v2 memory.max cap.
	CgroupPIDsMax                uint32 // Optional Linux per-attempt cgroup v2 pids.max cap.
}

// Guard separates admission checks from the authority needed by running work.
type Guard struct {
	Launch              func() bool
	Continue            func() bool
	CheckpointRequested func() (reason string, grace time.Duration, ok bool)
	CheckpointFile      string
	OnCheckpointSignal  func(reason string)
}

func (r Runner) Configured() bool {
	if !filepath.IsAbs(r.Executable) || !filepath.IsAbs(r.Workspace) {
		return false
	}
	exe, e := os.Stat(r.Executable)
	workspace, w := os.Stat(r.Workspace)
	return e == nil && w == nil && exe.Mode().IsRegular() && workspace.IsDir()
}

type capture struct {
	data      []byte
	truncated bool
}

func (c *capture) Write(p []byte) (int, error) {
	n := min(len(p), 16384-len(c.data))
	c.data = append(c.data, p[:n]...)
	c.truncated = c.truncated || n < len(p)
	return len(p), nil
}
func (c *capture) output() *pb.CapturedOutput {
	return &pb.CapturedOutput{Data: c.data, Truncated: &c.truncated}
}
func result(outcome pb.ResultOutcome, code *int32, stdout, stderr *capture) *pb.Result {
	return &pb.Result{Outcome: outcome, ExitCode: code, Stdout: stdout.output(), Stderr: stderr.output()}
}

var ErrUncertain = errors.New("process tree cleanup could not be confirmed")
var ErrNotLaunched = errors.New("local admission changed before launch was attempted")

func (r Runner) Run(ctx context.Context, args []string, attempt string, timeout time.Duration, guard Guard) (*pb.Result, error) {
	return r.run(ctx, args, attempt, timeout, guard)
}
