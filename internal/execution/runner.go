package execution

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
)

type Runner struct {
	State, Executable, Workspace string
	Env                          []string // Optional full explicit KEY=VALUE environment; defaults to minimal OS env when empty.
	CgroupRoot                   string   // Optional Linux delegated cgroup v2 root override.
	CgroupMemoryMaxMiB           uint32   // Optional Linux per-attempt cgroup v2 memory.max cap.
	CgroupPIDsMax                uint32   // Optional Linux per-attempt cgroup v2 pids.max cap.
}

// Guard separates admission checks from the authority needed by running work.
type Guard struct {
	Launch              func() bool
	Continue            func() bool
	CheckpointRequested func() (reason string, grace time.Duration, ok bool)
	CheckpointFile      string
	OnCheckpointSignal  func(reason string)
	OnStdout            func(p []byte)
	OnStderr            func(p []byte)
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
	onWrite   func([]byte)
}

func (c *capture) Write(p []byte) (int, error) {
	if len(p) > 0 && c.onWrite != nil {
		cp := make([]byte, len(p))
		copy(cp, p)
		c.onWrite(cp)
	}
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

// ResolveExecBinary resolves a direct-argv program name either against a
// workspace-relative path (strictly contained inside workspaceDir with zero
// symlink escape) or via PATH lookup for bare executable names. Absolute host
// paths and ".." traversals are rejected.
func ResolveExecBinary(prog, workspaceDir string) (string, error) {
	prog = strings.TrimSpace(prog)
	if prog == "" || strings.ContainsRune(prog, 0) || strings.HasPrefix(prog, "/") || strings.HasPrefix(prog, "\\") || strings.Contains(prog, ":") {
		return "", errors.New("invalid executable name")
	}
	norm := strings.ReplaceAll(prog, "\\", "/")
	for _, seg := range strings.Split(norm, "/") {
		if seg == ".." {
			return "", errors.New("executable path traversal rejected")
		}
	}
	if strings.Contains(norm, "/") {
		if !filepath.IsAbs(workspaceDir) {
			return "", errors.New("workspace directory unavailable")
		}
		wsClean := filepath.Clean(workspaceDir)
		wsReal, err := filepath.EvalSymlinks(wsClean)
		if err != nil {
			return "", errors.New("workspace directory unreadable")
		}
		baseCandidate := filepath.Join(wsReal, filepath.FromSlash(norm))
		candidates := []string{baseCandidate}
		if runtime.GOOS == "windows" && filepath.Ext(baseCandidate) == "" {
			candidates = append(candidates, baseCandidate+".exe")
		}
		for _, cand := range candidates {
			rel, rerr := filepath.Rel(wsReal, cand)
			if rerr != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				return "", errors.New("executable path escaped workspace")
			}
			info, lerr := os.Lstat(cand)
			if lerr != nil {
				continue
			}
			if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
				return "", errors.New("workspace executable must be a regular non-symlink file")
			}
			realCand, eerr := filepath.EvalSymlinks(cand)
			if eerr != nil {
				return "", errors.New("workspace executable symlink resolution failed")
			}
			relReal, rerr2 := filepath.Rel(wsReal, realCand)
			if rerr2 != nil || relReal == ".." || strings.HasPrefix(relReal, ".."+string(filepath.Separator)) {
				return "", errors.New("workspace executable escaped root")
			}
			return realCand, nil
		}
		return "", fmt.Errorf("workspace executable %q not found", prog)
	}
	found, err := exec.LookPath(prog)
	if err != nil {
		return "", fmt.Errorf("executable %q not found in PATH", prog)
	}
	abs, err := filepath.Abs(found)
	if err != nil {
		return "", errors.New("cannot resolve executable path")
	}
	return abs, nil
}

// CleanExecEnv builds a credential-scrubbed environment for owner exec jobs,
// preserving only essential OS runtime paths while isolating HOME/TEMP/TMP and
// exposing per-attempt workspace, output, and optional checkpoint directories.
func CleanExecEnv(workspaceDir, scratchDir, outputDir string, extra map[string]string) []string {
	envMap := map[string]string{}
	if runtime.GOOS == "windows" {
		allowed := []string{
			"SystemRoot", "SystemDrive", "WINDIR", "COMSPEC", "PATHEXT", "PATH",
			"OS", "NUMBER_OF_PROCESSORS", "PROCESSOR_ARCHITECTURE",
			"ProgramFiles", "ProgramFiles(x86)", "CommonProgramFiles", "ProgramData",
		}
		for _, k := range allowed {
			if v := os.Getenv(k); v != "" {
				envMap[k] = v
			}
		}
		envMap["USERPROFILE"] = scratchDir
	} else {
		if p := os.Getenv("PATH"); p != "" {
			envMap["PATH"] = p
		} else {
			envMap["PATH"] = "/usr/local/bin:/usr/bin:/bin"
		}
		if lang := os.Getenv("LANG"); lang != "" {
			envMap["LANG"] = lang
		} else {
			envMap["LANG"] = "C.UTF-8"
		}
		if lc := os.Getenv("LC_ALL"); lc != "" {
			envMap["LC_ALL"] = lc
		}
		if ld := os.Getenv("LD_LIBRARY_PATH"); ld != "" {
			envMap["LD_LIBRARY_PATH"] = ld
		}
	}
	envMap["HOME"] = scratchDir
	envMap["TMP"] = scratchDir
	envMap["TEMP"] = scratchDir
	envMap["TMPDIR"] = scratchDir
	envMap["PYTHONUNBUFFERED"] = "1"
	envMap["FABRIC_WORKSPACE_DIR"] = workspaceDir
	envMap["FABRIC_OUTPUT_DIR"] = outputDir
	for k, v := range extra {
		if k != "" && !strings.ContainsRune(k, 0) && !strings.ContainsRune(v, 0) {
			envMap[k] = v
		}
	}
	keys := make([]string, 0, len(envMap))
	for k := range envMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+envMap[k])
	}
	return out
}
