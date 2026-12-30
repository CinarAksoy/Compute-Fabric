package execution

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
)

const (
	labelManaged           = "com.computefabric.managed"
	labelKind              = "com.computefabric.kind"
	labelStateHash         = "com.computefabric.worker_state_hash"
	labelDeviceID          = "com.computefabric.device_id"
	labelJobID             = "com.computefabric.job_id"
	labelAttemptID         = "com.computefabric.attempt_id"
	labelProfileID         = "com.computefabric.profile_id"
	labelProfileRv         = "com.computefabric.profile_revision"
	labelServiceID         = "com.computefabric.service_id"
	labelServiceInstanceID = "com.computefabric.service_instance_id"
	labelServiceGeneration = "com.computefabric.service_generation"
)

var (
	ErrRuntimeUnavailable = errors.New("container runtime unavailable or failed control verification")
	ErrProfileUnavailable = errors.New("approved container profile image unavailable or mismatched")
)

type containerJournal struct {
	ContainerID     string `json:"container_id"`
	ContainerName   string `json:"container_name"`
	AttemptID       string `json:"attempt_id"`
	JobID           string `json:"job_id"`
	DeviceID        string `json:"device_id"`
	WorkerStateHash string `json:"worker_state_hash"`
}

// ContainerRunner supervises digest-pinned, hardened Linux containers with
// pre-start journaling, independent PID-1 lease/runtime watchdog, bounded
// output capture, and ownership-verified startup recovery.
type ContainerRunner struct {
	State          string
	DeviceID       string
	DockerBinary   string
	WatchdogBinary string
	Profiles       []ContainerProfile

	// Optional hooks for fault-injection tests.
	HookBeforeStart  func(containerID string) error
	HookAfterStart   func(containerID string)
	HookForceCleanup func(containerID string) error
}

func (c *ContainerRunner) dockerBin() string {
	if c.DockerBinary != "" {
		return c.DockerBinary
	}
	return "docker"
}

func (c *ContainerRunner) stateHash() string {
	sum := sha256.Sum256([]byte(strings.ToLower(filepath.Clean(c.State))))
	return hex.EncodeToString(sum[:])
}

func (c *ContainerRunner) journalPath() string {
	return filepath.Join(c.State, "active-container")
}

func (c *ContainerRunner) Configured() bool {
	if c == nil || c.State == "" || len(c.Profiles) == 0 || !filepath.IsAbs(c.WatchdogBinary) {
		return false
	}
	return validLinuxELF(c.WatchdogBinary)
}

func validLinuxELF(path string) bool {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() < 64 {
		return false
	}
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	var magic [4]byte
	if _, err := io.ReadFull(f, magic[:]); err != nil {
		return false
	}
	return magic == [4]byte{0x7f, 'E', 'L', 'F'}
}

func (c *ContainerRunner) dockerOutput(ctx context.Context, timeout time.Duration, args ...string) ([]byte, error) {
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(callCtx, c.dockerBin(), args...)
	return cmd.CombinedOutput()
}

type dockerInfo struct {
	OSType          string   `json:"OSType"`
	Architecture    string   `json:"Architecture"`
	CgroupVersion   string   `json:"CgroupVersion"`
	MemoryLimit     bool     `json:"MemoryLimit"`
	PidsLimit       bool     `json:"PidsLimit"`
	SecurityOptions []string `json:"SecurityOptions"`
	OperatingSystem string   `json:"OperatingSystem"`
	KernelVersion   string   `json:"KernelVersion"`
}

type dockerImageInfo struct {
	ID           string   `json:"Id"`
	RepoDigests  []string `json:"RepoDigests"`
	Os           string   `json:"Os"`
	Architecture string   `json:"Architecture"`
}

type dockerInspectState struct {
	ID     string `json:"Id"`
	Name   string `json:"Name"`
	Config struct {
		Labels map[string]string `json:"Labels"`
	} `json:"Config"`
	State struct {
		Running   bool `json:"Running"`
		ExitCode  int  `json:"ExitCode"`
		OOMKilled bool `json:"OOMKilled"`
	} `json:"State"`
}

// Probe verifies the local Docker Engine controls and checks which configured
// profiles have their exact pinned image digest and platform installed locally.
// Profiles are advertised only when every required control passes.
func (c *ContainerRunner) Probe(ctx context.Context) (string, []ContainerProfile, error) {
	if !c.Configured() {
		return "", nil, ErrRuntimeUnavailable
	}
	raw, err := c.dockerOutput(ctx, 8*time.Second, "info", "--format", "{{json .}}")
	if err != nil {
		return "", nil, fmt.Errorf("%w: docker info failed: %v", ErrRuntimeUnavailable, err)
	}
	var info dockerInfo
	if err := json.Unmarshal(bytes.TrimSpace(raw), &info); err != nil {
		return "", nil, fmt.Errorf("%w: invalid docker info json", ErrRuntimeUnavailable)
	}
	if !strings.EqualFold(info.OSType, "linux") {
		return "", nil, fmt.Errorf("%w: docker engine OSType=%q (need linux)", ErrRuntimeUnavailable, info.OSType)
	}
	if !info.MemoryLimit || !info.PidsLimit {
		return "", nil, fmt.Errorf("%w: cgroup memory/pids limits unavailable", ErrRuntimeUnavailable)
	}
	hasSeccomp := false
	for _, opt := range info.SecurityOptions {
		if strings.Contains(strings.ToLower(opt), "seccomp") {
			hasSeccomp = true
			break
		}
	}
	if !hasSeccomp {
		return "", nil, fmt.Errorf("%w: seccomp security option unavailable", ErrRuntimeUnavailable)
	}

	runtimeName := "DOCKER_LINUX"
	if runtime.GOOS == "windows" || strings.Contains(strings.ToLower(info.KernelVersion), "wsl") {
		runtimeName = "DOCKER_WSL2"
	}

	var ready []ContainerProfile
	for _, p := range c.Profiles {
		if err := p.Validate(); err != nil {
			continue
		}
		if err := c.verifyProfileImage(ctx, p); err != nil {
			continue
		}
		ready = append(ready, p)
	}
	if len(ready) == 0 {
		return runtimeName, nil, ErrProfileUnavailable
	}
	return runtimeName, ready, nil
}

func (c *ContainerRunner) verifyProfileImage(ctx context.Context, p ContainerProfile) error {
	raw, err := c.dockerOutput(ctx, 8*time.Second, "image", "inspect", p.ImageRef, "--format", "{{json .}}")
	if err != nil {
		return fmt.Errorf("%w: image %s missing locally", ErrProfileUnavailable, p.ImageRef)
	}
	var img dockerImageInfo
	if err := json.Unmarshal(bytes.TrimSpace(raw), &img); err != nil {
		return fmt.Errorf("%w: invalid image inspect json", ErrProfileUnavailable)
	}
	if !strings.EqualFold(img.Os, p.TargetOS) || !strings.EqualFold(img.Architecture, p.TargetArch) {
		return fmt.Errorf("%w: image platform %s/%s != %s/%s", ErrProfileUnavailable, img.Os, img.Architecture, p.TargetOS, p.TargetArch)
	}
	matched := strings.EqualFold(img.ID, p.ImageDigest)
	if !matched {
		for _, rd := range img.RepoDigests {
			if strings.HasSuffix(strings.ToLower(rd), "@"+strings.ToLower(p.ImageDigest)) {
				matched = true
				break
			}
		}
	}
	if !matched {
		return fmt.Errorf("%w: local image digest does not match %s", ErrProfileUnavailable, p.ImageDigest)
	}
	return nil
}

// FindProfile returns a configured profile matching (id, version, revision, target).
func (c *ContainerRunner) FindProfile(id string, version uint32, revision, targetOS, targetArch string) (ContainerProfile, bool) {
	if c == nil {
		return ContainerProfile{}, false
	}
	for _, p := range c.Profiles {
		rev, err := p.Revision()
		if err != nil {
			continue
		}
		if p.ID == id && p.Version == version && rev == revision && p.TargetOS == targetOS && p.TargetArch == targetArch {
			return p, true
		}
	}
	return ContainerProfile{}, false
}

// Recover reconciles ONLY containers owned by this Worker state directory on
// startup. It never removes unrelated containers or shared images. If cleanup
// of a journaled container cannot be confirmed (e.g. daemon unreachable),
// Recover returns ErrUncertain so the Worker blocks admission.
func (c *ContainerRunner) Recover(ctx context.Context) error {
	if c == nil || c.State == "" {
		return nil
	}
	hash := c.stateHash()
	hasJournal := false
	var journal containerJournal
	if data, err := os.ReadFile(c.journalPath()); err == nil {
		hasJournal = true
		if json.Unmarshal(data, &journal) != nil || journal.ContainerID == "" || journal.WorkerStateHash != hash {
			return ErrUncertain
		}
	} else if !os.IsNotExist(err) {
		return ErrUncertain
	}

	if !hasJournal && !c.Configured() {
		return nil
	}

	candidateSet := map[string]bool{}
	if hasJournal {
		candidateSet[journal.ContainerID] = true
	}

	// Discover any labeled containers belonging strictly to this Worker state hash.
	out, listErr := c.dockerOutput(ctx, 5*time.Second, "ps", "-aq",
		"--filter", "label="+labelManaged+"=true",
		"--filter", "label="+labelStateHash+"="+hash,
	)
	if listErr != nil {
		if hasJournal {
			return fmt.Errorf("%w: daemon unreachable while active container journal exists", ErrUncertain)
		}
		// No active container journal and daemon simply offline; Probe will keep container profile unadvertised.
		return nil
	}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		id := strings.TrimSpace(line)
		if id != "" {
			candidateSet[id] = true
		}
	}

	for cid := range candidateSet {
		st, exists, err := c.inspectContainer(ctx, cid)
		if err != nil {
			return ErrUncertain
		}
		if !exists {
			continue
		}
		// Strict ownership check: NEVER touch any container without matching labels,
		// and NEVER touch managed long-running service containers during job recovery.
		if st.Config.Labels[labelManaged] != "true" || st.Config.Labels[labelStateHash] != hash {
			slog.Warn("skipping container without matching worker ownership labels", "container", cid)
			continue
		}
		if st.Config.Labels[labelKind] == "service" {
			continue
		}
		if err := c.terminateAndRemove(ctx, cid); err != nil {
			return ErrUncertain
		}
		slog.Info("reconciled owned container on startup", "container", cid, "attempt", st.Config.Labels[labelAttemptID])
	}

	if hasJournal {
		if err := os.Remove(c.journalPath()); err != nil && !os.IsNotExist(err) {
			return ErrUncertain
		}
	}
	return nil
}

func (c *ContainerRunner) inspectContainer(ctx context.Context, cid string) (dockerInspectState, bool, error) {
	raw, err := c.dockerOutput(ctx, 4*time.Second, "inspect", cid)
	if err != nil {
		lower := strings.ToLower(string(raw))
		if strings.Contains(lower, "no such object") || strings.Contains(lower, "no such container") {
			return dockerInspectState{}, false, nil
		}
		return dockerInspectState{}, false, err
	}
	var list []dockerInspectState
	if err := json.Unmarshal(bytes.TrimSpace(raw), &list); err != nil || len(list) == 0 {
		return dockerInspectState{}, false, errors.New("invalid docker inspect response")
	}
	return list[0], true, nil
}

func (c *ContainerRunner) terminateAndRemove(ctx context.Context, cid string) error {
	if c.HookForceCleanup != nil {
		if err := c.HookForceCleanup(cid); err != nil {
			return err
		}
	}
	st, exists, err := c.inspectContainer(ctx, cid)
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	if st.State.Running {
		_, _ = c.dockerOutput(ctx, 4*time.Second, "kill", cid)
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			st, exists, err = c.inspectContainer(ctx, cid)
			if err != nil {
				return err
			}
			if !exists || !st.State.Running {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if exists && st.State.Running {
			return ErrUncertain
		}
	}
	if exists {
		if _, err := c.dockerOutput(ctx, 5*time.Second, "rm", "-f", cid); err != nil {
			// Verify whether container is actually gone.
			_, stillThere, ierr := c.inspectContainer(ctx, cid)
			if ierr != nil || stillThere {
				return ErrUncertain
			}
		}
	}
	_, stillThere, err := c.inspectContainer(ctx, cid)
	if err != nil || stillThere {
		return ErrUncertain
	}
	return nil
}

// ContainerRunRequest carries immutable attempt, staged input, and resource bounds.
type ContainerRunRequest struct {
	JobID      string
	AttemptID  string
	Profile    ContainerProfile
	InputDir   string
	ControlDir string
	CPUCores   uint32
	MemoryMiB  uint32
	Timeout    time.Duration
}

// ContainerGuard supplies independent authority, policy, and lease deadline checks.
type ContainerGuard struct {
	Launch              func() bool
	Continue            func() bool
	LeaseDeadlineUnixMs func() int64
}

// ContainerRunResult contains the authoritative process outcome, preview streams,
// and bounded full stdout/stderr for the trusted Go test event collector.
type ContainerRunResult struct {
	Result         *pb.Result
	RawStdout      []byte
	RawStdoutTrunc bool
	RawStderr      []byte
	RawStderrTrunc bool
	OOMKilled      bool
	Elapsed        time.Duration
}

type boundedBuffer struct {
	mu        sync.Mutex
	max       int
	buf       bytes.Buffer
	truncated bool
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	rem := b.max - b.buf.Len()
	if rem > 0 {
		n := min(len(p), rem)
		b.buf.Write(p[:n])
		if n < len(p) {
			b.truncated = true
		}
	} else if len(p) > 0 {
		b.truncated = true
	}
	return len(p), nil
}

func (b *boundedBuffer) snapshot() ([]byte, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	cp := make([]byte, b.buf.Len())
	copy(cp, b.buf.Bytes())
	return cp, b.truncated
}

type multiCapture struct {
	preview *capture
	full    *boundedBuffer
}

func (m *multiCapture) Write(p []byte) (int, error) {
	_, _ = m.preview.Write(p)
	_, _ = m.full.Write(p)
	return len(p), nil
}

// jobCreateArgs builds the hardened docker create arguments for a job
// container. The kind=job label keeps job and service recovery disjoint.
func (c *ContainerRunner) jobCreateArgs(req ContainerRunRequest, rev, hash, cname string, cpus, memMiB uint32, timeout time.Duration) []string {
	createArgs := []string{
		"create",
		"--pull=never",
		"--name", cname,
		"--platform", req.Profile.PlatformString(),
		"--restart=no",
		"--network=" + req.Profile.NetworkMode,
		"--read-only",
		"--user", req.Profile.User,
		"--cap-drop=ALL",
		"--security-opt=no-new-privileges:true",
		"--cpus=" + strconv.FormatUint(uint64(cpus), 10),
		fmt.Sprintf("--memory=%dm", memMiB),
		fmt.Sprintf("--memory-swap=%dm", memMiB),
		"--pids-limit=" + strconv.FormatUint(uint64(req.Profile.MaxPIDs), 10),
		fmt.Sprintf("--tmpfs=/tmp:rw,exec,nosuid,nodev,size=%dm", req.Profile.TmpMiB),
		fmt.Sprintf("--tmpfs=/cache/go-build:rw,noexec,nosuid,nodev,size=%dm", req.Profile.CacheMiB),
		"-v", req.InputDir + ":/workspace/src:ro",
		"-v", req.ControlDir + ":/run/fabric-control:ro",
		"-v", c.WatchdogBinary + ":/run/fabric-bin/watchdog:ro",
		"-w", "/workspace/src",
		"--label", labelManaged + "=true",
		"--label", labelKind + "=job",
		"--label", labelStateHash + "=" + hash,
		"--label", labelDeviceID + "=" + c.DeviceID,
		"--label", labelJobID + "=" + req.JobID,
		"--label", labelAttemptID + "=" + req.AttemptID,
		"--label", labelProfileID + "=" + req.Profile.ID,
		"--label", labelProfileRv + "=" + rev,
		"--entrypoint", "/run/fabric-bin/watchdog",
	}
	for _, envKV := range req.Profile.EnvAllowlist {
		createArgs = append(createArgs, "-e", envKV)
	}
	createArgs = append(createArgs, "-e", "GOMAXPROCS="+strconv.FormatUint(uint64(cpus), 10))
	createArgs = append(createArgs,
		req.Profile.ImageRef,
		"--control-dir", "/run/fabric-control",
		"--max-runtime-ms", strconv.FormatInt(timeout.Milliseconds(), 10),
		"--",
	)
	createArgs = append(createArgs, req.Profile.Command...)
	return createArgs
}

func writeControlFile(controlDir, name string, data []byte) error {
	target := filepath.Join(controlDir, name)
	if runtime.GOOS == "windows" {
		return localstate.Write(target, data)
	}
	// On native Linux (DOCKER_LINUX), the container runs as non-root UID 65532:65532
	// against a read-only bind mount; publish mode 0644 atomically before rename
	// (immune to umask 077) so the PID-1 watchdog can read deadline/stop markers.
	// Host-side privacy is enforced by the 0700 parent attempt directory.
	f, err := os.CreateTemp(controlDir, ".pending-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Chmod(0644)
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err := os.Rename(f.Name(), target); err != nil {
		return err
	}
	if parent, err := os.Open(controlDir); err == nil {
		_ = parent.Sync()
		_ = parent.Close()
	}
	return nil
}

func writeControlDeadline(controlDir string, unixMs int64) error {
	return writeControlFile(controlDir, "deadline", []byte(strconv.FormatInt(unixMs, 10)))
}

func writeControlStop(controlDir string) {
	_ = writeControlFile(controlDir, "stop", []byte("stop"))
}

// Run executes an owner-approved container profile with pre-start journaling,
// independent runtime-side and host-side watchdogs, and confirmed cleanup.
func (c *ContainerRunner) Run(ctx context.Context, req ContainerRunRequest, guard ContainerGuard) (runRes *ContainerRunResult, err error) {
	if !c.Configured() {
		return nil, ErrRuntimeUnavailable
	}
	rev, err := req.Profile.Revision()
	if err != nil {
		return nil, ErrProfileUnavailable
	}
	// Pre-create verification: pinned image digest + policy.
	if err := c.verifyProfileImage(ctx, req.Profile); err != nil {
		return nil, err
	}
	if ctx.Err() != nil || !guard.Launch() || !guard.Continue() {
		return nil, ErrNotLaunched
	}

	if err := os.MkdirAll(req.ControlDir, 0755); err != nil {
		return nil, err
	}
	if runtime.GOOS != "windows" {
		if err := os.Chmod(req.ControlDir, 0755); err != nil {
			return nil, err
		}
	}
	initialDeadline := guard.LeaseDeadlineUnixMs()
	if initialDeadline <= time.Now().UnixMilli() {
		return nil, ErrNotLaunched
	}
	if err := writeControlDeadline(req.ControlDir, initialDeadline); err != nil {
		return nil, err
	}

	cpus := min(max(req.CPUCores, 1), req.Profile.MaxCPUCores)
	memMiB := min(max(req.MemoryMiB, 256), req.Profile.MaxMemoryMiB)
	timeout := min(req.Timeout, time.Duration(req.Profile.MaxTimeoutSeconds)*time.Second)

	hash := c.stateHash()
	cname := fmt.Sprintf("fabric-%s-%s", hash[:12], req.AttemptID)

	createArgs := c.jobCreateArgs(req, rev, hash, cname, cpus, memMiB, timeout)

	rawID, cerr := c.dockerOutput(ctx, 10*time.Second, createArgs...)
	if cerr != nil {
		return nil, fmt.Errorf("%w: docker create failed: %s", ErrRuntimeUnavailable, strings.TrimSpace(string(rawID)))
	}
	cid := strings.TrimSpace(string(rawID))
	if idx := strings.LastIndex(cid, "\n"); idx >= 0 {
		cid = strings.TrimSpace(cid[idx+1:])
	}
	if cid == "" {
		return nil, ErrRuntimeUnavailable
	}

	// Journal container identity atomically BEFORE starting it.
	jBytes, err := json.Marshal(containerJournal{
		ContainerID:     cid,
		ContainerName:   cname,
		AttemptID:       req.AttemptID,
		JobID:           req.JobID,
		DeviceID:        c.DeviceID,
		WorkerStateHash: hash,
	})
	if err != nil || localstate.Write(c.journalPath(), jBytes) != nil {
		_ = c.terminateAndRemove(context.Background(), cid)
		return nil, ErrUncertain
	}

	cleanupConfirmed := false
	defer func() {
		if !cleanupConfirmed {
			if cerr := c.terminateAndRemove(context.Background(), cid); cerr != nil {
				runRes, err = nil, ErrUncertain
				return
			}
			if rerr := os.Remove(c.journalPath()); rerr != nil && !os.IsNotExist(rerr) {
				runRes, err = nil, ErrUncertain
			}
		}
	}()

	// Final pre-start check immediately before docker start!
	if c.HookBeforeStart != nil {
		if herr := c.HookBeforeStart(cid); herr != nil {
			return nil, herr
		}
	}
	if err := c.verifyProfileImage(ctx, req.Profile); err != nil {
		return nil, err
	}
	if ctx.Err() != nil || !guard.Launch() || !guard.Continue() {
		return nil, ErrNotLaunched
	}

	var stdoutPreview, stderrPreview capture
	stdoutFull := &boundedBuffer{max: int(req.Profile.MaxReportBytes)}
	stderrFull := &boundedBuffer{max: 256 << 10}

	startCmd := exec.Command(c.dockerBin(), "start", "-a", cid)
	startCmd.Stdin = nil
	startCmd.Stdout = &multiCapture{preview: &stdoutPreview, full: stdoutFull}
	startCmd.Stderr = &multiCapture{preview: &stderrPreview, full: stderrFull}

	started := Clock()
	if serr := startCmd.Start(); serr != nil {
		// Launch was attempted and failed to start.
		if terr := c.terminateAndRemove(context.Background(), cid); terr != nil {
			return nil, ErrUncertain
		}
		_ = os.Remove(c.journalPath())
		cleanupConfirmed = true
		return &ContainerRunResult{
			Result:  result(pb.ResultOutcome_RESULT_OUTCOME_START_FAILED, nil, &stdoutPreview, &stderrPreview),
			Elapsed: Clock() - started,
		}, nil
	}

	slog.Info("container launched", "attempt", req.AttemptID, "container", cid[:min(12, len(cid))], "profile", req.Profile.ID, "revision", rev)
	if c.HookAfterStart != nil {
		c.HookAfterStart(cid)
	}

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- startCmd.Wait()
	}()

	// Independent host-side watchdog: updates /run/fabric-control/deadline as
	// lease renews, and enforces timeout/stop/owner-activity independently of
	// docker start -a and log collection.
	var forcedOutcome atomic.Int32
	stopWatchdog := make(chan struct{})
	watchdogDone := make(chan struct{})
	go func() {
		defer close(watchdogDone)
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		lastDeadline := initialDeadline
		killed := false
		for {
			select {
			case <-stopWatchdog:
				return
			case <-ticker.C:
				if dl := guard.LeaseDeadlineUnixMs(); dl > lastDeadline {
					if writeControlDeadline(req.ControlDir, dl) == nil {
						lastDeadline = dl
					}
				}
				if killed {
					continue
				}
				if ctx.Err() != nil || !guard.Continue() {
					forcedOutcome.Store(int32(pb.ResultOutcome_RESULT_OUTCOME_LOCAL_STOP))
					killed = true
					writeControlStop(req.ControlDir)
					_, _ = c.dockerOutput(context.Background(), 3*time.Second, "kill", cid)
					continue
				}
				if Clock() >= started+timeout {
					forcedOutcome.Store(int32(pb.ResultOutcome_RESULT_OUTCOME_TIMED_OUT))
					killed = true
					writeControlStop(req.ControlDir)
					_, _ = c.dockerOutput(context.Background(), 3*time.Second, "kill", cid)
				}
			}
		}
	}()

	// Wait for docker start -a to finish, bounded after a forced stop so a
	// stuck daemon stream never blocks cleanup verification.
	select {
	case <-waitDone:
	case <-func() <-chan struct{} {
		ch := make(chan struct{})
		go func() {
			for {
				if forcedOutcome.Load() != 0 {
					time.Sleep(6 * time.Second)
					close(ch)
					return
				}
				select {
				case <-stopWatchdog:
					return
				case <-time.After(100 * time.Millisecond):
				}
			}
		}()
		return ch
	}():
		if startCmd.Process != nil {
			_ = startCmd.Process.Kill()
		}
		<-waitDone
	}
	close(stopWatchdog)
	<-watchdogDone
	elapsed := Clock() - started

	// Authoritatively inspect container exit state BEFORE removing it.
	inspectState, exists, ierr := c.inspectContainer(context.Background(), cid)
	if ierr != nil {
		return nil, ErrUncertain
	}
	if exists && inspectState.State.Running {
		if terr := c.terminateAndRemove(context.Background(), cid); terr != nil {
			return nil, ErrUncertain
		}
		inspectState, exists, ierr = c.inspectContainer(context.Background(), cid)
		if ierr != nil || (exists && inspectState.State.Running) {
			return nil, ErrUncertain
		}
	}
	oomKilled := exists && inspectState.State.OOMKilled
	exitCode := int32(0)
	if exists {
		exitCode = int32(inspectState.State.ExitCode)
	}

	if terr := c.terminateAndRemove(context.Background(), cid); terr != nil {
		return nil, ErrUncertain
	}
	if rerr := os.Remove(c.journalPath()); rerr != nil && !os.IsNotExist(rerr) {
		return nil, ErrUncertain
	}
	cleanupConfirmed = true

	outcome := pb.ResultOutcome_RESULT_OUTCOME_EXITED
	if fo := pb.ResultOutcome(forcedOutcome.Load()); fo != pb.ResultOutcome_RESULT_OUTCOME_UNSPECIFIED {
		outcome = fo
	} else if !exists {
		return nil, ErrUncertain
	} else if exitCode == 124 {
		outcome = pb.ResultOutcome_RESULT_OUTCOME_TIMED_OUT
	}

	var codePtr *int32
	if outcome == pb.ResultOutcome_RESULT_OUTCOME_EXITED {
		codePtr = &exitCode
	}
	slog.Info("container exited", "attempt", req.AttemptID, "container", cid[:min(12, len(cid))], "outcome", outcome.String(), "exit_code", exitCode, "oom_killed", oomKilled, "elapsed_ms", elapsed.Milliseconds())

	rawOut, outTrunc := stdoutFull.snapshot()
	rawErr, errTrunc := stderrFull.snapshot()
	return &ContainerRunResult{
		Result:         result(outcome, codePtr, &stdoutPreview, &stderrPreview),
		RawStdout:      rawOut,
		RawStdoutTrunc: outTrunc,
		RawStderr:      rawErr,
		RawStderrTrunc: errTrunc,
		OOMKilled:      oomKilled,
		Elapsed:        elapsed,
	}, nil
}
