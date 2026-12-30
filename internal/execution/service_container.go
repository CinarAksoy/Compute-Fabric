package execution

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// ServiceContainerState captures runtime status for a single managed service container.
type ServiceContainerState struct {
	ID         string
	Name       string
	Running    bool
	ExitCode   int
	OOMKilled  bool
	Labels     map[string]string
	StartedAt  time.Time
	FinishedAt time.Time
}

// OwnedServiceContainer represents a managed service container discovered by labels.
type OwnedServiceContainer struct {
	ID                string
	ServiceID         string
	ServiceInstanceID string
	Generation        uint64
	ProfileID         string
	ProfileRevision   string
	Running           bool
	ExitCode          int
	OOMKilled         bool
}

// ServiceLaunchSpec specifies immutable launch parameters for an approved service profile.
type ServiceLaunchSpec struct {
	ServiceID         string
	ServiceInstanceID string
	Generation        uint64
	Profile           ServiceProfile
	HostPort          uint32
	CPUCores          uint32
	MemoryMiB         uint32
	TokenFile         string // Optional Worker-local secret file; never passed from Controller/agent.
}

// ServiceRuntime abstracts hardened container execution for the Worker ServiceSupervisor.
type ServiceRuntime interface {
	Probe(ctx context.Context) (runtimeName string, ready []ServiceProfile, err error)
	ListOwned(ctx context.Context) ([]OwnedServiceContainer, error)
	Inspect(ctx context.Context, containerID string) (ServiceContainerState, bool, error)
	Start(ctx context.Context, spec ServiceLaunchSpec) (containerID string, err error)
	StopAndRemove(ctx context.Context, containerID string) error
}

// DockerServiceRuntime manages hardened, loopback-only, digest-pinned private service
// containers strictly isolated from job containers and unrelated host containers.
type DockerServiceRuntime struct {
	State        string
	DeviceID     string
	DockerBinary string
	Profiles     []ServiceProfile
}

func (d *DockerServiceRuntime) dockerBin() string {
	if d.DockerBinary != "" {
		return d.DockerBinary
	}
	return "docker"
}

func (d *DockerServiceRuntime) stateHash() string {
	sum := sha256.Sum256([]byte(strings.ToLower(filepath.Clean(d.State))))
	return hex.EncodeToString(sum[:])
}

func (d *DockerServiceRuntime) dockerOutput(ctx context.Context, timeout time.Duration, args ...string) ([]byte, error) {
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(callCtx, d.dockerBin(), args...)
	return cmd.CombinedOutput()
}

// Probe verifies Docker Engine controls and returns configured service profiles
// whose pinned image digest and platform are present locally.
func (d *DockerServiceRuntime) Probe(ctx context.Context) (string, []ServiceProfile, error) {
	if d == nil || d.State == "" || len(d.Profiles) == 0 {
		return "", nil, ErrRuntimeUnavailable
	}
	raw, err := d.dockerOutput(ctx, 8*time.Second, "info", "--format", "{{json .}}")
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
	runtimeName := "DOCKER_LINUX"
	if runtime.GOOS == "windows" || strings.Contains(strings.ToLower(info.KernelVersion), "wsl") {
		runtimeName = "DOCKER_WSL2"
	}
	var ready []ServiceProfile
	for _, p := range d.Profiles {
		if err := p.Validate(); err != nil {
			continue
		}
		if err := d.verifyProfileImage(ctx, p); err != nil {
			continue
		}
		ready = append(ready, p)
	}
	if len(ready) == 0 {
		return runtimeName, nil, ErrProfileUnavailable
	}
	return runtimeName, ready, nil
}

func (d *DockerServiceRuntime) verifyProfileImage(ctx context.Context, p ServiceProfile) error {
	raw, err := d.dockerOutput(ctx, 8*time.Second, "image", "inspect", p.ImageRef, "--format", "{{json .}}")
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

func (d *DockerServiceRuntime) ListOwned(ctx context.Context) ([]OwnedServiceContainer, error) {
	hash := d.stateHash()
	out, err := d.dockerOutput(ctx, 5*time.Second, "ps", "-aq",
		"--filter", "label="+labelManaged+"=true",
		"--filter", "label="+labelKind+"=service",
		"--filter", "label="+labelStateHash+"="+hash,
	)
	if err != nil {
		return nil, err
	}
	var list []OwnedServiceContainer
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		cid := strings.TrimSpace(line)
		if cid == "" {
			continue
		}
		st, exists, ierr := d.Inspect(ctx, cid)
		if ierr != nil {
			return nil, ierr
		}
		if !exists {
			continue
		}
		if st.Labels[labelManaged] != "true" || st.Labels[labelKind] != "service" || st.Labels[labelStateHash] != hash {
			continue
		}
		gen, _ := strconv.ParseUint(st.Labels[labelServiceGeneration], 10, 64)
		list = append(list, OwnedServiceContainer{
			ID:                st.ID,
			ServiceID:         st.Labels[labelServiceID],
			ServiceInstanceID: st.Labels[labelServiceInstanceID],
			Generation:        gen,
			ProfileID:         st.Labels[labelProfileID],
			ProfileRevision:   st.Labels[labelProfileRv],
			Running:           st.Running,
			ExitCode:          st.ExitCode,
			OOMKilled:         st.OOMKilled,
		})
	}
	return list, nil
}

type dockerServiceInspect struct {
	ID     string `json:"Id"`
	Name   string `json:"Name"`
	Config struct {
		Labels map[string]string `json:"Labels"`
	} `json:"Config"`
	State struct {
		Running    bool   `json:"Running"`
		ExitCode   int    `json:"ExitCode"`
		OOMKilled  bool   `json:"OOMKilled"`
		StartedAt  string `json:"StartedAt"`
		FinishedAt string `json:"FinishedAt"`
	} `json:"State"`
}

func (d *DockerServiceRuntime) Inspect(ctx context.Context, cid string) (ServiceContainerState, bool, error) {
	raw, err := d.dockerOutput(ctx, 4*time.Second, "inspect", cid)
	if err != nil {
		lower := strings.ToLower(string(raw))
		if strings.Contains(lower, "no such object") || strings.Contains(lower, "no such container") {
			return ServiceContainerState{}, false, nil
		}
		return ServiceContainerState{}, false, err
	}
	var list []dockerServiceInspect
	if err := json.Unmarshal(bytes.TrimSpace(raw), &list); err != nil || len(list) == 0 {
		return ServiceContainerState{}, false, errors.New("invalid docker inspect response")
	}
	item := list[0]
	st := ServiceContainerState{
		ID:        item.ID,
		Name:      strings.TrimPrefix(item.Name, "/"),
		Running:   item.State.Running,
		ExitCode:  item.State.ExitCode,
		OOMKilled: item.State.OOMKilled,
		Labels:    item.Config.Labels,
	}
	if t, perr := time.Parse(time.RFC3339Nano, item.State.StartedAt); perr == nil {
		st.StartedAt = t
	}
	if t, perr := time.Parse(time.RFC3339Nano, item.State.FinishedAt); perr == nil {
		st.FinishedAt = t
	}
	return st, true, nil
}

// Start creates and starts a hardened, loopback-only managed service container.
func (d *DockerServiceRuntime) Start(ctx context.Context, spec ServiceLaunchSpec) (string, error) {
	p := spec.Profile
	if err := p.Validate(); err != nil {
		return "", err
	}
	if p.BindHost != "127.0.0.1" {
		return "", errors.New("non-loopback service binding refused")
	}
	if spec.HostPort < 1024 || spec.HostPort > 65535 {
		return "", errors.New("invalid service host_port")
	}
	rev, err := p.Revision()
	if err != nil {
		return "", err
	}
	if err := d.verifyProfileImage(ctx, p); err != nil {
		return "", err
	}
	cpus := min(max(spec.CPUCores, 1), p.MaxCPUCores)
	memMiB := min(max(spec.MemoryMiB, 32), p.MaxMemoryMiB)
	hash := d.stateHash()
	cname := fmt.Sprintf("fabric-svc-%s-%s-g%d", hash[:12], spec.ServiceInstanceID, spec.Generation)

	// Remove any stale stopped container with the exact deterministic name owned by this Worker.
	if existing, exists, ierr := d.Inspect(ctx, cname); ierr == nil && exists {
		if existing.Labels[labelManaged] == "true" && existing.Labels[labelKind] == "service" && existing.Labels[labelStateHash] == hash {
			_ = d.StopAndRemove(ctx, existing.ID)
		} else {
			return "", errors.New("container name conflict with unmanaged container")
		}
	}

	args := []string{
		"create",
		"--name", cname,
		"--platform", p.PlatformString(),
		"--restart=no",
		"--read-only",
		"--user", p.User,
		"--cap-drop=ALL",
		"--security-opt=no-new-privileges:true",
		"--cpus=" + strconv.FormatUint(uint64(cpus), 10),
		fmt.Sprintf("--memory=%dm", memMiB),
		fmt.Sprintf("--memory-swap=%dm", memMiB),
		"--pids-limit=" + strconv.FormatUint(uint64(p.MaxPIDs), 10),
		fmt.Sprintf("--tmpfs=/tmp:rw,noexec,nosuid,nodev,size=%dm", p.TmpMiB),
		"-p", fmt.Sprintf("127.0.0.1:%d:%d", spec.HostPort, p.ContainerPort),
		"--label", labelManaged + "=true",
		"--label", labelKind + "=service",
		"--label", labelStateHash + "=" + hash,
		"--label", labelDeviceID + "=" + d.DeviceID,
		"--label", labelServiceID + "=" + spec.ServiceID,
		"--label", labelServiceInstanceID + "=" + spec.ServiceInstanceID,
		"--label", labelServiceGeneration + "=" + strconv.FormatUint(spec.Generation, 10),
		"--label", labelProfileID + "=" + p.ID,
		"--label", labelProfileRv + "=" + rev,
	}
	for _, kv := range p.EnvAllowlist {
		args = append(args, "-e", kv)
	}
	var envFile string
	if spec.TokenFile != "" {
		rawTok, rerr := os.ReadFile(spec.TokenFile)
		if rerr != nil {
			return "", fmt.Errorf("service token file unreadable: %w", rerr)
		}
		tok := strings.TrimSpace(string(rawTok))
		if tok != "" {
			if strings.ContainsAny(tok, "\r\n") {
				return "", errors.New("service token file must contain a single line")
			}
			tmpFile, terr := os.CreateTemp(d.State, ".svc-env-*")
			if terr != nil {
				return "", terr
			}
			envFile = tmpFile.Name()
			defer os.Remove(envFile)
			if _, werr := tmpFile.WriteString("FABRIC_SERVICE_TOKEN=" + tok + "\n"); werr != nil {
				_ = tmpFile.Close()
				return "", werr
			}
			_ = tmpFile.Close()
			args = append(args, "--env-file", envFile)
		}
	}
	args = append(args, p.ImageRef)

	rawID, cerr := d.dockerOutput(ctx, 10*time.Second, args...)
	if cerr != nil {
		return "", fmt.Errorf("%w: docker create failed: %s", ErrRuntimeUnavailable, strings.TrimSpace(string(rawID)))
	}
	cid := strings.TrimSpace(string(rawID))
	if idx := strings.LastIndex(cid, "\n"); idx >= 0 {
		cid = strings.TrimSpace(cid[idx+1:])
	}
	if cid == "" {
		return "", ErrRuntimeUnavailable
	}
	if rawStart, serr := d.dockerOutput(ctx, 10*time.Second, "start", cid); serr != nil {
		_ = d.StopAndRemove(context.Background(), cid)
		return "", fmt.Errorf("%w: docker start failed: %s", ErrRuntimeUnavailable, strings.TrimSpace(string(rawStart)))
	}
	return cid, nil
}

// StopAndRemove stops and removes strictly an owned managed service container
// and confirms it no longer exists.
func (d *DockerServiceRuntime) StopAndRemove(ctx context.Context, cid string) error {
	if cid == "" {
		return nil
	}
	hash := d.stateHash()
	st, exists, err := d.Inspect(ctx, cid)
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	if st.Labels[labelManaged] != "true" || st.Labels[labelKind] != "service" || st.Labels[labelStateHash] != hash {
		return errors.New("refusing to remove container without matching service ownership labels")
	}
	if st.Running {
		_, _ = d.dockerOutput(ctx, 5*time.Second, "stop", "-t", "3", cid)
		st, exists, err = d.Inspect(ctx, cid)
		if err != nil {
			return err
		}
		if exists && st.Running {
			_, _ = d.dockerOutput(ctx, 4*time.Second, "kill", cid)
		}
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			st, exists, err = d.Inspect(ctx, cid)
			if err != nil {
				return err
			}
			if !exists || !st.Running {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if exists && st.Running {
			return ErrUncertain
		}
	}
	if exists {
		_, _ = d.dockerOutput(ctx, 5*time.Second, "rm", "-f", cid)
	}
	_, stillThere, err := d.Inspect(ctx, cid)
	if err != nil || stillThere {
		return ErrUncertain
	}
	return nil
}
