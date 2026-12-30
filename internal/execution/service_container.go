package execution

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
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
	// StopAndRemove stops gracefully, then removes, and returns nil only after
	// the container is verified gone.
	StopAndRemove(ctx context.Context, containerID string) error
	// ForceRemove kills and removes at once (emergency stop) and returns nil
	// only after the container is verified gone.
	ForceRemove(ctx context.Context, containerID string) error
}

var (
	// ErrServiceTokenUnavailable reports a required service token that is not
	// configured, unreadable, empty, or malformed. Messages never include its path.
	ErrServiceTokenUnavailable = errors.New("service token unavailable")
	// ErrServiceNetworkUnavailable reports that the dedicated service network
	// could not be created or lacks the expected isolation and ownership.
	ErrServiceNetworkUnavailable = errors.New("service network unavailable")
)

const (
	serviceNetworkKind = "service-network"
	serviceNetworkICC  = "com.docker.network.bridge.enable_icc"
	maxServiceTokenLen = 4096
)

// DockerServiceRuntime manages hardened, loopback-only, digest-pinned private service
// containers strictly isolated from job containers and unrelated host containers.
type DockerServiceRuntime struct {
	State        string
	DeviceID     string
	DockerBinary string
	Profiles     []ServiceProfile
	// docker replaces the Docker CLI in tests.
	docker func(ctx context.Context, args ...string) ([]byte, error)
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
	if d.docker != nil {
		return d.docker(callCtx, args...)
	}
	cmd := exec.CommandContext(callCtx, d.dockerBin(), args...)
	return cmd.CombinedOutput()
}

func (d *DockerServiceRuntime) owns(labels map[string]string) bool {
	return labels[labelManaged] == "true" && labels[labelKind] == "service" && labels[labelStateHash] == d.stateHash()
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
		return nil, fmt.Errorf("%w: docker ps failed: %w", ErrRuntimeUnavailable, err)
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
		if !d.owns(st.Labels) {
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

// readServiceToken loads the Worker-local bearer token. Errors never include
// the file path, because they can reach Controller diagnostics.
func readServiceToken(path string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("%w: token file unreadable", ErrServiceTokenUnavailable)
	}
	tok := strings.TrimSpace(string(raw))
	switch {
	case tok == "":
		return "", fmt.Errorf("%w: token file is empty", ErrServiceTokenUnavailable)
	case len(tok) > maxServiceTokenLen || strings.ContainsAny(tok, "\r\n\x00"):
		return "", fmt.Errorf("%w: token file must contain one line of at most %d bytes", ErrServiceTokenUnavailable, maxServiceTokenLen)
	}
	return tok, nil
}

// ValidateServiceTokenFile checks a configured token file at Worker startup.
func ValidateServiceTokenFile(path string) error {
	_, err := readServiceToken(path)
	return err
}

func (d *DockerServiceRuntime) serviceNetworkName() string {
	return "fabric-svc-" + d.stateHash()[:12]
}

type dockerNetworkInspect struct {
	Name    string            `json:"Name"`
	Driver  string            `json:"Driver"`
	Options map[string]string `json:"Options"`
	Labels  map[string]string `json:"Labels"`
}

func (d *DockerServiceRuntime) inspectServiceNetwork(ctx context.Context, name string) (dockerNetworkInspect, bool, error) {
	raw, err := d.dockerOutput(ctx, 5*time.Second, "network", "inspect", name)
	if err != nil {
		lower := strings.ToLower(string(raw))
		if strings.Contains(lower, "not found") || strings.Contains(lower, "no such network") {
			return dockerNetworkInspect{}, false, nil
		}
		return dockerNetworkInspect{}, false, fmt.Errorf("%w: network inspect failed", ErrServiceNetworkUnavailable)
	}
	var list []dockerNetworkInspect
	if err := json.Unmarshal(bytes.TrimSpace(raw), &list); err != nil || len(list) != 1 {
		return dockerNetworkInspect{}, false, fmt.Errorf("%w: invalid network inspect response", ErrServiceNetworkUnavailable)
	}
	return list[0], true, nil
}

// ensureServiceNetwork returns this Worker's dedicated service bridge and
// creates it on first use. The bridge disables inter-container traffic, so
// containers on it cannot reach each other by bridge IP, and Docker keeps
// separate bridges apart. It fails closed when an existing network lacks the
// isolation option or this Worker's ownership labels.
func (d *DockerServiceRuntime) ensureServiceNetwork(ctx context.Context) (string, error) {
	name := d.serviceNetworkName()
	hash := d.stateHash()
	n, exists, err := d.inspectServiceNetwork(ctx, name)
	if err != nil {
		return "", err
	}
	if !exists {
		// A concurrent create fails here; the inspect below decides.
		_, _ = d.dockerOutput(ctx, 10*time.Second, "network", "create",
			"--driver", "bridge",
			"--opt", serviceNetworkICC+"=false",
			"--label", labelManaged+"=true",
			"--label", labelKind+"="+serviceNetworkKind,
			"--label", labelStateHash+"="+hash,
			name,
		)
		if n, exists, err = d.inspectServiceNetwork(ctx, name); err != nil {
			return "", err
		}
		if !exists {
			return "", fmt.Errorf("%w: network create failed", ErrServiceNetworkUnavailable)
		}
	}
	if n.Driver != "bridge" || n.Options[serviceNetworkICC] != "false" ||
		n.Labels[labelManaged] != "true" || n.Labels[labelKind] != serviceNetworkKind || n.Labels[labelStateHash] != hash {
		return "", fmt.Errorf("%w: existing network lacks ICC isolation or ownership labels", ErrServiceNetworkUnavailable)
	}
	return name, nil
}

// serviceCreateArgs builds the hardened docker create arguments for a service
// container. The token itself travels only in envFile.
func (d *DockerServiceRuntime) serviceCreateArgs(spec ServiceLaunchSpec, rev, cname, network, envFile string, authRequired bool) []string {
	p := spec.Profile
	hash := d.stateHash()
	cpus := min(max(spec.CPUCores, 1), p.MaxCPUCores)
	memMiB := min(max(spec.MemoryMiB, 32), p.MaxMemoryMiB)
	args := []string{
		"create",
		"--pull=never",
		"--name", cname,
		"--platform", p.PlatformString(),
		"--restart=no",
		"--network=" + network,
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
	if authRequired {
		args = append(args, "-e", ServiceAuthRequiredEnv+"=true", "--env-file", envFile)
	}
	return append(args, p.ImageRef)
}

// boundedOutput trims Docker CLI output for local Worker logs only.
func boundedOutput(raw []byte) string {
	out := strings.TrimSpace(string(raw))
	if len(out) > 512 {
		out = out[:512]
	}
	return out
}

// Start creates and starts a hardened, loopback-only managed service container.
// When the profile requires auth or a token file is configured, it refuses to
// launch without a non-empty token instead of starting the service open.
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
	authRequired := p.AuthRequired || spec.TokenFile != ""
	var token string
	if authRequired {
		if spec.TokenFile == "" {
			return "", fmt.Errorf("%w: profile requires auth but no token file is configured", ErrServiceTokenUnavailable)
		}
		if token, err = readServiceToken(spec.TokenFile); err != nil {
			return "", err
		}
	}
	if err := d.verifyProfileImage(ctx, p); err != nil {
		return "", err
	}
	network, err := d.ensureServiceNetwork(ctx)
	if err != nil {
		return "", err
	}
	hash := d.stateHash()
	cname := fmt.Sprintf("fabric-svc-%s-%s-g%d", hash[:12], spec.ServiceInstanceID, spec.Generation)

	// Remove any stale stopped container with the exact deterministic name owned by this Worker.
	if existing, exists, ierr := d.Inspect(ctx, cname); ierr == nil && exists {
		if !d.owns(existing.Labels) {
			return "", errors.New("container name conflict with unmanaged container")
		}
		if rerr := d.StopAndRemove(ctx, existing.ID); rerr != nil {
			return "", rerr
		}
	}

	var envFile string
	if authRequired {
		tmpFile, terr := os.CreateTemp(d.State, ".svc-env-*")
		if terr != nil {
			return "", fmt.Errorf("%w: cannot stage token", ErrServiceTokenUnavailable)
		}
		envFile = tmpFile.Name()
		defer os.Remove(envFile)
		_, werr := tmpFile.WriteString("FABRIC_SERVICE_TOKEN=" + token + "\n")
		if cerr := tmpFile.Close(); werr != nil || cerr != nil {
			return "", fmt.Errorf("%w: cannot stage token", ErrServiceTokenUnavailable)
		}
	}
	args := d.serviceCreateArgs(spec, rev, cname, network, envFile, authRequired)

	rawID, cerr := d.dockerOutput(ctx, 10*time.Second, args...)
	if cerr != nil {
		// Docker output stays in the local Worker log; the returned error is
		// reported to the Controller and carries no host detail.
		slog.Warn("docker create failed for service container", "instance", spec.ServiceInstanceID, "output", boundedOutput(rawID))
		return "", fmt.Errorf("%w: docker create failed", ErrRuntimeUnavailable)
	}
	cid := strings.TrimSpace(string(rawID))
	if idx := strings.LastIndex(cid, "\n"); idx >= 0 {
		cid = strings.TrimSpace(cid[idx+1:])
	}
	if cid == "" {
		return "", ErrRuntimeUnavailable
	}
	if rawStart, serr := d.dockerOutput(ctx, 10*time.Second, "start", cid); serr != nil {
		slog.Warn("docker start failed for service container", "instance", spec.ServiceInstanceID, "output", boundedOutput(rawStart))
		_ = d.ForceRemove(context.Background(), cid)
		return "", fmt.Errorf("%w: docker start failed", ErrRuntimeUnavailable)
	}
	return cid, nil
}

// StopAndRemove stops and removes strictly an owned managed service container
// and confirms it no longer exists.
func (d *DockerServiceRuntime) StopAndRemove(ctx context.Context, cid string) error {
	if cid == "" {
		return nil
	}
	st, exists, err := d.Inspect(ctx, cid)
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	if !d.owns(st.Labels) {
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

// ForceRemove kills and removes an owned managed service container at once
// and confirms it no longer exists.
func (d *DockerServiceRuntime) ForceRemove(ctx context.Context, cid string) error {
	if cid == "" {
		return nil
	}
	st, exists, err := d.Inspect(ctx, cid)
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	if !d.owns(st.Labels) {
		return errors.New("refusing to remove container without matching service ownership labels")
	}
	_, _ = d.dockerOutput(ctx, 10*time.Second, "rm", "-f", cid)
	if _, stillThere, err := d.Inspect(ctx, cid); err != nil || stillThere {
		return ErrUncertain
	}
	return nil
}

// SweepOwnedServices force-removes every container that carries this Worker's
// service ownership labels, whether or not services are configured. A missing
// Docker CLI means no service container can exist. Any other error leaves the
// sweep unverified: ErrRuntimeUnavailable when containers cannot be listed and
// ErrUncertain when a listed container survived removal.
func SweepOwnedServices(ctx context.Context, rt ServiceRuntime) ([]OwnedServiceContainer, error) {
	owned, err := rt.ListOwned(ctx)
	if err != nil {
		if errors.Is(err, exec.ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	var removed []OwnedServiceContainer
	failed := 0
	for _, c := range owned {
		if rerr := rt.ForceRemove(ctx, c.ID); rerr != nil {
			failed++
			continue
		}
		removed = append(removed, c)
	}
	if failed > 0 {
		return removed, fmt.Errorf("%w: %d managed service containers survived removal", ErrUncertain, failed)
	}
	return removed, nil
}
