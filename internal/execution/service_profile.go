package execution

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"runtime"
	"strings"
	"time"
)

const (
	ServiceVersion            uint32 = 1
	ServiceProfileIDDemo             = "service-demo"
	ServiceProfileVersionDemo uint32 = 1

	ServicePolicyDisabled = "DISABLED"
	ServicePolicyOnDemand = "ON_DEMAND"
	ServicePolicyAlwaysOn = "ALWAYS_ON"

	ServiceRestartNever     = "never"
	ServiceRestartOnFailure = "on-failure"
	ServiceRestartAlways    = "always"

	ServiceBackoffBase = 1 * time.Second
	ServiceBackoffMax  = 60 * time.Second

	// ServiceAuthRequiredEnv tells the service to refuse to serve when its
	// bearer token is missing instead of falling back to open access.
	ServiceAuthRequiredEnv = "FABRIC_SERVICE_AUTH_REQUIRED"
)

var (
	serviceIDPattern       = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
	serviceHealthPathRegex = regexp.MustCompile(`^/[A-Za-z0-9._/-]{0,63}$`)
	serviceEnvKeyRegex     = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,63}$`)
)

// ServiceProfile defines an immutable, owner-approved private service profile
// resolved strictly from local Worker configuration. Callers can never supply
// arbitrary images, commands, volume mounts, non-loopback bindings, or env overrides.
type ServiceProfile struct {
	ID                   string   `json:"profile_id"`
	Version              uint32   `json:"version"`
	TargetOS             string   `json:"target_os"`
	TargetArch           string   `json:"target_arch"`
	ImageRef             string   `json:"-"` // Local digest-pinned reference.
	ImageDigest          string   `json:"image_digest"`
	BindHost             string   `json:"bind_host"` // Strictly "127.0.0.1".
	ContainerPort        uint32   `json:"container_port"`
	DefaultCPUCores      uint32   `json:"default_cpu_cores"`
	DefaultMemoryMiB     uint32   `json:"default_memory_mib"`
	MaxCPUCores          uint32   `json:"max_cpu_cores"`
	MaxMemoryMiB         uint32   `json:"max_memory_mib"`
	MaxPIDs              uint32   `json:"max_pids"`
	TmpMiB               uint32   `json:"tmp_mib"`
	ReadOnlyRoot         bool     `json:"read_only_root"`
	DropAllCaps          bool     `json:"drop_all_caps"`
	NoNewPrivileges      bool     `json:"no_new_privileges"`
	User                 string   `json:"user"`
	RestartFlag          string   `json:"restart_flag"` // Must be "no"; Worker owns restarts.
	EnvAllowlist         []string `json:"env_allowlist"`
	HealthPath           string   `json:"health_path"`
	HealthIntervalS      uint32   `json:"health_interval_s"`
	HealthTimeoutS       uint32   `json:"health_timeout_s"`
	UnhealthyThreshold   uint32   `json:"unhealthy_threshold"`
	StartupGraceS        uint32   `json:"startup_grace_s"`
	DefaultRestartPolicy string   `json:"default_restart_policy"`
	MaxRestartsInWindow  uint32   `json:"max_restarts_in_window"`
	RestartWindowS       uint32   `json:"restart_window_s"`
	AuthRequired         bool     `json:"auth_required"`
}

// DefaultServiceDemoProfile builds the owner-approved v1 service-demo profile
// exposing /healthz and optional bearer-authenticated /status and /echo.
func DefaultServiceDemoProfile(imageRef, imageDigest, targetArch string) (ServiceProfile, error) {
	imageRef = strings.TrimSpace(imageRef)
	imageDigest = strings.ToLower(strings.TrimSpace(imageDigest))
	if imageDigest == "" {
		if idx := strings.Index(imageRef, "@sha256:"); idx >= 0 {
			imageDigest = strings.ToLower(imageRef[idx+1:])
		} else if imageDigestPattern.MatchString(strings.ToLower(imageRef)) {
			imageDigest = strings.ToLower(imageRef)
		}
	}
	if imageRef == "" && imageDigest != "" {
		imageRef = imageDigest
	}
	if targetArch == "" {
		if runtime.GOARCH == "arm64" {
			targetArch = "ARM64"
		} else {
			targetArch = "AMD64"
		}
	}
	p := ServiceProfile{
		ID:                   ServiceProfileIDDemo,
		Version:              ServiceProfileVersionDemo,
		TargetOS:             "LINUX",
		TargetArch:           strings.ToUpper(targetArch),
		ImageRef:             imageRef,
		ImageDigest:          imageDigest,
		BindHost:             "127.0.0.1",
		ContainerPort:        8080,
		DefaultCPUCores:      1,
		DefaultMemoryMiB:     64,
		MaxCPUCores:          2,
		MaxMemoryMiB:         512,
		MaxPIDs:              64,
		TmpMiB:               16,
		ReadOnlyRoot:         true,
		DropAllCaps:          true,
		NoNewPrivileges:      true,
		User:                 "65532:65532",
		RestartFlag:          "no",
		EnvAllowlist:         []string{"SERVICE_DEMO_BIND=:8080"},
		HealthPath:           "/healthz",
		HealthIntervalS:      2,
		HealthTimeoutS:       2,
		UnhealthyThreshold:   2,
		StartupGraceS:        15,
		DefaultRestartPolicy: ServiceRestartOnFailure,
		MaxRestartsInWindow:  3,
		RestartWindowS:       60,
		AuthRequired:         false,
	}
	if err := p.Validate(); err != nil {
		return ServiceProfile{}, err
	}
	return p, nil
}

// Validate enforces every security and network invariant on a service profile.
func (p ServiceProfile) Validate() error {
	if !serviceIDPattern.MatchString(p.ID) || p.Version < 1 {
		return errors.New("invalid service profile ID or version")
	}
	if p.TargetOS != "LINUX" || (p.TargetArch != "AMD64" && p.TargetArch != "ARM64") {
		return errors.New("unsupported service profile target platform")
	}
	if !imageDigestPattern.MatchString(p.ImageDigest) || p.ImageRef == "" {
		return errors.New("service profile image must be pinned by immutable sha256 digest")
	}
	if !strings.EqualFold(p.ImageRef, p.ImageDigest) && !strings.HasSuffix(strings.ToLower(p.ImageRef), "@"+p.ImageDigest) {
		return errors.New("service profile image_ref must match image_digest")
	}
	if p.BindHost != "127.0.0.1" {
		return fmt.Errorf("service profile bind_host must be strictly 127.0.0.1 (got %q)", p.BindHost)
	}
	if p.ContainerPort < 1024 || p.ContainerPort > 65535 {
		return errors.New("service profile container_port must be in 1024..65535")
	}
	if !p.ReadOnlyRoot || !p.DropAllCaps || !p.NoNewPrivileges {
		return errors.New("service profile must enforce read-only root, drop-all caps, and no-new-privileges")
	}
	if p.RestartFlag != "no" {
		return errors.New("service profile restart_flag must be 'no' so the Worker owns restart backoff")
	}
	if !validNonRootUser(p.User) {
		return errors.New("service profile must run as a non-root user")
	}
	if p.MaxCPUCores < 1 || p.MaxCPUCores > 64 || p.DefaultCPUCores < 1 || p.DefaultCPUCores > p.MaxCPUCores {
		return errors.New("service profile CPU bounds out of range")
	}
	if p.MaxMemoryMiB < 32 || p.MaxMemoryMiB > 1048576 || p.DefaultMemoryMiB < 32 || p.DefaultMemoryMiB > p.MaxMemoryMiB {
		return errors.New("service profile memory bounds out of range")
	}
	if p.MaxPIDs < 16 || p.MaxPIDs > 4096 {
		return errors.New("service profile max_pids out of range")
	}
	if p.TmpMiB < 16 || p.TmpMiB > 4096 {
		return errors.New("service profile tmp_mib out of range")
	}
	if !serviceHealthPathRegex.MatchString(p.HealthPath) || strings.Contains(p.HealthPath, "..") {
		return errors.New("service profile health_path must be a clean absolute path")
	}
	if p.HealthIntervalS < 1 || p.HealthIntervalS > 300 || p.HealthTimeoutS < 1 || p.HealthTimeoutS > 30 {
		return errors.New("service profile health probe interval/timeout out of range")
	}
	if p.UnhealthyThreshold < 1 || p.UnhealthyThreshold > 10 || p.StartupGraceS < 1 || p.StartupGraceS > 300 {
		return errors.New("service profile health threshold/grace out of range")
	}
	switch p.DefaultRestartPolicy {
	case ServiceRestartNever, ServiceRestartOnFailure, ServiceRestartAlways:
	default:
		return errors.New("service profile default_restart_policy must be never, on-failure, or always")
	}
	if p.MaxRestartsInWindow < 1 || p.MaxRestartsInWindow > 20 || p.RestartWindowS < 10 || p.RestartWindowS > 3600 {
		return errors.New("service profile restart window bounds out of range")
	}
	for _, kv := range p.EnvAllowlist {
		k, _, ok := strings.Cut(kv, "=")
		if !ok || !serviceEnvKeyRegex.MatchString(k) {
			return fmt.Errorf("invalid env_allowlist entry key %q", k)
		}
		if k == "FABRIC_SERVICE_TOKEN" || k == ServiceAuthRequiredEnv {
			return errors.New("service secrets and auth mode come from the Worker-local token file, never env_allowlist")
		}
	}
	return nil
}

// CanonicalJSON returns deterministic JSON covering all security-relevant fields.
func (p ServiceProfile) CanonicalJSON() ([]byte, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(p)
}

// Revision returns the immutable lowercase 64-hex SHA-256 digest of the profile.
func (p ServiceProfile) Revision() (string, error) {
	raw, err := p.CanonicalJSON()
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// PlatformString returns the Docker --platform string (e.g. "linux/arm64").
func (p ServiceProfile) PlatformString() string {
	return fmt.Sprintf("%s/%s", strings.ToLower(p.TargetOS), strings.ToLower(p.TargetArch))
}

// RestartBackoff returns bounded exponential backoff: 1s -> 2s -> 4s -> ... -> 60s.
func RestartBackoff(attempt int, base, capDur time.Duration) time.Duration {
	if base <= 0 {
		base = ServiceBackoffBase
	}
	if capDur <= 0 {
		capDur = ServiceBackoffMax
	}
	if attempt <= 1 {
		return min(base, capDur)
	}
	d := base
	for i := 1; i < attempt; i++ {
		if d >= capDur/2 {
			return capDur
		}
		d *= 2
	}
	return min(d, capDur)
}
