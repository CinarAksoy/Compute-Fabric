package execution

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"runtime"
	"strconv"
	"strings"
)

const (
	ContainerVersion     uint32 = 1
	ProfileIDGoTest             = "go-test"
	ProfileVersionGoTest uint32 = 1
)

var imageDigestPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// ContainerProfile defines an immutable, owner-approved isolated execution
// profile resolved entirely from local Worker configuration. Callers select a
// profile by (ID, Version, Revision) and can never override images, commands,
// mounts, network mode, privileges, or environment variables.
type ContainerProfile struct {
	ID                string   `json:"profile_id"`
	Version           uint32   `json:"version"`
	TargetOS          string   `json:"target_os"`
	TargetArch        string   `json:"target_arch"`
	ImageRef          string   `json:"-"` // Local pinned reference (e.g. golang@sha256:...)
	ImageDigest       string   `json:"image_digest"`
	Command           []string `json:"command"`
	NetworkMode       string   `json:"network_mode"`
	ReadOnlyRoot      bool     `json:"read_only_root"`
	User              string   `json:"user"`
	DropAllCaps       bool     `json:"drop_all_caps"`
	NoNewPrivileges   bool     `json:"no_new_privileges"`
	MaxCPUCores       uint32   `json:"max_cpu_cores"`
	MaxMemoryMiB      uint32   `json:"max_memory_mib"`
	MaxPIDs           uint32   `json:"max_pids"`
	TmpMiB            uint32   `json:"tmp_mib"`
	CacheMiB          uint32   `json:"cache_mib"`
	MaxTimeoutSeconds uint32   `json:"max_timeout_seconds"`
	MaxReportBytes    uint64   `json:"max_report_bytes"`
	EnvAllowlist      []string `json:"env_allowlist"`
}

func defaultGoTestArch() string {
	if runtime.GOOS == "linux" && runtime.GOARCH == "arm64" {
		return "ARM64"
	}
	return "AMD64"
}

// DefaultGoTestProfile returns the owner-approved v1 go-test profile for an
// offline Linux CPU container running a digest-pinned Go toolchain image,
// defaulting TargetArch to ARM64 on linux/arm64 and AMD64 elsewhere.
func DefaultGoTestProfile(imageRef, imageDigest string) (ContainerProfile, error) {
	return DefaultGoTestProfileForArch(imageRef, imageDigest, "")
}

// DefaultGoTestProfileForArch returns the owner-approved v1 go-test profile
// targeting the given architecture ("AMD64" or "ARM64"). An empty arch selects
// the host default (ARM64 on linux/arm64, AMD64 otherwise).
func DefaultGoTestProfileForArch(imageRef, imageDigest, arch string) (ContainerProfile, error) {
	targetArch := strings.ToUpper(strings.TrimSpace(arch))
	if targetArch == "" {
		targetArch = defaultGoTestArch()
	}
	if imageDigest == "" {
		if idx := strings.Index(imageRef, "@sha256:"); idx >= 0 {
			imageDigest = imageRef[idx+1:]
		}
	}
	if imageRef == "" && imageDigest != "" {
		imageRef = "golang@" + imageDigest
	}
	p := ContainerProfile{
		ID:                ProfileIDGoTest,
		Version:           ProfileVersionGoTest,
		TargetOS:          "LINUX",
		TargetArch:        targetArch,
		ImageRef:          imageRef,
		ImageDigest:       strings.ToLower(strings.TrimSpace(imageDigest)),
		Command:           []string{"/usr/local/go/bin/go", "test", "-json", "-count=1", "./..."},
		NetworkMode:       "none",
		ReadOnlyRoot:      true,
		User:              "65532:65532",
		DropAllCaps:       true,
		NoNewPrivileges:   true,
		MaxCPUCores:       2,
		MaxMemoryMiB:      1024,
		MaxPIDs:           128,
		TmpMiB:            128,
		CacheMiB:          256,
		MaxTimeoutSeconds: 120,
		MaxReportBytes:    4 << 20, // 4 MiB bounded raw event capture
		EnvAllowlist: []string{
			"HOME=/tmp",
			"GOCACHE=/cache/go-build",
			"GOTMPDIR=/tmp",
			"GOPROXY=off",
			"GOSUMDB=off",
			"GOTOOLCHAIN=local",
			"CGO_ENABLED=0",
			"PATH=/usr/local/go/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
		},
	}
	if err := p.Validate(); err != nil {
		return ContainerProfile{}, err
	}
	return p, nil
}

// Validate enforces every non-negotiable security boundary of a container profile.
func (p ContainerProfile) Validate() error {
	if p.ID != ProfileIDGoTest || p.Version != ProfileVersionGoTest {
		return errors.New("unsupported execution profile ID or version")
	}
	if p.TargetOS != "LINUX" || (p.TargetArch != "AMD64" && p.TargetArch != "ARM64") {
		return errors.New("unsupported execution profile target platform")
	}
	if !imageDigestPattern.MatchString(p.ImageDigest) || p.ImageRef == "" || !strings.Contains(p.ImageRef, "@"+p.ImageDigest) {
		return errors.New("profile image must be pinned by immutable sha256 digest")
	}
	if len(p.Command) == 0 {
		return errors.New("profile command must be non-empty")
	}
	if p.NetworkMode != "none" || !p.ReadOnlyRoot || !p.DropAllCaps || !p.NoNewPrivileges {
		return errors.New("profile must enforce network=none, read-only root, drop-all caps, and no-new-privileges")
	}
	if !validNonRootUser(p.User) {
		return errors.New("profile must run as a non-root user")
	}
	if p.MaxCPUCores < 1 || p.MaxCPUCores > 64 {
		return errors.New("profile max_cpu_cores out of range")
	}
	if p.MaxMemoryMiB < 256 || p.MaxMemoryMiB > 1048576 {
		return errors.New("profile max_memory_mib out of range")
	}
	if p.MaxPIDs < 16 || p.MaxPIDs > 4096 {
		return errors.New("profile max_pids out of range")
	}
	if p.TmpMiB < 16 || p.TmpMiB > 4096 || p.CacheMiB < 32 || p.CacheMiB > 4096 {
		return errors.New("profile tmpfs sizes out of range")
	}
	if p.MaxTimeoutSeconds < 1 || p.MaxTimeoutSeconds > 300 {
		return errors.New("profile max_timeout_seconds out of range")
	}
	if p.MaxReportBytes < 65536 || p.MaxReportBytes > 16<<20 {
		return errors.New("profile max_report_bytes out of range")
	}
	return nil
}

// CanonicalJSON returns the deterministic compact JSON representation of all
// security-relevant execution settings covered by Revision().
func (p ContainerProfile) CanonicalJSON() ([]byte, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(p)
}

// Revision returns the immutable 64-hex SHA-256 digest of the profile's
// canonical execution settings. Any change to image digest, limits, command,
// environment allowlist, or security flags yields a new revision.
func (p ContainerProfile) Revision() (string, error) {
	raw, err := p.CanonicalJSON()
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// PlatformString returns the Docker --platform string (e.g. "linux/amd64").
func (p ContainerProfile) PlatformString() string {
	return fmt.Sprintf("%s/%s", strings.ToLower(p.TargetOS), strings.ToLower(p.TargetArch))
}

// validNonRootUser accepts only a numeric "uid" or "uid:gid" whose IDs are
// non-zero, so "0", "00", "0:0", "1000:0", and user names that an image could
// map to UID 0 are refused.
func validNonRootUser(user string) bool {
	uid, gid, hasGID := strings.Cut(user, ":")
	return validNonZeroID(uid) && (!hasGID || validNonZeroID(gid))
}

func validNonZeroID(id string) bool {
	if id == "" || len(id) > 10 {
		return false
	}
	for _, r := range id {
		if r < '0' || r > '9' {
			return false
		}
	}
	n, err := strconv.ParseUint(id, 10, 32)
	return err == nil && n > 0
}
