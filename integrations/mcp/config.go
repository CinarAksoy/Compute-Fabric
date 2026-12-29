package mcpserver

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/workspace"
)

const (
	DefaultMaxCPUCores        = 2
	DefaultMaxMemoryMiB       = 1024
	DefaultMaxTimeoutSeconds  = 120
	DefaultMaxConcurrent      = 4
	DefaultMaxResponseBytes   = 32768
	HardCapResponseBytes      = 65536
	DefaultMaxSliceBytes      = 8192
	HardCapSliceBytes         = 16384
	DefaultMaxFailuresPerPage = 10
	HardCapFailuresPerPage    = 20
	DefaultRequestTimeoutSec  = 30
	HardCapRequestTimeoutSec  = 120

	PreferenceLocalOnly    = "local_only"
	PreferenceAuto         = "auto"
	PreferencePreferFabric = "prefer_fabric"
)

type ProjectConfig struct {
	Root            string   `json:"root"`
	Preference      string   `json:"preference,omitempty"`
	Disabled        bool     `json:"disabled,omitempty"`
	AllowedSubpaths []string `json:"allowed_subpaths,omitempty"`
	ExtraExclusions []string `json:"extra_exclusions,omitempty"`
}

func ValidPreference(pref string) bool {
	switch pref {
	case "", PreferenceLocalOnly, PreferenceAuto, PreferencePreferFabric:
		return true
	default:
		return false
	}
}

func NormalizePreference(pref string) string {
	if pref == "" {
		return PreferenceAuto
	}
	return pref
}

type LimitsConfig struct {
	MaxCPUCores                 uint32 `json:"max_cpu_cores,omitempty"`
	MaxMemoryMiB                uint32 `json:"max_memory_mib,omitempty"`
	MaxTimeoutSeconds           uint32 `json:"max_timeout_seconds,omitempty"`
	MaxConcurrentRequests       int    `json:"max_concurrent_requests,omitempty"`
	MaxResponseBytes            int    `json:"max_response_bytes,omitempty"`
	MaxSliceBytes               int    `json:"max_slice_bytes,omitempty"`
	MaxFailuresPerPage          int    `json:"max_failures_per_page,omitempty"`
	DefaultRequestTimeoutSecond int    `json:"default_request_timeout_seconds,omitempty"`
}

// Config holds owner-managed local MCP server settings loaded exclusively from
// outside any project repository. Tool arguments can never override these values.
type Config struct {
	ControllerURL string                   `json:"controller_url"`
	TrustedCAFile string                   `json:"trusted_ca_file"`
	TokenFile     string                   `json:"token_file"`
	StateDir      string                   `json:"state_dir"`
	Projects      map[string]ProjectConfig `json:"projects"`
	Limits        LimitsConfig             `json:"limits,omitempty"`

	// Resolved canonical paths (never serialized).
	configPath     string
	canonicalRoots map[string]string
}

func LoadConfig(path string) (*Config, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("MCP config path is required")
	}
	absCfg, err := filepath.Abs(path)
	if err != nil {
		return nil, errors.New("invalid MCP config path")
	}
	absCfg = filepath.Clean(absCfg)
	if resolved, rerr := filepath.EvalSymlinks(absCfg); rerr == nil {
		absCfg = filepath.Clean(resolved)
	}
	data, err := os.ReadFile(absCfg)
	if err != nil {
		return nil, errors.New("MCP config file unreadable")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var cfg Config
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("invalid MCP config JSON: %w", err)
	}
	if dec.More() {
		return nil, errors.New("trailing data in MCP config JSON")
	}
	cfg.configPath = absCfg
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (c *Config) Validate() error {
	if _, err := client.NewHTTP(c.ControllerURL, c.TrustedCAFile); err != nil {
		return fmt.Errorf("invalid controller transport config: %w", err)
	}
	if strings.TrimSpace(c.TokenFile) == "" || !filepath.IsAbs(c.TokenFile) {
		return errors.New("token_file must be an absolute path")
	}
	if _, err := c.ReadToken(); err != nil {
		return fmt.Errorf("token_file validation failed: %w", err)
	}
	if strings.TrimSpace(c.StateDir) == "" || !filepath.IsAbs(c.StateDir) {
		return errors.New("state_dir must be an absolute path")
	}
	c.StateDir = filepath.Clean(c.StateDir)
	if err := os.MkdirAll(c.StateDir, 0700); err != nil {
		return fmt.Errorf("cannot initialize state_dir: %w", err)
	}
	resolvedState, err := filepath.EvalSymlinks(c.StateDir)
	if err != nil {
		return fmt.Errorf("cannot resolve state_dir: %w", err)
	}
	c.StateDir = filepath.Clean(resolvedState)

	c.canonicalRoots = make(map[string]string, len(c.Projects))
	for alias, p := range c.Projects {
		if !scheduler.ValidProjectAlias(alias) {
			return fmt.Errorf("invalid project alias %q", alias)
		}
		if strings.TrimSpace(p.Root) == "" || !filepath.IsAbs(p.Root) {
			return fmt.Errorf("project %q root must be an absolute path", alias)
		}
		cleanRoot := filepath.Clean(p.Root)
		info, err := os.Lstat(cleanRoot)
		if err != nil || !info.IsDir() {
			return fmt.Errorf("project %q root must be an existing directory", alias)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("project %q root must not be a symlink", alias)
		}
		resolvedRoot, err := filepath.EvalSymlinks(cleanRoot)
		if err != nil {
			return fmt.Errorf("project %q root resolution failed", alias)
		}
		resolvedRoot = filepath.Clean(resolvedRoot)
		if c.configPath != "" && pathWithin(c.configPath, resolvedRoot) {
			return fmt.Errorf("MCP config file must reside outside project root %q", alias)
		}
		if pathWithin(c.StateDir, resolvedRoot) {
			return fmt.Errorf("state_dir must reside outside project root %q", alias)
		}
		if resolvedTok, terr := filepath.EvalSymlinks(c.TokenFile); terr == nil && pathWithin(filepath.Clean(resolvedTok), resolvedRoot) {
			return fmt.Errorf("token_file must reside outside project root %q", alias)
		}
		for _, sub := range p.AllowedSubpaths {
			norm := strings.ReplaceAll(sub, "\\", "/")
			if err := workspace.ValidateRelativePath(norm); err != nil {
				return fmt.Errorf("project %q invalid allowed_subpath %q: %w", alias, sub, err)
			}
		}
		if !ValidPreference(p.Preference) {
			return fmt.Errorf("project %q invalid preference %q (must be local_only, auto, or prefer_fabric)", alias, p.Preference)
		}
		p.Preference = NormalizePreference(p.Preference)
		c.Projects[alias] = p
		c.canonicalRoots[alias] = resolvedRoot
	}

	// Normalize and bound limits.
	l := &c.Limits
	if l.MaxCPUCores == 0 {
		l.MaxCPUCores = DefaultMaxCPUCores
	}
	if l.MaxCPUCores > 64 {
		return errors.New("limits.max_cpu_cores must be <= 64")
	}
	if l.MaxMemoryMiB == 0 {
		l.MaxMemoryMiB = DefaultMaxMemoryMiB
	}
	if l.MaxMemoryMiB < 256 || l.MaxMemoryMiB > scheduler.MaxMemoryMiB {
		return errors.New("limits.max_memory_mib out of range")
	}
	if l.MaxTimeoutSeconds == 0 {
		l.MaxTimeoutSeconds = DefaultMaxTimeoutSeconds
	}
	if l.MaxTimeoutSeconds > 300 {
		return errors.New("limits.max_timeout_seconds must be <= 300")
	}
	if l.MaxConcurrentRequests <= 0 {
		l.MaxConcurrentRequests = DefaultMaxConcurrent
	}
	if l.MaxConcurrentRequests > 16 {
		l.MaxConcurrentRequests = 16
	}
	if l.MaxResponseBytes <= 0 {
		l.MaxResponseBytes = DefaultMaxResponseBytes
	}
	if l.MaxResponseBytes > HardCapResponseBytes {
		l.MaxResponseBytes = HardCapResponseBytes
	}
	if l.MaxSliceBytes <= 0 {
		l.MaxSliceBytes = DefaultMaxSliceBytes
	}
	if l.MaxSliceBytes > HardCapSliceBytes {
		l.MaxSliceBytes = HardCapSliceBytes
	}
	if l.MaxFailuresPerPage <= 0 {
		l.MaxFailuresPerPage = DefaultMaxFailuresPerPage
	}
	if l.MaxFailuresPerPage > HardCapFailuresPerPage {
		l.MaxFailuresPerPage = HardCapFailuresPerPage
	}
	if l.DefaultRequestTimeoutSecond <= 0 {
		l.DefaultRequestTimeoutSecond = DefaultRequestTimeoutSec
	}
	if l.DefaultRequestTimeoutSecond > HardCapRequestTimeoutSec {
		l.DefaultRequestTimeoutSecond = HardCapRequestTimeoutSec
	}
	return nil
}

// ReadToken reads the current bearer token from the owner-configured token_file.
// Re-reading on request allows live credential rotation without restarting the MCP process.
func (c *Config) ReadToken() (string, error) {
	data, err := os.ReadFile(c.TokenFile)
	if err != nil {
		return "", errors.New("configured credential source unreadable")
	}
	tok := strings.TrimSpace(string(data))
	if tok == "" {
		return "", errors.New("configured credential source is empty")
	}
	return tok, nil
}

func (c *Config) CanonicalRoot(alias string) (string, ProjectConfig, bool) {
	root, ok := c.canonicalRoots[alias]
	if !ok {
		return "", ProjectConfig{}, false
	}
	return root, c.Projects[alias], true
}

// AuthorizeRemoteProject checks owner-managed project authorization and local-only/disabled
// restrictions before any snapshot capture, upload, submission, or approval request.
func (c *Config) AuthorizeRemoteProject(alias string) (string, ProjectConfig, *ErrorDetail) {
	root, projCfg, ok := c.CanonicalRoot(alias)
	if !ok {
		return "", ProjectConfig{}, &ErrorDetail{
			Code:     "FORBIDDEN",
			Message:  "Project alias is not authorized in owner configuration.",
			Guidance: "do_not_retry",
		}
	}
	if projCfg.Disabled {
		return "", ProjectConfig{}, &ErrorDetail{
			Code:     "FORBIDDEN",
			Message:  "Project alias is explicitly disabled for Compute Fabric in owner configuration.",
			Guidance: "do_not_retry",
		}
	}
	if NormalizePreference(projCfg.Preference) == PreferenceLocalOnly {
		return "", ProjectConfig{}, &ErrorDetail{
			Code:     "FORBIDDEN",
			Message:  "Project alias is configured as local_only in owner configuration; keep project data local.",
			Guidance: "do_not_retry",
		}
	}
	return root, projCfg, nil
}

func pathWithin(target, root string) bool {
	rel, err := filepath.Rel(root, target)
	if err != nil {
		return false
	}
	return rel == "." || (!strings.HasPrefix(rel, "..") && !filepath.IsAbs(rel))
}

// RedactMessage strips any bearer token material from diagnostic strings before
// writing to stderr.
func RedactMessage(msg string, tok string) string {
	if tok != "" && len(tok) >= 6 {
		msg = strings.ReplaceAll(msg, tok, "[REDACTED]")
	}
	return msg
}
