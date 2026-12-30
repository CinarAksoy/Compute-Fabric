package localcontrol

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
)

const (
	SchemaVersion         = 1
	PolicyVersion         = 1
	StatusFile            = "status.json"
	PauseFile             = "pause"
	StopFile              = "stop"
	PolicyFile            = "policy.json"
	MaxStatusBytes        = 32 * 1024
	MaxPolicyBytes        = 8 * 1024
	MaxPauseBytes         = 2 * 1024
	MaxBlockedExecutables = 32
	MaxQuietHourWindows   = 8
	MaxReasonBytes        = 128
	MaxErrorBytes         = 256
	DefaultCooldownSec    = 2
	DefaultThresholdSec   = 300
	MinThresholdSec       = 1
	MaxThresholdSec       = 86400
	MinCooldownSec        = 0
	MaxCooldownSec        = 3600
	StatusStaleAfter      = 5 * time.Second
)

const (
	ConnConnected    = "CONNECTED"
	ConnDisconnected = "DISCONNECTED"

	StateReady             = "READY"
	StateBusy              = "BUSY"
	StatePausedLocal       = "PAUSED_LOCAL"
	StateBlockedActivity   = "BLOCKED_ACTIVITY"
	StateBlockedQuietHours = "BLOCKED_QUIET_HOURS"
	StateBlockedApp        = "BLOCKED_APP"
	StateStoppedEmergency  = "STOPPED_EMERGENCY"
	StateRevoked           = "REVOKED"
	StateUnsafe            = "UNSAFE"
	StatePolicyError       = "POLICY_ERROR"
	StateStopped           = "STOPPED"
	StateOffline           = "OFFLINE"

	PolicySourceEnv   = "env"
	PolicySourceFile  = "policy.json"
	PolicySourceError = "error"
)

var (
	exeBasenameRe  = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}\.exe$`)
	clockHHMMRe    = regexp.MustCompile(`^(?:[01][0-9]|2[0-3]):[0-5][0-9]$`)
	bearerRedactRe = regexp.MustCompile(`(?i)bearer\s+[A-Za-z0-9._~+/=-]+`)
	authRedactRe   = regexp.MustCompile(`(?i)authorization\s*:\s*[^\r\n,;]+`)
)

// PolicySummary exposes non-sensitive counts and timing only (never executable names).
type PolicySummary struct {
	IdleOnly                bool   `json:"idle_only"`
	IdleThresholdSeconds    int    `json:"idle_threshold_seconds"`
	CooldownSeconds         int    `json:"cooldown_seconds"`
	QuietHoursCount         int    `json:"quiet_hours_count"`
	BlockedExecutablesCount int    `json:"blocked_executables_count"`
	Source                  string `json:"source"`
}

// ActiveJobSummary carries lightweight metadata only (never stdout, args, or secrets).
type ActiveJobSummary struct {
	JobID              string `json:"job_id"`
	AttemptID          string `json:"attempt_id"`
	CommandID          string `json:"command_id"`
	CheckpointProgress string `json:"checkpoint_progress,omitempty"`
	StartedAt          string `json:"started_at"`
}

// ServiceSummary reports a local managed service without tokens or diagnostics payloads.
type ServiceSummary struct {
	ServiceID string `json:"service_id"`
	Alias     string `json:"alias"`
	State     string `json:"state"`
	HostPort  uint32 `json:"host_port,omitempty"`
}

// StatusSnapshot is the atomic Worker-written local status contract (status.json).
type StatusSnapshot struct {
	SchemaVersion   int               `json:"schema_version"`
	WorkerPID       int               `json:"worker_pid"`
	StartedAt       string            `json:"started_at"`
	DeviceID        string            `json:"device_id,omitempty"`
	Connectivity    string            `json:"connectivity"`
	AdmissionState  string            `json:"admission_state"`
	EffectivePolicy PolicySummary     `json:"effective_policy"`
	ActiveJob       *ActiveJobSummary `json:"active_job,omitempty"`
	ActiveServices  []ServiceSummary  `json:"active_services,omitempty"`
	LastErrorCode   string            `json:"last_error_code,omitempty"`
	LastError       string            `json:"last_error,omitempty"`
	UpdatedAt       string            `json:"updated_at"`
}

// StatusView adds reader-evaluated liveness and marker state on top of StatusSnapshot.
type StatusView struct {
	StatusSnapshot
	Exists      bool `json:"exists"`
	Live        bool `json:"live"`
	Stale       bool `json:"stale"`
	Paused      bool `json:"paused"`
	StopMarker  bool `json:"stop_marker"`
	PolicyError bool `json:"policy_error,omitempty"`
}

// PauseMarker represents the local admission pause marker file (pause).
type PauseMarker struct {
	Reason            string `json:"reason"`
	RequestedAt       string `json:"requested_at"`
	CheckpointRunning bool   `json:"checkpoint_running"`
}

// QuietHourWindow defines a daily local-time window in HH:MM format.
// Start > End wraps overnight (e.g., 22:00 to 07:00).
type QuietHourWindow struct {
	Start string `json:"start"`
	End   string `json:"end"`
}

// LocalPolicy defines owner-editable local admission overrides (policy.json).
type LocalPolicy struct {
	Version              int               `json:"version"`
	IdleOnly             bool              `json:"idle_only"`
	IdleThresholdSeconds int               `json:"idle_threshold_seconds"`
	CooldownSeconds      *int              `json:"cooldown_seconds,omitempty"`
	QuietHours           []QuietHourWindow `json:"quiet_hours,omitempty"`
	BlockedExecutables   []string          `json:"blocked_executables,omitempty"`
	UpdatedAt            string            `json:"updated_at,omitempty"`
}

// DefaultLocalPolicy builds a valid LocalPolicy with bounded defaults.
func DefaultLocalPolicy(idleOnly bool, thresholdSec, cooldownSec int) LocalPolicy {
	if thresholdSec < MinThresholdSec || thresholdSec > MaxThresholdSec {
		thresholdSec = DefaultThresholdSec
	}
	if cooldownSec < MinCooldownSec || cooldownSec > MaxCooldownSec {
		cooldownSec = DefaultCooldownSec
	}
	cd := cooldownSec
	return LocalPolicy{
		Version:              PolicyVersion,
		IdleOnly:             idleOnly,
		IdleThresholdSeconds: thresholdSec,
		CooldownSeconds:      &cd,
	}
}

// EffectiveCooldownSeconds returns the configured cooldown or DefaultCooldownSec when omitted.
func (p LocalPolicy) EffectiveCooldownSeconds() int {
	if p.CooldownSeconds == nil {
		return DefaultCooldownSec
	}
	return *p.CooldownSeconds
}

// Summary returns a non-sensitive summary suitable for status.json (no executable names).
func (p LocalPolicy) Summary(source string) PolicySummary {
	return PolicySummary{
		IdleOnly:                p.IdleOnly,
		IdleThresholdSeconds:    p.IdleThresholdSeconds,
		CooldownSeconds:         p.EffectiveCooldownSeconds(),
		QuietHoursCount:         len(p.QuietHours),
		BlockedExecutablesCount: len(p.BlockedExecutables),
		Source:                  source,
	}
}

// NormalizeExecutableName trims whitespace, rejects paths/wildcards, lowercases,
// and validates against the strict lowercase .exe basename allowlist.
func NormalizeExecutableName(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" || strings.ContainsAny(s, `/\:*?"<>|`) {
		return "", fmt.Errorf("invalid executable basename %q: must be a filename ending in .exe without paths", raw)
	}
	s = strings.ToLower(s)
	if !exeBasenameRe.MatchString(s) {
		return "", fmt.Errorf("invalid executable basename %q: must match %s", raw, exeBasenameRe.String())
	}
	return s, nil
}

// Validate checks every field and bound of LocalPolicy strictly.
func (p LocalPolicy) Validate() error {
	if p.Version != 0 && p.Version != PolicyVersion {
		return fmt.Errorf("unsupported policy version %d (expected %d)", p.Version, PolicyVersion)
	}
	if p.IdleThresholdSeconds < MinThresholdSec || p.IdleThresholdSeconds > MaxThresholdSec {
		return fmt.Errorf("idle_threshold_seconds must be between %d and %d", MinThresholdSec, MaxThresholdSec)
	}
	if p.CooldownSeconds != nil && (*p.CooldownSeconds < MinCooldownSec || *p.CooldownSeconds > MaxCooldownSec) {
		return fmt.Errorf("cooldown_seconds must be between %d and %d", MinCooldownSec, MaxCooldownSec)
	}
	if len(p.QuietHours) > MaxQuietHourWindows {
		return fmt.Errorf("quiet_hours may contain at most %d windows", MaxQuietHourWindows)
	}
	for i, w := range p.QuietHours {
		if !clockHHMMRe.MatchString(w.Start) || !clockHHMMRe.MatchString(w.End) {
			return fmt.Errorf("quiet_hours[%d] must use HH:MM 24-hour format", i)
		}
		if w.Start == w.End {
			return fmt.Errorf("quiet_hours[%d] start and end must differ", i)
		}
	}
	if len(p.BlockedExecutables) > MaxBlockedExecutables {
		return fmt.Errorf("blocked_executables may contain at most %d entries", MaxBlockedExecutables)
	}
	seen := make(map[string]struct{}, len(p.BlockedExecutables))
	for i, exe := range p.BlockedExecutables {
		if !exeBasenameRe.MatchString(exe) {
			return fmt.Errorf("blocked_executables[%d] %q must be a lowercase .exe basename without paths", i, exe)
		}
		if _, dup := seen[exe]; dup {
			return fmt.Errorf("blocked_executables[%d] %q is duplicated", i, exe)
		}
		seen[exe] = struct{}{}
	}
	if p.UpdatedAt != "" {
		if _, err := time.Parse(time.RFC3339Nano, p.UpdatedAt); err != nil {
			return fmt.Errorf("invalid updated_at timestamp: %w", err)
		}
	}
	return nil
}

// ParsePolicy strictly decodes and validates policy.json bytes (max 8 KiB).
func ParsePolicy(data []byte) (LocalPolicy, error) {
	if len(data) == 0 {
		return LocalPolicy{}, errors.New("policy file is empty")
	}
	if len(data) > MaxPolicyBytes {
		return LocalPolicy{}, fmt.Errorf("policy file exceeds %d bytes", MaxPolicyBytes)
	}
	if !utf8.Valid(data) {
		return LocalPolicy{}, errors.New("policy file must be valid UTF-8")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var p LocalPolicy
	if err := dec.Decode(&p); err != nil {
		return LocalPolicy{}, fmt.Errorf("invalid policy JSON: %w", err)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return LocalPolicy{}, errors.New("policy JSON contains trailing data")
	}
	if err := p.Validate(); err != nil {
		return LocalPolicy{}, err
	}
	if p.Version == 0 {
		p.Version = PolicyVersion
	}
	return p, nil
}

// SanitizeText strips control characters, redacts credentials, and truncates safely.
func SanitizeText(raw string, maxBytes int) string {
	if raw == "" || maxBytes <= 0 {
		return ""
	}
	s := bearerRedactRe.ReplaceAllString(raw, "Bearer [REDACTED]")
	s = authRedactRe.ReplaceAllString(s, "Authorization: [REDACTED]")
	s = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return ' '
		}
		return r
	}, s)
	s = strings.TrimSpace(s)
	if len(s) > maxBytes {
		s = s[:maxBytes]
	}
	return s
}

// StateDirHash returns a stable short SHA-256 hex digest of dir for per-user mutex naming.
func StateDirHash(dir string) string {
	clean := filepath.Clean(dir)
	if runtime.GOOS == "windows" {
		clean = strings.ToLower(clean)
	}
	sum := sha256.Sum256([]byte(clean))
	return hex.EncodeToString(sum[:12])
}

func readBounded(path string, maxBytes int64) ([]byte, bool, error) {
	f, err := openReadShared(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, nil
		}
		return nil, true, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, true, err
	}
	if int64(len(data)) > maxBytes {
		return nil, true, fmt.Errorf("file exceeds %d bytes", maxBytes)
	}
	return data, true, nil
}

// WriteStatus atomically writes a bounded status.json snapshot.
func WriteStatus(dir string, snap StatusSnapshot) error {
	snap.SchemaVersion = SchemaVersion
	if snap.UpdatedAt == "" {
		snap.UpdatedAt = time.Now().UTC().Format(time.RFC3339Nano)
	}
	snap.LastErrorCode = SanitizeText(snap.LastErrorCode, 64)
	snap.LastError = SanitizeText(snap.LastError, MaxErrorBytes)
	if snap.ActiveJob != nil {
		job := *snap.ActiveJob
		job.JobID = SanitizeText(job.JobID, 64)
		job.AttemptID = SanitizeText(job.AttemptID, 64)
		job.CommandID = SanitizeText(job.CommandID, 64)
		job.CheckpointProgress = SanitizeText(job.CheckpointProgress, 64)
		snap.ActiveJob = &job
	}
	if len(snap.ActiveServices) > 32 {
		snap.ActiveServices = snap.ActiveServices[:32]
	}
	data, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	if len(data) > MaxStatusBytes {
		snap.ActiveServices = nil
		snap.LastError = SanitizeText(snap.LastError, 96)
		data, err = json.Marshal(snap)
		if err != nil || len(data) > MaxStatusBytes {
			return errors.New("status snapshot exceeds maximum size")
		}
	}
	return localstate.Write(filepath.Join(dir, StatusFile), data)
}

// ReadStatus reads status.json and evaluates live PID + freshness.
// Dead or stale Workers report OFFLINE unless the persistent stop marker is set.
func ReadStatus(dir string, now time.Time) (StatusView, error) {
	stopped := IsStopped(dir)
	paused := IsPaused(dir)
	view := StatusView{
		StatusSnapshot: StatusSnapshot{
			SchemaVersion:  SchemaVersion,
			Connectivity:   ConnDisconnected,
			AdmissionState: StateOffline,
		},
		Paused:     paused,
		StopMarker: stopped,
	}
	if stopped {
		view.AdmissionState = StateStoppedEmergency
	}
	data, exists, err := readBounded(filepath.Join(dir, StatusFile), MaxStatusBytes)
	if !exists {
		return view, nil
	}
	view.Exists = true
	if err != nil {
		view.LastErrorCode = "STATUS_UNREADABLE"
		view.LastError = SanitizeText(err.Error(), MaxErrorBytes)
		return view, err
	}
	var snap StatusSnapshot
	if jerr := json.Unmarshal(data, &snap); jerr != nil {
		view.LastErrorCode = "STATUS_CORRUPT"
		view.LastError = "status.json is unreadable or malformed"
		return view, jerr
	}
	view.StatusSnapshot = snap
	view.Paused = paused
	view.StopMarker = stopped

	updatedAt, perr := time.Parse(time.RFC3339Nano, snap.UpdatedAt)
	stale := perr != nil || now.Sub(updatedAt) > StatusStaleAfter
	alive := snap.WorkerPID > 0 && ProcessAlive(snap.WorkerPID)
	view.Stale = stale
	view.Live = alive && !stale
	if snap.AdmissionState == StatePolicyError {
		view.PolicyError = true
	}

	if !view.Live {
		if stopped || snap.AdmissionState == StateStoppedEmergency {
			view.AdmissionState = StateStoppedEmergency
			view.Connectivity = ConnDisconnected
		} else {
			view.AdmissionState = StateOffline
			view.Connectivity = ConnDisconnected
			if view.LastErrorCode == "" {
				view.LastErrorCode = "WORKER_OFFLINE"
			}
		}
		view.ActiveJob = nil
	} else if stopped {
		view.AdmissionState = StateStoppedEmergency
	}
	return view, nil
}

// WritePolicy validates and atomically writes policy.json.
func WritePolicy(dir string, p LocalPolicy) error {
	p.Version = PolicyVersion
	p.UpdatedAt = time.Now().UTC().Format(time.RFC3339Nano)
	if err := p.Validate(); err != nil {
		return err
	}
	data, err := json.MarshalIndent(p, "", "  ")
	if err != nil {
		return err
	}
	if len(data) > MaxPolicyBytes {
		return fmt.Errorf("policy exceeds %d bytes", MaxPolicyBytes)
	}
	return localstate.Write(filepath.Join(dir, PolicyFile), data)
}

// ReadPolicy reads and validates policy.json.
// When the file exists and is corrupt/oversized/invalid, (zero, true, err) is returned
// so callers can fail closed rather than silently loosening admission.
func ReadPolicy(dir string) (LocalPolicy, bool, error) {
	data, exists, err := readBounded(filepath.Join(dir, PolicyFile), MaxPolicyBytes)
	if !exists {
		return LocalPolicy{}, false, nil
	}
	if err != nil {
		return LocalPolicy{}, true, err
	}
	p, perr := ParsePolicy(data)
	if perr != nil {
		return LocalPolicy{}, true, perr
	}
	return p, true, nil
}

// ReadPolicyDigest returns the raw bytes and SHA-256 digest of policy.json if present.
func ReadPolicyDigest(dir string) ([]byte, [32]byte, bool, error) {
	data, exists, err := readBounded(filepath.Join(dir, PolicyFile), MaxPolicyBytes)
	if !exists {
		return nil, [32]byte{}, false, nil
	}
	if err != nil {
		return nil, [32]byte{}, true, err
	}
	return data, sha256.Sum256(data), true, nil
}

// SetPaused atomically writes the local admission pause marker.
func SetPaused(dir, reason string, checkpointRunning bool) error {
	m := PauseMarker{
		Reason:            SanitizeText(reason, MaxReasonBytes),
		RequestedAt:       time.Now().UTC().Format(time.RFC3339Nano),
		CheckpointRunning: checkpointRunning,
	}
	if m.Reason == "" {
		m.Reason = "LOCAL_OWNER_PAUSE"
	}
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	if len(data) > MaxPauseBytes {
		return errors.New("pause marker exceeds maximum size")
	}
	return localstate.Write(filepath.Join(dir, PauseFile), data)
}

// ClearPaused removes the local admission pause marker if present.
func ClearPaused(dir string) error {
	err := os.Remove(filepath.Join(dir, PauseFile))
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

// IsPaused reports whether a local pause marker file exists (fail-closed on any stat error other than ENOENT).
func IsPaused(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, PauseFile))
	return !os.IsNotExist(err)
}

// ReadPause reads the pause marker. Corrupt/unreadable existing pause files fail closed
// as paused with CheckpointRunning=true.
func ReadPause(dir string) (PauseMarker, bool, error) {
	data, exists, err := readBounded(filepath.Join(dir, PauseFile), MaxPauseBytes)
	if !exists {
		return PauseMarker{}, false, nil
	}
	if err != nil {
		return PauseMarker{Reason: "LOCAL_PAUSE_UNREADABLE", CheckpointRunning: true}, true, err
	}
	if len(bytes.TrimSpace(data)) == 0 {
		// Treat an empty marker (e.g., created manually) as paused with checkpointing enabled.
		return PauseMarker{Reason: "LOCAL_OWNER_PAUSE", CheckpointRunning: true}, true, nil
	}
	var m PauseMarker
	if jerr := json.Unmarshal(data, &m); jerr != nil {
		return PauseMarker{Reason: "LOCAL_PAUSE_CORRUPT", CheckpointRunning: true}, true, jerr
	}
	m.Reason = SanitizeText(m.Reason, MaxReasonBytes)
	if m.Reason == "" {
		m.Reason = "LOCAL_OWNER_PAUSE"
	}
	return m, true, nil
}

// IsStopped reports whether the persistent emergency stop marker exists.
func IsStopped(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, StopFile))
	return !os.IsNotExist(err)
}

// TriggerEmergencyStop writes the persistent stop marker first so a running Worker
// immediately halts its Job Object tree and services, then runs the optional local
// owned-service container sweep callback.
func TriggerEmergencyStop(ctx context.Context, dir string, sweep func(context.Context) ([]string, error)) ([]string, error) {
	if err := localstate.Write(filepath.Join(dir, StopFile), []byte("owner stop")); err != nil {
		return nil, err
	}
	if sweep == nil {
		return nil, nil
	}
	return sweep(ctx)
}

// ValidateExistingStateDir checks that dir is an absolute path outside any Git
// repository and does not traverse symlinks, without modifying directory ACLs.
func ValidateExistingStateDir(dir string) (string, error) {
	if dir == "" || !filepath.IsAbs(dir) {
		return "", errors.New("worker state directory must be an absolute path")
	}
	clean := filepath.Clean(dir)
	for p := clean; ; p = filepath.Dir(p) {
		if _, err := os.Stat(filepath.Join(p, ".git")); err == nil {
			return "", errors.New("worker state directory must be outside the repository")
		}
		if filepath.Dir(p) == p {
			break
		}
	}
	if info, err := os.Stat(clean); err == nil {
		if !info.IsDir() {
			return "", errors.New("worker state path is not a directory")
		}
		resolved, rerr := filepath.EvalSymlinks(clean)
		if rerr != nil || !samePath(clean, resolved) {
			return "", errors.New("worker state directory must not traverse links")
		}
	}
	return clean, nil
}
