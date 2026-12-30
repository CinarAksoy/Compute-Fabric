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
	StateStoppingEmergency = "STOPPING_EMERGENCY"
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
	policyFieldRe  = regexp.MustCompile(`^[a-z_.]{1,64}$`)
	// Absolute Windows drive, UNC, and multi-segment Unix paths, which can
	// carry the owner's user name or typed file names.
	drivePathRe = regexp.MustCompile(`(?i)\b[a-z]:[\\/][^\s"'<>|]*`)
	uncPathRe   = regexp.MustCompile(`\\\\[^\s"'<>|]+`)
	unixPathRe  = regexp.MustCompile(`(^|[\s"'(=])/[^\s"'<>|/]+/[^\s"'<>|]*`)
	utf8BOM     = []byte{0xEF, 0xBB, 0xBF}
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
	SupervisionMode string            `json:"supervision_mode,omitempty"`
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
	Exists     bool `json:"exists"`
	Live       bool `json:"live"`
	Stale      bool `json:"stale"`
	Paused     bool `json:"paused"`
	StopMarker bool `json:"stop_marker"`
	// StopConfirmed is true only when an emergency stop has finished: the
	// Worker process is gone, or it wrote its final STOPPED_EMERGENCY
	// snapshot with no active job. AdmissionState is STOPPED_EMERGENCY
	// exactly when StopConfirmed is true.
	StopConfirmed bool `json:"stop_confirmed"`
	PolicyError   bool `json:"policy_error,omitempty"`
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
// Every field is an override: an omitted idle_only, idle_threshold_seconds, or
// cooldown_seconds keeps the Worker's startup value (FABRIC_IDLE_ONLY,
// FABRIC_IDLE_THRESHOLD, default cooldown), so writing one field never
// silently changes another.
type LocalPolicy struct {
	Version              int               `json:"version"`
	IdleOnly             *bool             `json:"idle_only,omitempty"`
	IdleThresholdSeconds *int              `json:"idle_threshold_seconds,omitempty"`
	CooldownSeconds      *int              `json:"cooldown_seconds,omitempty"`
	QuietHours           []QuietHourWindow `json:"quiet_hours,omitempty"`
	BlockedExecutables   []string          `json:"blocked_executables,omitempty"`
	UpdatedAt            string            `json:"updated_at,omitempty"`
}

// DefaultLocalPolicy builds a fully specified LocalPolicy with bounded defaults.
func DefaultLocalPolicy(idleOnly bool, thresholdSec, cooldownSec int) LocalPolicy {
	if thresholdSec < MinThresholdSec || thresholdSec > MaxThresholdSec {
		thresholdSec = DefaultThresholdSec
	}
	if cooldownSec < MinCooldownSec || cooldownSec > MaxCooldownSec {
		cooldownSec = DefaultCooldownSec
	}
	return LocalPolicy{
		Version:              PolicyVersion,
		IdleOnly:             &idleOnly,
		IdleThresholdSeconds: &thresholdSec,
		CooldownSeconds:      &cooldownSec,
	}
}

// Resolve fills every override p leaves unset from base, which is normally
// the Worker's startup policy.
func (p LocalPolicy) Resolve(base LocalPolicy) LocalPolicy {
	if p.IdleOnly == nil && base.IdleOnly != nil {
		v := *base.IdleOnly
		p.IdleOnly = &v
	}
	if p.IdleThresholdSeconds == nil && base.IdleThresholdSeconds != nil {
		v := *base.IdleThresholdSeconds
		p.IdleThresholdSeconds = &v
	}
	if p.CooldownSeconds == nil && base.CooldownSeconds != nil {
		v := *base.CooldownSeconds
		p.CooldownSeconds = &v
	}
	return p
}

// EffectiveIdleOnly reports whether idle-only admission is set; unset means false.
func (p LocalPolicy) EffectiveIdleOnly() bool {
	return p.IdleOnly != nil && *p.IdleOnly
}

// EffectiveThresholdSeconds returns the configured threshold or DefaultThresholdSec when omitted.
func (p LocalPolicy) EffectiveThresholdSeconds() int {
	if p.IdleThresholdSeconds == nil {
		return DefaultThresholdSec
	}
	return *p.IdleThresholdSeconds
}

// EffectiveCooldownSeconds returns the configured cooldown or DefaultCooldownSec when omitted.
func (p LocalPolicy) EffectiveCooldownSeconds() int {
	if p.CooldownSeconds == nil {
		return DefaultCooldownSec
	}
	return *p.CooldownSeconds
}

// Summary returns a non-sensitive summary suitable for status.json (no executable names).
// Call it on a resolved policy so unset overrides report the Worker's startup values.
func (p LocalPolicy) Summary(source string) PolicySummary {
	return PolicySummary{
		IdleOnly:                p.EffectiveIdleOnly(),
		IdleThresholdSeconds:    p.EffectiveThresholdSeconds(),
		CooldownSeconds:         p.EffectiveCooldownSeconds(),
		QuietHoursCount:         len(p.QuietHours),
		BlockedExecutablesCount: len(p.BlockedExecutables),
		Source:                  source,
	}
}

// NormalizeExecutableName trims whitespace, rejects paths/wildcards, lowercases,
// and validates against the strict lowercase .exe basename allowlist. Errors
// never echo the input, which may be a path or a private application name.
func NormalizeExecutableName(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" || strings.ContainsAny(s, `/\:*?"<>|`) {
		return "", errors.New("invalid executable basename: must be a filename ending in .exe without paths or wildcards")
	}
	s = strings.ToLower(s)
	if !exeBasenameRe.MatchString(s) {
		return "", fmt.Errorf("invalid executable basename: must match %s", exeBasenameRe.String())
	}
	return s, nil
}

// Validate checks every field and bound of LocalPolicy strictly. Errors name
// the field and index only, never the offending value, because they reach
// status.json, the tray, and the Dashboard.
func (p LocalPolicy) Validate() error {
	if p.Version != 0 && p.Version != PolicyVersion {
		return fmt.Errorf("unsupported policy version %d (expected %d)", p.Version, PolicyVersion)
	}
	if p.IdleThresholdSeconds != nil && (*p.IdleThresholdSeconds < MinThresholdSec || *p.IdleThresholdSeconds > MaxThresholdSec) {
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
			return fmt.Errorf("blocked_executables[%d]: must be a lowercase .exe basename without path separators", i)
		}
		if _, dup := seen[exe]; dup {
			return fmt.Errorf("blocked_executables[%d]: duplicates an earlier entry", i)
		}
		seen[exe] = struct{}{}
	}
	if p.UpdatedAt != "" {
		if _, err := time.Parse(time.RFC3339Nano, p.UpdatedAt); err != nil {
			return errors.New("updated_at must be an RFC 3339 timestamp")
		}
	}
	return nil
}

// stripBOM drops a leading UTF-8 byte order mark, which Notepad may add.
func stripBOM(data []byte) []byte {
	return bytes.TrimPrefix(data, utf8BOM)
}

// policyDecodeError maps a JSON decoding failure to a fixed message that never
// echoes policy content, such as an executable name typed as an unknown key.
func policyDecodeError(err error) error {
	var syntaxErr *json.SyntaxError
	var typeErr *json.UnmarshalTypeError
	switch {
	case errors.As(err, &syntaxErr):
		return fmt.Errorf("invalid policy JSON syntax near byte %d", syntaxErr.Offset)
	case errors.As(err, &typeErr):
		if policyFieldRe.MatchString(typeErr.Field) {
			return fmt.Errorf("invalid policy JSON: field %s has the wrong type", typeErr.Field)
		}
		return errors.New("invalid policy JSON: a field has the wrong type")
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return errors.New("invalid policy JSON: unexpected end of input")
	case strings.HasPrefix(err.Error(), "json: unknown field "):
		return errors.New("invalid policy JSON: unknown field (allowed: version, idle_only, idle_threshold_seconds, cooldown_seconds, quiet_hours, blocked_executables, updated_at)")
	default:
		return errors.New("invalid policy JSON")
	}
}

// ParsePolicy strictly decodes and validates policy.json bytes (max 8 KiB).
func ParsePolicy(data []byte) (LocalPolicy, error) {
	data = stripBOM(data)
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
		return LocalPolicy{}, policyDecodeError(err)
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

// SanitizeError is SanitizeText for error text shown in status.json, the tray,
// the CLI, or the Dashboard: it also replaces filesystem paths with [path].
func SanitizeError(raw string) string {
	s := drivePathRe.ReplaceAllString(raw, "[path]")
	s = uncPathRe.ReplaceAllString(s, "[path]")
	s = unixPathRe.ReplaceAllString(s, "${1}[path]")
	return SanitizeText(s, MaxErrorBytes)
}

// fileError reports a local file failure by base name only, so the state
// directory path (which contains the owner's user name) never reaches a UI.
// The underlying error stays wrapped for errors.Is.
func fileError(path string, err error) error {
	var pathErr *os.PathError
	if errors.As(err, &pathErr) {
		return fmt.Errorf("%s %s: %w", pathErr.Op, filepath.Base(path), pathErr.Err)
	}
	return fmt.Errorf("%s: %w", filepath.Base(path), err)
}

// StateDirHash returns a stable short SHA-256 hex digest of dir for per-session mutex naming.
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
		return nil, true, fileError(path, err)
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, true, fileError(path, err)
	}
	if int64(len(data)) > maxBytes {
		return nil, true, fmt.Errorf("%s exceeds %d bytes", filepath.Base(path), maxBytes)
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
	snap.LastError = SanitizeError(snap.LastError)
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
// Dead or stale Workers report OFFLINE. An emergency stop reports
// STOPPING_EMERGENCY while the Worker process is still running, and
// STOPPED_EMERGENCY (StopConfirmed) once the process is gone or the Worker
// wrote its final STOPPED_EMERGENCY snapshot with no active job. A stale
// snapshot from a live PID never confirms a stop: the Worker may be hung with
// a job still running.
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
	data, exists, err := readBounded(filepath.Join(dir, StatusFile), MaxStatusBytes)
	if !exists {
		// No Worker has published status here, so none is known to be running.
		if stopped {
			view.AdmissionState = StateStoppedEmergency
			view.StopConfirmed = true
		}
		return view, nil
	}
	view.Exists = true
	if err != nil {
		view.LastErrorCode = "STATUS_UNREADABLE"
		view.LastError = SanitizeError(err.Error())
		if stopped {
			view.AdmissionState = StateStoppingEmergency
		}
		return view, err
	}
	var snap StatusSnapshot
	if jerr := json.Unmarshal(stripBOM(data), &snap); jerr != nil {
		view.LastErrorCode = "STATUS_CORRUPT"
		view.LastError = "status.json is unreadable or malformed"
		if stopped {
			view.AdmissionState = StateStoppingEmergency
		}
		return view, jerr
	}
	snap.LastError = SanitizeError(snap.LastError)
	view.StatusSnapshot = snap
	view.Paused = paused
	view.StopMarker = stopped

	updatedAt, perr := time.Parse(time.RFC3339Nano, snap.UpdatedAt)
	// A timestamp far in the future would otherwise never go stale.
	stale := perr != nil || now.Sub(updatedAt) > StatusStaleAfter || updatedAt.Sub(now) > StatusStaleAfter
	alive := snap.WorkerPID > 0 && ProcessAlive(snap.WorkerPID)
	view.Stale = stale
	view.Live = alive && !stale
	if snap.AdmissionState == StatePolicyError {
		view.PolicyError = true
	}

	// The Worker writes STOPPED_EMERGENCY only in its final snapshot, after its
	// jobs and managed services have halted.
	workerConfirmedStop := snap.AdmissionState == StateStoppedEmergency && snap.ActiveJob == nil
	stopRequested := stopped || snap.AdmissionState == StateStoppingEmergency || snap.AdmissionState == StateStoppedEmergency
	switch {
	case stopRequested && (workerConfirmedStop || !alive):
		view.AdmissionState = StateStoppedEmergency
	case stopRequested:
		view.AdmissionState = StateStoppingEmergency
	case !view.Live:
		view.AdmissionState = StateOffline
		if view.LastErrorCode == "" {
			view.LastErrorCode = "WORKER_OFFLINE"
		}
	}
	if !view.Live {
		view.Connectivity = ConnDisconnected
		view.ActiveJob = nil
	}
	view.StopConfirmed = view.AdmissionState == StateStoppedEmergency
	return view, nil
}

// WaitStopConfirmed polls ReadStatus until an emergency stop is confirmed,
// timeout elapses, or ctx ends. It returns the last view read.
func WaitStopConfirmed(ctx context.Context, dir string, timeout time.Duration) (StatusView, bool) {
	deadline := time.Now().Add(timeout)
	for {
		view, _ := ReadStatus(dir, time.Now().UTC())
		if view.StopConfirmed || !time.Now().Before(deadline) {
			return view, view.StopConfirmed
		}
		select {
		case <-ctx.Done():
			return view, false
		case <-time.After(100 * time.Millisecond):
		}
	}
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

// LoadOrSeedPolicy returns policy.json for a read-modify-write update, or an
// empty override set when the file does not exist, so the caller writes only
// the fields the owner changed and every other field keeps the Worker's
// startup value. An existing invalid file is an error: quick edits never
// overwrite a policy the owner must repair.
func LoadOrSeedPolicy(dir string) (LocalPolicy, error) {
	p, exists, err := ReadPolicy(dir)
	if err != nil {
		return LocalPolicy{}, err
	}
	if !exists {
		return LocalPolicy{Version: PolicyVersion}, nil
	}
	return p, nil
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
	data = stripBOM(data)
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
