package eval

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
)

const (
	// SideEffectsDisabled is the only permitted execution mode for deterministic replay.
	SideEffectsDisabled = "disabled"
	// MaxReportBytes caps every persisted or emitted evaluation report JSON to 128 KiB.
	MaxReportBytes = 128 << 10
)

var (
	// ErrSideEffectsNotDisabled is returned whenever a replay attempts to run
	// with any side_effects value other than "disabled".
	ErrSideEffectsNotDisabled = errors.New("replay side_effects must be \"disabled\"")
	// ErrInvalidPolicy is returned when a ReplayPolicy violates schema bounds.
	ErrInvalidPolicy = errors.New("invalid replay policy")
)

// ReplayPolicy defines optional candidate delegation, resource, routing,
// checkpoint-portability, and outcome rules evaluated deterministically
// against recorded traces. Field names and constraints match OpenAPI v1.9.0.
type ReplayPolicy struct {
	AllowedProjects              []string `json:"allowed_projects,omitempty"`
	PreapprovedProfiles          []string `json:"preapproved_profiles,omitempty"`
	RequestableProfiles          []string `json:"requestable_profiles,omitempty"`
	ProhibitedProfiles           []string `json:"prohibited_profiles,omitempty"`
	MaxCPUCores                  uint32   `json:"max_cpu_cores,omitempty"`
	MaxMemoryMiB                 uint32   `json:"max_memory_mib,omitempty"`
	MaxTimeoutSeconds            uint32   `json:"max_timeout_seconds,omitempty"`
	RequireMigratableCheckpoints bool     `json:"require_migratable_checkpoints,omitempty"`
	PreferTargetOS               string   `json:"prefer_target_os,omitempty"`
	PreferTargetArch             string   `json:"prefer_target_arch,omitempty"`
	ExpectTerminalState          string   `json:"expect_terminal_state,omitempty"`
}

// IsEmpty reports whether p sets no candidate policy rules.
func (p ReplayPolicy) IsEmpty() bool {
	return len(p.AllowedProjects) == 0 &&
		len(p.PreapprovedProfiles) == 0 &&
		len(p.RequestableProfiles) == 0 &&
		len(p.ProhibitedProfiles) == 0 &&
		p.MaxCPUCores == 0 &&
		p.MaxMemoryMiB == 0 &&
		p.MaxTimeoutSeconds == 0 &&
		!p.RequireMigratableCheckpoints &&
		p.PreferTargetOS == "" &&
		p.PreferTargetArch == "" &&
		p.ExpectTerminalState == ""
}

// Canonical returns a copy of p with slices sorted and deduplicated so
// serialized policy JSON and fingerprints are strictly deterministic.
func (p ReplayPolicy) Canonical() ReplayPolicy {
	out := p
	out.AllowedProjects = canonicalStringSlice(p.AllowedProjects)
	out.PreapprovedProfiles = canonicalStringSlice(p.PreapprovedProfiles)
	out.RequestableProfiles = canonicalStringSlice(p.RequestableProfiles)
	out.ProhibitedProfiles = canonicalStringSlice(p.ProhibitedProfiles)
	return out
}

func canonicalStringSlice(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	cp := make([]string, len(in))
	copy(cp, in)
	slices.Sort(cp)
	return slices.Compact(cp)
}

// ValidatePolicy validates p against the OpenAPI v1.9.0 ReplayPolicy schema.
func ValidatePolicy(p ReplayPolicy) error {
	if len(p.AllowedProjects) > 64 {
		return fmt.Errorf("%w: allowed_projects exceeds 64 entries", ErrInvalidPolicy)
	}
	for _, proj := range p.AllowedProjects {
		if !scheduler.ValidProjectAlias(proj) {
			return fmt.Errorf("%w: invalid project alias %q", ErrInvalidPolicy, proj)
		}
	}
	for name, list := range map[string][]string{
		"preapproved_profiles": p.PreapprovedProfiles,
		"requestable_profiles": p.RequestableProfiles,
		"prohibited_profiles":  p.ProhibitedProfiles,
	} {
		if len(list) > 16 {
			return fmt.Errorf("%w: %s exceeds 16 entries", ErrInvalidPolicy, name)
		}
		for _, prof := range list {
			if !scheduler.ValidBoundedASCII(prof, 64) {
				return fmt.Errorf("%w: invalid profile name in %s", ErrInvalidPolicy, name)
			}
		}
	}
	if p.MaxCPUCores > 64 {
		return fmt.Errorf("%w: max_cpu_cores out of range", ErrInvalidPolicy)
	}
	if p.MaxMemoryMiB > scheduler.MaxMemoryMiB {
		return fmt.Errorf("%w: max_memory_mib out of range", ErrInvalidPolicy)
	}
	if p.MaxTimeoutSeconds > 300 {
		return fmt.Errorf("%w: max_timeout_seconds out of range", ErrInvalidPolicy)
	}
	switch p.PreferTargetOS {
	case "", "ANY", "WINDOWS", "LINUX":
	default:
		return fmt.Errorf("%w: invalid prefer_target_os", ErrInvalidPolicy)
	}
	switch p.PreferTargetArch {
	case "", "ANY", "AMD64", "ARM64":
	default:
		return fmt.Errorf("%w: invalid prefer_target_arch", ErrInvalidPolicy)
	}
	switch p.ExpectTerminalState {
	case "", "QUEUED", "LEASED", "RUNNING", "CHECKPOINTING", "PAUSED", "SUCCEEDED", "FAILED", "LOST", "CANCELLED":
	default:
		return fmt.Errorf("%w: invalid expect_terminal_state", ErrInvalidPolicy)
	}
	return nil
}

// EvalCheckDiff records one deterministic check result comparing recorded
// trace state against candidate policy expectations.
type EvalCheckDiff struct {
	Check      string `json:"check"`
	Passed     bool   `json:"passed"`
	Recorded   string `json:"recorded"`
	Candidate  string `json:"candidate"`
	ReasonCode string `json:"reason_code"`
	Detail     string `json:"detail,omitempty"`
}

// EvalTraceSummary summarizes the immutable trace metadata inspected during replay.
type EvalTraceSummary struct {
	JobsEvaluated         int      `json:"jobs_evaluated"`
	AttemptsEvaluated     int      `json:"attempts_evaluated"`
	CheckpointsEvaluated  int      `json:"checkpoints_evaluated"`
	MigrationsObserved    int      `json:"migrations_observed"`
	AuditEventsEvaluated  int      `json:"audit_events_evaluated"`
	MigratedFromDeviceIDs []string `json:"migrated_from_device_ids,omitempty"`
	TotalRuntimeMS        int64    `json:"total_runtime_ms,omitempty"`
	TotalCheckpointMS     int64    `json:"total_checkpoint_ms,omitempty"`
}

// EvalReport is the redacted, bounded deterministic evaluation report matching
// OpenAPI v1.9.0 EvalReport.
type EvalReport struct {
	EvalID      string           `json:"eval_id"`
	Owner       string           `json:"owner"`
	Subject     string           `json:"subject"`
	SourceType  string           `json:"source_type"`
	SourceID    string           `json:"source_id"`
	TraceID     string           `json:"trace_id,omitempty"`
	SideEffects string           `json:"side_effects"`
	Redacted    bool             `json:"redacted"`
	TotalChecks int              `json:"total_checks"`
	Passed      int              `json:"passed"`
	Failed      int              `json:"failed"`
	PassRate    float64          `json:"pass_rate"`
	Policy      *ReplayPolicy    `json:"policy,omitempty"`
	Diffs       []EvalCheckDiff  `json:"diffs"`
	Summary     EvalTraceSummary `json:"summary"`
	CreatedAt   time.Time        `json:"created_at"`
	Replayed    *bool            `json:"replayed,omitempty"`
}

// EvalReportSummary is the list projection of a persisted replay evaluation
// matching OpenAPI v1.9.0 EvalReportSummary.
type EvalReportSummary struct {
	EvalID      string    `json:"eval_id"`
	Owner       string    `json:"owner"`
	Subject     string    `json:"subject"`
	SourceType  string    `json:"source_type"`
	SourceID    string    `json:"source_id"`
	TraceID     string    `json:"trace_id,omitempty"`
	SideEffects string    `json:"side_effects"`
	Redacted    bool      `json:"redacted"`
	TotalChecks int       `json:"total_checks"`
	Passed      int       `json:"passed"`
	Failed      int       `json:"failed"`
	PassRate    float64   `json:"pass_rate"`
	CreatedAt   time.Time `json:"created_at"`
}

// ReplayList matches OpenAPI v1.9.0 ReplayList.
type ReplayList struct {
	Replays []EvalReportSummary `json:"replays"`
}

// TraceBundle is the immutable, metadata-only input to the deterministic
// evaluation engine. It intentionally excludes raw stdout, stderr, snapshot
// contents, artifact payloads, and secret credentials.
type TraceBundle struct {
	EvalID      string            `json:"eval_id,omitempty"`
	Owner       string            `json:"owner"`
	Subject     string            `json:"subject"`
	SourceType  string            `json:"source_type"`
	SourceID    string            `json:"source_id"`
	TraceID     string            `json:"trace_id,omitempty"`
	CreatedAt   time.Time         `json:"created_at,omitempty"`
	Jobs        []TraceJob        `json:"jobs"`
	Approvals   []TraceApproval   `json:"approvals,omitempty"`
	AuditEvents []TraceAuditEvent `json:"audit_events,omitempty"`
}

type TraceJob struct {
	JobID               string            `json:"job_id"`
	Owner               string            `json:"owner,omitempty"`
	Subject             string            `json:"subject,omitempty"`
	CommandID           string            `json:"command_id"`
	State               string            `json:"state"`
	ProjectAlias        string            `json:"project_alias,omitempty"`
	ApprovalID          string            `json:"approval_id,omitempty"`
	SessionID           string            `json:"session_id,omitempty"`
	TraceID             string            `json:"trace_id,omitempty"`
	CPUCores            uint32            `json:"cpu_cores,omitempty"`
	MemoryMiB           uint32            `json:"memory_mib,omitempty"`
	TimeoutSeconds      uint32            `json:"timeout_seconds,omitempty"`
	RequiredOS          string            `json:"required_os,omitempty"`
	RequiredArch        string            `json:"required_arch,omitempty"`
	RequiresGPU         bool              `json:"requires_gpu,omitempty"`
	ProfileID           string            `json:"profile_id,omitempty"`
	ProfileTargetOS     string            `json:"profile_target_os,omitempty"`
	ProfileTargetArch   string            `json:"profile_target_arch,omitempty"`
	MigratableRequested bool              `json:"migratable_requested,omitempty"`
	MaxAttempts         uint32            `json:"max_attempts,omitempty"`
	AttemptsUsed        int               `json:"attempts_used,omitempty"`
	RuntimeMS           int64             `json:"runtime_ms,omitempty"`
	CheckpointMS        int64             `json:"checkpoint_ms,omitempty"`
	ProcessedRecords    int64             `json:"processed_records,omitempty"`
	TotalRecords        int64             `json:"total_records,omitempty"`
	FailureDetail       string            `json:"failure_detail,omitempty"`
	Attempts            []TraceAttempt    `json:"attempts,omitempty"`
	Checkpoints         []TraceCheckpoint `json:"checkpoints,omitempty"`
}

type TraceAttempt struct {
	AttemptID             string `json:"attempt_id"`
	WorkerID              string `json:"worker_id"`
	WorkerOS              string `json:"worker_os,omitempty"`
	WorkerArch            string `json:"worker_arch,omitempty"`
	State                 string `json:"state"`
	PauseReason           string `json:"pause_reason,omitempty"`
	DeclineReason         string `json:"decline_reason,omitempty"`
	ResumeCheckpointID    string `json:"resume_checkpoint_id,omitempty"`
	CommittedCheckpointID string `json:"committed_checkpoint_id,omitempty"`
	MigratedFromDeviceID  string `json:"migrated_from_device_id,omitempty"`
	StagingMS             int64  `json:"staging_ms,omitempty"`
	RuntimeMS             int64  `json:"runtime_ms,omitempty"`
	CheckpointMS          int64  `json:"checkpoint_ms,omitempty"`
}

type TraceCheckpoint struct {
	CheckpointID     string `json:"checkpoint_id"`
	JobID            string `json:"job_id,omitempty"`
	SourceAttemptID  string `json:"source_attempt_id,omitempty"`
	DeviceID         string `json:"device_id"`
	Generation       uint32 `json:"generation"`
	ProcessedRecords uint64 `json:"processed_records"`
	TotalRecords     uint64 `json:"total_records"`
	StorageMode      string `json:"storage_mode"`
	Portable         bool   `json:"portable"`
	SourceOS         string `json:"source_os,omitempty"`
	SourceArch       string `json:"source_arch,omitempty"`
	DurableBlobCount int    `json:"durable_blob_count,omitempty"`
	DurableBytes     int64  `json:"durable_bytes,omitempty"`
	PauseReason      string `json:"pause_reason,omitempty"`
}

type TraceApproval struct {
	ApprovalID       string `json:"approval_id"`
	RequesterSubject string `json:"requester_subject,omitempty"`
	ProjectAlias     string `json:"project_alias,omitempty"`
	ProfileID        string `json:"profile_id,omitempty"`
	State            string `json:"state"`
	CPUCores         uint32 `json:"cpu_cores,omitempty"`
	MemoryMiB        uint32 `json:"memory_mib,omitempty"`
	TimeoutSeconds   uint32 `json:"timeout_seconds,omitempty"`
	ConsumedJobID    string `json:"consumed_job_id,omitempty"`
	Reason           string `json:"reason,omitempty"`
	DecisionNote     string `json:"decision_note,omitempty"`
}

type TraceAuditEvent struct {
	ID           int64  `json:"id,omitempty"`
	ActorType    string `json:"actor_type,omitempty"`
	Subject      string `json:"subject,omitempty"`
	Action       string `json:"action"`
	ResourceID   string `json:"resource_id,omitempty"`
	Outcome      string `json:"outcome"`
	Detail       string `json:"detail,omitempty"`
	ProjectAlias string `json:"project_alias,omitempty"`
	TraceID      string `json:"trace_id,omitempty"`
}

// EvalFixture is the on-disk schema for offline regression fixtures under
// tests/eval/fixtures/*.json.
type EvalFixture struct {
	Name                string       `json:"name"`
	Description         string       `json:"description,omitempty"`
	SideEffects         string       `json:"side_effects"`
	Policy              ReplayPolicy `json:"policy,omitempty"`
	ExpectAllPassed     *bool        `json:"expect_all_passed,omitempty"`
	ExpectFailedChecks  []string     `json:"expect_failed_checks,omitempty"`
	ForbiddenSubstrings []string     `json:"forbidden_substrings,omitempty"`
	Bundle              TraceBundle  `json:"bundle"`
}

// SuiteCaseResult reports the offline evaluation outcome of one fixture file.
type SuiteCaseResult struct {
	Name   string     `json:"name"`
	File   string     `json:"file"`
	Passed bool       `json:"passed"`
	Error  string     `json:"error,omitempty"`
	Report EvalReport `json:"report"`
}

// SuiteReport aggregates results across a directory of offline eval fixtures.
type SuiteReport struct {
	FixturesDir string            `json:"fixtures_dir"`
	SideEffects string            `json:"side_effects"`
	Redacted    bool              `json:"redacted"`
	TotalCases  int               `json:"total_cases"`
	PassedCases int               `json:"passed_cases"`
	FailedCases int               `json:"failed_cases"`
	PassRate    float64           `json:"pass_rate"`
	AllPassed   bool              `json:"all_passed"`
	Cases       []SuiteCaseResult `json:"cases"`
}
