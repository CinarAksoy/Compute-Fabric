package mcpserver

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"regexp"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/gotest"
)

const SchemaVersion = 1

var opIDPattern = regexp.MustCompile(`^[A-Za-z0-9._~-]{1,96}$`)

// decodeStrict validates that raw is a single JSON object with no duplicate keys,
// no unknown fields, and no trailing tokens.
func decodeStrict(raw json.RawMessage, dst any) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		trimmed = []byte("{}")
	}
	// Pass 1: recursive token check to reject duplicate object keys and deep nesting.
	d1 := json.NewDecoder(bytes.NewReader(trimmed))
	d1.UseNumber()
	v, err := parseStrictValue(d1, 0)
	if err != nil {
		return err
	}
	if _, ok := v.(map[string]any); !ok {
		return errors.New("arguments must be a JSON object")
	}
	if _, endErr := d1.Token(); endErr != io.EOF {
		return errors.New("trailing data in arguments")
	}
	// Pass 2: typed struct decode with DisallowUnknownFields.
	d2 := json.NewDecoder(bytes.NewReader(trimmed))
	d2.DisallowUnknownFields()
	if err := d2.Decode(dst); err != nil {
		return err
	}
	if _, endErr := d2.Token(); endErr != io.EOF {
		return errors.New("trailing data in arguments")
	}
	return nil
}

func parseStrictValue(d *json.Decoder, depth int) (any, error) {
	if depth > 16 {
		return nil, errors.New("JSON nesting depth exceeded")
	}
	tok, err := d.Token()
	if err != nil {
		return nil, err
	}
	switch tok {
	case json.Delim('{'):
		m := map[string]any{}
		for d.More() {
			kTok, err := d.Token()
			if err != nil {
				return nil, err
			}
			k, ok := kTok.(string)
			if !ok {
				return nil, errors.New("invalid object key")
			}
			if _, dup := m[k]; dup {
				return nil, errors.New("duplicate JSON key: " + k)
			}
			val, err := parseStrictValue(d, depth+1)
			if err != nil {
				return nil, err
			}
			m[k] = val
		}
		end, err := d.Token()
		if err != nil || end != json.Delim('}') {
			return nil, errors.New("unterminated JSON object")
		}
		return m, nil
	case json.Delim('['):
		var a []any
		for d.More() {
			val, err := parseStrictValue(d, depth+1)
			if err != nil {
				return nil, err
			}
			a = append(a, val)
		}
		end, err := d.Token()
		if err != nil || end != json.Delim(']') {
			return nil, errors.New("unterminated JSON array")
		}
		return a, nil
	default:
		return tok, nil
	}
}

// --- Error Envelope ---

type ErrorDetail struct {
	Code                string                     `json:"code"`
	Message             string                     `json:"message"`
	Retryable           bool                       `json:"retryable"`
	RetryAfterSeconds   int                        `json:"retry_after_seconds,omitempty"`
	Guidance            string                     `json:"guidance"`
	ControllerRequestID string                     `json:"controller_request_id,omitempty"`
	ApprovalDescriptor  *client.ApprovalDescriptor `json:"approval_descriptor,omitempty"`
}

type ErrorResponse struct {
	SchemaVersion int         `json:"schema_version"`
	CorrelationID string      `json:"correlation_id"`
	Error         ErrorDetail `json:"error"`
}

// --- 1. fabric_discover_profiles ---

type DiscoverProfilesInput struct {
	ProfileID                string `json:"profile_id,omitempty"`
	TargetOS                 string `json:"target_os,omitempty"`
	TargetArch               string `json:"target_arch,omitempty"`
	IncludeInactive          bool   `json:"include_inactive,omitempty"`
	ProjectAlias             string `json:"project_alias,omitempty"`
	WorkloadKind             string `json:"workload_kind,omitempty"`
	RequiredOS               string `json:"required_os,omitempty"`
	RequiredArch             string `json:"required_arch,omitempty"`
	LocalOS                  string `json:"local_os,omitempty"`
	LocalArch                string `json:"local_arch,omitempty"`
	LocalGoAvailable         *bool  `json:"local_go_available,omitempty"`
	LocalLinuxContainers     *bool  `json:"local_linux_containers,omitempty"`
	ExplicitLocalOnly        bool   `json:"explicit_local_only,omitempty"`
	RequiresNetwork          bool   `json:"requires_network,omitempty"`
	RequiresExternalServices bool   `json:"requires_external_services,omitempty"`
	CPUCores                 uint32 `json:"cpu_cores,omitempty"`
	MemoryMiB                uint32 `json:"memory_mib,omitempty"`
	TimeoutSeconds           uint32 `json:"timeout_seconds,omitempty"`
}

// ProjectPolicySummary exposes safe owner-managed aliases and preferences without
// ever disclosing local filesystem paths, credentials, or excluded patterns.
type ProjectPolicySummary struct {
	Alias         string `json:"alias"`
	Preference    string `json:"preference"`
	Disabled      bool   `json:"disabled,omitempty"`
	RemoteAllowed bool   `json:"remote_allowed"`
}

type MeasuredTimingSummary struct {
	SampleCount    int   `json:"sample_count"`
	AvgDiscoveryMS int64 `json:"avg_discovery_ms,omitempty"`
	AvgSnapshotMS  int64 `json:"avg_snapshot_ms,omitempty"`
	AvgTransferMS  int64 `json:"avg_transfer_ms,omitempty"`
	AvgQueueMS     int64 `json:"avg_queue_ms,omitempty"`
	AvgRuntimeMS   int64 `json:"avg_runtime_ms,omitempty"`
	AvgRetrievalMS int64 `json:"avg_retrieval_ms,omitempty"`
}

type RecommendedTarget struct {
	DeviceID           string `json:"device_id"`
	DisplayName        string `json:"display_name,omitempty"`
	Status             string `json:"status"`
	Availability       string `json:"availability"`
	Fresh              bool   `json:"fresh"`
	ProfileID          string `json:"profile_id"`
	ProfileVersion     uint32 `json:"profile_version"`
	ProfileRevision    string `json:"profile_revision"`
	TargetOS           string `json:"target_os"`
	TargetArch         string `json:"target_arch"`
	EffectiveMaxCPU    uint32 `json:"effective_max_cpu_cores"`
	EffectiveMaxMemMiB uint32 `json:"effective_max_memory_mib"`
	EffectiveMaxSec    uint32 `json:"effective_max_timeout_seconds"`
}

type RouteRecommendation struct {
	Route               string                 `json:"route"`
	ReasonCode          string                 `json:"reason_code"`
	Reason              string                 `json:"reason"`
	PolicyAssisted      bool                   `json:"policy_assisted,omitempty"`
	LocalCapacityStatus string                 `json:"local_capacity_status"`
	SuggestedNextAction string                 `json:"suggested_next_action"`
	MatchingTarget      *RecommendedTarget     `json:"matching_target,omitempty"`
	MeasuredHistory     *MeasuredTimingSummary `json:"measured_history,omitempty"`
}

type DiscoveredProfileTarget struct {
	DeviceID           string `json:"device_id"`
	DisplayName        string `json:"display_name"`
	Status             string `json:"status"`
	RegistrationStatus string `json:"registration_status"`
	Availability       string `json:"availability"`
	Fresh              bool   `json:"fresh"`
	SlotReserved       bool   `json:"slot_reserved"`
	HostOS             string `json:"host_os,omitempty"`
	HostArch           string `json:"host_arch,omitempty"`
	ContainerRuntime   string `json:"container_runtime,omitempty"`
	ProfileID          string `json:"profile_id,omitempty"`
	ProfileVersion     uint32 `json:"profile_version,omitempty"`
	ProfileRevision    string `json:"profile_revision,omitempty"`
	TargetOS           string `json:"target_os,omitempty"`
	TargetArch         string `json:"target_arch,omitempty"`
	ImageDigest        string `json:"image_digest,omitempty"`
	EffectiveMaxCPU    uint32 `json:"effective_max_cpu_cores,omitempty"`
	EffectiveMaxMemMiB uint32 `json:"effective_max_memory_mib,omitempty"`
	EffectiveMaxSec    uint32 `json:"effective_max_timeout_seconds,omitempty"`
	Reason             string `json:"reason,omitempty"`
}

type DiscoverProfilesOutput struct {
	SchemaVersion     int                       `json:"schema_version"`
	CorrelationID     string                    `json:"correlation_id"`
	PermittedProjects []string                  `json:"permitted_projects"`
	Projects          []ProjectPolicySummary    `json:"projects,omitempty"`
	EligibleCount     int                       `json:"eligible_count"`
	DiscoveryMS       int64                     `json:"discovery_ms,omitempty"`
	Recommendation    *RouteRecommendation      `json:"recommendation,omitempty"`
	Targets           []DiscoveredProfileTarget `json:"targets"`
}

// --- 2. fabric_prepare_snapshot ---

type PrepareSnapshotInput struct {
	ProjectAlias  string   `json:"project_alias"`
	OperationID   string   `json:"operation_id,omitempty"`
	SelectedPaths []string `json:"selected_paths,omitempty"`
}

type PrepareSnapshotOutput struct {
	SchemaVersion   int                   `json:"schema_version"`
	CorrelationID   string                `json:"correlation_id"`
	OperationID     string                `json:"operation_id"`
	ProjectAlias    string                `json:"project_alias"`
	SnapshotID      string                `json:"snapshot_id"`
	ManifestDigest  string                `json:"manifest_digest"`
	FileCount       int                   `json:"file_count"`
	TotalBytes      int64                 `json:"total_bytes"`
	ReusedBlobs     int                   `json:"reused_blobs"`
	ReusedBytes     int64                 `json:"reused_bytes"`
	ExcludedCount   int                   `json:"excluded_count"`
	ExcludedReasons map[string]int        `json:"excluded_reasons,omitempty"`
	ExcludedSample  []ExcludedSummaryItem `json:"excluded_sample,omitempty"`
	SnapshotMS      int64                 `json:"snapshot_ms,omitempty"`
	TransferMS      int64                 `json:"transfer_ms,omitempty"`
	Replayed        bool                  `json:"replayed"`
}

// --- 3. fabric_submit_tests ---

type SubmitTestsInput struct {
	ProjectAlias    string `json:"project_alias"`
	OperationID     string `json:"operation_id"`
	SnapshotID      string `json:"snapshot_id"`
	ManifestDigest  string `json:"manifest_digest"`
	ProfileID       string `json:"profile_id"`
	ProfileVersion  uint32 `json:"profile_version"`
	ProfileRevision string `json:"profile_revision"`
	TargetOS        string `json:"target_os"`
	TargetArch      string `json:"target_arch"`
	CPUCores        uint32 `json:"cpu_cores,omitempty"`
	MemoryMiB       uint32 `json:"memory_mib,omitempty"`
	TimeoutSeconds  uint32 `json:"timeout_seconds,omitempty"`
	ApprovalID      string `json:"approval_id,omitempty"`
}

type SubmitTestsOutput struct {
	SchemaVersion        int    `json:"schema_version"`
	CorrelationID        string `json:"correlation_id"`
	OperationID          string `json:"operation_id"`
	SubmissionKey        string `json:"submission_key"`
	ProjectAlias         string `json:"project_alias"`
	JobID                string `json:"job_id"`
	Replayed             bool   `json:"replayed"`
	ApprovalID           string `json:"approval_id,omitempty"`
	SuggestedPollDelayMS int    `json:"suggested_poll_delay_ms"`
}

// --- 4. fabric_get_job ---

type GetJobInput struct {
	JobID string `json:"job_id"`
}

type JobArtifactRef struct {
	ArtifactID string `json:"artifact_id"`
	Name       string `json:"name"`
	MediaType  string `json:"media_type"`
	Size       int64  `json:"size"`
	SHA256     string `json:"sha256"`
}

type GetJobAttemptSummary struct {
	AttemptID       string `json:"attempt_id"`
	WorkerID        string `json:"worker_id"`
	State           string `json:"state"`
	ProfileRevision string `json:"profile_revision,omitempty"`
	ImageDigest     string `json:"image_digest,omitempty"`
	DeclineReason   string `json:"decline_reason,omitempty"`
	Outcome         string `json:"outcome,omitempty"`
	ExitCode        *int32 `json:"exit_code,omitempty"`
	LocalStopReason string `json:"local_stop_reason,omitempty"`
	FailureDetail   string `json:"failure_detail,omitempty"`
}

type GetJobOutput struct {
	SchemaVersion         int                      `json:"schema_version"`
	CorrelationID         string                   `json:"correlation_id"`
	JobID                 string                   `json:"job_id"`
	State                 string                   `json:"state"`
	Terminal              bool                     `json:"terminal"`
	ProjectAlias          string                   `json:"project_alias,omitempty"`
	ApprovalID            string                   `json:"approval_id,omitempty"`
	ExecutionAttemptsUsed int                      `json:"execution_attempts_used"`
	CancelPending         bool                     `json:"cancel_pending,omitempty"`
	CancellationOutcome   string                   `json:"cancellation_outcome,omitempty"`
	FailureDetail         string                   `json:"failure_detail,omitempty"`
	SchedulingStatus      *client.SchedulingStatus `json:"scheduling_status,omitempty"`
	SuggestedPollDelayMS  int                      `json:"suggested_poll_delay_ms"`
	LatestAttempt         *GetJobAttemptSummary    `json:"latest_attempt,omitempty"`
	CompactSummary        string                   `json:"compact_summary,omitempty"`
	Artifacts             []JobArtifactRef         `json:"artifacts"`
	UntrustedData         bool                     `json:"untrusted_data"`
	UntrustedOutputNotice string                   `json:"untrusted_output_notice"`
}

// --- 5. fabric_get_test_report ---

type GetTestReportInput struct {
	JobID          string `json:"job_id"`
	AttemptID      string `json:"attempt_id,omitempty"`
	FailureOffset  int    `json:"failure_offset,omitempty"`
	FailureLimit   int    `json:"failure_limit,omitempty"`
	MaxOutputChars int    `json:"max_output_chars,omitempty"`
}

type GetTestReportOutput struct {
	SchemaVersion         int                   `json:"schema_version"`
	CorrelationID         string                `json:"correlation_id"`
	JobID                 string                `json:"job_id"`
	AttemptID             string                `json:"attempt_id"`
	ArtifactID            string                `json:"artifact_id"`
	Metadata              gotest.Metadata       `json:"metadata"`
	Process               gotest.ProcessStatus  `json:"process"`
	Classification        string                `json:"classification"`
	ActionableSummary     string                `json:"actionable_summary"`
	Evidence              gotest.EvidenceStatus `json:"evidence"`
	Summary               gotest.Summary        `json:"summary"`
	TotalFailures         int                   `json:"total_failures"`
	FailureOffset         int                   `json:"failure_offset"`
	NextFailureOffset     *int                  `json:"next_failure_offset,omitempty"`
	Failures              []gotest.Failure      `json:"failures"`
	ResponseTruncated     bool                  `json:"response_truncated,omitempty"`
	RetrievalMS           int64                 `json:"retrieval_ms,omitempty"`
	LogSource             string                `json:"log_source"`
	UntrustedData         bool                  `json:"untrusted_data"`
	UntrustedOutputNotice string                `json:"untrusted_output_notice"`
}

// --- 6. fabric_read_artifact_slice ---

type ReadArtifactSliceInput struct {
	JobID        string `json:"job_id"`
	AttemptID    string `json:"attempt_id,omitempty"`
	ArtifactID   string `json:"artifact_id,omitempty"`
	ArtifactName string `json:"artifact_name,omitempty"`
	Offset       int64  `json:"offset,omitempty"`
	Length       int    `json:"length,omitempty"`
}

type ReadArtifactSliceOutput struct {
	SchemaVersion         int    `json:"schema_version"`
	CorrelationID         string `json:"correlation_id"`
	JobID                 string `json:"job_id"`
	AttemptID             string `json:"attempt_id"`
	ArtifactID            string `json:"artifact_id"`
	Name                  string `json:"name"`
	MediaType             string `json:"media_type"`
	Offset                int64  `json:"offset"`
	Length                int    `json:"length"`
	TotalSize             int64  `json:"total_size"`
	HasMore               bool   `json:"has_more"`
	NextOffset            int64  `json:"next_offset"`
	Content               string `json:"content"`
	LogSource             string `json:"log_source"`
	UntrustedData         bool   `json:"untrusted_data"`
	UntrustedOutputNotice string `json:"untrusted_output_notice"`
}

// --- 7. fabric_cancel_job ---

type CancelJobInput struct {
	JobID       string `json:"job_id"`
	OperationID string `json:"operation_id"`
	Reason      string `json:"reason,omitempty"`
}

type CancelJobOutput struct {
	SchemaVersion       int    `json:"schema_version"`
	CorrelationID       string `json:"correlation_id"`
	OperationID         string `json:"operation_id"`
	JobID               string `json:"job_id"`
	State               string `json:"state"`
	Disposition         string `json:"disposition"`
	CancelPending       bool   `json:"cancel_pending"`
	CancellationOutcome string `json:"cancellation_outcome,omitempty"`
	Replayed            bool   `json:"replayed"`
}

// --- 8. fabric_request_approval ---

type RequestApprovalInput struct {
	OperationID      string `json:"operation_id"`
	ProjectAlias     string `json:"project_alias"`
	SnapshotID       string `json:"snapshot_id"`
	ManifestDigest   string `json:"manifest_digest"`
	ProfileID        string `json:"profile_id"`
	ProfileVersion   uint32 `json:"profile_version"`
	ProfileRevision  string `json:"profile_revision"`
	TargetOS         string `json:"target_os"`
	TargetArch       string `json:"target_arch"`
	CPUCores         uint32 `json:"cpu_cores"`
	MemoryMiB        uint32 `json:"memory_mib"`
	TimeoutSeconds   uint32 `json:"timeout_seconds"`
	SubmissionKey    string `json:"submission_key"`
	Reason           string `json:"reason,omitempty"`
	ExpiresInSeconds uint32 `json:"expires_in_seconds,omitempty"`
}

type ProposedActionSummary struct {
	Operation       string                 `json:"operation"`
	ProjectAlias    string                 `json:"project_alias"`
	SnapshotID      string                 `json:"snapshot_id"`
	ManifestDigest  string                 `json:"manifest_digest"`
	ProfileID       string                 `json:"profile_id"`
	ProfileVersion  uint32                 `json:"profile_version"`
	ProfileRevision string                 `json:"profile_revision"`
	TargetOS        string                 `json:"target_os"`
	TargetArch      string                 `json:"target_arch"`
	CPUCores        uint32                 `json:"cpu_cores"`
	MemoryMiB       uint32                 `json:"memory_mib"`
	TimeoutSeconds  uint32                 `json:"timeout_seconds"`
	SubmissionKey   string                 `json:"submission_key"`
	FilesSummary    client.ApprovalSummary `json:"files_summary"`
}

type RequestApprovalOutput struct {
	SchemaVersion  int                   `json:"schema_version"`
	CorrelationID  string                `json:"correlation_id"`
	OperationID    string                `json:"operation_id"`
	ApprovalID     string                `json:"approval_id"`
	State          string                `json:"state"`
	ProposedAction ProposedActionSummary `json:"proposed_action"`
	ExpiresAt      string                `json:"expires_at"`
	Replayed       bool                  `json:"replayed"`
}

// --- 9. fabric_get_approval ---

type GetApprovalInput struct {
	ApprovalID string `json:"approval_id"`
}

type GetApprovalOutput struct {
	SchemaVersion  int                   `json:"schema_version"`
	CorrelationID  string                `json:"correlation_id"`
	ApprovalID     string                `json:"approval_id"`
	State          string                `json:"state"`
	ProposedAction ProposedActionSummary `json:"proposed_action"`
	ExpiresAt      string                `json:"expires_at"`
	DecidedAt      string                `json:"decided_at,omitempty"`
	DecisionNote   string                `json:"decision_note,omitempty"`
	ConsumedJobID  string                `json:"consumed_job_id,omitempty"`
}

// --- JSON Schemas for tools/list ---

var (
	schemaDiscoverProfiles = json.RawMessage(`{
		"type": "object",
		"additionalProperties": false,
		"properties": {
			"profile_id": {"type": "string", "minLength": 1, "maxLength": 64},
			"target_os": {"type": "string", "enum": ["LINUX", "WINDOWS"]},
			"target_arch": {"type": "string", "enum": ["AMD64", "ARM64"]},
			"include_inactive": {"type": "boolean"},
			"project_alias": {"type": "string", "pattern": "^[a-z0-9][a-z0-9._-]{0,63}$"},
			"workload_kind": {"type": "string", "enum": ["go-test", "docs", "shell", "gpu", "other"]},
			"required_os": {"type": "string", "enum": ["LINUX", "WINDOWS", "ANY"]},
			"required_arch": {"type": "string", "enum": ["AMD64", "ARM64", "ANY"]},
			"local_os": {"type": "string", "enum": ["LINUX", "WINDOWS", "DARWIN", "UNKNOWN"]},
			"local_arch": {"type": "string", "enum": ["AMD64", "ARM64", "UNKNOWN"]},
			"local_go_available": {"type": "boolean"},
			"local_linux_containers": {"type": "boolean"},
			"explicit_local_only": {"type": "boolean"},
			"requires_network": {"type": "boolean"},
			"requires_external_services": {"type": "boolean"},
			"cpu_cores": {"type": "integer", "minimum": 1, "maximum": 64},
			"memory_mib": {"type": "integer", "minimum": 256, "maximum": 1048576},
			"timeout_seconds": {"type": "integer", "minimum": 1, "maximum": 300}
		}
	}`)
	schemaPrepareSnapshot = json.RawMessage(`{
		"type": "object",
		"additionalProperties": false,
		"required": ["project_alias"],
		"properties": {
			"project_alias": {"type": "string", "pattern": "^[a-z0-9][a-z0-9._-]{0,63}$"},
			"operation_id": {"type": "string", "pattern": "^[A-Za-z0-9._~-]{1,96}$"},
			"selected_paths": {
				"type": "array",
				"maxItems": 64,
				"items": {"type": "string", "minLength": 1, "maxLength": 240}
			}
		}
	}`)
	schemaSubmitTests = json.RawMessage(`{
		"type": "object",
		"additionalProperties": false,
		"required": ["project_alias", "operation_id", "snapshot_id", "manifest_digest", "profile_id", "profile_version", "profile_revision", "target_os", "target_arch"],
		"properties": {
			"project_alias": {"type": "string", "pattern": "^[a-z0-9][a-z0-9._-]{0,63}$"},
			"operation_id": {"type": "string", "pattern": "^[A-Za-z0-9._~-]{1,96}$"},
			"snapshot_id": {"type": "string", "pattern": "^S[1-9][0-9]{0,17}$"},
			"manifest_digest": {"type": "string", "pattern": "^[0-9a-f]{64}$"},
			"profile_id": {"type": "string", "const": "go-test"},
			"profile_version": {"type": "integer", "const": 1},
			"profile_revision": {"type": "string", "pattern": "^[0-9a-f]{64}$"},
			"target_os": {"type": "string", "const": "LINUX"},
			"target_arch": {"type": "string", "enum": ["AMD64", "ARM64"]},
			"cpu_cores": {"type": "integer", "minimum": 1, "maximum": 64},
			"memory_mib": {"type": "integer", "minimum": 256, "maximum": 1048576},
			"timeout_seconds": {"type": "integer", "minimum": 1, "maximum": 300},
			"approval_id": {"type": "string", "pattern": "^P[1-9][0-9]{0,17}$"}
		}
	}`)
	schemaGetJob = json.RawMessage(`{
		"type": "object",
		"additionalProperties": false,
		"required": ["job_id"],
		"properties": {
			"job_id": {"type": "string", "pattern": "^J[1-9][0-9]{0,17}$"}
		}
	}`)
	schemaGetTestReport = json.RawMessage(`{
		"type": "object",
		"additionalProperties": false,
		"required": ["job_id"],
		"properties": {
			"job_id": {"type": "string", "pattern": "^J[1-9][0-9]{0,17}$"},
			"attempt_id": {"type": "string", "pattern": "^A[1-9][0-9]{0,17}$"},
			"failure_offset": {"type": "integer", "minimum": 0, "maximum": 10000},
			"failure_limit": {"type": "integer", "minimum": 1, "maximum": 20},
			"max_output_chars": {"type": "integer", "minimum": 256, "maximum": 4096}
		}
	}`)
	schemaReadArtifactSlice = json.RawMessage(`{
		"type": "object",
		"additionalProperties": false,
		"required": ["job_id"],
		"properties": {
			"job_id": {"type": "string", "pattern": "^J[1-9][0-9]{0,17}$"},
			"attempt_id": {"type": "string", "pattern": "^A[1-9][0-9]{0,17}$"},
			"artifact_id": {"type": "string", "pattern": "^R[1-9][0-9]{0,17}$"},
			"artifact_name": {"type": "string", "minLength": 1, "maxLength": 128},
			"offset": {"type": "integer", "minimum": 0},
			"length": {"type": "integer", "minimum": 1, "maximum": 16384}
		}
	}`)
	schemaCancelJob = json.RawMessage(`{
		"type": "object",
		"additionalProperties": false,
		"required": ["job_id", "operation_id"],
		"properties": {
			"job_id": {"type": "string", "pattern": "^J[1-9][0-9]{0,17}$"},
			"operation_id": {"type": "string", "pattern": "^[A-Za-z0-9._~-]{1,96}$"},
			"reason": {"type": "string", "minLength": 1, "maxLength": 128}
		}
	}`)
	schemaRequestApproval = json.RawMessage(`{
		"type": "object",
		"additionalProperties": false,
		"required": ["operation_id", "project_alias", "snapshot_id", "manifest_digest", "profile_id", "profile_version", "profile_revision", "target_os", "target_arch", "cpu_cores", "memory_mib", "timeout_seconds", "submission_key"],
		"properties": {
			"operation_id": {"type": "string", "pattern": "^[A-Za-z0-9._~-]{1,96}$"},
			"project_alias": {"type": "string", "pattern": "^[a-z0-9][a-z0-9._-]{0,63}$"},
			"snapshot_id": {"type": "string", "pattern": "^S[1-9][0-9]{0,17}$"},
			"manifest_digest": {"type": "string", "pattern": "^[0-9a-f]{64}$"},
			"profile_id": {"type": "string", "const": "go-test"},
			"profile_version": {"type": "integer", "const": 1},
			"profile_revision": {"type": "string", "pattern": "^[0-9a-f]{64}$"},
			"target_os": {"type": "string", "const": "LINUX"},
			"target_arch": {"type": "string", "enum": ["AMD64", "ARM64"]},
			"cpu_cores": {"type": "integer", "minimum": 1, "maximum": 64},
			"memory_mib": {"type": "integer", "minimum": 256, "maximum": 1048576},
			"timeout_seconds": {"type": "integer", "minimum": 1, "maximum": 300},
			"submission_key": {"type": "string", "pattern": "^[A-Za-z0-9._~-]{1,128}$"},
			"reason": {"type": "string", "minLength": 1, "maxLength": 256},
			"expires_in_seconds": {"type": "integer", "minimum": 60, "maximum": 3600}
		}
	}`)
	schemaGetApproval = json.RawMessage(`{
		"type": "object",
		"additionalProperties": false,
		"required": ["approval_id"],
		"properties": {
			"approval_id": {"type": "string", "pattern": "^P[1-9][0-9]{0,17}$"}
		}
	}`)
)
