package mcpserver

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
)

// Journal persists private operation records outside the repository so retries
// across transport failures and MCP process restarts recover one snapshot, one
// submission, one approval, or one cancellation without silently mutating inputs.
type Journal struct {
	dir string
	mu  sync.Mutex
}

func OpenJournal(stateDir string) (*Journal, error) {
	dir := filepath.Join(stateDir, "journal")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	return &Journal{dir: dir}, nil
}

func (j *Journal) keyPath(kind, opID string) string {
	sum := sha256.Sum256([]byte(kind + ":" + opID))
	return filepath.Join(j.dir, kind+"-"+hex.EncodeToString(sum[:16])+".json")
}

func (j *Journal) load(kind, opID string, out any) (bool, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	data, err := os.ReadFile(j.keyPath(kind, opID))
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := json.Unmarshal(data, out); err != nil {
		return false, errors.New("corrupt local operation journal entry")
	}
	return true, nil
}

func (j *Journal) save(kind, opID string, val any) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	data, err := json.Marshal(val)
	if err != nil {
		return err
	}
	return localstate.Write(j.keyPath(kind, opID), data)
}

type ExcludedSummaryItem struct {
	Path   string `json:"path"`
	Reason string `json:"reason"`
}

type SnapshotJournalEntry struct {
	OperationID     string                `json:"operation_id"`
	ProjectAlias    string                `json:"project_alias"`
	SelectedPaths   []string              `json:"selected_paths,omitempty"`
	ManifestDigest  string                `json:"manifest_digest"`
	UploadKey       string                `json:"upload_key"`
	SessionID       string                `json:"session_id,omitempty"`
	SnapshotID      string                `json:"snapshot_id,omitempty"`
	FileCount       int                   `json:"file_count"`
	TotalBytes      int64                 `json:"total_bytes"`
	ReusedBlobs     int                   `json:"reused_blobs"`
	ReusedBytes     int64                 `json:"reused_bytes"`
	ExcludedCount   int                   `json:"excluded_count"`
	ExcludedReasons map[string]int        `json:"excluded_reasons,omitempty"`
	ExcludedSample  []ExcludedSummaryItem `json:"excluded_sample,omitempty"`
	Committed       bool                  `json:"committed"`
}

type SubmitJournalEntry struct {
	OperationID     string `json:"operation_id"`
	SubmissionKey   string `json:"submission_key"`
	ProjectAlias    string `json:"project_alias"`
	SnapshotID      string `json:"snapshot_id"`
	ManifestDigest  string `json:"manifest_digest"`
	ProfileID       string `json:"profile_id"`
	ProfileVersion  uint32 `json:"profile_version"`
	ProfileRevision string `json:"profile_revision"`
	TargetOS        string `json:"target_os"`
	TargetArch      string `json:"target_arch"`
	CPUCores        uint32 `json:"cpu_cores"`
	MemoryMiB       uint32 `json:"memory_mib"`
	TimeoutSeconds  uint32 `json:"timeout_seconds"`
	ApprovalID      string `json:"approval_id,omitempty"`
	JobID           string `json:"job_id,omitempty"`
}

type ApprovalJournalEntry struct {
	OperationID     string `json:"operation_id"`
	IdempotencyKey  string `json:"idempotency_key"`
	SubmissionKey   string `json:"submission_key"`
	ProjectAlias    string `json:"project_alias"`
	SnapshotID      string `json:"snapshot_id"`
	ManifestDigest  string `json:"manifest_digest"`
	ProfileID       string `json:"profile_id"`
	ProfileVersion  uint32 `json:"profile_version"`
	ProfileRevision string `json:"profile_revision"`
	TargetOS        string `json:"target_os"`
	TargetArch      string `json:"target_arch"`
	CPUCores        uint32 `json:"cpu_cores"`
	MemoryMiB       uint32 `json:"memory_mib"`
	TimeoutSeconds  uint32 `json:"timeout_seconds"`
	Reason          string `json:"reason,omitempty"`
	ApprovalID      string `json:"approval_id,omitempty"`
}

type CancelJournalEntry struct {
	OperationID    string `json:"operation_id"`
	IdempotencyKey string `json:"idempotency_key"`
	JobID          string `json:"job_id"`
	Reason         string `json:"reason,omitempty"`
}

type JobSubmitJournalEntry struct {
	OperationID    string `json:"operation_id"`
	SubmissionKey  string `json:"submission_key"`
	CommandID      string `json:"command_id"`
	SessionID      string `json:"session_id,omitempty"`
	Records        uint64 `json:"records,omitempty"`
	Elements       uint64 `json:"elements,omitempty"`
	Rounds         uint64 `json:"rounds,omitempty"`
	MinVRAMMiB     uint32 `json:"min_vram_mib,omitempty"`
	CPUCores       uint32 `json:"cpu_cores"`
	MemoryMiB      uint32 `json:"memory_mib"`
	TimeoutSeconds uint32 `json:"timeout_seconds"`
	JobID          string `json:"job_id,omitempty"`
}

type ActiveSessionRecord struct {
	SessionID    string `json:"session_id"`
	ProjectAlias string `json:"project_alias,omitempty"`
	TraceID      string `json:"trace_id,omitempty"`
	UpdatedAt    string `json:"updated_at"`
}

// ApprovalStateRecord remembers terminal approval states observed by the MCP
// server so a denied, expired, or revoked approval is never silently resubmitted.
type ApprovalStateRecord struct {
	ApprovalID   string `json:"approval_id"`
	State        string `json:"state"`
	DecisionNote string `json:"decision_note,omitempty"`
	ObservedAt   string `json:"observed_at"`
}

// JobMetaRecord links a durable job_id back to its project_alias and timing baseline
// so retrieval can record comparable phase timings cleanly.
type JobMetaRecord struct {
	JobID           string `json:"job_id"`
	ProjectAlias    string `json:"project_alias"`
	ProfileID       string `json:"profile_id"`
	ProfileRevision string `json:"profile_revision"`
	TargetOS        string `json:"target_os"`
	TargetArch      string `json:"target_arch"`
	SubmittedAtMS   int64  `json:"submitted_at_ms"`
}

// PhaseTimingEntry captures bounded local phase measurements outside the repo.
type PhaseTimingEntry struct {
	ProjectAlias    string `json:"project_alias"`
	ProfileID       string `json:"profile_id"`
	ProfileRevision string `json:"profile_revision"`
	TargetOS        string `json:"target_os"`
	TargetArch      string `json:"target_arch"`
	DiscoveryMS     int64  `json:"discovery_ms,omitempty"`
	SnapshotMS      int64  `json:"snapshot_ms,omitempty"`
	TransferMS      int64  `json:"transfer_ms,omitempty"`
	QueueMS         int64  `json:"queue_ms,omitempty"`
	RuntimeMS       int64  `json:"runtime_ms,omitempty"`
	RetrievalMS     int64  `json:"retrieval_ms,omitempty"`
	RecordedAt      string `json:"recorded_at"`
}

type timingStore struct {
	Entries []PhaseTimingEntry `json:"entries"`
}

func (j *Journal) LoadSnapshot(opID string) (*SnapshotJournalEntry, bool, error) {
	var e SnapshotJournalEntry
	ok, err := j.load("snap", opID, &e)
	if !ok || err != nil {
		return nil, ok, err
	}
	return &e, true, nil
}

func (j *Journal) SaveSnapshot(e *SnapshotJournalEntry) error {
	return j.save("snap", e.OperationID, e)
}

func (j *Journal) LoadSubmit(opID string) (*SubmitJournalEntry, bool, error) {
	var e SubmitJournalEntry
	ok, err := j.load("submit", opID, &e)
	if !ok || err != nil {
		return nil, ok, err
	}
	return &e, true, nil
}

func (j *Journal) SaveSubmit(e *SubmitJournalEntry) error {
	return j.save("submit", e.OperationID, e)
}

func (j *Journal) LoadApproval(opID string) (*ApprovalJournalEntry, bool, error) {
	var e ApprovalJournalEntry
	ok, err := j.load("approval", opID, &e)
	if !ok || err != nil {
		return nil, ok, err
	}
	return &e, true, nil
}

func (j *Journal) SaveApproval(e *ApprovalJournalEntry) error {
	return j.save("approval", e.OperationID, e)
}

func (j *Journal) LoadCancel(opID string) (*CancelJournalEntry, bool, error) {
	var e CancelJournalEntry
	ok, err := j.load("cancel", opID, &e)
	if !ok || err != nil {
		return nil, ok, err
	}
	return &e, true, nil
}

func (j *Journal) SaveCancel(e *CancelJournalEntry) error {
	return j.save("cancel", e.OperationID, e)
}

func (j *Journal) LoadJobSubmit(opID string) (*JobSubmitJournalEntry, bool, error) {
	var e JobSubmitJournalEntry
	ok, err := j.load("jobsubmit", opID, &e)
	if !ok || err != nil {
		return nil, ok, err
	}
	return &e, true, nil
}

func (j *Journal) SaveJobSubmit(e *JobSubmitJournalEntry) error {
	return j.save("jobsubmit", e.OperationID, e)
}

func (j *Journal) SaveActiveSession(rec *ActiveSessionRecord) error {
	if rec.UpdatedAt == "" {
		rec.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	}
	return j.save("active-session", "current", rec)
}

func (j *Journal) LoadActiveSession() (*ActiveSessionRecord, bool, error) {
	var rec ActiveSessionRecord
	ok, err := j.load("active-session", "current", &rec)
	if !ok || err != nil {
		return nil, ok, err
	}
	return &rec, true, nil
}

func (j *Journal) ClearActiveSession() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	err := os.Remove(j.keyPath("active-session", "current"))
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

func (j *Journal) SaveApprovalState(rec *ApprovalStateRecord) error {
	if rec.ObservedAt == "" {
		rec.ObservedAt = time.Now().UTC().Format(time.RFC3339)
	}
	return j.save("approval-state", rec.ApprovalID, rec)
}

func (j *Journal) LoadApprovalState(approvalID string) (*ApprovalStateRecord, bool, error) {
	var rec ApprovalStateRecord
	ok, err := j.load("approval-state", approvalID, &rec)
	if !ok || err != nil {
		return nil, ok, err
	}
	return &rec, true, nil
}

func (j *Journal) SaveJobMeta(rec *JobMetaRecord) error {
	return j.save("job-meta", rec.JobID, rec)
}

func (j *Journal) LoadJobMeta(jobID string) (*JobMetaRecord, bool, error) {
	var rec JobMetaRecord
	ok, err := j.load("job-meta", jobID, &rec)
	if !ok || err != nil {
		return nil, ok, err
	}
	return &rec, true, nil
}

func (j *Journal) metricsPath() string {
	return filepath.Join(j.dir, "phase-metrics.json")
}

// RecordPhaseTiming appends one bounded phase-duration entry to private local state.
func (j *Journal) RecordPhaseTiming(entry PhaseTimingEntry) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if entry.RecordedAt == "" {
		entry.RecordedAt = time.Now().UTC().Format(time.RFC3339)
	}
	var st timingStore
	if data, err := os.ReadFile(j.metricsPath()); err == nil {
		_ = json.Unmarshal(data, &st)
	}
	st.Entries = append(st.Entries, entry)
	if len(st.Entries) > 50 {
		st.Entries = st.Entries[len(st.Entries)-50:]
	}
	raw, err := json.Marshal(st)
	if err != nil {
		return err
	}
	return localstate.Write(j.metricsPath(), raw)
}

// ComparableTiming returns aggregated timing history only when comparable records
// exist for the same project alias, profile ID, profile revision, and target.
// Returns nil on cold start so selection never fabricates cost estimates.
func (j *Journal) ComparableTiming(projectAlias, profileID, profileRevision, targetOS, targetArch string) *MeasuredTimingSummary {
	if projectAlias == "" || profileID == "" || profileRevision == "" {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	data, err := os.ReadFile(j.metricsPath())
	if err != nil {
		return nil
	}
	var st timingStore
	if err := json.Unmarshal(data, &st); err != nil {
		return nil
	}
	var (
		n                                                        int
		discSum, snapSum, xferSum, queueSum, runSum, retrieveSum int64
		discN, snapN, xferN, queueN, runN, retrieveN             int64
	)
	for _, e := range st.Entries {
		if e.ProjectAlias != projectAlias || e.ProfileID != profileID || e.ProfileRevision != profileRevision {
			continue
		}
		if targetOS != "" && e.TargetOS != targetOS {
			continue
		}
		if targetArch != "" && e.TargetArch != targetArch {
			continue
		}
		n++
		if e.DiscoveryMS > 0 {
			discSum += e.DiscoveryMS
			discN++
		}
		if e.SnapshotMS > 0 {
			snapSum += e.SnapshotMS
			snapN++
		}
		if e.TransferMS > 0 {
			xferSum += e.TransferMS
			xferN++
		}
		if e.QueueMS > 0 {
			queueSum += e.QueueMS
			queueN++
		}
		if e.RuntimeMS > 0 {
			runSum += e.RuntimeMS
			runN++
		}
		if e.RetrievalMS > 0 {
			retrieveSum += e.RetrievalMS
			retrieveN++
		}
	}
	if n == 0 {
		return nil
	}
	avg := func(sum, cnt int64) int64 {
		if cnt == 0 {
			return 0
		}
		return sum / cnt
	}
	return &MeasuredTimingSummary{
		SampleCount:    n,
		AvgDiscoveryMS: avg(discSum, discN),
		AvgSnapshotMS:  avg(snapSum, snapN),
		AvgTransferMS:  avg(xferSum, xferN),
		AvgQueueMS:     avg(queueSum, queueN),
		AvgRuntimeMS:   avg(runSum, runN),
		AvgRetrievalMS: avg(retrieveSum, retrieveN),
	}
}
