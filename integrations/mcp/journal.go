package mcpserver

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"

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
