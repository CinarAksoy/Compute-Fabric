package client

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/gotest"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/workspace"
)

// ApprovalDescriptor carries the exact requestable execution profile parameters
// returned by the Controller on 403 APPROVAL_REQUIRED.
type ApprovalDescriptor struct {
	Requestable     bool   `json:"requestable"`
	Operation       string `json:"operation"`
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
	SubmissionKey   string `json:"submission_key"`
}

// APIError is a structured Controller error carrying retry guidance and safe
// request correlation IDs.
type APIError struct {
	Status             int                 `json:"-"`
	Code               string              `json:"code"`
	Message            string              `json:"message"`
	RequestID          string              `json:"request_id,omitempty"`
	Retryable          bool                `json:"retryable,omitempty"`
	RetryAfterSeconds  int                 `json:"retry_after_seconds,omitempty"`
	Guidance           string              `json:"guidance,omitempty"`
	ApprovalDescriptor *ApprovalDescriptor `json:"approval_descriptor,omitempty"`
}

func (e *APIError) Error() string {
	if e.RequestID != "" {
		return fmt.Sprintf("Controller HTTP %d %s (%s): %s", e.Status, e.Code, e.RequestID, e.Message)
	}
	return fmt.Sprintf("Controller HTTP %d %s: %s", e.Status, e.Code, e.Message)
}

// AgentClient provides typed, context-aware workspace snapshot, job submission,
// cancellation, approval, and verified artifact retrieval operations for
// programmatic clients and the local MCP server.
type AgentClient struct {
	HTTP          *HTTP
	Token         string
	TokenProvider func() (string, error)
	ChunkSize     int
}

func (c *AgentClient) authToken() (string, error) {
	if c.TokenProvider != nil {
		return c.TokenProvider()
	}
	return c.Token, nil
}

func NewAgentClient(httpClient *HTTP, token string) *AgentClient {
	return &AgentClient{
		HTTP:      httpClient,
		Token:     token,
		ChunkSize: workspace.DefaultChunkSize,
	}
}

func (c *AgentClient) chunkSize(serverSuggested int) int {
	n := c.ChunkSize
	if n <= 0 {
		n = workspace.DefaultChunkSize
	}
	if serverSuggested > 0 && serverSuggested < n {
		n = serverSuggested
	}
	return n
}

func parseAPIError(resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 16384))
	var apiErr APIError
	if json.Unmarshal(body, &apiErr) == nil && apiErr.Code != "" {
		apiErr.Status = resp.StatusCode
		if apiErr.RequestID == "" {
			apiErr.RequestID = resp.Header.Get("X-Request-Id")
		}
		return &apiErr
	}
	return &APIError{
		Status:    resp.StatusCode,
		Code:      http.StatusText(resp.StatusCode),
		Message:   strings.TrimSpace(string(body)),
		RequestID: resp.Header.Get("X-Request-Id"),
		Retryable: resp.StatusCode == 503,
	}
}

func (c *AgentClient) doJSON(ctx context.Context, method, path, key string, body any, out any) error {
	return c.doJSONWithHeaders(ctx, method, path, key, nil, body, out)
}

func (c *AgentClient) doJSONWithHeaders(ctx context.Context, method, path, key string, headers map[string]string, body any, out any) error {
	tok, err := c.authToken()
	if err != nil {
		return err
	}
	var raw []byte
	if body != nil {
		raw, err = json.Marshal(body)
		if err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, c.HTTP.URL+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	for k, v := range headers {
		if v != "" {
			req.Header.Set(k, v)
		}
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.HTTP.Client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return ErrUnavailable
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 && resp.StatusCode != 201 {
		return parseAPIError(resp)
	}
	if out == nil {
		return nil
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return ErrUnavailable
	}
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("invalid Controller reply: %w", err)
	}
	return nil
}

// --- 1. Prepare snapshot ---

func (c *AgentClient) PrepareSnapshot(ctx context.Context, opts workspace.PrepareOptions) (*workspace.PreparedSnapshot, error) {
	return workspace.Prepare(ctx, opts)
}

// --- 2. Begin or resume upload & stream blobs ---

type MissingBlob struct {
	SHA256          string `json:"sha256"`
	Size            int64  `json:"size"`
	ConfirmedOffset int64  `json:"confirmed_offset"`
}

type UploadSession struct {
	SessionID       string        `json:"session_id"`
	State           string        `json:"state"`
	ManifestDigest  string        `json:"manifest_digest"`
	SnapshotID      string        `json:"snapshot_id,omitempty"`
	Replayed        bool          `json:"replayed"`
	ExpiresAt       time.Time     `json:"expires_at"`
	MissingBlobs    []MissingBlob `json:"missing_blobs"`
	ReusedBlobCount int           `json:"reused_blob_count"`
	ReusedBytes     int64         `json:"reused_bytes"`
	ChunkSizeBytes  int           `json:"chunk_size_bytes"`
}

func (c *AgentClient) BeginOrResumeUpload(ctx context.Context, idempotencyKey string, prepared *workspace.PreparedSnapshot) (*UploadSession, error) {
	return c.BeginOrResumeUploadWithProject(ctx, idempotencyKey, "", prepared)
}

func (c *AgentClient) BeginOrResumeUploadWithProject(ctx context.Context, idempotencyKey, projectAlias string, prepared *workspace.PreparedSnapshot) (*UploadSession, error) {
	reqBody := map[string]any{
		"manifest_version": prepared.Manifest.Version,
		"manifest_digest":  prepared.ManifestDigest,
		"files":            prepared.Manifest.Files,
	}
	if prepared.Provenance != nil {
		reqBody["provenance"] = prepared.Provenance
	}
	if projectAlias != "" {
		reqBody["project_alias"] = projectAlias
	}
	var out UploadSession
	if err := c.doJSON(ctx, "POST", "/v1/workspace-uploads", idempotencyKey, reqBody, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *AgentClient) GetUploadSession(ctx context.Context, sessionID string) (*UploadSession, error) {
	var out UploadSession
	if err := c.doJSON(ctx, "GET", "/v1/workspace-uploads/"+sessionID, "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *AgentClient) CancelUploadSession(ctx context.Context, sessionID string) error {
	return c.doJSON(ctx, "DELETE", "/v1/workspace-uploads/"+sessionID, "", nil, nil)
}

type BlobChunkAck struct {
	SessionID       string `json:"session_id"`
	SHA256          string `json:"sha256"`
	ConfirmedOffset int64  `json:"confirmed_offset"`
	Size            int64  `json:"size"`
	Complete        bool   `json:"complete"`
}

type UploadStats struct {
	BytesTransmitted int64
	BlobsUploaded    int
	BlobsReused      int
	BytesReused      int64
	ChunksSent       int
}

type UploadOptions struct {
	ChunkSize       int
	HookAfterChunk  func(sha string, confirmedOffset int64) error // Optional test hook for interruption/restart tests.
	MaxChunkRetries int
}

func (c *AgentClient) UploadBlobChunk(ctx context.Context, sessionID, sha string, offset int64, data []byte) (*BlobChunkAck, error) {
	tok, err := c.authToken()
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, "PATCH", c.HTTP.URL+"/v1/workspace-uploads/"+sessionID+"/blobs/"+sha, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("Upload-Offset", strconv.FormatInt(offset, 10))
	req.ContentLength = int64(len(data))
	resp, err := c.HTTP.Client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, ErrUnavailable
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, parseAPIError(resp)
	}
	var ack BlobChunkAck
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 16384))
	if err != nil || json.Unmarshal(raw, &ack) != nil {
		return nil, errors.New("invalid blob chunk reply")
	}
	return &ack, nil
}

// UploadSnapshotBlobs streams every missing blob in session from its confirmed
// offset in bounded chunks, verifying that the local file has not changed
// since PrepareSnapshot.
func (c *AgentClient) UploadSnapshotBlobs(ctx context.Context, session *UploadSession, prepared *workspace.PreparedSnapshot, opts UploadOptions) (*UploadStats, error) {
	stats := &UploadStats{
		BlobsReused: session.ReusedBlobCount,
		BytesReused: session.ReusedBytes,
	}
	chunkLen := opts.ChunkSize
	if chunkLen <= 0 {
		chunkLen = c.chunkSize(session.ChunkSizeBytes)
	}
	buf := make([]byte, chunkLen)

	for _, missing := range session.MissingBlobs {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		src, ok := prepared.Blobs[missing.SHA256]
		if !ok {
			return stats, fmt.Errorf("prepared snapshot missing local source for blob %s", missing.SHA256)
		}
		if err := workspace.VerifyBlobSource(src); err != nil {
			return stats, err
		}
		// Handle empty blobs explicitly in one zero-byte PATCH at offset 0.
		if missing.Size == 0 {
			ack, err := c.UploadBlobChunk(ctx, session.SessionID, missing.SHA256, 0, []byte{})
			if err != nil {
				return stats, err
			}
			stats.ChunksSent++
			if ack.Complete {
				stats.BlobsUploaded++
			}
			if opts.HookAfterChunk != nil {
				if herr := opts.HookAfterChunk(missing.SHA256, ack.ConfirmedOffset); herr != nil {
					return stats, herr
				}
			}
			continue
		}

		f, err := os.Open(src.LocalPath)
		if err != nil {
			return stats, workspace.ErrSourceChanged
		}
		offset := missing.ConfirmedOffset
		// Re-hash from start to verify the file bytes match the originally prepared digest!
		h := sha256.New()
		if offset > 0 {
			if _, err := io.CopyN(h, f, offset); err != nil {
				_ = f.Close()
				return stats, workspace.ErrSourceChanged
			}
		}
		for offset < missing.Size {
			if err := ctx.Err(); err != nil {
				_ = f.Close()
				return stats, err
			}
			if err := workspace.VerifyBlobSource(src); err != nil {
				_ = f.Close()
				return stats, err
			}
			want := int(min(int64(len(buf)), missing.Size-offset))
			nr, rerr := io.ReadFull(f, buf[:want])
			if rerr != nil {
				_ = f.Close()
				return stats, workspace.ErrSourceChanged
			}
			_, _ = h.Write(buf[:nr])
			if offset+int64(nr) == missing.Size {
				if hex.EncodeToString(h.Sum(nil)) != missing.SHA256 {
					_ = f.Close()
					return stats, workspace.ErrSourceChanged
				}
			}
			ack, uerr := c.UploadBlobChunk(ctx, session.SessionID, missing.SHA256, offset, buf[:nr])
			if uerr != nil {
				_ = f.Close()
				return stats, uerr
			}
			stats.BytesTransmitted += int64(nr)
			stats.ChunksSent++
			offset = ack.ConfirmedOffset
			if opts.HookAfterChunk != nil {
				if herr := opts.HookAfterChunk(missing.SHA256, offset); herr != nil {
					_ = f.Close()
					return stats, herr
				}
			}
		}
		_ = f.Close()
		stats.BlobsUploaded++
	}
	return stats, nil
}

// --- 3. Commit and inspect snapshot ---

type CommittedSnapshot struct {
	SnapshotID     string    `json:"snapshot_id"`
	ManifestDigest string    `json:"manifest_digest"`
	FileCount      int       `json:"file_count"`
	TotalBytes     int64     `json:"total_bytes"`
	ExpiresAt      time.Time `json:"expires_at"`
	Replayed       bool      `json:"replayed"`
}

func (c *AgentClient) CommitSnapshot(ctx context.Context, sessionID, manifestDigest string) (*CommittedSnapshot, error) {
	var out CommittedSnapshot
	if err := c.doJSON(ctx, "POST", "/v1/workspace-uploads/"+sessionID+"/commit", "", map[string]string{"manifest_digest": manifestDigest}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

type SnapshotDetail struct {
	SnapshotID      string                `json:"snapshot_id"`
	ManifestVersion int                   `json:"manifest_version"`
	ManifestDigest  string                `json:"manifest_digest"`
	FileCount       int                   `json:"file_count"`
	TotalBytes      int64                 `json:"total_bytes"`
	Files           []workspace.FileEntry `json:"files"`
	Provenance      *workspace.Provenance `json:"provenance,omitempty"`
	ProjectAlias    string                `json:"project_alias,omitempty"`
	CreatedAt       time.Time             `json:"created_at"`
	ExpiresAt       time.Time             `json:"expires_at"`
	Expired         bool                  `json:"expired"`
}

func (c *AgentClient) GetSnapshot(ctx context.Context, snapshotID string) (*SnapshotDetail, error) {
	var out SnapshotDetail
	if err := c.doJSON(ctx, "GET", "/v1/snapshots/"+snapshotID, "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// --- 4. Discover devices, submit, and inspect jobs ---

type ExecutionProfileCapability struct {
	ProfileID         string `json:"profile_id"`
	Version           uint32 `json:"version"`
	Revision          string `json:"revision"`
	TargetOS          string `json:"target_os"`
	TargetArch        string `json:"target_arch"`
	ImageDigest       string `json:"image_digest"`
	MaxCPUCores       uint32 `json:"max_cpu_cores"`
	MaxMemoryMiB      uint32 `json:"max_memory_mib"`
	MaxTimeoutSeconds uint32 `json:"max_timeout_seconds"`
	MaxPIDs           uint32 `json:"max_pids"`
	MaxTmpMiB         uint32 `json:"max_tmp_mib"`
}

type ContainerCapabilities struct {
	Version  uint32                       `json:"version"`
	Runtime  string                       `json:"runtime"`
	Profiles []ExecutionProfileCapability `json:"profiles"`
}

type WorkspaceCapabilities struct {
	Version          uint32 `json:"version"`
	MaxSnapshotBytes uint64 `json:"max_snapshot_bytes"`
	MaxArtifactBytes uint64 `json:"max_artifact_bytes"`
}

type DeviceCapabilities struct {
	OS              string                 `json:"os"`
	Architecture    string                 `json:"architecture"`
	LogicalCPUCores uint32                 `json:"logical_cpu_cores"`
	MemoryMiB       uint32                 `json:"memory_mib"`
	Workspace       *WorkspaceCapabilities `json:"workspace,omitempty"`
	Container       *ContainerCapabilities `json:"container,omitempty"`
}

type DeviceInfo struct {
	DeviceID           string              `json:"device_id"`
	DisplayName        string              `json:"display_name"`
	RegistrationStatus string              `json:"registration_status"`
	Availability       string              `json:"availability"`
	LastHeartbeatAt    *time.Time          `json:"last_heartbeat_at"`
	Fresh              bool                `json:"fresh"`
	SlotReserved       bool                `json:"slot_reserved"`
	Capabilities       *DeviceCapabilities `json:"capabilities"`
}

type DeviceList struct {
	Devices []json.RawMessage `json:"devices"`
}

type TypedDeviceList struct {
	Devices []DeviceInfo `json:"devices"`
}

func (c *AgentClient) ListDevices(ctx context.Context) ([]json.RawMessage, error) {
	var out DeviceList
	if err := c.doJSON(ctx, "GET", "/v1/devices", "", nil, &out); err != nil {
		return nil, err
	}
	return out.Devices, nil
}

// ListDeviceInfos returns typed device records including container execution
// profile capabilities separate from host OS/architecture.
func (c *AgentClient) ListDeviceInfos(ctx context.Context) ([]DeviceInfo, error) {
	var out TypedDeviceList
	if err := c.doJSON(ctx, "GET", "/v1/devices", "", nil, &out); err != nil {
		return nil, err
	}
	return out.Devices, nil
}

// DiscoverProfile finds the first active, fresh device advertising the given
// execution profile ID and target platform (e.g. "go-test", "LINUX", "AMD64").
func (c *AgentClient) DiscoverProfile(ctx context.Context, profileID, targetOS, targetArch string) (*DeviceInfo, *ExecutionProfileCapability, error) {
	devices, err := c.ListDeviceInfos(ctx)
	if err != nil {
		return nil, nil, err
	}
	for i := range devices {
		d := &devices[i]
		if d.RegistrationStatus != "ACTIVE" || !d.Fresh || d.Capabilities == nil || d.Capabilities.Container == nil {
			continue
		}
		for j := range d.Capabilities.Container.Profiles {
			p := &d.Capabilities.Container.Profiles[j]
			if p.ProfileID == profileID && (targetOS == "" || p.TargetOS == targetOS) && (targetArch == "" || p.TargetArch == targetArch) {
				return d, p, nil
			}
		}
	}
	return nil, nil, nil
}

type SubmitJobResponse struct {
	JobID    string `json:"job_id"`
	Replayed bool   `json:"replayed"`
}

func (c *AgentClient) SubmitJob(ctx context.Context, idempotencyKey string, spec scheduler.Spec) (*SubmitJobResponse, error) {
	return c.SubmitJobWithApproval(ctx, idempotencyKey, spec, "")
}

func (c *AgentClient) SubmitJobWithApproval(ctx context.Context, idempotencyKey string, spec scheduler.Spec, approvalID string) (*SubmitJobResponse, error) {
	var headers map[string]string
	if approvalID != "" {
		headers = map[string]string{"X-Fabric-Approval-Id": approvalID}
	}
	var out SubmitJobResponse
	if err := c.doJSONWithHeaders(ctx, "POST", "/v1/jobs", idempotencyKey, headers, spec, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// GoTestRequest captures the typed parameters for submitting an isolated go-test profile run.
type GoTestRequest struct {
	SnapshotID     string
	ManifestDigest string
	Profile        ExecutionProfileCapability
	CPUCores       uint32
	MemoryMiB      uint32
	TimeoutSeconds uint32
	Retry          scheduler.Retry
	ApprovalID     string
}

// SubmitGoTest submits a canonical go-test execution profile job bound to an
// immutable snapshot digest and discovered profile revision.
func (c *AgentClient) SubmitGoTest(ctx context.Context, idempotencyKey string, req GoTestRequest) (*SubmitJobResponse, error) {
	cpus := req.CPUCores
	if cpus == 0 {
		cpus = min(uint32(2), max(uint32(1), req.Profile.MaxCPUCores))
	}
	mem := req.MemoryMiB
	if mem == 0 {
		mem = min(uint32(1024), max(uint32(256), req.Profile.MaxMemoryMiB))
	}
	timeout := req.TimeoutSeconds
	if timeout == 0 {
		timeout = min(uint32(90), max(uint32(1), req.Profile.MaxTimeoutSeconds))
	}
	retry := req.Retry
	if retry.Max == 0 {
		retry.Max = 1
	}
	spec := scheduler.Spec{
		Command:   scheduler.ProfileIDGoTest,
		Arguments: []string{},
		Workspace: "demo",
		Requirements: scheduler.Requirements{
			CPU:    cpus,
			Memory: mem,
			OS:     "ANY",
			Arch:   "ANY",
		},
		Timeout: timeout,
		Retry:   retry,
		Snapshot: &scheduler.SnapshotRef{
			SnapshotID:     req.SnapshotID,
			ManifestDigest: req.ManifestDigest,
		},
		ExecutionProfile: &scheduler.ExecutionProfileRef{
			ProfileID:  req.Profile.ProfileID,
			Version:    req.Profile.Version,
			Revision:   req.Profile.Revision,
			TargetOS:   req.Profile.TargetOS,
			TargetArch: req.Profile.TargetArch,
		},
	}
	return c.SubmitJobWithApproval(ctx, idempotencyKey, spec, req.ApprovalID)
}

type ArtifactSummary struct {
	ArtifactID string `json:"artifact_id"`
	Name       string `json:"name"`
	MediaType  string `json:"media_type"`
	Size       int64  `json:"size"`
	SHA256     string `json:"sha256"`
}

type CapturedOutput struct {
	Data      []byte `json:"data"`
	Truncated bool   `json:"truncated"`
}

type JobResult struct {
	Outcome         string            `json:"outcome"`
	ExitCode        *int32            `json:"exit_code,omitempty"`
	LocalStopReason string            `json:"local_stop_reason,omitempty"`
	FailureDetail   string            `json:"failure_detail,omitempty"`
	Stdout          CapturedOutput    `json:"stdout"`
	Stderr          CapturedOutput    `json:"stderr"`
	Artifacts       []ArtifactSummary `json:"artifacts,omitempty"`
}

type AttemptDetail struct {
	AttemptID           string     `json:"attempt_id"`
	WorkerID            string     `json:"worker_id"`
	FencingToken        string     `json:"fencing_token"`
	State               string     `json:"state"`
	LeaseExpiresAt      time.Time  `json:"lease_expires_at"`
	SelectedGPU         string     `json:"selected_gpu_id,omitempty"`
	ResumeCheckpoint    string     `json:"resume_checkpoint_id,omitempty"`
	CommittedCheckpoint string     `json:"committed_checkpoint_id,omitempty"`
	DeclineReason       string     `json:"decline_reason,omitempty"`
	DeclineDetail       string     `json:"decline_detail,omitempty"`
	ProfileRevision     string     `json:"profile_revision,omitempty"`
	ImageDigest         string     `json:"image_digest,omitempty"`
	Result              *JobResult `json:"result,omitempty"`
}

type SchedulingStatus struct {
	Code    string `json:"code"`
	Action  string `json:"action"`
	Message string `json:"message"`
}

type JobDetail struct {
	JobID                 string            `json:"job_id"`
	State                 string            `json:"state"`
	Spec                  scheduler.Spec    `json:"spec"`
	ExecutionAttemptsUsed int               `json:"execution_attempts_used"`
	FailureDetail         string            `json:"failure_detail,omitempty"`
	ProjectAlias          string            `json:"project_alias,omitempty"`
	ApprovalID            string            `json:"approval_id,omitempty"`
	CancelPending         bool              `json:"cancel_pending,omitempty"`
	CancellationOutcome   string            `json:"cancellation_outcome,omitempty"`
	SchedulingStatus      *SchedulingStatus `json:"scheduling_status,omitempty"`
	LatestAttempt         *AttemptDetail    `json:"latest_attempt"`
}

func (c *AgentClient) GetJob(ctx context.Context, jobID string) (*JobDetail, error) {
	var out JobDetail
	if err := c.doJSON(ctx, "GET", "/v1/jobs/"+jobID, "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// --- 5. List and retrieve artifacts ---

type ArtifactInfo struct {
	ArtifactID string    `json:"artifact_id"`
	JobID      string    `json:"job_id"`
	AttemptID  string    `json:"attempt_id"`
	Name       string    `json:"name"`
	MediaType  string    `json:"media_type"`
	Size       int64     `json:"size"`
	SHA256     string    `json:"sha256"`
	CreatedAt  time.Time `json:"created_at"`
	ExpiresAt  time.Time `json:"expires_at"`
	Expired    bool      `json:"expired"`
}

type ArtifactList struct {
	JobID      string         `json:"job_id"`
	AttemptID  string         `json:"attempt_id"`
	Artifacts  []ArtifactInfo `json:"artifacts"`
	NextCursor string         `json:"next_cursor"`
}

type ListArtifactsOptions struct {
	AttemptID string
	Limit     int
	Cursor    string
}

func (c *AgentClient) ListArtifacts(ctx context.Context, jobID string, opts ListArtifactsOptions) (*ArtifactList, error) {
	params := url.Values{}
	if opts.AttemptID != "" {
		params.Set("attempt_id", opts.AttemptID)
	}
	if opts.Limit > 0 {
		params.Set("limit", strconv.Itoa(opts.Limit))
	}
	if opts.Cursor != "" {
		params.Set("cursor", opts.Cursor)
	}
	path := "/v1/jobs/" + jobID + "/artifacts"
	if enc := params.Encode(); enc != "" {
		path += "?" + enc
	}
	var out ArtifactList
	if err := c.doJSON(ctx, "GET", path, "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *AgentClient) GetArtifact(ctx context.Context, jobID, artifactID string) (*ArtifactInfo, error) {
	var out ArtifactInfo
	if err := c.doJSON(ctx, "GET", "/v1/jobs/"+jobID+"/artifacts/"+artifactID, "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ReadArtifactRange fetches a bounded inclusive byte range [start, end] of an
// artifact directly over HTTPS without reading the whole object into memory.
func (c *AgentClient) ReadArtifactRange(ctx context.Context, jobID, artifactID string, start, end int64) ([]byte, string, error) {
	tok, err := c.authToken()
	if err != nil {
		return nil, "", err
	}
	req, err := http.NewRequestWithContext(ctx, "GET", c.HTTP.URL+"/v1/jobs/"+jobID+"/artifacts/"+artifactID+"/content", nil)
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	if end >= start {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
	} else if start > 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", start))
	}
	resp, err := c.HTTP.Client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, "", ctx.Err()
		}
		return nil, "", ErrUnavailable
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 && resp.StatusCode != 206 {
		return nil, "", parseAPIError(resp)
	}
	maxRead := int64(16 << 20)
	if end >= start {
		maxRead = end - start + 1
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxRead+1))
	if err != nil {
		if ctx.Err() != nil {
			return nil, "", ctx.Err()
		}
		return nil, "", ErrUnavailable
	}
	if int64(len(data)) > maxRead {
		return nil, "", errors.New("server returned more bytes than requested range")
	}
	return data, resp.Header.Get("X-Content-SHA256"), nil
}

type DownloadOptions struct {
	ChunkSize      int64
	PartialPath    string // Optional explicit temp file path for resumable download across calls/restarts.
	HookAfterChunk func(downloaded int64) error
}

type DownloadStats struct {
	Artifact       ArtifactInfo
	BytesFetched   int64
	ResumedFrom    int64
	ChunksFetched  int
	VerifiedSHA256 string
}

// DownloadArtifact streams a verified artifact to destPath in bounded HTTP
// Range chunks, supporting resumption from a partial file, verifying the final
// byte count and SHA-256 against Controller metadata, and atomically publishing
// destPath.
func (c *AgentClient) DownloadArtifact(ctx context.Context, jobID, artifactID, destPath string, opts DownloadOptions) (*DownloadStats, error) {
	if !filepath.IsAbs(destPath) {
		return nil, errors.New("destination path must be absolute")
	}
	meta, err := c.GetArtifact(ctx, jobID, artifactID)
	if err != nil {
		return nil, err
	}
	if meta.Expired {
		return nil, &APIError{Status: 410, Code: "EXPIRED", Message: "Artifact has expired."}
	}
	chunk := opts.ChunkSize
	if chunk <= 0 {
		chunk = int64(workspace.DefaultChunkSize)
	}
	partial := opts.PartialPath
	if partial == "" {
		partial = destPath + ".part"
	}
	if err := os.MkdirAll(filepath.Dir(destPath), 0700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(partial), 0700); err != nil {
		return nil, err
	}
	var offset int64
	if info, err := os.Stat(partial); err == nil && info.Mode().IsRegular() {
		if info.Size() <= meta.Size {
			offset = info.Size()
		} else {
			_ = os.Remove(partial)
		}
	}
	stats := &DownloadStats{
		Artifact:    *meta,
		ResumedFrom: offset,
	}

	f, err := os.OpenFile(partial, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return stats, err
	}
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		_ = f.Close()
		return stats, err
	}

	if meta.Size == 0 {
		// Still perform an authenticated content request so 410/403/404 are enforced.
		_, _, rerr := c.ReadArtifactRange(ctx, jobID, artifactID, 0, -1)
		if rerr != nil {
			_ = f.Close()
			return stats, rerr
		}
		stats.ChunksFetched++
	} else {
		for offset < meta.Size {
			if err := ctx.Err(); err != nil {
				_ = f.Close()
				return stats, err
			}
			end := min(offset+chunk-1, meta.Size-1)
			data, hdrSHA, rerr := c.ReadArtifactRange(ctx, jobID, artifactID, offset, end)
			if rerr != nil {
				_ = f.Close()
				return stats, rerr
			}
			if hdrSHA != "" && hdrSHA != meta.SHA256 {
				_ = f.Close()
				return stats, errors.New("artifact digest changed during download")
			}
			want := end - offset + 1
			if int64(len(data)) != want {
				_ = f.Close()
				return stats, ErrUnavailable
			}
			if _, werr := f.Write(data); werr != nil {
				_ = f.Close()
				return stats, werr
			}
			offset += int64(len(data))
			stats.BytesFetched += int64(len(data))
			stats.ChunksFetched++
			if opts.HookAfterChunk != nil {
				if herr := opts.HookAfterChunk(offset); herr != nil {
					_ = f.Sync()
					_ = f.Close()
					return stats, herr
				}
			}
		}
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return stats, err
	}
	// Verify full content length and SHA-256 before publishing destPath.
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		_ = f.Close()
		return stats, err
	}
	h := sha256.New()
	n, err := io.CopyBuffer(h, f, make([]byte, 32*1024))
	_ = f.Close()
	if err != nil {
		return stats, err
	}
	gotSHA := hex.EncodeToString(h.Sum(nil))
	if n != meta.Size || gotSHA != meta.SHA256 {
		_ = os.Remove(partial)
		return stats, workspace.ErrIntegrity
	}
	// Atomically publish to destPath without buffering content in RAM.
	if err := os.Rename(partial, destPath); err != nil {
		// On Windows os.Rename fails if destination already exists or crosses volumes.
		_ = os.Remove(destPath)
		if rerr := os.Rename(partial, destPath); rerr != nil {
			if cerr := copyFileAtomic(partial, destPath); cerr != nil {
				return stats, cerr
			}
			_ = os.Remove(partial)
		}
	}
	stats.VerifiedSHA256 = gotSHA
	return stats, nil
}

func copyFileAtomic(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	tmp, err := os.CreateTemp(filepath.Dir(dst), ".artifact-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	ok := false
	defer func() {
		_ = tmp.Close()
		if !ok {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := io.CopyBuffer(tmp, in, make([]byte, 32*1024)); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, dst); err != nil {
		_ = os.Remove(dst)
		if err2 := os.Rename(tmpPath, dst); err2 != nil {
			return err2
		}
	}
	ok = true
	return nil
}

// FetchTestReport locates the test-report.json artifact for a job (and optional
// historical attempt_id), verifies its SHA-256 while downloading, and decodes
// the structured gotest.Report.
func (c *AgentClient) FetchTestReport(ctx context.Context, jobID, attemptID string) (*gotest.Report, *ArtifactInfo, error) {
	list, err := c.ListArtifacts(ctx, jobID, ListArtifactsOptions{AttemptID: attemptID, Limit: 50})
	if err != nil {
		return nil, nil, err
	}
	var target *ArtifactInfo
	for i := range list.Artifacts {
		if list.Artifacts[i].Name == "test-report.json" {
			target = &list.Artifacts[i]
			break
		}
	}
	if target == nil {
		return nil, nil, &APIError{Status: 404, Code: "NOT_FOUND", Message: "test-report.json artifact not found for job " + jobID}
	}
	if target.Expired {
		return nil, target, &APIError{Status: 410, Code: "EXPIRED", Message: "test-report.json artifact has expired."}
	}
	raw, hdrSHA, err := c.ReadArtifactRange(ctx, jobID, target.ArtifactID, 0, target.Size-1)
	if err != nil {
		return nil, target, err
	}
	sum := sha256.Sum256(raw)
	gotSHA := hex.EncodeToString(sum[:])
	if gotSHA != target.SHA256 || (hdrSHA != "" && hdrSHA != target.SHA256) {
		return nil, target, workspace.ErrIntegrity
	}
	var report gotest.Report
	if err := json.Unmarshal(raw, &report); err != nil {
		return nil, target, fmt.Errorf("invalid test-report.json: %w", err)
	}
	return &report, target, nil
}

// --- 6. Job cancellation, human approvals, and audit (Step 9) ---

type CancelJobResponse struct {
	JobID               string `json:"job_id"`
	State               string `json:"state"`
	Disposition         string `json:"disposition"`
	CancelPending       bool   `json:"cancel_pending"`
	CancellationOutcome string `json:"cancellation_outcome,omitempty"`
	Replayed            bool   `json:"replayed"`
}

func (c *AgentClient) CancelJob(ctx context.Context, jobID, idempotencyKey, reason string) (*CancelJobResponse, error) {
	reqBody := map[string]any{}
	if reason != "" {
		reqBody["reason"] = reason
	}
	var out CancelJobResponse
	if err := c.doJSON(ctx, "POST", "/v1/jobs/"+jobID+"/cancel", idempotencyKey, reqBody, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

type ApprovalSummary struct {
	FileCount   int      `json:"file_count"`
	TotalBytes  int64    `json:"total_bytes"`
	SampleFiles []string `json:"sample_files"`
}

type CreateApprovalRequest struct {
	Operation        string `json:"operation"`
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

type Approval struct {
	ApprovalID       string          `json:"approval_id"`
	Owner            string          `json:"owner"`
	RequesterSubject string          `json:"requester_subject"`
	Operation        string          `json:"operation"`
	State            string          `json:"state"`
	ProjectAlias     string          `json:"project_alias"`
	SnapshotID       string          `json:"snapshot_id"`
	ManifestDigest   string          `json:"manifest_digest"`
	ProfileID        string          `json:"profile_id"`
	ProfileVersion   uint32          `json:"profile_version"`
	ProfileRevision  string          `json:"profile_revision"`
	TargetOS         string          `json:"target_os"`
	TargetArch       string          `json:"target_arch"`
	CPUCores         uint32          `json:"cpu_cores"`
	MemoryMiB        uint32          `json:"memory_mib"`
	TimeoutSeconds   uint32          `json:"timeout_seconds"`
	SubmissionKey    string          `json:"submission_key"`
	Reason           string          `json:"reason,omitempty"`
	Summary          ApprovalSummary `json:"summary"`
	CreatedAt        time.Time       `json:"created_at"`
	ExpiresAt        time.Time       `json:"expires_at"`
	DecidedAt        *time.Time      `json:"decided_at,omitempty"`
	DecidedBy        string          `json:"decided_by,omitempty"`
	DecisionNote     string          `json:"decision_note,omitempty"`
	ConsumedJobID    string          `json:"consumed_job_id,omitempty"`
	ConsumedAt       *time.Time      `json:"consumed_at,omitempty"`
	Replayed         bool            `json:"replayed,omitempty"`
}

func (c *AgentClient) RequestApproval(ctx context.Context, idempotencyKey string, req CreateApprovalRequest) (*Approval, error) {
	if req.Operation == "" {
		req.Operation = "SUBMIT_GO_TEST"
	}
	var out Approval
	if err := c.doJSON(ctx, "POST", "/v1/approvals", idempotencyKey, req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *AgentClient) GetApproval(ctx context.Context, approvalID string) (*Approval, error) {
	var out Approval
	if err := c.doJSON(ctx, "GET", "/v1/approvals/"+approvalID, "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *AgentClient) ListApprovals(ctx context.Context, stateFilter string, limit int) ([]Approval, error) {
	params := url.Values{}
	if stateFilter != "" {
		params.Set("state", stateFilter)
	}
	if limit > 0 {
		params.Set("limit", strconv.Itoa(limit))
	}
	path := "/v1/approvals"
	if enc := params.Encode(); enc != "" {
		path += "?" + enc
	}
	var out struct {
		Approvals []Approval `json:"approvals"`
	}
	if err := c.doJSON(ctx, "GET", path, "", nil, &out); err != nil {
		return nil, err
	}
	return out.Approvals, nil
}

func (c *AgentClient) DecideApproval(ctx context.Context, approvalID, idempotencyKey, decision, note string) (*Approval, error) {
	reqBody := map[string]any{"decision": decision}
	if note != "" {
		reqBody["note"] = note
	}
	var out Approval
	if err := c.doJSON(ctx, "POST", "/v1/approvals/"+approvalID+"/decision", idempotencyKey, reqBody, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *AgentClient) RevokeApproval(ctx context.Context, approvalID, idempotencyKey, note string) (*Approval, error) {
	reqBody := map[string]any{}
	if note != "" {
		reqBody["note"] = note
	}
	var out Approval
	if err := c.doJSON(ctx, "POST", "/v1/approvals/"+approvalID+"/revoke", idempotencyKey, reqBody, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

type AuditEvent struct {
	ID           int64     `json:"id"`
	OccurredAt   time.Time `json:"occurred_at"`
	ActorType    string    `json:"actor_type"`
	Owner        string    `json:"owner"`
	Subject      string    `json:"subject"`
	Action       string    `json:"action"`
	ResourceID   string    `json:"resource_id"`
	Outcome      string    `json:"outcome"`
	Detail       string    `json:"detail,omitempty"`
	ProjectAlias string    `json:"project_alias,omitempty"`
	OperationID  string    `json:"operation_id,omitempty"`
	RequestID    string    `json:"request_id,omitempty"`
}

func (c *AgentClient) ListAuditEvents(ctx context.Context, action, subject string, limit int) ([]AuditEvent, error) {
	params := url.Values{}
	if action != "" {
		params.Set("action", action)
	}
	if subject != "" {
		params.Set("subject", subject)
	}
	if limit > 0 {
		params.Set("limit", strconv.Itoa(limit))
	}
	path := "/v1/audit-events"
	if enc := params.Encode(); enc != "" {
		path += "?" + enc
	}
	var out struct {
		Events []AuditEvent `json:"events"`
	}
	if err := c.doJSON(ctx, "GET", path, "", nil, &out); err != nil {
		return nil, err
	}
	return out.Events, nil
}
