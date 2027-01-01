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

type traceCtxKey struct{}

// WithTraceID attaches a correlation trace ID (tr_<hex>) to ctx so every
// outgoing AgentClient request carries X-Fabric-Trace-Id.
func WithTraceID(ctx context.Context, traceID string) context.Context {
	return context.WithValue(ctx, traceCtxKey{}, traceID)
}

func traceIDFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(traceCtxKey{}).(string); ok {
		return v
	}
	return ""
}

// AgentClient provides typed, context-aware workspace snapshot, job submission,
// cancellation, approval, durable session, monitoring, and verified artifact
// retrieval operations for programmatic clients and the local MCP server.
type AgentClient struct {
	HTTP          *HTTP
	Token         string
	TokenProvider func() (string, error)
	ChunkSize     int
	TraceID       string
	SessionID     string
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
	tid := traceIDFromContext(ctx)
	if tid == "" {
		tid = c.TraceID
	}
	if tid != "" {
		req.Header.Set("X-Fabric-Trace-Id", tid)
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

type CommandWorkspace struct {
	CommandID   string `json:"command_id"`
	WorkspaceID string `json:"workspace_id"`
}

type GPUDeviceInfo struct {
	ID                          string `json:"id"`
	Runtime                     string `json:"runtime"`
	TotalVRAMMiB                uint32 `json:"total_vram_mib"`
	FreeVRAMMiB                 uint32 `json:"free_vram_mib"`
	AvailableVRAMMiB            uint32 `json:"available_vram_mib"`
	SampleAgeMS                 uint32 `json:"sample_age_ms"`
	ProcessMemoryQueryAvailable bool   `json:"process_memory_query_available"`
	CUDADriverVersion           uint32 `json:"cuda_driver_version"`
}

type GPUCapabilities struct {
	Version uint32          `json:"version"`
	Devices []GPUDeviceInfo `json:"devices"`
}

type CheckpointCapabilities struct {
	Version        uint32 `json:"version"`
	FormatVersion  uint32 `json:"format_version"`
	RuntimeVersion uint32 `json:"runtime_version"`
}

type DeviceCapabilities struct {
	OS                string                  `json:"os"`
	Architecture      string                  `json:"architecture"`
	LogicalCPUCores   uint32                  `json:"logical_cpu_cores"`
	MemoryMiB         uint32                  `json:"memory_mib"`
	SupportedCommands []CommandWorkspace      `json:"supported_commands,omitempty"`
	GPU               *GPUCapabilities        `json:"gpu,omitempty"`
	Checkpoint        *CheckpointCapabilities `json:"checkpoint,omitempty"`
	Workspace         *WorkspaceCapabilities  `json:"workspace,omitempty"`
	Container         *ContainerCapabilities  `json:"container,omitempty"`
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

type SubmitJobOptions struct {
	ApprovalID string
	SessionID  string
	TraceID    string
}

func (c *AgentClient) SubmitJob(ctx context.Context, idempotencyKey string, spec scheduler.Spec) (*SubmitJobResponse, error) {
	return c.SubmitJobWithOptions(ctx, idempotencyKey, spec, SubmitJobOptions{})
}

func (c *AgentClient) SubmitJobWithApproval(ctx context.Context, idempotencyKey string, spec scheduler.Spec, approvalID string) (*SubmitJobResponse, error) {
	return c.SubmitJobWithOptions(ctx, idempotencyKey, spec, SubmitJobOptions{ApprovalID: approvalID})
}

func (c *AgentClient) SubmitJobWithOptions(ctx context.Context, idempotencyKey string, spec scheduler.Spec, opts SubmitJobOptions) (*SubmitJobResponse, error) {
	headers := map[string]string{}
	if opts.ApprovalID != "" {
		headers["X-Fabric-Approval-Id"] = opts.ApprovalID
	}
	sid := opts.SessionID
	if sid == "" {
		sid = c.SessionID
	}
	if sid != "" {
		headers["X-Fabric-Session-Id"] = sid
	}
	if opts.TraceID != "" {
		headers["X-Fabric-Trace-Id"] = opts.TraceID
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
	SessionID      string
	TraceID        string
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
	return c.SubmitJobWithOptions(ctx, idempotencyKey, spec, SubmitJobOptions{
		ApprovalID: req.ApprovalID,
		SessionID:  req.SessionID,
		TraceID:    req.TraceID,
	})
}

type BatchRequest struct {
	Records        uint64
	CPUCores       uint32
	MemoryMiB      uint32
	TimeoutSeconds uint32
	Migratable     bool
	Retry          scheduler.Retry
	SessionID      string
	TraceID        string
}

func (c *AgentClient) SubmitBatch(ctx context.Context, idempotencyKey string, req BatchRequest) (*SubmitJobResponse, error) {
	cpus := req.CPUCores
	if cpus == 0 {
		cpus = 1
	}
	mem := req.MemoryMiB
	if mem == 0 {
		mem = 64
	}
	timeout := req.TimeoutSeconds
	if timeout == 0 {
		timeout = 300
	}
	retry := req.Retry
	if retry.Max == 0 {
		retry.Max = 1
	}
	spec := scheduler.Spec{
		Command:   "batch",
		Arguments: []string{strconv.FormatUint(req.Records, 10)},
		Workspace: "demo",
		Requirements: scheduler.Requirements{
			CPU:    cpus,
			Memory: mem,
			OS:     "ANY",
			Arch:   "ANY",
		},
		Timeout: timeout,
		Retry:   retry,
		Checkpoint: &scheduler.CheckpointPolicy{
			Version:        scheduler.CheckpointVersion,
			FormatVersion:  scheduler.CheckpointFormatVersion,
			RuntimeVersion: scheduler.CheckpointRuntimeVersion,
			Migratable:     req.Migratable,
		},
	}
	return c.SubmitJobWithOptions(ctx, idempotencyKey, spec, SubmitJobOptions{
		SessionID: req.SessionID,
		TraceID:   req.TraceID,
	})
}

type GPUDemoRequest struct {
	Elements       uint64
	Rounds         uint64
	MinVRAMMiB     uint32
	CPUCores       uint32
	MemoryMiB      uint32
	TimeoutSeconds uint32
	Retry          scheduler.Retry
	SessionID      string
	TraceID        string
}

func (c *AgentClient) SubmitGPUDemo(ctx context.Context, idempotencyKey string, req GPUDemoRequest) (*SubmitJobResponse, error) {
	cpus := req.CPUCores
	if cpus == 0 {
		cpus = 1
	}
	mem := req.MemoryMiB
	if mem == 0 {
		mem = 256
	}
	timeout := req.TimeoutSeconds
	if timeout == 0 {
		timeout = 60
	}
	vram := req.MinVRAMMiB
	if vram == 0 {
		vram = scheduler.MinGPUVRAM
	}
	retry := req.Retry
	if retry.Max == 0 {
		retry.Max = 1
	}
	spec := scheduler.Spec{
		Command:   "gpu_demo",
		Arguments: []string{strconv.FormatUint(req.Elements, 10), strconv.FormatUint(req.Rounds, 10)},
		Workspace: "demo",
		Requirements: scheduler.Requirements{
			CPU:    cpus,
			Memory: mem,
			OS:     "WINDOWS",
			Arch:   "AMD64",
			GPU: &scheduler.GPURequirements{
				Version: scheduler.GPUVersion,
				Runtime: scheduler.GPURuntime,
				MinVRAM: vram,
			},
		},
		Timeout: timeout,
		Retry:   retry,
	}
	return c.SubmitJobWithOptions(ctx, idempotencyKey, spec, SubmitJobOptions{
		SessionID: req.SessionID,
		TraceID:   req.TraceID,
	})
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

// JobResult mirrors the Controller Result schema. Stdout and Stderr are nil
// when OutputWithheld is true: read-only owner inspectors (audit:read or
// monitoring:read without jobs:admin) never receive another subject's output.
type JobResult struct {
	Outcome         string            `json:"outcome"`
	ExitCode        *int32            `json:"exit_code,omitempty"`
	LocalStopReason string            `json:"local_stop_reason,omitempty"`
	FailureDetail   string            `json:"failure_detail,omitempty"`
	Stdout          *CapturedOutput   `json:"stdout,omitempty"`
	Stderr          *CapturedOutput   `json:"stderr,omitempty"`
	OutputWithheld  bool              `json:"output_withheld,omitempty"`
	Artifacts       []ArtifactSummary `json:"artifacts,omitempty"`
}

type AttemptDetail struct {
	AttemptID            string     `json:"attempt_id"`
	WorkerID             string     `json:"worker_id"`
	FencingToken         string     `json:"fencing_token"`
	State                string     `json:"state"`
	LeaseExpiresAt       time.Time  `json:"lease_expires_at"`
	SelectedGPU          string     `json:"selected_gpu_id,omitempty"`
	ResumeCheckpoint     string     `json:"resume_checkpoint_id,omitempty"`
	CommittedCheckpoint  string     `json:"committed_checkpoint_id,omitempty"`
	MigratedFromDeviceID string     `json:"migrated_from_device_id,omitempty"`
	DeclineReason        string     `json:"decline_reason,omitempty"`
	DeclineDetail        string     `json:"decline_detail,omitempty"`
	ProfileRevision      string     `json:"profile_revision,omitempty"`
	ImageDigest          string     `json:"image_digest,omitempty"`
	Result               *JobResult `json:"result,omitempty"`
}

type SchedulingStatus struct {
	Code    string `json:"code"`
	Action  string `json:"action"`
	Message string `json:"message"`
}

type CheckpointInfo struct {
	CheckpointID     string `json:"checkpoint_id"`
	JobID            string `json:"job_id"`
	SourceAttemptID  string `json:"source_attempt_id"`
	DeviceID         string `json:"device_id"`
	FormatVersion    uint32 `json:"format_version"`
	RuntimeVersion   uint32 `json:"runtime_version"`
	ProcessedRecords uint64 `json:"processed_records"`
	TotalRecords     uint64 `json:"total_records"`
	InputDigest      string `json:"input_digest"`
	ManifestDigest   string `json:"manifest_digest"`
	Generation       uint32 `json:"generation"`
	StorageMode      string `json:"storage_mode,omitempty"`
	Portable         bool   `json:"portable,omitempty"`
	SourceOS         string `json:"source_os,omitempty"`
	SourceArch       string `json:"source_arch,omitempty"`
	DurableBlobCount int    `json:"durable_blob_count,omitempty"`
	DurableBytes     int64  `json:"durable_bytes,omitempty"`
}

type JobDetail struct {
	JobID                 string            `json:"job_id"`
	State                 string            `json:"state"`
	Spec                  scheduler.Spec    `json:"spec"`
	ExecutionAttemptsUsed int               `json:"execution_attempts_used"`
	PauseReason           string            `json:"pause_reason,omitempty"`
	PausePending          bool              `json:"pause_pending,omitempty"`
	ResumeEligible        *bool             `json:"resume_eligible,omitempty"`
	UnavailableReason     string            `json:"unavailable_reason,omitempty"`
	FailureDetail         string            `json:"failure_detail,omitempty"`
	ProjectAlias          string            `json:"project_alias,omitempty"`
	ApprovalID            string            `json:"approval_id,omitempty"`
	SessionID             string            `json:"session_id,omitempty"`
	TraceID               string            `json:"trace_id,omitempty"`
	CancelPending         bool              `json:"cancel_pending,omitempty"`
	CancellationOutcome   string            `json:"cancellation_outcome,omitempty"`
	SchedulingStatus      *SchedulingStatus `json:"scheduling_status,omitempty"`
	CurrentCheckpoint     *CheckpointInfo   `json:"current_checkpoint,omitempty"`
	LatestAttempt         *AttemptDetail    `json:"latest_attempt"`
}

type JobLatestAttemptSummary struct {
	AttemptID string `json:"attempt_id"`
	WorkerID  string `json:"worker_id"`
	State     string `json:"state"`
}

type JobSummary struct {
	JobID                 string                   `json:"job_id"`
	Subject               string                   `json:"subject"`
	CommandID             string                   `json:"command_id"`
	State                 string                   `json:"state"`
	ProjectAlias          string                   `json:"project_alias,omitempty"`
	SessionID             string                   `json:"session_id,omitempty"`
	TraceID               string                   `json:"trace_id,omitempty"`
	PauseReason           string                   `json:"pause_reason,omitempty"`
	PausePending          bool                     `json:"pause_pending,omitempty"`
	CancelPending         bool                     `json:"cancel_pending,omitempty"`
	ExecutionAttemptsUsed int                      `json:"execution_attempts_used"`
	CurrentCheckpoint     *CheckpointInfo          `json:"current_checkpoint,omitempty"`
	LatestAttempt         *JobLatestAttemptSummary `json:"latest_attempt"`
	CreatedAt             time.Time                `json:"created_at"`
	UpdatedAt             time.Time                `json:"updated_at"`
	CompletedAt           *time.Time               `json:"completed_at,omitempty"`
}

type JobList struct {
	Jobs       []JobSummary `json:"jobs"`
	NextCursor string       `json:"next_cursor,omitempty"`
}

type ListJobsOptions struct {
	State     string
	CommandID string
	Subject   string
	Limit     int
	Cursor    string
}

func (c *AgentClient) ListJobs(ctx context.Context, opts ListJobsOptions) (*JobList, error) {
	params := url.Values{}
	if opts.State != "" {
		params.Set("state", opts.State)
	}
	if opts.CommandID != "" {
		params.Set("command_id", opts.CommandID)
	}
	if opts.Subject != "" {
		params.Set("subject", opts.Subject)
	}
	if opts.Limit > 0 {
		params.Set("limit", strconv.Itoa(opts.Limit))
	}
	if opts.Cursor != "" {
		params.Set("cursor", opts.Cursor)
	}
	path := "/v1/jobs"
	if enc := params.Encode(); enc != "" {
		path += "?" + enc
	}
	var out JobList
	if err := c.doJSON(ctx, "GET", path, "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *AgentClient) GetJob(ctx context.Context, jobID string) (*JobDetail, error) {
	var out JobDetail
	if err := c.doJSON(ctx, "GET", "/v1/jobs/"+jobID, "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

type LiveOutputChunk struct {
	Seq       uint64 `json:"seq"`
	AttemptID string `json:"attempt_id"`
	Stream    string `json:"stream"`
	Data      []byte `json:"data"`
}

type LiveOutputPage struct {
	JobID          string            `json:"job_id"`
	Chunks         []LiveOutputChunk `json:"chunks"`
	NextSeq        uint64            `json:"next_seq"`
	Dropped        bool              `json:"dropped,omitempty"`
	OutputWithheld bool              `json:"output_withheld,omitempty"`
}

func (c *AgentClient) ReadJobOutput(ctx context.Context, jobID string, after uint64, waitMS int) (*LiveOutputPage, error) {
	params := url.Values{}
	if after > 0 {
		params.Set("after", strconv.FormatUint(after, 10))
	}
	if waitMS > 0 {
		params.Set("wait_ms", strconv.Itoa(waitMS))
	}
	path := "/v1/jobs/" + jobID + "/output"
	if enc := params.Encode(); enc != "" {
		path += "?" + enc
	}
	var out LiveOutputPage
	if err := c.doJSON(ctx, "GET", path, "", nil, &out); err != nil {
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
	tid := traceIDFromContext(ctx)
	if tid == "" {
		tid = c.TraceID
	}
	if tid != "" {
		req.Header.Set("X-Fabric-Trace-Id", tid)
	}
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
	maxRead := int64(scheduler.DefaultMaxArtifactBytes)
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
	SessionID    string    `json:"session_id,omitempty"`
	TraceID      string    `json:"trace_id,omitempty"`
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

// --- 7. Pause/Resume, Durable Agent Sessions, and Monitoring (Step 12) ---

type PauseJobResponse struct {
	JobID        string `json:"job_id"`
	State        string `json:"state"`
	PausePending bool   `json:"pause_pending"`
	Replayed     bool   `json:"replayed"`
}

func (c *AgentClient) PauseJob(ctx context.Context, jobID, idempotencyKey string) (*PauseJobResponse, error) {
	var out PauseJobResponse
	if err := c.doJSON(ctx, "POST", "/v1/jobs/"+jobID+"/pause", idempotencyKey, map[string]string{"mode": "CHECKPOINT"}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

type ResumeJobResponse struct {
	JobID    string `json:"job_id"`
	State    string `json:"state"`
	Replayed bool   `json:"replayed"`
}

func (c *AgentClient) ResumeJob(ctx context.Context, jobID, idempotencyKey string) (*ResumeJobResponse, error) {
	var out ResumeJobResponse
	if err := c.doJSON(ctx, "POST", "/v1/jobs/"+jobID+"/resume", idempotencyKey, map[string]any{}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

type CreateAgentSessionRequest struct {
	ProjectAlias     string         `json:"project_alias,omitempty"`
	StateJSON        map[string]any `json:"state_json,omitempty"`
	ExpiresInSeconds uint32         `json:"expires_in_seconds,omitempty"`
}

// UpdateAgentSessionRequest leaves state_json unchanged when StateJSON is nil.
// A non-nil empty map clears it to {}.
type UpdateAgentSessionRequest struct {
	ExpectedVersion  int            `json:"expected_version"`
	State            string         `json:"state,omitempty"`
	StateJSON        map[string]any `json:"state_json,omitempty"`
	ExtendTTLSeconds uint32         `json:"extend_ttl_seconds,omitempty"`
}

func (r UpdateAgentSessionRequest) MarshalJSON() ([]byte, error) {
	type plain UpdateAgentSessionRequest
	if r.StateJSON == nil {
		return json.Marshal(plain(r))
	}
	// omitempty drops empty maps, so send a non-nil StateJSON explicitly.
	return json.Marshal(struct {
		plain
		StateJSON map[string]any `json:"state_json"`
	}{plain(r), r.StateJSON})
}

type AgentSession struct {
	SessionID    string          `json:"session_id"`
	Owner        string          `json:"owner"`
	Subject      string          `json:"subject"`
	ProjectAlias string          `json:"project_alias,omitempty"`
	State        string          `json:"state"`
	StateJSON    json.RawMessage `json:"state_json"`
	Version      int             `json:"version"`
	CloseReason  string          `json:"close_reason,omitempty"`
	TraceID      string          `json:"trace_id,omitempty"`
	CreatedAt    time.Time       `json:"created_at"`
	UpdatedAt    time.Time       `json:"updated_at"`
	ExpiresAt    time.Time       `json:"expires_at"`
	ClosedAt     *time.Time      `json:"closed_at,omitempty"`
	Replayed     bool            `json:"replayed,omitempty"`
}

type SessionJobSummary struct {
	JobID                 string          `json:"job_id"`
	CommandID             string          `json:"command_id"`
	State                 string          `json:"state"`
	PauseReason           string          `json:"pause_reason,omitempty"`
	TraceID               string          `json:"trace_id,omitempty"`
	ExecutionAttemptsUsed int             `json:"execution_attempts_used"`
	CurrentCheckpoint     *CheckpointInfo `json:"current_checkpoint,omitempty"`
	CreatedAt             time.Time       `json:"created_at"`
	UpdatedAt             time.Time       `json:"updated_at"`
}

type UsageSummary struct {
	CallerReported   bool    `json:"caller_reported"`
	RecordsCount     int     `json:"records_count"`
	InputTokens      int64   `json:"input_tokens"`
	OutputTokens     int64   `json:"output_tokens"`
	EstimatedCostUSD float64 `json:"estimated_cost_usd"`
}

type UsageRecord struct {
	ID               int64     `json:"id"`
	SessionID        string    `json:"session_id"`
	JobID            string    `json:"job_id,omitempty"`
	TraceID          string    `json:"trace_id,omitempty"`
	Model            string    `json:"model"`
	InputTokens      int64     `json:"input_tokens"`
	OutputTokens     int64     `json:"output_tokens"`
	EstimatedCostUSD float64   `json:"estimated_cost_usd"`
	CallerReported   bool      `json:"caller_reported"`
	RecordedAt       time.Time `json:"recorded_at"`
}

type AgentSessionDetail struct {
	SessionID    string              `json:"session_id"`
	Owner        string              `json:"owner"`
	Subject      string              `json:"subject"`
	ProjectAlias string              `json:"project_alias,omitempty"`
	State        string              `json:"state"`
	StateJSON    json.RawMessage     `json:"state_json"`
	Version      int                 `json:"version"`
	CloseReason  string              `json:"close_reason,omitempty"`
	TraceID      string              `json:"trace_id,omitempty"`
	CreatedAt    time.Time           `json:"created_at"`
	UpdatedAt    time.Time           `json:"updated_at"`
	ExpiresAt    time.Time           `json:"expires_at"`
	ClosedAt     *time.Time          `json:"closed_at,omitempty"`
	Jobs         []SessionJobSummary `json:"jobs"`
	Approvals    []Approval          `json:"approvals"`
	Artifacts    []ArtifactInfo      `json:"artifacts"`
	UsageSummary UsageSummary        `json:"usage_summary"`
}

type RecordUsageRequest struct {
	JobID            string  `json:"job_id,omitempty"`
	Model            string  `json:"model"`
	InputTokens      int64   `json:"input_tokens"`
	OutputTokens     int64   `json:"output_tokens"`
	EstimatedCostUSD float64 `json:"estimated_cost_usd,omitempty"`
}

func (c *AgentClient) CreateAgentSession(ctx context.Context, idempotencyKey string, req CreateAgentSessionRequest) (*AgentSession, error) {
	headers := map[string]string{"X-Fabric-Idempotency-Key": idempotencyKey}
	var out AgentSession
	if err := c.doJSONWithHeaders(ctx, "POST", "/v1/agent-sessions", "", headers, req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *AgentClient) ListAgentSessions(ctx context.Context, subject, state string, limit int) ([]AgentSession, error) {
	params := url.Values{}
	if subject != "" {
		params.Set("subject", subject)
	}
	if state != "" {
		params.Set("state", state)
	}
	if limit > 0 {
		params.Set("limit", strconv.Itoa(limit))
	}
	path := "/v1/agent-sessions"
	if enc := params.Encode(); enc != "" {
		path += "?" + enc
	}
	var out struct {
		Sessions []AgentSession `json:"sessions"`
	}
	if err := c.doJSON(ctx, "GET", path, "", nil, &out); err != nil {
		return nil, err
	}
	return out.Sessions, nil
}

func (c *AgentClient) GetAgentSession(ctx context.Context, sessionID string) (*AgentSessionDetail, error) {
	var out AgentSessionDetail
	if err := c.doJSON(ctx, "GET", "/v1/agent-sessions/"+sessionID, "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *AgentClient) UpdateAgentSession(ctx context.Context, sessionID string, req UpdateAgentSessionRequest) (*AgentSession, error) {
	var out AgentSession
	if err := c.doJSON(ctx, "PATCH", "/v1/agent-sessions/"+sessionID, "", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *AgentClient) CloseAgentSession(ctx context.Context, sessionID, reason string) (*AgentSession, error) {
	var reqBody any
	if reason != "" {
		reqBody = map[string]string{"reason": reason}
	}
	var out AgentSession
	if err := c.doJSON(ctx, "POST", "/v1/agent-sessions/"+sessionID+"/close", "", reqBody, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *AgentClient) RecordSessionUsage(ctx context.Context, sessionID string, req RecordUsageRequest) (*UsageRecord, error) {
	var out UsageRecord
	if err := c.doJSON(ctx, "POST", "/v1/agent-sessions/"+sessionID+"/usage", "", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// RecoverActiveSession queries the Controller for the most recently updated
// ACTIVE or IDLE session of the authenticated subject (the Controller scopes an
// unfiltered list to the caller's own subject, even for owner-wide inspectors),
// optionally filtered by projectAlias, and returns its full detail including
// linked jobs and checkpoint state.
func (c *AgentClient) RecoverActiveSession(ctx context.Context, projectAlias string) (*AgentSessionDetail, error) {
	var best *AgentSession
	for _, state := range []string{"ACTIVE", "IDLE"} {
		sessions, err := c.ListAgentSessions(ctx, "", state, 25)
		if err != nil {
			return nil, err
		}
		for i := range sessions {
			s := &sessions[i]
			if s.State != state || (projectAlias != "" && s.ProjectAlias != projectAlias) {
				continue
			}
			if best == nil || s.UpdatedAt.After(best.UpdatedAt) {
				best = s
			}
		}
	}
	if best == nil {
		return nil, nil
	}
	return c.GetAgentSession(ctx, best.SessionID)
}

type MonitoringSummary struct {
	Window      string    `json:"window"`
	Subject     string    `json:"subject,omitempty"`
	GeneratedAt time.Time `json:"generated_at"`
	Devices     struct {
		Total  int `json:"total"`
		Active int `json:"active"`
		Fresh  int `json:"fresh"`
		Ready  int `json:"ready"`
		Busy   int `json:"busy"`
	} `json:"devices"`
	Queue struct {
		Queued        int `json:"queued"`
		Leased        int `json:"leased"`
		Running       int `json:"running"`
		Checkpointing int `json:"checkpointing"`
		Paused        int `json:"paused"`
	} `json:"queue"`
	Jobs struct {
		Total     int `json:"total"`
		Succeeded int `json:"succeeded"`
		Failed    int `json:"failed"`
		Lost      int `json:"lost"`
		Cancelled int `json:"cancelled"`
		Active    int `json:"active"`
	} `json:"jobs"`
	Interruptions struct {
		OwnerActivity              int   `json:"owner_activity"`
		ManualPause                int   `json:"manual_pause"`
		CheckpointsCommitted       int   `json:"checkpoints_committed"`
		CheckpointRecordsPreserved int64 `json:"checkpoint_records_preserved"`
	} `json:"interruptions"`
	LatenciesMS struct {
		QueueP50      int64 `json:"queue_p50"`
		QueueP95      int64 `json:"queue_p95"`
		StagingP50    int64 `json:"staging_p50"`
		StagingP95    int64 `json:"staging_p95"`
		RuntimeP50    int64 `json:"runtime_p50"`
		RuntimeP95    int64 `json:"runtime_p95"`
		CheckpointP50 int64 `json:"checkpoint_p50"`
		CheckpointP95 int64 `json:"checkpoint_p95"`
	} `json:"latencies_ms"`
	ComputeMS *struct {
		TotalRuntimeMS int64 `json:"total_runtime_ms"`
		CPURuntimeMS   int64 `json:"cpu_runtime_ms"`
		GPURuntimeMS   int64 `json:"gpu_runtime_ms"`
		WindowMS       int64 `json:"window_ms"`
	} `json:"compute_ms,omitempty"`
	Usage UsageSummary `json:"usage"`
}

type JobTelemetrySummary struct {
	WorkerID                   string `json:"worker_id,omitempty"`
	QueueMS                    int64  `json:"queue_ms"`
	StagingMS                  int64  `json:"staging_ms"`
	RuntimeMS                  int64  `json:"runtime_ms"`
	CheckpointMS               int64  `json:"checkpoint_ms"`
	OwnerActivityInterruptions int    `json:"owner_activity_interruptions"`
	ManualPauseInterruptions   int    `json:"manual_pause_interruptions"`
	CheckpointsCommitted       int    `json:"checkpoints_committed"`
	Retries                    int    `json:"retries"`
	ProcessedRecords           int64  `json:"processed_records"`
	TotalRecords               int64  `json:"total_records"`
	TerminalState              string `json:"terminal_state,omitempty"`
	ErrorCode                  string `json:"error_code,omitempty"`
}

type AttemptTimelineEntry struct {
	AttemptID     string     `json:"attempt_id"`
	WorkerID      string     `json:"worker_id"`
	State         string     `json:"state"`
	PauseReason   string     `json:"pause_reason,omitempty"`
	DeclineReason string     `json:"decline_reason,omitempty"`
	StagingMS     int64      `json:"staging_ms"`
	RuntimeMS     int64      `json:"runtime_ms"`
	CheckpointMS  int64      `json:"checkpoint_ms"`
	CreatedAt     time.Time  `json:"created_at"`
	StartedAt     *time.Time `json:"started_at,omitempty"`
	CompletedAt   *time.Time `json:"completed_at,omitempty"`
}

type JobTimeline struct {
	JobID       string                 `json:"job_id"`
	Owner       string                 `json:"owner"`
	Subject     string                 `json:"subject"`
	CommandID   string                 `json:"command_id"`
	State       string                 `json:"state"`
	SessionID   string                 `json:"session_id,omitempty"`
	TraceID     string                 `json:"trace_id,omitempty"`
	CreatedAt   time.Time              `json:"created_at"`
	UpdatedAt   time.Time              `json:"updated_at"`
	CompletedAt *time.Time             `json:"completed_at,omitempty"`
	Telemetry   JobTelemetrySummary    `json:"telemetry"`
	Attempts    []AttemptTimelineEntry `json:"attempts"`
	Checkpoints []CheckpointInfo       `json:"checkpoints"`
	Usage       []UsageRecord          `json:"usage"`
	AuditEvents []AuditEvent           `json:"audit_events"`
}

func (c *AgentClient) GetMonitoringSummary(ctx context.Context, window, subject string) (*MonitoringSummary, error) {
	params := url.Values{}
	if window != "" {
		params.Set("window", window)
	}
	if subject != "" {
		params.Set("subject", subject)
	}
	path := "/v1/monitoring/summary"
	if enc := params.Encode(); enc != "" {
		path += "?" + enc
	}
	var out MonitoringSummary
	if err := c.doJSON(ctx, "GET", path, "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *AgentClient) GetJobTimeline(ctx context.Context, jobID string) (*JobTimeline, error) {
	var out JobTimeline
	if err := c.doJSON(ctx, "GET", "/v1/monitoring/jobs/"+jobID+"/timeline", "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}
