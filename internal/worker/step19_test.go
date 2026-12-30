package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/checkpoint"
	"github.com/CinarAksoy/Compute-Fabric/internal/demo"
	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type step19UploadSession struct {
	uploadID       string
	manifestDigest string
	manifestSize   uint64
	segments       []*pb.CheckpointBlobDescriptor
}

type step19StoredCheckpoint struct {
	checkpointID   string
	manifestDigest string
	manifestSize   uint64
	segments       []*pb.CheckpointBlobDescriptor
}

type step19MockRPC struct {
	pb.WorkerServiceClient
	mu sync.Mutex

	accepts   []*pb.AcceptAttemptRequest
	declines  []*pb.RejectAttemptRequest
	reports   []*pb.ReportResultRequest
	begins    []*pb.BeginCheckpointRequest
	commits   []*pb.CommitCheckpointRequest
	callOrder []string

	nextUploadSeq     int
	nextCheckpointSeq int
	chunkSize         uint32
	inlineManifest    bool

	blobs             map[string][]byte
	uploadPartials    map[string]map[string][]byte
	uploads           map[string]*step19UploadSession
	checkpoints       map[string]*step19StoredCheckpoint
	uploadedBlobCalls map[string]int

	beginUploadFn func(int, *pb.BeginCheckpointUploadRequest) (*pb.BeginCheckpointUploadResponse, error)
	writeChunkFn  func(*pb.WriteCheckpointBlobChunkRequest) (*pb.WriteCheckpointBlobChunkResponse, error)
	tamperReadFn  func(sha string, offset uint64, data []byte) []byte
	acceptGrantMS uint32
}

func newStep19MockRPC() *step19MockRPC {
	return &step19MockRPC{
		chunkSize:         4096, // small chunk size so multi-chunk streaming is always exercised
		inlineManifest:    true,
		blobs:             map[string][]byte{},
		uploadPartials:    map[string]map[string][]byte{},
		uploads:           map[string]*step19UploadSession{},
		checkpoints:       map[string]*step19StoredCheckpoint{},
		uploadedBlobCalls: map[string]int{},
		acceptGrantMS:     30000,
	}
}

func step19Grant(ms uint32) *pb.LeaseGrant {
	return &pb.LeaseGrant{RemainingMs: ms, ExpiresAt: timestamppb.Now()}
}

func (m *step19MockRPC) AcceptAttempt(_ context.Context, r *pb.AcceptAttemptRequest, _ ...grpc.CallOption) (*pb.AcceptAttemptResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.callOrder = append(m.callOrder, "AcceptAttempt")
	m.accepts = append(m.accepts, proto.CloneOf(r))
	return &pb.AcceptAttemptResponse{Grant: step19Grant(m.acceptGrantMS)}, nil
}

func (m *step19MockRPC) RejectAttempt(_ context.Context, r *pb.RejectAttemptRequest, _ ...grpc.CallOption) (*pb.RejectAttemptResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.callOrder = append(m.callOrder, "RejectAttempt")
	m.declines = append(m.declines, proto.CloneOf(r))
	return &pb.RejectAttemptResponse{}, nil
}

func (m *step19MockRPC) RenewLease(_ context.Context, r *pb.RenewLeaseRequest, _ ...grpc.CallOption) (*pb.RenewLeaseResponse, error) {
	return &pb.RenewLeaseResponse{Grant: step19Grant(30000), RenewalSequence: r.RenewalSequence}, nil
}

func (m *step19MockRPC) ReportResult(_ context.Context, r *pb.ReportResultRequest, _ ...grpc.CallOption) (*pb.ReportResultResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.callOrder = append(m.callOrder, "ReportResult")
	m.reports = append(m.reports, proto.CloneOf(r))
	return &pb.ReportResultResponse{JobState: pb.JobState_JOB_STATE_SUCCEEDED, AttemptState: pb.AttemptState_ATTEMPT_STATE_SUCCEEDED}, nil
}

func (m *step19MockRPC) BeginCheckpoint(_ context.Context, r *pb.BeginCheckpointRequest, _ ...grpc.CallOption) (*pb.BeginCheckpointResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.callOrder = append(m.callOrder, "BeginCheckpoint")
	m.begins = append(m.begins, proto.CloneOf(r))
	return &pb.BeginCheckpointResponse{
		Grant:        step19Grant(25000),
		JobState:     pb.JobState_JOB_STATE_CHECKPOINTING,
		AttemptState: pb.AttemptState_ATTEMPT_STATE_CHECKPOINTING,
	}, nil
}

func (m *step19MockRPC) BeginCheckpointUpload(_ context.Context, r *pb.BeginCheckpointUploadRequest, _ ...grpc.CallOption) (*pb.BeginCheckpointUploadResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.callOrder = append(m.callOrder, "BeginCheckpointUpload")
	m.nextUploadSeq++
	if m.beginUploadFn != nil {
		return m.beginUploadFn(m.nextUploadSeq, r)
	}
	uploadID := fmt.Sprintf("CU%d", m.nextUploadSeq)
	sess := &step19UploadSession{
		uploadID:       uploadID,
		manifestDigest: r.ManifestDigest,
		manifestSize:   r.ManifestSize,
		segments:       append([]*pb.CheckpointBlobDescriptor(nil), r.Segments...),
	}
	m.uploads[uploadID] = sess
	m.uploadPartials[uploadID] = map[string][]byte{}

	var missing []*pb.CheckpointMissingBlob
	var reusedCount uint32
	var reusedBytes uint64
	checkBlob := func(sha string, size uint64) {
		if existing, ok := m.blobs[sha]; ok && uint64(len(existing)) == size {
			reusedCount++
			reusedBytes += size
			return
		}
		missing = append(missing, &pb.CheckpointMissingBlob{
			Sha256:          sha,
			Size:            size,
			ConfirmedOffset: 0,
		})
	}
	checkBlob(r.ManifestDigest, r.ManifestSize)
	for _, seg := range r.Segments {
		checkBlob(seg.Sha256, seg.Size)
	}
	return &pb.BeginCheckpointUploadResponse{
		UploadId:        uploadID,
		MissingBlobs:    missing,
		ReusedBlobCount: reusedCount,
		ReusedBytes:     reusedBytes,
		ChunkSizeBytes:  m.chunkSize,
	}, nil
}

func (m *step19MockRPC) WriteCheckpointBlobChunk(_ context.Context, r *pb.WriteCheckpointBlobChunkRequest, _ ...grpc.CallOption) (*pb.WriteCheckpointBlobChunkResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.callOrder = append(m.callOrder, "WriteCheckpointBlobChunk")
	if m.writeChunkFn != nil {
		return m.writeChunkFn(r)
	}
	sess, ok := m.uploads[r.UploadId]
	if !ok {
		return nil, status.Error(codes.NotFound, "unknown upload session")
	}
	var expectedSize uint64
	if r.Sha256 == sess.manifestDigest {
		expectedSize = sess.manifestSize
	} else {
		found := false
		for _, s := range sess.segments {
			if s.Sha256 == r.Sha256 {
				expectedSize = s.Size
				found = true
				break
			}
		}
		if !found {
			return nil, status.Error(codes.InvalidArgument, "unexpected blob sha")
		}
	}
	buf := m.uploadPartials[r.UploadId][r.Sha256]
	if uint64(len(buf)) != r.Offset {
		return nil, status.Errorf(codes.FailedPrecondition, "offset mismatch: got %d want %d", r.Offset, len(buf))
	}
	buf = append(buf, r.Data...)
	m.uploadPartials[r.UploadId][r.Sha256] = buf
	m.uploadedBlobCalls[r.Sha256]++
	complete := uint64(len(buf)) == expectedSize
	if complete {
		sum := sha256.Sum256(buf)
		if hex.EncodeToString(sum[:]) != r.Sha256 {
			return nil, status.Error(codes.InvalidArgument, "blob digest mismatch")
		}
		m.blobs[r.Sha256] = append([]byte(nil), buf...)
	}
	return &pb.WriteCheckpointBlobChunkResponse{
		UploadId:        r.UploadId,
		Sha256:          r.Sha256,
		ConfirmedOffset: uint64(len(buf)),
		Complete:        complete,
	}, nil
}

func (m *step19MockRPC) CommitCheckpoint(_ context.Context, r *pb.CommitCheckpointRequest, _ ...grpc.CallOption) (*pb.CommitCheckpointResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.callOrder = append(m.callOrder, "CommitCheckpoint")
	m.commits = append(m.commits, proto.CloneOf(r))
	m.nextCheckpointSeq++
	cpID := fmt.Sprintf("C%d", m.nextCheckpointSeq)
	storageMode := pb.CheckpointStorageMode_CHECKPOINT_STORAGE_MODE_LOCAL_ONLY
	portable := false
	if r.GetCheckpointUploadId() != "" {
		sess, ok := m.uploads[r.GetCheckpointUploadId()]
		if !ok {
			return nil, status.Error(codes.FailedPrecondition, "upload session not found")
		}
		storageMode = pb.CheckpointStorageMode_CHECKPOINT_STORAGE_MODE_DURABLE_CONTROLLER
		portable = r.GetPortable()
		m.checkpoints[cpID] = &step19StoredCheckpoint{
			checkpointID:   cpID,
			manifestDigest: sess.manifestDigest,
			manifestSize:   sess.manifestSize,
			segments:       append([]*pb.CheckpointBlobDescriptor(nil), sess.segments...),
		}
	}
	return &pb.CommitCheckpointResponse{
		JobState:     pb.JobState_JOB_STATE_PAUSED,
		AttemptState: pb.AttemptState_ATTEMPT_STATE_CHECKPOINTED,
		Checkpoint: &pb.CheckpointRef{
			CheckpointId:     cpID,
			JobId:            r.Attempt.JobId,
			SourceAttemptId:  r.Attempt.AttemptId,
			DeviceId:         "W1",
			FormatVersion:    r.Manifest.FormatVersion,
			RuntimeVersion:   r.Manifest.RuntimeVersion,
			ProcessedRecords: r.Manifest.ProcessedRecords,
			TotalRecords:     r.Manifest.TotalRecords,
			InputDigest:      r.Manifest.InputDigest,
			ManifestDigest:   r.Manifest.ManifestDigest,
			Generation:       uint32(m.nextCheckpointSeq),
			StorageMode:      &storageMode,
			Portable:         &portable,
		},
	}, nil
}

func (m *step19MockRPC) ReadCheckpointManifest(_ context.Context, r *pb.ReadCheckpointManifestRequest, _ ...grpc.CallOption) (*pb.ReadCheckpointManifestResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.callOrder = append(m.callOrder, "ReadCheckpointManifest")
	stored, ok := m.checkpoints[r.CheckpointId]
	if !ok {
		return nil, status.Error(codes.NotFound, "checkpoint not found")
	}
	resp := &pb.ReadCheckpointManifestResponse{
		CheckpointId:   stored.checkpointID,
		ManifestDigest: stored.manifestDigest,
		ManifestSize:   stored.manifestSize,
		Segments:       stored.segments,
	}
	if m.inlineManifest {
		if raw, ok := m.blobs[stored.manifestDigest]; ok {
			resp.ManifestJson = append([]byte(nil), raw...)
		}
	}
	return resp, nil
}

func (m *step19MockRPC) ReadCheckpointBlobChunk(_ context.Context, r *pb.ReadCheckpointBlobChunkRequest, _ ...grpc.CallOption) (*pb.ReadCheckpointBlobChunkResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.callOrder = append(m.callOrder, "ReadCheckpointBlobChunk")
	raw, ok := m.blobs[r.Sha256]
	if !ok {
		return nil, status.Error(codes.NotFound, "blob not found")
	}
	total := uint64(len(raw))
	if r.Offset > total {
		return nil, status.Error(codes.InvalidArgument, "offset out of range")
	}
	maxBytes := uint64(r.MaxBytes)
	if maxBytes == 0 || maxBytes > uint64(m.chunkSize) {
		maxBytes = uint64(m.chunkSize)
	}
	end := min(r.Offset+maxBytes, total)
	data := append([]byte(nil), raw[r.Offset:end]...)
	if m.tamperReadFn != nil {
		data = m.tamperReadFn(r.Sha256, r.Offset, data)
	}
	return &pb.ReadCheckpointBlobChunkResponse{
		Data:       data,
		Offset:     r.Offset,
		NextOffset: end,
		TotalSize:  total,
		Eof:        end >= total,
	}, nil
}

func step19BuildBatch(t *testing.T, dir string) string {
	t.Helper()
	name := "batch"
	if runtime.GOOS == "windows" {
		name = "batch.exe"
	}
	exe := filepath.Join(dir, name)
	cmd := exec.Command("go", "build", "-o", exe, "./cmd/batch")
	cmd.Dir = "../.."
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build batch: %v %s", err, out)
	}
	return exe
}

func step19NewWorker(t *testing.T, device string, rpc pb.WorkerServiceClient, batchExe string) *Worker {
	t.Helper()
	dir := t.TempDir()
	w := &Worker{
		Client:              rpc,
		Runner:              execution.Runner{State: dir, Workspace: dir, Executable: batchExe},
		Device:              device,
		BatchExecutable:     batchExe,
		Expires:             time.Now().Add(time.Hour),
		DisableStatusWriter: true,
		kick:                make(chan struct{}, 1),
	}
	w.connected.Store(true)
	w.lastHeartbeat.Store(int64(execution.Clock()))
	w.pauseTarget.Store("")
	w.cancelTarget.Store("")
	w.containerCaps.Store((*pb.ContainerCapabilities)(nil))
	w.initLocalControl()
	return w
}

func step19BatchOffer(attemptID string, fence uint64, total string, migratable bool, resume *pb.CheckpointRef) *pb.WorkOffer {
	cpPol := &pb.CheckpointPolicy{Version: 1, FormatVersion: 1, RuntimeVersion: 1}
	if migratable {
		cpPol.Migratable = proto.Bool(true)
	}
	return &pb.WorkOffer{
		Attempt: &pb.AttemptRef{JobId: "J1", AttemptId: attemptID, FencingToken: fence},
		Offer:   step19Grant(10000),
		Job: &pb.JobSpec{
			CommandId:        "batch",
			WorkspaceId:      "demo",
			Arguments:        []string{total},
			TimeoutSeconds:   300,
			Requirements:     &pb.CpuRequirements{LogicalCpuCores: 1, MemoryMib: 64, Os: pb.OperatingSystem_OPERATING_SYSTEM_ANY, Architecture: pb.Architecture_ARCHITECTURE_ANY},
			RetryPolicy:      &pb.RetryPolicy{MaxExecutionAttempts: 1},
			CheckpointPolicy: cpPol,
		},
		ResumeCheckpoint: resume,
	}
}

func step19Await(t *testing.T, desc string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func step19RunUntilCheckpoint(t *testing.T, w *Worker, offer *pb.WorkOffer, barrierRecord string) {
	t.Helper()
	readyPath := filepath.Join(w.Runner.State, "ready-"+offer.Attempt.AttemptId)
	releasePath := filepath.Join(w.Runner.State, "release-"+offer.Attempt.AttemptId)
	w.BatchExtraArgs = []string{
		"--barrier-record", barrierRecord,
		"--barrier-ready", readyPath,
		"--barrier-release", releasePath,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.handle(context.Background(), offer, execution.Clock())
	}()
	step19Await(t, "barrier "+barrierRecord+" reached", 10*time.Second, func() bool {
		_, err := os.Stat(readyPath)
		return err == nil
	})
	// Request manual pause via heartbeat target mechanism, wait for checkpoint.request, then release barrier.
	w.pauseTarget.Store(attemptKey(offer.Attempt))
	reqFile := filepath.Join(w.Runner.Workspace, "jobs", offer.Attempt.JobId, "attempts", offer.Attempt.AttemptId, "checkpoint.request")
	step19Await(t, "checkpoint.request written", 5*time.Second, func() bool {
		_, err := os.Stat(reqFile)
		return err == nil
	})
	if err := os.WriteFile(releasePath, []byte("go"), 0600); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatalf("attempt %s did not finish checkpoint exit", offer.Attempt.AttemptId)
	}
	w.pauseTarget.Store("")
	w.BatchExtraArgs = nil
}

func TestStep19AdvertisesCheckpointMigrationVersion(t *testing.T) {
	dir := t.TempDir()
	batchExe := step19BuildBatch(t, dir)

	wWithBatch := step19NewWorker(t, "W1", newStep19MockRPC(), batchExe)
	caps := wWithBatch.capabilities()
	if caps.GetCheckpoint() == nil {
		t.Fatal("expected checkpoint capabilities when batch executable is configured")
	}
	if caps.Checkpoint.Version != scheduler.CheckpointMigrationVersion {
		t.Fatalf("expected checkpoint version %d, got %d", scheduler.CheckpointMigrationVersion, caps.Checkpoint.Version)
	}
	if caps.Checkpoint.FormatVersion != scheduler.CheckpointFormatVersion || caps.Checkpoint.RuntimeVersion != scheduler.CheckpointRuntimeVersion {
		t.Fatalf("unexpected format/runtime versions: %+v", caps.Checkpoint)
	}

	wNoBatch := step19NewWorker(t, "W1", newStep19MockRPC(), batchExe)
	wNoBatch.BatchExecutable = ""
	if wNoBatch.capabilities().GetCheckpoint() != nil {
		t.Fatal("expected nil checkpoint capabilities when batch executable is unset")
	}
}

func TestStep19IncrementalMultiGenerationUploadDedup(t *testing.T) {
	binDir := t.TempDir()
	batchExe := step19BuildBatch(t, binDir)
	rpc := newStep19MockRPC()
	w1 := step19NewWorker(t, "W1", rpc, batchExe)

	// Gen 1: pause at record 300 of 1000 -> uploads gen-1 manifest + seg1.
	offer1 := step19BatchOffer("A1", 1, "1000", true, nil)
	step19RunUntilCheckpoint(t, w1, offer1, "300")

	if len(rpc.commits) != 1 {
		t.Fatalf("expected 1 commit after gen 1, got %d", len(rpc.commits))
	}
	c1 := rpc.commits[0]
	if c1.GetCheckpointUploadId() != "CU1" || !c1.GetPortable() {
		t.Fatalf("expected durable portable commit CU1, got upload_id=%q portable=%v", c1.GetCheckpointUploadId(), c1.GetPortable())
	}
	seg1SHA := rpc.uploads["CU1"].segments[0].Sha256
	seg1CallsAfterGen1 := rpc.uploadedBlobCalls[seg1SHA]
	if seg1CallsAfterGen1 == 0 {
		t.Fatal("expected seg1 to be uploaded during gen 1")
	}

	// Gen 2: resume from C1 on W1 and pause at record 700 -> seg1 already exists on Controller,
	// so BeginCheckpointUpload omits seg1 from MissingBlobs and Worker must NOT re-upload seg1.
	mode := pb.CheckpointStorageMode_CHECKPOINT_STORAGE_MODE_DURABLE_CONTROLLER
	portable := true
	resumeC1 := &pb.CheckpointRef{
		CheckpointId:     "C1",
		JobId:            "J1",
		SourceAttemptId:  "A1",
		DeviceId:         "W1",
		FormatVersion:    1,
		RuntimeVersion:   1,
		ProcessedRecords: 300,
		TotalRecords:     1000,
		InputDigest:      demo.BatchInputDigest(1000),
		ManifestDigest:   c1.Manifest.ManifestDigest,
		Generation:       1,
		StorageMode:      &mode,
		Portable:         &portable,
	}
	offer2 := step19BatchOffer("A2", 2, "1000", true, resumeC1)
	step19RunUntilCheckpoint(t, w1, offer2, "700")

	if len(rpc.commits) != 2 {
		t.Fatalf("expected 2 commits after gen 2, got %d", len(rpc.commits))
	}
	c2 := rpc.commits[1]
	if c2.GetCheckpointUploadId() != "CU2" || !c2.GetPortable() {
		t.Fatalf("expected durable portable commit CU2, got upload_id=%q portable=%v", c2.GetCheckpointUploadId(), c2.GetPortable())
	}
	if len(rpc.uploads["CU2"].segments) != 2 {
		t.Fatalf("expected 2 segments in gen-2 upload manifest, got %d", len(rpc.uploads["CU2"].segments))
	}
	if rpc.uploadedBlobCalls[seg1SHA] != seg1CallsAfterGen1 {
		t.Fatalf("seg1 was re-uploaded in gen 2: gen1 calls=%d total calls=%d", seg1CallsAfterGen1, rpc.uploadedBlobCalls[seg1SHA])
	}
	seg2SHA := rpc.uploads["CU2"].segments[1].Sha256
	if rpc.uploadedBlobCalls[seg2SHA] == 0 {
		t.Fatal("expected seg2 to be uploaded in gen 2")
	}
}

func TestStep19UploadFailureDegradesSafelyToLocalOnly(t *testing.T) {
	binDir := t.TempDir()
	batchExe := step19BuildBatch(t, binDir)

	t.Run("quota_error_falls_back_to_local_only", func(t *testing.T) {
		rpc := newStep19MockRPC()
		rpc.beginUploadFn = func(int, *pb.BeginCheckpointUploadRequest) (*pb.BeginCheckpointUploadResponse, error) {
			return nil, status.Error(codes.ResourceExhausted, "durable checkpoint quota exceeded")
		}
		w1 := step19NewWorker(t, "W1", rpc, batchExe)
		step19RunUntilCheckpoint(t, w1, step19BatchOffer("A1", 1, "1000", true, nil), "300")

		if len(rpc.commits) != 1 {
			t.Fatalf("expected LOCAL_ONLY fallback commit, got %d commits", len(rpc.commits))
		}
		c := rpc.commits[0]
		if c.CheckpointUploadId != nil || c.Portable != nil {
			t.Fatalf("expected LOCAL_ONLY commit with nil upload_id/portable, got upload_id=%v portable=%v", c.CheckpointUploadId, c.Portable)
		}
		if c.Manifest.ProcessedRecords != 300 {
			t.Fatalf("expected 300 processed records preserved, got %d", c.Manifest.ProcessedRecords)
		}
		// Local verified manifest and segment must remain intact on disk.
		jobDir, err := checkpoint.JobDir(w1.Runner.Workspace, "J1")
		if err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := checkpoint.VerifyManifest(jobDir, "manifests", "gen-1.json", checkpoint.Binding{
			FormatVersion:  1,
			RuntimeVersion: 1,
			JobID:          "J1",
			DeviceID:       "W1",
			TotalRecords:   1000,
			InputDigest:    demo.BatchInputDigest(1000),
			ManifestDigest: c.Manifest.ManifestDigest,
			Generation:     1,
		}); err != nil {
			t.Fatalf("local checkpoint damaged after upload failure fallback: %v", err)
		}
	})

	t.Run("chunk_failure_falls_back_to_local_only", func(t *testing.T) {
		rpc := newStep19MockRPC()
		rpc.writeChunkFn = func(*pb.WriteCheckpointBlobChunkRequest) (*pb.WriteCheckpointBlobChunkResponse, error) {
			return nil, status.Error(codes.PermissionDenied, "upload aborted")
		}
		w1 := step19NewWorker(t, "W1", rpc, batchExe)
		step19RunUntilCheckpoint(t, w1, step19BatchOffer("A1", 1, "1000", true, nil), "300")

		if len(rpc.commits) != 1 {
			t.Fatalf("expected LOCAL_ONLY fallback commit, got %d commits", len(rpc.commits))
		}
		if rpc.commits[0].CheckpointUploadId != nil || rpc.commits[0].Portable != nil {
			t.Fatalf("expected nil upload_id/portable on chunk failure fallback, got %+v", rpc.commits[0])
		}
	})
}

func TestStep19CrossDeviceRestoreDownloadVerifyAndComplete(t *testing.T) {
	binDir := t.TempDir()
	batchExe := step19BuildBatch(t, binDir)

	for _, inlineManifest := range []bool{true, false} {
		name := "inline_manifest"
		if !inlineManifest {
			name = "streamed_manifest"
		}
		t.Run(name, func(t *testing.T) {
			rpc := newStep19MockRPC()
			rpc.inlineManifest = inlineManifest

			// 1. W1 runs records 1..400 and uploads durable checkpoint C1.
			w1 := step19NewWorker(t, "W1", rpc, batchExe)
			step19RunUntilCheckpoint(t, w1, step19BatchOffer("A1", 1, "1000", true, nil), "400")
			if len(rpc.commits) != 1 || rpc.commits[0].GetCheckpointUploadId() == "" {
				t.Fatalf("W1 durable checkpoint commit failed: %+v", rpc.commits)
			}
			manifestDigest := rpc.commits[0].Manifest.ManifestDigest

			// Reset callOrder before W2 handles the cross-device offer.
			rpc.mu.Lock()
			rpc.callOrder = nil
			rpc.mu.Unlock()

			// 2. W2 (fresh workspace, different device ID) restores from W1's C1 and finishes 401..1000.
			w2 := step19NewWorker(t, "W2", rpc, batchExe)
			mode := pb.CheckpointStorageMode_CHECKPOINT_STORAGE_MODE_DURABLE_CONTROLLER
			portable := true
			cpRef := &pb.CheckpointRef{
				CheckpointId:     "C1",
				JobId:            "J1",
				SourceAttemptId:  "A1",
				DeviceId:         "W1",
				FormatVersion:    1,
				RuntimeVersion:   1,
				ProcessedRecords: 400,
				TotalRecords:     1000,
				InputDigest:      demo.BatchInputDigest(1000),
				ManifestDigest:   manifestDigest,
				Generation:       1,
				StorageMode:      &mode,
				Portable:         &portable,
			}
			w2.handle(context.Background(), step19BatchOffer("A2", 2, "1000", true, cpRef), execution.Clock())

			// Verify pre-accept ordering: ReadCheckpointManifest and ReadCheckpointBlobChunk MUST happen BEFORE AcceptAttempt.
			readManifestIdx, readChunkIdx, acceptIdx := -1, -1, -1
			for i, op := range rpc.callOrder {
				switch op {
				case "ReadCheckpointManifest":
					if readManifestIdx == -1 {
						readManifestIdx = i
					}
				case "ReadCheckpointBlobChunk":
					readChunkIdx = i
				case "AcceptAttempt":
					if acceptIdx == -1 {
						acceptIdx = i
					}
				}
			}
			if readManifestIdx == -1 || readChunkIdx == -1 || acceptIdx == -1 {
				t.Fatalf("missing expected RPCs in call order: %v", rpc.callOrder)
			}
			if readManifestIdx >= acceptIdx || readChunkIdx >= acceptIdx {
				t.Fatalf("expected checkpoint download before AcceptAttempt, got order: %v", rpc.callOrder)
			}

			// Verify W2 finished cleanly with exit code 0 and exact reference digest.
			if len(rpc.declines) != 0 {
				t.Fatalf("unexpected declines on W2: %+v", rpc.declines)
			}
			if len(rpc.reports) != 1 || rpc.reports[0].Result.Outcome != pb.ResultOutcome_RESULT_OUTCOME_EXITED || rpc.reports[0].Result.GetExitCode() != 0 {
				t.Fatalf("expected successful completion report on W2, got %+v", rpc.reports)
			}
			var summary checkpoint.Summary
			if err := json.Unmarshal(rpc.reports[0].Result.Stdout.Data, &summary); err != nil {
				t.Fatalf("unmarshal batch summary: %v", err)
			}
			if summary.Status != "COMPLETED" || summary.ProcessedRecords != 1000 || summary.OutputDigest != demo.BatchReferenceDigest(1000) {
				t.Fatalf("unexpected W2 completion summary: %+v", summary)
			}
			// Verify W2 stamped final-manifest.json with W2 (not W1).
			jobDir2, err := checkpoint.JobDir(w2.Runner.Workspace, "J1")
			if err != nil {
				t.Fatal(err)
			}
			finalM, finalDigest, err := checkpoint.VerifyFinalOutput(jobDir2, checkpoint.Binding{
				FormatVersion:  1,
				RuntimeVersion: 1,
				JobID:          "J1",
				DeviceID:       "W2",
				TotalRecords:   1000,
				InputDigest:    demo.BatchInputDigest(1000),
			})
			if err != nil {
				t.Fatalf("W2 final output verification failed: %v", err)
			}
			if finalM.DeviceID != "W2" || finalDigest != demo.BatchReferenceDigest(1000) || len(finalM.Segments) != 2 {
				t.Fatalf("unexpected W2 final manifest: device=%s digest=%s segs=%d", finalM.DeviceID, finalDigest, len(finalM.Segments))
			}
		})
	}
}

func TestStep19TamperedCheckpointRejectsBeforeAcceptWithZeroResidue(t *testing.T) {
	binDir := t.TempDir()
	batchExe := step19BuildBatch(t, binDir)

	produceOnW1 := func(t *testing.T) (*step19MockRPC, *pb.CheckpointRef) {
		t.Helper()
		rpc := newStep19MockRPC()
		w1 := step19NewWorker(t, "W1", rpc, batchExe)
		step19RunUntilCheckpoint(t, w1, step19BatchOffer("A1", 1, "1000", true, nil), "400")
		if len(rpc.commits) != 1 {
			t.Fatalf("expected W1 commit, got %d", len(rpc.commits))
		}
		mode := pb.CheckpointStorageMode_CHECKPOINT_STORAGE_MODE_DURABLE_CONTROLLER
		portable := true
		cpRef := &pb.CheckpointRef{
			CheckpointId:     "C1",
			JobId:            "J1",
			SourceAttemptId:  "A1",
			DeviceId:         "W1",
			FormatVersion:    1,
			RuntimeVersion:   1,
			ProcessedRecords: 400,
			TotalRecords:     1000,
			InputDigest:      demo.BatchInputDigest(1000),
			ManifestDigest:   rpc.commits[0].Manifest.ManifestDigest,
			Generation:       1,
			StorageMode:      &mode,
			Portable:         &portable,
		}
		// Reset accept/decline counters before W2 test.
		rpc.mu.Lock()
		rpc.accepts = nil
		rpc.declines = nil
		rpc.callOrder = nil
		rpc.mu.Unlock()
		return rpc, cpRef
	}

	assertZeroTmpFiles := func(t *testing.T, workspace, jobID string) {
		t.Helper()
		segDir := filepath.Join(workspace, "jobs", jobID, "segments")
		entries, err := os.ReadDir(segDir)
		if os.IsNotExist(err) {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if strings.Contains(e.Name(), ".tmp") || strings.HasPrefix(e.Name(), ".seg-dl-") {
				t.Fatalf("residual temp file left in segments dir: %s", e.Name())
			}
		}
	}

	t.Run("tampered_segment_chunk_sha256_mismatch", func(t *testing.T) {
		rpc, cpRef := produceOnW1(t)
		segSHA := rpc.checkpoints["C1"].segments[0].Sha256
		rpc.tamperReadFn = func(sha string, offset uint64, data []byte) []byte {
			if sha == segSHA && offset == 0 && len(data) > 0 {
				data[0] ^= 0xff
			}
			return data
		}
		w2 := step19NewWorker(t, "W2", rpc, batchExe)
		w2.handle(context.Background(), step19BatchOffer("A2", 2, "1000", true, cpRef), execution.Clock())

		if len(rpc.accepts) != 0 {
			t.Fatalf("expected 0 AcceptAttempt calls on tampered chunk, got %d", len(rpc.accepts))
		}
		if len(rpc.declines) != 1 || rpc.declines[0].Reason != pb.DeclineReason_DECLINE_REASON_CHECKPOINT_UNAVAILABLE || !rpc.declines[0].GetConfirmedNeverLaunched() {
			t.Fatalf("expected CHECKPOINT_UNAVAILABLE decline before accept, got %+v", rpc.declines)
		}
		assertZeroTmpFiles(t, w2.Runner.Workspace, "J1")
	})

	t.Run("corrupted_record_line_caught_by_full_verify_manifest", func(t *testing.T) {
		rpc, cpRef := produceOnW1(t)
		// Craft a segment with a corrupted record value AND recomputed matching SHA-256 + manifest digest
		// so raw blob SHA-256 check passes, proving full checkpoint.VerifyManifest catches record tampering!
		origManifestBytes := rpc.blobs[cpRef.ManifestDigest]
		var m checkpoint.Manifest
		if err := json.Unmarshal(origManifestBytes, &m); err != nil {
			t.Fatal(err)
		}
		origSegBytes := append([]byte(nil), rpc.blobs[m.Segments[0].SHA256]...)
		// Flip one hex character in record 1's value while preserving byte length and newline.
		corruptSeg := append([]byte(nil), origSegBytes...)
		if corruptSeg[2] == 'a' {
			corruptSeg[2] = 'b'
		} else {
			corruptSeg[2] = 'a'
		}
		corruptSegSum := sha256.Sum256(corruptSeg)
		corruptSegSHA := hex.EncodeToString(corruptSegSum[:])
		m.Segments[0].SHA256 = corruptSegSHA

		corruptManifestBytes, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		corruptManifestSum := sha256.Sum256(corruptManifestBytes)
		corruptManifestSHA := hex.EncodeToString(corruptManifestSum[:])

		rpc.blobs[corruptSegSHA] = corruptSeg
		rpc.blobs[corruptManifestSHA] = corruptManifestBytes
		rpc.checkpoints["C1"] = &step19StoredCheckpoint{
			checkpointID:   "C1",
			manifestDigest: corruptManifestSHA,
			manifestSize:   uint64(len(corruptManifestBytes)),
			segments: []*pb.CheckpointBlobDescriptor{
				{Name: m.Segments[0].File, Sha256: corruptSegSHA, Size: uint64(len(corruptSeg))},
			},
		}
		cpRef.ManifestDigest = corruptManifestSHA

		w2 := step19NewWorker(t, "W2", rpc, batchExe)
		w2.handle(context.Background(), step19BatchOffer("A2", 2, "1000", true, cpRef), execution.Clock())

		if len(rpc.accepts) != 0 {
			t.Fatalf("expected 0 AcceptAttempt calls on corrupted record line, got %d", len(rpc.accepts))
		}
		if len(rpc.declines) != 1 || rpc.declines[0].Reason != pb.DeclineReason_DECLINE_REASON_CHECKPOINT_UNAVAILABLE || !rpc.declines[0].GetConfirmedNeverLaunched() {
			t.Fatalf("expected CHECKPOINT_UNAVAILABLE decline before accept, got %+v", rpc.declines)
		}
		assertZeroTmpFiles(t, w2.Runner.Workspace, "J1")
	})

	t.Run("non_portable_cross_device_checkpoint_declined_before_accept", func(t *testing.T) {
		rpc, cpRef := produceOnW1(t)
		localMode := pb.CheckpointStorageMode_CHECKPOINT_STORAGE_MODE_LOCAL_ONLY
		notPortable := false
		cpRef.StorageMode = &localMode
		cpRef.Portable = &notPortable

		w2 := step19NewWorker(t, "W2", rpc, batchExe)
		w2.handle(context.Background(), step19BatchOffer("A2", 2, "1000", true, cpRef), execution.Clock())

		if len(rpc.accepts) != 0 {
			t.Fatalf("expected 0 AcceptAttempt calls on non-portable checkpoint, got %d", len(rpc.accepts))
		}
		if len(rpc.declines) != 1 || rpc.declines[0].Reason != pb.DeclineReason_DECLINE_REASON_CHECKPOINT_UNAVAILABLE || !rpc.declines[0].GetConfirmedNeverLaunched() {
			t.Fatalf("expected CHECKPOINT_UNAVAILABLE decline, got %+v", rpc.declines)
		}
		assertZeroTmpFiles(t, w2.Runner.Workspace, "J1")
	})
}
