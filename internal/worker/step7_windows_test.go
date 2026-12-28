//go:build windows

package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	"github.com/CinarAksoy/Compute-Fabric/internal/policy"
	"github.com/CinarAksoy/Compute-Fabric/internal/telemetry"
	"github.com/CinarAksoy/Compute-Fabric/internal/workspace"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type fakeWorkspaceController struct {
	pb.WorkerServiceClient
	mu             sync.Mutex
	manifest       workspace.Manifest
	manifestDigest string
	blobs          map[string][]byte
	declines       []*pb.RejectAttemptRequest
	results        []*pb.ReportResultRequest
	offerSent      atomic.Int32
	onManifest     func()
}

func (f *fakeWorkspaceController) Heartbeat(context.Context, *pb.HeartbeatRequest, ...grpc.CallOption) (*pb.HeartbeatResponse, error) {
	return &pb.HeartbeatResponse{RecordedAt: timestamppb.Now(), NextHeartbeatMs: 5000}, nil
}

func (f *fakeWorkspaceController) ClaimWork(context.Context, *pb.ClaimWorkRequest, ...grpc.CallOption) (*pb.ClaimWorkResponse, error) {
	if f.offerSent.Add(1) > 1 {
		return &pb.ClaimWorkResponse{Assignment: &pb.ClaimWorkResponse_NoWork{NoWork: &pb.NoWork{Reason: pb.NoWorkReason_NO_WORK_REASON_NO_ELIGIBLE_JOB, RetryAfterMs: 2000}}}, nil
	}
	return &pb.ClaimWorkResponse{Assignment: &pb.ClaimWorkResponse_Offer{Offer: &pb.WorkOffer{
		Attempt: &pb.AttemptRef{JobId: "J1", AttemptId: "A1", FencingToken: 1},
		Job: &pb.JobSpec{
			CommandId: "inventory", WorkspaceId: "demo", TimeoutSeconds: 60,
			Requirements: &pb.CpuRequirements{LogicalCpuCores: 1, MemoryMib: 64, Os: pb.OperatingSystem_OPERATING_SYSTEM_ANY, Architecture: pb.Architecture_ARCHITECTURE_ANY},
			RetryPolicy:  &pb.RetryPolicy{MaxExecutionAttempts: 1},
			Snapshot:     &pb.SnapshotRef{SnapshotId: "S1", ManifestDigest: f.manifestDigest},
		},
		Offer: &pb.LeaseGrant{ExpiresAt: timestamppb.New(time.Now().Add(10 * time.Second)), RemainingMs: 10000},
	}}}, nil
}

func (f *fakeWorkspaceController) AcceptAttempt(context.Context, *pb.AcceptAttemptRequest, ...grpc.CallOption) (*pb.AcceptAttemptResponse, error) {
	return &pb.AcceptAttemptResponse{Grant: &pb.LeaseGrant{ExpiresAt: timestamppb.New(time.Now().Add(30 * time.Second)), RemainingMs: 30000}}, nil
}

func (f *fakeWorkspaceController) RenewLease(_ context.Context, r *pb.RenewLeaseRequest, _ ...grpc.CallOption) (*pb.RenewLeaseResponse, error) {
	return &pb.RenewLeaseResponse{Grant: &pb.LeaseGrant{ExpiresAt: timestamppb.New(time.Now().Add(30 * time.Second)), RemainingMs: 30000}, RenewalSequence: r.RenewalSequence}, nil
}

func (f *fakeWorkspaceController) GetSnapshotManifest(context.Context, *pb.GetSnapshotManifestRequest, ...grpc.CallOption) (*pb.GetSnapshotManifestResponse, error) {
	if f.onManifest != nil {
		f.onManifest()
	}
	entries := make([]*pb.SnapshotFileEntry, 0, len(f.manifest.Files))
	var total uint64
	for _, fe := range f.manifest.Files {
		entries = append(entries, &pb.SnapshotFileEntry{Path: fe.Path, Size: uint64(fe.Size), Sha256: fe.SHA256})
		total += uint64(fe.Size)
	}
	return &pb.GetSnapshotManifestResponse{
		SnapshotId: "S1", ManifestVersion: 1, ManifestDigest: f.manifestDigest,
		TotalFiles: uint32(len(entries)), TotalBytes: total, Files: entries, NextOffset: uint32(len(entries)), Done: true,
	}, nil
}

func (f *fakeWorkspaceController) ReadSnapshotBlobChunk(_ context.Context, r *pb.ReadSnapshotBlobChunkRequest, _ ...grpc.CallOption) (*pb.ReadSnapshotBlobChunkResponse, error) {
	data := f.blobs[r.Sha256]
	end := min(int(r.Offset)+int(r.MaxBytes), len(data))
	chunk := data[r.Offset:end]
	return &pb.ReadSnapshotBlobChunkResponse{
		Data: chunk, Offset: r.Offset, NextOffset: uint64(end), TotalSize: uint64(len(data)), Eof: end >= len(data),
	}, nil
}

func (f *fakeWorkspaceController) RejectAttempt(_ context.Context, r *pb.RejectAttemptRequest, _ ...grpc.CallOption) (*pb.RejectAttemptResponse, error) {
	f.mu.Lock()
	f.declines = append(f.declines, r)
	f.mu.Unlock()
	return &pb.RejectAttemptResponse{JobState: pb.JobState_JOB_STATE_QUEUED, AttemptState: pb.AttemptState_ATTEMPT_STATE_DECLINED}, nil
}

func (f *fakeWorkspaceController) ReportResult(_ context.Context, r *pb.ReportResultRequest, _ ...grpc.CallOption) (*pb.ReportResultResponse, error) {
	f.mu.Lock()
	f.results = append(f.results, r)
	f.mu.Unlock()
	return &pb.ReportResultResponse{JobState: pb.JobState_JOB_STATE_FAILED, AttemptState: pb.AttemptState_ATTEMPT_STATE_FAILED}, nil
}

func buildTestBinary(t *testing.T, dir, name, pkg string) string {
	t.Helper()
	exe := filepath.Join(dir, name+".exe")
	cmd := exec.Command("go", "build", "-o", exe, pkg)
	cmd.Dir = "../.."
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build %s: %v %s", name, err, out)
	}
	return exe
}

func buildInventoryExe(t *testing.T, dir string) string {
	t.Helper()
	return buildTestBinary(t, dir, "inventory", "./cmd/inventory")
}

func makeSmallFakeManifest(t *testing.T) (workspace.Manifest, string, map[string][]byte) {
	t.Helper()
	data := []byte("package demo\n")
	sum := sha256.Sum256(data)
	sha := hex.EncodeToString(sum[:])
	m, _, digest, _, err := workspace.BuildCanonicalManifest([]workspace.FileEntry{
		{Path: "demo.go", Size: int64(len(data)), SHA256: sha},
	}, workspace.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	return m, digest, map[string][]byte{sha: data}
}

func TestWorkerStagingInterruptedByOwnerActivityDeclinesWithoutLaunch(t *testing.T) {
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "state")
	wsDir := filepath.Join(dir, "ws")
	_ = os.MkdirAll(stateDir, 0700)
	_ = os.MkdirAll(wsDir, 0700)
	sumExe := buildTestBinary(t, dir, "sum", "./cmd/sum")
	invExe := buildInventoryExe(t, dir)

	m, digest, blobs := makeSmallFakeManifest(t)
	var active atomic.Bool
	fc := &fakeWorkspaceController{
		manifest:       m,
		manifestDigest: digest,
		blobs:          blobs,
		onManifest: func() {
			// Owner returns mid-staging!
			active.Store(true)
			time.Sleep(150 * time.Millisecond)
		},
	}

	w := &Worker{
		Client:              fc,
		Runner:              execution.Runner{State: stateDir, Executable: sumExe, Workspace: wsDir},
		InventoryExecutable: invExe,
		Expires:             time.Now().Add(time.Hour),
		Device:              "W1",
		Idle:                &policy.IdleGate{Threshold: 100 * time.Millisecond},
		ActivityProbe: func() telemetry.Activity {
			if active.Load() {
				return telemetry.Activity{Valid: true, Idle: 0}
			}
			return telemetry.Activity{Valid: true, Idle: 5 * time.Second}
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		fc.mu.Lock()
		n := len(fc.declines)
		fc.mu.Unlock()
		if n > 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	<-done

	fc.mu.Lock()
	defer fc.mu.Unlock()
	if len(fc.declines) != 1 || !fc.declines[0].GetConfirmedNeverLaunched() || fc.declines[0].Reason != pb.DeclineReason_DECLINE_REASON_LOCAL_POLICY {
		t.Fatalf("expected pre-launch LOCAL_POLICY decline, got declines=%+v results=%+v", fc.declines, fc.results)
	}
	if len(fc.results) != 0 {
		t.Fatalf("process should never have launched, got results=%+v", fc.results)
	}
	// Attempt directory must be cleaned up.
	if _, err := os.Stat(filepath.Join(wsDir, "attempts", "A1")); !os.IsNotExist(err) {
		t.Fatalf("attempt directory not cleaned up after staging decline: %v", err)
	}
}

func TestWorkerArtifactUploadFailureReportsTransferFailedNotSucceeded(t *testing.T) {
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "state")
	wsDir := filepath.Join(dir, "ws")
	_ = os.MkdirAll(stateDir, 0700)
	_ = os.MkdirAll(wsDir, 0700)
	sumExe := buildTestBinary(t, dir, "sum", "./cmd/sum")
	invExe := buildInventoryExe(t, dir)

	m, digest, blobs := makeSmallFakeManifest(t)
	fc := &fakeWorkspaceController{manifest: m, manifestDigest: digest, blobs: blobs}

	w := &Worker{
		Client:                 fc,
		Runner:                 execution.Runner{State: stateDir, Executable: sumExe, Workspace: wsDir},
		InventoryExecutable:    invExe,
		HookFailArtifactUpload: true,
		Expires:                time.Now().Add(time.Hour),
		Device:                 "W1",
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		fc.mu.Lock()
		n := len(fc.results)
		fc.mu.Unlock()
		if n > 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	<-done

	fc.mu.Lock()
	defer fc.mu.Unlock()
	if len(fc.results) != 1 {
		t.Fatalf("expected 1 result, got %d", len(fc.results))
	}
	res := fc.results[0].Result
	if res.Outcome != pb.ResultOutcome_RESULT_OUTCOME_TRANSFER_FAILED || res.ExitCode != nil {
		t.Fatalf("expected TRANSFER_FAILED without exit code, got outcome=%v exit=%v", res.Outcome, res.ExitCode)
	}
	if res.GetFailureDetail() == "" {
		t.Fatal("expected failure_detail explaining transfer failure")
	}
}

func TestWorkerSecondAttemptStartsInCleanDirectory(t *testing.T) {
	ws := t.TempDir()
	aw1, err := prepareAttemptWorkspace(ws, "A1")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(aw1.Scratch, "leftover.txt"), []byte("dirty"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(aw1.Input, "old.go"), []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	aw2, err := prepareAttemptWorkspace(ws, "A2")
	if err != nil {
		t.Fatal(err)
	}
	if aw2.Root == aw1.Root {
		t.Fatal("attempt 2 reused attempt 1 directory")
	}
	for _, sub := range []string{aw2.Input, aw2.Scratch, aw2.Output} {
		entries, err := os.ReadDir(sub)
		if err != nil || len(entries) != 0 {
			t.Fatalf("attempt 2 directory %s not clean: entries=%d err=%v", sub, len(entries), err)
		}
	}
	aw1.Cleanup()
	aw2.Cleanup()
}
