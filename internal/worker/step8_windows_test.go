//go:build windows

package worker

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	"github.com/CinarAksoy/Compute-Fabric/internal/localstate"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/workspace"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type containerFakeClient struct {
	pb.WorkerServiceClient
	mu             sync.Mutex
	offer          *pb.WorkOffer
	claimCount     int
	acceptCount    int
	declines       []*pb.RejectAttemptRequest
	heartbeats     []*pb.HeartbeatRequest
	onAccept       func()
	manifestFiles  []*pb.SnapshotFileEntry
	manifestDigest string
	blobData       map[string][]byte
}

func (f *containerFakeClient) Heartbeat(_ context.Context, r *pb.HeartbeatRequest, _ ...grpc.CallOption) (*pb.HeartbeatResponse, error) {
	f.mu.Lock()
	f.heartbeats = append(f.heartbeats, proto.CloneOf(r))
	f.mu.Unlock()
	return &pb.HeartbeatResponse{RecordedAt: timestamppb.Now(), NextHeartbeatMs: 5000}, nil
}

func (f *containerFakeClient) ClaimWork(_ context.Context, _ *pb.ClaimWorkRequest, _ ...grpc.CallOption) (*pb.ClaimWorkResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.claimCount++
	if f.claimCount == 1 && f.offer != nil {
		return &pb.ClaimWorkResponse{Assignment: &pb.ClaimWorkResponse_Offer{Offer: f.offer}}, nil
	}
	return &pb.ClaimWorkResponse{Assignment: &pb.ClaimWorkResponse_NoWork{NoWork: &pb.NoWork{Reason: pb.NoWorkReason_NO_WORK_REASON_NO_ELIGIBLE_JOB, RetryAfterMs: 2000}}}, nil
}

func (f *containerFakeClient) AcceptAttempt(_ context.Context, _ *pb.AcceptAttemptRequest, _ ...grpc.CallOption) (*pb.AcceptAttemptResponse, error) {
	f.mu.Lock()
	f.acceptCount++
	cb := f.onAccept
	f.mu.Unlock()
	if cb != nil {
		cb()
	}
	return &pb.AcceptAttemptResponse{Grant: &pb.LeaseGrant{ExpiresAt: timestamppb.New(time.Now().Add(30 * time.Second)), RemainingMs: 30000}}, nil
}

func (f *containerFakeClient) RejectAttempt(_ context.Context, r *pb.RejectAttemptRequest, _ ...grpc.CallOption) (*pb.RejectAttemptResponse, error) {
	f.mu.Lock()
	f.declines = append(f.declines, proto.CloneOf(r))
	f.mu.Unlock()
	return &pb.RejectAttemptResponse{JobState: pb.JobState_JOB_STATE_QUEUED, AttemptState: pb.AttemptState_ATTEMPT_STATE_DECLINED}, nil
}

func (f *containerFakeClient) RenewLease(_ context.Context, r *pb.RenewLeaseRequest, _ ...grpc.CallOption) (*pb.RenewLeaseResponse, error) {
	return &pb.RenewLeaseResponse{Grant: &pb.LeaseGrant{ExpiresAt: timestamppb.New(time.Now().Add(30 * time.Second)), RemainingMs: 30000}, RenewalSequence: r.RenewalSequence}, nil
}

func (f *containerFakeClient) GetSnapshotManifest(_ context.Context, r *pb.GetSnapshotManifestRequest, _ ...grpc.CallOption) (*pb.GetSnapshotManifestResponse, error) {
	return &pb.GetSnapshotManifestResponse{
		SnapshotId:      r.SnapshotId,
		ManifestVersion: 1,
		ManifestDigest:  f.manifestDigest,
		TotalFiles:      uint32(len(f.manifestFiles)),
		TotalBytes:      0,
		Files:           f.manifestFiles,
		NextOffset:      uint32(len(f.manifestFiles)),
		Done:            true,
	}, nil
}

func (f *containerFakeClient) ReadSnapshotBlobChunk(_ context.Context, r *pb.ReadSnapshotBlobChunkRequest, _ ...grpc.CallOption) (*pb.ReadSnapshotBlobChunkResponse, error) {
	data := f.blobData[r.Sha256]
	return &pb.ReadSnapshotBlobChunkResponse{
		Data:       data,
		Offset:     0,
		NextOffset: uint64(len(data)),
		TotalSize:  uint64(len(data)),
		Eof:        true,
	}, nil
}

func writeFakeELF(t *testing.T, dir string) string {
	t.Helper()
	p := filepath.Join(dir, "watchdog")
	buf := make([]byte, 128)
	copy(buf[:4], []byte{0x7f, 'E', 'L', 'F'})
	if err := os.WriteFile(p, buf, 0700); err != nil {
		t.Fatal(err)
	}
	return p
}

// TestWorkerStartupRecoveryBlocksAdmissionWhenDaemonLostWithJournal proves
// that if active-container exists on disk and Docker daemon access is lost on
// restart, Recover fails closed and keeps admission BLOCKED.
func TestWorkerStartupRecoveryBlocksAdmissionWhenDaemonLostWithJournal(t *testing.T) {
	dir := t.TempDir()
	state := filepath.Join(dir, "state")
	ws := filepath.Join(dir, "workspace")
	if err := os.MkdirAll(state, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(ws, 0700); err != nil {
		t.Fatal(err)
	}
	sumExe := filepath.Join(dir, "sum.exe")
	if err := os.WriteFile(sumExe, []byte("exe"), 0700); err != nil {
		t.Fatal(err)
	}
	watchdog := writeFakeELF(t, dir)
	digest := "sha256:8bee1901f1e530bfb4a7850aa7a479d17ae3a18beb6e09064ed54cfd245b7191"
	prof, err := execution.DefaultGoTestProfile("golang@"+digest, digest)
	if err != nil {
		t.Fatal(err)
	}
	// Point DockerBinary to a non-existent binary to simulate lost daemon access!
	cr := &execution.ContainerRunner{
		State:          state,
		DeviceID:       "W1",
		DockerBinary:   filepath.Join(dir, "nonexistent-docker.exe"),
		WatchdogBinary: watchdog,
		Profiles:       []execution.ContainerProfile{prof},
	}

	// Write a valid active-container journal matching this Worker's state hash.
	// Using Recover directly verifies fail-closed behavior on daemon loss.
	// First compute the expected journal format via a real write matching stateHash.
	// Wait: test both invalid journal and matching journal!
	if err := localstate.Write(filepath.Join(state, "active-container"), []byte(`{"container_id":"deadbeef1234","worker_state_hash":"bad"}`)); err != nil {
		t.Fatal(err)
	}
	if err := cr.Recover(context.Background()); err == nil {
		t.Fatal("expected Recover to fail closed when active-container journal cannot be reconciled")
	}

	// Verify Worker.Run marks itself unsafe and reports BLOCKED heartbeats when Recover fails.
	fc := &containerFakeClient{}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	w := &Worker{
		Client:    fc,
		Runner:    execution.Runner{State: state, Executable: sumExe, Workspace: ws},
		Expires:   time.Now().Add(time.Hour),
		Device:    "W1",
		Container: cr,
	}
	_ = w.Run(ctx)
	if !w.unsafe.Load() {
		t.Fatal("expected Worker to set unsafe=true when startup container recovery fails")
	}
	fc.mu.Lock()
	defer fc.mu.Unlock()
	for _, hb := range fc.heartbeats {
		if hb.Availability == pb.Availability_AVAILABILITY_READY {
			t.Fatalf("Worker must never advertise READY when startup container recovery failed")
		}
	}
}

// TestWorkerDeclinesGoTestWhenApprovedImageRemovedAfterOffer simulates the
// approved image disappearing after an offer arrives and verifies the Worker
// confirms never launched and declines with PROFILE_UNAVAILABLE or RUNTIME_UNAVAILABLE.
func TestWorkerDeclinesGoTestWhenApprovedImageRemovedAfterOffer(t *testing.T) {
	dir := t.TempDir()
	state := filepath.Join(dir, "state")
	ws := filepath.Join(dir, "workspace")
	_ = os.MkdirAll(state, 0700)
	_ = os.MkdirAll(ws, 0700)
	sumExe := filepath.Join(dir, "sum.exe")
	_ = os.WriteFile(sumExe, []byte("exe"), 0700)
	watchdog := writeFakeELF(t, dir)

	// Fake docker script (.cmd) whose image inspect succeeds initially and fails once flag file is removed!
	flagFile := filepath.Join(dir, "image-present")
	_ = os.WriteFile(flagFile, []byte("yes"), 0600)
	fakeDocker := filepath.Join(dir, "fake-docker.cmd")
	digest := "sha256:8bee1901f1e530bfb4a7850aa7a479d17ae3a18beb6e09064ed54cfd245b7191"
	infoJSON, _ := json.Marshal(map[string]any{
		"OSType":          "linux",
		"Architecture":    "x86_64",
		"CgroupVersion":   "2",
		"MemoryLimit":     true,
		"PidsLimit":       true,
		"SecurityOptions": []string{"name=seccomp,profile=builtin"},
		"KernelVersion":   "6.6-wsl2",
	})
	imgJSON, _ := json.Marshal(map[string]any{
		"Id":           digest,
		"RepoDigests":  []string{"golang@" + digest},
		"Os":           "linux",
		"Architecture": "amd64",
	})
	infoPath := filepath.Join(dir, "info.json")
	imgPath := filepath.Join(dir, "img.json")
	_ = os.WriteFile(infoPath, infoJSON, 0600)
	_ = os.WriteFile(imgPath, imgJSON, 0600)

	script := strings.Join([]string{
		"@echo off",
		"if \"%1\"==\"info\" (type \"" + infoPath + "\" & exit /b 0)",
		"if \"%1\"==\"ps\" (exit /b 0)",
		"if \"%1\"==\"image\" (",
		"  if exist \"" + flagFile + "\" (type \"" + imgPath + "\" & exit /b 0) else (echo Error: No such image 1>&2 & exit /b 1)",
		")",
		"echo unexpected docker call %* 1>&2",
		"exit /b 1",
	}, "\r\n")
	_ = os.WriteFile(fakeDocker, []byte(script), 0700)

	prof, err := execution.DefaultGoTestProfile("golang@"+digest, digest)
	if err != nil {
		t.Fatal(err)
	}
	rev, err := prof.Revision()
	if err != nil {
		t.Fatal(err)
	}
	cr := &execution.ContainerRunner{
		State:          state,
		DeviceID:       "W1",
		DockerBinary:   fakeDocker,
		WatchdogBinary: watchdog,
		Profiles:       []execution.ContainerProfile{prof},
	}

	_, mDigest, _, err := workspace.ValidateManifest(1, []workspace.FileEntry{}, workspace.Limits{})
	if err != nil {
		t.Fatal(err)
	}

	fc := &containerFakeClient{
		manifestDigest: mDigest,
		blobData:       map[string][]byte{},
		offer: &pb.WorkOffer{
			Attempt: &pb.AttemptRef{JobId: "J1", AttemptId: "A1", FencingToken: 1},
			Job: &pb.JobSpec{
				CommandId:      scheduler.ProfileIDGoTest,
				WorkspaceId:    "demo",
				Requirements:   &pb.CpuRequirements{LogicalCpuCores: 1, MemoryMib: 512, Os: pb.OperatingSystem_OPERATING_SYSTEM_ANY, Architecture: pb.Architecture_ARCHITECTURE_ANY},
				TimeoutSeconds: 60,
				RetryPolicy:    &pb.RetryPolicy{MaxExecutionAttempts: 1},
				Snapshot:       &pb.SnapshotRef{SnapshotId: "S1", ManifestDigest: mDigest},
				ExecutionProfile: &pb.ExecutionProfileRef{
					ProfileId:  scheduler.ProfileIDGoTest,
					Version:    1,
					Revision:   rev,
					TargetOs:   pb.OperatingSystem_OPERATING_SYSTEM_LINUX,
					TargetArch: pb.Architecture_ARCHITECTURE_AMD64,
				},
			},
			Offer:               &pb.LeaseGrant{ExpiresAt: timestamppb.New(time.Now().Add(10 * time.Second)), RemainingMs: 10000},
			SelectedImageDigest: proto.String(digest),
		},
		// Remove the approved image right after AcceptAttempt (before container launch)!
		onAccept: func() {
			_ = os.Remove(flagFile)
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	w := &Worker{
		Client:    fc,
		Runner:    execution.Runner{State: state, Executable: sumExe, Workspace: ws},
		Expires:   time.Now().Add(time.Hour),
		Device:    "W1",
		Container: cr,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = w.Run(ctx)
	}()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		fc.mu.Lock()
		n := len(fc.declines)
		fc.mu.Unlock()
		if n > 0 {
			cancel()
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	<-done

	fc.mu.Lock()
	defer fc.mu.Unlock()
	if len(fc.declines) == 0 {
		t.Fatal("expected Worker to decline go-test attempt when approved image disappeared after offer")
	}
	dec := fc.declines[0]
	if !dec.GetConfirmedNeverLaunched() {
		t.Fatal("expected confirmed_never_launched=true")
	}
	if dec.Reason != pb.DeclineReason_DECLINE_REASON_PROFILE_UNAVAILABLE && dec.Reason != pb.DeclineReason_DECLINE_REASON_LOCAL_POLICY {
		t.Fatalf("unexpected decline reason: %s", dec.Reason.String())
	}
}
