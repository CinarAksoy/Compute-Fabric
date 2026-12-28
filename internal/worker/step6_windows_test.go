package worker

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/demo"
	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type batchRPC struct {
	fakeRPC
	begins  []*pb.BeginCheckpointRequest
	commits []*pb.CommitCheckpointRequest
	begin   func(int, *pb.BeginCheckpointRequest) (*pb.BeginCheckpointResponse, error)
	commit  func(int, *pb.CommitCheckpointRequest) (*pb.CommitCheckpointResponse, error)
}

func (b *batchRPC) BeginCheckpoint(_ context.Context, r *pb.BeginCheckpointRequest, _ ...grpc.CallOption) (*pb.BeginCheckpointResponse, error) {
	b.begins = append(b.begins, proto.CloneOf(r))
	if b.begin != nil {
		return b.begin(len(b.begins), r)
	}
	return &pb.BeginCheckpointResponse{Grant: grant(25000), JobState: pb.JobState_JOB_STATE_CHECKPOINTING, AttemptState: pb.AttemptState_ATTEMPT_STATE_CHECKPOINTING}, nil
}

func (b *batchRPC) CommitCheckpoint(_ context.Context, r *pb.CommitCheckpointRequest, _ ...grpc.CallOption) (*pb.CommitCheckpointResponse, error) {
	b.commits = append(b.commits, proto.CloneOf(r))
	if b.commit != nil {
		return b.commit(len(b.commits), r)
	}
	return &pb.CommitCheckpointResponse{
		JobState:     pb.JobState_JOB_STATE_PAUSED,
		AttemptState: pb.AttemptState_ATTEMPT_STATE_CHECKPOINTED,
		Checkpoint: &pb.CheckpointRef{
			CheckpointId:     "C1",
			JobId:            r.Attempt.JobId,
			SourceAttemptId:  r.Attempt.AttemptId,
			DeviceId:         "W1",
			FormatVersion:    r.Manifest.FormatVersion,
			RuntimeVersion:   r.Manifest.RuntimeVersion,
			ProcessedRecords: r.Manifest.ProcessedRecords,
			TotalRecords:     r.Manifest.TotalRecords,
			InputDigest:      r.Manifest.InputDigest,
			ManifestDigest:   r.Manifest.ManifestDigest,
			Generation:       1,
		},
	}, nil
}

func buildBatchBinary(t *testing.T, dir string) string {
	t.Helper()
	exe := filepath.Join(dir, "batch.exe")
	cmd := exec.Command("go", "build", "-o", exe, "./cmd/batch")
	cmd.Dir = "../.."
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build batch: %v %s", err, out)
	}
	return exe
}

func batchOffer(attemptID string, fence uint64, total string, resume *pb.CheckpointRef) *pb.WorkOffer {
	return &pb.WorkOffer{
		Attempt: &pb.AttemptRef{JobId: "J1", AttemptId: attemptID, FencingToken: fence},
		Offer:   grant(10000),
		Job: &pb.JobSpec{
			CommandId:        "batch",
			WorkspaceId:      "demo",
			Arguments:        []string{total},
			TimeoutSeconds:   300,
			Requirements:     &pb.CpuRequirements{LogicalCpuCores: 1, MemoryMib: 64, Os: pb.OperatingSystem_OPERATING_SYSTEM_ANY, Architecture: pb.Architecture_ARCHITECTURE_ANY},
			RetryPolicy:      &pb.RetryPolicy{MaxExecutionAttempts: 1},
			CheckpointPolicy: &pb.CheckpointPolicy{Version: 1, FormatVersion: 1, RuntimeVersion: 1},
		},
		ResumeCheckpoint: resume,
	}
}

func TestBatchOwnerActivityOfflineSaveAndCommitReplay(t *testing.T) {
	last, probe := simulatedInput()
	var offline atomic.Bool
	rpc := &batchRPC{
		fakeRPC: fakeRPC{
			accept: func(int) (*pb.AcceptAttemptResponse, error) {
				return &pb.AcceptAttemptResponse{Grant: grant(30000)}, nil
			},
		},
		begin: func(int, *pb.BeginCheckpointRequest) (*pb.BeginCheckpointResponse, error) {
			if offline.Load() {
				return nil, status.Error(codes.Unavailable, "offline")
			}
			return &pb.BeginCheckpointResponse{Grant: grant(25000)}, nil
		},
		commit: func(n int, r *pb.CommitCheckpointRequest) (*pb.CommitCheckpointResponse, error) {
			if offline.Load() || n == 1 {
				return nil, status.Error(codes.Unavailable, "lost commit reply")
			}
			return &pb.CommitCheckpointResponse{
				Replayed:     true,
				JobState:     pb.JobState_JOB_STATE_PAUSED,
				AttemptState: pb.AttemptState_ATTEMPT_STATE_CHECKPOINTED,
				Checkpoint: &pb.CheckpointRef{
					CheckpointId: "C1", JobId: r.Attempt.JobId, SourceAttemptId: r.Attempt.AttemptId, DeviceId: "W1",
					FormatVersion: 1, RuntimeVersion: 1, ProcessedRecords: r.Manifest.ProcessedRecords, TotalRecords: 10000,
					InputDigest: r.Manifest.InputDigest, ManifestDigest: r.Manifest.ManifestDigest, Generation: 1,
				},
			}, nil
		},
	}
	w := testWorker(t, &rpc.fakeRPC)
	w.Client = rpc
	w.BatchExecutable = buildBatchBinary(t, w.Runner.State)
	barrierReady := filepath.Join(w.Runner.State, "b.ready")
	barrierRelease := filepath.Join(w.Runner.State, "b.release")
	w.BatchExtraArgs = []string{"--barrier-record", "4500", "--barrier-ready", barrierReady, "--barrier-release", barrierRelease}
	ctx := idleTestWorker(t, w, probe)

	done := make(chan struct{})
	go func() { w.handle(ctx, batchOffer("A1", 1, "10000", nil), execution.Clock()); close(done) }()
	await(t, "barrier 4500 reached", 10*time.Second, func() bool { _, err := os.Stat(barrierReady); return err == nil })

	// Simulate network partition + owner activity.
	offline.Store(true)
	w.connected.Store(false)
	triggerAt := execution.Clock()
	last.Store(int64(triggerAt))
	await(t, "local admission block within 2s", 2*time.Second, func() bool { return !w.idleAllowed() })
	blockLatency := execution.Clock() - triggerAt
	reqFile := filepath.Join(w.Runner.Workspace, "jobs", "J1", "attempts", "A1", "checkpoint.request")
	await(t, "checkpoint.request written", 2*time.Second, func() bool { _, err := os.Stat(reqFile); return err == nil })
	// Release the barrier so batch sees checkpoint.request at record 4,500, saves, and exits cleanly.
	if err := os.WriteFile(barrierRelease, []byte("go"), 0600); err != nil {
		t.Fatal(err)
	}
	await(t, "process tree exited and commit journaled while offline", 5*time.Second, func() bool {
		_, err := os.Stat(w.pendingCheckpointPath())
		return err == nil
	})
	saveAndExit := execution.Clock() - triggerAt
	t.Logf("owner input to local block: %v; save+exit+verify+journal: %v", blockLatency, saveAndExit)
	if blockLatency >= 2*time.Second {
		t.Fatalf("block latency exceeded 2s: %v", blockLatency)
	}

	// Restore connectivity: pending commit must replay identically and clear journal.
	offline.Store(false)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("checkpoint commit did not complete after reconnect")
	}
	if len(rpc.commits) < 2 || !proto.Equal(rpc.commits[0], rpc.commits[1]) {
		t.Fatalf("expected identical commit replay, got %d commits", len(rpc.commits))
	}
	if rpc.commits[0].Manifest.ProcessedRecords != 4500 {
		t.Fatalf("expected 4500 processed records, got %d", rpc.commits[0].Manifest.ProcessedRecords)
	}
	if _, err := os.Stat(w.pendingCheckpointPath()); !os.IsNotExist(err) {
		t.Fatal("pending checkpoint journal not cleared after commit")
	}
}

func TestBatchHungWriterCannotExtendLeaseOrPreventStop(t *testing.T) {
	last, probe := simulatedInput()
	var renewalsAfterInput atomic.Int32
	var inputSent atomic.Bool
	rpc := &batchRPC{
		fakeRPC: fakeRPC{
			accept: func(int) (*pb.AcceptAttemptResponse, error) {
				return &pb.AcceptAttemptResponse{Grant: grant(30000)}, nil
			},
			renew: func(n int, r *pb.RenewLeaseRequest) (*pb.RenewLeaseResponse, error) {
				if inputSent.Load() {
					renewalsAfterInput.Add(1)
				}
				return &pb.RenewLeaseResponse{Grant: grant(30000), RenewalSequence: r.RenewalSequence}, nil
			},
		},
	}
	w := testWorker(t, &rpc.fakeRPC)
	w.Client = rpc
	w.BatchExecutable = buildBatchBinary(t, w.Runner.State)
	w.CheckpointGrace = 750 * time.Millisecond
	barrierReady := filepath.Join(w.Runner.State, "hang.ready")
	barrierRelease := filepath.Join(w.Runner.State, "hang.release")
	w.BatchExtraArgs = []string{"--barrier-record", "100", "--barrier-ready", barrierReady, "--barrier-release", barrierRelease, "--hang-on-save"}
	ctx := idleTestWorker(t, w, probe)

	done := make(chan struct{})
	go func() { w.handle(ctx, batchOffer("A1", 1, "10000", nil), execution.Clock()); close(done) }()
	await(t, "barrier reached", 10*time.Second, func() bool { _, err := os.Stat(barrierReady); return err == nil })

	start := execution.Clock()
	inputSent.Store(true)
	last.Store(int64(start))
	await(t, "local block", 2*time.Second, func() bool { return !w.idleAllowed() })
	reqFile := filepath.Join(w.Runner.Workspace, "jobs", "J1", "attempts", "A1", "checkpoint.request")
	await(t, "checkpoint.request written", 2*time.Second, func() bool { _, err := os.Stat(reqFile); return err == nil })
	_ = os.WriteFile(barrierRelease, []byte("go"), 0600)

	select {
	case <-done:
	case <-time.After(8 * time.Second):
		t.Fatal("hung writer was not terminated within grace deadline")
	}
	elapsed := execution.Clock() - start
	t.Logf("hung writer forcibly terminated in %v (grace 750ms)", elapsed)
	if renewalsAfterInput.Load() != 0 {
		t.Fatalf("hung writer extended lease %d times after owner input", renewalsAfterInput.Load())
	}
	if len(rpc.commits) != 0 || len(rpc.reports) != 1 || rpc.reports[0].Result.Outcome != pb.ResultOutcome_RESULT_OUTCOME_LOCAL_STOP {
		t.Fatalf("expected LOCAL_STOP report without commit; commits=%d reports=%v", len(rpc.commits), rpc.reports)
	}
}

func TestBatchUnavailableCheckpointDeclinesWithoutLaunch(t *testing.T) {
	_, probe := simulatedInput()
	rpc := &batchRPC{
		fakeRPC: fakeRPC{
			accept: func(int) (*pb.AcceptAttemptResponse, error) {
				return &pb.AcceptAttemptResponse{Grant: grant(30000)}, nil
			},
		},
	}
	w := testWorker(t, &rpc.fakeRPC)
	w.Client = rpc
	w.BatchExecutable = buildBatchBinary(t, w.Runner.State)
	ctx := idleTestWorker(t, w, probe)

	missingCP := &pb.CheckpointRef{
		CheckpointId: "C1", JobId: "J1", SourceAttemptId: "A1", DeviceId: "W1",
		FormatVersion: 1, RuntimeVersion: 1, ProcessedRecords: 4500, TotalRecords: 10000,
		InputDigest: demo.BatchInputDigest(10000), ManifestDigest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", Generation: 1,
	}
	w.handle(ctx, batchOffer("A2", 2, "10000", missingCP), execution.Clock())
	if len(rpc.accepts) != 0 || len(rpc.declines) != 1 || rpc.declines[0].Reason != pb.DeclineReason_DECLINE_REASON_CHECKPOINT_UNAVAILABLE || !rpc.declines[0].GetConfirmedNeverLaunched() {
		t.Fatalf("expected pre-accept CHECKPOINT_UNAVAILABLE decline without launch, accepts=%d declines=%v", len(rpc.accepts), rpc.declines)
	}
}
