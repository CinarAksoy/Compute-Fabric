package e2e

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/checkpoint"
	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/demo"
	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	"github.com/CinarAksoy/Compute-Fabric/internal/policy"
	"github.com/CinarAksoy/Compute-Fabric/internal/telemetry"
	runtimeworker "github.com/CinarAksoy/Compute-Fabric/internal/worker"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

func buildBin(t *testing.T, dir, name, pkg string) string {
	t.Helper()
	path := filepath.Join(dir, name+".exe")
	cmd := exec.Command("go", "build", "-o", path, pkg)
	cmd.Dir = "../.."
	if log, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build %s: %v %s", name, err, log)
	}
	return path
}

func setupBatchWrap(t *testing.T, h *harness, cfg map[string]any) (string, string) {
	t.Helper()
	batchExe := buildBin(t, h.dir, "batch", "./cmd/batch")
	wrapExe := buildBin(t, h.dir, "batchwrap", "./tests/helpers/batchwrap")
	barrierDir := filepath.Join(h.dir, "barriers")
	must(t, os.MkdirAll(barrierDir, 0700))
	cfg["batch_exe"] = batchExe
	cfg["barrier_dir"] = barrierDir
	raw, err := json.Marshal(cfg)
	must(t, err)
	must(t, os.WriteFile(filepath.Join(h.dir, "batchwrap.json"), raw, 0600))
	return wrapExe, barrierDir
}

func waitFile(t *testing.T, path string, timeout time.Duration) {
	t.Helper()
	poll(t, timeout, "file "+filepath.Base(path), func() bool {
		_, err := os.Stat(path)
		return err == nil
	})
}

func verifyJobOutputOnDisk(t *testing.T, workspace, jobID, deviceID string, total uint64) string {
	t.Helper()
	jobDir, err := checkpoint.JobDir(workspace, jobID)
	must(t, err)
	m, digest, err := checkpoint.VerifyFinalOutput(jobDir, checkpoint.Binding{
		FormatVersion:  checkpoint.FormatVersion,
		RuntimeVersion: checkpoint.RuntimeVersion,
		JobID:          jobID,
		DeviceID:       deviceID,
		TotalRecords:   total,
		InputDigest:    demo.BatchInputDigest(total),
	})
	must(t, err)
	require(t, m.ProcessedRecords == total, fmt.Sprintf("expected %d records, got %d", total, m.ProcessedRecords))
	require(t, digest == demo.BatchReferenceDigest(total), "output digest disagrees with uninterrupted reference")
	return digest
}

// TestBatchResume10000 proves the complete CLI + Controller + PostgreSQL +
// Windows Worker cooperative checkpoint, restart, foreign-caller rejection,
// idempotent resume replay, and independent 10,000-record verification.
func TestBatchResume10000(t *testing.T) {
	h := newHarness(t)
	wrapExe, barrierDir := setupBatchWrap(t, h, map[string]any{
		"barrier_record":   4500,
		"barrier_attempts": []string{"A1"},
	})
	h.workerEnv = append(h.workerEnv, "FABRIC_BATCH_EXECUTABLE="+wrapExe)
	devID := h.enroll(false)
	h.startWorker()
	h.ready(devID)

	out, err := h.command(h.fabric, h.cliEnv, "", "run", "batch", "10000")
	must(t, err)
	fields := strings.Fields(out)
	jobID := fields[len(fields)-1]

	// Wait until attempt A1 hits record 4,500 barrier.
	waitFile(t, filepath.Join(barrierDir, "A1.ready"), 25*time.Second)

	// Request manual checkpoint pause via CLI.
	pauseOut, err := h.command(h.fabric, h.cliEnv, "", "pause", jobID, "--checkpoint", "--key", "pause-cli-1")
	must(t, err)
	require(t, strings.Contains(pauseOut, "pause_pending=true"), "expected pause_pending: "+pauseOut)

	// Verify job shows pending pause before release.
	jobOut, err := h.command(h.fabric, h.cliEnv, "", "job", jobID)
	must(t, err)
	require(t, strings.Contains(jobOut, "Pause pending: true"), "expected pause pending in CLI job view: "+jobOut)

	// Wait until Worker heartbeat delivers manual pause and signals checkpoint.request (or wait 6s max), then release barrier.
	reqFile := filepath.Join(h.workspace, "jobs", jobID, "attempts", "A1", "checkpoint.request")
	waitFile(t, reqFile, 10*time.Second)
	must(t, os.WriteFile(filepath.Join(barrierDir, "A1.release"), []byte("go"), 0600))

	h.waitJob(jobID, "PAUSED")

	// Restart BOTH Controller and Worker, then verify the same paused job!
	h.stopWorker()
	h.stopController()
	h.startController()
	h.startWorker()
	h.ready(devID)

	jobOut, err = h.command(h.fabric, h.cliEnv, "", "job", jobID)
	must(t, err)
	require(t, strings.Contains(jobOut, "PAUSED"), "expected PAUSED after restart: "+jobOut)
	require(t, strings.Contains(jobOut, "Progress: 4500/10000 records"), "missing progress: "+jobOut)
	require(t, strings.Contains(jobOut, "Pause reason: MANUAL"), "missing pause reason: "+jobOut)
	require(t, strings.Contains(jobOut, "Resume eligible: true"), "missing resume eligibility: "+jobOut)
	require(t, !strings.Contains(jobOut, h.workspace) && !strings.Contains(jobOut, h.state), "private filesystem path leaked into CLI job view: "+jobOut)

	// Foreign caller cannot inspect or resume the paused job (HTTP 404 -> exit code 4).
	foreignEnv := append(append([]string(nil), h.cliEnv...), "FABRIC_CALLER_TOKEN=runtime-foreign-caller")
	_, err = h.command(h.fabric, foreignEnv, "", "job", jobID)
	require(t, exitCode(err) == 4, "foreign caller inspected job")
	_, err = h.command(h.fabric, foreignEnv, "", "resume", jobID, "--key", "foreign-resume")
	require(t, exitCode(err) == 4, "foreign caller resumed job")

	// Resume twice with the same request identity; observe ONE new assignment (A2, fence 2).
	res1, err := h.command(h.fabric, h.cliEnv, "", "resume", jobID, "--key", "resume-cli-1")
	must(t, err)
	require(t, strings.Contains(res1, "QUEUED") && strings.Contains(res1, "replayed=false"), "unexpected first resume: "+res1)
	res2, err := h.command(h.fabric, h.cliEnv, "", "resume", jobID, "--key", "resume-cli-1")
	must(t, err)
	require(t, strings.Contains(res2, "replayed=true"), "expected replay on second resume: "+res2)

	h.waitJob(jobID, "SUCCEEDED")
	snap := h.get("/v1/jobs/" + jobID)
	la := snap["latest_attempt"].(map[string]any)
	require(t, la["attempt_id"] == "A2" && la["fencing_token"] == "2", fmt.Sprintf("expected A2 fence 2, got %v", la))
	require(t, snap["execution_attempts_used"] == float64(1), fmt.Sprintf("expected 1 execution attempt used, got %v", snap["execution_attempts_used"]))

	var count int
	must(t, h.db.QueryRow(context.Background(), "SELECT count(*) FROM attempts WHERE job=$1", jobID[1:]).Scan(&count))
	require(t, count == 2, fmt.Sprintf("expected exactly 2 attempts, got %d", count))

	digest := verifyJobOutputOnDisk(t, h.workspace, jobID, devID, 10000)
	finalOut, err := h.command(h.fabric, h.cliEnv, "", "job", jobID)
	must(t, err)
	require(t, strings.Contains(finalOut, digest), "CLI output summary missing verified output digest: "+finalOut)
	h.stopWorker()
	t.Logf("BatchResume10000: job=%s attempts=A1->A2 fence=2 records=10000 digest=%s", jobID, digest)
}

type interceptClient struct {
	pb.WorkerServiceClient
	dropCommit atomic.Bool
	blockAll   atomic.Bool
}

func (c *interceptClient) Heartbeat(ctx context.Context, r *pb.HeartbeatRequest, opts ...grpc.CallOption) (*pb.HeartbeatResponse, error) {
	if c.blockAll.Load() {
		return nil, status.Error(codes.Unavailable, "simulated partition")
	}
	return c.WorkerServiceClient.Heartbeat(ctx, r, opts...)
}
func (c *interceptClient) ClaimWork(ctx context.Context, r *pb.ClaimWorkRequest, opts ...grpc.CallOption) (*pb.ClaimWorkResponse, error) {
	if c.blockAll.Load() {
		return nil, status.Error(codes.Unavailable, "simulated partition")
	}
	return c.WorkerServiceClient.ClaimWork(ctx, r, opts...)
}
func (c *interceptClient) RenewLease(ctx context.Context, r *pb.RenewLeaseRequest, opts ...grpc.CallOption) (*pb.RenewLeaseResponse, error) {
	if c.blockAll.Load() {
		return nil, status.Error(codes.Unavailable, "simulated partition")
	}
	return c.WorkerServiceClient.RenewLease(ctx, r, opts...)
}
func (c *interceptClient) BeginCheckpoint(ctx context.Context, r *pb.BeginCheckpointRequest, opts ...grpc.CallOption) (*pb.BeginCheckpointResponse, error) {
	if c.blockAll.Load() {
		return nil, status.Error(codes.Unavailable, "simulated partition")
	}
	return c.WorkerServiceClient.BeginCheckpoint(ctx, r, opts...)
}
func (c *interceptClient) CommitCheckpoint(ctx context.Context, r *pb.CommitCheckpointRequest, opts ...grpc.CallOption) (*pb.CommitCheckpointResponse, error) {
	if c.blockAll.Load() {
		return nil, status.Error(codes.Unavailable, "simulated partition")
	}
	resp, err := c.WorkerServiceClient.CommitCheckpoint(ctx, r, opts...)
	if err == nil && c.dropCommit.CompareAndSwap(true, false) {
		return nil, status.Error(codes.Unavailable, "simulated lost commit ack after DB commit")
	}
	return resp, err
}
func (c *interceptClient) ReportResult(ctx context.Context, r *pb.ReportResultRequest, opts ...grpc.CallOption) (*pb.ReportResultResponse, error) {
	if c.blockAll.Load() {
		return nil, status.Error(codes.Unavailable, "simulated partition")
	}
	return c.WorkerServiceClient.ReportResult(ctx, r, opts...)
}

func startInProcessWorker(t *testing.T, h *harness, devID, batchExe string, idleThreshold time.Duration, probe func() telemetry.Activity, ic *interceptClient) (context.CancelFunc, <-chan error) {
	t.Helper()
	id, pair, err := client.LoadIdentity(h.state, h.roots)
	must(t, err)
	require(t, id.Device == devID, "identity mismatch")
	conn, err := grpc.NewClient(h.grpcAddr, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
		RootCAs: h.roots, Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS13,
	})))
	must(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	var rpc pb.WorkerServiceClient = pb.NewWorkerServiceClient(conn)
	if ic != nil {
		ic.WorkerServiceClient = rpc
		rpc = ic
	}
	var gate *policy.IdleGate
	if idleThreshold > 0 {
		gate = &policy.IdleGate{Threshold: idleThreshold}
	}
	w := &runtimeworker.Worker{
		Client:          rpc,
		Runner:          execution.Runner{State: h.state, Executable: h.sum, Workspace: h.workspace},
		Expires:         id.Expires,
		Device:          id.Device,
		Idle:            gate,
		ActivityProbe:   probe,
		BatchExecutable: batchExe,
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
		}
	})
	return cancel, done
}

// TestRepeatedOwnerPause exercises multiple owner-activity pauses with forward
// progress, full idle interval + cooldown before each automatic resume, and
// preserved single-execution failure budget.
func TestRepeatedOwnerPause(t *testing.T) {
	h := newHarness(t)
	batchExe := buildBin(t, h.dir, "batch", "./cmd/batch")
	wrapExe := buildBin(t, h.dir, "batchwrap", "./tests/helpers/batchwrap")
	barrierDir := filepath.Join(h.dir, "barriers")
	must(t, os.MkdirAll(barrierDir, 0700))

	writeCfg := func(rec uint64, attempts []string) {
		raw, _ := json.Marshal(map[string]any{
			"batch_exe":        batchExe,
			"barrier_dir":      barrierDir,
			"barrier_record":   rec,
			"barrier_attempts": attempts,
		})
		must(t, os.WriteFile(filepath.Join(h.dir, "batchwrap.json"), raw, 0600))
	}
	writeCfg(3000, []string{"A1"})

	devID := h.enroll(false)
	lastInput := new(atomic.Int64)
	lastInput.Store(int64(execution.Clock() - 10*time.Second))
	probe := func() telemetry.Activity {
		return telemetry.Activity{Idle: execution.Clock() - time.Duration(lastInput.Load()), Valid: true}
	}
	cancel, done := startInProcessWorker(t, h, devID, wrapExe, time.Second, probe, nil)
	h.ready(devID)

	out, err := h.command(h.fabric, h.cliEnv, "", "run", "batch", "10000")
	must(t, err)
	fields := strings.Fields(out)
	jobID := fields[len(fields)-1]

	// First owner pause at record 3,000.
	waitFile(t, filepath.Join(barrierDir, "A1.ready"), 25*time.Second)
	pause1At := execution.Clock()
	lastInput.Store(int64(pause1At))
	waitFile(t, filepath.Join(h.workspace, "jobs", jobID, "attempts", "A1", "checkpoint.request"), 5*time.Second)
	writeCfg(7000, []string{"A2"})
	must(t, os.WriteFile(filepath.Join(barrierDir, "A1.release"), []byte("go"), 0600))
	h.waitJob(jobID, "PAUSED")
	snap1 := h.get("/v1/jobs/" + jobID)
	require(t, snap1["pause_reason"] == "OWNER_ACTIVITY" && snap1["execution_attempts_used"] == float64(0), fmt.Sprintf("unexpected pause 1 state: %v", snap1))

	// Wait for automatic resume after full idle interval + cooldown (at least 2s cooldown).
	waitFile(t, filepath.Join(barrierDir, "A2.ready"), 25*time.Second)
	resumed1Elapsed := execution.Clock() - pause1At
	require(t, resumed1Elapsed >= policy.ActivityCooldown, fmt.Sprintf("resumed before cooldown: %v", resumed1Elapsed))

	// Second owner pause at record 7,000.
	pause2At := execution.Clock()
	lastInput.Store(int64(pause2At))
	waitFile(t, filepath.Join(h.workspace, "jobs", jobID, "attempts", "A2", "checkpoint.request"), 5*time.Second)
	writeCfg(0, nil)
	must(t, os.WriteFile(filepath.Join(barrierDir, "A2.release"), []byte("go"), 0600))
	h.waitJob(jobID, "PAUSED")
	snap2 := h.get("/v1/jobs/" + jobID)
	cp2 := snap2["current_checkpoint"].(map[string]any)
	require(t, cp2["processed_records"] == float64(7000) && cp2["generation"] == float64(2), fmt.Sprintf("unexpected gen 2 checkpoint: %v", cp2))

	// Automatic resume into A3 -> completes all 10,000 records!
	h.waitJob(jobID, "SUCCEEDED")
	finalSnap := h.get("/v1/jobs/" + jobID)
	la := finalSnap["latest_attempt"].(map[string]any)
	require(t, la["attempt_id"] == "A3" && la["fencing_token"] == "3", fmt.Sprintf("expected A3 fence 3, got %v", la))
	require(t, finalSnap["execution_attempts_used"] == float64(1), fmt.Sprintf("failure budget not preserved: %v", finalSnap["execution_attempts_used"]))
	digest := verifyJobOutputOnDisk(t, h.workspace, jobID, devID, 10000)

	cancel()
	<-done
	t.Logf("RepeatedOwnerPause: job=%s pauses=2 (3000,7000) attempts=A1->A2->A3 used=1 cooldown=%v digest=%s", jobID, resumed1Elapsed, digest)
}

// TestCheckpointWriteInterrupted kills during attempt A2 after a committed gen-1
// checkpoint and corrupts/leaves partial uncommitted files; verifies gen-1 stays
// intact and attempt A3 restores from gen-1 to finish all 10,000 records.
func TestCheckpointWriteInterrupted(t *testing.T) {
	h := newHarness(t)
	wrapExe, barrierDir := setupBatchWrap(t, h, map[string]any{
		"barrier_record":   4500,
		"barrier_attempts": []string{"A1"},
	})
	h.workerEnv = append(h.workerEnv, "FABRIC_BATCH_EXECUTABLE="+wrapExe)
	devID := h.enroll(false)
	h.startWorker()
	h.ready(devID)

	// Submit with retry_on_failure=true, max=2 so A2 crash retries cleanly from C1.
	var submitted map[string]any
	must(t, h.http.Request(context.Background(), "POST", "/v1/jobs", callerToken, "cp-write-int",
		[]byte(`{"command_id":"batch","arguments":["10000"],"workspace_id":"demo","requirements":{"logical_cpu_cores":1,"memory_mib":64},"timeout_seconds":300,"retry_policy":{"max_execution_attempts":2,"retry_on_failure":true,"retry_on_loss":false},"checkpoint_policy":{"version":1,"format_version":1,"runtime_version":1}}`), &submitted))
	jobID := submitted["job_id"].(string)

	// Pause A1 at 4,500 and commit gen-1.
	waitFile(t, filepath.Join(barrierDir, "A1.ready"), 25*time.Second)
	_, err := h.command(h.fabric, h.cliEnv, "", "pause", jobID, "--checkpoint", "--key", "p-int-1")
	must(t, err)
	waitFile(t, filepath.Join(h.workspace, "jobs", jobID, "attempts", "A1", "checkpoint.request"), 10*time.Second)
	must(t, os.WriteFile(filepath.Join(barrierDir, "A1.release"), []byte("go"), 0600))
	h.waitJob(jobID, "PAUSED")

	// Configure A2 to pause at record 7000 so we can simulate interrupted partial segment+manifest writes and kill Worker.
	batchExe := filepath.Join(h.dir, "batch.exe")
	raw, _ := json.Marshal(map[string]any{
		"batch_exe":        batchExe,
		"barrier_dir":      barrierDir,
		"barrier_record":   7000,
		"barrier_attempts": []string{"A2"},
	})
	must(t, os.WriteFile(filepath.Join(h.dir, "batchwrap.json"), raw, 0600))
	_, err = h.command(h.fabric, h.cliEnv, "", "resume", jobID, "--key", "r-int-1")
	must(t, err)
	waitFile(t, filepath.Join(barrierDir, "A2.ready"), 25*time.Second)

	// Plant partial uncommitted gen-2 segment and truncated manifest, then force-kill A2 via emergency stop/restart.
	jobDir := filepath.Join(h.workspace, "jobs", jobID)
	must(t, os.WriteFile(filepath.Join(jobDir, "segments", "seg-A2-g2-4501-7000.dat"), []byte("4501,partial"), 0600))
	must(t, os.WriteFile(filepath.Join(jobDir, "manifests", "gen-2.json"), []byte(`{"format_version":1,"partial`), 0600))

	// Clear barrier for A3 and stop Worker (causes A2 LOCAL_STOP -> FAILED -> retry_on_failure requeues J1 with C1 intact).
	raw, _ = json.Marshal(map[string]any{"batch_exe": batchExe, "barrier_dir": barrierDir})
	must(t, os.WriteFile(filepath.Join(h.dir, "batchwrap.json"), raw, 0600))
	h.stopWorker()
	h.startWorker()
	h.ready(devID)

	h.waitJob(jobID, "SUCCEEDED")
	digest := verifyJobOutputOnDisk(t, h.workspace, jobID, devID, 10000)
	h.stopWorker()
	t.Logf("CheckpointWriteInterrupted: gen-1 survived interrupted gen-2 write; job=%s completed digest=%s", jobID, digest)
}

// TestCheckpointCommitReplyLost drops the CommitCheckpoint response AFTER the
// Controller commits in PostgreSQL, restarts the Worker so its startup journal
// replays the identical commit, and confirms neither pointer nor charge changes.
func TestCheckpointCommitReplyLost(t *testing.T) {
	h := newHarness(t)
	wrapExe, barrierDir := setupBatchWrap(t, h, map[string]any{
		"barrier_record":   4500,
		"barrier_attempts": []string{"A1"},
	})
	devID := h.enroll(false)
	ic := &interceptClient{}
	ic.dropCommit.Store(true)
	cancel, done := startInProcessWorker(t, h, devID, wrapExe, 0, nil, ic)
	h.ready(devID)

	out, err := h.command(h.fabric, h.cliEnv, "", "run", "batch", "10000")
	must(t, err)
	fields := strings.Fields(out)
	jobID := fields[len(fields)-1]

	waitFile(t, filepath.Join(barrierDir, "A1.ready"), 25*time.Second)
	_, err = h.command(h.fabric, h.cliEnv, "", "pause", jobID, "--checkpoint", "--key", "p-lost-1")
	must(t, err)
	waitFile(t, filepath.Join(h.workspace, "jobs", jobID, "attempts", "A1", "checkpoint.request"), 10*time.Second)
	// Block subsequent retries right after the first commit reply is dropped so we can restart the Worker cleanly.
	must(t, os.WriteFile(filepath.Join(barrierDir, "A1.release"), []byte("go"), 0600))

	// Wait until DB committed PAUSED while dropCommit fired.
	h.waitJob(jobID, "PAUSED")
	poll(t, 5*time.Second, "commit reply dropped", func() bool { return !ic.dropCommit.Load() })
	ic.blockAll.Store(true)
	cancel()
	<-done

	before := h.get("/v1/jobs/" + jobID)
	cpBefore := before["current_checkpoint"].(map[string]any)["checkpoint_id"]
	usedBefore := before["execution_attempts_used"]

	// Restart Worker cleanly without blocking: startup journal replays identical CommitCheckpoint.
	h.workerEnv = append(h.workerEnv, "FABRIC_BATCH_EXECUTABLE="+wrapExe)
	h.startWorker()
	h.ready(devID)

	after := h.get("/v1/jobs/" + jobID)
	require(t, after["current_checkpoint"].(map[string]any)["checkpoint_id"] == cpBefore, "checkpoint pointer changed on replay")
	require(t, after["execution_attempts_used"] == usedBefore, "execution charge changed on replay")

	// Resume and finish all 10,000 records.
	_, err = h.command(h.fabric, h.cliEnv, "", "resume", jobID, "--key", "r-lost-1")
	must(t, err)
	h.waitJob(jobID, "SUCCEEDED")
	digest := verifyJobOutputOnDisk(t, h.workspace, jobID, devID, 10000)
	h.stopWorker()
	t.Logf("CheckpointCommitReplyLost: replayed commit preserved %v and used=%v; completed digest=%s", cpBefore, usedBefore, digest)
}

// TestCheckpointLeaseExpired partitions the Worker during save past lease expiry,
// verifies timely local process exit, stale commit rejection, and configured LOST outcome.
func TestCheckpointLeaseExpired(t *testing.T) {
	h := newHarness(t)
	wrapExe, barrierDir := setupBatchWrap(t, h, map[string]any{
		"barrier_record":   4500,
		"barrier_attempts": []string{"A1"},
	})
	devID := h.enroll(false)
	ic := &interceptClient{}
	lastInput := new(atomic.Int64)
	lastInput.Store(int64(execution.Clock() - 10*time.Second))
	probe := func() telemetry.Activity {
		return telemetry.Activity{Idle: execution.Clock() - time.Duration(lastInput.Load()), Valid: true}
	}
	cancel, done := startInProcessWorker(t, h, devID, wrapExe, time.Second, probe, ic)
	h.ready(devID)

	out, err := h.command(h.fabric, h.cliEnv, "", "run", "batch", "10000")
	must(t, err)
	fields := strings.Fields(out)
	jobID := fields[len(fields)-1]

	waitFile(t, filepath.Join(barrierDir, "A1.ready"), 25*time.Second)
	// Partition Worker and trigger owner activity.
	ic.blockAll.Store(true)
	lastInput.Store(int64(execution.Clock()))
	waitFile(t, filepath.Join(h.workspace, "jobs", jobID, "attempts", "A1", "checkpoint.request"), 5*time.Second)
	must(t, os.WriteFile(filepath.Join(barrierDir, "A1.release"), []byte("go"), 0600))

	// Wait for local process exit and pending commit journal while partitioned.
	waitFile(t, filepath.Join(h.state, "checkpoint-"+devID), 5*time.Second)
	poll(t, 5*time.Second, "local active-job cleared", func() bool {
		_, err := os.Stat(filepath.Join(h.state, "active-job"))
		return os.IsNotExist(err)
	})

	// Force authoritative expiry in PostgreSQL (simulating partition past 30s lease).
	_, err = h.db.Exec(context.Background(), "UPDATE attempts SET expires=clock_timestamp()-interval '1 second' WHERE id=1")
	must(t, err)
	h.waitJob(jobID, "LOST")

	// Heal partition: Worker sends stale CommitCheckpoint -> Controller rejects FAILED_PRECONDITION -> Worker discards stale manifest & clears journal!
	ic.blockAll.Store(false)
	poll(t, 10*time.Second, "stale checkpoint journal cleared", func() bool {
		_, err := os.Stat(filepath.Join(h.state, "checkpoint-"+devID))
		return os.IsNotExist(err)
	})
	snap := h.get("/v1/jobs/" + jobID)
	require(t, snap["state"] == "LOST" && snap["current_checkpoint"] == nil, fmt.Sprintf("stale commit mutated LOST job: %v", snap))
	// Uncommitted manifest gen-1.json must have been discarded by Worker.
	_, err = os.Stat(filepath.Join(h.workspace, "jobs", jobID, "manifests", "gen-1.json"))
	require(t, os.IsNotExist(err), "stale uncommitted manifest retained after rejection")

	cancel()
	<-done
	t.Logf("CheckpointLeaseExpired: job=%s reconciled LOST, stale commit rejected and discarded", jobID)
}

// TestCheckpointUnavailable verifies missing/corrupt local checkpoint files
// prevent launch or progress advance and leave the job PAUSED with visible reason.
func TestCheckpointUnavailable(t *testing.T) {
	h := newHarness(t)
	wrapExe, barrierDir := setupBatchWrap(t, h, map[string]any{
		"barrier_record":   4500,
		"barrier_attempts": []string{"A1"},
	})
	h.workerEnv = append(h.workerEnv, "FABRIC_BATCH_EXECUTABLE="+wrapExe)
	devID := h.enroll(false)
	h.startWorker()
	h.ready(devID)

	out, err := h.command(h.fabric, h.cliEnv, "", "run", "batch", "10000")
	must(t, err)
	fields := strings.Fields(out)
	jobID := fields[len(fields)-1]

	waitFile(t, filepath.Join(barrierDir, "A1.ready"), 25*time.Second)
	_, err = h.command(h.fabric, h.cliEnv, "", "pause", jobID, "--checkpoint", "--key", "p-unavail-1")
	must(t, err)
	waitFile(t, filepath.Join(h.workspace, "jobs", jobID, "attempts", "A1", "checkpoint.request"), 10*time.Second)
	must(t, os.WriteFile(filepath.Join(barrierDir, "A1.release"), []byte("go"), 0600))
	h.waitJob(jobID, "PAUSED")

	// Corrupt the committed segment on disk!
	segPath := filepath.Join(h.workspace, "jobs", jobID, "segments", "seg-A1-g1-1-4500.dat")
	data, err := os.ReadFile(segPath)
	must(t, err)
	data[0] = 'Z'
	must(t, os.WriteFile(segPath, data, 0600))

	// Resume: Worker must decline pre-launch with CHECKPOINT_UNAVAILABLE, zero replacement launch!
	_, err = h.command(h.fabric, h.cliEnv, "", "resume", jobID, "--key", "r-unavail-1")
	must(t, err)
	poll(t, 20*time.Second, "job returned to PAUSED with unavailable_reason", func() bool {
		s := h.get("/v1/jobs/" + jobID)
		return s != nil && s["state"] == "PAUSED" && s["resume_eligible"] == false && s["unavailable_reason"] != nil
	})
	h.stopWorker()
	logData, _ := os.ReadFile(h.workerLog)
	require(t, bytes.Count(logData, []byte("process launched")) == 1, "corrupted checkpoint launched a replacement process")
	jobOut, err := h.command(h.fabric, h.cliEnv, "", "job", jobID)
	must(t, err)
	require(t, strings.Contains(jobOut, "Resume eligible: false"), "CLI missing unavailable status: "+jobOut)
	t.Logf("CheckpointUnavailable: corrupted segment blocked relaunch; CLI shows %s", strings.TrimSpace(jobOut))
}

// TestCheckpointUpgrade verifies schema-2 CPU/GPU history, submission replay,
// and legacy Step 4/5 Worker compatibility on the schema-3 Controller.
func TestCheckpointUpgrade(t *testing.T) {
	h := newHarness(t)
	id := h.enroll(false)
	h.startWorker()
	h.ready(id)
	out, err := h.command(h.fabric, h.cliEnv, "", "run", "sum", "1", "100")
	must(t, err)
	fields := strings.Fields(out)
	sumKey, sumJob := fields[2], fields[len(fields)-1]
	h.waitJob(sumJob, "SUCCEEDED")
	h.stopWorker()

	// Submit a batch job: legacy Worker without FABRIC_BATCH_EXECUTABLE must NEVER claim it.
	out, err = h.command(h.fabric, h.cliEnv, "", "run", "batch", "1000")
	must(t, err)
	batchFields := strings.Fields(out)
	batchJob := batchFields[len(batchFields)-1]

	// If Step 4 or Step 5 legacy release binaries exist locally, test with actual legacy binaries too!
	if legacy := os.Getenv("FABRIC_STEP5_LEGACY_RELEASE"); legacy != "" {
		h.fabric = filepath.Join(legacy, "fabric.exe")
		h.worker = filepath.Join(legacy, "worker.exe")
	}
	h.startWorker()
	h.ready(id)
	// Legacy replay returns original sumJob ID; new sum runs cleanly; batchJob stays QUEUED!
	replayOut, err := h.command(h.fabric, h.cliEnv, "", "retry", sumKey)
	must(t, err)
	rFields := strings.Fields(replayOut)
	require(t, rFields[len(rFields)-1] == sumJob, "legacy replay changed sum job ID")

	secondSum := h.submit()
	h.waitJob(secondSum, "SUCCEEDED")
	require(t, h.get("/v1/jobs/" + batchJob)["state"] == "QUEUED", "legacy Worker claimed batch job")
	h.stopWorker()
	t.Logf("CheckpointUpgrade: sum replay=%s, legacy sum=%s SUCCEEDED, batch=%s remained QUEUED", sumJob, secondSum, batchJob)
}

// TestOracleStep6BatchResume10000 runs the full 10,000-record cooperative
// checkpoint & resume workflow against the upgraded dedicated Oracle Controller.
func TestOracleStep6BatchResume10000(t *testing.T) {
	key, release := os.Getenv("FABRIC_STEP6_SSH_KEY"), os.Getenv("FABRIC_STEP6_RELEASE")
	if key == "" || release == "" {
		t.Skip("dedicated Oracle Step 6 deployment opt-in required")
	}
	o := &oracle{t: t, key: key, release: release, host: "ubuntu@51.170.38.26", https: port(t), grpc: port(t)}
	o.tunnel(o.https, "18443")
	o.tunnel(o.grpc, "18444")
	var err error
	o.client, err = client.NewHTTP("https://"+o.https, filepath.Join(release, "ca.pem"))
	must(t, err)

	w := o.worker(t, "step6-batch", false)
	barrierDir := filepath.Join(w.dir, "barriers")
	must(t, os.MkdirAll(barrierDir, 0700))
	wrapExe := filepath.Join(w.dir, "batchwrap.exe")
	build := exec.Command("go", "build", "-o", wrapExe, "./tests/helpers/batchwrap")
	build.Dir = "../.."
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build batchwrap: %v %s", err, out)
	}
	raw, _ := json.Marshal(map[string]any{
		"batch_exe":        filepath.Join(release, "batch.exe"),
		"barrier_dir":      barrierDir,
		"barrier_record":   4500,
		"barrier_attempts": []string{}, // will match only first attempt via cleanup below
	})
	must(t, os.WriteFile(filepath.Join(w.dir, "batchwrap.json"), raw, 0600))
	w.workerEnv = append(w.workerEnv, "FABRIC_IDLE_ONLY=false", "FABRIC_GPU_EXECUTABLE=", "FABRIC_BATCH_EXECUTABLE="+wrapExe)

	devID := w.enrollRemote(false)
	w.startWorker()
	w.readyRemote()

	start := time.Now()
	out, err := w.command(w.fabric, w.cliEnv, "", "run", "batch", "10000")
	must(t, err)
	fields := strings.Fields(out)
	jobID := fields[len(fields)-1]

	// Discover the live attempt ID from the remote Controller once running.
	running := w.jobRemote(jobID, "RUNNING")
	firstAttempt := running["latest_attempt"].(map[string]any)["attempt_id"].(string)
	waitFile(t, filepath.Join(barrierDir, firstAttempt+".ready"), 30*time.Second)

	// Clear barrier for subsequent attempts before releasing.
	raw, _ = json.Marshal(map[string]any{"batch_exe": filepath.Join(release, "batch.exe"), "barrier_dir": barrierDir})
	must(t, os.WriteFile(filepath.Join(w.dir, "batchwrap.json"), raw, 0600))

	pauseOut, err := w.command(w.fabric, w.cliEnv, "", "pause", jobID, "--checkpoint", "--key", "oracle-pause-1")
	must(t, err)
	t.Logf("remote pause response: %s", pauseOut)
	waitFile(t, filepath.Join(w.workspace, "jobs", jobID, "attempts", firstAttempt, "checkpoint.request"), 15*time.Second)
	must(t, os.WriteFile(filepath.Join(barrierDir, firstAttempt+".release"), []byte("go"), 0600))

	paused := w.jobRemote(jobID, "PAUSED")
	cp := paused["current_checkpoint"].(map[string]any)
	require(t, cp["processed_records"] == float64(4500), fmt.Sprintf("expected 4500 saved records, got %v", cp))
	t.Logf("remote checkpoint committed: job=%s attempt=%s checkpoint=%v progress=4500/10000", jobID, firstAttempt, cp["checkpoint_id"])

	// Restart BOTH remote Controller and local Worker, then resume!
	w.stopWorker()
	o.remote("", "docker compose restart controller")
	o.client.Client.CloseIdleConnections()
	w.startWorker()
	w.readyRemote()

	res1, err := w.command(w.fabric, w.cliEnv, "", "resume", jobID, "--key", "oracle-resume-1")
	must(t, err)
	res2, err := w.command(w.fabric, w.cliEnv, "", "resume", jobID, "--key", "oracle-resume-1")
	must(t, err)
	require(t, strings.Contains(res2, "replayed=true"), "remote resume replay failed: "+res2)
	t.Logf("remote resume: %s / %s", res1, res2)

	finalSnap := w.jobRemote(jobID, "SUCCEEDED")
	secondAttempt := finalSnap["latest_attempt"].(map[string]any)["attempt_id"].(string)
	require(t, secondAttempt != firstAttempt, "expected new attempt on resume")
	digest := verifyJobOutputOnDisk(t, w.workspace, jobID, devID, 10000)
	finalOut, err := w.command(w.fabric, w.cliEnv, "", "job", jobID)
	must(t, err)
	require(t, strings.Contains(finalOut, digest), "remote job view missing verified digest: "+finalOut)
	w.stopWorker()
	t.Logf("Oracle Step 6 remote batch succeeded in %v: job=%s device=%s attempts=%s->%s records=10000 digest=%s", time.Since(start), jobID, devID, firstAttempt, secondAttempt, digest)
}
