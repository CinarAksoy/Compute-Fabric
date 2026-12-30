package integration

import (
	"net/http"
	"strings"
	"testing"

	"github.com/CinarAksoy/Compute-Fabric/internal/demo"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const batchSubmission = `{"command_id":"batch","arguments":["10000"],"workspace_id":"demo","requirements":{"logical_cpu_cores":1,"memory_mib":64},"timeout_seconds":300,"checkpoint_policy":{"version":1,"format_version":1,"runtime_version":1}}`

func (w *testWorker) heartbeatBatch(t *testing.T, avail pb.Availability) *pb.HeartbeatResponse {
	t.Helper()
	resp, err := w.client.Heartbeat(rpcContext(), &pb.HeartbeatRequest{
		Capabilities: &pb.Capabilities{
			Os: 1, Architecture: 1, LogicalCpuCores: 4, MemoryMib: 4096,
			SupportedCommands: []*pb.CommandWorkspace{
				{CommandId: "sum", WorkspaceId: "demo"},
				{CommandId: "batch", WorkspaceId: "demo"},
			},
			Checkpoint: &pb.CheckpointCapabilities{Version: 1, FormatVersion: 1, RuntimeVersion: 1},
		},
		Availability: avail,
	})
	must(t, err)
	return resp
}

func (w *testWorker) claimBatch(t *testing.T) *pb.ClaimWorkResponse {
	t.Helper()
	r, err := w.client.ClaimWork(rpcContext(), &pb.ClaimWorkRequest{CheckpointVersion: 1})
	must(t, err)
	return r
}

func makeCommitReq(ref *pb.AttemptRef, reason pb.PauseReason, processed uint64, manifestDigest string, segs uint32, totalBytes uint64) *pb.CommitCheckpointRequest {
	return &pb.CommitCheckpointRequest{
		Attempt:                ref,
		Reason:                 reason,
		ConfirmedProcessExited: proto.Bool(true),
		ConfirmedFilesVerified: proto.Bool(true),
		Manifest: &pb.CheckpointManifest{
			FormatVersion:    1,
			RuntimeVersion:   1,
			ProcessedRecords: processed,
			TotalRecords:     10000,
			InputDigest:      demo.BatchInputDigest(10000),
			ManifestDigest:   manifestDigest,
			SegmentCount:     segs,
			TotalBytes:       totalBytes,
		},
	}
}

func TestCheckpointLifecycleRestartReplayAndRace(t *testing.T) {
	h := newHarness(t)
	// Invalid batch submissions rejected.
	for _, bad := range []string{
		strings.Replace(batchSubmission, `,"checkpoint_policy":{"version":1,"format_version":1,"runtime_version":1}`, "", 1),
		strings.Replace(batchSubmission, `"10000"`, `"0"`, 1),
		strings.Replace(sum, `}`, `,"checkpoint_policy":{"version":1,"format_version":1,"runtime_version":1}}`, 1),
	} {
		code, _, _ := h.request(http.MethodPost, "/v1/jobs", token, "bad-batch", bad)
		equal(t, code, 400)
	}

	id := h.submit("batch-01", batchSubmission)
	// Legacy worker without checkpoint_version=1 must never receive batch work.
	legacy := h.enroll("owner")
	legacy.heartbeat(t)
	equal(t, legacy.claim(t).GetNoWork().GetReason(), pb.NoWorkReason_NO_WORK_REASON_NO_ELIGIBLE_JOB)

	w1 := h.enroll("owner")
	w1.heartbeatBatch(t, pb.Availability_AVAILABILITY_READY)
	// Legacy claim (checkpoint_version=0) even on a checkpoint-capable worker must not claim batch.
	equal(t, w1.claim(t).GetNoWork().GetReason(), pb.NoWorkReason_NO_WORK_REASON_NO_ELIGIBLE_JOB)

	o1 := w1.claimBatch(t).GetOffer()
	if o1 == nil {
		t.Fatal("expected batch offer")
	}
	equal(t, o1.Attempt.JobId, id)
	equal(t, o1.Attempt.FencingToken, uint64(1))
	a1 := o1.Attempt
	_, err := w1.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{Attempt: a1})
	must(t, err)
	equal(t, h.job(id)["execution_attempts_used"], float64(1))

	// BeginCheckpoint transitions to CHECKPOINTING, preserves live slot, allows RenewLease, survives Controller restart.
	begin, err := w1.client.BeginCheckpoint(rpcContext(), &pb.BeginCheckpointRequest{Attempt: a1, Reason: pb.PauseReason_PAUSE_REASON_OWNER_ACTIVITY})
	must(t, err)
	equal(t, begin.JobState, pb.JobState_JOB_STATE_CHECKPOINTING)
	equal(t, begin.AttemptState, pb.AttemptState_ATTEMPT_STATE_CHECKPOINTING)
	equal(t, begin.Replayed, false)
	// Duplicate BeginCheckpoint replays cleanly.
	beginReplay, err := w1.client.BeginCheckpoint(rpcContext(), &pb.BeginCheckpointRequest{Attempt: a1, Reason: pb.PauseReason_PAUSE_REASON_OWNER_ACTIVITY})
	must(t, err)
	equal(t, beginReplay.Replayed, true)
	// Discovery shows slot_reserved=true while CHECKPOINTING.
	_, devList, _ := h.request(http.MethodGet, "/v1/devices", token, "", "")
	foundReserved := false
	for _, raw := range devList["devices"].([]any) {
		d := raw.(map[string]any)
		if d["device_id"] == w1.id && d["slot_reserved"] == true {
			foundReserved = true
		}
	}
	if !foundReserved {
		t.Fatal("CHECKPOINTING attempt did not reserve device slot in discovery")
	}
	// Restart Controller before commit: state and renewal must survive.
	h.restartSameAddress()
	equal(t, h.job(id)["state"], "CHECKPOINTING")
	_, err = w1.client.RenewLease(rpcContext(), &pb.RenewLeaseRequest{Attempt: a1, RenewalSequence: 1})
	must(t, err)

	// Commit checkpoint: refunds execution charge once, sets PAUSED/CHECKPOINTED, releases slot.
	digest1 := strings.Repeat("a", 64)
	commitReq := makeCommitReq(a1, pb.PauseReason_PAUSE_REASON_OWNER_ACTIVITY, 4500, digest1, 1, 103500)
	commitResp, err := w1.client.CommitCheckpoint(rpcContext(), commitReq)
	must(t, err)
	equal(t, commitResp.Replayed, false)
	equal(t, commitResp.JobState, pb.JobState_JOB_STATE_PAUSED)
	equal(t, commitResp.AttemptState, pb.AttemptState_ATTEMPT_STATE_CHECKPOINTED)
	cpID := commitResp.Checkpoint.CheckpointId
	equal(t, commitResp.Checkpoint.ProcessedRecords, uint64(4500))
	equal(t, commitResp.Checkpoint.Generation, uint32(1))
	equal(t, h.count("SELECT count(*) FROM attempts WHERE state IN ('OFFERED','RUNNING','CHECKPOINTING')"), 0)

	// Restart Controller after commit; identical replay returns replayed=true without changing pointer or budget.
	h.restartSameAddress()
	replayResp, err := w1.client.CommitCheckpoint(rpcContext(), commitReq)
	must(t, err)
	equal(t, replayResp.Replayed, true)
	equal(t, replayResp.Checkpoint.CheckpointId, cpID)
	jobSnap := h.job(id)
	equal(t, jobSnap["state"], "PAUSED")
	equal(t, jobSnap["execution_attempts_used"], float64(0))
	equal(t, jobSnap["pause_reason"], "OWNER_ACTIVITY")
	equal(t, jobSnap["resume_eligible"], true)

	// Conflicting commit payload on same latest attempt -> ALREADY_EXISTS.
	_, err = w1.client.CommitCheckpoint(rpcContext(), makeCommitReq(a1, pb.PauseReason_PAUSE_REASON_OWNER_ACTIVITY, 4600, strings.Repeat("b", 64), 1, 105000))
	equal(t, status.Code(err), codes.AlreadyExists)

	// Late ReportResult after CommitCheckpoint won -> FAILED_PRECONDITION.
	_, err = w1.client.ReportResult(rpcContext(), result(a1, 0, "done"))
	equal(t, status.Code(err), codes.FailedPrecondition)

	// Different worker W2 (same owner) cannot claim J1 because checkpoint C1 is bound to W1.
	w2 := h.enroll("owner")
	w2.heartbeatBatch(t, pb.Availability_AVAILABILITY_READY)
	equal(t, w2.claimBatch(t).GetNoWork().GetReason(), pb.NoWorkReason_NO_WORK_REASON_NO_ELIGIBLE_JOB)

	// W1 becomes READY again -> J1 auto-requeues and W1 gets A2 with fence 2 carrying C1!
	w1.heartbeatBatch(t, pb.Availability_AVAILABILITY_READY)
	equal(t, h.job(id)["state"], "QUEUED")
	o2 := w1.claimBatch(t).GetOffer()
	if o2 == nil || o2.ResumeCheckpoint == nil {
		t.Fatalf("expected resume offer, got %v", o2)
	}
	equal(t, o2.Attempt.FencingToken, uint64(2))
	equal(t, o2.ResumeCheckpoint.CheckpointId, cpID)
	equal(t, o2.ResumeCheckpoint.ProcessedRecords, uint64(4500))

	// Stale attempt A1 commit rejected with FAILED_PRECONDITION.
	_, err = w1.client.CommitCheckpoint(rpcContext(), commitReq)
	equal(t, status.Code(err), codes.FailedPrecondition)

	// Accept without or with wrong resume_checkpoint_id fails FAILED_PRECONDITION.
	_, err = w1.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{Attempt: o2.Attempt})
	equal(t, status.Code(err), codes.FailedPrecondition)
	_, err = w1.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{Attempt: o2.Attempt, ResumeCheckpointId: proto.String("C999")})
	equal(t, status.Code(err), codes.FailedPrecondition)

	// Valid accept with matching resume_checkpoint_id succeeds.
	_, err = w1.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{Attempt: o2.Attempt, ResumeCheckpointId: proto.String(cpID)})
	must(t, err)
	equal(t, h.job(id)["execution_attempts_used"], float64(1))

	// Racing completion vs checkpoint: BeginCheckpoint then ReportResult succeeds -> subsequent CommitCheckpoint fails!
	_, err = w1.client.BeginCheckpoint(rpcContext(), &pb.BeginCheckpointRequest{Attempt: o2.Attempt, Reason: pb.PauseReason_PAUSE_REASON_MANUAL})
	must(t, err)
	rep := w1.report(t, result(o2.Attempt, 0, `{"status":"COMPLETED"}`))
	equal(t, rep.JobState, pb.JobState_JOB_STATE_SUCCEEDED)
	_, err = w1.client.CommitCheckpoint(rpcContext(), makeCommitReq(o2.Attempt, pb.PauseReason_PAUSE_REASON_MANUAL, 8000, strings.Repeat("c", 64), 2, 180000))
	equal(t, status.Code(err), codes.FailedPrecondition)
	equal(t, h.job(id)["state"], "SUCCEEDED")
}

func TestCheckpointManualControlsScopesAndConcurrentResume(t *testing.T) {
	h := newHarness(t)
	id := h.submit("batch-manual", batchSubmission)
	w := h.enroll("owner")
	w.heartbeatBatch(t, pb.Availability_AVAILABILITY_READY)
	o1 := w.claimBatch(t).GetOffer()
	_, err := w.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{Attempt: o1.Attempt})
	must(t, err)

	// Scope and ownership enforcement.
	code, _, _ := h.request(http.MethodPost, "/v1/jobs/"+id+"/pause", "no-control", "p-scope", `{"mode":"CHECKPOINT"}`)
	equal(t, code, 403)
	code, _, _ = h.request(http.MethodPost, "/v1/jobs/"+id+"/pause", "foreign", "p-foreign", `{"mode":"CHECKPOINT"}`)
	equal(t, code, 404)
	code, _, _ = h.request(http.MethodPost, "/v1/jobs/"+id+"/pause", "other-owner", "p-other", `{"mode":"CHECKPOINT"}`)
	equal(t, code, 404)

	// Manual pause sets pause_pending and delivers via HeartbeatResponse and RenewLeaseResponse.
	code, out, _ := h.request(http.MethodPost, "/v1/jobs/"+id+"/pause", token, "pause-1", `{"mode":"CHECKPOINT"}`)
	equal(t, code, 200)
	equal(t, out["pause_pending"], true)
	equal(t, out["replayed"], false)
	equal(t, h.job(id)["pause_pending"], true)
	hb := w.heartbeatBatch(t, pb.Availability_AVAILABILITY_BUSY)
	if hb.GetPauseRequestedAttempt() == nil || hb.PauseRequestedAttempt.AttemptId != o1.Attempt.AttemptId {
		t.Fatalf("expected pause delivery on heartbeat, got %v", hb)
	}
	ren, err := w.client.RenewLease(rpcContext(), &pb.RenewLeaseRequest{Attempt: o1.Attempt, RenewalSequence: 1})
	must(t, err)
	equal(t, ren.PauseRequested, true)

	// Worker commits checkpoint; job becomes PAUSED (MANUAL) and does NOT auto-resume on READY heartbeat.
	commitResp, err := w.client.CommitCheckpoint(rpcContext(), makeCommitReq(o1.Attempt, pb.PauseReason_PAUSE_REASON_MANUAL, 3000, strings.Repeat("d", 64), 1, 70000))
	must(t, err)
	cpID := commitResp.Checkpoint.CheckpointId
	w.heartbeatBatch(t, pb.Availability_AVAILABILITY_READY)
	equal(t, h.job(id)["state"], "PAUSED")
	equal(t, h.job(id)["pause_reason"], "MANUAL")
	equal(t, w.claimBatch(t).GetNoWork().GetReason(), pb.NoWorkReason_NO_WORK_REASON_NO_ELIGIBLE_JOB)

	// Foreign caller cannot resume; missing scope gets 403.
	code, _, _ = h.request(http.MethodPost, "/v1/jobs/"+id+"/resume", "foreign", "r-foreign", `{}`)
	equal(t, code, 404)
	code, _, _ = h.request(http.MethodPost, "/v1/jobs/"+id+"/resume", "no-control", "r-scope", `{}`)
	equal(t, code, 403)

	// Two simultaneous resume requests with different keys: exactly one succeeds (200), the other sees 409 STATE_CONFLICT.
	type res struct {
		key  string
		code int
		body map[string]any
		err  error
	}
	ch := make(chan res, 2)
	for _, k := range []string{"resume-a", "resume-b"} {
		go func(key string) {
			c, b, _, e := h.requestRaw(http.MethodPost, "/v1/jobs/"+id+"/resume", token, key, `{}`)
			ch <- res{key, c, b, e}
		}(k)
	}
	r1, r2 := <-ch, <-ch
	must(t, r1.err)
	must(t, r2.err)
	if r1.code+r2.code != 200+409 {
		t.Fatalf("expected one 200 and one 409 for simultaneous resumes, got %d and %d", r1.code, r2.code)
	}
	winKey := r1.key
	if r2.code == 200 {
		winKey = r2.key
	}
	// Replay of winning resume key returns 200 with replayed=true, even after job is claimed and running!
	o2 := w.claimBatch(t).GetOffer()
	if o2 == nil || o2.ResumeCheckpoint.GetCheckpointId() != cpID {
		t.Fatalf("expected resume offer carrying %s, got %v", cpID, o2)
	}
	_, err = w.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{Attempt: o2.Attempt, ResumeCheckpointId: proto.String(cpID)})
	must(t, err)
	code, out, _ = h.request(http.MethodPost, "/v1/jobs/"+id+"/resume", token, winKey, `{}`)
	equal(t, code, 200)
	equal(t, out["replayed"], true)
	// Replay of earlier pause key ("pause-1") must NOT re-pause attempt A2!
	code, out, _ = h.request(http.MethodPost, "/v1/jobs/"+id+"/pause", token, "pause-1", `{"mode":"CHECKPOINT"}`)
	equal(t, code, 200)
	equal(t, out["replayed"], true)
	if h.job(id)["pause_pending"] != nil {
		t.Fatal("replayed old pause key unexpectedly triggered pause on newer attempt")
	}
}

func TestCheckpointUnavailableAndZeroProgressBounds(t *testing.T) {
	h := newHarness(t)
	id := h.submit("batch-unavail", batchSubmission)
	w := h.enroll("owner")
	w.heartbeatBatch(t, pb.Availability_AVAILABILITY_READY)

	// Exercise zero-progress pause bound (max 2 consecutive zero-progress pauses).
	for i := 1; i <= 3; i++ {
		o := w.claimBatch(t).GetOffer()
		req := &pb.AcceptAttemptRequest{Attempt: o.Attempt}
		if o.ResumeCheckpoint != nil {
			req.ResumeCheckpointId = proto.String(o.ResumeCheckpoint.CheckpointId)
		}
		_, err := w.client.AcceptAttempt(rpcContext(), req)
		must(t, err)
		_, err = w.client.CommitCheckpoint(rpcContext(), makeCommitReq(o.Attempt, pb.PauseReason_PAUSE_REASON_OWNER_ACTIVITY, 0, strings.Repeat("e", 64), 0, 0))
		if i <= 2 {
			must(t, err)
			w.heartbeatBatch(t, pb.Availability_AVAILABILITY_READY)
		} else {
			equal(t, status.Code(err), codes.FailedPrecondition)
			// Commit with forward progress resets zero-progress counter and succeeds!
			_, err = w.client.CommitCheckpoint(rpcContext(), makeCommitReq(o.Attempt, pb.PauseReason_PAUSE_REASON_OWNER_ACTIVITY, 100, strings.Repeat("f", 64), 1, 2300))
			must(t, err)
		}
	}

	// Next offer carries C3; worker declines with CHECKPOINT_UNAVAILABLE -> job stays PAUSED with visible reason!
	w.heartbeatBatch(t, pb.Availability_AVAILABILITY_READY)
	o := w.claimBatch(t).GetOffer()
	if o == nil || o.ResumeCheckpoint == nil {
		t.Fatal("expected resume offer")
	}
	rej, err := w.client.RejectAttempt(rpcContext(), &pb.RejectAttemptRequest{
		Attempt:                o.Attempt,
		ConfirmedNeverLaunched: proto.Bool(true),
		Reason:                 pb.DeclineReason_DECLINE_REASON_CHECKPOINT_UNAVAILABLE,
		Detail:                 proto.String("manifest file missing"),
	})
	must(t, err)
	equal(t, rej.JobState, pb.JobState_JOB_STATE_PAUSED)
	snap := h.job(id)
	equal(t, snap["state"], "PAUSED")
	equal(t, snap["resume_eligible"], false)
	equal(t, snap["unavailable_reason"], "manifest file missing")
	// Worker cannot spin-claim unavailable job; explicit resume rejected with 409.
	w.heartbeatBatch(t, pb.Availability_AVAILABILITY_READY)
	equal(t, w.claimBatch(t).GetNoWork().GetReason(), pb.NoWorkReason_NO_WORK_REASON_NO_ELIGIBLE_JOB)
	code, _, _ := h.request(http.MethodPost, "/v1/jobs/"+id+"/resume", token, "try-unavail", `{}`)
	equal(t, code, 409)
}

func TestCheckpointUpgradeFromSchema2(t *testing.T) {
	h := newHarness(t)
	cpuID := h.submit("v2-cpu", sum)
	gpuID := h.submit("v2-gpu", gpuSubmission)
	w := h.enroll("owner")
	w.heartbeat(t)
	a := w.claim(t).GetOffer().Attempt
	w.accept(t, a)
	w.report(t, result(a, 0, "5050"))
	beforeCPU := h.job(cpuID)
	beforeGPU := h.job(gpuID)
	delete(beforeCPU, "trace_id")
	delete(beforeGPU, "trace_id")

	h.stop()
	// Revert schema 6, 5, 4 and schema 3 objects to simulate a populated schema-2 database.
	h.exec(`
		DROP TABLE IF EXISTS replay_evaluations, checkpoint_blobs, checkpoint_upload_blobs, checkpoint_uploads;
		DROP SEQUENCE IF EXISTS replay_evaluation_ids, checkpoint_upload_ids;
		ALTER TABLE attempts DROP COLUMN IF EXISTS migrated_from_device;
		ALTER TABLE checkpoints DROP COLUMN IF EXISTS storage_mode, DROP COLUMN IF EXISTS portable, DROP COLUMN IF EXISTS source_os, DROP COLUMN IF EXISTS source_arch, DROP COLUMN IF EXISTS manifest_json, DROP COLUMN IF EXISTS expires_at;
		DROP TABLE IF EXISTS agent_session_usage, job_telemetry;
		ALTER TABLE audit_events DROP COLUMN IF EXISTS session_id, DROP COLUMN IF EXISTS trace_id;
		ALTER TABLE approvals DROP COLUMN IF EXISTS session_id, DROP COLUMN IF EXISTS trace_id;
		ALTER TABLE attempts DROP COLUMN IF EXISTS created_at, DROP COLUMN IF EXISTS started_at, DROP COLUMN IF EXISTS completed_at, DROP COLUMN IF EXISTS staging_ms, DROP COLUMN IF EXISTS runtime_ms, DROP COLUMN IF EXISTS checkpoint_ms;
		ALTER TABLE jobs DROP COLUMN IF EXISTS session_id, DROP COLUMN IF EXISTS trace_id, DROP COLUMN IF EXISTS created_at, DROP COLUMN IF EXISTS updated_at, DROP COLUMN IF EXISTS completed_at;
		DROP TABLE IF EXISTS agent_sessions;
		DROP SEQUENCE IF EXISTS agent_session_ids;
		DROP INDEX IF EXISTS idx_jobs_approval_id;
		ALTER TABLE jobs DROP COLUMN IF EXISTS approval_id, DROP COLUMN IF EXISTS project_alias, DROP COLUMN IF EXISTS cancellation_outcome, DROP COLUMN IF EXISTS cancel_reason, DROP COLUMN IF EXISTS cancel_requested_at, DROP COLUMN IF EXISTS cancel_requested;
		DROP TABLE IF EXISTS approvals;
		DROP SEQUENCE IF EXISTS approval_ids;
		ALTER TABLE jobs DROP COLUMN snapshot_id, DROP COLUMN staging_failures, DROP COLUMN failure_detail;
		DROP TABLE audit_events, artifact_uploads, artifacts, upload_session_blobs, upload_sessions, snapshot_blobs, snapshots, blobs;
		DROP SEQUENCE artifact_upload_ids, artifact_ids, snapshot_ids, upload_session_ids;
		DROP TABLE job_controls;
		ALTER TABLE attempts DROP COLUMN profile_revision, DROP COLUMN image_digest;
		ALTER TABLE attempts DROP COLUMN resume_checkpoint, DROP COLUMN committed_checkpoint, DROP COLUMN pause_reason, DROP COLUMN checkpoint_payload, DROP COLUMN decline_detail;
		ALTER TABLE jobs DROP COLUMN current_checkpoint, DROP COLUMN pause_reason, DROP COLUMN pause_requested, DROP COLUMN pause_requested_attempt, DROP COLUMN pause_count, DROP COLUMN zero_progress_pauses, DROP COLUMN unavailable_reason;
		DROP TABLE checkpoints;
		DROP SEQUENCE checkpoint_ids;
		DROP INDEX live_job;
		DROP INDEX live_device;
		CREATE UNIQUE INDEX live_job ON attempts(job) WHERE state IN ('OFFERED','RUNNING');
		CREATE UNIQUE INDEX live_device ON attempts(device) WHERE state IN ('OFFERED','RUNNING');
		ALTER TABLE jobs DROP CONSTRAINT jobs_state_check;
		ALTER TABLE jobs ADD CONSTRAINT jobs_state_check CHECK (state IN ('QUEUED','LEASED','RUNNING','SUCCEEDED','FAILED','LOST'));
		ALTER TABLE attempts DROP CONSTRAINT attempts_state_check;
		ALTER TABLE attempts ADD CONSTRAINT attempts_state_check CHECK (state IN ('OFFERED','RUNNING','DECLINED','EXPIRED','SUCCEEDED','FAILED','LOST'));
		DROP TABLE IF EXISTS service_controls, service_health_events, service_instances, services;
		DROP SEQUENCE IF EXISTS service_instance_ids, service_ids;
		DELETE FROM fabric_schema WHERE version >= 3;
	`)
	h.start()
	equal(t, h.count("SELECT max(version) FROM fabric_schema"), 9)
	equal(t, h.job(cpuID), beforeCPU)
	equal(t, h.job(gpuID), beforeGPU)
	// Submission replay preserves original IDs.
	code, out, _ := h.request(http.MethodPost, "/v1/jobs", token, "v2-cpu", sum)
	equal(t, code, 200)
	equal(t, out["job_id"], cpuID)
	code, out, _ = h.request(http.MethodPost, "/v1/jobs", token, "v2-gpu", gpuSubmission)
	equal(t, code, 200)
	equal(t, out["job_id"], gpuID)
}
