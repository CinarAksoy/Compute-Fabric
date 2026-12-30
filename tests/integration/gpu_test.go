package integration

import (
	"net/http"
	"strings"
	"testing"

	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const gpuSubmission = `{"command_id":"gpu_demo","arguments":["1000","10"],"workspace_id":"demo","requirements":{"logical_cpu_cores":1,"memory_mib":256,"os":"WINDOWS","architecture":"AMD64","gpu":{"version":1,"runtime":"CUDA_PTX_60","min_vram_mib":256}},"timeout_seconds":60}`

func TestGPUPlacementReplayAndLegacyClaims(t *testing.T) {
	h := newHarness(t)
	for _, bad := range []string{strings.Replace(gpuSubmission, "CUDA_PTX_60", "OTHER_RUNTIME", 1), strings.Replace(gpuSubmission, `"min_vram_mib":256`, `"min_vram_mib":255`, 1), strings.Replace(gpuSubmission, `"version":1`, `"version":2`, 1)} {
		code, _, _ := h.request(http.MethodPost, "/v1/jobs", token, "invalid-gpu", bad)
		equal(t, code, 400)
	}
	first := h.submit("gpu-first", gpuSubmission)
	second := h.submit("gpu-second", gpuSubmission)
	cpu := h.submit("cpu", sum)
	w := h.enroll("owner")
	w.heartbeat(t)
	offer := w.claim(t).GetOffer()
	equal(t, offer.Attempt.JobId, cpu)
	w.accept(t, offer.Attempt)
	w.report(t, result(offer.Attempt, 0, "5050"))
	equal(t, h.job(first)["state"], "QUEUED")
	equal(t, w.claim(t).GetNoWork().Reason, pb.NoWorkReason_NO_WORK_REASON_NO_ELIGIBLE_JOB)
	const a = "GPU-00000000-0000-0000-0000-000000000001"
	const b = "GPU-00000000-0000-0000-0000-000000000002"
	makeGPU := func(id string, free, age uint32) *pb.GpuDevice {
		return &pb.GpuDevice{Id: id, Runtime: scheduler.GPURuntime, TotalVramMib: 8192, FreeVramMib: free, AvailableVramMib: free, SampleAgeMs: age, CudaDriverVersion: 12080}
	}
	caps := &pb.Capabilities{Os: 1, Architecture: 1, LogicalCpuCores: 4, MemoryMib: 4096, SupportedCommands: []*pb.CommandWorkspace{{CommandId: "sum", WorkspaceId: "demo"}, {CommandId: "gpu_demo", WorkspaceId: "demo"}}, Gpu: &pb.GpuCapabilities{Version: 1}}
	heartbeat := func(gpus ...*pb.GpuDevice) {
		caps.Gpu.Devices = gpus
		_, err := w.client.Heartbeat(rpcContext(), &pb.HeartbeatRequest{Capabilities: caps, Availability: 1})
		must(t, err)
	}
	claim := func() *pb.ClaimWorkResponse {
		r, err := w.client.ClaimWork(rpcContext(), &pb.ClaimWorkRequest{GpuVersion: 1})
		must(t, err)
		return r
	}
	heartbeat()
	equal(t, claim().GetNoWork().Reason, pb.NoWorkReason_NO_WORK_REASON_NO_ELIGIBLE_JOB)
	heartbeat(makeGPU(a, 255, 0), makeGPU(b, 4096, 10000))
	equal(t, claim().GetNoWork().Reason, pb.NoWorkReason_NO_WORK_REASON_NO_ELIGIBLE_JOB)
	invalid := makeGPU(a, 4096, 0)
	invalid.Runtime = "OTHER_RUNTIME"
	caps.Gpu.Devices = []*pb.GpuDevice{invalid}
	_, err := w.client.Heartbeat(rpcContext(), &pb.HeartbeatRequest{Capabilities: caps, Availability: 1})
	equal(t, status.Code(err), codes.InvalidArgument)
	heartbeat(makeGPU(b, 4096, 0), makeGPU(a, 4096, 0))
	equal(t, w.claim(t).GetNoWork().Reason, pb.NoWorkReason_NO_WORK_REASON_NO_ELIGIBLE_JOB)
	gpu := claim().GetOffer()
	if gpu == nil {
		t.Fatal("missing GPU assignment")
	}
	equal(t, gpu.Attempt.JobId, first)
	equal(t, gpu.GetSelectedGpuId(), a)
	equal(t, h.job(first)["latest_attempt"].(map[string]any)["selected_gpu_id"], a)
	heartbeat(makeGPU(b, 4096, 0))
	replayed := claim().GetOffer()
	if !proto.Equal(replayed.Attempt, gpu.Attempt) || replayed.GetSelectedGpuId() != a {
		t.Fatal("selection changed on replay")
	}
	equal(t, w.claim(t).GetNoWork().Reason, pb.NoWorkReason_NO_WORK_REASON_SLOT_BUSY)
	_, err = w.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{Attempt: gpu.Attempt, SelectedGpuId: proto.String(b)})
	equal(t, status.Code(err), codes.FailedPrecondition)
	_, err = w.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{Attempt: gpu.Attempt})
	equal(t, status.Code(err), codes.FailedPrecondition)
	// The local Worker would confirm a decline for lost capacity before launch.
	_, err = w.client.RejectAttempt(rpcContext(), &pb.RejectAttemptRequest{Attempt: gpu.Attempt, ConfirmedNeverLaunched: proto.Bool(true), Reason: pb.DeclineReason_DECLINE_REASON_RESOURCES_UNAVAILABLE})
	must(t, err)
	equal(t, h.job(first)["execution_attempts_used"], float64(0))
	gpu = claim().GetOffer()
	equal(t, gpu.Attempt.JobId, first)
	equal(t, gpu.GetSelectedGpuId(), b)
	_, err = w.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{Attempt: gpu.Attempt, SelectedGpuId: proto.String(b)})
	must(t, err)
	equal(t, claim().GetNoWork().Reason, pb.NoWorkReason_NO_WORK_REASON_SLOT_BUSY)
	equal(t, h.job(second)["state"], "QUEUED")
	w.report(t, result(gpu.Attempt, 0, "simulated GPU checksum"))
	h.restart()
	equal(t, h.job(first)["state"], "SUCCEEDED")
	equal(t, h.job(first)["latest_attempt"].(map[string]any)["selected_gpu_id"], b)
	code, out, _ := h.request(http.MethodPost, "/v1/jobs", token, "gpu-first", gpuSubmission)
	equal(t, code, 200)
	equal(t, out["job_id"], first)
	code, out, _ = h.request(http.MethodPost, "/v1/jobs", token, "cpu", sum)
	equal(t, code, 200)
	equal(t, out["job_id"], cpu)
}

func TestGPUStorageUpgradePreservesCPUHistory(t *testing.T) {
	h := newHarness(t)
	id := h.submit("before-upgrade", sum)
	w := h.enroll("owner")
	w.heartbeat(t)
	a := w.claim(t).GetOffer().Attempt
	w.accept(t, a)
	w.report(t, result(a, 0, "5050"))
	before := h.job(id)
	delete(before, "trace_id")
	h.stop()
	// Restore the exact v1 attempt layout while preserving old rows and bytes.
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
		ALTER TABLE attempts DROP COLUMN selected_gpu_id, DROP COLUMN resume_checkpoint, DROP COLUMN committed_checkpoint, DROP COLUMN pause_reason, DROP COLUMN checkpoint_payload, DROP COLUMN decline_detail;
		ALTER TABLE attempts DROP COLUMN profile_revision, DROP COLUMN image_digest;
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
		DELETE FROM fabric_schema WHERE version >= 2;
	`)
	h.start()
	equal(t, h.count("SELECT max(version) FROM fabric_schema"), 9)
	equal(t, h.job(id), before)
	code, out, _ := h.request(http.MethodPost, "/v1/jobs", token, "before-upgrade", sum)
	equal(t, code, 200)
	equal(t, out["job_id"], id)
}
