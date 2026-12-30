package integration

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/identity"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/store"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
)

func (h *harness) addStep14Callers(t *testing.T) {
	t.Helper()
	path := filepath.Join(h.dir, "callers.json")
	raw, err := os.ReadFile(path)
	must(t, err)
	var list []map[string]any
	must(t, json.Unmarshal(raw, &list))
	list = append(list,
		map[string]any{
			"owner": "owner", "subject": "s14-owner-admin", "type": "static",
			"sha256": hex.EncodeToString(store.Digest("tok-s14-admin")),
			"scopes": []string{"devices:read", "jobs:admin", "audit:read", "monitoring:read"},
		},
		map[string]any{
			"owner": "owner", "subject": "s14-readonly-audit", "type": "static",
			"sha256": hex.EncodeToString(store.Digest("tok-s14-audit")),
			"scopes": []string{"audit:read", "monitoring:read"},
		},
		map[string]any{
			"owner": "owner", "subject": "s14-audit-only", "type": "static",
			"sha256": hex.EncodeToString(store.Digest("tok-s14-audit-only")),
			"scopes": []string{"audit:read"},
		},
		map[string]any{
			"owner": "owner", "subject": "s14-monitor-only", "type": "static",
			"sha256": hex.EncodeToString(store.Digest("tok-s14-monitor-only")),
			"scopes": []string{"monitoring:read"},
		},
		map[string]any{
			"owner": "owner", "subject": "s14-audit-plus-ctrl", "type": "static",
			"sha256": hex.EncodeToString(store.Digest("tok-s14-audit-ctrl")),
			"scopes": []string{"audit:read", "jobs:control"},
		},
		map[string]any{
			"owner": "owner", "subject": "s14-agent-a", "type": "delegated",
			"sha256": hex.EncodeToString(store.Digest("tok-s14-agent-a")),
			"scopes": []string{"devices:read", "jobs:submit", "jobs:read", "jobs:control", "profiles:run"},
			"delegation": map[string]any{
				"allowed_projects":     []string{"calc-demo"},
				"preapproved_profiles": []string{"batch", "gpu_demo"},
				"max_cpu_cores":        4,
				"max_memory_mib":       1024,
				"max_timeout_seconds":  300,
			},
		},
		map[string]any{
			"owner": "owner", "subject": "s14-agent-b", "type": "delegated",
			"sha256": hex.EncodeToString(store.Digest("tok-s14-agent-b")),
			"scopes": []string{"devices:read", "jobs:submit", "jobs:read", "jobs:control", "profiles:run"},
			"delegation": map[string]any{
				"allowed_projects":     []string{"calc-demo"},
				"preapproved_profiles": []string{"batch"},
				"max_cpu_cores":        4,
				"max_memory_mib":       1024,
				"max_timeout_seconds":  300,
			},
		},
	)
	updated, err := json.Marshal(list)
	must(t, err)
	must(t, os.WriteFile(path, updated, 0600))
	future := time.Now().Add(3 * time.Second)
	_ = os.Chtimes(path, future, future)
}

func TestStep14JobListAdminScopeAndComputeMS(t *testing.T) {
	// ParseCallers must strictly reject jobs:admin on delegated callers.
	badCallers, _ := json.Marshal([]map[string]any{{
		"owner": "owner", "subject": "bad-agent", "type": "delegated",
		"sha256": hex.EncodeToString(store.Digest("tok-bad-s14")),
		"scopes": []string{"jobs:admin"},
		"delegation": map[string]any{
			"allowed_projects": []string{"calc-demo"},
		},
	}})
	if _, err := identity.ParseCallers(badCallers); err == nil {
		t.Fatal("ParseCallers accepted jobs:admin on delegated caller")
	}

	h := newHarness(t)
	ctx := context.Background()
	h.addStep14Callers(t)

	ownerAdmin := h.agentClient("tok-s14-admin")
	readOnly := h.agentClient("tok-s14-audit")
	auditCtrl := h.agentClient("tok-s14-audit-ctrl")
	agentA := h.agentClient("tok-s14-agent-a")
	agentB := h.agentClient("tok-s14-agent-b")

	// Submit 3 jobs across agentA (batch + gpu_demo) and agentB (batch).
	j1, err := agentA.SubmitBatch(ctx, "s14-b1", client.BatchRequest{Records: 100})
	must(t, err)
	j2, err := agentB.SubmitBatch(ctx, "s14-b2", client.BatchRequest{Records: 200})
	must(t, err)
	j3, err := agentA.SubmitGPUDemo(ctx, "s14-g1", client.GPUDemoRequest{Elements: 3, Rounds: 1})
	must(t, err)

	// 1. Keyset pagination newest-first + filtering + no stdout/stderr in list rows.
	page1, err := ownerAdmin.ListJobs(ctx, client.ListJobsOptions{Subject: "all", Limit: 2})
	must(t, err)
	equal(t, len(page1.Jobs), 2)
	equal(t, page1.Jobs[0].JobID, j3.JobID)
	equal(t, page1.Jobs[1].JobID, j2.JobID)
	if page1.NextCursor == "" {
		t.Fatal("expected non-empty next_cursor on page 1")
	}
	page2, err := ownerAdmin.ListJobs(ctx, client.ListJobsOptions{Subject: "all", Limit: 2, Cursor: page1.NextCursor})
	must(t, err)
	equal(t, len(page2.Jobs), 1)
	equal(t, page2.Jobs[0].JobID, j1.JobID)
	equal(t, page2.NextCursor, "")

	gpuOnly, err := ownerAdmin.ListJobs(ctx, client.ListJobsOptions{Subject: "all", CommandID: "gpu_demo"})
	must(t, err)
	equal(t, len(gpuOnly.Jobs), 1)
	equal(t, gpuOnly.Jobs[0].JobID, j3.JobID)

	rawListBytes, err := json.Marshal(page1)
	must(t, err)
	if string(rawListBytes) == "" || jsonContainsKey(rawListBytes, "stdout") || jsonContainsKey(rawListBytes, "stderr") {
		t.Fatalf("unexpected stdout/stderr in GET /v1/jobs payload: %s", string(rawListBytes))
	}

	// 2. Delegated isolation: agentA sees only its own jobs and gets 403 on foreign/all.
	selfA, err := agentA.ListJobs(ctx, client.ListJobsOptions{})
	must(t, err)
	equal(t, len(selfA.Jobs), 2)
	if _, err := agentA.ListJobs(ctx, client.ListJobsOptions{Subject: "all"}); err == nil {
		t.Fatal("expected 403 for delegated subject=all")
	} else if apiErr, ok := err.(*client.APIError); !ok || apiErr.Status != 403 {
		t.Fatalf("expected 403, got %v", err)
	}
	if _, err := agentA.ListJobs(ctx, client.ListJobsOptions{Subject: "s14-agent-b"}); err == nil {
		t.Fatal("expected 403 for delegated foreign subject")
	} else if apiErr, ok := err.(*client.APIError); !ok || apiErr.Status != 403 {
		t.Fatalf("expected 403, got %v", err)
	}
	if _, err := agentA.GetJob(ctx, j2.JobID); err == nil {
		t.Fatal("expected 404 for foreign job lookup")
	} else if apiErr, ok := err.(*client.APIError); !ok || apiErr.Status != 404 {
		t.Fatalf("expected 404, got %v", err)
	}

	// 3. Read-only audit:read / monitoring:read can inspect owner-wide jobs, but cannot mutate or read foreign artifacts.
	auditList, err := readOnly.ListJobs(ctx, client.ListJobsOptions{Subject: "all"})
	must(t, err)
	equal(t, len(auditList.Jobs), 3)
	if _, err := readOnly.GetJob(ctx, j2.JobID); err != nil {
		t.Fatalf("expected audit:read to inspect owner job %s: %v", j2.JobID, err)
	}
	if _, err := readOnly.PauseJob(ctx, j2.JobID, "ro-pause"); err == nil {
		t.Fatal("expected 403 for read-only pause")
	} else if apiErr, ok := err.(*client.APIError); !ok || apiErr.Status != 403 {
		t.Fatalf("expected 403, got %v", err)
	}
	if _, err := readOnly.CancelJob(ctx, j2.JobID, "ro-cancel", "no"); err == nil {
		t.Fatal("expected 403 for read-only cancel")
	} else if apiErr, ok := err.(*client.APIError); !ok || apiErr.Status != 403 {
		t.Fatalf("expected 403, got %v", err)
	}
	if _, err := readOnly.ListArtifacts(ctx, j2.JobID, client.ListArtifactsOptions{}); err == nil {
		t.Fatal("expected 403 for read-only artifact listing")
	} else if apiErr, ok := err.(*client.APIError); !ok || apiErr.Status != 403 {
		t.Fatalf("expected 403, got %v", err)
	}
	if _, err := auditCtrl.PauseJob(ctx, j2.JobID, "ac-pause"); err == nil {
		t.Fatal("expected 403 for audit:read+jobs:control on foreign job")
	} else if apiErr, ok := err.(*client.APIError); !ok || apiErr.Status != 403 {
		t.Fatalf("expected 403, got %v", err)
	}

	// 4. Owner with jobs:admin pauses, resumes, and cancels delegated agent's job with audit records.
	paused, err := ownerAdmin.PauseJob(ctx, j2.JobID, "admin-pause-1")
	must(t, err)
	equal(t, paused.State, "PAUSED")
	resumed, err := ownerAdmin.ResumeJob(ctx, j2.JobID, "admin-resume-1")
	must(t, err)
	equal(t, resumed.State, "QUEUED")
	cancelled, err := ownerAdmin.CancelJob(ctx, j2.JobID, "admin-cancel-1", "owner intervention")
	must(t, err)
	equal(t, cancelled.State, "CANCELLED")
	// jobs:admin can also list artifacts on delegated agent's job.
	if _, err := ownerAdmin.ListArtifacts(ctx, j2.JobID, client.ListArtifactsOptions{}); err != nil {
		t.Fatalf("expected jobs:admin artifact list access: %v", err)
	}

	events, err := ownerAdmin.ListAuditEvents(ctx, "", "s14-owner-admin", 20)
	must(t, err)
	seen := map[string]bool{}
	for _, ev := range events {
		if ev.ResourceID == j2.JobID {
			seen[ev.Action] = true
		}
	}
	for _, act := range []string{"job.pause", "job.resume", "job.cancel"} {
		if !seen[act] {
			t.Fatalf("missing owner admin audit event %s for %s (saw %v)", act, j2.JobID, seen)
		}
		var meta map[string]any
		var raw []byte
		must(t, h.db.QueryRow(ctx, "SELECT metadata_json FROM audit_events WHERE action=$1 AND resource_id=$2 AND subject='s14-owner-admin' ORDER BY id DESC LIMIT 1", act, j2.JobID).Scan(&raw))
		must(t, json.Unmarshal(raw, &meta))
		if meta["job_subject"] != "s14-agent-b" || meta["owner_admin"] != true {
			t.Fatalf("owner admin %s audit metadata = %v", act, meta)
		}
	}

	// 5. Complete one CPU batch job (j1) and one GPU job (j3) and verify compute_ms split.
	w, _ := h.enrollWorker(t, "s14-worker")
	gpuUUID := "GPU-00000000-0000-0000-0000-000000000014"
	_, err = w.Heartbeat(ctx, &pb.HeartbeatRequest{
		Capabilities: &pb.Capabilities{
			Os:              pb.OperatingSystem_OPERATING_SYSTEM_WINDOWS,
			Architecture:    pb.Architecture_ARCHITECTURE_AMD64,
			LogicalCpuCores: 4,
			MemoryMib:       4096,
			SupportedCommands: []*pb.CommandWorkspace{
				{CommandId: "batch", WorkspaceId: "demo"},
				{CommandId: "gpu_demo", WorkspaceId: "demo"},
			},
			Checkpoint: &pb.CheckpointCapabilities{
				Version:        scheduler.CheckpointVersion,
				FormatVersion:  scheduler.CheckpointFormatVersion,
				RuntimeVersion: scheduler.CheckpointRuntimeVersion,
			},
			Gpu: &pb.GpuCapabilities{
				Version: scheduler.GPUVersion,
				Devices: []*pb.GpuDevice{{
					Id:                gpuUUID,
					Runtime:           scheduler.GPURuntime,
					TotalVramMib:      8192,
					FreeVramMib:       4096,
					AvailableVramMib:  3840,
					SampleAgeMs:       100,
					CudaDriverVersion: 12080,
				}},
			},
		},
		Availability: pb.Availability_AVAILABILITY_READY,
	})
	must(t, err)

	// Run j1 (CPU batch, 1200ms)
	claim1, err := w.ClaimWork(ctx, &pb.ClaimWorkRequest{CheckpointVersion: 1, GpuVersion: 1})
	must(t, err)
	equal(t, claim1.GetOffer().GetAttempt().GetJobId(), j1.JobID)
	_, err = w.AcceptAttempt(ctx, &pb.AcceptAttemptRequest{Attempt: claim1.GetOffer().GetAttempt()})
	must(t, err)
	zero := int32(0)
	notTrunc := false
	_, err = w.ReportResult(ctx, &pb.ReportResultRequest{
		Attempt: claim1.GetOffer().GetAttempt(),
		Result: &pb.Result{
			Outcome:  pb.ResultOutcome_RESULT_OUTCOME_EXITED,
			ExitCode: &zero,
			Stdout:   &pb.CapturedOutput{Data: []byte(`{"processed_records":100}`), Truncated: &notTrunc},
			Stderr:   &pb.CapturedOutput{Data: []byte{}, Truncated: &notTrunc},
		},
		Timings: &pb.AttemptTimings{StagingMs: 10, RuntimeMs: 1200, CheckpointMs: 0},
	})
	must(t, err)

	// Run j3 (GPU demo, 2500ms)
	claim2, err := w.ClaimWork(ctx, &pb.ClaimWorkRequest{CheckpointVersion: 1, GpuVersion: 1})
	must(t, err)
	equal(t, claim2.GetOffer().GetAttempt().GetJobId(), j3.JobID)
	selGPU := claim2.GetOffer().GetSelectedGpuId()
	equal(t, selGPU, gpuUUID)
	_, err = w.AcceptAttempt(ctx, &pb.AcceptAttemptRequest{Attempt: claim2.GetOffer().GetAttempt(), SelectedGpuId: &selGPU})
	must(t, err)
	_, err = w.ReportResult(ctx, &pb.ReportResultRequest{
		Attempt: claim2.GetOffer().GetAttempt(),
		Result: &pb.Result{
			Outcome:  pb.ResultOutcome_RESULT_OUTCOME_EXITED,
			ExitCode: &zero,
			Stdout:   &pb.CapturedOutput{Data: []byte(`{"checksum":56,"elements":3,"gpu_id":"` + gpuUUID + `","rounds":1}`), Truncated: &notTrunc},
			Stderr:   &pb.CapturedOutput{Data: []byte{}, Truncated: &notTrunc},
		},
		Timings: &pb.AttemptTimings{StagingMs: 0, RuntimeMs: 2500, CheckpointMs: 0},
	})
	must(t, err)

	summary, err := ownerAdmin.GetMonitoringSummary(ctx, "24h", "all")
	must(t, err)
	if summary.ComputeMS == nil {
		t.Fatal("expected compute_ms on MonitoringSummary")
	}
	equal(t, summary.ComputeMS.CPURuntimeMS, int64(1200))
	equal(t, summary.ComputeMS.GPURuntimeMS, int64(2500))
	equal(t, summary.ComputeMS.TotalRuntimeMS, int64(3700))
	equal(t, summary.ComputeMS.WindowMS, int64(24*time.Hour/time.Millisecond))

	// 6. Read-only owner inspectors see another subject's job lifecycle but
	// never its workload output; jobs:admin and the owning subject do.
	resultOf := func(tok, id string) map[string]any {
		t.Helper()
		code, out, _ := h.request("GET", "/v1/jobs/"+id, tok, "", "")
		equal(t, code, 200)
		la, _ := out["latest_attempt"].(map[string]any)
		res, _ := la["result"].(map[string]any)
		if res == nil {
			t.Fatalf("missing latest_attempt.result for %s: %v", id, out)
		}
		return res
	}
	for _, tok := range []string{"tok-s14-audit-only", "tok-s14-monitor-only", "tok-s14-audit"} {
		res := resultOf(tok, j1.JobID)
		_, hasOut := res["stdout"]
		_, hasErr := res["stderr"]
		if hasOut || hasErr || res["output_withheld"] != true || res["outcome"] != "EXITED" {
			t.Fatalf("%s read foreign workload output: %v", tok, res)
		}
	}
	for _, tok := range []string{"tok-s14-admin", "tok-s14-agent-a"} {
		res := resultOf(tok, j1.JobID)
		stdout, _ := res["stdout"].(map[string]any)
		data, _ := stdout["data"].(string)
		decoded, err := base64.StdEncoding.DecodeString(data)
		must(t, err)
		if _, withheld := res["output_withheld"]; withheld || string(decoded) != `{"processed_records":100}` || res["stderr"] == nil {
			t.Fatalf("%s could not read job output: %v", tok, res)
		}
	}
	inspected, err := readOnly.GetJob(ctx, j1.JobID)
	must(t, err)
	if r := inspected.LatestAttempt.Result; r == nil || !r.OutputWithheld || r.Stdout != nil || r.Stderr != nil {
		t.Fatalf("typed client result for read-only inspector = %+v", r)
	}
}

// An owner's jobs:admin pause of a delegated agent's job stays in force until
// jobs:admin resumes it; the agent's jobs:control cannot undo it, not even by
// re-pausing first, and losing the audit history fails closed.
func TestStep14OwnerAdminPauseRequiresAdminResume(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.addStep14Callers(t)
	ownerAdmin := h.agentClient("tok-s14-admin")
	agentA := h.agentClient("tok-s14-agent-a")

	expect403 := func(err error, what string) {
		t.Helper()
		if apiErr, ok := err.(*client.APIError); !ok || apiErr.Status != 403 {
			t.Fatalf("%s: expected 403, got %v", what, err)
		}
	}

	job, err := agentA.SubmitBatch(ctx, "s14-hold-1", client.BatchRequest{Records: 100})
	must(t, err)

	// The agent's own pause and resume are unaffected.
	p, err := agentA.PauseJob(ctx, job.JobID, "agent-pause-0")
	must(t, err)
	equal(t, p.State, "PAUSED")
	r, err := agentA.ResumeJob(ctx, job.JobID, "agent-resume-0")
	must(t, err)
	equal(t, r.State, "QUEUED")

	// Owner admin pause holds against the agent.
	p, err = ownerAdmin.PauseJob(ctx, job.JobID, "admin-pause-1")
	must(t, err)
	equal(t, p.State, "PAUSED")
	_, err = agentA.ResumeJob(ctx, job.JobID, "agent-resume-1")
	expect403(err, "agent resume after owner admin pause")
	detail, err := ownerAdmin.GetJob(ctx, job.JobID)
	must(t, err)
	equal(t, detail.State, "PAUSED")

	var denied int
	must(t, h.db.QueryRow(ctx, "SELECT count(*) FROM audit_events WHERE action='job.resume' AND outcome='FORBIDDEN' AND subject='s14-agent-a' AND resource_id=$1", job.JobID).Scan(&denied))
	equal(t, denied, 1)

	// Re-pausing first does not let the agent take over the pause.
	p, err = agentA.PauseJob(ctx, job.JobID, "agent-pause-2")
	must(t, err)
	equal(t, p.State, "PAUSED")
	_, err = agentA.ResumeJob(ctx, job.JobID, "agent-resume-2")
	expect403(err, "agent resume after re-pausing an owner admin pause")

	// jobs:admin lifts the hold; later agent pauses are the agent's own again.
	r, err = ownerAdmin.ResumeJob(ctx, job.JobID, "admin-resume-1")
	must(t, err)
	equal(t, r.State, "QUEUED")
	_, err = agentA.PauseJob(ctx, job.JobID, "agent-pause-3")
	must(t, err)
	r, err = agentA.ResumeJob(ctx, job.JobID, "agent-resume-3")
	must(t, err)
	equal(t, r.State, "QUEUED")

	// A second owner admin pause holds again.
	_, err = ownerAdmin.PauseJob(ctx, job.JobID, "admin-pause-2")
	must(t, err)
	_, err = agentA.ResumeJob(ctx, job.JobID, "agent-resume-4")
	expect403(err, "agent resume after second owner admin pause")

	// If retention purged the audit history, the foreign PAUSE control still holds.
	h.exec("DELETE FROM audit_events WHERE resource_id=$1", job.JobID)
	_, err = agentA.ResumeJob(ctx, job.JobID, "agent-resume-5")
	expect403(err, "agent resume after audit history purge")
	r, err = ownerAdmin.ResumeJob(ctx, job.JobID, "admin-resume-2")
	must(t, err)
	equal(t, r.State, "QUEUED")
	_, err = agentA.PauseJob(ctx, job.JobID, "agent-pause-6")
	must(t, err)
	r, err = agentA.ResumeJob(ctx, job.JobID, "agent-resume-6")
	must(t, err)
	equal(t, r.State, "QUEUED")
}

func jsonContainsKey(raw []byte, key string) bool {
	var v any
	if json.Unmarshal(raw, &v) != nil {
		return false
	}
	var walk func(any) bool
	walk = func(x any) bool {
		switch t := x.(type) {
		case map[string]any:
			if _, ok := t[key]; ok {
				return true
			}
			for _, val := range t {
				if walk(val) {
					return true
				}
			}
		case []any:
			for _, elem := range t {
				if walk(elem) {
					return true
				}
			}
		}
		return false
	}
	return walk(v)
}
