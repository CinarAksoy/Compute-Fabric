package integration

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/demo"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/store"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"github.com/jackc/pgx/v5"
)

func TestStep12SessionRestartRecovery(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()

	// Add Step 12 session-enabled callers via hot-reloaded callers.json.
	h.addStep12Callers(t)

	agent1 := h.agentClient("tok-secret-s12-agent-a")
	agentForeign := h.agentClient("tok-secret-s12-agent-b")
	ownerAdmin := h.agentClient("owner-approver")

	// 1. Create AS1 with idempotency replay & conflict checks.
	traceID := "tr_1122334455667788"
	ctxTraced := client.WithTraceID(ctx, traceID)
	sess, err := agent1.CreateAgentSession(ctxTraced, "sess-key-1", client.CreateAgentSessionRequest{
		ProjectAlias: "calc-demo",
		StateJSON:    map[string]any{"stage": "initial", "step": 1},
	})
	must(t, err)
	equal(t, sess.SessionID, "AS1")
	equal(t, sess.State, "ACTIVE")
	equal(t, sess.Version, 1)
	equal(t, sess.TraceID, traceID)
	equal(t, sess.Replayed, false)

	replay, err := agent1.CreateAgentSession(ctxTraced, "sess-key-1", client.CreateAgentSessionRequest{
		ProjectAlias: "calc-demo",
		StateJSON:    map[string]any{"stage": "initial", "step": 1},
	})
	must(t, err)
	equal(t, replay.SessionID, "AS1")
	equal(t, replay.Replayed, true)

	_, err = agent1.CreateAgentSession(ctxTraced, "sess-key-1", client.CreateAgentSessionRequest{
		ProjectAlias: "calc-demo",
		StateJSON:    map[string]any{"stage": "conflicting"},
	})
	assertAPIStatus(t, err, 409, "IDEMPOTENCY_CONFLICT")

	// 2. Reject secret-bearing state_json and oversized >16 KiB state_json.
	_, err = agent1.UpdateAgentSession(ctxTraced, "AS1", client.UpdateAgentSessionRequest{
		ExpectedVersion: 1,
		StateJSON:       map[string]any{"api_token": "secret-val"},
	})
	assertAPIStatus(t, err, 400, "INVALID_ARGUMENT")

	_, err = agent1.UpdateAgentSession(ctxTraced, "AS1", client.UpdateAgentSessionRequest{
		ExpectedVersion: 1,
		StateJSON:       map[string]any{"note": "Bearer supersecret"},
	})
	assertAPIStatus(t, err, 400, "INVALID_ARGUMENT")

	_, err = agent1.UpdateAgentSession(ctxTraced, "AS1", client.UpdateAgentSessionRequest{
		ExpectedVersion: 1,
		StateJSON:       map[string]any{"blob": strings.Repeat("x", 17000)},
	})
	assertAPIStatus(t, err, 400, "INVALID_ARGUMENT")

	// 3. Optimistic locking: valid update increments version, stale writer gets 409 STATE_CONFLICT.
	upd, err := agent1.UpdateAgentSession(ctxTraced, "AS1", client.UpdateAgentSessionRequest{
		ExpectedVersion: 1,
		State:           "ACTIVE",
		StateJSON:       map[string]any{"stage": "submitted", "step": 2},
	})
	must(t, err)
	equal(t, upd.Version, 2)

	_, err = agent1.UpdateAgentSession(ctxTraced, "AS1", client.UpdateAgentSessionRequest{
		ExpectedVersion: 1,
		StateJSON:       map[string]any{"stage": "stale"},
	})
	assertAPIStatus(t, err, 409, "STATE_CONFLICT")

	// 4. Bind job J1 to AS1.
	sub, err := agent1.SubmitBatch(ctxTraced, "s12-batch-1", client.BatchRequest{
		Records:        1000,
		TimeoutSeconds: 120,
		SessionID:      "AS1",
	})
	must(t, err)
	equal(t, sub.JobID, "J1")

	// 5. Foreign subject isolation: receives 404 on GET, PATCH, and job attachment.
	_, err = agentForeign.GetAgentSession(ctx, "AS1")
	assertAPIStatus(t, err, 404, "NOT_FOUND")
	_, err = agentForeign.UpdateAgentSession(ctx, "AS1", client.UpdateAgentSessionRequest{ExpectedVersion: 2})
	assertAPIStatus(t, err, 404, "NOT_FOUND")
	_, err = agentForeign.SubmitBatch(ctx, "s12-foreign-attach", client.BatchRequest{
		Records: 100, TimeoutSeconds: 60, SessionID: "AS1",
	})
	assertAPIStatus(t, err, 404, "NOT_FOUND")

	// 6. Simulate agent process restart (brand-new AgentClient with empty memory) and recover AS1 + J1 from Controller!
	restartedAgent := h.agentClient("tok-secret-s12-agent-a")
	recovered, err := restartedAgent.RecoverActiveSession(ctx, "calc-demo")
	must(t, err)
	if recovered == nil || recovered.SessionID != "AS1" || len(recovered.Jobs) != 1 || recovered.Jobs[0].JobID != "J1" {
		t.Fatalf("failed to recover AS1 + J1 after restart: %+v", recovered)
	}

	// 7. A read-only audit:read owner token can list and inspect the agent's session but
	// cannot close it; only sessions:admin closes another subject's session. A closed
	// session rejects new jobs.
	ownerList, err := ownerAdmin.ListAgentSessions(ctx, "all", "ACTIVE", 25)
	must(t, err)
	if len(ownerList) != 1 || ownerList[0].SessionID != "AS1" {
		t.Fatalf("owner could not list agent sessions: %+v", ownerList)
	}
	inspected, err := ownerAdmin.GetAgentSession(ctx, "AS1")
	must(t, err)
	equal(t, inspected.Subject, "s12-agent-a")
	_, err = ownerAdmin.CloseAgentSession(ctx, "AS1", "dashboard token must not close")
	assertAPIStatus(t, err, 403, "FORBIDDEN")
	sessionsAdmin := h.agentClient("s12-sessions-admin")
	closed, err := sessionsAdmin.CloseAgentSession(ctx, "AS1", "owner revoked session")
	must(t, err)
	equal(t, closed.State, "CLOSED")

	_, err = agent1.SubmitBatch(ctx, "s12-after-close", client.BatchRequest{
		Records: 100, TimeoutSeconds: 60, SessionID: "AS1",
	})
	assertAPIStatus(t, err, 409, "STATE_CONFLICT")

	// 8. Expiry cleanup: create AS2, backdate expires_at in PostgreSQL, verify reconciliation transitions to EXPIRED.
	sess2, err := agent1.CreateAgentSession(ctx, "sess-key-2", client.CreateAgentSessionRequest{
		ProjectAlias: "calc-demo",
	})
	must(t, err)
	equal(t, sess2.SessionID, "AS2")
	_, err = h.db.Exec(ctx, "UPDATE agent_sessions SET expires_at = clock_timestamp() - interval '1 minute' WHERE id = 2")
	must(t, err)
	detail2, err := agent1.GetAgentSession(ctx, "AS2")
	must(t, err)
	equal(t, detail2.State, "EXPIRED")
	_, err = agent1.SubmitBatch(ctx, "s12-after-expire", client.BatchRequest{
		Records: 100, TimeoutSeconds: 60, SessionID: "AS2",
	})
	assertAPIStatus(t, err, 409, "STATE_CONFLICT")
}

func TestStep12MonitoringCorrelationRedactionAndCheckpointLifecycle(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.addStep12Callers(t)

	agent := h.agentClient("tok-secret-s12-agent-a")
	owner := h.agentClient("owner-approver")

	// Delegated agent is forbidden from owner monitoring endpoints.
	_, err := agent.GetMonitoringSummary(ctx, "24h", "")
	assertAPIStatus(t, err, 403, "FORBIDDEN")

	traceID := "tr_abcdef0123456789"
	ctxTraced := client.WithTraceID(ctx, traceID)
	sess, err := agent.CreateAgentSession(ctxTraced, "mon-sess-1", client.CreateAgentSessionRequest{
		ProjectAlias: "calc-demo",
	})
	must(t, err)

	// Enroll a checkpoint-capable Worker.
	workerClient, _ := h.enrollWorker(t, "s12-batch-worker")
	hbCaps := &pb.Capabilities{
		Os: pb.OperatingSystem_OPERATING_SYSTEM_WINDOWS, Architecture: pb.Architecture_ARCHITECTURE_AMD64,
		LogicalCpuCores: 4, MemoryMib: 4096,
		SupportedCommands: []*pb.CommandWorkspace{{CommandId: "batch", WorkspaceId: "demo"}},
		Checkpoint:        &pb.CheckpointCapabilities{Version: 1, FormatVersion: 1, RuntimeVersion: 1},
	}
	_, err = workerClient.Heartbeat(ctx, &pb.HeartbeatRequest{Capabilities: hbCaps, Availability: pb.Availability_AVAILABILITY_READY})
	must(t, err)

	// Submit 10,000-record batch job linked to AS1 + traceID.
	sub, err := agent.SubmitBatch(ctxTraced, "mon-batch-1", client.BatchRequest{
		Records: 10000, TimeoutSeconds: 120, SessionID: sess.SessionID,
	})
	must(t, err)

	// Claim attempt 1 and verify WorkOffer carries trace_id!
	claim1, err := workerClient.ClaimWork(ctx, &pb.ClaimWorkRequest{CheckpointVersion: 1, CancelVersion: 1})
	must(t, err)
	offer1 := claim1.GetOffer()
	if offer1 == nil || offer1.GetTraceId() != traceID {
		t.Fatalf("expected offer with trace_id=%s, got %+v", traceID, offer1)
	}
	_, err = workerClient.AcceptAttempt(ctx, &pb.AcceptAttemptRequest{Attempt: offer1.Attempt})
	must(t, err)

	// Owner-activity pause -> BeginCheckpoint -> CommitCheckpoint with timings!
	_, err = workerClient.BeginCheckpoint(ctx, &pb.BeginCheckpointRequest{
		Attempt: offer1.Attempt, Reason: pb.PauseReason_PAUSE_REASON_OWNER_ACTIVITY,
	})
	must(t, err)
	tr := true
	_, err = workerClient.CommitCheckpoint(ctx, &pb.CommitCheckpointRequest{
		Attempt: offer1.Attempt, Reason: pb.PauseReason_PAUSE_REASON_OWNER_ACTIVITY,
		ConfirmedProcessExited: &tr, ConfirmedFilesVerified: &tr,
		Manifest: &pb.CheckpointManifest{
			FormatVersion: 1, RuntimeVersion: 1, ProcessedRecords: 4500, TotalRecords: 10000,
			InputDigest: demo.BatchInputDigest(10000), ManifestDigest: strings.Repeat("c", 64),
			SegmentCount: 1, TotalBytes: 4096,
		},
		Timings: &pb.AttemptTimings{RuntimeMs: 800, CheckpointMs: 220},
	})
	must(t, err)

	// Verify agent observes PAUSED (OWNER_ACTIVITY) with 4500/10000 progress.
	pausedJob, err := agent.GetJob(ctx, sub.JobID)
	must(t, err)
	equal(t, pausedJob.State, "PAUSED")
	equal(t, pausedJob.PauseReason, "OWNER_ACTIVITY")
	if pausedJob.CurrentCheckpoint == nil || pausedJob.CurrentCheckpoint.ProcessedRecords != 4500 {
		t.Fatalf("unexpected paused checkpoint: %+v", pausedJob.CurrentCheckpoint)
	}

	// Worker becomes READY again -> auto-requeue -> Attempt 2 completes 10,000 records!
	_, err = workerClient.Heartbeat(ctx, &pb.HeartbeatRequest{Capabilities: hbCaps, Availability: pb.Availability_AVAILABILITY_READY})
	must(t, err)
	claim2, err := workerClient.ClaimWork(ctx, &pb.ClaimWorkRequest{CheckpointVersion: 1, CancelVersion: 1})
	must(t, err)
	offer2 := claim2.GetOffer()
	if offer2 == nil || offer2.GetResumeCheckpoint() == nil || offer2.GetTraceId() != traceID {
		t.Fatalf("expected resume offer with trace_id=%s, got %+v", traceID, offer2)
	}
	resCP := offer2.GetResumeCheckpoint().GetCheckpointId()
	_, err = workerClient.AcceptAttempt(ctx, &pb.AcceptAttemptRequest{Attempt: offer2.Attempt, ResumeCheckpointId: &resCP})
	must(t, err)
	exitZero := int32(0)
	fls := false
	_, err = workerClient.ReportResult(ctx, &pb.ReportResultRequest{
		Attempt: offer2.Attempt,
		Result: &pb.Result{
			Outcome: pb.ResultOutcome_RESULT_OUTCOME_EXITED, ExitCode: &exitZero,
			Stdout: &pb.CapturedOutput{Data: []byte(`{"processed_records":10000}`), Truncated: &fls},
			Stderr: &pb.CapturedOutput{Data: []byte{}, Truncated: &fls},
		},
		Timings: &pb.AttemptTimings{RuntimeMs: 1100},
	})
	must(t, err)

	// Record optional caller-reported usage metadata.
	usage, err := agent.RecordSessionUsage(ctxTraced, sess.SessionID, client.RecordUsageRequest{
		JobID: sub.JobID, Model: "claude-sonnet-4", InputTokens: 900, OutputTokens: 250, EstimatedCostUSD: 0.008,
	})
	must(t, err)
	equal(t, usage.CallerReported, true)
	equal(t, usage.TraceID, traceID)

	// Owner inspects monitoring summary & correlated job timeline!
	summary, err := owner.GetMonitoringSummary(ctx, "24h", "all")
	must(t, err)
	equal(t, summary.Jobs.Succeeded, 1)
	equal(t, summary.Interruptions.OwnerActivity, 1)
	equal(t, summary.Interruptions.CheckpointsCommitted, 1)
	// Preserved progress is the committed checkpoint (4500), not the final 10,000 records.
	equal(t, summary.Interruptions.CheckpointRecordsPreserved, 4500)
	equal(t, summary.LatenciesMS.RuntimeP50, 1900)
	equal(t, summary.LatenciesMS.CheckpointP50, 220)
	equal(t, summary.Usage.CallerReported, true)
	equal(t, summary.Usage.InputTokens, 900)

	timeline, err := owner.GetJobTimeline(ctx, sub.JobID)
	must(t, err)
	equal(t, timeline.TraceID, traceID)
	equal(t, timeline.SessionID, sess.SessionID)
	equal(t, timeline.Telemetry.RuntimeMS, 1900)
	equal(t, timeline.Telemetry.CheckpointMS, 220)
	equal(t, timeline.Telemetry.OwnerActivityInterruptions, 1)
	equal(t, timeline.Telemetry.ProcessedRecords, 10000)
	equal(t, len(timeline.Attempts), 2)
	equal(t, len(timeline.Checkpoints), 1)
	equal(t, len(timeline.Usage), 1)
	if len(timeline.AuditEvents) < 4 {
		t.Fatalf("expected correlated audit trail across submit/accept/checkpoint/report, got %d", len(timeline.AuditEvents))
	}
	for _, ev := range timeline.AuditEvents {
		if ev.TraceID != traceID {
			t.Fatalf("audit event %s missing expected trace_id %s: %+v", ev.Action, traceID, ev)
		}
	}

	// Secret redaction check: confirm zero token strings in summary, timeline, or audit responses!
	rawSum, _ := json.Marshal(summary)
	rawTL, _ := json.Marshal(timeline)
	for _, secret := range []string{"tok-secret-s12-agent-a", "owner-approver", ".env"} {
		if strings.Contains(string(rawSum), secret) || strings.Contains(string(rawTL), secret) {
			t.Fatalf("monitoring output leaked secret %q", secret)
		}
	}
}

func TestStep12MultiWorkloadBoundary(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.addStep12Callers(t)

	// 1. Agent with only go-test preapproved cannot submit batch or gpu_demo -> 403 FORBIDDEN.
	goTestOnly := h.agentClient("agent-preapproved")
	_, err := goTestOnly.SubmitBatch(ctx, "deny-batch-1", client.BatchRequest{Records: 100, TimeoutSeconds: 60})
	assertAPIStatus(t, err, 403, "FORBIDDEN")
	_, err = goTestOnly.SubmitGPUDemo(ctx, "deny-gpu-1", client.GPUDemoRequest{Elements: 1000, Rounds: 2, TimeoutSeconds: 60})
	assertAPIStatus(t, err, 403, "FORBIDDEN")

	// 2. Agent with batch in requestable_profiles gets 403 APPROVAL_REQUIRED.
	reqAgent := h.agentClient("s12-agent-requestable")
	_, err = reqAgent.SubmitBatch(ctx, "req-batch-1", client.BatchRequest{Records: 100, TimeoutSeconds: 60})
	assertAPIStatus(t, err, 403, "APPROVAL_REQUIRED")

	// 3. Agent with gpu_demo preapproved submits gpu_demo, stays QUEUED with NO_COMPATIBLE_WORKER,
	// and a CPU-only Worker NEVER claims the GPU job!
	gpuAgent := h.agentClient("tok-secret-s12-agent-a")
	sub, err := gpuAgent.SubmitGPUDemo(ctx, "gpu-queued-1", client.GPUDemoRequest{Elements: 1000, Rounds: 2, TimeoutSeconds: 60})
	must(t, err)

	cpuWorker, _ := h.enrollWorker(t, "cpu-only-worker")
	_, err = cpuWorker.Heartbeat(ctx, &pb.HeartbeatRequest{
		Capabilities: &pb.Capabilities{
			Os: pb.OperatingSystem_OPERATING_SYSTEM_WINDOWS, Architecture: pb.Architecture_ARCHITECTURE_AMD64,
			LogicalCpuCores: 4, MemoryMib: 4096,
			SupportedCommands: []*pb.CommandWorkspace{{CommandId: "sum", WorkspaceId: "demo"}, {CommandId: "batch", WorkspaceId: "demo"}},
			Checkpoint:        &pb.CheckpointCapabilities{Version: 1, FormatVersion: 1, RuntimeVersion: 1},
		},
		Availability: pb.Availability_AVAILABILITY_READY,
	})
	must(t, err)
	claim, err := cpuWorker.ClaimWork(ctx, &pb.ClaimWorkRequest{CheckpointVersion: 1, CancelVersion: 1})
	must(t, err)
	if claim.GetOffer() != nil {
		t.Fatalf("CPU-only worker must NEVER be assigned a gpu_demo job: %+v", claim.GetOffer())
	}
	job, err := gpuAgent.GetJob(ctx, sub.JobID)
	must(t, err)
	equal(t, job.State, "QUEUED")
	if job.SchedulingStatus == nil || job.SchedulingStatus.Code != "NO_COMPATIBLE_WORKER" {
		t.Fatalf("expected NO_COMPATIBLE_WORKER scheduling status, got %+v", job.SchedulingStatus)
	}
}

func TestStep12SchemaUpgradeFrom1To7(t *testing.T) {
	base := os.Getenv("FABRIC_TEST_DATABASE_URL")
	if base == "" {
		t.Skip("FABRIC_TEST_DATABASE_URL is required for real PostgreSQL schema migration test")
	}
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, base)
	must(t, err)
	schema := "fabric_mig_test_" + strings.ReplaceAll(time.Now().Format("150405.000000"), ".", "")
	_, err = admin.Exec(ctx, "CREATE SCHEMA "+schema)
	must(t, err)
	t.Cleanup(func() {
		_, _ = admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
		_ = admin.Close(ctx)
	})
	dsn := base
	if strings.Contains(dsn, "?") {
		dsn += "&search_path=" + schema
	} else {
		dsn += "?search_path=" + schema
	}
	conn, err := pgx.Connect(ctx, dsn)
	must(t, err)
	defer conn.Close(ctx)

	// Apply schemas 1..6 sequentially and insert historical Step 6/9 records.
	_, err = conn.Exec(ctx, "CREATE TABLE fabric_schema (version integer PRIMARY KEY)")
	must(t, err)
	for i, name := range []string{"001.sql", "002.sql", "003.sql", "004.sql", "005.sql", "006.sql"} {
		sqlBytes, rerr := os.ReadFile(filepath.Join("..", "..", "internal", "store", name))
		must(t, rerr)
		_, err = conn.Exec(ctx, string(sqlBytes))
		must(t, err)
		_, err = conn.Exec(ctx, "INSERT INTO fabric_schema VALUES ($1)", i+1)
		must(t, err)
	}
	spec := `{"command_id":"sum","arguments":["1","10"],"workspace_id":"demo","requirements":{"logical_cpu_cores":1,"memory_mib":64,"os":"ANY","architecture":"ANY"},"timeout_seconds":60,"retry_policy":{"max_execution_attempts":1,"retry_on_failure":false,"retry_on_loss":false}}`
	_, err = conn.Exec(ctx, "INSERT INTO jobs(owner,subject,submission_key,spec,fingerprint,state) VALUES('owner','hist','k1',$1,$2,'SUCCEEDED')", []byte(spec), store.Digest(spec))
	must(t, err)

	// Open with Step 12 Store -> upgrades 6 -> 7 cleanly and preserves existing records!
	st, err := store.Open(ctx, dsn)
	must(t, err)
	defer st.Close()

	var ver int
	must(t, conn.QueryRow(ctx, "SELECT max(version) FROM fabric_schema").Scan(&ver))
	equal(t, ver, 9)

	histJob, err := st.GetJob(ctx, "owner", "hist", 1)
	must(t, err)
	equal(t, histJob["job_id"], "J1")
	equal(t, histJob["state"], "SUCCEEDED")
	_ = scheduler.MaxID

	indexExists := func(name string) bool {
		var n int
		must(t, conn.QueryRow(ctx, "SELECT COUNT(*) FROM pg_indexes WHERE schemaname=$1 AND indexname=$2", schema, name).Scan(&n))
		return n == 1
	}
	for _, idx := range []string{"idx_agent_sessions_active_expiry", "idx_audit_events_owner_resource"} {
		if !indexExists(idx) {
			t.Fatalf("migration 6 -> 7 did not create %s", idx)
		}
	}

	// A database already at schema 7 from an earlier 007.sql draft (the Oracle
	// trial) converges on the indexes and upgrades to schema 9 when the Store reopens it.
	st.Close()
	_, err = conn.Exec(ctx, "DROP TABLE IF EXISTS replay_evaluations, checkpoint_blobs, checkpoint_upload_blobs, checkpoint_uploads; DROP SEQUENCE IF EXISTS replay_evaluation_ids, checkpoint_upload_ids; ALTER TABLE attempts DROP COLUMN IF EXISTS migrated_from_device; ALTER TABLE checkpoints DROP COLUMN IF EXISTS storage_mode, DROP COLUMN IF EXISTS portable, DROP COLUMN IF EXISTS source_os, DROP COLUMN IF EXISTS source_arch, DROP COLUMN IF EXISTS manifest_json, DROP COLUMN IF EXISTS expires_at; DROP TABLE service_controls, service_health_events, service_instances, services; DROP SEQUENCE service_instance_ids, service_ids; DELETE FROM fabric_schema WHERE version >= 8; DROP INDEX idx_agent_sessions_active_expiry; DROP INDEX idx_audit_events_owner_resource")
	must(t, err)
	st2, err := store.Open(ctx, dsn)
	must(t, err)
	defer st2.Close()
	for _, idx := range []string{"idx_agent_sessions_active_expiry", "idx_audit_events_owner_resource"} {
		if !indexExists(idx) {
			t.Fatalf("reopening schema 7 did not restore %s", idx)
		}
	}
}

func (h *harness) addStep12Callers(t *testing.T) {
	t.Helper()
	path := filepath.Join(h.dir, "callers.json")
	raw, err := os.ReadFile(path)
	must(t, err)
	var list []map[string]any
	must(t, json.Unmarshal(raw, &list))
	list = append(list,
		map[string]any{
			"owner": "owner", "subject": "s12-agent-a", "type": "delegated",
			"sha256": hex.EncodeToString(store.Digest("tok-secret-s12-agent-a")),
			"scopes": []string{"devices:read", "workspaces:write", "workspaces:read", "jobs:submit", "jobs:read", "jobs:control", "artifacts:read", "profiles:run", "approvals:request", "sessions:write", "sessions:read"},
			"delegation": map[string]any{
				"allowed_projects":     []string{"calc-demo"},
				"preapproved_profiles": []string{"go-test", "batch", "gpu_demo"},
				"max_cpu_cores":        2, "max_memory_mib": 1024, "max_timeout_seconds": 300,
			},
		},
		map[string]any{
			"owner": "owner", "subject": "s12-agent-b", "type": "delegated",
			"sha256": hex.EncodeToString(store.Digest("tok-secret-s12-agent-b")),
			"scopes": []string{"devices:read", "jobs:submit", "jobs:read", "profiles:run", "sessions:write", "sessions:read"},
			"delegation": map[string]any{
				"allowed_projects":     []string{"calc-demo"},
				"preapproved_profiles": []string{"batch"},
				"max_cpu_cores":        2, "max_memory_mib": 1024, "max_timeout_seconds": 300,
			},
		},
		map[string]any{
			"owner": "owner", "subject": "owner-sessions-admin", "type": "static",
			"sha256": hex.EncodeToString(store.Digest("s12-sessions-admin")),
			"scopes": []string{"sessions:admin"},
		},
		map[string]any{
			"owner": "owner", "subject": "s12-agent-requestable", "type": "delegated",
			"sha256": hex.EncodeToString(store.Digest("s12-agent-requestable")),
			"scopes": []string{"devices:read", "jobs:submit", "jobs:read", "approvals:request"},
			"delegation": map[string]any{
				"allowed_projects":     []string{"calc-demo"},
				"preapproved_profiles": []string{},
				"requestable_profiles": []string{"batch", "gpu_demo"},
				"max_cpu_cores":        2, "max_memory_mib": 1024, "max_timeout_seconds": 300,
			},
		},
	)
	updated, err := json.Marshal(list)
	must(t, err)
	must(t, os.WriteFile(path, updated, 0600))
	// Ensure mtime advances for ReloadableCallers.
	future := time.Now().Add(2 * time.Second)
	_ = os.Chtimes(path, future, future)
}

func (h *harness) enrollWorker(t *testing.T, owner string) (pb.WorkerServiceClient, string) {
	t.Helper()
	w := h.enroll("owner")
	return w.client, w.id
}

func assertAPIStatus(t *testing.T, err error, wantStatus int, wantCode string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected HTTP %d %s error, got nil", wantStatus, wantCode)
	}
	apiErr, ok := err.(*client.APIError)
	if !ok {
		t.Fatalf("expected *client.APIError (%d %s), got %T: %v", wantStatus, wantCode, err, err)
	}
	if apiErr.Status != wantStatus || apiErr.Code != wantCode {
		t.Fatalf("got HTTP %d %s; want %d %s (%s)", apiErr.Status, apiErr.Code, wantStatus, wantCode, apiErr.Message)
	}
}
