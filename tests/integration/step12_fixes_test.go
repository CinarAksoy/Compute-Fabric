package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
)

func step12BatchWorker(t *testing.T, h *harness, name string) pb.WorkerServiceClient {
	t.Helper()
	ctx := context.Background()
	w, _ := h.enrollWorker(t, name)
	_, err := w.Heartbeat(ctx, &pb.HeartbeatRequest{
		Capabilities: &pb.Capabilities{
			Os: pb.OperatingSystem_OPERATING_SYSTEM_WINDOWS, Architecture: pb.Architecture_ARCHITECTURE_AMD64,
			LogicalCpuCores: 4, MemoryMib: 4096,
			SupportedCommands: []*pb.CommandWorkspace{{CommandId: "batch", WorkspaceId: "demo"}},
			Checkpoint:        &pb.CheckpointCapabilities{Version: 1, FormatVersion: 1, RuntimeVersion: 1},
		},
		Availability: pb.Availability_AVAILABILITY_READY,
	})
	must(t, err)
	return w
}

func claimOffer(t *testing.T, w pb.WorkerServiceClient, wantJob string) *pb.WorkOffer {
	t.Helper()
	claim, err := w.ClaimWork(context.Background(), &pb.ClaimWorkRequest{CheckpointVersion: 1, CancelVersion: 1})
	must(t, err)
	offer := claim.GetOffer()
	if offer == nil || offer.GetAttempt().GetJobId() != wantJob {
		t.Fatalf("expected offer for %s, got %+v", wantJob, claim)
	}
	return offer
}

// M2: jobs that share a session and trace keep separate timelines, and a job
// with more than 100 audit events keeps its newest (terminal) events.
func TestStep12TimelineIsolationAndTerminalEvents(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.addStep12Callers(t)
	agent := h.agentClient("tok-secret-s12-agent-a")
	owner := h.agentClient("owner-approver")

	traceID := "tr_5151515151515151"
	traced := client.WithTraceID(ctx, traceID)
	sess, err := agent.CreateAgentSession(traced, "tl-sess", client.CreateAgentSessionRequest{ProjectAlias: "calc-demo"})
	must(t, err)
	j1, err := agent.SubmitBatch(traced, "tl-batch-1", client.BatchRequest{Records: 1000, TimeoutSeconds: 120, SessionID: sess.SessionID})
	must(t, err)
	j2, err := agent.SubmitBatch(traced, "tl-batch-2", client.BatchRequest{Records: 1000, TimeoutSeconds: 120, SessionID: sess.SessionID})
	must(t, err)

	// 120 older events on J1 and 150 session events under the same trace.
	_, err = h.db.Exec(ctx, `INSERT INTO audit_events(occurred_at, actor_type, owner, subject, action, resource_id, outcome, trace_id)
		SELECT clock_timestamp() - interval '1 hour' + g * interval '1 second', 'caller', 'owner', 's12-agent-a', 'synthetic.old', $1, 'ok', $2
		FROM generate_series(1, 120) g`, j1.JobID, traceID)
	must(t, err)
	_, err = h.db.Exec(ctx, `INSERT INTO audit_events(occurred_at, actor_type, owner, subject, action, resource_id, outcome, trace_id)
		SELECT clock_timestamp(), 'caller', 'owner', 's12-agent-a', 'session.noise', $1, 'ok', $2
		FROM generate_series(1, 150) g`, sess.SessionID, traceID)
	must(t, err)

	w := step12BatchWorker(t, h, "tl-worker")
	offer := claimOffer(t, w, j1.JobID)
	_, err = w.AcceptAttempt(ctx, &pb.AcceptAttemptRequest{Attempt: offer.Attempt})
	must(t, err)
	exitZero := int32(0)
	fls := false
	_, err = w.ReportResult(ctx, &pb.ReportResultRequest{
		Attempt: offer.Attempt,
		Result: &pb.Result{
			Outcome: pb.ResultOutcome_RESULT_OUTCOME_EXITED, ExitCode: &exitZero,
			Stdout: &pb.CapturedOutput{Data: []byte(`{"processed_records":1000}`), Truncated: &fls},
			Stderr: &pb.CapturedOutput{Data: []byte{}, Truncated: &fls},
		},
		Timings: &pb.AttemptTimings{RuntimeMs: 0},
	})
	must(t, err)

	tl1, err := owner.GetJobTimeline(ctx, j1.JobID)
	must(t, err)
	if len(tl1.AuditEvents) != 100 {
		t.Fatalf("expected the newest 100 J1 events, got %d", len(tl1.AuditEvents))
	}
	last := tl1.AuditEvents[len(tl1.AuditEvents)-1]
	if last.Action != "attempt.report" || last.Outcome != "SUCCEEDED" {
		t.Fatalf("terminal report must be the last timeline event, got %+v", last)
	}
	seen := map[string]bool{}
	for i, ev := range tl1.AuditEvents {
		if ev.ResourceID != j1.JobID {
			t.Fatalf("J1 timeline contains a foreign event: %+v", ev)
		}
		if i > 0 && ev.OccurredAt.Before(tl1.AuditEvents[i-1].OccurredAt) {
			t.Fatalf("timeline is not chronological at %d", i)
		}
		seen[ev.Action] = true
	}
	for _, action := range []string{"synthetic.old", "job.submit", "attempt.accept", "attempt.report"} {
		if !seen[action] {
			t.Fatalf("J1 timeline is missing %s", action)
		}
	}
	equal(t, tl1.State, "SUCCEEDED")
	if tl1.CompletedAt == nil {
		t.Fatal("succeeded job must carry completed_at")
	}

	tl2, err := owner.GetJobTimeline(ctx, j2.JobID)
	must(t, err)
	if len(tl2.AuditEvents) == 0 {
		t.Fatal("J2 timeline is missing its own submit event")
	}
	for _, ev := range tl2.AuditEvents {
		if ev.ResourceID != j2.JobID {
			t.Fatalf("J2 timeline contains another job's or the session's event: %+v", ev)
		}
	}
	equal(t, tl2.TraceID, traceID)
}

// M3: pause, cancel, decline, and offer cancellation keep jobs.updated_at,
// completed_at, and job_telemetry accurate for fabric monitor.
func TestStep12TransitionTelemetryFeedsMonitor(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.addStep12Callers(t)
	agent := h.agentClient("tok-secret-s12-agent-a")
	owner := h.agentClient("owner-approver")

	submit := func(key string) string {
		sub, err := agent.SubmitBatch(ctx, key, client.BatchRequest{Records: 1000, TimeoutSeconds: 120})
		must(t, err)
		return sub.JobID
	}
	ja, jb, jc := submit("tt-a"), submit("tt-b"), submit("tt-c")
	jobRow := func(jobID string) (state string, created, updated time.Time, completed *time.Time) {
		must(t, h.db.QueryRow(ctx, "SELECT state, created_at, updated_at, completed_at FROM jobs WHERE id=$1", jobID[1:]).Scan(&state, &created, &updated, &completed))
		return
	}
	telemetry := func(jobID string) (owner, manual int, terminal, code *string) {
		must(t, h.db.QueryRow(ctx, "SELECT owner_activity_interruptions, manual_pause_interruptions, terminal_state, error_code FROM job_telemetry WHERE job_id=$1", jobID[1:]).Scan(&owner, &manual, &terminal, &code))
		return
	}
	str := func(p *string) string {
		if p == nil {
			return "<nil>"
		}
		return *p
	}

	// Manual pause of a queued job: PAUSED, updated_at advances, one manual interruption.
	_, _, before, _ := jobRow(ja)
	time.Sleep(5 * time.Millisecond)
	paused, err := agent.PauseJob(ctx, ja, "tt-pause-a")
	must(t, err)
	equal(t, paused.State, "PAUSED")
	state, _, after, completed := jobRow(ja)
	equal(t, state, "PAUSED")
	if !after.After(before) || completed != nil {
		t.Fatalf("pause must advance updated_at without completing: before=%v after=%v completed=%v", before, after, completed)
	}
	oa, mp, _, _ := telemetry(ja)
	equal(t, fmt.Sprint(oa, mp), "0 1")

	// Cancel of a paused job: terminal CANCELLED with completed_at and telemetry classification.
	_, err = agent.CancelJob(ctx, ja, "tt-cancel-a", "no longer needed")
	must(t, err)
	state, _, _, completed = jobRow(ja)
	equal(t, state, "CANCELLED")
	if completed == nil {
		t.Fatal("cancelled job must carry completed_at")
	}
	_, _, term, code := telemetry(ja)
	equal(t, str(term)+"/"+str(code), "CANCELLED/CANCELLED_BEFORE_LAUNCH")

	// LOCAL_POLICY decline (owner priority) requeues and counts an owner-activity interruption.
	w := step12BatchWorker(t, h, "tt-worker")
	yes := true
	offer := claimOffer(t, w, jb)
	_, err = w.RejectAttempt(ctx, &pb.RejectAttemptRequest{Attempt: offer.Attempt, Reason: pb.DeclineReason_DECLINE_REASON_LOCAL_POLICY, ConfirmedNeverLaunched: &yes})
	must(t, err)
	state, _, _, _ = jobRow(jb)
	equal(t, state, "QUEUED")
	oa, mp, _, _ = telemetry(jb)
	equal(t, fmt.Sprint(oa, mp), "1 0")
	var attemptCompleted *time.Time
	must(t, h.db.QueryRow(ctx, "SELECT completed_at FROM attempts WHERE id=$1", offer.Attempt.AttemptId[1:]).Scan(&attemptCompleted))
	if attemptCompleted == nil {
		t.Fatal("declined attempt must carry completed_at")
	}

	// Pause requested while LEASED, then declined: PAUSED with a manual interruption (not owner activity).
	offer = claimOffer(t, w, jb)
	pending, err := agent.PauseJob(ctx, jb, "tt-pause-b")
	must(t, err)
	equal(t, pending.PausePending, true)
	_, err = w.RejectAttempt(ctx, &pb.RejectAttemptRequest{Attempt: offer.Attempt, Reason: pb.DeclineReason_DECLINE_REASON_LOCAL_POLICY, ConfirmedNeverLaunched: &yes})
	must(t, err)
	state, _, _, _ = jobRow(jb)
	equal(t, state, "PAUSED")
	oa, mp, _, _ = telemetry(jb)
	equal(t, fmt.Sprint(oa, mp), "1 1")

	// Cancel while LEASED: terminal, and the offered attempt is closed too.
	offer = claimOffer(t, w, jc)
	_, err = agent.CancelJob(ctx, jc, "tt-cancel-c", "")
	must(t, err)
	state, _, _, completed = jobRow(jc)
	equal(t, state, "CANCELLED")
	if completed == nil {
		t.Fatal("cancelled leased job must carry completed_at")
	}
	must(t, h.db.QueryRow(ctx, "SELECT completed_at FROM attempts WHERE id=$1", offer.Attempt.AttemptId[1:]).Scan(&attemptCompleted))
	if attemptCompleted == nil {
		t.Fatal("cancelled offered attempt must carry completed_at")
	}

	summary, err := owner.GetMonitoringSummary(ctx, "24h", "all")
	must(t, err)
	equal(t, summary.Jobs.Total, 3)
	equal(t, summary.Jobs.Cancelled, 2)
	equal(t, summary.Jobs.Active, 1)
	equal(t, summary.Queue.Paused, 1)
	equal(t, summary.Interruptions.OwnerActivity, 1)
	equal(t, summary.Interruptions.ManualPause, 2)
	// No job ran, so no runtime or queue samples exist.
	equal(t, summary.LatenciesMS.RuntimeP50, 0)

	tl, err := owner.GetJobTimeline(ctx, ja)
	must(t, err)
	if tl.CompletedAt == nil || tl.Telemetry.TerminalState != "CANCELLED" || tl.Telemetry.ErrorCode != "CANCELLED_BEFORE_LAUNCH" || tl.Telemetry.ManualPauseInterruptions != 1 {
		t.Fatalf("unexpected cancelled job timeline: %+v", tl)
	}
}

// M4/M5 and client recovery: per-subject session cap, read-only inspection vs
// admin close, IDLE recovery scoped to the caller, state_json clearing, and
// retention cleanup that respects foreign keys.
func TestStep12SessionLimitsRetentionAndAdminScopes(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.addStep12Callers(t)
	agentA := h.agentClient("tok-secret-s12-agent-a")
	agentB := h.agentClient("tok-secret-s12-agent-b")
	auditOwner := h.agentClient("owner-approver")
	sessionsAdmin := h.agentClient("s12-sessions-admin")

	var created []*client.AgentSession
	for i := 1; i <= 20; i++ {
		s, err := agentB.CreateAgentSession(ctx, fmt.Sprintf("cap-%d", i), client.CreateAgentSessionRequest{})
		must(t, err)
		created = append(created, s)
	}
	_, err := agentB.CreateAgentSession(ctx, "cap-21", client.CreateAgentSessionRequest{})
	assertAPIStatus(t, err, 409, "STATE_CONFLICT")
	replay, err := agentB.CreateAgentSession(ctx, "cap-1", client.CreateAgentSessionRequest{})
	must(t, err)
	equal(t, replay.Replayed, true)

	// audit:read inspects but cannot close; sessions:admin closes.
	all, err := auditOwner.ListAgentSessions(ctx, "all", "", 100)
	must(t, err)
	equal(t, len(all), 20)
	_, err = auditOwner.GetAgentSession(ctx, created[0].SessionID)
	must(t, err)
	_, err = auditOwner.CloseAgentSession(ctx, created[0].SessionID, "")
	assertAPIStatus(t, err, 403, "FORBIDDEN")
	closed, err := sessionsAdmin.CloseAgentSession(ctx, created[0].SessionID, "free a slot")
	must(t, err)
	equal(t, closed.State, "CLOSED")
	_, err = agentB.CreateAgentSession(ctx, "cap-21", client.CreateAgentSessionRequest{})
	must(t, err)

	// An unfiltered list and recovery are scoped to the caller's own subject.
	own, err := auditOwner.ListAgentSessions(ctx, "", "", 100)
	must(t, err)
	equal(t, len(own), 0)
	mine, err := auditOwner.RecoverActiveSession(ctx, "")
	must(t, err)
	if mine != nil {
		t.Fatalf("inspector must not recover another subject's session: %+v", mine)
	}

	// IDLE sessions are recoverable; state_json can be cleared to {}.
	idle, err := agentB.UpdateAgentSession(ctx, created[5].SessionID, client.UpdateAgentSessionRequest{ExpectedVersion: 1, State: "IDLE", StateJSON: map[string]any{"stage": "waiting"}})
	must(t, err)
	recovered, err := agentB.RecoverActiveSession(ctx, "")
	must(t, err)
	if recovered == nil || recovered.SessionID != idle.SessionID || recovered.State != "IDLE" {
		t.Fatalf("expected IDLE %s recovered, got %+v", idle.SessionID, recovered)
	}
	cleared, err := agentB.UpdateAgentSession(ctx, idle.SessionID, client.UpdateAgentSessionRequest{ExpectedVersion: idle.Version, StateJSON: map[string]any{}})
	must(t, err)
	equal(t, string(cleared.StateJSON), "{}")

	// Secret-like close reasons are rejected; harmless usage keys are accepted.
	_, err = agentB.CloseAgentSession(ctx, created[6].SessionID, "leaked ghp_0123456789abcdefghijABCDEFGHIJ")
	assertAPIStatus(t, err, 400, "INVALID_ARGUMENT")
	_, err = agentB.UpdateAgentSession(ctx, created[6].SessionID, client.UpdateAgentSessionRequest{ExpectedVersion: 1, StateJSON: map[string]any{"input_tokens": 10, "output_tokens": 5}})
	must(t, err)

	// Retention: an unreferenced closed session past retention is purged; one
	// that a job references keeps its row but loses its state_json.
	free, err := agentA.CreateAgentSession(ctx, "ret-free", client.CreateAgentSessionRequest{StateJSON: map[string]any{"stage": "x"}})
	must(t, err)
	linked, err := agentA.CreateAgentSession(ctx, "ret-linked", client.CreateAgentSessionRequest{ProjectAlias: "calc-demo", StateJSON: map[string]any{"stage": "y"}})
	must(t, err)
	_, err = agentA.SubmitBatch(ctx, "ret-batch", client.BatchRequest{Records: 100, TimeoutSeconds: 60, SessionID: linked.SessionID})
	must(t, err)
	for _, sid := range []string{free.SessionID, linked.SessionID} {
		_, err = agentA.CloseAgentSession(ctx, sid, "done")
		must(t, err)
	}
	ids := []string{free.SessionID[2:], linked.SessionID[2:]}
	_, err = h.db.Exec(ctx, "UPDATE agent_sessions SET updated_at=updated_at - interval '40 days', closed_at=closed_at - interval '40 days' WHERE id::text = ANY($1)", ids)
	must(t, err)
	_, err = h.db.Exec(ctx, "UPDATE audit_events SET occurred_at=occurred_at - interval '40 days' WHERE session_id::text = ANY($1)", ids)
	must(t, err)

	deadline := time.Now().Add(15 * time.Second)
	for {
		var freeRows int
		var linkedState []byte
		must(t, h.db.QueryRow(ctx, "SELECT COUNT(*) FROM agent_sessions WHERE id=$1", ids[0]).Scan(&freeRows))
		must(t, h.db.QueryRow(ctx, "SELECT state_json FROM agent_sessions WHERE id=$1", ids[1]).Scan(&linkedState))
		var st map[string]any
		must(t, json.Unmarshal(linkedState, &st))
		if freeRows == 0 && len(st) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("retention cleanup did not run: free rows=%d linked state=%s", freeRows, linkedState)
		}
		time.Sleep(250 * time.Millisecond)
	}
}
