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
	"github.com/CinarAksoy/Compute-Fabric/internal/eval"
	"github.com/CinarAksoy/Compute-Fabric/internal/store"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
)

func (h *harness) addStep19Callers(t *testing.T) {
	t.Helper()
	path := filepath.Join(h.dir, "callers.json")
	raw, err := os.ReadFile(path)
	must(t, err)
	var list []map[string]any
	must(t, json.Unmarshal(raw, &list))
	list = append(list,
		map[string]any{
			"owner": "owner", "subject": "s19-owner-monitor", "type": "static",
			"sha256": hex.EncodeToString(store.Digest("tok-s19-owner")),
			"scopes": []string{"devices:read", "jobs:submit", "jobs:read", "monitoring:read", "audit:read"},
		},
		map[string]any{
			"owner": "owner", "subject": "s19-agent-a", "type": "static",
			"sha256": hex.EncodeToString(store.Digest("tok-s19-agent-a")),
			"scopes": []string{"jobs:submit", "jobs:read"},
		},
		map[string]any{
			"owner": "owner", "subject": "s19-agent-b", "type": "static",
			"sha256": hex.EncodeToString(store.Digest("tok-s19-agent-b")),
			"scopes": []string{"jobs:submit", "jobs:read"},
		},
		map[string]any{
			"owner": "owner", "subject": "s19-no-read", "type": "static",
			"sha256": hex.EncodeToString(store.Digest("tok-s19-noread")),
			"scopes": []string{"devices:read"},
		},
		map[string]any{
			"owner": "other-owner", "subject": "s19-foreign-owner", "type": "static",
			"sha256": hex.EncodeToString(store.Digest("tok-s19-foreign")),
			"scopes": []string{"jobs:read", "monitoring:read", "audit:read"},
		},
	)
	updated, err := json.Marshal(list)
	must(t, err)
	must(t, os.WriteFile(path, updated, 0600))
	future := time.Now().Add(3 * time.Second)
	_ = os.Chtimes(path, future, future)
}

func TestStep19ReplayIdempotencyIsolationSideEffectsAndDiffs(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.addStep19Callers(t)

	owner := h.agentClient("tok-s19-owner")
	agentA := h.agentClient("tok-s19-agent-a")
	agentB := h.agentClient("tok-s19-agent-b")
	noRead := h.agentClient("tok-s19-noread")
	foreignOwner := h.agentClient("tok-s19-foreign")

	// Enroll a worker and run a real sum job for agentA to SUCCEEDED with a secret-like stdout
	// so we can prove stdout never leaks into replay reports.
	w, _ := h.enrollWorker(t, "owner")
	_, err := w.Heartbeat(ctx, &pb.HeartbeatRequest{
		Capabilities: &pb.Capabilities{
			Os: pb.OperatingSystem_OPERATING_SYSTEM_LINUX, Architecture: pb.Architecture_ARCHITECTURE_AMD64,
			LogicalCpuCores: 4, MemoryMib: 4096,
			SupportedCommands: []*pb.CommandWorkspace{{CommandId: "sum", WorkspaceId: "demo"}},
		},
		Availability: pb.Availability_AVAILABILITY_READY,
	})
	must(t, err)

	statusCode, rawSub := h.submitWithToken("tok-s19-agent-a", "s19-job-a", sum)
	equal(t, statusCode, 201)
	var subResp struct {
		JobID string `json:"job_id"`
	}
	must(t, json.Unmarshal(rawSub, &subResp))
	jobID := subResp.JobID

	claim, err := w.ClaimWork(ctx, &pb.ClaimWorkRequest{})
	must(t, err)
	att := claim.GetOffer().GetAttempt()
	if att == nil {
		t.Fatal("expected offer for s19-job-a")
	}
	_, err = w.AcceptAttempt(ctx, &pb.AcceptAttemptRequest{Attempt: att})
	must(t, err)

	exitZero := int32(0)
	notTrunc := false
	_, err = w.ReportResult(ctx, &pb.ReportResultRequest{
		Attempt: att,
		Result: &pb.Result{
			Outcome:  pb.ResultOutcome_RESULT_OUTCOME_EXITED,
			ExitCode: &exitZero,
			Stdout:   &pb.CapturedOutput{Data: []byte("Bearer leaked_stdout_secret_999999999"), Truncated: &notTrunc},
			Stderr:   &pb.CapturedOutput{Data: []byte("sk-stderrsecretkey1234567890"), Truncated: &notTrunc},
		},
	})
	must(t, err)

	// Record DB counts before any replay request to prove zero side effects.
	jobsBefore := h.count("SELECT COUNT(*) FROM jobs")
	attemptsBefore := h.count("SELECT COUNT(*) FROM attempts")
	approvalsBefore := h.count("SELECT COUNT(*) FROM approvals")
	servicesBefore := h.count("SELECT COUNT(*) FROM services")

	// 1. Strict 400 INVALID_ARGUMENT when side_effects != "disabled".
	badStatus, badBody := h.httpDo("POST", "/v1/replays", "tok-s19-agent-a", "s19-bad-se",
		[]byte(`{"source_type":"job","source_id":"`+jobID+`","side_effects":"enabled"}`))
	equal(t, badStatus, 400)
	if !strings.Contains(string(badBody), "INVALID_ARGUMENT") {
		t.Fatalf("expected INVALID_ARGUMENT, got %s", string(badBody))
	}

	// Verify DB CHECK constraint also blocks non-disabled side_effects directly
	// (use an explicit synthetic id so the rejected INSERT does not advance replay_evaluation_ids).
	_, dbErr := h.db.Exec(ctx, `INSERT INTO replay_evaluations(
		id, owner, subject, idempotency_key, source_type, source_id, side_effects,
		request_body, request_fp, policy_json, total_checks, passed, failed, report_json, created_at
	) VALUES(999999,'owner','test','bad-db-se','job','J1','enabled','{}'::bytea,'\x00'::bytea,'{}'::jsonb,0,0,0,'{}'::bytea,now())`)
	if dbErr == nil {
		t.Fatal("expected PG17 CHECK constraint violation for side_effects != 'disabled'")
	}

	// 2. Self-owned job replay succeeds (201 -> 200 idempotent replay -> 409 conflict).
	createStatus, createBody := h.httpDo("POST", "/v1/replays", "tok-s19-agent-a", "s19-replay-1",
		[]byte(`{"source_type":"job","source_id":"`+jobID+`","side_effects":"disabled","policy":{"expect_terminal_state":"SUCCEEDED","prefer_target_os":"LINUX"}}`))
	equal(t, createStatus, 201)
	var rep1 eval.EvalReport
	must(t, json.Unmarshal(createBody, &rep1))
	equal(t, rep1.EvalID, "EV1")
	equal(t, rep1.SideEffects, "disabled")
	equal(t, rep1.Redacted, true)
	equal(t, rep1.Failed, 0)
	if rep1.Replayed == nil || *rep1.Replayed {
		t.Fatalf("expected replayed=false on 201, got %+v", rep1.Replayed)
	}

	// Idempotent replay with same key + identical payload -> 200, replayed=true.
	replayStatus, replayBody := h.httpDo("POST", "/v1/replays", "tok-s19-agent-a", "s19-replay-1",
		[]byte(`{"source_type":"job","source_id":"`+jobID+`","side_effects":"disabled","policy":{"expect_terminal_state":"SUCCEEDED","prefer_target_os":"LINUX"}}`))
	equal(t, replayStatus, 200)
	var rep1Again eval.EvalReport
	must(t, json.Unmarshal(replayBody, &rep1Again))
	equal(t, rep1Again.EvalID, "EV1")
	if rep1Again.Replayed == nil || !*rep1Again.Replayed {
		t.Fatalf("expected replayed=true on 200, got %+v", rep1Again.Replayed)
	}

	// Conflict with same key + different payload -> 409 IDEMPOTENCY_CONFLICT.
	_, err = agentA.CreateReplay(ctx, "s19-replay-1", client.CreateReplayRequest{
		SourceType:  "job",
		SourceID:    jobID,
		SideEffects: "disabled",
		Policy:      &eval.ReplayPolicy{ExpectTerminalState: "FAILED"},
	})
	assertAPIStatus(t, err, 409, "IDEMPOTENCY_CONFLICT")

	// 3. Scope & isolation checks.
	// Missing read scope -> 403 FORBIDDEN.
	_, err = noRead.CreateReplay(ctx, "s19-noread-1", client.CreateReplayRequest{
		SourceType: "job", SourceID: jobID, SideEffects: "disabled",
	})
	assertAPIStatus(t, err, 403, "FORBIDDEN")

	// Foreign subject (agentB) cannot replay agentA's job -> 404 NOT_FOUND.
	_, err = agentB.CreateReplay(ctx, "s19-agentb-1", client.CreateReplayRequest{
		SourceType: "job", SourceID: jobID, SideEffects: "disabled",
	})
	assertAPIStatus(t, err, 404, "NOT_FOUND")

	// Foreign owner cannot replay owner's job -> 404 NOT_FOUND.
	_, err = foreignOwner.CreateReplay(ctx, "s19-foreign-1", client.CreateReplayRequest{
		SourceType: "job", SourceID: jobID, SideEffects: "disabled",
	})
	assertAPIStatus(t, err, 404, "NOT_FOUND")

	// 4. Owner-wide monitor replays agentA's job under stricter candidate policy -> structured diffs!
	strictReport, err := owner.CreateReplay(ctx, "s19-owner-strict", client.CreateReplayRequest{
		SourceType:  "job",
		SourceID:    jobID,
		SideEffects: "disabled",
		Policy: &eval.ReplayPolicy{
			ProhibitedProfiles:           []string{"sum"},
			RequireMigratableCheckpoints: true,
			PreferTargetOS:               "WINDOWS",
			ExpectTerminalState:          "SUCCEEDED",
		},
	})
	must(t, err)
	if strictReport.Failed < 3 {
		t.Fatalf("expected >=3 policy diffs under strict candidate policy, got %+v", strictReport.Diffs)
	}
	reasons := map[string]string{}
	for _, d := range strictReport.Diffs {
		reasons[d.Check] = d.ReasonCode
	}
	equal(t, reasons["profile_policy"], "POLICY_PROFILE_PROHIBITED")
	equal(t, reasons["checkpoint_migratable"], "CHECKPOINT_NOT_MIGRATABLE")
	equal(t, reasons["routing_target_os"], "ROUTING_OS_MISMATCH")

	// 5. GET /v1/replays & GET /v1/replays/{id} scoping and secret redaction checks.
	listA, err := agentA.ListReplays(ctx, client.ListReplaysOptions{SourceType: "job", Limit: 25})
	must(t, err)
	equal(t, len(listA.Replays), 1)
	equal(t, listA.Replays[0].EvalID, "EV1")

	listOwner, err := owner.ListReplays(ctx, client.ListReplaysOptions{Limit: 25})
	must(t, err)
	equal(t, len(listOwner.Replays), 2)

	// agentB cannot read EV1 (owned by agentA).
	_, err = agentB.GetReplay(ctx, "EV1")
	assertAPIStatus(t, err, 404, "NOT_FOUND")

	// agentA reads EV1; verify zero stdout/stderr secrets leaked.
	fetched, err := agentA.GetReplay(ctx, "EV1")
	must(t, err)
	equal(t, fetched.Redacted, true)
	equal(t, fetched.SideEffects, "disabled")
	fetchedRaw, err := json.Marshal(fetched)
	must(t, err)
	if strings.Contains(string(fetchedRaw), "leaked_stdout_secret_999999999") || strings.Contains(string(fetchedRaw), "sk-stderrsecretkey1234567890") {
		t.Fatalf("replay report leaked raw stdout/stderr: %s", string(fetchedRaw))
	}

	// 6. Zero DB side effects on jobs, attempts, approvals, services.
	equal(t, h.count("SELECT COUNT(*) FROM jobs"), jobsBefore)
	equal(t, h.count("SELECT COUNT(*) FROM attempts"), attemptsBefore)
	equal(t, h.count("SELECT COUNT(*) FROM approvals"), approvalsBefore)
	equal(t, h.count("SELECT COUNT(*) FROM services"), servicesBefore)
	if h.count("SELECT COUNT(*) FROM audit_events WHERE action='replay.run'") < 2 {
		t.Fatal("expected replay.run audit events to be persisted")
	}
}
