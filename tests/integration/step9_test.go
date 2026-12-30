package integration

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/store"
	"github.com/CinarAksoy/Compute-Fabric/internal/workspace"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func uploadProjectSnapshot(t *testing.T, ac *client.AgentClient, projectAlias, key string) *client.CommittedSnapshot {
	t.Helper()
	ctx := context.Background()
	dir := makeFixtureDir(t, map[string][]byte{
		"go.mod":       []byte("module example.com/calc\n\ngo 1.24\n"),
		"calc.go":      []byte("package calc\nfunc Mul(a, b int) int { return a * b }\n"),
		"calc_test.go": []byte("package calc\nimport \"testing\"\nfunc TestMul(t *testing.T) {}\n"),
	})
	prep, err := ac.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: dir})
	must(t, err)
	sess, err := ac.BeginOrResumeUploadWithProject(ctx, key, projectAlias, prep)
	must(t, err)
	_, err = ac.UploadSnapshotBlobs(ctx, sess, prep, client.UploadOptions{})
	must(t, err)
	snap, err := ac.CommitSnapshot(ctx, sess.SessionID, prep.ManifestDigest)
	must(t, err)
	return snap
}

func TestDelegatedIdentityBoundariesRotationAndRevocation(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	ownerAudit := h.agentClient("owner-approver")

	// 1. Read-only delegated agent can discover devices, cannot upload or submit or read audit.
	ro := h.agentClient("agent-readonly")
	_, err := ro.ListDeviceInfos(ctx)
	must(t, err)

	dir := makeFixtureDir(t, map[string][]byte{"go.mod": []byte("module example.com/x\n\ngo 1.24\n")})
	prep, err := ro.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: dir})
	must(t, err)
	var apiErr *client.APIError
	_, err = ro.BeginOrResumeUploadWithProject(ctx, "ro-up-1", "calc-demo", prep)
	if !errors.As(err, &apiErr) || apiErr.Status != 403 {
		t.Fatalf("expected 403 for readonly upload, got %#v", err)
	}
	_, err = ro.ListAuditEvents(ctx, "", "", 10)
	if !errors.As(err, &apiErr) || apiErr.Status != 403 {
		t.Fatalf("expected 403 for delegated audit read, got %#v", err)
	}

	// 2. Empty delegated allowlist grants ZERO projects and ZERO profiles.
	emp := h.agentClient("agent-empty")
	_, err = emp.BeginOrResumeUploadWithProject(ctx, "emp-up-1", "calc-demo", prep)
	if !errors.As(err, &apiErr) || apiErr.Status != 403 {
		t.Fatalf("expected 403 for empty allowed_projects, got %#v", err)
	}

	// 3. Preapproved agent restricted to calc-demo: unauthorized project rejected, ceiling enforced, cross-subject blocked.
	pre := h.agentClient("agent-preapproved")
	_, err = pre.BeginOrResumeUploadWithProject(ctx, "pre-bad-proj", "other-proj", prep)
	if !errors.As(err, &apiErr) || apiErr.Status != 403 {
		t.Fatalf("expected 403 for disallowed project alias, got %#v", err)
	}
	snap := uploadProjectSnapshot(t, pre, "calc-demo", "pre-snap-1")
	snapDetail, err := pre.GetSnapshot(ctx, snap.SnapshotID)
	must(t, err)
	equal(t, snapDetail.ProjectAlias, "calc-demo")

	// Ceiling exceeded (3 CPUs > max_cpu_cores=2) -> 403 FORBIDDEN, zero jobs created.
	_, err = pre.SubmitJob(ctx, "pre-ceiling-cpu", goTestSpec(snap, testProfileRev, "AMD64", 3, 512, 60))
	if !errors.As(err, &apiErr) || apiErr.Status != 403 {
		t.Fatalf("expected 403 when exceeding delegation CPU ceiling, got %#v", err)
	}
	equal(t, h.count("SELECT count(*) FROM jobs"), 0)

	// Valid submission succeeds; foreign delegated subject cannot read job or snapshot or attach snapshot.
	sub, err := pre.SubmitJob(ctx, "pre-valid-1", goTestSpec(snap, testProfileRev, "AMD64", 2, 1024, 90))
	must(t, err)
	foreign := h.agentClient("agent-foreign")
	_, err = foreign.GetJob(ctx, sub.JobID)
	if !errors.As(err, &apiErr) || apiErr.Status != 404 {
		t.Fatalf("expected 404 for foreign job read, got %#v", err)
	}
	_, err = foreign.GetSnapshot(ctx, snap.SnapshotID)
	if !errors.As(err, &apiErr) || apiErr.Status != 404 {
		t.Fatalf("expected 404 for foreign snapshot read, got %#v", err)
	}
	_, err = foreign.SubmitJob(ctx, "foreign-steal", goTestSpec(snap, testProfileRev, "AMD64", 1, 512, 60))
	if !errors.As(err, &apiErr) || apiErr.Status != 404 {
		t.Fatalf("expected 404 when foreign subject references snapshot, got %#v", err)
	}

	// 4. Live credential rotation and revocation during active Controller session (no Controller restart!).
	callersPath := filepath.Join(h.dir, "callers.json")
	rawCallers, err := os.ReadFile(callersPath)
	must(t, err)
	var list []map[string]any
	must(t, json.Unmarshal(rawCallers, &list))
	list = append(list, map[string]any{
		"owner": "owner", "subject": "agent-preapproved", "type": "delegated",
		"sha256":     hex.EncodeToString(store.Digest("agent-preapproved-v2")),
		"scopes":     []string{"devices:read", "jobs:read"},
		"delegation": map[string]any{"allowed_projects": []string{"calc-demo"}, "preapproved_profiles": []string{"go-test"}},
	})
	updated, err := json.Marshal(list)
	must(t, err)
	must(t, os.WriteFile(callersPath, updated, 0600))
	future := time.Now().Add(2 * time.Second)
	_ = os.Chtimes(callersPath, future, future)

	preV2 := h.agentClient("agent-preapproved-v2")
	jView, err := preV2.GetJob(ctx, sub.JobID)
	must(t, err)
	equal(t, jView.JobID, sub.JobID)

	// Revoke original token while keeping v2 active.
	for _, entry := range list {
		if entry["sha256"] == hex.EncodeToString(store.Digest("agent-preapproved")) {
			entry["revoked"] = true
		}
	}
	updated, err = json.Marshal(list)
	must(t, err)
	must(t, os.WriteFile(callersPath, updated, 0600))
	future = future.Add(2 * time.Second)
	_ = os.Chtimes(callersPath, future, future)

	_, err = pre.GetJob(ctx, sub.JobID)
	if !errors.As(err, &apiErr) || apiErr.Status != 401 {
		t.Fatalf("expected 401 after live token revocation, got %#v", err)
	}
	// Rotated v2 token continues working cleanly.
	_, err = preV2.GetJob(ctx, sub.JobID)
	must(t, err)

	// Verify audit trail recorded denials without leaking raw bearer tokens.
	events, err := ownerAudit.ListAuditEvents(ctx, "", "", 100)
	must(t, err)
	if len(events) == 0 {
		t.Fatal("expected durable audit events")
	}
	rawEvents, _ := json.Marshal(events)
	for _, secret := range []string{"agent-readonly", "agent-preapproved-v2", "owner-approver"} {
		if strings.Contains(string(rawEvents), secret) && secret != "agent-readonly" {
			t.Fatalf("audit events leaked secret token %s", secret)
		}
	}
}

func TestJobCancellationTransitionsAndPartition(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	ac := h.agentClient("agent-preapproved")
	snap := uploadProjectSnapshot(t, ac, "calc-demo", "cancel-snap-1")

	// 1. Cancel QUEUED job atomically before any Worker claims it.
	subQ, err := ac.SubmitJob(ctx, "cancel-queued-1", goTestSpec(snap, testProfileRev, "AMD64", 1, 512, 60))
	must(t, err)
	cQ, err := ac.CancelJob(ctx, subQ.JobID, "ck-q-1", "no longer needed")
	must(t, err)
	equal(t, cQ.State, "CANCELLED")
	equal(t, cQ.Disposition, "CANCELLED")
	equal(t, cQ.CancellationOutcome, "CANCELLED_BEFORE_LAUNCH")
	equal(t, cQ.CancelPending, false)
	equal(t, cQ.Replayed, false)
	// Idempotent replay.
	cQReplay, err := ac.CancelJob(ctx, subQ.JobID, "ck-q-1", "no longer needed")
	must(t, err)
	equal(t, cQReplay.Replayed, true)
	equal(t, cQReplay.Disposition, "CANCELLED")

	// 2. Worker cancellation gating: legacy Step 8 Worker (CancelVersion=0) must NOT receive delegated project-scoped job!
	w := h.enroll("owner")
	w.heartbeatContainer(t, pb.Availability_AVAILABILITY_READY, testProfileRev, testImageDigest)
	subOffer, err := ac.SubmitJob(ctx, "cancel-offer-1", goTestSpec(snap, testProfileRev, "AMD64", 1, 512, 60))
	must(t, err)
	legacyClaim, err := w.client.ClaimWork(rpcContext(), &pb.ClaimWorkRequest{WorkspaceVersion: 1, ContainerVersion: 1, CancelVersion: 0})
	must(t, err)
	if legacyClaim.GetOffer() != nil {
		t.Fatalf("legacy CancelVersion=0 worker must not receive delegated cancel-gated job: %+v", legacyClaim.GetOffer())
	}

	// Step 9 Worker (CancelVersion=1) receives OFFERED attempt; cancel BEFORE AcceptAttempt prevents launch grant!
	claimOffer, err := w.client.ClaimWork(rpcContext(), &pb.ClaimWorkRequest{WorkspaceVersion: 1, ContainerVersion: 1, CancelVersion: 1})
	must(t, err)
	offer1 := claimOffer.GetOffer()
	if offer1 == nil || offer1.Attempt.JobId != subOffer.JobID {
		t.Fatalf("expected offer for %s, got %+v", subOffer.JobID, offer1)
	}
	cOffer, err := ac.CancelJob(ctx, subOffer.JobID, "ck-offer-1", "cancel offered")
	must(t, err)
	equal(t, cOffer.State, "CANCELLED")
	equal(t, cOffer.CancellationOutcome, "CANCELLED_BEFORE_LAUNCH")

	// Racing AcceptAttempt MUST fail with FailedPrecondition!
	_, err = w.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{
		Attempt:         offer1.Attempt,
		SnapshotId:      &snap.SnapshotID,
		ProfileRevision: &offer1.Job.ExecutionProfile.Revision,
		ImageDigest:     offer1.SelectedImageDigest,
	})
	equal(t, status.Code(err), codes.FailedPrecondition)

	// 3. Cancel RUNNING job: preserves slot reservation, signals via Heartbeat & RenewLease, closes on RESULT_OUTCOME_CANCELLED without retry.
	specRun := goTestSpec(snap, testProfileRev, "AMD64", 1, 512, 60)
	specRun.Retry = scheduler.Retry{Max: 3, Failure: true, Loss: true}
	subRun, err := ac.SubmitJob(ctx, "cancel-run-1", specRun)
	must(t, err)
	claimRun, err := w.client.ClaimWork(rpcContext(), &pb.ClaimWorkRequest{WorkspaceVersion: 1, ContainerVersion: 1, CancelVersion: 1})
	must(t, err)
	offerRun := claimRun.GetOffer()
	if offerRun == nil || offerRun.Attempt.JobId != subRun.JobID {
		t.Fatalf("expected offer for %s, got %+v", subRun.JobID, offerRun)
	}
	_, err = w.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{
		Attempt:         offerRun.Attempt,
		SnapshotId:      &snap.SnapshotID,
		ProfileRevision: &offerRun.Job.ExecutionProfile.Revision,
		ImageDigest:     offerRun.SelectedImageDigest,
	})
	must(t, err)

	cRun, err := ac.CancelJob(ctx, subRun.JobID, "ck-run-1", "stop running")
	must(t, err)
	equal(t, cRun.State, "RUNNING")
	equal(t, cRun.Disposition, "CANCEL_REQUESTED")
	equal(t, cRun.CancelPending, true)

	// Slot remains reserved while termination is pending!
	busyClaim, err := w.client.ClaimWork(rpcContext(), &pb.ClaimWorkRequest{WorkspaceVersion: 1, ContainerVersion: 1, CancelVersion: 1})
	must(t, err)
	equal(t, busyClaim.GetNoWork().GetReason(), pb.NoWorkReason_NO_WORK_REASON_SLOT_BUSY)

	// Heartbeat and RenewLease both deliver stop intent.
	hb := w.heartbeatContainer(t, pb.Availability_AVAILABILITY_BUSY, testProfileRev, testImageDigest)
	if hb.GetCancelRequestedAttempt() == nil || hb.GetCancelRequestedAttempt().AttemptId != offerRun.Attempt.AttemptId {
		t.Fatalf("expected cancel_requested_attempt in HeartbeatResponse, got %+v", hb)
	}
	renewResp, err := w.client.RenewLease(rpcContext(), &pb.RenewLeaseRequest{Attempt: offerRun.Attempt, RenewalSequence: 1})
	must(t, err)
	if !renewResp.GetCancelRequested() {
		t.Fatal("expected cancel_requested=true in RenewLeaseResponse")
	}

	// Worker confirms cleanup via RESULT_OUTCOME_CANCELLED.
	tr := false
	rep, err := w.client.ReportResult(rpcContext(), &pb.ReportResultRequest{
		Attempt: offerRun.Attempt,
		Result: &pb.Result{
			Outcome: pb.ResultOutcome_RESULT_OUTCOME_CANCELLED,
			Stdout:  &pb.CapturedOutput{Data: []byte{}, Truncated: &tr},
			Stderr:  &pb.CapturedOutput{Data: []byte{}, Truncated: &tr},
		},
	})
	must(t, err)
	equal(t, rep.JobState, pb.JobState_JOB_STATE_CANCELLED)
	equal(t, rep.AttemptState, pb.AttemptState_ATTEMPT_STATE_CANCELLED)
	jRunView, err := ac.GetJob(ctx, subRun.JobID)
	must(t, err)
	equal(t, jRunView.State, "CANCELLED")
	equal(t, jRunView.CancellationOutcome, "TERMINATION_CONFIRMED")
	equal(t, jRunView.ExecutionAttemptsUsed, 1)

	// 4. Cancel during Worker partition: lease expiry closes attempt LOST and job CANCELLED (WORKER_UNREACHABLE), no retry, stale report fenced!
	w.heartbeatContainer(t, pb.Availability_AVAILABILITY_READY, testProfileRev, testImageDigest)
	specPart := goTestSpec(snap, testProfileRev, "AMD64", 1, 512, 60)
	specPart.Retry = scheduler.Retry{Max: 3, Failure: true, Loss: true}
	subPart, err := ac.SubmitJob(ctx, "cancel-part-1", specPart)
	must(t, err)
	claimPart, err := w.client.ClaimWork(rpcContext(), &pb.ClaimWorkRequest{WorkspaceVersion: 1, ContainerVersion: 1, CancelVersion: 1})
	must(t, err)
	offerPart := claimPart.GetOffer()
	_, err = w.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{
		Attempt:         offerPart.Attempt,
		SnapshotId:      &snap.SnapshotID,
		ProfileRevision: &offerPart.Job.ExecutionProfile.Revision,
		ImageDigest:     offerPart.SelectedImageDigest,
	})
	must(t, err)
	_, err = ac.CancelJob(ctx, subPart.JobID, "ck-part-1", "partition cancel")
	must(t, err)

	// Expire the lease directly in PostgreSQL to simulate a partitioned Worker past lease expiry.
	aid, err := scheduler.ParseID(offerPart.Attempt.AttemptId, 'A')
	must(t, err)
	h.exec("UPDATE attempts SET expires = now() - interval '1 second' WHERE id = $1", aid)

	jPart, err := ac.GetJob(ctx, subPart.JobID)
	must(t, err)
	equal(t, jPart.State, "CANCELLED")
	equal(t, jPart.CancellationOutcome, "WORKER_UNREACHABLE")
	equal(t, jPart.LatestAttempt.State, "LOST")
	equal(t, jPart.ExecutionAttemptsUsed, 1)

	// Partitioned Worker reconnects and sends stale ReportResult -> MUST be fenced!
	zero := int32(0)
	_, err = w.client.ReportResult(rpcContext(), &pb.ReportResultRequest{
		Attempt: offerPart.Attempt,
		Result: &pb.Result{
			Outcome:  pb.ResultOutcome_RESULT_OUTCOME_EXITED,
			ExitCode: &zero,
			Stdout:   &pb.CapturedOutput{Data: []byte{}, Truncated: &tr},
			Stderr:   &pb.CapturedOutput{Data: []byte{}, Truncated: &tr},
		},
	})
	equal(t, status.Code(err), codes.FailedPrecondition)

	// No automatic retry offered to Worker.
	w.heartbeatContainer(t, pb.Availability_AVAILABILITY_READY, testProfileRev, testImageDigest)
	noRetry, err := w.client.ClaimWork(rpcContext(), &pb.ClaimWorkRequest{WorkspaceVersion: 1, ContainerVersion: 1, CancelVersion: 1})
	must(t, err)
	equal(t, noRetry.GetNoWork().GetReason(), pb.NoWorkReason_NO_WORK_REASON_NO_ELIGIBLE_JOB)
}

func TestHumanApprovalLifecycleRacesAndAudit(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	agent := h.agentClient("agent-requestable")
	foreign := h.agentClient("agent-foreign")
	owner := h.agentClient("owner-approver")
	otherOwner := h.agentClient("other-approver")

	snap := uploadProjectSnapshot(t, agent, "calc-demo", "app-snap-1")
	spec := goTestSpec(snap, testProfileRev, "AMD64", 2, 1024, 90)

	// 1. Submitting requestable profile without approval returns 403 APPROVAL_REQUIRED with exact approval_descriptor.
	var apiErr *client.APIError
	_, err := agent.SubmitJob(ctx, "app-sub-1", spec)
	if !errors.As(err, &apiErr) || apiErr.Status != 403 || apiErr.Code != "APPROVAL_REQUIRED" ||
		apiErr.Guidance != "request_approval" || apiErr.ApprovalDescriptor == nil || !apiErr.ApprovalDescriptor.Requestable ||
		apiErr.ApprovalDescriptor.ProjectAlias != "calc-demo" || apiErr.ApprovalDescriptor.SubmissionKey != "app-sub-1" {
		t.Fatalf("expected 403 APPROVAL_REQUIRED with descriptor, got %#v", err)
	}

	// 2. Approval request exceeding delegation ceiling is rejected.
	_, err = agent.RequestApproval(ctx, "app-req-bad-ceiling", client.CreateApprovalRequest{
		Operation: "SUBMIT_GO_TEST", ProjectAlias: "calc-demo",
		SnapshotID: snap.SnapshotID, ManifestDigest: snap.ManifestDigest,
		ProfileID: "go-test", ProfileVersion: 1, ProfileRevision: testProfileRev,
		TargetOS: "LINUX", TargetArch: "AMD64",
		CPUCores: 4, MemoryMiB: 1024, TimeoutSeconds: 90,
		SubmissionKey: "app-sub-ceiling", Reason: "too many cpus",
	})
	if !errors.As(err, &apiErr) || apiErr.Status != 403 {
		t.Fatalf("expected 403 for ceiling-exceeding approval request, got %#v", err)
	}

	// 3. Create valid approval request (idempotent replay check included).
	reqIn := client.CreateApprovalRequest{
		Operation: "SUBMIT_GO_TEST", ProjectAlias: "calc-demo",
		SnapshotID: snap.SnapshotID, ManifestDigest: snap.ManifestDigest,
		ProfileID: "go-test", ProfileVersion: 1, ProfileRevision: testProfileRev,
		TargetOS: "LINUX", TargetArch: "AMD64",
		CPUCores: 2, MemoryMiB: 1024, TimeoutSeconds: 90,
		SubmissionKey: "app-sub-1", Reason: "verify calc-demo unit tests", ExpiresInSeconds: 600,
	}
	app1, err := agent.RequestApproval(ctx, "app-req-1", reqIn)
	must(t, err)
	equal(t, app1.State, "PENDING")
	equal(t, app1.Replayed, false)
	if app1.Summary.FileCount != 3 || len(app1.Summary.SampleFiles) != 3 {
		t.Fatalf("unexpected approval summary: %+v", app1.Summary)
	}
	app1Replay, err := agent.RequestApproval(ctx, "app-req-1", reqIn)
	must(t, err)
	equal(t, app1Replay.ApprovalID, app1.ApprovalID)
	equal(t, app1Replay.Replayed, true)

	// Self-approval / delegated decision refused; cross-subject & cross-owner blocked.
	_, err = agent.DecideApproval(ctx, app1.ApprovalID, "self-1", "APPROVE", "self")
	if !errors.As(err, &apiErr) || apiErr.Status != 403 {
		t.Fatalf("expected 403 self-approval refusal, got %#v", err)
	}
	_, err = foreign.GetApproval(ctx, app1.ApprovalID)
	if !errors.As(err, &apiErr) || apiErr.Status != 404 {
		t.Fatalf("expected 404 cross-subject approval guess, got %#v", err)
	}
	_, err = otherOwner.DecideApproval(ctx, app1.ApprovalID, "other-1", "APPROVE", "cross owner")
	if !errors.As(err, &apiErr) || apiErr.Status != 404 {
		t.Fatalf("expected 404 cross-owner approval decision, got %#v", err)
	}

	// Pending approval cannot be consumed yet.
	_, err = agent.SubmitJobWithApproval(ctx, "app-sub-1", spec, app1.ApprovalID)
	if !errors.As(err, &apiErr) || apiErr.Status != 403 {
		t.Fatalf("expected 403 using PENDING approval, got %#v", err)
	}

	// 4. Owner denies a second request -> stays blocked.
	reqDeny := reqIn
	reqDeny.SubmissionKey = "app-sub-deny"
	appDeny, err := agent.RequestApproval(ctx, "app-req-deny", reqDeny)
	must(t, err)
	denied, err := owner.DecideApproval(ctx, appDeny.ApprovalID, "dec-deny-1", "DENY", "not right now")
	must(t, err)
	equal(t, denied.State, "DENIED")
	_, err = agent.SubmitJobWithApproval(ctx, "app-sub-deny", spec, appDeny.ApprovalID)
	if !errors.As(err, &apiErr) || apiErr.Status != 403 {
		t.Fatalf("expected 403 using DENIED approval, got %#v", err)
	}

	// 5. Expired approval stays blocked (410 EXPIRED).
	reqExp := reqIn
	reqExp.SubmissionKey = "app-sub-exp"
	appExp, err := agent.RequestApproval(ctx, "app-req-exp", reqExp)
	must(t, err)
	_, err = owner.DecideApproval(ctx, appExp.ApprovalID, "dec-exp-1", "APPROVE", "ok")
	must(t, err)
	aidExp, _ := scheduler.ParseID(appExp.ApprovalID, 'P')
	h.exec("UPDATE approvals SET expires_at = now() - interval '1 second' WHERE id = $1", aidExp)
	expView, err := agent.GetApproval(ctx, appExp.ApprovalID)
	must(t, err)
	equal(t, expView.State, "EXPIRED")
	_, err = agent.SubmitJobWithApproval(ctx, "app-sub-exp", spec, appExp.ApprovalID)
	if !errors.As(err, &apiErr) || apiErr.Status != 410 {
		t.Fatalf("expected 410 using EXPIRED approval, got %#v", err)
	}

	// 6. Revoked approval stays blocked (403 FORBIDDEN).
	reqRev := reqIn
	reqRev.SubmissionKey = "app-sub-rev"
	appRev, err := agent.RequestApproval(ctx, "app-req-rev", reqRev)
	must(t, err)
	_, err = owner.DecideApproval(ctx, appRev.ApprovalID, "dec-rev-1", "APPROVE", "ok")
	must(t, err)
	revoked, err := owner.RevokeApproval(ctx, appRev.ApprovalID, "rev-1", "changed mind")
	must(t, err)
	equal(t, revoked.State, "REVOKED")
	_, err = agent.SubmitJobWithApproval(ctx, "app-sub-rev", spec, appRev.ApprovalID)
	if !errors.As(err, &apiErr) || apiErr.Status != 403 {
		t.Fatalf("expected 403 using REVOKED approval, got %#v", err)
	}

	// 7. Owner approves app1 -> concurrent submissions & modified inputs cannot create a second job; identical replay recovers the single job!
	listed, err := owner.ListApprovals(ctx, "PENDING", 10)
	must(t, err)
	if len(listed) == 0 || listed[0].ApprovalID != app1.ApprovalID {
		t.Fatalf("expected %s in PENDING approvals list, got %+v", app1.ApprovalID, listed)
	}
	approved, err := owner.DecideApproval(ctx, app1.ApprovalID, "dec-app-1", "APPROVE", "looks good")
	must(t, err)
	equal(t, approved.State, "APPROVED")

	// Changed input (different memory or different submission key) refused even with approved grant!
	badSpec := spec
	badSpec.Requirements.Memory = 512
	_, err = agent.SubmitJobWithApproval(ctx, "app-sub-1", badSpec, app1.ApprovalID)
	if !errors.As(err, &apiErr) || apiErr.Status != 403 {
		t.Fatalf("expected 403 for modified inputs under approval, got %#v", err)
	}

	// Race 4 concurrent submissions: 2 with exact bound key + 2 with different keys trying to reuse the same approval.
	var wg sync.WaitGroup
	jobIDs := make(chan string, 4)
	errs := make(chan error, 4)
	for _, k := range []string{"app-sub-1", "app-sub-1", "app-sub-race-a", "app-sub-race-b"} {
		key := k
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, serr := agent.SubmitJobWithApproval(ctx, key, spec, app1.ApprovalID)
			if serr != nil {
				errs <- serr
				return
			}
			jobIDs <- res.JobID
		}()
	}
	wg.Wait()
	close(jobIDs)
	close(errs)

	uniqueJobs := map[string]bool{}
	for id := range jobIDs {
		uniqueJobs[id] = true
	}
	if len(uniqueJobs) != 1 {
		t.Fatalf("expected exactly 1 durable job from concurrent approval race, got %v", uniqueJobs)
	}
	equal(t, h.count("SELECT count(*) FROM jobs"), 1)
	if len(errs) != 2 {
		t.Fatalf("expected 2 rejected racing submissions with wrong keys, got %d", len(errs))
	}

	// Identical replay after lost acknowledgment still returns the single job (replayed=true) even though approval is CONSUMED!
	replaySub, err := agent.SubmitJobWithApproval(ctx, "app-sub-1", spec, app1.ApprovalID)
	must(t, err)
	equal(t, replaySub.Replayed, true)
	appAfter, err := agent.GetApproval(ctx, app1.ApprovalID)
	must(t, err)
	equal(t, appAfter.State, "CONSUMED")
	equal(t, appAfter.ConsumedJobID, replaySub.JobID)

	// Audit log captures approval request, approve, deny, revoke, consume, and denials.
	auditEvents, err := owner.ListAuditEvents(ctx, "", "", 100)
	must(t, err)
	seenActions := map[string]bool{}
	for _, ev := range auditEvents {
		seenActions[ev.Action] = true
	}
	for _, wantAction := range []string{"approval.request", "approval.approve", "approval.deny", "approval.revoke", "approval.consume"} {
		if !seenActions[wantAction] {
			t.Fatalf("expected audit action %q in %v", wantAction, seenActions)
		}
	}
}

func TestStep9UpgradeFromSchema5(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	ac := h.agentClient(token)
	cpuID := h.submit("v5-cpu", sum)
	snap := uploadSmallSnapshot(t, ac, "v5-snap")
	gtSub, err := ac.SubmitJob(ctx, "v5-gotest", goTestSpec(snap, testProfileRev, "AMD64", 1, 512, 60))
	must(t, err)
	beforeCPU := h.job(cpuID)
	beforeGT := h.job(gtSub.JobID)
	delete(beforeCPU, "trace_id")
	delete(beforeGT, "trace_id")

	h.stop()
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
		ALTER TABLE snapshots DROP COLUMN IF EXISTS project_alias;
		ALTER TABLE upload_sessions DROP COLUMN IF EXISTS project_alias;
		ALTER TABLE audit_events DROP COLUMN IF EXISTS project_alias, DROP COLUMN IF EXISTS operation_id, DROP COLUMN IF EXISTS request_id, DROP COLUMN IF EXISTS metadata_json;
		DROP INDEX IF EXISTS idx_audit_events_owner_time;
		ALTER TABLE job_controls DROP CONSTRAINT job_controls_operation_check;
		ALTER TABLE job_controls ADD CONSTRAINT job_controls_operation_check CHECK (operation IN ('PAUSE','RESUME'));
		ALTER TABLE jobs DROP CONSTRAINT jobs_state_check;
		ALTER TABLE jobs ADD CONSTRAINT jobs_state_check CHECK (state IN ('QUEUED','LEASED','RUNNING','CHECKPOINTING','PAUSED','SUCCEEDED','FAILED','LOST'));
		ALTER TABLE attempts DROP CONSTRAINT attempts_state_check;
		ALTER TABLE attempts ADD CONSTRAINT attempts_state_check CHECK (state IN ('OFFERED','RUNNING','CHECKPOINTING','CHECKPOINTED','DECLINED','EXPIRED','SUCCEEDED','FAILED','LOST'));
		DROP TABLE IF EXISTS service_controls, service_health_events, service_instances, services;
		DROP SEQUENCE IF EXISTS service_instance_ids, service_ids;
		DELETE FROM fabric_schema WHERE version >= 6;
	`)
	h.start()
	equal(t, h.count("SELECT max(version) FROM fabric_schema"), 9)
	equal(t, h.job(cpuID), beforeCPU)
	equal(t, h.job(gtSub.JobID), beforeGT)

	// Verify Step 9 delegated snapshot + cancel work immediately after schema 5 -> 6 upgrade.
	del := h.agentClient("agent-preapproved")
	dSnap := uploadProjectSnapshot(t, del, "calc-demo", "v6-snap")
	dSub, err := del.SubmitJob(ctx, "v6-gotest", goTestSpec(dSnap, testProfileRev, "AMD64", 1, 512, 60))
	must(t, err)
	cResp, err := del.CancelJob(ctx, dSub.JobID, "v6-cancel", "verify post-upgrade cancel")
	must(t, err)
	equal(t, cResp.State, "CANCELLED")
}
