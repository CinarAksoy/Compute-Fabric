package integration

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"testing"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/workspace"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	testProfileRev   = "2dfb54099c9a1fba22bc73dac687b13bb682fffa885f52b861f394e7d019a3d7"
	testProfileRev2  = "3333333333333333333333333333333333333333333333333333333333333333"
	testImageDigest  = "sha256:8bee1901f1e530bfb4a7850aa7a479d17ae3a18beb6e09064ed54cfd245b7191"
	testImageDigest2 = "sha256:9999999999999999999999999999999999999999999999999999999999999999"
)

func (w *testWorker) heartbeatContainer(t *testing.T, avail pb.Availability, rev, imgDigest string) *pb.HeartbeatResponse {
	t.Helper()
	resp, err := w.client.Heartbeat(rpcContext(), &pb.HeartbeatRequest{
		Capabilities: &pb.Capabilities{
			Os:              pb.OperatingSystem_OPERATING_SYSTEM_WINDOWS,
			Architecture:    pb.Architecture_ARCHITECTURE_AMD64,
			LogicalCpuCores: 4,
			MemoryMib:       4096,
			SupportedCommands: []*pb.CommandWorkspace{
				{CommandId: "sum", WorkspaceId: "demo"},
				{CommandId: "inventory", WorkspaceId: "demo"},
				{CommandId: "go-test", WorkspaceId: "demo"},
			},
			Workspace: &pb.WorkspaceCapabilities{
				Version:          1,
				MaxSnapshotBytes: scheduler.DefaultMaxSnapshotBytes,
				MaxArtifactBytes: scheduler.DefaultMaxArtifactBytes,
			},
			Container: &pb.ContainerCapabilities{
				Version: 1,
				Runtime: "DOCKER_WSL2",
				Profiles: []*pb.ExecutionProfileCapability{
					{
						ProfileId:         "go-test",
						Version:           1,
						Revision:          rev,
						TargetOs:          pb.OperatingSystem_OPERATING_SYSTEM_LINUX,
						TargetArch:        pb.Architecture_ARCHITECTURE_AMD64,
						ImageDigest:       imgDigest,
						MaxCpuCores:       2,
						MaxMemoryMib:      768,
						MaxTimeoutSeconds: 120,
						MaxPids:           128,
						MaxTmpMib:         64,
					},
				},
			},
		},
		Availability: avail,
	})
	must(t, err)
	return resp
}

func uploadSmallSnapshot(t *testing.T, ac *client.AgentClient, key string) *client.CommittedSnapshot {
	t.Helper()
	ctx := context.Background()
	dir := makeFixtureDir(t, map[string][]byte{
		"go.mod":      []byte("module example.com/t\n\ngo 1.24\n"),
		"add_test.go": []byte("package t\nimport \"testing\"\nfunc TestAdd(t *testing.T) {}\n"),
	})
	prep, err := ac.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: dir})
	must(t, err)
	sess, err := ac.BeginOrResumeUpload(ctx, key, prep)
	must(t, err)
	_, err = ac.UploadSnapshotBlobs(ctx, sess, prep, client.UploadOptions{})
	must(t, err)
	snap, err := ac.CommitSnapshot(ctx, sess.SessionID, prep.ManifestDigest)
	must(t, err)
	return snap
}

func goTestSpec(snap *client.CommittedSnapshot, rev, targetArch string, cpu, mem, timeout uint32) scheduler.Spec {
	return scheduler.Spec{
		Command:   "go-test",
		Arguments: []string{},
		Workspace: "demo",
		Requirements: scheduler.Requirements{
			CPU:    cpu,
			Memory: mem,
			OS:     "ANY",
			Arch:   "ANY",
		},
		Timeout: timeout,
		Retry:   scheduler.Retry{Max: 1},
		Snapshot: &scheduler.SnapshotRef{
			SnapshotID:     snap.SnapshotID,
			ManifestDigest: snap.ManifestDigest,
		},
		ExecutionProfile: &scheduler.ExecutionProfileRef{
			ProfileID:  "go-test",
			Version:    1,
			Revision:   rev,
			TargetOS:   "LINUX",
			TargetArch: targetArch,
		},
	}
}

func TestContainerProfileSubmissionBoundariesAndApproval(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	ac := h.agentClient(token)
	snap := uploadSmallSnapshot(t, ac, "step8-snap-boundary")

	// 1. Caller without profiles:run scope receives 403 APPROVAL_REQUIRED with guidance=request_approval.
	noProf := h.agentClient("no-profiles")
	_, err := noProf.SubmitJob(ctx, "no-prof-1", goTestSpec(snap, testProfileRev, "AMD64", 1, 512, 60))
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) || apiErr.Status != 403 || apiErr.Code != "APPROVAL_REQUIRED" || apiErr.Guidance != "request_approval" {
		t.Fatalf("expected 403 APPROVAL_REQUIRED guidance=request_approval, got %#v", err)
	}

	// 2. Caller with profiles:run restricted to a different allowed_profiles list receives 403 APPROVAL_REQUIRED.
	restricted := h.agentClient("restricted-profile")
	_, err = restricted.SubmitJob(ctx, "restricted-1", goTestSpec(snap, testProfileRev, "AMD64", 1, 512, 60))
	if !errors.As(err, &apiErr) || apiErr.Status != 403 || apiErr.Code != "APPROVAL_REQUIRED" {
		t.Fatalf("expected 403 APPROVAL_REQUIRED for disallowed profile, got %#v", err)
	}

	// 3. Reject arbitrary image, shell strings, entrypoint overrides, host paths, mounts, env injection, and elevated permissions.
	badPayloads := []string{
		`{"command_id":"go-test","arguments":[],"workspace_id":"demo","requirements":{"logical_cpu_cores":1,"memory_mib":512},"timeout_seconds":60,"snapshot":{"snapshot_id":"` + snap.SnapshotID + `","manifest_digest":"` + snap.ManifestDigest + `"},"execution_profile":{"profile_id":"go-test","version":1,"revision":"` + testProfileRev + `","target_os":"LINUX","target_arch":"AMD64","image":"ubuntu:latest"}}`,
		`{"command_id":"go-test","arguments":["sh -c id"],"workspace_id":"demo","requirements":{"logical_cpu_cores":1,"memory_mib":512},"timeout_seconds":60,"snapshot":{"snapshot_id":"` + snap.SnapshotID + `","manifest_digest":"` + snap.ManifestDigest + `"},"execution_profile":{"profile_id":"go-test","version":1,"revision":"` + testProfileRev + `","target_os":"LINUX","target_arch":"AMD64"}}`,
		`{"command_id":"go-test","arguments":[],"workspace_id":"demo","requirements":{"logical_cpu_cores":1,"memory_mib":512},"timeout_seconds":60,"snapshot":{"snapshot_id":"` + snap.SnapshotID + `","manifest_digest":"` + snap.ManifestDigest + `"},"execution_profile":{"profile_id":"go-test","version":1,"revision":"` + testProfileRev + `","target_os":"LINUX","target_arch":"AMD64"},"entrypoint":"/bin/sh"}`,
		`{"command_id":"go-test","arguments":[],"workspace_id":"demo","requirements":{"logical_cpu_cores":1,"memory_mib":512},"timeout_seconds":60,"snapshot":{"snapshot_id":"` + snap.SnapshotID + `","manifest_digest":"` + snap.ManifestDigest + `"},"execution_profile":{"profile_id":"go-test","version":1,"revision":"` + testProfileRev + `","target_os":"LINUX","target_arch":"AMD64"},"mounts":["/:/host"]}`,
		`{"command_id":"go-test","arguments":[],"workspace_id":"demo","requirements":{"logical_cpu_cores":1,"memory_mib":512},"timeout_seconds":60,"snapshot":{"snapshot_id":"` + snap.SnapshotID + `","manifest_digest":"` + snap.ManifestDigest + `"},"execution_profile":{"profile_id":"go-test","version":1,"revision":"` + testProfileRev + `","target_os":"LINUX","target_arch":"AMD64"},"env":{"GOPROXY":"https://proxy.golang.org"}}`,
		`{"command_id":"go-test","arguments":[],"workspace_id":"demo","requirements":{"logical_cpu_cores":1,"memory_mib":512},"timeout_seconds":60,"snapshot":{"snapshot_id":"` + snap.SnapshotID + `","manifest_digest":"` + snap.ManifestDigest + `"},"execution_profile":{"profile_id":"go-test","version":1,"revision":"` + testProfileRev + `","target_os":"WINDOWS","target_arch":"AMD64"}}`,
	}
	for i, body := range badPayloads {
		code, _, _ := h.request("POST", "/v1/jobs", token, "bad-profile-"+string(rune('a'+i)), body)
		equal(t, code, 400)
	}

	// 4. Foreign subject cannot attach owner's snapshot to a go-test job (404 NOT_FOUND).
	foreign := h.agentClient("foreign")
	_, err = foreign.SubmitJob(ctx, "foreign-snap-1", goTestSpec(snap, testProfileRev, "AMD64", 1, 512, 60))
	if !errors.As(err, &apiErr) || apiErr.Status != 404 {
		t.Fatalf("expected 404 for foreign snapshot, got %#v", err)
	}

	// 5. Valid submission succeeds, identical replay returns 200, and changing profile revision requires a new submission (409).
	sub1, err := ac.SubmitJob(ctx, "prof-key-1", goTestSpec(snap, testProfileRev, "AMD64", 1, 512, 60))
	must(t, err)
	if sub1.Replayed {
		t.Fatal("expected initial submission not replayed")
	}
	subReplay, err := ac.SubmitJob(ctx, "prof-key-1", goTestSpec(snap, testProfileRev, "AMD64", 1, 512, 60))
	must(t, err)
	if !subReplay.Replayed || subReplay.JobID != sub1.JobID {
		t.Fatalf("expected replay of %s, got %+v", sub1.JobID, subReplay)
	}
	_, err = ac.SubmitJob(ctx, "prof-key-1", goTestSpec(snap, testProfileRev2, "AMD64", 1, 512, 60))
	if !errors.As(err, &apiErr) || apiErr.Status != 409 || apiErr.Code != "IDEMPOTENCY_CONFLICT" {
		t.Fatalf("expected 409 IDEMPOTENCY_CONFLICT when profile revision changes, got %#v", err)
	}
}

func TestContainerSchedulingCompatibilityLegacyWorkersAndDeclineBounds(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	ac := h.agentClient(token)
	snap := uploadSmallSnapshot(t, ac, "step8-snap-sched")

	// 1. Legacy Worker (workspace_version=1, container_version=0) online -> queued go-test reports RUNTIME_UNAVAILABLE and never gets offered.
	legacyW := h.enroll("owner")
	legacyW.heartbeatWorkspace(t, pb.Availability_AVAILABILITY_READY)

	sub, err := ac.SubmitJob(ctx, "sched-j1", goTestSpec(snap, testProfileRev, "AMD64", 2, 768, 90))
	must(t, err)

	jobView, err := ac.GetJob(ctx, sub.JobID)
	must(t, err)
	if jobView.SchedulingStatus == nil || jobView.SchedulingStatus.Code != "RUNTIME_UNAVAILABLE" {
		t.Fatalf("expected RUNTIME_UNAVAILABLE scheduling_status, got %+v", jobView.SchedulingStatus)
	}

	claimLegacy := legacyW.claimWorkspace(t)
	if claimLegacy.GetOffer() != nil {
		t.Fatalf("legacy worker must NOT receive go-test job offer: %+v", claimLegacy.GetOffer())
	}

	// 2. Enroll container-capable Worker (Windows host offering Linux/AMD64 target!).
	contW := h.enroll("owner")
	contW.heartbeatContainer(t, pb.Availability_AVAILABILITY_READY, testProfileRev, testImageDigest)

	// Verify typed discovery exposes container profile separately from host OS.
	dev, prof, err := ac.DiscoverProfile(ctx, "go-test", "LINUX", "AMD64")
	must(t, err)
	if dev == nil || prof == nil || dev.Capabilities.OS != "WINDOWS" || prof.TargetOS != "LINUX" || prof.Revision != testProfileRev {
		t.Fatalf("unexpected discovered profile: dev=%+v prof=%+v", dev, prof)
	}

	// Verify structured scheduling_status for incompatible target, revision mismatch, and insufficient capacity.
	subArch, err := ac.SubmitJob(ctx, "sched-arm64", goTestSpec(snap, testProfileRev, "ARM64", 1, 512, 60))
	must(t, err)
	jArch, err := ac.GetJob(ctx, subArch.JobID)
	must(t, err)
	equal(t, jArch.SchedulingStatus.Code, "INCOMPATIBLE_TARGET")
	equal(t, jArch.SchedulingStatus.Action, "repair_inputs")

	subRev, err := ac.SubmitJob(ctx, "sched-badrev", goTestSpec(snap, testProfileRev2, "AMD64", 1, 512, 60))
	must(t, err)
	jRev, err := ac.GetJob(ctx, subRev.JobID)
	must(t, err)
	equal(t, jRev.SchedulingStatus.Code, "PROFILE_REVISION_MISMATCH")
	equal(t, jRev.SchedulingStatus.Action, "refresh_discovery")

	subCap, err := ac.SubmitJob(ctx, "sched-bigmem", goTestSpec(snap, testProfileRev, "AMD64", 2, 2048, 90))
	must(t, err)
	jCap, err := ac.GetJob(ctx, subCap.JobID)
	must(t, err)
	equal(t, jCap.SchedulingStatus.Code, "INSUFFICIENT_CAPACITY")
	equal(t, jCap.SchedulingStatus.Action, "repair_inputs")

	// Eligible job reports ELIGIBLE.
	jElig, err := ac.GetJob(ctx, sub.JobID)
	must(t, err)
	equal(t, jElig.SchedulingStatus.Code, "ELIGIBLE")

	// 3. Container-capable Worker claims J1, but a legacy claim replay (container_version=0) gets SLOT_BUSY!
	reply, err := contW.client.ClaimWork(rpcContext(), &pb.ClaimWorkRequest{WorkspaceVersion: 1, ContainerVersion: 1})
	must(t, err)
	offer := reply.GetOffer()
	if offer == nil || offer.Attempt.JobId != sub.JobID || offer.GetSelectedImageDigest() != testImageDigest {
		t.Fatalf("unexpected container offer: %+v", offer)
	}
	legacyReplay, err := contW.client.ClaimWork(rpcContext(), &pb.ClaimWorkRequest{WorkspaceVersion: 1, ContainerVersion: 0})
	must(t, err)
	if legacyReplay.GetOffer() != nil || legacyReplay.GetNoWork().GetReason() != pb.NoWorkReason_NO_WORK_REASON_SLOT_BUSY {
		t.Fatalf("legacy claim replay must be SLOT_BUSY, got %+v", legacyReplay)
	}

	// 4. AcceptAttempt enforces matching profile_revision and image_digest.
	_, err = contW.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{
		Attempt:         offer.Attempt,
		SnapshotId:      proto.String(snap.SnapshotID),
		ProfileRevision: proto.String(testProfileRev2),
		ImageDigest:     proto.String(testImageDigest),
	})
	equal(t, status.Code(err), codes.FailedPrecondition)

	_, err = contW.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{
		Attempt:         offer.Attempt,
		SnapshotId:      proto.String(snap.SnapshotID),
		ProfileRevision: proto.String(testProfileRev),
		ImageDigest:     proto.String(testImageDigest2),
	})
	equal(t, status.Code(err), codes.FailedPrecondition)

	// 5. Exercise bounded pre-launch profile/runtime declines (3 declines -> FAILED with detail).
	confirmed := true
	for attempt := 1; attempt <= 3; attempt++ {
		if attempt > 1 {
			reply, err = contW.client.ClaimWork(rpcContext(), &pb.ClaimWorkRequest{WorkspaceVersion: 1, ContainerVersion: 1})
			must(t, err)
			offer = reply.GetOffer()
			if offer == nil || offer.Attempt.JobId != sub.JobID {
				t.Fatalf("attempt %d: expected offer for %s, got %+v", attempt, sub.JobID, offer)
			}
		}
		rej, err := contW.client.RejectAttempt(rpcContext(), &pb.RejectAttemptRequest{
			Attempt:                offer.Attempt,
			ConfirmedNeverLaunched: &confirmed,
			Reason:                 pb.DeclineReason_DECLINE_REASON_PROFILE_UNAVAILABLE,
			Detail:                 proto.String("approved image removed before start"),
		})
		must(t, err)
		if attempt < 3 {
			equal(t, rej.JobState, pb.JobState_JOB_STATE_QUEUED)
		} else {
			equal(t, rej.JobState, pb.JobState_JOB_STATE_FAILED)
		}
	}
	failedJob, err := ac.GetJob(ctx, sub.JobID)
	must(t, err)
	equal(t, failedJob.State, "FAILED")
	if !strings.Contains(failedJob.FailureDetail, "approved image removed") {
		t.Fatalf("missing failure_detail after bounded declines: %+v", failedJob)
	}

	// 6. Verify ReportResult requires test-report.json on exit 0 AND commits artifacts on failing tests (exit 1).
	subFail, err := ac.SubmitJob(ctx, "sched-fail-report", goTestSpec(snap, testProfileRev, "AMD64", 1, 512, 60))
	must(t, err)
	reply, err = contW.client.ClaimWork(rpcContext(), &pb.ClaimWorkRequest{WorkspaceVersion: 1, ContainerVersion: 1})
	must(t, err)
	offer = reply.GetOffer()
	_, err = contW.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{
		Attempt:         offer.Attempt,
		SnapshotId:      proto.String(snap.SnapshotID),
		ProfileRevision: proto.String(testProfileRev),
		ImageDigest:     proto.String(testImageDigest),
	})
	must(t, err)

	// Reporting exit 0 WITHOUT test-report.json must be rejected InvalidArgument!
	zero := int32(0)
	tr := false
	_, err = contW.client.ReportResult(rpcContext(), &pb.ReportResultRequest{
		Attempt: offer.Attempt,
		Result: &pb.Result{
			Outcome:  pb.ResultOutcome_RESULT_OUTCOME_EXITED,
			ExitCode: &zero,
			Stdout:   &pb.CapturedOutput{Data: []byte("{}"), Truncated: &tr},
			Stderr:   &pb.CapturedOutput{Data: []byte{}, Truncated: &tr},
		},
	})
	equal(t, status.Code(err), codes.InvalidArgument)

	// Upload failing test-report.json and commit with exit code 1 -> artifacts committed & readable!
	reportBytes := []byte(`{"schema_version":1,"classification":"ASSERTION_FAILURE","summary":{"tests_failed":1},"failures":[]}`)
	sumBytes := sha256.Sum256(reportBytes)
	repSHA := hex.EncodeToString(sumBytes[:])
	beg, err := contW.client.BeginArtifactUpload(rpcContext(), &pb.BeginArtifactUploadRequest{
		Attempt:   offer.Attempt,
		Name:      "test-report.json",
		MediaType: "application/json",
		Size:      uint64(len(reportBytes)),
		Sha256:    repSHA,
	})
	must(t, err)
	_, err = contW.client.WriteArtifactChunk(rpcContext(), &pb.WriteArtifactChunkRequest{
		Attempt:  offer.Attempt,
		UploadId: beg.UploadId,
		Offset:   0,
		Data:     reportBytes,
	})
	must(t, err)
	committed, err := contW.client.CommitArtifact(rpcContext(), &pb.CommitArtifactRequest{
		Attempt:  offer.Attempt,
		UploadId: beg.UploadId,
		Sha256:   repSHA,
		Size:     uint64(len(reportBytes)),
	})
	must(t, err)

	one := int32(1)
	repResp, err := contW.client.ReportResult(rpcContext(), &pb.ReportResultRequest{
		Attempt: offer.Attempt,
		Result: &pb.Result{
			Outcome:   pb.ResultOutcome_RESULT_OUTCOME_EXITED,
			ExitCode:  &one,
			Stdout:    &pb.CapturedOutput{Data: []byte(`{"classification":"ASSERTION_FAILURE"}`), Truncated: &tr},
			Stderr:    &pb.CapturedOutput{Data: []byte{}, Truncated: &tr},
			Artifacts: []*pb.ArtifactRef{committed.Artifact},
		},
	})
	must(t, err)
	equal(t, repResp.JobState, pb.JobState_JOB_STATE_FAILED)

	// Inspect failed job -> records profile_revision, image_digest, and readable test-report.json!
	failView, err := ac.GetJob(ctx, subFail.JobID)
	must(t, err)
	equal(t, failView.LatestAttempt.ProfileRevision, testProfileRev)
	equal(t, failView.LatestAttempt.ImageDigest, testImageDigest)
	parsed, artInfo, err := ac.FetchTestReport(ctx, subFail.JobID, "")
	must(t, err)
	if parsed.Classification != "ASSERTION_FAILURE" || artInfo.SHA256 != repSHA {
		t.Fatalf("unexpected fetched failing test report: %+v %+v", parsed, artInfo)
	}
}

func TestContainerUpgradeFromSchema4(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	ac := h.agentClient(token)
	cpuID := h.submit("v4-cpu", sum)
	snap := uploadSmallSnapshot(t, ac, "v4-snap")
	invSub, err := ac.SubmitJob(ctx, "v4-inv", scheduler.Spec{
		Command:      "inventory",
		Arguments:    []string{},
		Workspace:    "demo",
		Requirements: scheduler.Requirements{CPU: 1, Memory: 64, OS: "ANY", Arch: "ANY"},
		Timeout:      60,
		Retry:        scheduler.Retry{Max: 1},
		Snapshot:     &scheduler.SnapshotRef{SnapshotID: snap.SnapshotID, ManifestDigest: snap.ManifestDigest},
	})
	must(t, err)
	beforeCPU := h.job(cpuID)
	beforeInv := h.job(invSub.JobID)
	delete(beforeCPU, "trace_id")
	delete(beforeInv, "trace_id")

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
		ALTER TABLE attempts DROP COLUMN profile_revision, DROP COLUMN image_digest;
		DROP TABLE IF EXISTS service_controls, service_health_events, service_instances, services;
		DROP SEQUENCE IF EXISTS service_instance_ids, service_ids;
		DELETE FROM fabric_schema WHERE version >= 5;
	`)
	h.start()
	equal(t, h.count("SELECT max(version) FROM fabric_schema"), 9)
	equal(t, h.job(cpuID), beforeCPU)
	equal(t, h.job(invSub.JobID), beforeInv)

	// Confirm new container profile jobs work cleanly after upgrade from schema 4.
	ac = h.agentClient(token)
	sub, err := ac.SubmitJob(ctx, "v5-gotest", goTestSpec(snap, testProfileRev, "AMD64", 1, 512, 60))
	must(t, err)
	code, out, _ := h.request("GET", "/v1/jobs/"+sub.JobID, token, "", "")
	equal(t, code, 200)
	equal(t, out["state"], "QUEUED")
}
