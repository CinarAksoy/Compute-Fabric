package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/CinarAksoy/Compute-Fabric/internal/artifact"
	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/store"
	"github.com/CinarAksoy/Compute-Fabric/internal/workspace"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func (h *harness) agentClient(tok string) *client.AgentClient {
	h.t.Helper()
	hc, err := client.NewHTTP("https://"+h.httpAddr, filepath.Join(h.dir, "ca.pem"))
	must(h.t, err)
	return client.NewAgentClient(hc, tok)
}

func (w *testWorker) heartbeatWorkspace(t *testing.T, avail pb.Availability) *pb.HeartbeatResponse {
	t.Helper()
	resp, err := w.client.Heartbeat(rpcContext(), &pb.HeartbeatRequest{
		Capabilities: &pb.Capabilities{
			Os: 1, Architecture: 1, LogicalCpuCores: 4, MemoryMib: 4096,
			SupportedCommands: []*pb.CommandWorkspace{
				{CommandId: "sum", WorkspaceId: "demo"},
				{CommandId: "inventory", WorkspaceId: "demo"},
			},
			Workspace: &pb.WorkspaceCapabilities{
				Version:          1,
				MaxSnapshotBytes: scheduler.DefaultMaxSnapshotBytes,
				MaxArtifactBytes: scheduler.DefaultMaxArtifactBytes,
			},
		},
		Availability: avail,
	})
	must(t, err)
	return resp
}

func (w *testWorker) claimWorkspace(t *testing.T) *pb.ClaimWorkResponse {
	t.Helper()
	r, err := w.client.ClaimWork(rpcContext(), &pb.ClaimWorkRequest{WorkspaceVersion: 1})
	must(t, err)
	return r
}

func makeFixtureDir(t *testing.T, files map[string][]byte) string {
	t.Helper()
	dir := t.TempDir()
	for rel, content := range files {
		p := filepath.Join(dir, filepath.FromSlash(rel))
		must(t, os.MkdirAll(filepath.Dir(p), 0700))
		must(t, os.WriteFile(p, content, 0600))
	}
	return dir
}

func TestWorkspaceScopeAndNamespaceIsolation(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	fixture := makeFixtureDir(t, map[string][]byte{
		"main.go": []byte("package main\nfunc main() {}\n"),
		"empty":   {},
	})

	aClient := h.agentClient(token)
	prep, err := aClient.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: fixture})
	must(t, err)

	// Missing workspaces:write scope must return 403 FORBIDDEN with request_id.
	noWrite := h.agentClient("no-control")
	_, err = noWrite.BeginOrResumeUpload(ctx, "scope-test-1", prep)
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) || apiErr.Status != 403 || apiErr.Code != "FORBIDDEN" || apiErr.RequestID == "" {
		t.Fatalf("expected 403 FORBIDDEN with request_id, got %v", err)
	}

	// Subject A uploads and commits snapshot.
	sessA, err := aClient.BeginOrResumeUpload(ctx, "iso-a-1", prep)
	must(t, err)
	equal(t, len(sessA.MissingBlobs), 2)
	_, err = aClient.UploadSnapshotBlobs(ctx, sessA, prep, client.UploadOptions{})
	must(t, err)
	snapA, err := aClient.CommitSnapshot(ctx, sessA.SessionID, prep.ManifestDigest)
	must(t, err)

	// ws-write-only cannot GET /v1/snapshots/{id} (needs workspaces:read -> 403).
	wsWrite := h.agentClient("ws-write-only")
	_, err = wsWrite.GetSnapshot(ctx, snapA.SnapshotID)
	if !errors.As(err, &apiErr) || apiErr.Status != 403 {
		t.Fatalf("expected 403 for ws-write-only reading snapshot, got %v", err)
	}
	// ws-read-only CAN read snapshot metadata, CANNOT submit job or read artifacts.
	wsRead := h.agentClient("ws-read-only")
	gotSnap, err := wsRead.GetSnapshot(ctx, snapA.SnapshotID)
	must(t, err)
	equal(t, gotSnap.ManifestDigest, prep.ManifestDigest)

	// Foreign subject B (same owner, different subject) MUST NOT infer Subject A's blobs through deduplication!
	foreignClient := h.agentClient("foreign")
	sessB, err := foreignClient.BeginOrResumeUpload(ctx, "iso-b-1", prep)
	must(t, err)
	equal(t, sessB.ReusedBlobCount, 0)
	equal(t, sessB.ReusedBytes, int64(0))
	equal(t, len(sessB.MissingBlobs), 2)

	// Foreign subject cannot inspect Subject A's session or snapshot, nor attach Subject A's snapshot to a job.
	_, err = foreignClient.GetUploadSession(ctx, sessA.SessionID)
	if !errors.As(err, &apiErr) || apiErr.Status != 404 {
		t.Fatalf("expected 404 for foreign session read, got %v", err)
	}
	_, err = foreignClient.GetSnapshot(ctx, snapA.SnapshotID)
	if !errors.As(err, &apiErr) || apiErr.Status != 404 {
		t.Fatalf("expected 404 for foreign snapshot read, got %v", err)
	}
	_, err = foreignClient.SubmitJob(ctx, "foreign-attach", scheduler.Spec{
		Command:      "inventory",
		Arguments:    []string{},
		Workspace:    "demo",
		Requirements: scheduler.Requirements{CPU: 1, Memory: 64, OS: "ANY", Arch: "ANY"},
		Timeout:      60,
		Retry:        scheduler.Retry{Max: 1},
		Snapshot:     &scheduler.SnapshotRef{SnapshotID: snapA.SnapshotID, ManifestDigest: snapA.ManifestDigest},
	})
	if !errors.As(err, &apiErr) || apiErr.Status != 404 {
		t.Fatalf("expected 404 when foreign subject attaches snapshot, got %v", err)
	}
}

func TestWorkspaceTransferFaultsQuotaAndCompetingCommits(t *testing.T) {
	h := newHarness(t)
	h.stop()
	// Restart with a tight subject quota (100 bytes) to exercise quota reservation and recovery!
	h.env = append(h.env, "FABRIC_SUBJECT_QUOTA_BYTES=100", "FABRIC_STORAGE_BUDGET_BYTES=200")
	h.start()

	ctx := context.Background()
	ac := h.agentClient(token)

	// Exceeding quota fails before accepting bytes (HTTP 507 QUOTA_EXCEEDED).
	bigDir := makeFixtureDir(t, map[string][]byte{"big.bin": bytes.Repeat([]byte("A"), 120)})
	bigPrep, err := ac.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: bigDir})
	must(t, err)
	_, err = ac.BeginOrResumeUpload(ctx, "quota-big", bigPrep)
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) || apiErr.Status != 507 || apiErr.Code != "QUOTA_EXCEEDED" {
		t.Fatalf("expected 507 QUOTA_EXCEEDED, got %v", err)
	}

	// Open a 70-byte upload session; second 60-byte session must fail quota until first is cancelled!
	dir1 := makeFixtureDir(t, map[string][]byte{"f1.txt": bytes.Repeat([]byte("x"), 70)})
	prep1, err := ac.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: dir1})
	must(t, err)
	sess1, err := ac.BeginOrResumeUpload(ctx, "quota-1", prep1)
	must(t, err)

	dir2 := makeFixtureDir(t, map[string][]byte{"f2.txt": bytes.Repeat([]byte("y"), 60)})
	prep2, err := ac.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: dir2})
	must(t, err)
	_, err = ac.BeginOrResumeUpload(ctx, "quota-2", prep2)
	if !errors.As(err, &apiErr) || apiErr.Status != 507 {
		t.Fatalf("expected 507 when quota reserved by sess1, got %v", err)
	}

	// Cancelling sess1 releases reserved quota independently of any jobs.
	must(t, ac.CancelUploadSession(ctx, sess1.SessionID))
	sess2, err := ac.BeginOrResumeUpload(ctx, "quota-2", prep2)
	must(t, err)

	// Exercise offset gap (409), conflicting overlap (409), corrupt final digest (422), and incomplete commit (409).
	blob := sess2.MissingBlobs[0]
	// Gap rejected.
	_, err = ac.UploadBlobChunk(ctx, sess2.SessionID, blob.SHA256, 10, []byte("yyyyy"))
	if !errors.As(err, &apiErr) || apiErr.Status != 409 || apiErr.Code != "OFFSET_CONFLICT" {
		t.Fatalf("expected 409 OFFSET_CONFLICT on gap, got %v", err)
	}
	// Incomplete commit must fail.
	_, err = ac.CommitSnapshot(ctx, sess2.SessionID, prep2.ManifestDigest)
	if !errors.As(err, &apiErr) || apiErr.Status != 409 {
		t.Fatalf("expected 409 committing incomplete session, got %v", err)
	}
	// Write first 30 bytes.
	ack, err := ac.UploadBlobChunk(ctx, sess2.SessionID, blob.SHA256, 0, bytes.Repeat([]byte("y"), 30))
	must(t, err)
	equal(t, ack.ConfirmedOffset, int64(30))
	// Conflicting overlap rejected.
	_, err = ac.UploadBlobChunk(ctx, sess2.SessionID, blob.SHA256, 10, bytes.Repeat([]byte("z"), 10))
	if !errors.As(err, &apiErr) || apiErr.Status != 409 || apiErr.Code != "OFFSET_CONFLICT" {
		t.Fatalf("expected 409 OFFSET_CONFLICT on conflicting overlap, got %v", err)
	}
	// Identical overlap succeeds idempotently.
	ack, err = ac.UploadBlobChunk(ctx, sess2.SessionID, blob.SHA256, 10, bytes.Repeat([]byte("y"), 20))
	must(t, err)
	equal(t, ack.ConfirmedOffset, int64(30))
	// Corrupt final tail fails with 422 INTEGRITY_ERROR and resets offset to 0!
	_, err = ac.UploadBlobChunk(ctx, sess2.SessionID, blob.SHA256, 30, bytes.Repeat([]byte("z"), 30))
	if !errors.As(err, &apiErr) || apiErr.Status != 422 || apiErr.Code != "INTEGRITY_ERROR" {
		t.Fatalf("expected 422 INTEGRITY_ERROR on corrupt digest, got %v", err)
	}
	// Upload clean 60 bytes from offset 0.
	ack, err = ac.UploadBlobChunk(ctx, sess2.SessionID, blob.SHA256, 0, bytes.Repeat([]byte("y"), 60))
	must(t, err)
	equal(t, ack.Complete, true)

	// Commit twice (lost ack replay) and conflicting digest commit.
	c1, err := ac.CommitSnapshot(ctx, sess2.SessionID, prep2.ManifestDigest)
	must(t, err)
	equal(t, c1.Replayed, false)
	c2, err := ac.CommitSnapshot(ctx, sess2.SessionID, prep2.ManifestDigest)
	must(t, err)
	equal(t, c2.Replayed, true)
	equal(t, c2.SnapshotID, c1.SnapshotID)
	_, err = ac.CommitSnapshot(ctx, sess2.SessionID, "0000000000000000000000000000000000000000000000000000000000000000")
	if !errors.As(err, &apiErr) || apiErr.Status != 409 {
		t.Fatalf("expected 409 on conflicting commit digest, got %v", err)
	}
}

func TestWorkspaceFencingStagingBoundsAndWorkerAccess(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	ac := h.agentClient(token)

	fixture := makeFixtureDir(t, map[string][]byte{"hello.go": []byte("package hello\n")})
	prep, err := ac.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: fixture})
	must(t, err)
	sess, err := ac.BeginOrResumeUpload(ctx, "fence-u1", prep)
	must(t, err)
	_, err = ac.UploadSnapshotBlobs(ctx, sess, prep, client.UploadOptions{})
	must(t, err)
	snap, err := ac.CommitSnapshot(ctx, sess.SessionID, prep.ManifestDigest)
	must(t, err)

	// Submit inventory job with retry_on_failure=true so we can verify historical attempt artifact selection!
	sub, err := ac.SubmitJob(ctx, "fence-job-1", scheduler.Spec{
		Command:      "inventory",
		Arguments:    []string{},
		Workspace:    "demo",
		Requirements: scheduler.Requirements{CPU: 1, Memory: 64, OS: "ANY", Arch: "ANY"},
		Timeout:      60,
		Retry:        scheduler.Retry{Max: 2, Failure: true},
		Snapshot:     &scheduler.SnapshotRef{SnapshotID: snap.SnapshotID, ManifestDigest: snap.ManifestDigest},
	})
	must(t, err)

	// Legacy worker (workspace_version=0) MUST NOT claim inventory job.
	legacy := h.enroll("owner")
	legacy.heartbeat(t)
	equal(t, legacy.claim(t).GetNoWork().GetReason(), pb.NoWorkReason_NO_WORK_REASON_NO_ELIGIBLE_JOB)

	// Workspace worker claims A1.
	w1 := h.enroll("owner")
	w1.heartbeatWorkspace(t, pb.Availability_AVAILABILITY_READY)
	o1 := w1.claimWorkspace(t).GetOffer()
	if o1 == nil || o1.Job.GetSnapshot().GetSnapshotId() != snap.SnapshotID {
		t.Fatalf("expected inventory offer, got %+v", o1)
	}

	// Reading manifest BEFORE AcceptAttempt must fail (must accept lease first!).
	_, err = w1.client.GetSnapshotManifest(rpcContext(), &pb.GetSnapshotManifestRequest{
		Attempt: o1.Attempt, SnapshotId: snap.SnapshotID, Offset: 0, Limit: 10,
	})
	equal(t, status.Code(err), codes.FailedPrecondition)

	// AcceptAttempt without snapshot_id must fail!
	_, err = w1.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{Attempt: o1.Attempt})
	equal(t, status.Code(err), codes.FailedPrecondition)

	// Valid accept.
	_, err = w1.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{Attempt: o1.Attempt, SnapshotId: proto.String(snap.SnapshotID)})
	must(t, err)

	// Another worker (w2) cannot read w1's attempt snapshot.
	w2 := h.enroll("owner")
	w2.heartbeatWorkspace(t, pb.Availability_AVAILABILITY_READY)
	_, err = w2.client.GetSnapshotManifest(rpcContext(), &pb.GetSnapshotManifestRequest{
		Attempt: o1.Attempt, SnapshotId: snap.SnapshotID, Offset: 0, Limit: 10,
	})
	equal(t, status.Code(err), codes.PermissionDenied)

	// Reporting EXITED 0 for inventory WITHOUT required inventory.json artifact MUST FAIL!
	_, err = w1.client.ReportResult(rpcContext(), result(o1.Attempt, 0, "{}"))
	equal(t, status.Code(err), codes.InvalidArgument)

	// Upload a diagnostic artifact on A1 and report nonzero exit (failed task with preserved failure report).
	diag := []byte("diagnostic failure report from A1")
	diagSum := sha256.Sum256(diag)
	diagSHA := hex.EncodeToString(diagSum[:])
	bu, err := w1.client.BeginArtifactUpload(rpcContext(), &pb.BeginArtifactUploadRequest{
		Attempt: o1.Attempt, Name: "diagnostic.txt", MediaType: "text/plain", Size: uint64(len(diag)), Sha256: diagSHA,
	})
	must(t, err)
	_, err = w1.client.WriteArtifactChunk(rpcContext(), &pb.WriteArtifactChunkRequest{
		Attempt: o1.Attempt, UploadId: bu.UploadId, Offset: 0, Data: diag,
	})
	must(t, err)
	ca, err := w1.client.CommitArtifact(rpcContext(), &pb.CommitArtifactRequest{
		Attempt: o1.Attempt, UploadId: bu.UploadId, Sha256: diagSHA, Size: uint64(len(diag)),
	})
	must(t, err)

	failRes := result(o1.Attempt, 1, "")
	failRes.Result.Artifacts = []*pb.ArtifactRef{ca.Artifact}
	ack1, err := w1.client.ReportResult(rpcContext(), failRes)
	must(t, err)
	equal(t, ack1.JobState, pb.JobState_JOB_STATE_QUEUED)

	// Attempt A2 succeeds with inventory.json.
	o2 := w1.claimWorkspace(t).GetOffer()
	_, err = w1.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{Attempt: o2.Attempt, SnapshotId: proto.String(snap.SnapshotID)})
	must(t, err)

	// Stale attempt A1 cannot publish artifacts!
	_, err = w1.client.BeginArtifactUpload(rpcContext(), &pb.BeginArtifactUploadRequest{
		Attempt: o1.Attempt, Name: "stale.txt", MediaType: "text/plain", Size: 3, Sha256: diagSHA,
	})
	equal(t, status.Code(err), codes.FailedPrecondition)

	invBytes := []byte(`{"version":1,"ok":true}`)
	invSum := sha256.Sum256(invBytes)
	invSHA := hex.EncodeToString(invSum[:])
	bu2, err := w1.client.BeginArtifactUpload(rpcContext(), &pb.BeginArtifactUploadRequest{
		Attempt: o2.Attempt, Name: "inventory.json", MediaType: "application/json", Size: uint64(len(invBytes)), Sha256: invSHA,
	})
	must(t, err)
	_, err = w1.client.WriteArtifactChunk(rpcContext(), &pb.WriteArtifactChunkRequest{
		Attempt: o2.Attempt, UploadId: bu2.UploadId, Offset: 0, Data: invBytes,
	})
	must(t, err)
	ca2, err := w1.client.CommitArtifact(rpcContext(), &pb.CommitArtifactRequest{
		Attempt: o2.Attempt, UploadId: bu2.UploadId, Sha256: invSHA, Size: uint64(len(invBytes)),
	})
	must(t, err)
	okRes := result(o2.Attempt, 0, `{"file_count":1}`)
	okRes.Result.Artifacts = []*pb.ArtifactRef{ca2.Artifact}
	ack2, err := w1.client.ReportResult(rpcContext(), okRes)
	must(t, err)
	equal(t, ack2.JobState, pb.JobState_JOB_STATE_SUCCEEDED)

	// Default ListArtifacts shows latest attempt (A2); historical attempt A1 requires explicit attempt_id!
	latestList, err := ac.ListArtifacts(ctx, sub.JobID, client.ListArtifactsOptions{})
	must(t, err)
	equal(t, latestList.AttemptID, o2.Attempt.AttemptId)
	equal(t, len(latestList.Artifacts), 1)
	equal(t, latestList.Artifacts[0].Name, "inventory.json")

	histList, err := ac.ListArtifacts(ctx, sub.JobID, client.ListArtifactsOptions{AttemptID: o1.Attempt.AttemptId})
	must(t, err)
	equal(t, histList.AttemptID, o1.Attempt.AttemptId)
	equal(t, len(histList.Artifacts), 1)
	equal(t, histList.Artifacts[0].Name, "diagnostic.txt")

	// Bound repeated staging failures (max 3 declines -> job closes FAILED with failure_detail).
	sub2, err := ac.SubmitJob(ctx, "staging-bound-1", scheduler.Spec{
		Command:      "inventory",
		Arguments:    []string{},
		Workspace:    "demo",
		Requirements: scheduler.Requirements{CPU: 1, Memory: 64, OS: "ANY", Arch: "ANY"},
		Timeout:      60,
		Retry:        scheduler.Retry{Max: 1},
		Snapshot:     &scheduler.SnapshotRef{SnapshotID: snap.SnapshotID, ManifestDigest: snap.ManifestDigest},
	})
	must(t, err)
	for i := 1; i <= 3; i++ {
		off := w1.claimWorkspace(t).GetOffer()
		_, err = w1.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{Attempt: off.Attempt, SnapshotId: proto.String(snap.SnapshotID)})
		must(t, err)
		rej, err := w1.client.RejectAttempt(rpcContext(), &pb.RejectAttemptRequest{
			Attempt:                off.Attempt,
			ConfirmedNeverLaunched: proto.Bool(true),
			Reason:                 pb.DeclineReason_DECLINE_REASON_STAGING_FAILED,
			Detail:                 proto.String(fmt.Sprintf("disk error %d", i)),
		})
		must(t, err)
		if i < 3 {
			equal(t, rej.JobState, pb.JobState_JOB_STATE_QUEUED)
		} else {
			equal(t, rej.JobState, pb.JobState_JOB_STATE_FAILED)
		}
	}
	jobDetail, err := ac.GetJob(ctx, sub2.JobID)
	must(t, err)
	equal(t, jobDetail.State, "FAILED")
	equal(t, jobDetail.FailureDetail, "disk error 3")
}

func TestWorkspaceRetentionActiveReadPinAndRestore(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	ac := h.agentClient(token)

	// Upload two snapshots: snapLive (referenced by active queued job) and snapUnused (unreferenced).
	dirLive := makeFixtureDir(t, map[string][]byte{"live.go": []byte("package live\n")})
	prepLive, err := ac.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: dirLive})
	must(t, err)
	sLive, err := ac.BeginOrResumeUpload(ctx, "ret-live", prepLive)
	must(t, err)
	_, err = ac.UploadSnapshotBlobs(ctx, sLive, prepLive, client.UploadOptions{})
	must(t, err)
	snapLive, err := ac.CommitSnapshot(ctx, sLive.SessionID, prepLive.ManifestDigest)
	must(t, err)

	dirUnused := makeFixtureDir(t, map[string][]byte{"unused.go": []byte("package unused\n")})
	prepUnused, err := ac.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: dirUnused})
	must(t, err)
	sUnused, err := ac.BeginOrResumeUpload(ctx, "ret-unused", prepUnused)
	must(t, err)
	_, err = ac.UploadSnapshotBlobs(ctx, sUnused, prepUnused, client.UploadOptions{})
	must(t, err)
	snapUnused, err := ac.CommitSnapshot(ctx, sUnused.SessionID, prepUnused.ManifestDigest)
	must(t, err)

	// Open an abandoned upload session.
	dirAband := makeFixtureDir(t, map[string][]byte{"aband.txt": []byte("abandoned bytes")})
	prepAband, err := ac.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: dirAband})
	must(t, err)
	sAband, err := ac.BeginOrResumeUpload(ctx, "ret-aband", prepAband)
	must(t, err)
	_, err = ac.UploadBlobChunk(ctx, sAband.SessionID, sAband.MissingBlobs[0].SHA256, 0, []byte("aband"))
	must(t, err)

	// Attach snapLive to a QUEUED job so cleanup MUST protect it even when its expires_at is past!
	_, err = ac.SubmitJob(ctx, "ret-job-live", scheduler.Spec{
		Command:      "inventory",
		Arguments:    []string{},
		Workspace:    "demo",
		Requirements: scheduler.Requirements{CPU: 1, Memory: 64, OS: "ANY", Arch: "ANY"},
		Timeout:      60,
		Retry:        scheduler.Retry{Max: 1},
		Snapshot:     &scheduler.SnapshotRef{SnapshotID: snapLive.SnapshotID, ManifestDigest: snapLive.ManifestDigest},
	})
	must(t, err)

	// Expire all sessions and snapshots in DB and plant an orphan file on disk.
	h.exec("UPDATE upload_sessions SET expires_at = now() - interval '1 hour' WHERE state='OPEN'")
	h.exec("UPDATE snapshots SET expires_at = now() - interval '1 hour'")
	orphanKey, _ := artifact.NewKey()
	orphanDir := filepath.Join(h.artifactDir, "blobs", orphanKey[:2])
	must(t, os.MkdirAll(orphanDir, 0700))
	orphanPath := filepath.Join(orphanDir, orphanKey)
	must(t, os.WriteFile(orphanPath, []byte("orphan"), 0600))

	// Restart Controller to run startup cleanup + disk reconciliation!
	h.restart()

	// Abandoned session expired, unused snapshot deleted, orphan disk file removed, LIVE snapshot & blob preserved!
	equal(t, h.count("SELECT count(*) FROM snapshots WHERE id="+snapLive.SnapshotID[1:]), 1)
	equal(t, h.count("SELECT count(*) FROM snapshots WHERE id="+snapUnused.SnapshotID[1:]), 0)
	equal(t, h.count("SELECT count(*) FROM blobs"), 1)
	if _, err := os.Stat(orphanPath); !os.IsNotExist(err) {
		t.Fatalf("orphan blob was not reconciled on startup: %v", err)
	}

	// Verify active read pin prevents deletion of an expired blob while pinned!
	st, err := store.Open(ctx, h.dsn)
	must(t, err)
	defer st.Close()
	vol, err := artifact.OpenVolume(h.artifactDir)
	must(t, err)
	st.ConfigureStorage(store.StorageConfig{Volume: vol})
	var liveKey string
	must(t, h.db.QueryRow(ctx, "SELECT storage_key FROM blobs LIMIT 1").Scan(&liveKey))
	unpin := vol.Pin(liveKey)
	// Mark job terminal so snapshot becomes eligible for deletion, run cleanup while pinned:
	h.exec("UPDATE jobs SET state='FAILED'")
	stats, err := st.CleanupStorage(ctx, false)
	must(t, err)
	equal(t, stats.DeletedSnapshots, 1)
	equal(t, stats.SkippedPinnedBlobs, 1)
	equal(t, h.count("SELECT count(*) FROM blobs"), 1)
	unpin()

	// Restore & integrity verification into an isolated copy of the volume!
	isolatedVolDir := t.TempDir()
	copyTree(t, h.artifactDir, isolatedVolDir)
	cmd := exec.Command(binary, "verify-storage")
	cmd.Env = append(append([]string{}, h.env...), "FABRIC_ARTIFACT_DIR="+isolatedVolDir)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("verify-storage failed on intact restored volume: %v: %s", err, out)
	}
	var verifyOut map[string]int
	must(t, json.Unmarshal(out, &verifyOut))
	equal(t, verifyOut["blobs_verified"], 1)

	// Corrupting one byte in the restored volume must fail verify-storage!
	corruptBlob := filepath.Join(isolatedVolDir, "blobs", liveKey[:2], liveKey)
	must(t, os.WriteFile(corruptBlob, []byte("corrupted!!!"), 0600))
	cmd2 := exec.Command(binary, "verify-storage")
	cmd2.Env = append(append([]string{}, h.env...), "FABRIC_ARTIFACT_DIR="+isolatedVolDir)
	if out2, err := cmd2.CombinedOutput(); err == nil {
		t.Fatalf("verify-storage unexpectedly passed on corrupt volume: %s", out2)
	}
}

func TestWorkspaceUpgradeFromSchema3(t *testing.T) {
	h := newHarness(t)
	cpuID := h.submit("v3-cpu", sum)
	batchID := h.submit("v3-batch", batchSubmission)
	w := h.enroll("owner")
	w.heartbeat(t)
	a := w.claim(t).GetOffer().Attempt
	w.accept(t, a)
	w.report(t, result(a, 0, "5050"))
	beforeCPU := h.job(cpuID)
	beforeBatch := h.job(batchID)
	delete(beforeCPU, "trace_id")
	delete(beforeBatch, "trace_id")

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
		ALTER TABLE job_controls DROP CONSTRAINT job_controls_operation_check;
		ALTER TABLE job_controls ADD CONSTRAINT job_controls_operation_check CHECK (operation IN ('PAUSE','RESUME'));
		ALTER TABLE jobs DROP CONSTRAINT jobs_state_check;
		ALTER TABLE jobs ADD CONSTRAINT jobs_state_check CHECK (state IN ('QUEUED','LEASED','RUNNING','CHECKPOINTING','PAUSED','SUCCEEDED','FAILED','LOST'));
		ALTER TABLE attempts DROP CONSTRAINT attempts_state_check;
		ALTER TABLE attempts ADD CONSTRAINT attempts_state_check CHECK (state IN ('OFFERED','RUNNING','CHECKPOINTING','CHECKPOINTED','DECLINED','EXPIRED','SUCCEEDED','FAILED','LOST'));
		ALTER TABLE attempts DROP COLUMN profile_revision, DROP COLUMN image_digest;
		ALTER TABLE jobs DROP COLUMN snapshot_id, DROP COLUMN staging_failures, DROP COLUMN failure_detail;
		DROP TABLE audit_events, artifact_uploads, artifacts, upload_session_blobs, upload_sessions, snapshot_blobs, snapshots, blobs;
		DROP SEQUENCE artifact_upload_ids, artifact_ids, snapshot_ids, upload_session_ids;
		DROP TABLE IF EXISTS service_controls, service_health_events, service_instances, services;
		DROP SEQUENCE IF EXISTS service_instance_ids, service_ids;
		DELETE FROM fabric_schema WHERE version >= 4;
	`)
	h.start()
	equal(t, h.count("SELECT max(version) FROM fabric_schema"), 9)
	equal(t, h.job(cpuID), beforeCPU)
	equal(t, h.job(batchID), beforeBatch)
	code, out, _ := h.request(http.MethodPost, "/v1/jobs", token, "v3-cpu", sum)
	equal(t, code, 200)
	equal(t, out["job_id"], cpuID)
	code, out, _ = h.request(http.MethodPost, "/v1/jobs", token, "v3-batch", batchSubmission)
	equal(t, code, 200)
	equal(t, out["job_id"], batchID)
}

func copyTree(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.Walk(src, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, 0700)
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.OpenFile(target, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		defer out.Close()
		_, err = io.Copy(out, in)
		return err
	})
	must(t, err)
}
