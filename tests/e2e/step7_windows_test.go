//go:build windows

package e2e

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/workspace"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

type inventoryReport struct {
	Version                int                   `json:"version"`
	SnapshotID             string                `json:"snapshot_id"`
	ManifestDigest         string                `json:"manifest_digest"`
	ComputedManifestDigest string                `json:"computed_manifest_digest"`
	FileCount              int                   `json:"file_count"`
	TotalBytes             int64                 `json:"total_bytes"`
	Files                  []workspace.FileEntry `json:"files"`
}

func makeStep7Fixture(t *testing.T) (dir string, canaryToken string) {
	t.Helper()
	dir = t.TempDir()
	canaryToken = "CANARY_SECRET_NEVER_UPLOAD_9f8e7d6c"
	write := func(rel string, data []byte) {
		p := filepath.Join(dir, filepath.FromSlash(rel))
		must(t, os.MkdirAll(filepath.Dir(p), 0700))
		must(t, os.WriteFile(p, data, 0600))
	}
	write("go.mod", []byte("module example.com/step7fixture\n\ngo 1.27\n"))
	write("main.go", []byte("package main\n\nimport \"fmt\"\n\nfunc main() {\n\tfmt.Println(\"modified uncommitted edit v1\")\n}\n"))
	write("empty.txt", []byte{})
	// Multi-KB deterministic binary file so chunked upload/download resume is meaningful.
	bin := make([]byte, 12000)
	for i := range bin {
		bin[i] = byte((i*31 + 17) & 0xff)
	}
	write("assets/sample.bin", bin)
	// Planted secrets and git metadata that MUST be excluded.
	write(".env", []byte("API_SECRET="+canaryToken+"\n"))
	write("canary.secret", []byte(canaryToken))
	write("secrets/token.txt", []byte(canaryToken))
	write(".git/HEAD", []byte("0123456789abcdef0123456789abcdef01234567\n"))
	return dir, canaryToken
}

func inventorySpec(snapID, digest string) scheduler.Spec {
	return scheduler.Spec{
		Command:      "inventory",
		Arguments:    []string{},
		Workspace:    "demo",
		Requirements: scheduler.Requirements{CPU: 1, Memory: 64, OS: "ANY", Arch: "ANY"},
		Timeout:      60,
		Retry:        scheduler.Retry{Max: 1},
		Snapshot:     &scheduler.SnapshotRef{SnapshotID: snapID, ManifestDigest: digest},
	}
}

func (h *harness) agent(tok string) *client.AgentClient {
	h.t.Helper()
	return client.NewAgentClient(h.http, tok)
}

func (h *harness) enableInventory() string {
	h.t.Helper()
	invExe := buildBin(h.t, h.dir, "inventory", "./cmd/inventory")
	h.workerEnv = append(h.workerEnv, "FABRIC_INVENTORY_EXECUTABLE="+invExe)
	return invExe
}

func waitAgentJob(t *testing.T, ac *client.AgentClient, jobID, wantState string) *client.JobDetail {
	t.Helper()
	var detail *client.JobDetail
	poll(t, 40*time.Second, jobID+" "+wantState, func() bool {
		d, err := ac.GetJob(context.Background(), jobID)
		if err != nil {
			return false
		}
		detail = d
		return d.State == wantState
	})
	return detail
}

// TestSnapshotRoundTrip proves the first milestone and Step 7.7 SnapshotRoundTrip:
// Go fixture with modified source, empty file, binary file, and excluded canary;
// entire exchange driven via typed Go AgentClient; Worker goes offline and
// Controller restarts before verified artifact retrieval; canary never leaves client.
func TestSnapshotRoundTrip(t *testing.T) {
	h := newHarness(t)
	h.enableInventory()
	devID := h.enroll(false)
	h.startWorker()
	h.ready(devID)

	fixtureDir, canary := makeStep7Fixture(t)
	ctx := context.Background()
	ac := h.agent(callerToken)

	prep, err := ac.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: fixtureDir})
	must(t, err)
	require(t, len(prep.Manifest.Files) == 4, fmt.Sprintf("expected 4 files, got %d", len(prep.Manifest.Files)))
	require(t, len(prep.Excluded) >= 4, fmt.Sprintf("expected excluded omissions, got %+v", prep.Excluded))

	sess, err := ac.BeginOrResumeUpload(ctx, "roundtrip-u1", prep)
	must(t, err)
	upStats, err := ac.UploadSnapshotBlobs(ctx, sess, prep, client.UploadOptions{})
	must(t, err)
	require(t, upStats.BytesTransmitted == prep.TotalBytes, fmt.Sprintf("transmitted %d != total %d", upStats.BytesTransmitted, prep.TotalBytes))

	snap, err := ac.CommitSnapshot(ctx, sess.SessionID, prep.ManifestDigest)
	must(t, err)

	// Verify canary bytes never arrived anywhere in the Controller's artifact volume!
	must(t, filepath.Walk(h.artifactDir, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return err
		}
		raw, rerr := os.ReadFile(path)
		if rerr == nil && bytes.Contains(raw, []byte(canary)) {
			t.Fatalf("canary secret leaked into Controller volume file %s", path)
		}
		return nil
	}))

	sub, err := ac.SubmitJob(ctx, "roundtrip-j1", inventorySpec(snap.SnapshotID, snap.ManifestDigest))
	must(t, err)
	detail := waitAgentJob(t, ac, sub.JobID, "SUCCEEDED")
	require(t, detail.LatestAttempt != nil && detail.LatestAttempt.Result != nil, "missing attempt result")
	require(t, len(detail.LatestAttempt.Result.Artifacts) == 1, "expected 1 artifact in job result")

	// Shut down Worker AND restart Controller before fetching verified report!
	h.stopWorker()
	h.stopController()
	h.startController()
	h.http.Client.CloseIdleConnections()

	artList, err := ac.ListArtifacts(ctx, sub.JobID, client.ListArtifactsOptions{})
	must(t, err)
	require(t, len(artList.Artifacts) == 1 && artList.Artifacts[0].Name == "inventory.json", fmt.Sprintf("unexpected artifact list: %+v", artList))

	dest := filepath.Join(t.TempDir(), "inventory.json")
	dlStats, err := ac.DownloadArtifact(ctx, sub.JobID, artList.Artifacts[0].ArtifactID, dest, client.DownloadOptions{})
	must(t, err)
	require(t, dlStats.VerifiedSHA256 == artList.Artifacts[0].SHA256, "downloaded digest mismatch")

	rawReport, err := os.ReadFile(dest)
	must(t, err)
	require(t, !bytes.Contains(rawReport, []byte(canary)), "canary appeared in inventory report")
	var report inventoryReport
	must(t, json.Unmarshal(rawReport, &report))
	require(t, report.SnapshotID == snap.SnapshotID, "snapshot ID mismatch")
	require(t, report.ComputedManifestDigest == prep.ManifestDigest, "manifest digest mismatch")
	require(t, report.FileCount == len(prep.Manifest.Files) && report.TotalBytes == prep.TotalBytes, "file count/total bytes mismatch")
	require(t, reflect.DeepEqual(report.Files, prep.Manifest.Files), "worker inventory files differ from local prepared manifest")
	t.Logf("SnapshotRoundTrip PASS: snapshot=%s digest=%s files=%d bytes=%d artifact=%s sha=%s",
		snap.SnapshotID, snap.ManifestDigest, report.FileCount, report.TotalBytes, artList.Artifacts[0].ArtifactID, dlStats.VerifiedSHA256)
}

// TestResumeInterruptedTransfer interrupts client upload mid-file, restarts
// Controller, resumes from confirmed offset without duplicate publication,
// executes inventory, interrupts artifact download mid-file, restarts Controller,
// and resumes download cleanly.
func TestResumeInterruptedTransfer(t *testing.T) {
	h := newHarness(t)
	h.enableInventory()
	devID := h.enroll(false)
	h.startWorker()
	h.ready(devID)

	fixtureDir, _ := makeStep7Fixture(t)
	ctx := context.Background()
	ac := h.agent(callerToken)

	prep, err := ac.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: fixtureDir})
	must(t, err)

	sess1, err := ac.BeginOrResumeUpload(ctx, "resume-u1", prep)
	must(t, err)

	// Interrupt upload right after the first 2048-byte chunk of the 12,000-byte binary blob!
	errInjected := errors.New("simulated client disconnect")
	interrupted := false
	stats1, err := ac.UploadSnapshotBlobs(ctx, sess1, prep, client.UploadOptions{
		ChunkSize: 2048,
		HookAfterChunk: func(sha string, off int64) error {
			if off == 2048 && !interrupted {
				interrupted = true
				return errInjected
			}
			return nil
		},
	})
	require(t, errors.Is(err, errInjected), fmt.Sprintf("expected injected upload interruption, got %v", err))
	require(t, stats1.BytesTransmitted > 0, "expected partial upload before interruption")

	// Restart Controller while upload is half-finished!
	h.stopController()
	h.startController()
	h.http.Client.CloseIdleConnections()

	// Resume using persisted idempotency key -> Controller returns exact confirmed offsets!
	sessResumed, err := ac.BeginOrResumeUpload(ctx, "resume-u1", prep)
	must(t, err)
	require(t, sessResumed.Replayed && sessResumed.SessionID == sess1.SessionID, "expected replayed upload session")
	sawPartial := false
	for _, mb := range sessResumed.MissingBlobs {
		if mb.ConfirmedOffset == 2048 {
			sawPartial = true
		}
	}
	require(t, sawPartial, fmt.Sprintf("expected confirmed_offset=2048 after restart, got %+v", sessResumed.MissingBlobs))

	stats2, err := ac.UploadSnapshotBlobs(ctx, sessResumed, prep, client.UploadOptions{ChunkSize: 2048})
	must(t, err)
	require(t, stats1.BytesTransmitted+stats2.BytesTransmitted == prep.TotalBytes,
		fmt.Sprintf("resumed upload re-sent bytes unnecessarily: %d + %d != %d", stats1.BytesTransmitted, stats2.BytesTransmitted, prep.TotalBytes))

	// Commit twice (simulating lost commit ack) -> no duplicate snapshot!
	snap1, err := ac.CommitSnapshot(ctx, sessResumed.SessionID, prep.ManifestDigest)
	must(t, err)
	snap2, err := ac.CommitSnapshot(ctx, sessResumed.SessionID, prep.ManifestDigest)
	must(t, err)
	require(t, snap2.Replayed && snap2.SnapshotID == snap1.SnapshotID, "duplicate snapshot published on commit replay")

	sub, err := ac.SubmitJob(ctx, "resume-j1", inventorySpec(snap1.SnapshotID, snap1.ManifestDigest))
	must(t, err)
	waitAgentJob(t, ac, sub.JobID, "SUCCEEDED")
	h.stopWorker()

	artList, err := ac.ListArtifacts(ctx, sub.JobID, client.ListArtifactsOptions{})
	must(t, err)
	art := artList.Artifacts[0]

	// Interrupt artifact download mid-file (chunk size 128 bytes), restart Controller, and resume!
	dlDir := t.TempDir()
	dest := filepath.Join(dlDir, "inventory.json")
	part := filepath.Join(dlDir, "inventory.json.part")
	dlInterrupted := false
	dl1, err := ac.DownloadArtifact(ctx, sub.JobID, art.ArtifactID, dest, client.DownloadOptions{
		ChunkSize:   128,
		PartialPath: part,
		HookAfterChunk: func(downloaded int64) error {
			if downloaded >= 128 && !dlInterrupted {
				dlInterrupted = true
				return errInjected
			}
			return nil
		},
	})
	require(t, errors.Is(err, errInjected), fmt.Sprintf("expected injected download interruption, got %v", err))
	require(t, dl1.BytesFetched == 128, fmt.Sprintf("expected 128 bytes before interrupt, got %d", dl1.BytesFetched))

	h.stopController()
	h.startController()
	h.http.Client.CloseIdleConnections()

	dl2, err := ac.DownloadArtifact(ctx, sub.JobID, art.ArtifactID, dest, client.DownloadOptions{
		ChunkSize:   128,
		PartialPath: part,
	})
	must(t, err)
	require(t, dl2.ResumedFrom == 128, fmt.Sprintf("expected download resume from 128, got %d", dl2.ResumedFrom))
	require(t, dl1.BytesFetched+dl2.BytesFetched == art.Size, fmt.Sprintf("download byte sum mismatch: %d + %d != %d", dl1.BytesFetched, dl2.BytesFetched, art.Size))
	require(t, dl2.VerifiedSHA256 == art.SHA256, "resumed artifact digest mismatch")
	t.Logf("ResumeInterruptedTransfer PASS: upload %d+%d=%d bytes, download %d+%d=%d bytes",
		stats1.BytesTransmitted, stats2.BytesTransmitted, prep.TotalBytes, dl1.BytesFetched, dl2.BytesFetched, art.Size)
}

// TestIncrementalSnapshot edits one file and deletes another, proves only the
// new content is transmitted while unchanged blobs are reused, verifies the
// deleted file is absent from Snapshot 2 and still present in Snapshot 1.
func TestIncrementalSnapshot(t *testing.T) {
	h := newHarness(t)
	h.enableInventory()
	devID := h.enroll(false)
	h.startWorker()
	h.ready(devID)

	fixtureDir, _ := makeStep7Fixture(t)
	ctx := context.Background()
	ac := h.agent(callerToken)

	// Snapshot 1.
	prep1, err := ac.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: fixtureDir})
	must(t, err)
	sess1, err := ac.BeginOrResumeUpload(ctx, "inc-u1", prep1)
	must(t, err)
	st1, err := ac.UploadSnapshotBlobs(ctx, sess1, prep1, client.UploadOptions{})
	must(t, err)
	snap1, err := ac.CommitSnapshot(ctx, sess1.SessionID, prep1.ManifestDigest)
	must(t, err)

	// Edit main.go and delete empty.txt; leave go.mod and 12KB assets/sample.bin unchanged!
	editedMain := []byte("package main\n\nfunc main() { println(\"edited v2!\") }\n")
	must(t, os.WriteFile(filepath.Join(fixtureDir, "main.go"), editedMain, 0600))
	must(t, os.Remove(filepath.Join(fixtureDir, "empty.txt")))

	// Snapshot 2.
	prep2, err := ac.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: fixtureDir})
	must(t, err)
	require(t, prep2.ManifestDigest != prep1.ManifestDigest, "edited snapshot kept same digest")
	sess2, err := ac.BeginOrResumeUpload(ctx, "inc-u2", prep2)
	must(t, err)
	require(t, sess2.ReusedBlobCount == 2, fmt.Sprintf("expected 2 reused blobs (go.mod + sample.bin), got %d", sess2.ReusedBlobCount))
	require(t, len(sess2.MissingBlobs) == 1, fmt.Sprintf("expected 1 missing blob (edited main.go), got %d", len(sess2.MissingBlobs)))

	st2, err := ac.UploadSnapshotBlobs(ctx, sess2, prep2, client.UploadOptions{})
	must(t, err)
	require(t, st2.BytesTransmitted == int64(len(editedMain)),
		fmt.Sprintf("incremental upload transmitted %d bytes, expected exactly %d", st2.BytesTransmitted, len(editedMain)))
	snap2, err := ac.CommitSnapshot(ctx, sess2.SessionID, prep2.ManifestDigest)
	must(t, err)

	// Run inventory on Snapshot 2: empty.txt must be absent, main.go must match v2.
	sub2, err := ac.SubmitJob(ctx, "inc-j2", inventorySpec(snap2.SnapshotID, snap2.ManifestDigest))
	must(t, err)
	waitAgentJob(t, ac, sub2.JobID, "SUCCEEDED")
	art2List, err := ac.ListArtifacts(ctx, sub2.JobID, client.ListArtifactsOptions{})
	must(t, err)
	rep2Path := filepath.Join(t.TempDir(), "inv2.json")
	_, err = ac.DownloadArtifact(ctx, sub2.JobID, art2List.Artifacts[0].ArtifactID, rep2Path, client.DownloadOptions{})
	must(t, err)
	var rep2 inventoryReport
	raw2, _ := os.ReadFile(rep2Path)
	must(t, json.Unmarshal(raw2, &rep2))
	require(t, rep2.FileCount == 3 && rep2.ComputedManifestDigest == prep2.ManifestDigest, "snapshot 2 inventory mismatch")
	for _, f := range rep2.Files {
		require(t, f.Path != "empty.txt", "deleted file still present in snapshot 2")
	}

	// Run inventory on Snapshot 1 AFTER local edits & deletion: original bytes + empty.txt must still be intact!
	sub1, err := ac.SubmitJob(ctx, "inc-j1", inventorySpec(snap1.SnapshotID, snap1.ManifestDigest))
	must(t, err)
	waitAgentJob(t, ac, sub1.JobID, "SUCCEEDED")
	art1List, err := ac.ListArtifacts(ctx, sub1.JobID, client.ListArtifactsOptions{})
	must(t, err)
	rep1Path := filepath.Join(t.TempDir(), "inv1.json")
	_, err = ac.DownloadArtifact(ctx, sub1.JobID, art1List.Artifacts[0].ArtifactID, rep1Path, client.DownloadOptions{})
	must(t, err)
	var rep1 inventoryReport
	raw1, _ := os.ReadFile(rep1Path)
	must(t, json.Unmarshal(raw1, &rep1))
	require(t, rep1.FileCount == 4 && rep1.ComputedManifestDigest == prep1.ManifestDigest, "snapshot 1 changed after local edits")
	foundEmpty := false
	for _, f := range rep1.Files {
		if f.Path == "empty.txt" {
			foundEmpty = true
		}
	}
	require(t, foundEmpty, "empty.txt missing from immutable earlier snapshot 1")
	t.Logf("IncrementalSnapshot PASS: snap1 uploaded %d bytes; snap2 uploaded %d bytes (reused %d blobs / %d bytes)",
		st1.BytesTransmitted, st2.BytesTransmitted, sess2.ReusedBlobCount, sess2.ReusedBytes)
}

// TestArtifactAccessAndFencing proves foreign subject, missing scope, revoked
// Worker, stale attempt, and expired artifact grants cannot read or publish.
func TestArtifactAccessAndFencing(t *testing.T) {
	h := newHarness(t)
	h.enableInventory()
	devID := h.enroll(false)
	h.startWorker()
	h.ready(devID)

	fixtureDir, _ := makeStep7Fixture(t)
	ctx := context.Background()
	ac := h.agent(callerToken)
	foreign := h.agent("runtime-foreign-caller")
	limited := h.agent("runtime-no-artifacts")

	prep, err := ac.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: fixtureDir})
	must(t, err)
	sess, err := ac.BeginOrResumeUpload(ctx, "access-u1", prep)
	must(t, err)
	_, err = ac.UploadSnapshotBlobs(ctx, sess, prep, client.UploadOptions{})
	must(t, err)
	snap, err := ac.CommitSnapshot(ctx, sess.SessionID, prep.ManifestDigest)
	must(t, err)

	sub, err := ac.SubmitJob(ctx, "access-j1", inventorySpec(snap.SnapshotID, snap.ManifestDigest))
	must(t, err)
	detail := waitAgentJob(t, ac, sub.JobID, "SUCCEEDED")
	artList, err := ac.ListArtifacts(ctx, sub.JobID, client.ListArtifactsOptions{})
	must(t, err)
	art := artList.Artifacts[0]

	var apiErr *client.APIError
	// Missing artifacts:read scope -> 403 FORBIDDEN.
	_, err = limited.ListArtifacts(ctx, sub.JobID, client.ListArtifactsOptions{})
	require(t, errors.As(err, &apiErr) && apiErr.Status == 403, fmt.Sprintf("expected 403 for missing artifacts:read, got %v", err))
	// Foreign subject -> 404 NOT_FOUND on list, metadata, and download.
	_, err = foreign.ListArtifacts(ctx, sub.JobID, client.ListArtifactsOptions{})
	require(t, errors.As(err, &apiErr) && apiErr.Status == 404, fmt.Sprintf("expected 404 for foreign list, got %v", err))
	_, err = foreign.GetArtifact(ctx, sub.JobID, art.ArtifactID)
	require(t, errors.As(err, &apiErr) && apiErr.Status == 404, fmt.Sprintf("expected 404 for foreign get, got %v", err))
	_, _, err = foreign.ReadArtifactRange(ctx, sub.JobID, art.ArtifactID, 0, 10)
	require(t, errors.As(err, &apiErr) && apiErr.Status == 404, fmt.Sprintf("expected 404 for foreign download, got %v", err))

	// Stale attempt and revoked Worker cannot read snapshot or publish artifacts!
	h.stopWorker()
	_, pair, err := client.LoadIdentity(h.state, h.roots)
	must(t, err)
	conn, err := grpc.NewClient(h.grpcAddr, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: h.roots, Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS13})))
	must(t, err)
	defer conn.Close()
	wcli := pb.NewWorkerServiceClient(conn)
	fence, err := strconv.ParseUint(detail.LatestAttempt.FencingToken, 10, 64)
	must(t, err)
	staleRef := &pb.AttemptRef{JobId: sub.JobID, AttemptId: detail.LatestAttempt.AttemptID, FencingToken: fence}
	_, err = wcli.BeginArtifactUpload(ctx, &pb.BeginArtifactUploadRequest{
		Attempt: staleRef, Name: "evil.txt", MediaType: "text/plain", Size: 4, Sha256: strings.Repeat("a", 64),
	})
	require(t, status.Code(err) == codes.FailedPrecondition, fmt.Sprintf("expected FailedPrecondition for stale attempt publish, got %v", err))

	// Revoke Worker -> PermissionDenied on any Worker RPC!
	_, err = h.command(h.controller, h.controllerEnv, "", "revoke-device", devID)
	must(t, err)
	_, err = wcli.GetSnapshotManifest(ctx, &pb.GetSnapshotManifestRequest{
		Attempt: staleRef, SnapshotId: snap.SnapshotID, Offset: 0, Limit: 10,
	})
	require(t, status.Code(err) == codes.PermissionDenied, fmt.Sprintf("expected PermissionDenied for revoked worker, got %v", err))

	// Expired artifact -> metadata reports expired=true and content download returns 410 EXPIRED!
	_, err = h.db.Exec(ctx, "UPDATE artifacts SET expires_at = now() - interval '1 minute' WHERE id="+art.ArtifactID[1:])
	must(t, err)
	meta, err := ac.GetArtifact(ctx, sub.JobID, art.ArtifactID)
	must(t, err)
	require(t, meta.Expired, "expected expired=true in artifact metadata")
	_, _, err = ac.ReadArtifactRange(ctx, sub.JobID, art.ArtifactID, 0, 10)
	require(t, errors.As(err, &apiErr) && apiErr.Status == 410 && apiErr.Code == "EXPIRED", fmt.Sprintf("expected 410 EXPIRED, got %v", err))
}

// TestRetentionAndRestore verifies live references survive cleanup and backup
// restoration into isolated storage while abandoned uploads are reclaimed.
func TestRetentionAndRestore(t *testing.T) {
	h := newHarness(t)
	h.enableInventory()
	devID := h.enroll(false)
	h.startWorker()
	h.ready(devID)

	fixtureDir, _ := makeStep7Fixture(t)
	ctx := context.Background()
	ac := h.agent(callerToken)

	// 1. Live completed job + artifact.
	prep, err := ac.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: fixtureDir})
	must(t, err)
	sess, err := ac.BeginOrResumeUpload(ctx, "restore-u1", prep)
	must(t, err)
	_, err = ac.UploadSnapshotBlobs(ctx, sess, prep, client.UploadOptions{})
	must(t, err)
	snap, err := ac.CommitSnapshot(ctx, sess.SessionID, prep.ManifestDigest)
	must(t, err)
	sub, err := ac.SubmitJob(ctx, "restore-j1", inventorySpec(snap.SnapshotID, snap.ManifestDigest))
	must(t, err)
	waitAgentJob(t, ac, sub.JobID, "SUCCEEDED")
	h.stopWorker()

	// 2. Abandoned upload session that expires.
	abandDir := t.TempDir()
	must(t, os.WriteFile(filepath.Join(abandDir, "abandoned.txt"), []byte("discard me"), 0600))
	prepAband, err := ac.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: abandDir})
	must(t, err)
	sessAband, err := ac.BeginOrResumeUpload(ctx, "restore-aband", prepAband)
	must(t, err)
	_, err = ac.UploadBlobChunk(ctx, sessAband.SessionID, sessAband.MissingBlobs[0].SHA256, 0, []byte("discard"))
	must(t, err)
	_, err = h.db.Exec(ctx, "UPDATE upload_sessions SET expires_at = now() - interval '1 minute' WHERE id="+sessAband.SessionID[1:])
	must(t, err)

	// Restart Controller to reclaim abandoned upload.
	h.stopController()
	h.startController()
	h.http.Client.CloseIdleConnections()

	var abandState string
	must(t, h.db.QueryRow(ctx, "SELECT state FROM upload_sessions WHERE id="+sessAband.SessionID[1:]).Scan(&abandState))
	require(t, abandState == "EXPIRED", "abandoned upload session not expired: "+abandState)

	// Verify staging directory is completely empty (reclaimed).
	entries, err := os.ReadDir(filepath.Join(h.artifactDir, "staging"))
	must(t, err)
	require(t, len(entries) == 0, fmt.Sprintf("expected 0 abandoned staging files, got %d", len(entries)))

	// 3. Copy artifact volume into isolated restored directory and verify EVERY live reference!
	restoredVol := t.TempDir()
	must(t, filepath.Walk(h.artifactDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(h.artifactDir, path)
		if err != nil {
			return err
		}
		target := filepath.Join(restoredVol, rel)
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
	}))

	verifyOut, err := h.command(h.controller, append(append([]string(nil), h.controllerEnv...), "FABRIC_ARTIFACT_DIR="+restoredVol), "", "verify-storage")
	must(t, err)
	var vstats map[string]int
	must(t, json.Unmarshal([]byte(verifyOut), &vstats))
	require(t, vstats["blobs_verified"] >= 5 && vstats["snapshots_verified"] == 1 && vstats["artifacts_verified"] == 1,
		fmt.Sprintf("unexpected verify-storage stats: %+v", vstats))

	// Point Controller at restoredVol and download the committed artifact end-to-end!
	h.stopController()
	h.controllerEnv = append(h.controllerEnv, "FABRIC_ARTIFACT_DIR="+restoredVol)
	h.startController()
	h.http.Client.CloseIdleConnections()

	artList, err := ac.ListArtifacts(ctx, sub.JobID, client.ListArtifactsOptions{})
	must(t, err)
	dest := filepath.Join(t.TempDir(), "restored-inventory.json")
	dlStats, err := ac.DownloadArtifact(ctx, sub.JobID, artList.Artifacts[0].ArtifactID, dest, client.DownloadOptions{})
	must(t, err)
	require(t, dlStats.VerifiedSHA256 == artList.Artifacts[0].SHA256, "restored artifact digest mismatch")
	t.Logf("RetentionAndRestore PASS: verified=%+v restored_sha=%s", vstats, dlStats.VerifiedSHA256)
}

// TestOracleStep7RemoteInventory is the opt-in remote acceptance trial
// (RemoteInventory): a programmatic Go AgentClient uploads a Go fixture with
// modified source, empty file, binary file, and excluded canary to the Oracle
// Controller, a real Windows Worker stages and inventories it, the Worker
// shuts down, the Oracle Controller restarts, and AgentClient retrieves and
// verifies the exact report.
func TestOracleStep7RemoteInventory(t *testing.T) {
	key, release := os.Getenv("FABRIC_STEP4_SSH_KEY"), os.Getenv("FABRIC_STEP7_RELEASE")
	if key == "" || release == "" {
		t.Skip("dedicated Oracle Step 7 release opt-in required")
	}
	o := &oracle{t: t, key: key, release: release, host: "ubuntu@51.170.38.26", https: port(t), grpc: port(t)}
	o.tunnel(o.https, "18443")
	o.tunnel(o.grpc, "18444")
	var err error
	o.client, err = client.NewHTTP("https://"+o.https, filepath.Join(release, "ca.pem"))
	must(t, err)

	w := o.worker(t, "step7-agent", false)
	w.workerEnv = append(w.workerEnv, "FABRIC_INVENTORY_EXECUTABLE="+filepath.Join(release, "inventory.exe"))
	devID := w.enrollRemote(false)
	w.startWorker()
	w.readyRemote()

	fixtureDir, canary := makeStep7Fixture(t)
	ctx := context.Background()
	ac := client.NewAgentClient(o.client, w.token)

	start := time.Now()
	prep, err := ac.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: fixtureDir})
	must(t, err)
	keySuffix := strconv.FormatInt(time.Now().UnixNano(), 10)
	sess, err := ac.BeginOrResumeUpload(ctx, "oracle-s7-u-"+keySuffix, prep)
	must(t, err)
	upStats, err := ac.UploadSnapshotBlobs(ctx, sess, prep, client.UploadOptions{})
	must(t, err)
	snap, err := ac.CommitSnapshot(ctx, sess.SessionID, prep.ManifestDigest)
	must(t, err)
	sub, err := ac.SubmitJob(ctx, "oracle-s7-j-"+keySuffix, inventorySpec(snap.SnapshotID, snap.ManifestDigest))
	must(t, err)
	detail := waitAgentJob(t, ac, sub.JobID, "SUCCEEDED")
	runElapsed := time.Since(start)

	// Shut down Worker AND restart Oracle Controller before retrieving verified artifact!
	w.stopWorker()
	o.remote("", "docker compose restart controller")
	o.client.Client.CloseIdleConnections()

	artList, err := ac.ListArtifacts(ctx, sub.JobID, client.ListArtifactsOptions{})
	must(t, err)
	require(t, len(artList.Artifacts) == 1 && artList.Artifacts[0].Name == "inventory.json", fmt.Sprintf("unexpected remote artifacts: %+v", artList))

	dest := filepath.Join(t.TempDir(), "remote-inventory.json")
	dlStats, err := ac.DownloadArtifact(ctx, sub.JobID, artList.Artifacts[0].ArtifactID, dest, client.DownloadOptions{})
	must(t, err)
	raw, err := os.ReadFile(dest)
	must(t, err)
	require(t, !bytes.Contains(raw, []byte(canary)), "canary leaked in remote inventory")
	var rep inventoryReport
	must(t, json.Unmarshal(raw, &rep))
	require(t, rep.ComputedManifestDigest == prep.ManifestDigest, "remote manifest digest mismatch")
	require(t, reflect.DeepEqual(rep.Files, prep.Manifest.Files), "remote inventory disagrees with local selection")

	// Also verify incremental snapshot reuse on Oracle!
	edited := []byte("package main\nfunc main() { println(\"remote incremental edit " + keySuffix + "\") }\n")
	must(t, os.WriteFile(filepath.Join(fixtureDir, "main.go"), edited, 0600))
	must(t, os.Remove(filepath.Join(fixtureDir, "empty.txt")))
	prep2, err := ac.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: fixtureDir})
	must(t, err)
	sess2, err := ac.BeginOrResumeUpload(ctx, "oracle-s7-u2-"+keySuffix, prep2)
	must(t, err)
	upStats2, err := ac.UploadSnapshotBlobs(ctx, sess2, prep2, client.UploadOptions{})
	must(t, err)
	require(t, sess2.ReusedBlobCount == 2 && upStats2.BytesTransmitted == int64(len(edited)),
		fmt.Sprintf("remote incremental reuse mismatch: reused=%d sent=%d want=%d", sess2.ReusedBlobCount, upStats2.BytesTransmitted, len(edited)))
	snap2, err := ac.CommitSnapshot(ctx, sess2.SessionID, prep2.ManifestDigest)
	must(t, err)

	// Verify verify-storage inside Oracle controller container!
	vOut := o.remote("", "docker compose exec -T controller /controller verify-storage")
	t.Logf("RemoteInventory PASS: device=%s job=%s attempt=%s snap1=%s snap2=%s digest=%s files=%d upload1=%dB upload2=%dB (reused=%d) artifact=%s sha=%s latency=%v verify=%s",
		devID, sub.JobID, detail.LatestAttempt.AttemptID, snap.SnapshotID, snap2.SnapshotID, snap.ManifestDigest, rep.FileCount,
		upStats.BytesTransmitted, upStats2.BytesTransmitted, sess2.ReusedBlobCount,
		artList.Artifacts[0].ArtifactID, dlStats.VerifiedSHA256, runElapsed, vOut)
}
