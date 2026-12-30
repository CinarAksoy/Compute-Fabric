package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/artifact"
	"github.com/CinarAksoy/Compute-Fabric/internal/checkpoint"
	"github.com/CinarAksoy/Compute-Fabric/internal/demo"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/store"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const migratableBatchSubmission = `{"command_id":"batch","arguments":["10000"],"workspace_id":"demo","requirements":{"logical_cpu_cores":1,"memory_mib":64},"timeout_seconds":300,"checkpoint_policy":{"version":1,"format_version":1,"runtime_version":1,"migratable":true}}`

func (h *harness) addStep19OwnerCaller(t *testing.T) {
	t.Helper()
	path := filepath.Join(h.dir, "callers.json")
	raw, err := os.ReadFile(path)
	must(t, err)
	var list []map[string]any
	must(t, json.Unmarshal(raw, &list))
	list = append(list, map[string]any{
		"owner": "owner", "subject": "s19-owner", "type": "static",
		"sha256": hex.EncodeToString(store.Digest("tok-s19-owner")),
		"scopes": []string{"jobs:submit", "jobs:read", "jobs:control", "jobs:admin", "devices:read", "monitoring:read", "audit:read"},
	})
	updated, err := json.Marshal(list)
	must(t, err)
	must(t, os.WriteFile(path, updated, 0600))
	future := time.Now().Add(3 * time.Second)
	_ = os.Chtimes(path, future, future)
}

func (w *testWorker) heartbeatBatchV2(t *testing.T, osVal pb.OperatingSystem, archVal pb.Architecture, avail pb.Availability) *pb.HeartbeatResponse {
	t.Helper()
	resp, err := w.client.Heartbeat(rpcContext(), &pb.HeartbeatRequest{
		Capabilities: &pb.Capabilities{
			Os: osVal, Architecture: archVal, LogicalCpuCores: 4, MemoryMib: 4096,
			SupportedCommands: []*pb.CommandWorkspace{
				{CommandId: "sum", WorkspaceId: "demo"},
				{CommandId: "batch", WorkspaceId: "demo"},
			},
			Checkpoint: &pb.CheckpointCapabilities{
				Version:        scheduler.CheckpointMigrationVersion,
				FormatVersion:  scheduler.CheckpointFormatVersion,
				RuntimeVersion: scheduler.CheckpointRuntimeVersion,
			},
		},
		Availability: avail,
	})
	must(t, err)
	return resp
}

func (w *testWorker) claimBatchV2(t *testing.T) *pb.ClaimWorkResponse {
	t.Helper()
	r, err := w.client.ClaimWork(rpcContext(), &pb.ClaimWorkRequest{
		CheckpointVersion: scheduler.CheckpointMigrationVersion,
	})
	must(t, err)
	return r
}

func buildBatchSegmentBytes(startID, endID uint64) ([]byte, string) {
	var buf bytes.Buffer
	for id := startID; id <= endID; id++ {
		buf.WriteString(demo.BatchRecordLine(id))
	}
	raw := buf.Bytes()
	sum := sha256.Sum256(raw)
	return raw, hex.EncodeToString(sum[:])
}

func buildCanonicalManifest(t *testing.T, jobID, attemptID, deviceID string, gen uint32, total uint64, segs []checkpoint.Segment) ([]byte, string, uint64, uint64) {
	t.Helper()
	var processed uint64
	var totalBytes uint64
	for _, s := range segs {
		processed = s.EndID
		totalBytes += uint64(s.Bytes)
	}
	m := checkpoint.Manifest{
		FormatVersion:    checkpoint.FormatVersion,
		RuntimeVersion:   checkpoint.RuntimeVersion,
		JobID:            jobID,
		SourceAttemptID:  attemptID,
		DeviceID:         deviceID,
		Generation:       gen,
		TotalRecords:     total,
		ProcessedRecords: processed,
		InputDigest:      demo.BatchInputDigest(total),
		Segments:         segs,
	}
	if m.Segments == nil {
		m.Segments = []checkpoint.Segment{}
	}
	raw, err := json.Marshal(m)
	must(t, err)
	sum := sha256.Sum256(raw)
	return raw, hex.EncodeToString(sum[:]), processed, totalBytes
}

func uploadCheckpointBlobs(t *testing.T, w *testWorker, att *pb.AttemptRef, uploadID string, missing []*pb.CheckpointMissingBlob, dataBySHA map[string][]byte) {
	t.Helper()
	const chunkSize = int(scheduler.MaxWorkerChunkBytes)
	for _, mb := range missing {
		raw, ok := dataBySHA[mb.Sha256]
		if !ok {
			t.Fatalf("missing test blob payload for %s", mb.Sha256)
		}
		equal(t, uint64(len(raw)), mb.Size)
		var off uint64
		for off < uint64(len(raw)) {
			end := min(int(off)+chunkSize, len(raw))
			resp, err := w.client.WriteCheckpointBlobChunk(rpcContext(), &pb.WriteCheckpointBlobChunkRequest{
				Attempt:  att,
				UploadId: uploadID,
				Sha256:   mb.Sha256,
				Offset:   off,
				Data:     raw[off:end],
			})
			must(t, err)
			off = uint64(end)
			equal(t, resp.ConfirmedOffset, off)
			equal(t, resp.Complete, off == uint64(len(raw)))
		}
	}
}

func downloadCheckpointBlob(t *testing.T, w *testWorker, att *pb.AttemptRef, cpID, sha string) []byte {
	t.Helper()
	var buf bytes.Buffer
	var off uint64
	for {
		resp, err := w.client.ReadCheckpointBlobChunk(rpcContext(), &pb.ReadCheckpointBlobChunkRequest{
			Attempt:      att,
			CheckpointId: cpID,
			Sha256:       sha,
			Offset:       off,
			MaxBytes:     scheduler.MaxWorkerChunkBytes,
		})
		must(t, err)
		equal(t, resp.Offset, off)
		buf.Write(resp.Data)
		off = resp.NextOffset
		if resp.Eof {
			equal(t, uint64(buf.Len()), resp.TotalSize)
			return buf.Bytes()
		}
	}
}

func TestStep19SchemaUpgradeFrom1To9(t *testing.T) {
	base := os.Getenv("FABRIC_TEST_DATABASE_URL")
	if base == "" {
		t.Skip("FABRIC_TEST_DATABASE_URL required")
	}
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, base)
	must(t, err)
	defer admin.Close(ctx)

	for _, startVer := range []int{1, 8} {
		t.Run(fmt.Sprintf("schema_%d_to_9", startVer), func(t *testing.T) {
			schema := fmt.Sprintf("fabric_s19_mig_%d_%d", startVer, time.Now().UnixNano())
			_, err := admin.Exec(ctx, "CREATE SCHEMA "+schema)
			must(t, err)
			defer func() { _, _ = admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE") }()

			u, err := url.Parse(base)
			must(t, err)
			q := u.Query()
			q.Set("search_path", schema)
			u.RawQuery = q.Encode()
			dsn := u.String()

			conn, err := pgx.Connect(ctx, dsn)
			must(t, err)
			defer conn.Close(ctx)

			_, err = conn.Exec(ctx, "CREATE TABLE fabric_schema (version integer PRIMARY KEY)")
			must(t, err)
			for v := 1; v <= startVer; v++ {
				sqlBytes, rerr := os.ReadFile(fmt.Sprintf("../../internal/store/%03d.sql", v))
				must(t, rerr)
				_, err = conn.Exec(ctx, string(sqlBytes))
				must(t, err)
				_, err = conn.Exec(ctx, "INSERT INTO fabric_schema VALUES ($1)", v)
				must(t, err)
			}
			_, err = conn.Exec(ctx, "INSERT INTO devices(id,owner,name,fingerprint,expires) VALUES(nextval('worker_ids'),'owner','pre-s19',decode('02','hex'),clock_timestamp()+interval '1 day')")
			must(t, err)

			st, err := store.Open(ctx, dsn)
			must(t, err)
			defer st.Close()

			var maxVer int
			must(t, conn.QueryRow(ctx, "SELECT max(version) FROM fabric_schema").Scan(&maxVer))
			equal(t, maxVer, 9)

			var devCount int
			must(t, conn.QueryRow(ctx, "SELECT count(*) FROM devices").Scan(&devCount))
			equal(t, devCount, 1)

			for _, tbl := range []string{"checkpoint_uploads", "checkpoint_upload_blobs", "checkpoint_blobs", "replay_evaluations"} {
				var exists bool
				must(t, conn.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema=$1 AND table_name=$2)", schema, tbl).Scan(&exists))
				if !exists {
					t.Fatalf("missing table %s after %d->9 migration", tbl, startVer)
				}
			}
			var hasMigratedCol bool
			must(t, conn.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=$1 AND table_name='attempts' AND column_name='migrated_from_device')", schema).Scan(&hasMigratedCol))
			if !hasMigratedCol {
				t.Fatalf("missing migrated_from_device column after %d->9 migration", startVer)
			}
		})
	}
}

func TestStep19DurableCheckpointMigrationDedupFencingAndTimeline(t *testing.T) {
	h := newHarness(t)
	h.addStep19OwnerCaller(t)

	// Enroll W1 (Windows/AMD64, v2), W2 (Linux/ARM64, v2), and legacy W3 (v1).
	w1 := h.enroll("owner")
	w2 := h.enroll("owner")
	wLegacy := h.enroll("owner")

	w1.heartbeatBatchV2(t, pb.OperatingSystem_OPERATING_SYSTEM_WINDOWS, pb.Architecture_ARCHITECTURE_AMD64, pb.Availability_AVAILABILITY_READY)
	w2.heartbeatBatchV2(t, pb.OperatingSystem_OPERATING_SYSTEM_LINUX, pb.Architecture_ARCHITECTURE_ARM64, pb.Availability_AVAILABILITY_BUSY)
	wLegacy.heartbeatBatch(t, pb.Availability_AVAILABILITY_READY)

	// Submit migratable batch job; legacy v1 worker must NOT claim it.
	jobID := h.submit("s19-migrate-1", migratableBatchSubmission)
	equal(t, wLegacy.claimBatch(t).GetNoWork().GetReason(), pb.NoWorkReason_NO_WORK_REASON_NO_ELIGIBLE_JOB)

	o1 := w1.claimBatchV2(t).GetOffer()
	if o1 == nil {
		t.Fatal("expected W1 to claim migratable batch job")
	}
	a1 := o1.Attempt
	_, err := w1.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{Attempt: a1})
	must(t, err)

	_, err = w1.client.BeginCheckpoint(rpcContext(), &pb.BeginCheckpointRequest{
		Attempt: a1,
		Reason:  pb.PauseReason_PAUSE_REASON_OWNER_ACTIVITY,
	})
	must(t, err)

	// Build a multi-chunk segment (> 32 KiB) for records 1..2000 and canonical manifest.
	seg1Bytes, seg1SHA := buildBatchSegmentBytes(1, 2000)
	if len(seg1Bytes) <= int(scheduler.MaxWorkerChunkBytes) {
		t.Fatalf("expected multi-chunk segment > 32KiB, got %d bytes", len(seg1Bytes))
	}
	seg1Name := checkpoint.SegmentFilename(a1.AttemptId, 1, 1, 2000)
	seg1Meta := checkpoint.Segment{File: seg1Name, StartID: 1, EndID: 2000, Bytes: int64(len(seg1Bytes)), SHA256: seg1SHA}
	man1Bytes, man1SHA, proc1, seg1TotalBytes := buildCanonicalManifest(t, jobID, a1.AttemptId, w1.id, 1, 10000, []checkpoint.Segment{seg1Meta})

	// Stale fencing token rejected on BeginCheckpointUpload.
	staleRef := &pb.AttemptRef{JobId: a1.JobId, AttemptId: a1.AttemptId, FencingToken: a1.FencingToken + 1}
	_, err = w1.client.BeginCheckpointUpload(rpcContext(), &pb.BeginCheckpointUploadRequest{
		Attempt:        staleRef,
		ManifestDigest: man1SHA,
		ManifestSize:   uint64(len(man1Bytes)),
		Segments: []*pb.CheckpointBlobDescriptor{
			{Name: seg1Name, Sha256: seg1SHA, Size: uint64(len(seg1Bytes))},
		},
	})
	equal(t, status.Code(err), codes.FailedPrecondition)

	// BeginCheckpointUpload succeeds and requests manifest + seg1.
	up1, err := w1.client.BeginCheckpointUpload(rpcContext(), &pb.BeginCheckpointUploadRequest{
		Attempt:        a1,
		ManifestDigest: man1SHA,
		ManifestSize:   uint64(len(man1Bytes)),
		Segments: []*pb.CheckpointBlobDescriptor{
			{Name: seg1Name, Sha256: seg1SHA, Size: uint64(len(seg1Bytes))},
		},
	})
	must(t, err)
	equal(t, up1.Replayed, false)
	equal(t, up1.ReusedBlobCount, uint32(0))
	equal(t, up1.ChunkSizeBytes, scheduler.MaxWorkerChunkBytes)
	equal(t, len(up1.MissingBlobs), 2)

	// Write first 32 KiB chunk of seg1, then test idempotent replay of BeginCheckpointUpload.
	chunkResp, err := w1.client.WriteCheckpointBlobChunk(rpcContext(), &pb.WriteCheckpointBlobChunkRequest{
		Attempt:  a1,
		UploadId: up1.UploadId,
		Sha256:   seg1SHA,
		Offset:   0,
		Data:     seg1Bytes[:scheduler.MaxWorkerChunkBytes],
	})
	must(t, err)
	equal(t, chunkResp.ConfirmedOffset, uint64(scheduler.MaxWorkerChunkBytes))
	equal(t, chunkResp.Complete, false)

	// Stale fencing token rejected on WriteCheckpointBlobChunk.
	_, err = w1.client.WriteCheckpointBlobChunk(rpcContext(), &pb.WriteCheckpointBlobChunkRequest{
		Attempt:  staleRef,
		UploadId: up1.UploadId,
		Sha256:   seg1SHA,
		Offset:   uint64(scheduler.MaxWorkerChunkBytes),
		Data:     seg1Bytes[scheduler.MaxWorkerChunkBytes:],
	})
	equal(t, status.Code(err), codes.FailedPrecondition)

	up1Replay, err := w1.client.BeginCheckpointUpload(rpcContext(), &pb.BeginCheckpointUploadRequest{
		Attempt:        a1,
		ManifestDigest: man1SHA,
		ManifestSize:   uint64(len(man1Bytes)),
		Segments: []*pb.CheckpointBlobDescriptor{
			{Name: seg1Name, Sha256: seg1SHA, Size: uint64(len(seg1Bytes))},
		},
	})
	must(t, err)
	equal(t, up1Replay.Replayed, true)
	equal(t, up1Replay.UploadId, up1.UploadId)
	for _, mb := range up1Replay.MissingBlobs {
		if mb.Sha256 == seg1SHA {
			equal(t, mb.ConfirmedOffset, uint64(scheduler.MaxWorkerChunkBytes))
		}
	}

	// Attempting CommitCheckpoint before all blobs are published -> FAILED_PRECONDITION.
	commit1Req := makeCommitReq(a1, pb.PauseReason_PAUSE_REASON_OWNER_ACTIVITY, proc1, man1SHA, 1, seg1TotalBytes)
	commit1Req.CheckpointUploadId = proto.String(up1.UploadId)
	commit1Req.Portable = proto.Bool(true)
	_, err = w1.client.CommitCheckpoint(rpcContext(), commit1Req)
	equal(t, status.Code(err), codes.FailedPrecondition)

	// Upload remaining chunks (re-sending first chunk of seg1 also exercises identical-overlap idempotency).
	uploadCheckpointBlobs(t, w1, a1, up1.UploadId, up1.MissingBlobs, map[string][]byte{
		man1SHA: man1Bytes,
		seg1SHA: seg1Bytes,
	})

	// CommitCheckpoint publishes durable portable checkpoint C1!
	c1Resp, err := w1.client.CommitCheckpoint(rpcContext(), commit1Req)
	must(t, err)
	equal(t, c1Resp.Replayed, false)
	equal(t, c1Resp.JobState, pb.JobState_JOB_STATE_PAUSED)
	equal(t, c1Resp.Checkpoint.GetStorageMode(), pb.CheckpointStorageMode_CHECKPOINT_STORAGE_MODE_DURABLE_CONTROLLER)
	equal(t, c1Resp.Checkpoint.GetPortable(), true)
	equal(t, c1Resp.Checkpoint.GetSourceOs(), pb.OperatingSystem_OPERATING_SYSTEM_WINDOWS)
	equal(t, c1Resp.Checkpoint.GetSourceArch(), pb.Architecture_ARCHITECTURE_AMD64)
	equal(t, c1Resp.Checkpoint.GetDurableBlobCount(), uint32(2))
	equal(t, c1Resp.Checkpoint.GetDurableBytes(), uint64(len(man1Bytes)+len(seg1Bytes)))
	cp1ID := c1Resp.Checkpoint.CheckpointId

	// Locality-first check: while W1 is READY & idle, W2 (now READY) must NOT steal J1 from W1.
	w1.heartbeatBatchV2(t, pb.OperatingSystem_OPERATING_SYSTEM_WINDOWS, pb.Architecture_ARCHITECTURE_AMD64, pb.Availability_AVAILABILITY_READY)
	w2.heartbeatBatchV2(t, pb.OperatingSystem_OPERATING_SYSTEM_LINUX, pb.Architecture_ARCHITECTURE_ARM64, pb.Availability_AVAILABILITY_READY)
	equal(t, w2.claimBatchV2(t).GetNoWork().GetReason(), pb.NoWorkReason_NO_WORK_REASON_NO_ELIGIBLE_JOB)

	// Now W1 goes BUSY (owner activity pause): legacy v1 worker STILL cannot migrate it,
	// while W2 (v2, Linux/ARM64) immediately claims and migrates C1!
	w1.heartbeatBatchV2(t, pb.OperatingSystem_OPERATING_SYSTEM_WINDOWS, pb.Architecture_ARCHITECTURE_AMD64, pb.Availability_AVAILABILITY_BUSY)
	equal(t, wLegacy.claimBatch(t).GetNoWork().GetReason(), pb.NoWorkReason_NO_WORK_REASON_NO_ELIGIBLE_JOB)

	o2 := w2.claimBatchV2(t).GetOffer()
	if o2 == nil || o2.ResumeCheckpoint == nil {
		t.Fatalf("expected W2 to claim migrated offer, got %+v", o2)
	}
	equal(t, o2.Attempt.JobId, jobID)
	equal(t, o2.Attempt.FencingToken, uint64(2))
	equal(t, o2.ResumeCheckpoint.CheckpointId, cp1ID)
	equal(t, o2.ResumeCheckpoint.GetStorageMode(), pb.CheckpointStorageMode_CHECKPOINT_STORAGE_MODE_DURABLE_CONTROLLER)
	equal(t, o2.ResumeCheckpoint.GetPortable(), true)

	// BEFORE AcceptAttempt (while OFFERED), W2 reads manifest & segment chunks from Controller!
	// First verify stale fencing token and wrong worker are denied.
	_, err = w2.client.ReadCheckpointManifest(rpcContext(), &pb.ReadCheckpointManifestRequest{
		Attempt:      &pb.AttemptRef{JobId: o2.Attempt.JobId, AttemptId: o2.Attempt.AttemptId, FencingToken: 1},
		CheckpointId: cp1ID,
	})
	equal(t, status.Code(err), codes.FailedPrecondition)
	_, err = w1.client.ReadCheckpointManifest(rpcContext(), &pb.ReadCheckpointManifestRequest{
		Attempt:      o2.Attempt,
		CheckpointId: cp1ID,
	})
	equal(t, status.Code(err), codes.PermissionDenied)

	manResp, err := w2.client.ReadCheckpointManifest(rpcContext(), &pb.ReadCheckpointManifestRequest{
		Attempt:      o2.Attempt,
		CheckpointId: cp1ID,
	})
	must(t, err)
	equal(t, manResp.CheckpointId, cp1ID)
	equal(t, manResp.ManifestDigest, man1SHA)
	equal(t, manResp.ManifestSize, uint64(len(man1Bytes)))
	if !bytes.Equal(manResp.ManifestJson, man1Bytes) {
		t.Fatalf("inline manifest JSON mismatch")
	}
	equal(t, len(manResp.Segments), 1)
	equal(t, manResp.Segments[0].Name, seg1Name)
	equal(t, manResp.Segments[0].Sha256, seg1SHA)

	// Download seg1 in 32 KiB chunks before AcceptAttempt.
	gotSeg1 := downloadCheckpointBlob(t, w2, o2.Attempt, cp1ID, seg1SHA)
	if !bytes.Equal(gotSeg1, seg1Bytes) {
		t.Fatal("downloaded segment 1 bytes mismatch")
	}

	// Verify GET /v1/jobs/{id} and GET /v1/jobs report migrated_from_device_id = W1!
	jobSnap := h.job(jobID)
	lat := jobSnap["latest_attempt"].(map[string]any)
	equal(t, lat["worker_id"], w2.id)
	equal(t, lat["migrated_from_device_id"], w1.id)

	code, listBody, _ := h.request(http.MethodGet, "/v1/jobs", token, "", "")
	equal(t, code, 200)
	jobsArr := listBody["jobs"].([]any)
	equal(t, jobsArr[0].(map[string]any)["latest_attempt"].(map[string]any)["migrated_from_device_id"], w1.id)

	// Exercise RejectAttempt(CHECKPOINT_UNAVAILABLE) by migrating W2:
	// must transition cleanly back to PAUSED with unavailable_reason=nil and refund attempt!
	rej, err := w2.client.RejectAttempt(rpcContext(), &pb.RejectAttemptRequest{
		Attempt:                o2.Attempt,
		ConfirmedNeverLaunched: proto.Bool(true),
		Reason:                 pb.DeclineReason_DECLINE_REASON_CHECKPOINT_UNAVAILABLE,
		Detail:                 proto.String("transient local disk full"),
	})
	must(t, err)
	equal(t, rej.JobState, pb.JobState_JOB_STATE_PAUSED)
	pausedSnap := h.job(jobID)
	equal(t, pausedSnap["state"], "PAUSED")
	equal(t, pausedSnap["execution_attempts_used"], float64(0))
	equal(t, pausedSnap["resume_eligible"], true)
	if pausedSnap["unavailable_reason"] != nil {
		t.Fatalf("migrated decline poisoned durable checkpoint: unavailable_reason=%v", pausedSnap["unavailable_reason"])
	}

	// Even if W1 is revoked, durable portable checkpoint stays resume_eligible=true and resumes!
	var w1Num int64
	_, err = fmt.Sscanf(w1.id, "W%d", &w1Num)
	must(t, err)
	h.exec("UPDATE devices SET revoked=true WHERE id=$1", w1Num)
	equal(t, h.job(jobID)["resume_eligible"], true)
	code, resOut, _ := h.request(http.MethodPost, "/v1/jobs/"+jobID+"/resume", token, "s19-resume-after-revoke", `{}`)
	equal(t, code, 200)
	equal(t, resOut["state"], "QUEUED")

	// W2 claims A3 (fence 3, migrated from W1), accepts, and commits gen 2 with incremental dedup!
	o3 := w2.claimBatchV2(t).GetOffer()
	if o3 == nil || o3.ResumeCheckpoint == nil {
		t.Fatal("expected W2 to claim resumed job after W1 revocation")
	}
	a3 := o3.Attempt
	_, err = w2.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{
		Attempt:            a3,
		ResumeCheckpointId: proto.String(cp1ID),
	})
	must(t, err)

	// Gen 2 reuses seg1 unchanged and adds seg2 (records 2001..3500).
	seg2Bytes, seg2SHA := buildBatchSegmentBytes(2001, 3500)
	seg2Name := checkpoint.SegmentFilename(a3.AttemptId, 2, 2001, 3500)
	seg2Meta := checkpoint.Segment{File: seg2Name, StartID: 2001, EndID: 3500, Bytes: int64(len(seg2Bytes)), SHA256: seg2SHA}
	man2Bytes, man2SHA, proc2, gen2TotalBytes := buildCanonicalManifest(t, jobID, a3.AttemptId, w2.id, 2, 10000, []checkpoint.Segment{seg1Meta, seg2Meta})

	up2, err := w2.client.BeginCheckpointUpload(rpcContext(), &pb.BeginCheckpointUploadRequest{
		Attempt:        a3,
		ManifestDigest: man2SHA,
		ManifestSize:   uint64(len(man2Bytes)),
		Segments: []*pb.CheckpointBlobDescriptor{
			{Name: seg1Name, Sha256: seg1SHA, Size: uint64(len(seg1Bytes))},
			{Name: seg2Name, Sha256: seg2SHA, Size: uint64(len(seg2Bytes))},
		},
	})
	must(t, err)
	equal(t, up2.Replayed, false)
	equal(t, up2.ReusedBlobCount, uint32(1))
	equal(t, up2.ReusedBytes, uint64(len(seg1Bytes)))
	equal(t, len(up2.MissingBlobs), 2) // only man2 + seg2; seg1 is reused!
	for _, mb := range up2.MissingBlobs {
		if mb.Sha256 == seg1SHA {
			t.Fatal("unchanged gen 1 segment should have been deduplicated from missing_blobs")
		}
	}

	uploadCheckpointBlobs(t, w2, a3, up2.UploadId, up2.MissingBlobs, map[string][]byte{
		man2SHA: man2Bytes,
		seg2SHA: seg2Bytes,
	})
	commit2Req := makeCommitReq(a3, pb.PauseReason_PAUSE_REASON_OWNER_ACTIVITY, proc2, man2SHA, 2, gen2TotalBytes)
	commit2Req.CheckpointUploadId = proto.String(up2.UploadId)
	commit2Req.Portable = proto.Bool(true)
	c2Resp, err := w2.client.CommitCheckpoint(rpcContext(), commit2Req)
	must(t, err)
	equal(t, c2Resp.Checkpoint.Generation, uint32(2))
	equal(t, c2Resp.Checkpoint.GetSourceOs(), pb.OperatingSystem_OPERATING_SYSTEM_LINUX)
	equal(t, c2Resp.Checkpoint.GetSourceArch(), pb.Architecture_ARCHITECTURE_ARM64)
	equal(t, c2Resp.Checkpoint.GetDurableBlobCount(), uint32(3)) // manifest + seg1 + seg2

	// Verify job timeline shows migrated_from_device_id and checkpoint.migrate audit events!
	code, tl, _ := h.request(http.MethodGet, "/v1/monitoring/jobs/"+jobID+"/timeline", "tok-s19-owner", "", "")
	equal(t, code, 200)
	attempts := tl["attempts"].([]any)
	equal(t, len(attempts), 3)
	equal(t, attempts[1].(map[string]any)["migrated_from_device_id"], w1.id)
	equal(t, attempts[2].(map[string]any)["migrated_from_device_id"], w1.id)

	foundMigrateAudit := false
	for _, rawEv := range tl["audit_events"].([]any) {
		ev := rawEv.(map[string]any)
		if ev["action"] == "checkpoint.migrate" {
			foundMigrateAudit = true
		}
	}
	if !foundMigrateAudit {
		t.Fatalf("expected checkpoint.migrate in job timeline audit_events: %+v", tl["audit_events"])
	}
}

func TestStep19LocalAndNonPortablePinningAndQuota(t *testing.T) {
	h := newHarness(t)
	h.stop()
	// Tight quota so a large checkpoint upload triggers RESOURCE_EXHAUSTED.
	h.env = append(h.env, "FABRIC_SUBJECT_QUOTA_BYTES=10000", "FABRIC_STORAGE_BUDGET_BYTES=20000")
	h.start()

	w1 := h.enroll("owner")
	w2 := h.enroll("owner")
	w1.heartbeatBatchV2(t, pb.OperatingSystem_OPERATING_SYSTEM_WINDOWS, pb.Architecture_ARCHITECTURE_AMD64, pb.Availability_AVAILABILITY_READY)
	w2.heartbeatBatchV2(t, pb.OperatingSystem_OPERATING_SYSTEM_LINUX, pb.Architecture_ARCHITECTURE_AMD64, pb.Availability_AVAILABILITY_BUSY)

	// 1. LOCAL_ONLY checkpoint stays pinned to W1 even when W1 is BUSY and W2 is READY.
	localJobID := h.submit("s19-local-pin", batchSubmission)
	oLocal := w1.claimBatchV2(t).GetOffer()
	_, err := w1.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{Attempt: oLocal.Attempt})
	must(t, err)
	segLBytes, segLSHA := buildBatchSegmentBytes(1, 50)
	segLName := checkpoint.SegmentFilename(oLocal.Attempt.AttemptId, 1, 1, 50)
	_, manLSHA, procL, totL := buildCanonicalManifest(t, localJobID, oLocal.Attempt.AttemptId, w1.id, 1, 10000, []checkpoint.Segment{
		{File: segLName, StartID: 1, EndID: 50, Bytes: int64(len(segLBytes)), SHA256: segLSHA},
	})
	_, err = w1.client.CommitCheckpoint(rpcContext(), makeCommitReq(oLocal.Attempt, pb.PauseReason_PAUSE_REASON_OWNER_ACTIVITY, procL, manLSHA, 1, totL))
	must(t, err)

	w1.heartbeatBatchV2(t, pb.OperatingSystem_OPERATING_SYSTEM_WINDOWS, pb.Architecture_ARCHITECTURE_AMD64, pb.Availability_AVAILABILITY_BUSY)
	w2.heartbeatBatchV2(t, pb.OperatingSystem_OPERATING_SYSTEM_LINUX, pb.Architecture_ARCHITECTURE_AMD64, pb.Availability_AVAILABILITY_READY)
	equal(t, w2.claimBatchV2(t).GetNoWork().GetReason(), pb.NoWorkReason_NO_WORK_REASON_NO_ELIGIBLE_JOB)

	// 2. Durable portable=false checkpoint stays pinned to W1, AND oversized upload hits quota.
	w1.heartbeatBatchV2(t, pb.OperatingSystem_OPERATING_SYSTEM_WINDOWS, pb.Architecture_ARCHITECTURE_AMD64, pb.Availability_AVAILABILITY_READY)
	w2.heartbeatBatchV2(t, pb.OperatingSystem_OPERATING_SYSTEM_LINUX, pb.Architecture_ARCHITECTURE_AMD64, pb.Availability_AVAILABILITY_BUSY)

	// Finish localJobID first so W1 can pick up the next job.
	oLocal2 := w1.claimBatchV2(t).GetOffer()
	_, err = w1.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{Attempt: oLocal2.Attempt, ResumeCheckpointId: proto.String(oLocal2.ResumeCheckpoint.CheckpointId)})
	must(t, err)
	w1.report(t, result(oLocal2.Attempt, 0, "ok"))

	npJobID := h.submit("s19-nonportable", batchSubmission)
	oNP := w1.claimBatchV2(t).GetOffer()
	_, err = w1.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{Attempt: oNP.Attempt})
	must(t, err)

	// Oversized checkpoint upload (> 10000 byte subject quota) -> RESOURCE_EXHAUSTED!
	bigSegBytes, bigSegSHA := buildBatchSegmentBytes(1, 1000) // ~24 KiB > 10000 B quota
	bigSegName := checkpoint.SegmentFilename(oNP.Attempt.AttemptId, 1, 1, 1000)
	bigManBytes, bigManSHA, _, _ := buildCanonicalManifest(t, npJobID, oNP.Attempt.AttemptId, w1.id, 1, 10000, []checkpoint.Segment{
		{File: bigSegName, StartID: 1, EndID: 1000, Bytes: int64(len(bigSegBytes)), SHA256: bigSegSHA},
	})
	_, err = w1.client.BeginCheckpointUpload(rpcContext(), &pb.BeginCheckpointUploadRequest{
		Attempt:        oNP.Attempt,
		ManifestDigest: bigManSHA,
		ManifestSize:   uint64(len(bigManBytes)),
		Segments:       []*pb.CheckpointBlobDescriptor{{Name: bigSegName, Sha256: bigSegSHA, Size: uint64(len(bigSegBytes))}},
	})
	equal(t, status.Code(err), codes.ResourceExhausted)

	// Small durable portable=false upload fits under quota and commits, but W2 MUST NOT claim it!
	smallSegBytes, smallSegSHA := buildBatchSegmentBytes(1, 50)
	smallSegName := checkpoint.SegmentFilename(oNP.Attempt.AttemptId, 1, 1, 50)
	smallManBytes, smallManSHA, procSmall, totSmall := buildCanonicalManifest(t, npJobID, oNP.Attempt.AttemptId, w1.id, 1, 10000, []checkpoint.Segment{
		{File: smallSegName, StartID: 1, EndID: 50, Bytes: int64(len(smallSegBytes)), SHA256: smallSegSHA},
	})
	upNP, err := w1.client.BeginCheckpointUpload(rpcContext(), &pb.BeginCheckpointUploadRequest{
		Attempt:        oNP.Attempt,
		ManifestDigest: smallManSHA,
		ManifestSize:   uint64(len(smallManBytes)),
		Segments:       []*pb.CheckpointBlobDescriptor{{Name: smallSegName, Sha256: smallSegSHA, Size: uint64(len(smallSegBytes))}},
	})
	must(t, err)
	uploadCheckpointBlobs(t, w1, oNP.Attempt, upNP.UploadId, upNP.MissingBlobs, map[string][]byte{
		smallManSHA: smallManBytes,
		smallSegSHA: smallSegBytes,
	})
	commitNP := makeCommitReq(oNP.Attempt, pb.PauseReason_PAUSE_REASON_OWNER_ACTIVITY, procSmall, smallManSHA, 1, totSmall)
	commitNP.CheckpointUploadId = proto.String(upNP.UploadId)
	commitNP.Portable = proto.Bool(false)
	npResp, err := w1.client.CommitCheckpoint(rpcContext(), commitNP)
	must(t, err)
	equal(t, npResp.Checkpoint.GetStorageMode(), pb.CheckpointStorageMode_CHECKPOINT_STORAGE_MODE_DURABLE_CONTROLLER)
	equal(t, npResp.Checkpoint.GetPortable(), false)

	w1.heartbeatBatchV2(t, pb.OperatingSystem_OPERATING_SYSTEM_WINDOWS, pb.Architecture_ARCHITECTURE_AMD64, pb.Availability_AVAILABILITY_BUSY)
	w2.heartbeatBatchV2(t, pb.OperatingSystem_OPERATING_SYSTEM_LINUX, pb.Architecture_ARCHITECTURE_AMD64, pb.Availability_AVAILABILITY_READY)
	equal(t, w2.claimBatchV2(t).GetNoWork().GetReason(), pb.NoWorkReason_NO_WORK_REASON_NO_ELIGIBLE_JOB)
}

func TestStep19CheckpointGCAndStorageVerification(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()

	w1 := h.enroll("owner")
	w1.heartbeatBatchV2(t, pb.OperatingSystem_OPERATING_SYSTEM_LINUX, pb.Architecture_ARCHITECTURE_AMD64, pb.Availability_AVAILABILITY_READY)

	jobID := h.submit("s19-gc-1", migratableBatchSubmission)

	// Gen 1 commit.
	o1 := w1.claimBatchV2(t).GetOffer()
	_, err := w1.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{Attempt: o1.Attempt})
	must(t, err)
	seg1Bytes, seg1SHA := buildBatchSegmentBytes(1, 100)
	seg1Name := checkpoint.SegmentFilename(o1.Attempt.AttemptId, 1, 1, 100)
	seg1Meta := checkpoint.Segment{File: seg1Name, StartID: 1, EndID: 100, Bytes: int64(len(seg1Bytes)), SHA256: seg1SHA}
	man1Bytes, man1SHA, proc1, tot1 := buildCanonicalManifest(t, jobID, o1.Attempt.AttemptId, w1.id, 1, 10000, []checkpoint.Segment{seg1Meta})

	up1, err := w1.client.BeginCheckpointUpload(rpcContext(), &pb.BeginCheckpointUploadRequest{
		Attempt:        o1.Attempt,
		ManifestDigest: man1SHA,
		ManifestSize:   uint64(len(man1Bytes)),
		Segments:       []*pb.CheckpointBlobDescriptor{{Name: seg1Name, Sha256: seg1SHA, Size: uint64(len(seg1Bytes))}},
	})
	must(t, err)
	uploadCheckpointBlobs(t, w1, o1.Attempt, up1.UploadId, up1.MissingBlobs, map[string][]byte{
		man1SHA: man1Bytes,
		seg1SHA: seg1Bytes,
	})
	c1Req := makeCommitReq(o1.Attempt, pb.PauseReason_PAUSE_REASON_OWNER_ACTIVITY, proc1, man1SHA, 1, tot1)
	c1Req.CheckpointUploadId = proto.String(up1.UploadId)
	c1Req.Portable = proto.Bool(true)
	c1, err := w1.client.CommitCheckpoint(rpcContext(), c1Req)
	must(t, err)

	// Open Store directly against the same DB and artifact volume to run VerifyStorageIntegrity & CleanupStorage.
	vol, err := artifact.OpenVolume(h.artifactDir)
	must(t, err)
	st, err := store.Open(ctx, h.dsn)
	must(t, err)
	defer st.Close()
	st.ConfigureStorage(store.StorageConfig{Volume: vol})

	v1, err := st.VerifyStorageIntegrity(ctx)
	must(t, err)
	equal(t, v1.CheckpointsVerified, 1)
	equal(t, v1.BlobsVerified, 2)

	// Cleanup while job is PAUSED with active current_checkpoint must protect C1!
	cs1, err := st.CleanupStorage(ctx, true)
	must(t, err)
	equal(t, cs1.CleanedCheckpoints, 0)
	equal(t, cs1.DeletedBlobs, 0)

	// Gen 2 reuses seg1 and adds seg2, superseding C1!
	w1.heartbeatBatchV2(t, pb.OperatingSystem_OPERATING_SYSTEM_LINUX, pb.Architecture_ARCHITECTURE_AMD64, pb.Availability_AVAILABILITY_READY)
	o2 := w1.claimBatchV2(t).GetOffer()
	_, err = w1.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{
		Attempt:            o2.Attempt,
		ResumeCheckpointId: proto.String(c1.Checkpoint.CheckpointId),
	})
	must(t, err)
	seg2Bytes, seg2SHA := buildBatchSegmentBytes(101, 200)
	seg2Name := checkpoint.SegmentFilename(o2.Attempt.AttemptId, 2, 101, 200)
	seg2Meta := checkpoint.Segment{File: seg2Name, StartID: 101, EndID: 200, Bytes: int64(len(seg2Bytes)), SHA256: seg2SHA}
	man2Bytes, man2SHA, proc2, tot2 := buildCanonicalManifest(t, jobID, o2.Attempt.AttemptId, w1.id, 2, 10000, []checkpoint.Segment{seg1Meta, seg2Meta})

	up2, err := w1.client.BeginCheckpointUpload(rpcContext(), &pb.BeginCheckpointUploadRequest{
		Attempt:        o2.Attempt,
		ManifestDigest: man2SHA,
		ManifestSize:   uint64(len(man2Bytes)),
		Segments: []*pb.CheckpointBlobDescriptor{
			{Name: seg1Name, Sha256: seg1SHA, Size: uint64(len(seg1Bytes))},
			{Name: seg2Name, Sha256: seg2SHA, Size: uint64(len(seg2Bytes))},
		},
	})
	must(t, err)
	uploadCheckpointBlobs(t, w1, o2.Attempt, up2.UploadId, up2.MissingBlobs, map[string][]byte{
		man2SHA: man2Bytes,
		seg2SHA: seg2Bytes,
	})
	c2Req := makeCommitReq(o2.Attempt, pb.PauseReason_PAUSE_REASON_OWNER_ACTIVITY, proc2, man2SHA, 2, tot2)
	c2Req.CheckpointUploadId = proto.String(up2.UploadId)
	c2Req.Portable = proto.Bool(true)
	c2, err := w1.client.CommitCheckpoint(rpcContext(), c2Req)
	must(t, err)

	// Cleanup reclaims superseded C1 (and unreferenced man1 blob) while preserving C2 (man2 + seg1 + seg2)!
	cs2, err := st.CleanupStorage(ctx, true)
	must(t, err)
	equal(t, cs2.CleanedCheckpoints, 1)
	equal(t, cs2.DeletedBlobs, 1) // only man1 deleted; seg1 still referenced by C2!

	v2, err := st.VerifyStorageIntegrity(ctx)
	must(t, err)
	equal(t, v2.CheckpointsVerified, 1)
	equal(t, v2.BlobsVerified, 3) // man2, seg1, seg2

	// Resume and complete job -> SUCCEEDED; CleanupStorage reclaims C2 and all 3 remaining blobs!
	w1.heartbeatBatchV2(t, pb.OperatingSystem_OPERATING_SYSTEM_LINUX, pb.Architecture_ARCHITECTURE_AMD64, pb.Availability_AVAILABILITY_READY)
	o3 := w1.claimBatchV2(t).GetOffer()
	_, err = w1.client.AcceptAttempt(rpcContext(), &pb.AcceptAttemptRequest{
		Attempt:            o3.Attempt,
		ResumeCheckpointId: proto.String(c2.Checkpoint.CheckpointId),
	})
	must(t, err)
	w1.report(t, result(o3.Attempt, 0, "done"))

	cs3, err := st.CleanupStorage(ctx, true)
	must(t, err)
	equal(t, cs3.CleanedCheckpoints, 1)
	equal(t, cs3.DeletedBlobs, 3)
	equal(t, h.count("SELECT count(*) FROM checkpoint_blobs"), 0)
	equal(t, h.count("SELECT count(*) FROM blobs"), 0)

	v3, err := st.VerifyStorageIntegrity(ctx)
	must(t, err)
	equal(t, v3.CheckpointsVerified, 0)
	equal(t, v3.BlobsVerified, 0)
}
