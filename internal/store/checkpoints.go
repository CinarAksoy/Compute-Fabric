package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"sort"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/artifact"
	"github.com/CinarAksoy/Compute-Fabric/internal/checkpoint"
	"github.com/CinarAksoy/Compute-Fabric/internal/identity"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var checkpointSegmentNamePattern = regexp.MustCompile(`^seg-A[1-9][0-9]{0,17}-g[1-9][0-9]*-[1-9][0-9]*-[1-9][0-9]*\.dat$`)

type checkpointSegmentRecord struct {
	Name   string `json:"name"`
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}

func loadMissingCheckpointBlobs(ctx context.Context, tx pgx.Tx, uploadID int64) ([]*pb.CheckpointMissingBlob, error) {
	rows, err := tx.Query(ctx, "SELECT sha256, size, confirmed_offset FROM checkpoint_upload_blobs WHERE upload_id=$1 AND published=false ORDER BY sha256", uploadID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	missing := []*pb.CheckpointMissingBlob{}
	for rows.Next() {
		var sha string
		var sz, off int64
		if err := rows.Scan(&sha, &sz, &off); err != nil {
			return nil, err
		}
		missing = append(missing, &pb.CheckpointMissingBlob{
			Sha256:          sha,
			Size:            uint64(sz),
			ConfirmedOffset: uint64(off),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return missing, nil
}

// BeginCheckpointUpload starts or idempotently replays a fenced durable
// checkpoint blob upload session for an active RUNNING or CHECKPOINTING attempt.
func (s *Store) BeginCheckpointUpload(ctx context.Context, w identity.Worker, r *pb.BeginCheckpointUploadRequest) (out *pb.BeginCheckpointUploadResponse, err error) {
	if s.storage.Volume == nil {
		return nil, status.Error(codes.Unavailable, "Artifact storage unavailable")
	}
	if r == nil || !scheduler.ValidSHA256(r.ManifestDigest) || r.ManifestSize < 1 || r.ManifestSize > checkpoint.MaxManifestBytes || len(r.Segments) > scheduler.MaxCheckpointSegments {
		return nil, scheduler.Invalid()
	}

	unique := map[string]int64{
		r.ManifestDigest: int64(r.ManifestSize),
	}
	seenNames := make(map[string]bool, len(r.Segments))
	segRecords := make([]checkpointSegmentRecord, 0, len(r.Segments))
	var segTotalBytes uint64
	for _, seg := range r.Segments {
		if seg == nil || !checkpointSegmentNamePattern.MatchString(seg.Name) || seenNames[seg.Name] ||
			!scheduler.ValidSHA256(seg.Sha256) || seg.Size == 0 || seg.Size > checkpoint.MaxSegmentBytes {
			return nil, scheduler.Invalid()
		}
		if segTotalBytes > scheduler.MaxCheckpointTotalBytes-seg.Size {
			return nil, scheduler.Invalid()
		}
		segTotalBytes += seg.Size
		if prevSz, ok := unique[seg.Sha256]; ok && prevSz != int64(seg.Size) {
			return nil, scheduler.Invalid()
		}
		unique[seg.Sha256] = int64(seg.Size)
		seenNames[seg.Name] = true
		segRecords = append(segRecords, checkpointSegmentRecord{
			Name:   seg.Name,
			SHA256: seg.Sha256,
			Size:   int64(seg.Size),
		})
	}
	sort.Slice(segRecords, func(i, j int) bool { return segRecords[i].Name < segRecords[j].Name })
	segmentsJSON, err := json.Marshal(segRecords)
	if err != nil {
		return nil, err
	}
	totalLogicalBytes := int64(r.ManifestSize) + int64(segTotalBytes)

	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		j, a, err := reference(ctx, tx, now, w, r.GetAttempt())
		if err != nil {
			return err
		}
		if a.State != "RUNNING" && a.State != "CHECKPOINTING" {
			return scheduler.Precondition()
		}
		spec, err := scheduler.ParseSpec(j.Spec)
		if err != nil {
			return err
		}
		if spec.Checkpoint == nil {
			return scheduler.Precondition()
		}

		// Idempotent replay on (attempt, manifest_digest).
		var uid, savedManifestSize, savedReusedBytes int64
		var savedReusedCount int
		var savedSegments []byte
		var state string
		var expiresAt time.Time
		qerr := tx.QueryRow(ctx, `SELECT id, manifest_size, segments_json, reused_blob_count, reused_bytes, state, expires_at
			FROM checkpoint_uploads WHERE attempt=$1 AND manifest_digest=$2`, a.ID, r.ManifestDigest).
			Scan(&uid, &savedManifestSize, &savedSegments, &savedReusedCount, &savedReusedBytes, &state, &expiresAt)
		if qerr == nil {
			if uint64(savedManifestSize) != r.ManifestSize || !bytes.Equal(savedSegments, segmentsJSON) {
				return scheduler.Conflict()
			}
			if state == "OPEN" && !now.Before(expiresAt) {
				if _, err := tx.Exec(ctx, "UPDATE checkpoint_uploads SET state='EXPIRED', reserved_bytes=0 WHERE id=$1", uid); err != nil {
					return err
				}
				return scheduler.Precondition()
			}
			if state != "OPEN" {
				return scheduler.Precondition()
			}
			missingBlobs, err := loadMissingCheckpointBlobs(ctx, tx, uid)
			if err != nil {
				return err
			}
			out = &pb.BeginCheckpointUploadResponse{
				UploadId:        ID("CU", uid),
				MissingBlobs:    missingBlobs,
				ReusedBlobCount: uint32(savedReusedCount),
				ReusedBytes:     uint64(savedReusedBytes),
				ChunkSizeBytes:  scheduler.MaxWorkerChunkBytes,
				ExpiresAt:       timestamppb.New(expiresAt),
				Replayed:        true,
			}
			return nil
		}
		if !errors.Is(qerr, pgx.ErrNoRows) {
			return qerr
		}

		// Deduplicate strictly within (owner, subject).
		digests := make([]string, 0, len(unique))
		for d := range unique {
			digests = append(digests, d)
		}
		sort.Strings(digests)

		existing := map[string]bool{}
		if len(digests) > 0 {
			rows, err := tx.Query(ctx, "SELECT sha256 FROM blobs WHERE owner=$1 AND subject=$2 AND sha256 = ANY($3)", j.Owner, j.Subject, digests)
			if err != nil {
				return err
			}
			for rows.Next() {
				var d string
				if err := rows.Scan(&d); err != nil {
					rows.Close()
					return err
				}
				existing[d] = true
			}
			rows.Close()
			if err := rows.Err(); err != nil {
				return err
			}
		}

		var missingDigests []string
		var reusedCount int
		var reusedBytes, neededBytes int64
		for _, d := range digests {
			sz := unique[d]
			if existing[d] {
				reusedCount++
				reusedBytes += sz
			} else {
				missingDigests = append(missingDigests, d)
				neededBytes += sz
			}
		}

		if err := s.checkQuota(ctx, tx, now, j.Owner, j.Subject, neededBytes); err != nil {
			if errors.Is(err, ErrQuotaExceeded) {
				traceStr := ""
				if j.TraceID != nil {
					traceStr = *j.TraceID
				}
				recordAuditEvent(ctx, tx, now, AuditInput{
					ActorType: "worker", Owner: j.Owner, Subject: j.Subject,
					Action: "checkpoint.upload_begin", ResourceID: ID("J", j.ID), Outcome: "quota_exceeded",
					Detail: ID("A", a.ID), SessionID: j.SessionID, TraceID: traceStr,
				})
				return status.Error(codes.ResourceExhausted, "Checkpoint storage quota exceeded")
			}
			return err
		}

		expiresAt = now.Add(s.storage.CheckpointTTL)
		if err := tx.QueryRow(ctx, `INSERT INTO checkpoint_uploads(
			job,attempt,owner,subject,manifest_digest,manifest_size,segments_json,
			total_bytes,reused_blob_count,reused_bytes,reserved_bytes,state,created_at,expires_at
		) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'OPEN',$12,$13) RETURNING id`,
			j.ID, a.ID, j.Owner, j.Subject, r.ManifestDigest, int64(r.ManifestSize), segmentsJSON,
			totalLogicalBytes, reusedCount, reusedBytes, neededBytes, now, expiresAt,
		).Scan(&uid); err != nil {
			return err
		}

		missingResp := make([]*pb.CheckpointMissingBlob, 0, len(missingDigests))
		for _, d := range missingDigests {
			sz := unique[d]
			stageKey, err := artifact.NewKey()
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO checkpoint_upload_blobs(upload_id,sha256,size,staging_key,confirmed_offset,published)
				VALUES($1,$2,$3,$4,0,false)`, uid, d, sz, stageKey); err != nil {
				return err
			}
			missingResp = append(missingResp, &pb.CheckpointMissingBlob{
				Sha256:          d,
				Size:            uint64(sz),
				ConfirmedOffset: 0,
			})
		}

		out = &pb.BeginCheckpointUploadResponse{
			UploadId:        ID("CU", uid),
			MissingBlobs:    missingResp,
			ReusedBlobCount: uint32(reusedCount),
			ReusedBytes:     uint64(reusedBytes),
			ChunkSizeBytes:  scheduler.MaxWorkerChunkBytes,
			ExpiresAt:       timestamppb.New(expiresAt),
			Replayed:        false,
		}
		return nil
	})
	return
}

// WriteCheckpointBlobChunk streams a bounded chunk (<= 32 KiB) of a missing
// durable checkpoint blob and publishes it into content-addressed storage once complete.
func (s *Store) WriteCheckpointBlobChunk(ctx context.Context, w identity.Worker, r *pb.WriteCheckpointBlobChunkRequest) (out *pb.WriteCheckpointBlobChunkResponse, err error) {
	if s.storage.Volume == nil {
		return nil, status.Error(codes.Unavailable, "Artifact storage unavailable")
	}
	if r == nil || !scheduler.ValidSHA256(r.Sha256) || uint32(len(r.Data)) > scheduler.MaxWorkerChunkBytes {
		return nil, scheduler.Invalid()
	}
	uid, err := scheduler.ParseCheckpointUploadID(r.UploadId)
	if err != nil {
		return nil, err
	}

	var owner, subject, stageKey string
	var expectedSize, confirmed int64
	var published bool
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		j, a, err := reference(ctx, tx, now, w, r.GetAttempt())
		if err != nil {
			return err
		}
		if a.State != "RUNNING" && a.State != "CHECKPOINTING" {
			return scheduler.Precondition()
		}
		var state string
		var expiresAt time.Time
		if err := tx.QueryRow(ctx, "SELECT owner, subject, state, expires_at FROM checkpoint_uploads WHERE id=$1 AND attempt=$2 AND job=$3", uid, a.ID, j.ID).
			Scan(&owner, &subject, &state, &expiresAt); err != nil {
			return rowError(err)
		}
		if state == "EXPIRED" || (state == "OPEN" && !now.Before(expiresAt)) {
			if state == "OPEN" {
				_, _ = tx.Exec(ctx, "UPDATE checkpoint_uploads SET state='EXPIRED', reserved_bytes=0 WHERE id=$1", uid)
			}
			return scheduler.Precondition()
		}
		if state != "OPEN" {
			return scheduler.Precondition()
		}
		if err := tx.QueryRow(ctx, "SELECT staging_key, size, confirmed_offset, published FROM checkpoint_upload_blobs WHERE upload_id=$1 AND sha256=$2", uid, r.Sha256).
			Scan(&stageKey, &expectedSize, &confirmed, &published); err != nil {
			return rowError(err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	if published {
		if r.Offset > uint64(expectedSize) || uint64(len(r.Data)) > uint64(expectedSize)-r.Offset {
			return nil, scheduler.Conflict()
		}
		if len(r.Data) > 0 {
			var storageKey string
			var unpin func()
			err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
				if err := tx.QueryRow(ctx, "SELECT storage_key FROM blobs WHERE owner=$1 AND subject=$2 AND sha256=$3", owner, subject, r.Sha256).Scan(&storageKey); err != nil {
					return err
				}
				unpin = s.storage.Volume.Pin(storageKey)
				return nil
			})
			if err != nil {
				return nil, err
			}
			existing, _, rerr := s.storage.Volume.ReadBlobChunk(storageKey, int64(r.Offset), len(r.Data))
			unpin()
			if rerr != nil || !bytes.Equal(existing, r.Data) {
				return nil, scheduler.Conflict()
			}
		}
		return &pb.WriteCheckpointBlobChunkResponse{
			UploadId:        ID("CU", uid),
			Sha256:          r.Sha256,
			ConfirmedOffset: uint64(expectedSize),
			Complete:        true,
		}, nil
	}

	if r.Offset > uint64(expectedSize) {
		return nil, scheduler.Invalid()
	}
	if r.Offset > uint64(confirmed) {
		return nil, scheduler.Precondition()
	}

	newConfirmed, werr := s.storage.Volume.WriteStageChunk(stageKey, int64(r.Offset), confirmed, expectedSize, bytes.NewReader(r.Data), int64(scheduler.MaxWorkerChunkBytes))
	if werr != nil {
		if errors.Is(werr, artifact.ErrOffsetConflict) {
			return nil, scheduler.Conflict()
		}
		if errors.Is(werr, artifact.ErrSizeExceeded) {
			return nil, scheduler.Invalid()
		}
		return nil, werr
	}

	var storageKey string
	completed := newConfirmed == expectedSize
	if completed {
		storageKey, err = artifact.NewKey()
		if err != nil {
			return nil, err
		}
		if perr := s.storage.Volume.VerifyAndPublishStage(stageKey, storageKey, expectedSize, r.Sha256); perr != nil {
			if errors.Is(perr, artifact.ErrIntegrity) {
				_ = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
					_, e := tx.Exec(ctx, "UPDATE checkpoint_upload_blobs SET confirmed_offset=0 WHERE upload_id=$1 AND sha256=$2 AND published=false", uid, r.Sha256)
					return e
				})
				return nil, status.Error(codes.InvalidArgument, "Checkpoint blob failed integrity verification")
			}
			return nil, perr
		}
	}

	removeDuplicateBlob := false
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		j, a, err := reference(ctx, tx, now, w, r.GetAttempt())
		if err != nil {
			removeDuplicateBlob = completed
			return err
		}
		if a.State != "RUNNING" && a.State != "CHECKPOINTING" {
			removeDuplicateBlob = completed
			return scheduler.Precondition()
		}
		var state string
		var expiresAt time.Time
		if err := tx.QueryRow(ctx, "SELECT state, expires_at FROM checkpoint_uploads WHERE id=$1 AND attempt=$2 AND job=$3", uid, a.ID, j.ID).
			Scan(&state, &expiresAt); err != nil {
			removeDuplicateBlob = completed
			return rowError(err)
		}
		if state == "EXPIRED" || (state == "OPEN" && !now.Before(expiresAt)) {
			removeDuplicateBlob = completed
			if state == "OPEN" {
				_, _ = tx.Exec(ctx, "UPDATE checkpoint_uploads SET state='EXPIRED', reserved_bytes=0 WHERE id=$1", uid)
			}
			return scheduler.Precondition()
		}
		if state != "OPEN" {
			removeDuplicateBlob = completed
			return scheduler.Precondition()
		}
		if completed {
			tag, err := tx.Exec(ctx, `INSERT INTO blobs(owner,subject,sha256,size,storage_key,created_at)
				VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT (owner, subject, sha256) DO NOTHING`,
				owner, subject, r.Sha256, expectedSize, storageKey, now)
			if err != nil {
				removeDuplicateBlob = true
				return err
			}
			if tag.RowsAffected() == 0 {
				removeDuplicateBlob = true
			}
			var wasPublished bool
			if err := tx.QueryRow(ctx, "SELECT published FROM checkpoint_upload_blobs WHERE upload_id=$1 AND sha256=$2", uid, r.Sha256).Scan(&wasPublished); err != nil {
				return err
			}
			if !wasPublished {
				if _, err := tx.Exec(ctx, "UPDATE checkpoint_upload_blobs SET confirmed_offset=$1, published=true WHERE upload_id=$2 AND sha256=$3", expectedSize, uid, r.Sha256); err != nil {
					return err
				}
				if _, err := tx.Exec(ctx, "UPDATE checkpoint_uploads SET reserved_bytes = GREATEST(0, reserved_bytes - $1) WHERE id=$2", expectedSize, uid); err != nil {
					return err
				}
			}
		} else {
			if _, err := tx.Exec(ctx, "UPDATE checkpoint_upload_blobs SET confirmed_offset = GREATEST(confirmed_offset, $1) WHERE upload_id=$2 AND sha256=$3 AND published=false", newConfirmed, uid, r.Sha256); err != nil {
				return err
			}
		}
		return nil
	})
	if removeDuplicateBlob && storageKey != "" {
		s.storage.Volume.RemoveBlob(storageKey)
	}
	if err != nil {
		return nil, err
	}
	return &pb.WriteCheckpointBlobChunkResponse{
		UploadId:        ID("CU", uid),
		Sha256:          r.Sha256,
		ConfirmedOffset: uint64(newConfirmed),
		Complete:        completed,
	}, nil
}

// ReadCheckpointManifest returns durable checkpoint metadata, inline manifest
// JSON (when <= 49152 bytes), and sorted segment blob descriptors for an
// OFFERED or RUNNING attempt authorized to resume that checkpoint.
func (s *Store) ReadCheckpointManifest(ctx context.Context, w identity.Worker, r *pb.ReadCheckpointManifestRequest) (out *pb.ReadCheckpointManifestResponse, err error) {
	if s.storage.Volume == nil {
		return nil, status.Error(codes.Unavailable, "Artifact storage unavailable")
	}
	if r == nil {
		return nil, scheduler.Invalid()
	}
	reqCPID, err := scheduler.ParseID(r.CheckpointId, 'C')
	if err != nil {
		return nil, err
	}

	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		j, a, err := reference(ctx, tx, now, w, r.GetAttempt())
		if err != nil {
			return err
		}
		if a.State != "OFFERED" && a.State != "RUNNING" {
			return scheduler.Precondition()
		}
		if a.ResumeCheckpoint == nil || *a.ResumeCheckpoint != reqCPID {
			return scheduler.Denied()
		}
		cp, err := loadCheckpoint(ctx, tx, reqCPID)
		if err != nil {
			return rowError(err)
		}
		if cp.Job != j.ID {
			return scheduler.Denied()
		}
		if cp.StorageMode != "DURABLE_CONTROLLER" {
			return scheduler.Precondition()
		}

		rows, err := tx.Query(ctx, `SELECT cb.name, cb.kind, cb.sha256, b.size
			FROM checkpoint_blobs cb
			JOIN blobs b ON b.owner = cb.owner AND b.subject = cb.subject AND b.sha256 = cb.sha256
			WHERE cb.checkpoint_id = $1
			ORDER BY cb.name ASC`, reqCPID)
		if err != nil {
			return err
		}
		defer rows.Close()

		var manifestSize int64
		hasManifestBlob := false
		segments := []*pb.CheckpointBlobDescriptor{}
		for rows.Next() {
			var name, kind, sha string
			var sz int64
			if err := rows.Scan(&name, &kind, &sha, &sz); err != nil {
				return err
			}
			if kind == "MANIFEST" && name == "manifest" {
				if sha != cp.ManifestDigest {
					return status.Error(codes.Internal, "Checkpoint manifest digest mismatch")
				}
				manifestSize = sz
				hasManifestBlob = true
				continue
			}
			if kind == "SEGMENT" {
				segments = append(segments, &pb.CheckpointBlobDescriptor{
					Name:   name,
					Sha256: sha,
					Size:   uint64(sz),
				})
			}
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if !hasManifestBlob {
			return scheduler.Precondition()
		}

		resp := &pb.ReadCheckpointManifestResponse{
			CheckpointId:   ID("C", cp.ID),
			ManifestDigest: cp.ManifestDigest,
			ManifestSize:   uint64(manifestSize),
			Segments:       segments,
		}
		if len(cp.ManifestJSON) > 0 && len(cp.ManifestJSON) <= scheduler.MaxInlineCheckpointManifestBytes {
			resp.ManifestJson = cp.ManifestJSON
		}
		out = resp
		return nil
	})
	return
}

// ReadCheckpointBlobChunk streams a bounded chunk (<= 32 KiB) of a durable
// checkpoint manifest or segment blob for an OFFERED or RUNNING attempt.
func (s *Store) ReadCheckpointBlobChunk(ctx context.Context, w identity.Worker, r *pb.ReadCheckpointBlobChunkRequest) (out *pb.ReadCheckpointBlobChunkResponse, err error) {
	if s.storage.Volume == nil {
		return nil, status.Error(codes.Unavailable, "Artifact storage unavailable")
	}
	if r == nil || !scheduler.ValidSHA256(r.Sha256) || r.MaxBytes == 0 || r.MaxBytes > scheduler.MaxWorkerChunkBytes {
		return nil, scheduler.Invalid()
	}
	reqCPID, err := scheduler.ParseID(r.CheckpointId, 'C')
	if err != nil {
		return nil, err
	}

	var storageKey string
	var blobSize int64
	var unpin func()
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		j, a, err := reference(ctx, tx, now, w, r.GetAttempt())
		if err != nil {
			return err
		}
		if a.State != "OFFERED" && a.State != "RUNNING" {
			return scheduler.Precondition()
		}
		if a.ResumeCheckpoint == nil || *a.ResumeCheckpoint != reqCPID {
			return scheduler.Denied()
		}
		if err := tx.QueryRow(ctx, `SELECT b.storage_key, b.size
			FROM checkpoint_blobs cb
			JOIN checkpoints c ON c.id = cb.checkpoint_id
			JOIN blobs b ON b.owner = cb.owner AND b.subject = cb.subject AND b.sha256 = cb.sha256
			WHERE cb.checkpoint_id = $1 AND c.job = $2 AND c.storage_mode = 'DURABLE_CONTROLLER' AND cb.sha256 = $3
			LIMIT 1`, reqCPID, j.ID, r.Sha256).Scan(&storageKey, &blobSize); err != nil {
			return rowError(err)
		}
		unpin = s.storage.Volume.Pin(storageKey)
		return nil
	})
	if err != nil {
		return nil, err
	}
	defer unpin()

	if r.Offset > uint64(blobSize) {
		return nil, scheduler.Invalid()
	}
	data, total, rerr := s.storage.Volume.ReadBlobChunk(storageKey, int64(r.Offset), int(r.MaxBytes))
	if rerr != nil {
		if errors.Is(rerr, artifact.ErrOffsetConflict) {
			return nil, scheduler.Invalid()
		}
		return nil, status.Error(codes.Internal, "Failed reading checkpoint blob")
	}
	if total != blobSize {
		return nil, status.Error(codes.Internal, "Checkpoint blob size mismatch")
	}
	nextOff := r.Offset + uint64(len(data))
	return &pb.ReadCheckpointBlobChunkResponse{
		Data:       data,
		Offset:     r.Offset,
		NextOffset: nextOff,
		TotalSize:  uint64(total),
		Eof:        nextOff >= uint64(total),
	}, nil
}

type preparedDurableCheckpoint struct {
	uploadID     int64
	manifestJSON []byte
	manifestSHA  string
	manifestSize int64
	segments     []checkpoint.Segment
	portable     bool
	expiresAt    time.Time
	blobCount    int32
	durableBytes int64
}

// prepareDurableCheckpointOnCommit validates the uploaded durable checkpoint
// manifest and all referenced blobs inside CommitCheckpoint's advisory-locked
// transaction before inserting the checkpoint row.
func (s *Store) prepareDurableCheckpointOnCommit(ctx context.Context, tx pgx.Tx, now time.Time, j Job, a Attempt, deviceID int64, nextGen uint32, r *pb.CommitCheckpointRequest) (*preparedDurableCheckpoint, error) {
	if s.storage.Volume == nil {
		return nil, status.Error(codes.Unavailable, "Artifact storage unavailable")
	}
	uploadID, err := scheduler.ParseCheckpointUploadID(r.GetCheckpointUploadId())
	if err != nil {
		return nil, err
	}

	var upJob, upAttempt, manifestSize int64
	var upOwner, upSubject, upManifestDigest, state string
	var segmentsJSON []byte
	var expiresAt time.Time
	if err := tx.QueryRow(ctx, `SELECT job, attempt, owner, subject, manifest_digest, manifest_size, segments_json, state, expires_at
		FROM checkpoint_uploads WHERE id=$1`, uploadID).
		Scan(&upJob, &upAttempt, &upOwner, &upSubject, &upManifestDigest, &manifestSize, &segmentsJSON, &state, &expiresAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, scheduler.Precondition()
		}
		return nil, err
	}
	if upJob != j.ID || upAttempt != a.ID || upOwner != j.Owner || upSubject != j.Subject {
		return nil, scheduler.Denied()
	}
	if state == "EXPIRED" || (state == "OPEN" && !now.Before(expiresAt)) {
		if state == "OPEN" {
			_, _ = tx.Exec(ctx, "UPDATE checkpoint_uploads SET state='EXPIRED', reserved_bytes=0 WHERE id=$1", uploadID)
		}
		return nil, scheduler.Precondition()
	}
	if state != "OPEN" {
		return nil, scheduler.Precondition()
	}
	if upManifestDigest != r.Manifest.ManifestDigest {
		return nil, scheduler.Invalid()
	}

	var unpublished int
	if err := tx.QueryRow(ctx, "SELECT count(*) FROM checkpoint_upload_blobs WHERE upload_id=$1 AND published=false", uploadID).Scan(&unpublished); err != nil {
		return nil, err
	}
	if unpublished > 0 {
		return nil, scheduler.Precondition()
	}

	// Verify manifest blob exists in (owner, subject) and read canonical JSON.
	var manifestStorageKey string
	var manifestBlobSize int64
	if err := tx.QueryRow(ctx, "SELECT storage_key, size FROM blobs WHERE owner=$1 AND subject=$2 AND sha256=$3", j.Owner, j.Subject, upManifestDigest).
		Scan(&manifestStorageKey, &manifestBlobSize); err != nil {
		return nil, scheduler.Precondition()
	}
	if manifestBlobSize != manifestSize || manifestBlobSize < 1 || manifestBlobSize > checkpoint.MaxManifestBytes {
		return nil, status.Error(codes.InvalidArgument, "Checkpoint manifest blob size mismatch")
	}
	pf, actualSize, oerr := s.storage.Volume.OpenBlob(manifestStorageKey)
	if oerr != nil {
		return nil, status.Error(codes.Internal, "Checkpoint manifest blob missing on volume")
	}
	manifestBytes, rerr := io.ReadAll(io.LimitReader(pf, checkpoint.MaxManifestBytes+1))
	_ = pf.Close()
	if rerr != nil || actualSize != manifestBlobSize || int64(len(manifestBytes)) != manifestBlobSize {
		return nil, status.Error(codes.Internal, "Failed reading checkpoint manifest blob")
	}
	sum := sha256.Sum256(manifestBytes)
	if hex.EncodeToString(sum[:]) != r.Manifest.ManifestDigest {
		return nil, status.Error(codes.InvalidArgument, "Checkpoint manifest SHA-256 mismatch")
	}

	var parsed checkpoint.Manifest
	dec := json.NewDecoder(bytes.NewReader(manifestBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&parsed); err != nil {
		return nil, scheduler.Invalid()
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return nil, scheduler.Invalid()
	}

	// Verify manifest metadata matches CommitCheckpointRequest and current attempt.
	if parsed.FormatVersion != r.Manifest.FormatVersion ||
		parsed.RuntimeVersion != r.Manifest.RuntimeVersion ||
		parsed.JobID != ID("J", j.ID) ||
		parsed.SourceAttemptID != ID("A", a.ID) ||
		parsed.DeviceID != ID("W", deviceID) ||
		parsed.Generation != nextGen ||
		parsed.ProcessedRecords != r.Manifest.ProcessedRecords ||
		parsed.TotalRecords != r.Manifest.TotalRecords ||
		parsed.InputDigest != r.Manifest.InputDigest ||
		uint32(len(parsed.Segments)) != r.Manifest.SegmentCount {
		return nil, scheduler.Invalid()
	}

	var declaredSegs []checkpointSegmentRecord
	if err := json.Unmarshal(segmentsJSON, &declaredSegs); err != nil {
		return nil, err
	}
	declaredByName := make(map[string]checkpointSegmentRecord, len(declaredSegs))
	for _, ds := range declaredSegs {
		declaredByName[ds.Name] = ds
	}
	if len(parsed.Segments) != len(declaredByName) {
		return nil, scheduler.Invalid()
	}

	// Verify contiguous segment coverage, total bytes, declared upload match,
	// and presence of every segment blob in (owner, subject) and on disk.
	var expectedStart uint64 = 1
	var segBytesSum int64
	seenFiles := make(map[string]bool, len(parsed.Segments))
	for _, seg := range parsed.Segments {
		if !checkpointSegmentNamePattern.MatchString(seg.File) || seenFiles[seg.File] ||
			!scheduler.ValidSHA256(seg.SHA256) || seg.Bytes <= 0 || seg.Bytes > checkpoint.MaxSegmentBytes {
			return nil, scheduler.Invalid()
		}
		if seg.StartID != expectedStart || seg.EndID < seg.StartID || seg.EndID > parsed.TotalRecords {
			return nil, scheduler.Invalid()
		}
		seenFiles[seg.File] = true
		decl, ok := declaredByName[seg.File]
		if !ok || decl.SHA256 != seg.SHA256 || decl.Size != seg.Bytes {
			return nil, scheduler.Invalid()
		}
		var segStorageKey string
		var dbSegSize int64
		if err := tx.QueryRow(ctx, "SELECT storage_key, size FROM blobs WHERE owner=$1 AND subject=$2 AND sha256=$3", j.Owner, j.Subject, seg.SHA256).
			Scan(&segStorageKey, &dbSegSize); err != nil {
			return nil, scheduler.Precondition()
		}
		if dbSegSize != seg.Bytes {
			return nil, status.Error(codes.InvalidArgument, "Checkpoint segment blob size mismatch")
		}
		spf, actualSegSize, serr := s.storage.Volume.OpenBlob(segStorageKey)
		if serr != nil || actualSegSize != seg.Bytes {
			if spf != nil {
				_ = spf.Close()
			}
			return nil, status.Error(codes.Internal, "Checkpoint segment blob missing on volume")
		}
		_ = spf.Close()
		segBytesSum += seg.Bytes
		expectedStart = seg.EndID + 1
	}
	if parsed.ProcessedRecords == 0 {
		if len(parsed.Segments) != 0 || r.Manifest.TotalBytes != 0 {
			return nil, scheduler.Invalid()
		}
	} else {
		if len(parsed.Segments) == 0 || expectedStart-1 != parsed.ProcessedRecords || uint64(segBytesSum) != r.Manifest.TotalBytes {
			return nil, scheduler.Invalid()
		}
	}

	cpExpires := now.Add(s.storage.CheckpointTTL)
	return &preparedDurableCheckpoint{
		uploadID:     uploadID,
		manifestJSON: manifestBytes,
		manifestSHA:  upManifestDigest,
		manifestSize: manifestBlobSize,
		segments:     parsed.Segments,
		portable:     r.GetPortable(),
		expiresAt:    cpExpires,
		blobCount:    int32(1 + len(parsed.Segments)),
		durableBytes: manifestBlobSize + segBytesSum,
	}, nil
}

// attachDurableCheckpointOnCommit links the verified manifest and segment blobs
// to the newly inserted checkpoint row and marks the upload COMMITTED.
func attachDurableCheckpointOnCommit(ctx context.Context, tx pgx.Tx, cpID int64, owner, subject string, p *preparedDurableCheckpoint) error {
	if _, err := tx.Exec(ctx, `INSERT INTO checkpoint_blobs(checkpoint_id,owner,subject,name,kind,sha256,size)
		VALUES($1,$2,$3,'manifest','MANIFEST',$4,$5)`,
		cpID, owner, subject, p.manifestSHA, p.manifestSize); err != nil {
		return err
	}
	for _, seg := range p.segments {
		if _, err := tx.Exec(ctx, `INSERT INTO checkpoint_blobs(checkpoint_id,owner,subject,name,kind,sha256,size)
			VALUES($1,$2,$3,$4,'SEGMENT',$5,$6)`,
			cpID, owner, subject, seg.File, seg.SHA256, seg.Bytes); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(ctx, "UPDATE checkpoint_uploads SET state='COMMITTED', checkpoint_id=$1, reserved_bytes=0 WHERE id=$2", cpID, p.uploadID); err != nil {
		return err
	}
	return nil
}

// cleanupCheckpointStorage expires abandoned checkpoint uploads and garbage-collects
// checkpoint_blobs links for superseded, terminal-job, or expired durable checkpoints
// while protecting checkpoints referenced by active attempts or active/paused jobs.
func (s *Store) cleanupCheckpointStorage(ctx context.Context, tx pgx.Tx, now time.Time, stagesToRemove *[]string, stats *CleanupStats) error {
	// 1. Expire stale or terminal-attempt OPEN checkpoint uploads.
	rows, err := tx.Query(ctx, `SELECT cub.staging_key
		FROM checkpoint_upload_blobs cub
		JOIN checkpoint_uploads cu ON cu.id = cub.upload_id
		LEFT JOIN attempts a ON a.id = cu.attempt
		WHERE cu.state = 'OPEN' AND cub.published = false
		  AND (cu.expires_at <= $1 OR a.state NOT IN ('OFFERED','RUNNING','CHECKPOINTING'))`, now)
	if err != nil {
		return err
	}
	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			rows.Close()
			return err
		}
		*stagesToRemove = append(*stagesToRemove, k)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE checkpoint_uploads cu SET state='EXPIRED', reserved_bytes=0
		FROM attempts a
		WHERE cu.attempt = a.id
		  AND cu.state = 'OPEN'
		  AND (cu.expires_at <= $1 OR a.state NOT IN ('OFFERED','RUNNING','CHECKPOINTING'))`, now)
	if err != nil {
		return err
	}
	stats.ExpiredCheckpointUploads = int(tag.RowsAffected())

	// 2. Garbage-collect checkpoint_blobs and clear manifest_json for superseded,
	// terminal-job, or expired durable checkpoints that are not actively referenced.
	cpRows, err := tx.Query(ctx, `SELECT c.id
		FROM checkpoints c
		JOIN jobs j ON j.id = c.job
		WHERE c.storage_mode = 'DURABLE_CONTROLLER'
		  AND (c.manifest_json IS NOT NULL OR EXISTS (SELECT 1 FROM checkpoint_blobs cb WHERE cb.checkpoint_id = c.id))
		  AND (
		      j.current_checkpoint IS DISTINCT FROM c.id
		      OR j.state IN ('SUCCEEDED','FAILED','LOST','CANCELLED')
		      OR (c.expires_at IS NOT NULL AND c.expires_at <= $1)
		  )
		  AND NOT EXISTS (
		      SELECT 1 FROM attempts a
		      WHERE a.resume_checkpoint = c.id
		        AND a.state IN ('OFFERED','RUNNING','CHECKPOINTING')
		  )
		  AND NOT (
		      j.current_checkpoint = c.id
		      AND j.state IN ('QUEUED','LEASED','RUNNING','CHECKPOINTING','PAUSED')
		  )`, now)
	if err != nil {
		return err
	}
	var cpIDs []int64
	for cpRows.Next() {
		var id int64
		if err := cpRows.Scan(&id); err != nil {
			cpRows.Close()
			return err
		}
		cpIDs = append(cpIDs, id)
	}
	cpRows.Close()
	if err := cpRows.Err(); err != nil {
		return err
	}

	for _, cpID := range cpIDs {
		// Skip if any blob of this checkpoint is currently pinned by an active reader.
		keyRows, err := tx.Query(ctx, `SELECT DISTINCT b.storage_key
			FROM checkpoint_blobs cb
			JOIN blobs b ON b.owner = cb.owner AND b.subject = cb.subject AND b.sha256 = cb.sha256
			WHERE cb.checkpoint_id = $1`, cpID)
		if err != nil {
			return err
		}
		pinned := false
		for keyRows.Next() {
			var k string
			if err := keyRows.Scan(&k); err != nil {
				keyRows.Close()
				return err
			}
			if s.storage.Volume.IsPinned(k) {
				pinned = true
			}
		}
		keyRows.Close()
		if err := keyRows.Err(); err != nil {
			return err
		}
		if pinned {
			stats.SkippedPinnedBlobs++
			continue
		}
		if _, err := tx.Exec(ctx, "DELETE FROM checkpoint_blobs WHERE checkpoint_id=$1", cpID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "UPDATE checkpoints SET manifest_json=NULL WHERE id=$1", cpID); err != nil {
			return err
		}
		stats.CleanedCheckpoints++
	}
	return nil
}

// collectOpenCheckpointUploadBlobs returns the set of (owner, subject, sha256)
// keys currently referenced by OPEN checkpoint_uploads (including reused blobs)
// so blob GC never deletes a blob an open checkpoint upload expects to commit.
func collectOpenCheckpointUploadBlobs(ctx context.Context, tx pgx.Tx) (map[string]bool, error) {
	protected := map[string]bool{}
	rows, err := tx.Query(ctx, "SELECT owner, subject, manifest_digest, segments_json FROM checkpoint_uploads WHERE state='OPEN'")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var owner, subject, manifestDigest string
		var segJSON []byte
		if err := rows.Scan(&owner, &subject, &manifestDigest, &segJSON); err != nil {
			return nil, err
		}
		protected[owner+"\x00"+subject+"\x00"+manifestDigest] = true
		var segs []checkpointSegmentRecord
		if json.Unmarshal(segJSON, &segs) == nil {
			for _, seg := range segs {
				protected[owner+"\x00"+subject+"\x00"+seg.SHA256] = true
			}
		}
	}
	return protected, rows.Err()
}

type checkpointBlobVerifyRow struct {
	checkpointID int64
	storageKey   string
	size         int64
	sha256       string
}

func collectCheckpointBlobsForVerify(ctx context.Context, tx pgx.Tx) ([]checkpointBlobVerifyRow, error) {
	rows, err := tx.Query(ctx, `SELECT cb.checkpoint_id, cb.size, b.size, b.storage_key, cb.sha256
		FROM checkpoint_blobs cb
		LEFT JOIN blobs b ON b.owner = cb.owner AND b.subject = cb.subject AND b.sha256 = cb.sha256
		ORDER BY cb.checkpoint_id, cb.name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []checkpointBlobVerifyRow
	for rows.Next() {
		var cpID, cbSize int64
		var bSize *int64
		var key *string
		var sha string
		if err := rows.Scan(&cpID, &cbSize, &bSize, &key, &sha); err != nil {
			return nil, err
		}
		if bSize == nil || key == nil || *bSize != cbSize {
			return nil, ErrIntegrity
		}
		out = append(out, checkpointBlobVerifyRow{
			checkpointID: cpID,
			storageKey:   *key,
			size:         cbSize,
			sha256:       sha,
		})
	}
	return out, rows.Err()
}
