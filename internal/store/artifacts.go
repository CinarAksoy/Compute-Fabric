package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/artifact"
	"github.com/CinarAksoy/Compute-Fabric/internal/identity"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/workspace"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	ErrExpired            = errors.New("resource has expired")
	ErrQuotaExceeded      = errors.New("storage quota exceeded")
	ErrOffsetConflict     = errors.New("upload offset conflict")
	ErrIntegrity          = errors.New("content integrity verification failed")
	ErrStorageUnavailable = errors.New("artifact storage is not configured")
)

func recordAudit(ctx context.Context, tx pgx.Tx, now time.Time, actorType, owner, subject, action, resourceID, outcome, detail string) {
	var d *string
	if detail != "" {
		if len(detail) > 256 {
			detail = detail[:256]
		}
		d = &detail
	}
	_, _ = tx.Exec(ctx, `INSERT INTO audit_events(occurred_at,actor_type,owner,subject,action,resource_id,outcome,detail)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, now, actorType, owner, subject, action, resourceID, outcome, d)
}

func (s *Store) checkQuota(ctx context.Context, tx pgx.Tx, now time.Time, owner, subject string, additional int64) error {
	if additional <= 0 {
		return nil
	}
	var subjectBlobs, subjectUp, subjectArt, subjectCP int64
	if err := tx.QueryRow(ctx, "SELECT COALESCE(SUM(size),0) FROM blobs WHERE owner=$1 AND subject=$2", owner, subject).Scan(&subjectBlobs); err != nil {
		return err
	}
	if err := tx.QueryRow(ctx, "SELECT COALESCE(SUM(reserved_bytes),0) FROM upload_sessions WHERE owner=$1 AND subject=$2 AND state='OPEN' AND expires_at > $3", owner, subject, now).Scan(&subjectUp); err != nil {
		return err
	}
	if err := tx.QueryRow(ctx, "SELECT COALESCE(SUM(size),0) FROM artifact_uploads WHERE owner=$1 AND subject=$2 AND state IN ('OPEN','STAGED') AND expires_at > $3", owner, subject, now).Scan(&subjectArt); err != nil {
		return err
	}
	if err := tx.QueryRow(ctx, "SELECT COALESCE(SUM(reserved_bytes),0) FROM checkpoint_uploads WHERE owner=$1 AND subject=$2 AND state='OPEN' AND expires_at > $3", owner, subject, now).Scan(&subjectCP); err != nil {
		return err
	}
	if subjectBlobs+subjectUp+subjectArt+subjectCP+additional > s.storage.SubjectQuotaBytes {
		return ErrQuotaExceeded
	}
	var globalBlobs, globalUp, globalArt, globalCP int64
	if err := tx.QueryRow(ctx, "SELECT COALESCE(SUM(size),0) FROM blobs").Scan(&globalBlobs); err != nil {
		return err
	}
	if err := tx.QueryRow(ctx, "SELECT COALESCE(SUM(reserved_bytes),0) FROM upload_sessions WHERE state='OPEN' AND expires_at > $1", now).Scan(&globalUp); err != nil {
		return err
	}
	if err := tx.QueryRow(ctx, "SELECT COALESCE(SUM(size),0) FROM artifact_uploads WHERE state IN ('OPEN','STAGED') AND expires_at > $1", now).Scan(&globalArt); err != nil {
		return err
	}
	if err := tx.QueryRow(ctx, "SELECT COALESCE(SUM(reserved_bytes),0) FROM checkpoint_uploads WHERE state='OPEN' AND expires_at > $1", now).Scan(&globalCP); err != nil {
		return err
	}
	if globalBlobs+globalUp+globalArt+globalCP+additional > s.storage.GlobalBudgetBytes {
		return ErrQuotaExceeded
	}
	return nil
}

type MissingBlob struct {
	SHA256          string `json:"sha256"`
	Size            int64  `json:"size"`
	ConfirmedOffset int64  `json:"confirmed_offset"`
}

type UploadSessionView struct {
	SessionID       string        `json:"session_id"`
	State           string        `json:"state"`
	ManifestDigest  string        `json:"manifest_digest"`
	SnapshotID      string        `json:"snapshot_id,omitempty"`
	Replayed        bool          `json:"replayed"`
	ExpiresAt       time.Time     `json:"expires_at"`
	MissingBlobs    []MissingBlob `json:"missing_blobs"`
	ReusedBlobCount int           `json:"reused_blob_count"`
	ReusedBytes     int64         `json:"reused_bytes"`
	ChunkSizeBytes  int           `json:"chunk_size_bytes"`
}

func (s *Store) loadSessionView(ctx context.Context, tx pgx.Tx, sessionID int64, state, digest string, snapID *int64, expiresAt time.Time, reusedCount int, reusedBytes int64, replayed bool) (UploadSessionView, error) {
	rows, err := tx.Query(ctx, "SELECT sha256, size, confirmed_offset FROM upload_session_blobs WHERE session_id=$1 AND published=false ORDER BY sha256", sessionID)
	if err != nil {
		return UploadSessionView{}, err
	}
	missing := []MissingBlob{}
	for rows.Next() {
		var m MissingBlob
		if err := rows.Scan(&m.SHA256, &m.Size, &m.ConfirmedOffset); err != nil {
			rows.Close()
			return UploadSessionView{}, err
		}
		missing = append(missing, m)
	}
	if err := rows.Err(); err != nil {
		return UploadSessionView{}, err
	}
	view := UploadSessionView{
		SessionID:       ID("U", sessionID),
		State:           state,
		ManifestDigest:  digest,
		Replayed:        replayed,
		ExpiresAt:       expiresAt.UTC(),
		MissingBlobs:    missing,
		ReusedBlobCount: reusedCount,
		ReusedBytes:     reusedBytes,
		ChunkSizeBytes:  workspace.DefaultChunkSize,
	}
	if snapID != nil {
		view.SnapshotID = ID("S", *snapID)
	}
	return view, nil
}

func (s *Store) BeginUploadSession(ctx context.Context, owner, subject, key string, manifestVersion int, manifestDigest string, files []workspace.FileEntry, prov *workspace.Provenance) (out UploadSessionView, err error) {
	return s.BeginUploadSessionWithProject(ctx, owner, subject, key, manifestVersion, manifestDigest, files, prov, "", "")
}

func (s *Store) BeginUploadSessionWithProject(ctx context.Context, owner, subject, key string, manifestVersion int, manifestDigest string, files []workspace.FileEntry, prov *workspace.Provenance, projectAlias, requestID string) (out UploadSessionView, err error) {
	if s.storage.Volume == nil {
		return out, ErrStorageUnavailable
	}
	if projectAlias != "" && !scheduler.ValidProjectAlias(projectAlias) {
		return out, scheduler.Invalid()
	}
	canonical, computedDigest, totalBytes, err := workspace.ValidateManifest(manifestVersion, files, workspace.Limits{})
	if err != nil || computedDigest != manifestDigest {
		return out, scheduler.Invalid()
	}
	if err := workspace.ValidateProvenance(prov); err != nil {
		return out, scheduler.Invalid()
	}
	var provBytes []byte
	if prov != nil {
		provBytes, err = json.Marshal(prov)
		if err != nil {
			return out, err
		}
	}
	var paPtr *string
	if projectAlias != "" {
		pa := projectAlias
		paPtr = &pa
	}

	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		var sid int64
		var savedDigest, state string
		var savedManifest []byte
		var savedProject *string
		var snapID *int64
		var expiresAt time.Time
		var reusedCount int
		var reusedBytes int64
		qerr := tx.QueryRow(ctx, `SELECT id, manifest_digest, manifest_json, project_alias, state, snapshot_id, expires_at, reused_blob_count, reused_bytes
			FROM upload_sessions WHERE owner=$1 AND subject=$2 AND idempotency_key=$3`, owner, subject, key).
			Scan(&sid, &savedDigest, &savedManifest, &savedProject, &state, &snapID, &expiresAt, &reusedCount, &reusedBytes)
		if qerr == nil {
			sameProject := (savedProject == nil && paPtr == nil) || (savedProject != nil && paPtr != nil && *savedProject == *paPtr)
			if savedDigest != manifestDigest || !bytes.Equal(savedManifest, canonical) || !sameProject {
				return scheduler.Conflict()
			}
			if state == "OPEN" && !now.Before(expiresAt) {
				state = "EXPIRED"
				if _, err := tx.Exec(ctx, "UPDATE upload_sessions SET state='EXPIRED', reserved_bytes=0 WHERE id=$1", sid); err != nil {
					return err
				}
			}
			out, err = s.loadSessionView(ctx, tx, sid, state, savedDigest, snapID, expiresAt, reusedCount, reusedBytes, true)
			return err
		}
		if !errors.Is(qerr, pgx.ErrNoRows) {
			return qerr
		}

		// Deduplicate strictly within (owner, subject).
		unique := map[string]int64{}
		for _, f := range files {
			unique[f.SHA256] = f.Size
		}
		digests := make([]string, 0, len(unique))
		for d := range unique {
			digests = append(digests, d)
		}
		sort.Strings(digests)

		existing := map[string]bool{}
		if len(digests) > 0 {
			rows, err := tx.Query(ctx, "SELECT sha256 FROM blobs WHERE owner=$1 AND subject=$2 AND sha256 = ANY($3)", owner, subject, digests)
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
			if err := rows.Err(); err != nil {
				return err
			}
		}

		var missingDigests []string
		var neededBytes int64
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

		if err := s.checkQuota(ctx, tx, now, owner, subject, neededBytes); err != nil {
			recordAuditEvent(ctx, tx, now, AuditInput{
				ActorType: "caller", Owner: owner, Subject: subject,
				Action: "upload.begin", ResourceID: key, Outcome: "quota_exceeded",
				ProjectAlias: projectAlias, OperationID: key, RequestID: requestID,
			})
			return err
		}

		expiresAt = now.Add(s.storage.UploadSessionTTL)
		err := tx.QueryRow(ctx, `INSERT INTO upload_sessions(
			owner,subject,idempotency_key,manifest_version,manifest_digest,manifest_json,provenance_json,project_alias,
			file_count,total_bytes,reused_blob_count,reused_bytes,reserved_bytes,state,created_at,expires_at
		) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,'OPEN',$14,$15) RETURNING id`,
			owner, subject, key, manifestVersion, manifestDigest, canonical, provBytes, paPtr,
			len(files), totalBytes, reusedCount, reusedBytes, neededBytes, now, expiresAt,
		).Scan(&sid)
		if err != nil {
			return err
		}

		for _, d := range missingDigests {
			sz := unique[d]
			stageKey, err := artifact.NewKey()
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO upload_session_blobs(session_id,sha256,size,staging_key,confirmed_offset,published)
				VALUES($1,$2,$3,$4,0,false)`, sid, d, sz, stageKey); err != nil {
				return err
			}
		}
		recordAuditEvent(ctx, tx, now, AuditInput{
			ActorType: "caller", Owner: owner, Subject: subject,
			Action: "upload.begin", ResourceID: ID("U", sid), Outcome: "ok",
			ProjectAlias: projectAlias, OperationID: key, RequestID: requestID,
		})
		out, err = s.loadSessionView(ctx, tx, sid, "OPEN", manifestDigest, nil, expiresAt, reusedCount, reusedBytes, false)
		return err
	})
	return
}

func (s *Store) GetUploadSession(ctx context.Context, owner, subject string, sessionID int64) (out UploadSessionView, err error) {
	if s.storage.Volume == nil {
		return out, ErrStorageUnavailable
	}
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		var digest, state string
		var snapID *int64
		var expiresAt time.Time
		var reusedCount int
		var reusedBytes int64
		if err := tx.QueryRow(ctx, `SELECT manifest_digest, state, snapshot_id, expires_at, reused_blob_count, reused_bytes
			FROM upload_sessions WHERE id=$1 AND owner=$2 AND subject=$3`, sessionID, owner, subject).
			Scan(&digest, &state, &snapID, &expiresAt, &reusedCount, &reusedBytes); err != nil {
			return rowError(err)
		}
		if state == "OPEN" && !now.Before(expiresAt) {
			state = "EXPIRED"
			if _, err := tx.Exec(ctx, "UPDATE upload_sessions SET state='EXPIRED', reserved_bytes=0 WHERE id=$1", sessionID); err != nil {
				return err
			}
		}
		out, err = s.loadSessionView(ctx, tx, sessionID, state, digest, snapID, expiresAt, reusedCount, reusedBytes, false)
		return err
	})
	return
}

func (s *Store) CancelUploadSession(ctx context.Context, owner, subject string, sessionID int64) (err error) {
	if s.storage.Volume == nil {
		return ErrStorageUnavailable
	}
	var stages []string
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		var state string
		if err := tx.QueryRow(ctx, "SELECT state FROM upload_sessions WHERE id=$1 AND owner=$2 AND subject=$3", sessionID, owner, subject).Scan(&state); err != nil {
			return rowError(err)
		}
		if state == "COMMITTED" {
			return scheduler.Precondition()
		}
		if state == "CANCELLED" {
			return nil
		}
		rows, err := tx.Query(ctx, "SELECT staging_key FROM upload_session_blobs WHERE session_id=$1 AND published=false", sessionID)
		if err != nil {
			return err
		}
		for rows.Next() {
			var k string
			if err := rows.Scan(&k); err != nil {
				rows.Close()
				return err
			}
			stages = append(stages, k)
		}
		if _, err := tx.Exec(ctx, "UPDATE upload_sessions SET state='CANCELLED', reserved_bytes=0 WHERE id=$1", sessionID); err != nil {
			return err
		}
		recordAudit(ctx, tx, now, "caller", owner, subject, "upload.cancel", ID("U", sessionID), "ok", "")
		return nil
	})
	if err == nil {
		for _, k := range stages {
			s.storage.Volume.RemoveStage(k)
		}
	}
	return err
}

type BlobChunkResult struct {
	SessionID       string `json:"session_id"`
	SHA256          string `json:"sha256"`
	ConfirmedOffset int64  `json:"confirmed_offset"`
	Size            int64  `json:"size"`
	Complete        bool   `json:"complete"`
}

func (s *Store) WriteUploadBlobChunk(ctx context.Context, owner, subject string, sessionID int64, sha string, offset int64, r io.Reader, maxChunk int64) (out BlobChunkResult, err error) {
	if s.storage.Volume == nil {
		return out, ErrStorageUnavailable
	}
	if !scheduler.ValidSHA256(sha) || offset < 0 {
		return out, scheduler.Invalid()
	}
	var stageKey string
	var expectedSize, confirmed int64
	var published bool

	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		var state string
		var expiresAt time.Time
		if err := tx.QueryRow(ctx, "SELECT state, expires_at FROM upload_sessions WHERE id=$1 AND owner=$2 AND subject=$3", sessionID, owner, subject).Scan(&state, &expiresAt); err != nil {
			return rowError(err)
		}
		if state == "EXPIRED" || (state == "OPEN" && !now.Before(expiresAt)) {
			if state == "OPEN" {
				_, _ = tx.Exec(ctx, "UPDATE upload_sessions SET state='EXPIRED', reserved_bytes=0 WHERE id=$1", sessionID)
			}
			return ErrExpired
		}
		if state != "OPEN" {
			return scheduler.Precondition()
		}
		if err := tx.QueryRow(ctx, "SELECT staging_key, size, confirmed_offset, published FROM upload_session_blobs WHERE session_id=$1 AND sha256=$2", sessionID, sha).Scan(&stageKey, &expectedSize, &confirmed, &published); err != nil {
			return rowError(err)
		}
		return nil
	})
	if err != nil {
		return out, err
	}

	if published {
		// Blob already published; check overlapping bytes against committed blob if provided.
		var storageKey string
		err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
			return tx.QueryRow(ctx, "SELECT storage_key FROM blobs WHERE owner=$1 AND subject=$2 AND sha256=$3", owner, subject, sha).Scan(&storageKey)
		})
		if err != nil {
			return out, err
		}
		incoming, rerr := io.ReadAll(io.LimitReader(r, maxChunk+1))
		if rerr != nil {
			return out, rerr
		}
		if int64(len(incoming)) > maxChunk || offset+int64(len(incoming)) > expectedSize {
			return out, ErrOffsetConflict
		}
		if len(incoming) > 0 {
			existing, _, rerr := s.storage.Volume.ReadBlobChunk(storageKey, offset, len(incoming))
			if rerr != nil || !bytes.Equal(existing, incoming) {
				return out, ErrOffsetConflict
			}
		}
		return BlobChunkResult{SessionID: ID("U", sessionID), SHA256: sha, ConfirmedOffset: expectedSize, Size: expectedSize, Complete: true}, nil
	}

	if offset > confirmed {
		return out, ErrOffsetConflict
	}

	newConfirmed, werr := s.storage.Volume.WriteStageChunk(stageKey, offset, confirmed, expectedSize, r, maxChunk)
	if werr != nil {
		if errors.Is(werr, artifact.ErrOffsetConflict) {
			return out, ErrOffsetConflict
		}
		if errors.Is(werr, artifact.ErrSizeExceeded) {
			return out, scheduler.Invalid()
		}
		return out, werr
	}

	var storageKey string
	completed := newConfirmed == expectedSize
	if completed {
		storageKey, err = artifact.NewKey()
		if err != nil {
			return out, err
		}
		if perr := s.storage.Volume.VerifyAndPublishStage(stageKey, storageKey, expectedSize, sha); perr != nil {
			if errors.Is(perr, artifact.ErrIntegrity) {
				// Reset confirmed offset so client can re-upload clean bytes.
				_ = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
					_, e := tx.Exec(ctx, "UPDATE upload_session_blobs SET confirmed_offset=0 WHERE session_id=$1 AND sha256=$2 AND published=false", sessionID, sha)
					return e
				})
				return out, ErrIntegrity
			}
			return out, perr
		}
	}

	removeDuplicateBlob := false
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		var state string
		var expiresAt time.Time
		if err := tx.QueryRow(ctx, "SELECT state, expires_at FROM upload_sessions WHERE id=$1 AND owner=$2 AND subject=$3", sessionID, owner, subject).Scan(&state, &expiresAt); err != nil {
			removeDuplicateBlob = completed
			return rowError(err)
		}
		if state == "EXPIRED" || (state == "OPEN" && !now.Before(expiresAt)) {
			removeDuplicateBlob = completed
			if state == "OPEN" {
				_, _ = tx.Exec(ctx, "UPDATE upload_sessions SET state='EXPIRED', reserved_bytes=0 WHERE id=$1", sessionID)
			}
			return ErrExpired
		}
		if state != "OPEN" {
			removeDuplicateBlob = completed
			return scheduler.Precondition()
		}
		if completed {
			tag, err := tx.Exec(ctx, `INSERT INTO blobs(owner,subject,sha256,size,storage_key,created_at)
				VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT (owner, subject, sha256) DO NOTHING`,
				owner, subject, sha, expectedSize, storageKey, now)
			if err != nil {
				removeDuplicateBlob = true
				return err
			}
			if tag.RowsAffected() == 0 {
				// Another upload in the same namespace raced and published first; discard duplicate file.
				removeDuplicateBlob = true
			}
			var wasPublished bool
			if err := tx.QueryRow(ctx, "SELECT published FROM upload_session_blobs WHERE session_id=$1 AND sha256=$2", sessionID, sha).Scan(&wasPublished); err != nil {
				return err
			}
			if !wasPublished {
				if _, err := tx.Exec(ctx, "UPDATE upload_session_blobs SET confirmed_offset=$1, published=true WHERE session_id=$2 AND sha256=$3", expectedSize, sessionID, sha); err != nil {
					return err
				}
				if _, err := tx.Exec(ctx, "UPDATE upload_sessions SET reserved_bytes = GREATEST(0, reserved_bytes - $1) WHERE id=$2", expectedSize, sessionID); err != nil {
					return err
				}
			}
		} else {
			if _, err := tx.Exec(ctx, "UPDATE upload_session_blobs SET confirmed_offset = GREATEST(confirmed_offset, $1) WHERE session_id=$2 AND sha256=$3 AND published=false", newConfirmed, sessionID, sha); err != nil {
				return err
			}
		}
		return nil
	})
	if removeDuplicateBlob && storageKey != "" {
		s.storage.Volume.RemoveBlob(storageKey)
	}
	if err != nil {
		return out, err
	}
	return BlobChunkResult{
		SessionID:       ID("U", sessionID),
		SHA256:          sha,
		ConfirmedOffset: newConfirmed,
		Size:            expectedSize,
		Complete:        completed,
	}, nil
}

type CommitSnapshotView struct {
	SnapshotID     string    `json:"snapshot_id"`
	ManifestDigest string    `json:"manifest_digest"`
	FileCount      int       `json:"file_count"`
	TotalBytes     int64     `json:"total_bytes"`
	ExpiresAt      time.Time `json:"expires_at"`
	Replayed       bool      `json:"replayed"`
}

func (s *Store) CommitSnapshot(ctx context.Context, owner, subject string, sessionID int64, expectedDigest string) (out CommitSnapshotView, err error) {
	if s.storage.Volume == nil {
		return out, ErrStorageUnavailable
	}
	if !scheduler.ValidSHA256(expectedDigest) {
		return out, scheduler.Invalid()
	}
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		var manifestVersion, fileCount int
		var manifestDigest, state string
		var manifestJSON, provJSON []byte
		var projectAlias *string
		var totalBytes int64
		var snapID *int64
		var expiresAt time.Time
		if err := tx.QueryRow(ctx, `SELECT manifest_version, manifest_digest, manifest_json, provenance_json, project_alias, file_count, total_bytes, state, snapshot_id, expires_at
			FROM upload_sessions WHERE id=$1 AND owner=$2 AND subject=$3`, sessionID, owner, subject).
			Scan(&manifestVersion, &manifestDigest, &manifestJSON, &provJSON, &projectAlias, &fileCount, &totalBytes, &state, &snapID, &expiresAt); err != nil {
			return rowError(err)
		}
		if manifestDigest != expectedDigest {
			return scheduler.Conflict()
		}
		if state == "COMMITTED" && snapID != nil {
			var snapExpires time.Time
			if err := tx.QueryRow(ctx, "SELECT expires_at FROM snapshots WHERE id=$1", *snapID).Scan(&snapExpires); err != nil {
				return err
			}
			out = CommitSnapshotView{
				SnapshotID:     ID("S", *snapID),
				ManifestDigest: manifestDigest,
				FileCount:      fileCount,
				TotalBytes:     totalBytes,
				ExpiresAt:      snapExpires.UTC(),
				Replayed:       true,
			}
			return nil
		}
		if state == "EXPIRED" || (state == "OPEN" && !now.Before(expiresAt)) {
			if state == "OPEN" {
				_, _ = tx.Exec(ctx, "UPDATE upload_sessions SET state='EXPIRED', reserved_bytes=0 WHERE id=$1", sessionID)
			}
			return ErrExpired
		}
		if state != "OPEN" {
			return scheduler.Precondition()
		}
		var unpublished int
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM upload_session_blobs WHERE session_id=$1 AND published=false", sessionID).Scan(&unpublished); err != nil {
			return err
		}
		if unpublished > 0 {
			return scheduler.Precondition()
		}
		var m workspace.Manifest
		if err := json.Unmarshal(manifestJSON, &m); err != nil {
			return err
		}
		unique := map[string]int64{}
		for _, f := range m.Files {
			unique[f.SHA256] = f.Size
		}
		for sha, sz := range unique {
			var storageKey string
			var dbSize int64
			if err := tx.QueryRow(ctx, "SELECT storage_key, size FROM blobs WHERE owner=$1 AND subject=$2 AND sha256=$3", owner, subject, sha).Scan(&storageKey, &dbSize); err != nil {
				return scheduler.Precondition()
			}
			if dbSize != sz {
				return ErrIntegrity
			}
			if pf, actualSize, oerr := s.storage.Volume.OpenBlob(storageKey); oerr != nil || actualSize != sz {
				if pf != nil {
					_ = pf.Close()
				}
				return ErrIntegrity
			} else {
				_ = pf.Close()
			}
		}

		snapExpires := now.Add(s.storage.SnapshotTTL)
		var newSnapID int64
		if err := tx.QueryRow(ctx, `INSERT INTO snapshots(
			owner,subject,manifest_version,manifest_digest,manifest_json,provenance_json,project_alias,file_count,total_bytes,created_at,expires_at
		) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) RETURNING id`,
			owner, subject, manifestVersion, manifestDigest, manifestJSON, provJSON, projectAlias, fileCount, totalBytes, now, snapExpires,
		).Scan(&newSnapID); err != nil {
			return err
		}
		for sha := range unique {
			if _, err := tx.Exec(ctx, "INSERT INTO snapshot_blobs(snapshot_id,owner,subject,sha256) VALUES($1,$2,$3,$4)", newSnapID, owner, subject, sha); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, "UPDATE upload_sessions SET state='COMMITTED', snapshot_id=$1, reserved_bytes=0 WHERE id=$2", newSnapID, sessionID); err != nil {
			return err
		}
		pa := ""
		if projectAlias != nil {
			pa = *projectAlias
		}
		recordAuditEvent(ctx, tx, now, AuditInput{
			ActorType: "caller", Owner: owner, Subject: subject,
			Action: "snapshot.commit", ResourceID: ID("S", newSnapID), Outcome: "ok",
			Detail: manifestDigest, ProjectAlias: pa,
		})
		out = CommitSnapshotView{
			SnapshotID:     ID("S", newSnapID),
			ManifestDigest: manifestDigest,
			FileCount:      fileCount,
			TotalBytes:     totalBytes,
			ExpiresAt:      snapExpires.UTC(),
			Replayed:       false,
		}
		return nil
	})
	return
}

func (s *Store) GetSnapshot(ctx context.Context, owner, subject string, snapshotID int64) (out map[string]any, err error) {
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		var version, fileCount int
		var digest string
		var manifestJSON, provJSON []byte
		var projectAlias *string
		var totalBytes int64
		var createdAt, expiresAt time.Time
		if err := tx.QueryRow(ctx, `SELECT manifest_version, manifest_digest, manifest_json, provenance_json, project_alias, file_count, total_bytes, created_at, expires_at
			FROM snapshots WHERE id=$1 AND owner=$2 AND subject=$3`, snapshotID, owner, subject).
			Scan(&version, &digest, &manifestJSON, &provJSON, &projectAlias, &fileCount, &totalBytes, &createdAt, &expiresAt); err != nil {
			return rowError(err)
		}
		var m workspace.Manifest
		if err := json.Unmarshal(manifestJSON, &m); err != nil {
			return err
		}
		out = map[string]any{
			"snapshot_id":      ID("S", snapshotID),
			"manifest_version": version,
			"manifest_digest":  digest,
			"file_count":       fileCount,
			"total_bytes":      totalBytes,
			"files":            m.Files,
			"created_at":       createdAt.UTC(),
			"expires_at":       expiresAt.UTC(),
			"expired":          !now.Before(expiresAt),
		}
		if len(provJSON) > 0 {
			out["provenance"] = json.RawMessage(provJSON)
		}
		if projectAlias != nil {
			out["project_alias"] = *projectAlias
		}
		return nil
	})
	return
}

// --- Client Artifact Read APIs ---

type ArtifactMeta struct {
	ArtifactID string    `json:"artifact_id"`
	JobID      string    `json:"job_id"`
	AttemptID  string    `json:"attempt_id"`
	Name       string    `json:"name"`
	MediaType  string    `json:"media_type"`
	Size       int64     `json:"size"`
	SHA256     string    `json:"sha256"`
	CreatedAt  time.Time `json:"created_at"`
	ExpiresAt  time.Time `json:"expires_at"`
	Expired    bool      `json:"expired"`
	StorageKey string    `json:"-"`
}

func (s *Store) ListJobArtifacts(ctx context.Context, owner, subject string, jobID int64, attemptID *int64, limit int, cursor int64) (out map[string]any, err error) {
	return s.ListJobArtifactsForCaller(ctx, identity.Caller{
		Owner:   owner,
		Subject: subject,
		Type:    identity.CallerTypeStatic,
		Scopes:  []string{"artifacts:read"},
	}, jobID, attemptID, limit, cursor)
}

func (s *Store) ListJobArtifactsForCaller(ctx context.Context, caller identity.Caller, jobID int64, attemptID *int64, limit int, cursor int64) (out map[string]any, err error) {
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		var j Job
		var err error
		if caller.CanAdminJobs() {
			j, err = scanJob(tx.QueryRow(ctx, "SELECT "+jobFields+" FROM jobs WHERE id=$1 AND owner=$2", jobID, caller.Owner))
		} else {
			j, err = scanJob(tx.QueryRow(ctx, "SELECT "+jobFields+" FROM jobs WHERE id=$1 AND owner=$2 AND subject=$3", jobID, caller.Owner, caller.Subject))
		}
		if err != nil {
			return rowError(err)
		}
		var targetAttempt int64
		if attemptID != nil {
			var exists bool
			if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM attempts WHERE id=$1 AND job=$2)", *attemptID, j.ID).Scan(&exists); err != nil {
				return err
			}
			if !exists {
				return missing()
			}
			targetAttempt = *attemptID
		} else if j.Latest != nil {
			targetAttempt = *j.Latest
		} else {
			out = map[string]any{"job_id": ID("J", j.ID), "attempt_id": "", "artifacts": []ArtifactMeta{}, "next_cursor": ""}
			return nil
		}
		rows, err := tx.Query(ctx, `SELECT id, job, attempt, name, media_type, size, sha256, created_at, expires_at
			FROM artifacts WHERE job=$1 AND attempt=$2 AND committed=true AND id > $3 ORDER BY id LIMIT $4`,
			j.ID, targetAttempt, cursor, limit+1)
		if err != nil {
			return err
		}
		defer rows.Close()
		items := []ArtifactMeta{}
		var nextCursor string
		for rows.Next() {
			var aid, aj, aa, sz int64
			var name, media, sha string
			var createdAt, expiresAt time.Time
			if err := rows.Scan(&aid, &aj, &aa, &name, &media, &sz, &sha, &createdAt, &expiresAt); err != nil {
				return err
			}
			if len(items) == limit {
				nextCursor = fmt.Sprintf("%d", items[len(items)-1].Size) // overwritten below
				nextCursor = fmt.Sprintf("%d", aid-1)
				break
			}
			items = append(items, ArtifactMeta{
				ArtifactID: ID("R", aid),
				JobID:      ID("J", aj),
				AttemptID:  ID("A", aa),
				Name:       name,
				MediaType:  media,
				Size:       sz,
				SHA256:     sha,
				CreatedAt:  createdAt.UTC(),
				ExpiresAt:  expiresAt.UTC(),
				Expired:    !now.Before(expiresAt),
			})
		}
		if err := rows.Err(); err != nil {
			return err
		}
		// Compute exact last returned numeric ID as cursor when truncated.
		if nextCursor != "" && len(items) > 0 {
			lastID, _ := scheduler.ParseID(items[len(items)-1].ArtifactID, 'R')
			nextCursor = fmt.Sprintf("%d", lastID)
		}
		out = map[string]any{
			"job_id":      ID("J", j.ID),
			"attempt_id":  ID("A", targetAttempt),
			"artifacts":   items,
			"next_cursor": nextCursor,
		}
		return nil
	})
	return
}

func (s *Store) GetJobArtifact(ctx context.Context, owner, subject string, jobID, artifactID int64) (out ArtifactMeta, err error) {
	return s.GetJobArtifactForCaller(ctx, identity.Caller{
		Owner:   owner,
		Subject: subject,
		Type:    identity.CallerTypeStatic,
		Scopes:  []string{"artifacts:read"},
	}, jobID, artifactID)
}

func (s *Store) GetJobArtifactForCaller(ctx context.Context, caller identity.Caller, jobID, artifactID int64) (out ArtifactMeta, err error) {
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		var aid, aj, aa, sz int64
		var name, media, sha, storageKey string
		var createdAt, expiresAt time.Time
		var qerr error
		if caller.CanAdminJobs() {
			qerr = tx.QueryRow(ctx, `SELECT a.id, a.job, a.attempt, a.name, a.media_type, a.size, a.sha256, a.storage_key, a.created_at, a.expires_at
				FROM artifacts a JOIN jobs j ON j.id = a.job
				WHERE a.id=$1 AND a.job=$2 AND a.committed=true AND j.owner=$3`,
				artifactID, jobID, caller.Owner).Scan(&aid, &aj, &aa, &name, &media, &sz, &sha, &storageKey, &createdAt, &expiresAt)
		} else {
			qerr = tx.QueryRow(ctx, `SELECT a.id, a.job, a.attempt, a.name, a.media_type, a.size, a.sha256, a.storage_key, a.created_at, a.expires_at
				FROM artifacts a JOIN jobs j ON j.id = a.job
				WHERE a.id=$1 AND a.job=$2 AND a.committed=true AND j.owner=$3 AND j.subject=$4`,
				artifactID, jobID, caller.Owner, caller.Subject).Scan(&aid, &aj, &aa, &name, &media, &sz, &sha, &storageKey, &createdAt, &expiresAt)
		}
		if qerr != nil {
			return rowError(qerr)
		}
		out = ArtifactMeta{
			ArtifactID: ID("R", aid),
			JobID:      ID("J", aj),
			AttemptID:  ID("A", aa),
			Name:       name,
			MediaType:  media,
			Size:       sz,
			SHA256:     sha,
			CreatedAt:  createdAt.UTC(),
			ExpiresAt:  expiresAt.UTC(),
			Expired:    !now.Before(expiresAt),
			StorageKey: storageKey,
		}
		return nil
	})
	return
}

// OpenJobArtifactContent verifies ownership, committed status, and retention,
// pins the backing blob on the Volume while holding the DB lock, and opens the
// file for bounded streaming without racing with cleanup.
func (s *Store) OpenJobArtifactContent(ctx context.Context, owner, subject string, jobID, artifactID int64) (ArtifactMeta, *artifact.PinnedFile, error) {
	return s.OpenJobArtifactContentForCaller(ctx, identity.Caller{
		Owner:   owner,
		Subject: subject,
		Type:    identity.CallerTypeStatic,
		Scopes:  []string{"artifacts:read"},
	}, jobID, artifactID)
}

func (s *Store) OpenJobArtifactContentForCaller(ctx context.Context, caller identity.Caller, jobID, artifactID int64) (ArtifactMeta, *artifact.PinnedFile, error) {
	if s.storage.Volume == nil {
		return ArtifactMeta{}, nil, ErrStorageUnavailable
	}
	var meta ArtifactMeta
	var unpin func()
	err := s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		var aid, aj, aa, sz int64
		var name, media, sha, storageKey string
		var createdAt, expiresAt time.Time
		var qerr error
		if caller.CanAdminJobs() {
			qerr = tx.QueryRow(ctx, `SELECT a.id, a.job, a.attempt, a.name, a.media_type, a.size, a.sha256, a.storage_key, a.created_at, a.expires_at
				FROM artifacts a JOIN jobs j ON j.id = a.job
				WHERE a.id=$1 AND a.job=$2 AND a.committed=true AND j.owner=$3`,
				artifactID, jobID, caller.Owner).Scan(&aid, &aj, &aa, &name, &media, &sz, &sha, &storageKey, &createdAt, &expiresAt)
		} else {
			qerr = tx.QueryRow(ctx, `SELECT a.id, a.job, a.attempt, a.name, a.media_type, a.size, a.sha256, a.storage_key, a.created_at, a.expires_at
				FROM artifacts a JOIN jobs j ON j.id = a.job
				WHERE a.id=$1 AND a.job=$2 AND a.committed=true AND j.owner=$3 AND j.subject=$4`,
				artifactID, jobID, caller.Owner, caller.Subject).Scan(&aid, &aj, &aa, &name, &media, &sz, &sha, &storageKey, &createdAt, &expiresAt)
		}
		if qerr != nil {
			return rowError(qerr)
		}
		if !now.Before(expiresAt) {
			return ErrExpired
		}
		unpin = s.storage.Volume.Pin(storageKey)
		meta = ArtifactMeta{
			ArtifactID: ID("R", aid),
			JobID:      ID("J", aj),
			AttemptID:  ID("A", aa),
			Name:       name,
			MediaType:  media,
			Size:       sz,
			SHA256:     sha,
			CreatedAt:  createdAt.UTC(),
			ExpiresAt:  expiresAt.UTC(),
			Expired:    false,
			StorageKey: storageKey,
		}
		return nil
	})
	if err != nil {
		return ArtifactMeta{}, nil, err
	}
	pf, actualSize, oerr := s.storage.Volume.OpenBlob(meta.StorageKey)
	unpin() // OpenBlob holds its own pin now.
	if oerr != nil {
		if errors.Is(oerr, artifact.ErrNotFound) {
			return ArtifactMeta{}, nil, ErrExpired
		}
		return ArtifactMeta{}, nil, oerr
	}
	if actualSize != meta.Size {
		_ = pf.Close()
		return ArtifactMeta{}, nil, ErrIntegrity
	}
	return meta, pf, nil
}

// --- Worker gRPC Snapshot Download & Artifact Upload RPCs ---

func (s *Store) GetSnapshotManifest(ctx context.Context, w identity.Worker, r *pb.GetSnapshotManifestRequest) (out *pb.GetSnapshotManifestResponse, err error) {
	if s.storage.Volume == nil {
		return nil, status.Error(codes.Unavailable, "Artifact storage unavailable")
	}
	if r == nil || r.Limit == 0 || r.Limit > 100 {
		return nil, scheduler.Invalid()
	}
	reqSnapID, err := scheduler.ParseID(r.SnapshotId, 'S')
	if err != nil {
		return nil, err
	}
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		j, a, err := reference(ctx, tx, now, w, r.GetAttempt())
		if err != nil {
			return err
		}
		if a.State != "RUNNING" {
			return scheduler.Precondition()
		}
		if j.SnapshotID == nil || *j.SnapshotID != reqSnapID {
			return scheduler.Denied()
		}
		var version, fileCount int
		var digest string
		var manifestJSON []byte
		var totalBytes int64
		if err := tx.QueryRow(ctx, "SELECT manifest_version, manifest_digest, manifest_json, file_count, total_bytes FROM snapshots WHERE id=$1", reqSnapID).
			Scan(&version, &digest, &manifestJSON, &fileCount, &totalBytes); err != nil {
			return rowError(err)
		}
		var m workspace.Manifest
		if err := json.Unmarshal(manifestJSON, &m); err != nil {
			return err
		}
		start := int(r.Offset)
		if start > len(m.Files) {
			start = len(m.Files)
		}
		end := min(start+int(r.Limit), len(m.Files))
		entries := make([]*pb.SnapshotFileEntry, 0, end-start)
		for _, f := range m.Files[start:end] {
			entries = append(entries, &pb.SnapshotFileEntry{Path: f.Path, Size: uint64(f.Size), Sha256: f.SHA256})
		}
		out = &pb.GetSnapshotManifestResponse{
			SnapshotId:      ID("S", reqSnapID),
			ManifestVersion: uint32(version),
			ManifestDigest:  digest,
			TotalFiles:      uint32(fileCount),
			TotalBytes:      uint64(totalBytes),
			Files:           entries,
			NextOffset:      uint32(end),
			Done:            end >= len(m.Files),
		}
		return nil
	})
	return
}

func (s *Store) ReadSnapshotBlobChunk(ctx context.Context, w identity.Worker, r *pb.ReadSnapshotBlobChunkRequest) (out *pb.ReadSnapshotBlobChunkResponse, err error) {
	if s.storage.Volume == nil {
		return nil, status.Error(codes.Unavailable, "Artifact storage unavailable")
	}
	if r == nil || !scheduler.ValidSHA256(r.Sha256) || r.MaxBytes == 0 || r.MaxBytes > scheduler.MaxWorkerChunkBytes {
		return nil, scheduler.Invalid()
	}
	reqSnapID, err := scheduler.ParseID(r.SnapshotId, 'S')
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
		if a.State != "RUNNING" {
			return scheduler.Precondition()
		}
		if j.SnapshotID == nil || *j.SnapshotID != reqSnapID {
			return scheduler.Denied()
		}
		if err := tx.QueryRow(ctx, `SELECT b.storage_key, b.size
			FROM snapshot_blobs sb JOIN blobs b ON b.owner=sb.owner AND b.subject=sb.subject AND b.sha256=sb.sha256
			WHERE sb.snapshot_id=$1 AND sb.sha256=$2`, reqSnapID, r.Sha256).Scan(&storageKey, &blobSize); err != nil {
			return rowError(err)
		}
		unpin = s.storage.Volume.Pin(storageKey)
		return nil
	})
	if err != nil {
		return nil, err
	}
	defer unpin()
	data, total, rerr := s.storage.Volume.ReadBlobChunk(storageKey, int64(r.Offset), int(r.MaxBytes))
	if rerr != nil {
		if errors.Is(rerr, artifact.ErrOffsetConflict) {
			return nil, scheduler.Invalid()
		}
		return nil, status.Error(codes.Internal, "Failed reading snapshot blob")
	}
	if total != blobSize {
		return nil, status.Error(codes.Internal, "Snapshot blob size mismatch")
	}
	nextOff := r.Offset + uint64(len(data))
	return &pb.ReadSnapshotBlobChunkResponse{
		Data:       data,
		Offset:     r.Offset,
		NextOffset: nextOff,
		TotalSize:  uint64(total),
		Eof:        nextOff >= uint64(total),
	}, nil
}

func validArtifactName(name string) bool {
	if !scheduler.ValidBoundedASCII(name, 128) || strings.ContainsAny(name, `/\:*?"<>|`) || name == "." || name == ".." {
		return false
	}
	return workspace.ValidateRelativePath(name) == nil
}

func (s *Store) BeginArtifactUpload(ctx context.Context, w identity.Worker, r *pb.BeginArtifactUploadRequest) (out *pb.BeginArtifactUploadResponse, err error) {
	if s.storage.Volume == nil {
		return nil, status.Error(codes.Unavailable, "Artifact storage unavailable")
	}
	if r == nil || !validArtifactName(r.Name) || !scheduler.ValidBoundedASCII(r.MediaType, 128) || !scheduler.ValidSHA256(r.Sha256) || r.Size > scheduler.DefaultMaxArtifactBytes {
		return nil, scheduler.Invalid()
	}
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		j, a, err := reference(ctx, tx, now, w, r.GetAttempt())
		if err != nil {
			return err
		}
		if a.State != "RUNNING" {
			return scheduler.Precondition()
		}
		var uid, dbSize, confirmed int64
		var dbMedia, dbSHA, state string
		var expiresAt time.Time
		qerr := tx.QueryRow(ctx, `SELECT id, media_type, size, sha256, confirmed_offset, state, expires_at
			FROM artifact_uploads WHERE attempt=$1 AND name=$2`, a.ID, r.Name).
			Scan(&uid, &dbMedia, &dbSize, &dbSHA, &confirmed, &state, &expiresAt)
		if qerr == nil {
			if dbMedia != r.MediaType || uint64(dbSize) != r.Size || dbSHA != r.Sha256 {
				return scheduler.Conflict()
			}
			if state == "EXPIRED" || !now.Before(expiresAt) {
				return scheduler.Precondition()
			}
			out = &pb.BeginArtifactUploadResponse{
				UploadId:        ID("T", uid),
				ConfirmedOffset: uint64(confirmed),
				ExpiresAt:       timestamppb.New(expiresAt),
				Replayed:        true,
				ChunkSizeBytes:  scheduler.MaxWorkerChunkBytes,
			}
			return nil
		}
		if !errors.Is(qerr, pgx.ErrNoRows) {
			return qerr
		}
		if err := s.checkQuota(ctx, tx, now, j.Owner, j.Subject, int64(r.Size)); err != nil {
			if errors.Is(err, ErrQuotaExceeded) {
				return status.Error(codes.ResourceExhausted, "Artifact storage quota exceeded")
			}
			return err
		}
		stageKey, err := artifact.NewKey()
		if err != nil {
			return err
		}
		expiresAt = now.Add(s.storage.UploadSessionTTL)
		if err := tx.QueryRow(ctx, `INSERT INTO artifact_uploads(
			job,attempt,owner,subject,name,media_type,size,sha256,staging_key,confirmed_offset,state,created_at,expires_at
		) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,0,'OPEN',$10,$11) RETURNING id`,
			j.ID, a.ID, j.Owner, j.Subject, r.Name, r.MediaType, int64(r.Size), r.Sha256, stageKey, now, expiresAt,
		).Scan(&uid); err != nil {
			return err
		}
		out = &pb.BeginArtifactUploadResponse{
			UploadId:        ID("T", uid),
			ConfirmedOffset: 0,
			ExpiresAt:       timestamppb.New(expiresAt),
			Replayed:        false,
			ChunkSizeBytes:  scheduler.MaxWorkerChunkBytes,
		}
		return nil
	})
	return
}

func (s *Store) WriteArtifactChunk(ctx context.Context, w identity.Worker, r *pb.WriteArtifactChunkRequest) (out *pb.WriteArtifactChunkResponse, err error) {
	if s.storage.Volume == nil {
		return nil, status.Error(codes.Unavailable, "Artifact storage unavailable")
	}
	if r == nil || uint32(len(r.Data)) > scheduler.MaxWorkerChunkBytes {
		return nil, scheduler.Invalid()
	}
	uid, err := scheduler.ParseID(r.UploadId, 'T')
	if err != nil {
		return nil, err
	}
	var stageKey, state string
	var expectedSize, confirmed int64
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		_, a, err := reference(ctx, tx, now, w, r.GetAttempt())
		if err != nil {
			return err
		}
		if a.State != "RUNNING" {
			return scheduler.Precondition()
		}
		var expiresAt time.Time
		if err := tx.QueryRow(ctx, "SELECT staging_key, size, confirmed_offset, state, expires_at FROM artifact_uploads WHERE id=$1 AND attempt=$2", uid, a.ID).
			Scan(&stageKey, &expectedSize, &confirmed, &state, &expiresAt); err != nil {
			return rowError(err)
		}
		if state == "STAGED" || state == "COMMITTED" {
			return nil
		}
		if state != "OPEN" || !now.Before(expiresAt) {
			return scheduler.Precondition()
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if state == "STAGED" || state == "COMMITTED" {
		return &pb.WriteArtifactChunkResponse{UploadId: ID("T", uid), ConfirmedOffset: uint64(expectedSize), Complete: true}, nil
	}
	if int64(r.Offset) > confirmed {
		return nil, scheduler.Precondition()
	}
	newOff, werr := s.storage.Volume.WriteStageChunk(stageKey, int64(r.Offset), confirmed, expectedSize, bytes.NewReader(r.Data), int64(scheduler.MaxWorkerChunkBytes))
	if werr != nil {
		if errors.Is(werr, artifact.ErrOffsetConflict) {
			return nil, scheduler.Conflict()
		}
		return nil, scheduler.Invalid()
	}
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		_, a, err := reference(ctx, tx, now, w, r.GetAttempt())
		if err != nil {
			return err
		}
		if a.State != "RUNNING" {
			return scheduler.Precondition()
		}
		_, err = tx.Exec(ctx, "UPDATE artifact_uploads SET confirmed_offset = GREATEST(confirmed_offset, $1) WHERE id=$2 AND attempt=$3 AND state='OPEN'", newOff, uid, a.ID)
		return err
	})
	if err != nil {
		return nil, err
	}
	return &pb.WriteArtifactChunkResponse{
		UploadId:        ID("T", uid),
		ConfirmedOffset: uint64(newOff),
		Complete:        newOff == expectedSize,
	}, nil
}

func (s *Store) CommitArtifact(ctx context.Context, w identity.Worker, r *pb.CommitArtifactRequest) (out *pb.CommitArtifactResponse, err error) {
	if s.storage.Volume == nil {
		return nil, status.Error(codes.Unavailable, "Artifact storage unavailable")
	}
	if r == nil || !scheduler.ValidSHA256(r.Sha256) {
		return nil, scheduler.Invalid()
	}
	uid, err := scheduler.ParseID(r.UploadId, 'T')
	if err != nil {
		return nil, err
	}
	var stageKey, owner, subject, name, mediaType, dbSHA, state string
	var dbSize, confirmed int64
	var existingArtID *int64
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		_, a, err := reference(ctx, tx, now, w, r.GetAttempt())
		if err != nil {
			return err
		}
		if a.State != "RUNNING" {
			return scheduler.Precondition()
		}
		var expiresAt time.Time
		if err := tx.QueryRow(ctx, `SELECT owner, subject, name, media_type, size, sha256, staging_key, confirmed_offset, state, artifact_id, expires_at
			FROM artifact_uploads WHERE id=$1 AND attempt=$2`, uid, a.ID).
			Scan(&owner, &subject, &name, &mediaType, &dbSize, &dbSHA, &stageKey, &confirmed, &state, &existingArtID, &expiresAt); err != nil {
			return rowError(err)
		}
		if dbSHA != r.Sha256 || uint64(dbSize) != r.Size {
			return scheduler.Conflict()
		}
		if (state == "STAGED" || state == "COMMITTED") && existingArtID != nil {
			return nil
		}
		if state != "OPEN" || !now.Before(expiresAt) || confirmed != dbSize {
			return scheduler.Precondition()
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if (state == "STAGED" || state == "COMMITTED") && existingArtID != nil {
		return &pb.CommitArtifactResponse{
			Artifact: &pb.ArtifactRef{
				ArtifactId: ID("R", *existingArtID),
				Name:       name,
				MediaType:  mediaType,
				Size:       uint64(dbSize),
				Sha256:     dbSHA,
			},
			Replayed: true,
		}, nil
	}

	storageKey, err := artifact.NewKey()
	if err != nil {
		return nil, err
	}
	if perr := s.storage.Volume.VerifyAndPublishStage(stageKey, storageKey, dbSize, dbSHA); perr != nil {
		if errors.Is(perr, artifact.ErrIntegrity) {
			return nil, scheduler.Invalid()
		}
		return nil, status.Error(codes.Internal, "Failed publishing artifact")
	}

	removeDup := false
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		j, a, err := reference(ctx, tx, now, w, r.GetAttempt())
		if err != nil {
			removeDup = true
			return err
		}
		if a.State != "RUNNING" {
			removeDup = true
			return scheduler.Precondition()
		}
		// Ensure blob row exists in (owner, subject) namespace.
		tag, err := tx.Exec(ctx, `INSERT INTO blobs(owner,subject,sha256,size,storage_key,created_at)
			VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT (owner, subject, sha256) DO NOTHING`,
			owner, subject, dbSHA, dbSize, storageKey, now)
		if err != nil {
			removeDup = true
			return err
		}
		effectiveKey := storageKey
		if tag.RowsAffected() == 0 {
			removeDup = true
			if err := tx.QueryRow(ctx, "SELECT storage_key FROM blobs WHERE owner=$1 AND subject=$2 AND sha256=$3", owner, subject, dbSHA).Scan(&effectiveKey); err != nil {
				return err
			}
		}
		var artID int64
		artExp := now.Add(s.storage.UploadSessionTTL)
		if err := tx.QueryRow(ctx, `INSERT INTO artifacts(
			job,attempt,owner,subject,name,media_type,size,sha256,storage_key,committed,created_at,expires_at
		) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,false,$10,$11) RETURNING id`,
			j.ID, a.ID, owner, subject, name, mediaType, dbSize, dbSHA, effectiveKey, now, artExp,
		).Scan(&artID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "UPDATE artifact_uploads SET state='STAGED', artifact_id=$1 WHERE id=$2", artID, uid); err != nil {
			return err
		}
		out = &pb.CommitArtifactResponse{
			Artifact: &pb.ArtifactRef{
				ArtifactId: ID("R", artID),
				Name:       name,
				MediaType:  mediaType,
				Size:       uint64(dbSize),
				Sha256:     dbSHA,
			},
			Replayed: false,
		}
		return nil
	})
	if removeDup {
		s.storage.Volume.RemoveBlob(storageKey)
	}
	return
}

// --- Retention, Cleanup, and Restore Verification ---

type CleanupStats struct {
	ExpiredSessions          int
	ExpiredArtUploads        int
	ExpiredCheckpointUploads int
	DeletedSnapshots         int
	DeletedArtifacts         int
	CleanedCheckpoints       int
	DeletedBlobs             int
	SkippedPinnedBlobs       int
	RemovedOrphanStages      int
	RemovedOrphanBlobs       int
	// Agent session retention (same window as audit events).
	ClearedSessionStates int
	PurgedAgentSessions  int
}

// CleanupStorage expires abandoned uploads, removes expired unreferenced
// snapshots and artifacts while protecting snapshots referenced by active or
// paused jobs and blobs pinned by active readers, purges audit events and old
// closed agent session state past the audit retention window, and removes
// unreferenced blob files after committing the PostgreSQL transaction.
func (s *Store) CleanupStorage(ctx context.Context, reconcileDisk bool) (stats CleanupStats, err error) {
	if s.storage.Volume == nil {
		return stats, nil
	}
	var stagesToRemove []string
	var blobsToRemove []string
	liveStages := map[string]bool{}
	liveBlobs := map[string]bool{}

	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		// 1. Expire open upload sessions.
		rows, err := tx.Query(ctx, `SELECT b.staging_key FROM upload_session_blobs b
			JOIN upload_sessions u ON u.id = b.session_id
			WHERE u.state='OPEN' AND u.expires_at <= $1 AND b.published=false`, now)
		if err != nil {
			return err
		}
		for rows.Next() {
			var k string
			if err := rows.Scan(&k); err != nil {
				rows.Close()
				return err
			}
			stagesToRemove = append(stagesToRemove, k)
		}
		rows.Close()
		tag, err := tx.Exec(ctx, "UPDATE upload_sessions SET state='EXPIRED', reserved_bytes=0 WHERE state='OPEN' AND expires_at <= $1", now)
		if err != nil {
			return err
		}
		stats.ExpiredSessions = int(tag.RowsAffected())

		// 2. Expire abandoned artifact uploads (including STAGED ones whose attempt closed without committing them).
		rows, err = tx.Query(ctx, `SELECT au.staging_key FROM artifact_uploads au
			LEFT JOIN attempts a ON a.id = au.attempt
			WHERE (au.state IN ('OPEN','STAGED') AND au.expires_at <= $1)
			   OR (au.state IN ('OPEN','STAGED') AND a.state NOT IN ('OFFERED','RUNNING','CHECKPOINTING'))`, now)
		if err != nil {
			return err
		}
		for rows.Next() {
			var k string
			if err := rows.Scan(&k); err != nil {
				rows.Close()
				return err
			}
			stagesToRemove = append(stagesToRemove, k)
		}
		rows.Close()
		tag, err = tx.Exec(ctx, `UPDATE artifact_uploads au SET state='EXPIRED'
			FROM attempts a
			WHERE au.attempt = a.id
			  AND ((au.state IN ('OPEN','STAGED') AND au.expires_at <= $1)
			    OR (au.state IN ('OPEN','STAGED') AND a.state NOT IN ('OFFERED','RUNNING','CHECKPOINTING')))`, now)
		if err != nil {
			return err
		}
		stats.ExpiredArtUploads = int(tag.RowsAffected())

		// 3. Delete uncommitted artifacts whose attempt is closed or expired, and expired committed artifacts
		// whose storage_key is not currently pinned by an active reader.
		rows, err = tx.Query(ctx, `SELECT a.id, a.storage_key FROM artifacts a
			JOIN attempts att ON att.id = a.attempt
			WHERE (a.committed=false AND (a.expires_at <= $1 OR att.state NOT IN ('OFFERED','RUNNING','CHECKPOINTING')))
			   OR (a.committed=true AND a.expires_at <= $1)`, now)
		if err != nil {
			return err
		}
		type artCand struct {
			id  int64
			key string
		}
		var artCands []artCand
		for rows.Next() {
			var c artCand
			if err := rows.Scan(&c.id, &c.key); err != nil {
				rows.Close()
				return err
			}
			artCands = append(artCands, c)
		}
		rows.Close()
		for _, c := range artCands {
			if s.storage.Volume.IsPinned(c.key) {
				stats.SkippedPinnedBlobs++
				continue
			}
			if _, err := tx.Exec(ctx, "UPDATE artifact_uploads SET artifact_id=NULL WHERE artifact_id=$1", c.id); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, "DELETE FROM artifacts WHERE id=$1", c.id); err != nil {
				return err
			}
			stats.DeletedArtifacts++
		}

		// 4. Delete expired snapshots that are NOT referenced by any active/paused job or approval record.
		rows, err = tx.Query(ctx, `SELECT s.id FROM snapshots s
			WHERE s.expires_at <= $1
			  AND NOT EXISTS (
			      SELECT 1 FROM jobs j
			      WHERE j.snapshot_id = s.id
			        AND j.state IN ('QUEUED','LEASED','RUNNING','CHECKPOINTING','PAUSED')
			  )
			  AND NOT EXISTS (
			      SELECT 1 FROM approvals ap
			      WHERE ap.snapshot_id = s.id
			  )`, now)
		if err != nil {
			return err
		}
		var expiredSnaps []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			expiredSnaps = append(expiredSnaps, id)
		}
		rows.Close()
		for _, sid := range expiredSnaps {
			if _, err := tx.Exec(ctx, "UPDATE upload_sessions SET snapshot_id=NULL WHERE snapshot_id=$1", sid); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, "UPDATE jobs SET snapshot_id=NULL WHERE snapshot_id=$1 AND state IN ('SUCCEEDED','FAILED','LOST','CANCELLED')", sid); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, "DELETE FROM snapshots WHERE id=$1", sid); err != nil {
				return err
			}
			stats.DeletedSnapshots++
		}

		// 4b. Expire abandoned checkpoint uploads and GC superseded/terminal/expired durable checkpoint links.
		if err := s.cleanupCheckpointStorage(ctx, tx, now, &stagesToRemove, &stats); err != nil {
			return err
		}
		protectedCPBlobs, err := collectOpenCheckpointUploadBlobs(ctx, tx)
		if err != nil {
			return err
		}

		// 5. Recheck blob references and remove unreferenced blobs (skipping pinned keys).
		rows, err = tx.Query(ctx, `SELECT b.owner, b.subject, b.sha256, b.storage_key FROM blobs b
			WHERE NOT EXISTS (SELECT 1 FROM snapshot_blobs sb WHERE sb.owner=b.owner AND sb.subject=b.subject AND sb.sha256=b.sha256)
			  AND NOT EXISTS (SELECT 1 FROM artifacts a WHERE a.owner=b.owner AND a.subject=b.subject AND a.sha256=b.sha256)
			  AND NOT EXISTS (SELECT 1 FROM checkpoint_blobs cb WHERE cb.owner=b.owner AND cb.subject=b.subject AND cb.sha256=b.sha256)
			  AND NOT EXISTS (
			      SELECT 1 FROM upload_sessions u
			      JOIN upload_session_blobs usb ON usb.session_id = u.id
			      WHERE u.owner=b.owner AND u.subject=b.subject AND u.state='OPEN' AND usb.sha256=b.sha256
			  )
			  AND NOT EXISTS (
			      SELECT 1 FROM checkpoint_uploads cu
			      JOIN checkpoint_upload_blobs cub ON cub.upload_id = cu.id
			      WHERE cu.owner=b.owner AND cu.subject=b.subject AND cu.state='OPEN' AND cub.sha256=b.sha256
			  )`)
		if err != nil {
			return err
		}
		type blobCand struct {
			owner, subject, sha, key string
		}
		var blobCands []blobCand
		for rows.Next() {
			var c blobCand
			if err := rows.Scan(&c.owner, &c.subject, &c.sha, &c.key); err != nil {
				rows.Close()
				return err
			}
			if protectedCPBlobs[c.owner+"\x00"+c.subject+"\x00"+c.sha] {
				continue
			}
			blobCands = append(blobCands, c)
		}
		rows.Close()
		for _, c := range blobCands {
			if s.storage.Volume.IsPinned(c.key) {
				stats.SkippedPinnedBlobs++
				continue
			}
			if _, err := tx.Exec(ctx, "DELETE FROM blobs WHERE owner=$1 AND subject=$2 AND sha256=$3", c.owner, c.subject, c.sha); err != nil {
				return err
			}
			blobsToRemove = append(blobsToRemove, c.key)
			stats.DeletedBlobs++
		}

		if s.storage.AuditRetention > 0 {
			cutoff := now.Add(-s.storage.AuditRetention)
			if _, err := tx.Exec(ctx, "DELETE FROM audit_events WHERE occurred_at < $1", cutoff); err != nil {
				return err
			}
			cleared, purged, err := cleanupAgentSessions(ctx, tx, cutoff)
			if err != nil {
				return err
			}
			stats.ClearedSessionStates = cleared
			stats.PurgedAgentSessions = purged
			if err := cleanupServiceHealthEvents(ctx, tx, cutoff); err != nil {
				return err
			}
		}

		if reconcileDisk {
			r1, err := tx.Query(ctx, `SELECT b.staging_key FROM upload_session_blobs b
				JOIN upload_sessions u ON u.id = b.session_id
				WHERE u.state='OPEN' AND b.published=false`)
			if err != nil {
				return err
			}
			for r1.Next() {
				var k string
				if err := r1.Scan(&k); err != nil {
					r1.Close()
					return err
				}
				liveStages[k] = true
			}
			r1.Close()
			r2, err := tx.Query(ctx, "SELECT staging_key FROM artifact_uploads WHERE state='OPEN'")
			if err != nil {
				return err
			}
			for r2.Next() {
				var k string
				if err := r2.Scan(&k); err != nil {
					r2.Close()
					return err
				}
				liveStages[k] = true
			}
			r2.Close()
			r2b, err := tx.Query(ctx, `SELECT cub.staging_key FROM checkpoint_upload_blobs cub
				JOIN checkpoint_uploads cu ON cu.id = cub.upload_id
				WHERE cu.state='OPEN' AND cub.published=false`)
			if err != nil {
				return err
			}
			for r2b.Next() {
				var k string
				if err := r2b.Scan(&k); err != nil {
					r2b.Close()
					return err
				}
				liveStages[k] = true
			}
			r2b.Close()
			r3, err := tx.Query(ctx, "SELECT storage_key FROM blobs")
			if err != nil {
				return err
			}
			for r3.Next() {
				var k string
				if err := r3.Scan(&k); err != nil {
					r3.Close()
					return err
				}
				liveBlobs[k] = true
			}
			r3.Close()
		}
		return nil
	})
	if err != nil {
		return stats, err
	}
	for _, k := range stagesToRemove {
		s.storage.Volume.RemoveStage(k)
	}
	for _, k := range blobsToRemove {
		s.storage.Volume.RemoveBlob(k)
	}
	if reconcileDisk {
		rs, rb, rerr := s.storage.Volume.ReconcileDisk(liveStages, liveBlobs)
		if rerr != nil {
			return stats, rerr
		}
		stats.RemovedOrphanStages = rs
		stats.RemovedOrphanBlobs = rb
	}
	return stats, nil
}

type VerifyStats struct {
	BlobsVerified       int `json:"blobs_verified"`
	SnapshotsVerified   int `json:"snapshots_verified"`
	ArtifactsVerified   int `json:"artifacts_verified"`
	CheckpointsVerified int `json:"checkpoints_verified"`
}

// VerifyStorageIntegrity verifies every live blob, snapshot reference,
// committed artifact, and durable checkpoint blob in PostgreSQL against the
// restored persistent volume.
func (s *Store) VerifyStorageIntegrity(ctx context.Context) (stats VerifyStats, err error) {
	if s.storage.Volume == nil {
		return stats, ErrStorageUnavailable
	}
	type blobRow struct {
		key  string
		size int64
		sha  string
	}
	var blobs []blobRow
	var cpBlobs []checkpointBlobVerifyRow
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		rows, err := tx.Query(ctx, "SELECT storage_key, size, sha256 FROM blobs ORDER BY storage_key")
		if err != nil {
			return err
		}
		for rows.Next() {
			var b blobRow
			if err := rows.Scan(&b.key, &b.size, &b.sha); err != nil {
				rows.Close()
				return err
			}
			blobs = append(blobs, b)
		}
		rows.Close()
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM snapshots").Scan(&stats.SnapshotsVerified); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM artifacts WHERE committed=true").Scan(&stats.ArtifactsVerified); err != nil {
			return err
		}
		cpBlobs, err = collectCheckpointBlobsForVerify(ctx, tx)
		if err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return stats, err
	}
	verifiedKeys := make(map[string]bool, len(blobs))
	for _, b := range blobs {
		if err := s.storage.Volume.VerifyBlob(b.key, b.size, b.sha); err != nil {
			return stats, err
		}
		verifiedKeys[b.key] = true
		stats.BlobsVerified++
	}
	verifiedCPs := map[int64]bool{}
	for _, cb := range cpBlobs {
		if !verifiedKeys[cb.storageKey] {
			if err := s.storage.Volume.VerifyBlob(cb.storageKey, cb.size, cb.sha256); err != nil {
				return stats, err
			}
			verifiedKeys[cb.storageKey] = true
		}
		verifiedCPs[cb.checkpointID] = true
	}
	stats.CheckpointsVerified = len(verifiedCPs)
	return stats, nil
}
