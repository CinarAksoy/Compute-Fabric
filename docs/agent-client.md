# Programmatic Agent Client Guide (Step 7)

The `internal/client.AgentClient` package exposes typed, context-aware operations for preparing immutable project snapshots, uploading only missing authorized blobs with resumption across restarts, submitting snapshot-backed jobs, and streaming verified output artifacts. No interactive CLI actions are required after initial credential provisioning; the future MCP server (Step 9) can call these exact same operations.

## Required Scopes

Permissions are separated from job submission and checked on every request, including retries and byte-range reads:

| Scope | Operations |
| --- | --- |
| `workspaces:write` | `BeginOrResumeUpload`, `GetUploadSession`, `UploadBlobChunk`, `UploadSnapshotBlobs`, `CancelUploadSession`, `CommitSnapshot` |
| `workspaces:read` | `GetSnapshot` |
| `jobs:submit` | `SubmitJob` (snapshot must belong to the same `(owner, subject)` and be unexpired) |
| `jobs:read` | `GetJob` |
| `devices:read` | `ListDevices` |
| `artifacts:read` | `ListArtifacts`, `GetArtifact`, `ReadArtifactRange`, `DownloadArtifact` |

Foreign subjects receive `404 NOT_FOUND` on unknown or inaccessible sessions, snapshots, jobs, and artifacts. Blob deduplication is strictly partitioned by `(owner, subject)` using random opaque on-disk storage keys, so one subject can never infer whether another subject uploaded a file.

## Reproducible Go Example

```go
package example

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/workspace"
)

func RunRemoteInventory(ctx context.Context, endpoint, caPath, callerToken, projectRoot, outDir string) error {
	httpClient, err := client.NewHTTP(endpoint, caPath)
	if err != nil {
		return err
	}
	ac := client.NewAgentClient(httpClient, callerToken)

	// 1. Prepare deterministic local snapshot (excludes .git, .env, *.secret, secrets/, caches).
	prepared, err := ac.PrepareSnapshot(ctx, workspace.PrepareOptions{
		Root: projectRoot,
	})
	if err != nil {
		return fmt.Errorf("prepare snapshot: %w", err)
	}
	fmt.Printf("Prepared %d files (%d bytes), excluded %d paths, digest=%s\n",
		len(prepared.Manifest.Files), prepared.TotalBytes, len(prepared.Excluded), prepared.ManifestDigest)

	// 2. Begin or resume upload session (idempotent via persisted operation key).
	uploadKey := "inventory-upload-" + prepared.ManifestDigest[:16]
	session, err := ac.BeginOrResumeUpload(ctx, uploadKey, prepared)
	if err != nil {
		return fmt.Errorf("begin upload: %w", err)
	}

	// 3. Stream only missing blobs from their confirmed offsets.
	stats, err := ac.UploadSnapshotBlobs(ctx, session, prepared, client.UploadOptions{})
	if err != nil {
		return fmt.Errorf("upload blobs: %w", err)
	}
	fmt.Printf("Uploaded %d bytes (reused %d blobs / %d bytes)\n",
		stats.BytesTransmitted, stats.BlobsReused, stats.BytesReused)

	// 4. Commit immutable snapshot (idempotent on lost ack).
	snap, err := ac.CommitSnapshot(ctx, session.SessionID, prepared.ManifestDigest)
	if err != nil {
		return fmt.Errorf("commit snapshot: %w", err)
	}

	// 5. Submit inventory job referencing immutable snapshot ID and manifest digest.
	jobKey := "inventory-job-" + snap.SnapshotID
	sub, err := ac.SubmitJob(ctx, jobKey, scheduler.Spec{
		Command:      "inventory",
		Arguments:    []string{},
		Workspace:    "demo",
		Requirements: scheduler.Requirements{CPU: 1, Memory: 64, OS: "ANY", Arch: "ANY"},
		Timeout:      60,
		Retry:        scheduler.Retry{Max: 1},
		Snapshot: &scheduler.SnapshotRef{
			SnapshotID:     snap.SnapshotID,
			ManifestDigest: snap.ManifestDigest,
		},
	})
	if err != nil {
		return fmt.Errorf("submit job: %w", err)
	}

	// 6. Poll job completion (resilient across Worker disconnect & Controller restart).
	for {
		job, err := ac.GetJob(ctx, sub.JobID)
		if err != nil {
			return err
		}
		if job.State == "SUCCEEDED" {
			break
		}
		if job.State == "FAILED" || job.State == "LOST" {
			return fmt.Errorf("job %s ended in %s (%s)", job.JobID, job.State, job.FailureDetail)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}

	// 7. List and download verified inventory.json via resumable HTTP Range streaming.
	arts, err := ac.ListArtifacts(ctx, sub.JobID, client.ListArtifactsOptions{})
	if err != nil {
		return err
	}
	dest := filepath.Join(outDir, "inventory.json")
	dl, err := ac.DownloadArtifact(ctx, sub.JobID, arts.Artifacts[0].ArtifactID, dest, client.DownloadOptions{})
	if err != nil {
		return err
	}

	raw, err := os.ReadFile(dest)
	if err != nil {
		return err
	}
	var report struct {
		ComputedManifestDigest string                `json:"computed_manifest_digest"`
		Files                  []workspace.FileEntry `json:"files"`
	}
	if err := json.Unmarshal(raw, &report); err != nil {
		return err
	}
	if report.ComputedManifestDigest != prepared.ManifestDigest {
		return fmt.Errorf("remote inventory digest mismatch: %s != %s", report.ComputedManifestDigest, prepared.ManifestDigest)
	}
	fmt.Printf("Verified remote inventory %s (sha256=%s, %d files)\n", dest, dl.VerifiedSHA256, len(report.Files))
	return nil
}
```

## Error Handling, Retry Limits, Quota Recovery, and Expiry

- **Structured errors (`*client.APIError`):** Every HTTP response carries `X-Request-Id`. Error responses include `code`, `message`, `request_id`, `retryable`, and optional `retry_after_seconds`.
  - Retry only `503 UNAVAILABLE` and transport errors (`client.ErrUnavailable`) using the same persisted `Idempotency-Key`, session ID, or `Upload-Offset` / `Range` offset.
  - Do not blindly retry `400 INVALID_ARGUMENT`, `403 FORBIDDEN`, `404 NOT_FOUND`, `409 IDEMPOTENCY_CONFLICT`, `409 OFFSET_CONFLICT`, `409 STATE_CONFLICT`, `410 EXPIRED`, `416 RANGE_NOT_SATISFIABLE`, `422 INTEGRITY_ERROR`, or `507 QUOTA_EXCEEDED`.
  - If a local file changes during capture or upload, `PrepareSnapshot` or `UploadSnapshotBlobs` aborts with `workspace.ErrSourceChanged`; prepare a fresh snapshot with a new idempotency key rather than uploading mismatched bytes.
- **Retry and staging limits:**
  - Job execution retries remain bounded by `retry_policy.max_execution_attempts` (`1..3`).
  - Pre-launch Worker staging failures (`DECLINE_REASON_STAGING_FAILED`) do not consume execution budget, but are bounded to **3 consecutive staging failures per job** before the Controller closes the job as `FAILED` with `failure_detail`.
  - Artifact upload failures on a completed task report `RESULT_OUTCOME_TRANSFER_FAILED` (never `SUCCEEDED` with missing required outputs).
- **Client transfer cancellation and quota recovery:**
  - Cancelling `ctx` stops client chunk transfers independently of any submitted job.
  - Calling `CancelUploadSession` (`DELETE /v1/workspace-uploads/{id}`) immediately sets `state=CANCELLED`, releases the session's `reserved_bytes` quota, and deletes staged files without affecting jobs.
  - Abandoned `OPEN` upload sessions expire after `FABRIC_UPLOAD_SESSION_TTL` (default 1 hour); periodic reconciliation and Controller startup reclaim their reserved quota and staging files automatically.
- **Expired artifact and snapshot behavior:**
  - `GET /v1/jobs/{id}/artifacts` and `GET /v1/jobs/{id}/artifacts/{artifact_id}` keep committed metadata visible until cleanup removes the record and explicitly return `"expired": true` once `now >= expires_at`.
  - Attempting to stream content for an expired artifact (`GET /v1/jobs/{id}/artifacts/{artifact_id}/content`) returns `410 EXPIRED`.
  - Active HTTP/gRPC readers pin the underlying storage key so cleanup never deletes bytes mid-stream. Active or paused jobs (`QUEUED`, `LEASED`, `RUNNING`, `CHECKPOINTING`, `PAUSED`) protect their referenced snapshots from collection even past `expires_at`.
- **Audit events:** PostgreSQL records scoped audit entries in `audit_events` for `upload.begin` (including quota denials), `upload.cancel`, `snapshot.commit`, `job.submit_snapshot`, and `artifacts.commit_with_result`.

## Backup and Restore Procedure (Database + Artifact Volume)

Both PostgreSQL and the Controller artifact volume (`FABRIC_ARTIFACT_DIR`) must be backed up and restored together:

1. Quiesce or pause new uploads, then dump PostgreSQL (`pg_dump -U postgres -Fc fabric > backups/fabric.dump`) and archive the artifact volume (`tar -czf backups/artifacts.tar.gz -C /artifacts .`).
2. Restore the PostgreSQL dump into an isolated database (`pg_restore --exit-on-error`) and extract `artifacts.tar.gz` into an isolated directory owned by container UID `10001:10001`.
3. Run `controller verify-storage` pointing `FABRIC_DATABASE_URL` and `FABRIC_ARTIFACT_DIR` at the isolated copies. The command verifies that every live row in `blobs` exists on disk with matching byte length and SHA-256 digest and reports verified blob, snapshot, and artifact counts.
