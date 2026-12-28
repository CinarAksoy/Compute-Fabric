# ADR 005 · Workspace snapshots and verifiable artifacts

**Status:** Specified for Step 7 implementation and verification.

## Context

Steps 1–6 established the durable Controller, scoped caller identities, mTLS Worker enrollment, single-slot leasing and fencing, owner-idle GPU placement, and cooperative CPU checkpoints for preinstalled commands (`sum`, `gpu_demo`, `batch`). Coding agents need a safe way to send an immutable snapshot of selected project files—including approved uncommitted edits—to a remote Worker and retrieve verified machine-readable outputs even after the Worker disconnects or the Controller restarts.

## Decisions

### 1. Snapshot identity and canonical manifest

- A workspace snapshot is an immutable content-addressed file set identified by an opaque Controller ID (`S<id>`, positive decimal up to 18 digits) and a versioned SHA-256 `manifest_digest`.
- Canonical manifest v1 serializes sorted relative file entries as compact UTF-8 JSON with no trailing newline:
  `{"version":1,"files":[{"path":"...","size":123,"sha256":"<64-hex>"}]}`
- Entries are sorted in ascending UTF-8 byte order by `path`. `manifest_digest` is the lowercase hex SHA-256 of this canonical JSON. Optional Git provenance (`git_revision`, `dirty`) is stored alongside the snapshot metadata and excluded from `manifest_digest` so identical file bytes always yield the same digest.
- Path rules enforce cross-platform Windows and Linux safety: relative POSIX paths only (`/` separator), no leading or trailing slashes, no `.` or `..` segments, no NUL or control characters, no Windows reserved device names (`CON`, `PRN`, `AUX`, `NUL`, `COM1`–`COM9`, `LPT1`–`LPT9`), no alternate data streams (`:`), no trailing dots or spaces on segments, no symlinks or Windows reparse points/junctions, and no case-folding or Unicode NFC collisions.
- Owner policy exclusions (`.git`, `.env*`, `*.pem`, `*.key`, `secrets/`, `*.secret`, `.aws/`, `.ssh/`, Worker state, build caches, etc.) are applied before opening or reading file bytes so excluded secrets never leave the client.
- Limits: at most 2,000 files per snapshot, 240-byte path length, 16 MiB per file, and 64 MiB total snapshot bytes (configurable bounds for tests).
- Capture detects source mutations before and during hashing/upload (`ErrSourceChanged`) and aborts rather than uploading mismatched bytes. Committed snapshots are immutable and unaffected by subsequent local edits.

### 2. Scoped authorization, namespace isolation, and error model

- Permissions are separated into distinct caller scopes:
  - `workspaces:write`: open/resume/inspect/cancel upload sessions, upload blob chunks, commit snapshots.
  - `workspaces:read`: inspect committed snapshot metadata.
  - `artifacts:read`: list job artifacts, inspect artifact metadata, stream/range-read artifact content.
  - `jobs:submit`, `jobs:read`, `jobs:control`, `devices:read`: unchanged from v1.
- Every upload session, blob, snapshot, job, and artifact is bound to the authenticated `(owner, subject)`. A foreign subject receives `404 NOT_FOUND` on unknown or inaccessible resources.
- Deduplication is strictly scoped to `(owner, subject)` with opaque random `storage_key` filenames on disk. A second subject cannot enumerate, fetch, attach, or infer whether the first subject uploaded a given SHA-256 digest.
- HTTP responses include a safe `X-Request-Id` header. Structured error bodies include `code`, `message`, `request_id`, and `retryable` (with optional `retry_after_seconds`), distinguishing missing scope (`403 FORBIDDEN`), inaccessible objects (`404 NOT_FOUND`), malformed input/manifest (`400 INVALID_ARGUMENT`), offset/state/idempotency conflicts (`409 OFFSET_CONFLICT` / `STATE_CONFLICT` / `IDEMPOTENCY_CONFLICT`), expiry (`410 EXPIRED`), invalid byte ranges (`416 RANGE_NOT_SATISFIABLE`), integrity/corruption errors (`422 INTEGRITY_ERROR`), storage quota exhaustion (`507 QUOTA_EXCEEDED`), and transient unavailability (`503 UNAVAILABLE`).

### 3. Persistent volume storage, resumable streaming transfer, and quotas

- The Controller stores immutable blob bytes and private staging files on a Controller-managed persistent volume (`FABRIC_ARTIFACT_DIR`, mounted as a persistent Docker volume in the Oracle Compose deployment) with opaque storage keys:
  - `staging/<staging_key>`: private partial uploads, never readable as committed content.
  - `blobs/<key[:2]>/<storage_key>`: immutable verified content published via flush + atomic rename before PostgreSQL commits references.
- PostgreSQL schema migration `004.sql` (schema version 4) adds `blobs`, `upload_sessions`, `upload_session_blobs`, `snapshots`, `snapshot_blobs`, `artifact_uploads`, `artifacts`, `audit_events`, and snapshot/staging columns on `jobs`.
- Existing job JSON (16,384 bytes) and gRPC message (65,536 bytes) limits are preserved:
  - Client blob uploads stream bounded chunks (`PATCH /v1/workspace-uploads/{id}/blobs/{digest}`, `application/octet-stream`, `Upload-Offset`, max 1 MiB per chunk) directly to staging files.
  - Client artifact reads stream bounded byte ranges (`GET /v1/jobs/{id}/artifacts/{artifact_id}/content`, `Range: bytes=start-end`, `200`/`206`) directly from disk while pinning active readers against concurrent deletion.
  - Worker transfers use unary mTLS gRPC RPCs (`GetSnapshotManifest`, `ReadSnapshotBlobChunk`, `BeginArtifactUpload`, `WriteArtifactChunk`, `CommitArtifact`) with 32 KiB max chunk payloads, enforcing Worker certificate, assignment, attempt, fencing token, and unexpired lease on every call.
- Overlapping identical chunks succeed idempotently; overlapping conflicting bytes are rejected (`409 OFFSET_CONFLICT` / gRPC `ALREADY_EXISTS`). Gaps (`offset > confirmed_offset`) are rejected. Corrupt final digests fail (`422 INTEGRITY_ERROR` / `INVALID_ARGUMENT`) and clear staged data without publishing.
- Storage budgets (global and per-`(owner, subject)`) are reserved atomically inside the PostgreSQL transaction before accepting bytes. Cancelling or expiring a session releases its reservation.

### 4. Worker staging, allowlisted inventory program, and fenced artifact publication

- Existing command/workspace pairs (`sum`, `gpu_demo`, `batch` in workspace `demo`) remain unchanged. Eligible snapshot jobs carry an immutable `snapshot: {snapshot_id, manifest_digest}` inside `JobSpec` and its canonical SHA-256 fingerprint. Absent `snapshot` preserves byte-for-byte existing CPU, GPU, and batch fingerprints.
- Step 7 adds one trusted, preinstalled allowlisted command: `inventory` in workspace `demo` (`cmd/inventory/`), which takes empty `arguments: []` and requires `snapshot`. Source files never select or supply an executable.
- Workers advertise `capabilities.workspace = {version: 1, max_snapshot_bytes, max_artifact_bytes}` and `{command_id: "inventory", workspace_id: "demo"}` only when `FABRIC_INVENTORY_EXECUTABLE` is configured. Scheduling gates offers and offer replays on `ClaimWorkRequest.workspace_version = 1`; legacy Workers never receive snapshot jobs.
- The Worker accepts the lease (`AcceptAttempt` carrying `snapshot_id`) before fetching inputs, renews the lease during staging, reserves local disk, downloads missing blobs in bounded chunks, verifies every SHA-256 digest, and materializes a private attempt directory (`<workspace>/attempts/<attempt_id>/{input,scratch,output}`). Owner activity and lease authority are checked throughout transfer and immediately before launch.
- Pre-launch staging failures confirm non-launch and call `RejectAttempt` with `DECLINE_REASON_STAGING_FAILED` and a bounded diagnostic detail. The Controller bounds repeated staging declines (at most 3 per job) before closing the job as `FAILED` with an explanation.
- After process exit, the Worker validates only declared output paths under `output/` (`inventory.json` required on exit 0; optional `diagnostic.txt` on failure), uploads them under the active lease via `BeginArtifactUpload`/`WriteArtifactChunk`/`CommitArtifact`, and includes the resulting `ArtifactRef` list in `ReportResult`.
- `ReportResult` atomically verifies that all listed artifacts belong to `(job, attempt)`, enforces presence of required outputs on `EXITED` code 0, marks those artifacts committed, and closes the attempt/job in one transaction. Uncommitted uploads from stale, failed, or expired attempts are never exposed and are reclaimed after expiry. A transfer failure uses `RESULT_OUTCOME_TRANSFER_FAILED` so callers can distinguish a failed transfer from a failed task.
- Future workspace-backed checkpoint resumes bind to the immutable `snapshot.manifest_digest` recorded in `JobSpec`; Step 6 checkpoint generations remain private to their registered Worker.

### 5. Retention, cleanup, and backup/restore

- Default retention deadlines: upload sessions expire after 1 hour; committed snapshots and artifacts expire after 24 hours (configurable on the Controller for testing).
- Cleanup runs periodically and at startup under the transaction lock: it expires abandoned upload sessions and uncommitted artifact uploads, protects snapshots referenced by active or paused jobs (`QUEUED`, `LEASED`, `RUNNING`, `CHECKPOINTING`, `PAUSED`), skips blobs pinned by active HTTP/gRPC readers, rechecks references before removing blob rows, unlinks unreferenced files after commit, and reconciles orphaned staging/blob files on startup.
- Backup and restore cover both PostgreSQL (`pg_dump -Fc`) and the Controller artifact volume (`tar`), verified by checking every live `blobs`, `snapshots`, and `artifacts` record against the restored volume's file sizes and SHA-256 digests.

## Consequences

- Agents and programmatic Go clients can prepare deterministic local snapshots, upload only missing authorized blobs with resume across restarts, execute a verified remote inventory, and stream back trusted reports after the Worker goes offline.
- Existing `sum`, `gpu_demo`, and `batch` jobs, schema-3 databases, and legacy Step 4/5/6 Workers continue working unchanged.
- Step 8 can reuse the exact same snapshot upload, Worker staging, and artifact publication protocol for an isolated container test runner.
