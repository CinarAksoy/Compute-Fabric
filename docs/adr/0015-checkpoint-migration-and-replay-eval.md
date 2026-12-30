# ADR-015: Cross-Device Checkpoint Migration and Deterministic Replay/Evaluation

- **Status:** Accepted (Step 19)
- **Date:** 2026-12-31
- **Supersedes / extends:** Extends [ADR-001](0001-controller-and-worker-boundaries.md), [ADR-002](0002-job-attempt-and-lease-protocol.md), [ADR-004](0004-cooperative-checkpoint-and-resume.md), [ADR-005](0005-workspace-snapshots-and-artifacts.md), [ADR-007](0007-mcp-server-and-delegated-permissions.md), [ADR-008](0008-automatic-compute-selection.md), [ADR-009](0009-agent-sessions-monitoring-and-dispatch.md), and [ADR-013](0013-linux-worker-job-runner-and-overflow.md).

## Context

Through Step 18, Compute Fabric supports cooperative pause/resume (`batch`, [ADR-004](0004-cooperative-checkpoint-and-resume.md)), content-addressed workspace snapshots and artifacts ([ADR-005](0005-workspace-snapshots-and-artifacts.md)), native Windows AMD64 and Linux ARM64/AMD64 execution ([ADR-013](0013-linux-worker-job-runner-and-overflow.md)), and Python/TypeScript SDKs ([ADR-014](0014-python-and-typescript-sdks.md)). However, Step 6 checkpoints are stored strictly on the originating Worker's local disk (`LOCAL_ONLY`): if a laptop or desktop Worker pauses on owner activity and remains offline, no other Worker in the fleet can resume the job. In addition, operators and agent developers have no deterministic, zero-side-effect replay mechanism to evaluate candidate delegation, routing, approval, or checkpoint policies against recorded job/session traces without dispatching live compute.

Step 19 completes Phase 6 with two additive capabilities over **`OpenAPI v1.9.0`**, additive `WorkerService` RPCs (`checkpoint_version = 2`), and PostgreSQL migration **`009.sql` (schema `8 -> 9`)**, while preserving 100% backward compatibility with all Step 1–18 jobs, `LOCAL_ONLY` checkpoints, and `checkpoint_version = 1` Workers.

## Decision

### 1. Durable Checkpoint Lifecycle (`LOCAL_ONLY` vs `DURABLE_CONTROLLER`)

Checkpoints now record an explicit `storage_mode`:

- **`LOCAL_ONLY` (default, Step 6 compatible):** Checkpoint segments and manifests reside solely on the producing Worker's local state directory. All pre-Step 19 rows in `checkpoints` default to `storage_mode = 'LOCAL_ONLY'` and `portable = false`.
- **`DURABLE_CONTROLLER` (opt-in via `checkpoint_policy.migratable: true`):** After a `batch` workload exits cooperatively with code `75` and passes local `checkpoint.VerifyManifest`, a `checkpoint_version = 2` Worker uploads the verified manifest and any missing immutable segment blobs to the Controller before calling `CommitCheckpoint`:
  1. **`BeginCheckpointUpload`:** Authenticated over Worker mTLS and fenced by `(job_id, attempt_id, fencing_token)` on an active `CHECKPOINTING` attempt. Declares `manifest_digest`, `manifest_size`, and the list of `CheckpointBlobDescriptor(name, sha256, size)` segments. Reuses Step 7's content-addressed `blobs(owner, subject, sha256)` table and `artifact.Volume` so unchanged segments from earlier generations (`N-1`, `N-2`, …) are deduplicated and skipped; only `missing_blobs` are returned with `upload_id` (`CU<n>`), `chunk_size_bytes = 32768`, and `expires_at`. Enforces `SubjectQuotaBytes` and `GlobalBudgetBytes` identically to workspace/artifact uploads.
  2. **`WriteCheckpointBlobChunk`:** Fenced, resumable `32 KiB` chunk upload per missing blob into `artifact.Volume` staging storage. Validates offset continuity, verifies the final SHA-256 digest on completion, and promotes each verified blob atomically into `blobs`.
  3. **`CommitCheckpoint` (with `checkpoint_upload_id` and `portable: true`):** Inside the single advisory-locked commit transaction, the Controller verifies that the upload belongs to the active attempt, every referenced manifest and segment blob is durably staged in `blobs`, and the canonical manifest JSON matches `manifest_digest`, `processed_records`, `total_records`, and `total_bytes`. It links rows into `checkpoint_blobs`, stores bounded inline manifest bytes (`<= 49152` bytes, `MaxInlineCheckpointManifestBytes`) in `checkpoints.manifest_json` when within the inline cap, stamps `storage_mode = 'DURABLE_CONTROLLER'`, `portable = true`, `source_os`, `source_arch`, and `expires_at = now + CheckpointTTL`, and transitions the job to `PAUSED`.
- **Safe degradation on upload failure:** If a durable upload fails due to quota exhaustion, transient disconnect, or approaching checkpoint grace deadline, the Worker preserves verified local progress by committing the checkpoint as `LOCAL_ONLY` (omitting `checkpoint_upload_id` and `portable`) rather than discarding work.
- **Retention and garbage collection:** `StorageConfig.CheckpointTTL` defaults to `DefaultCheckpointTTL = 24 * time.Hour`. `CleanupStorage` expires abandoned `checkpoint_uploads` and purges unreferenced `checkpoint_blobs` once a checkpoint is superseded by a newer generation, expired past `expires_at`, or its parent job reaches a terminal state (`SUCCEEDED`, `FAILED`, `CANCELLED`). `controller verify-storage` verifies every committed `checkpoint_blobs` entry on disk against its recorded SHA-256 and byte length alongside `snapshot_blobs` and `artifacts`.

### 2. Portability and Cross-Device Scheduling Policy

Cross-device resumption is strictly opt-in and gated on explicit portability invariants:

- **Same-device fast path (locality-first):** If the claiming Worker is the checkpoint's producing device (`cp.Device == w.ID`), any Worker with `checkpoint_version >= 1` and matching `(format_version, runtime_version)` may resume locally (`LOCAL_ONLY` or `DURABLE_CONTROLLER`). When the originating Worker is fresh and `READY`, scheduling prefers locality over migrating to a remote Worker so local disks are reused first.
- **Cross-device migration eligibility:** A different Worker (`cp.Device != w.ID`) may claim a `PAUSED` checkpointed job **only if ALL** of the following hold:
  1. `cp.StorageMode == "DURABLE_CONTROLLER"` and `cp.Portable == true`.
  2. Both the Worker's `Capabilities.checkpoint.version >= 2` and `ClaimWorkRequest.checkpoint_version >= 2`.
  3. `cp.FormatVersion` and `cp.RuntimeVersion` match the Worker's advertised checkpoint capability.
  4. `JobSpec.Requirements` (`OS`, `Architecture`, `LogicalCpuCores`, `MemoryMib`, with active service capacity subtracted) match the target Worker.
- **Strict pinning for non-portable / GPU / legacy work:** `LOCAL_ONLY` checkpoints, `portable == false` checkpoints, and architecture- or CUDA/GPU-locked workloads remain strictly pinned to compatible/originating targets and are never offered for remote migration. Legacy `checkpoint_version = 1` Workers never receive `migratable: true` jobs or remote-migration offers.
- **Provenance and audit trail:** When a resuming attempt is allocated on a Worker different from `cp.Device`, the Controller records `attempts.migrated_from_device = cp.Device` (exposed as `migrated_from_device_id` on `Attempt`, `AttemptTimelineEntry`, and `JobLatestAttemptSummary`) and emits a `checkpoint.migrate` row in `audit_events`.
- **Zero-cost pre-accept decline:** If the target Worker fails to download or SHA-256-verify the durable checkpoint before `AcceptAttempt`, it calls `RejectAttempt` with `confirmed_never_launched: true` and `DECLINE_REASON_CHECKPOINT_UNAVAILABLE`. The Controller refunds/preserves the execution attempt budget without mutating or corrupting the durable checkpoint.

### 3. Cross-Device Verification Semantics (`internal/checkpoint`)

In [checkpoint.go](../../internal/checkpoint/checkpoint.go) and [helper.go](../../internal/checkpoint/helper.go), checkpoint manifests bind `DeviceID` to the producing Worker so local corruption or cross-job spoofing cannot pass verification. To support heterogeneous cross-device migration (for example, `WINDOWS/AMD64` `W1` -> `LINUX/ARM64` `W2`) without weakening integrity:

1. **Before `AcceptAttempt`:** When a Worker receives a `WorkOffer` with `resume_checkpoint.device_id != w.Device` and `storage_mode == DURABLE_CONTROLLER`, it calls fenced `ReadCheckpointManifest` and `ReadCheckpointBlobChunk` (validating that the requested checkpoint and blob belong strictly to `attempt.resume_checkpoint` — zero cross-job or cross-owner access), stages missing segments atomically into `jobs/<jobID>/{manifests,segments}` via `localstate.Write`, and runs `checkpoint.VerifyManifest` with `Binding.DeviceID = resume_checkpoint.device_id` (the *producing* `source_device_id`), verifying `manifest_digest`, every segment SHA-256, and every record line's continuity.
2. **After `AcceptAttempt`:** While resuming, `batch` reads the verified prior segments (bound to `source_device_id`) and stamps the *resuming* Worker's own `device_id` (`W2`) on newly produced generation manifests and `output/final-manifest.json`.
3. **Backward compatibility:** Same-device resumes pass `source_device_id == device_id`, preserving identical behavior and full compatibility with all existing unit and Python interop tests.

### 4. Deterministic Replay and Evaluation Architecture

Step 19 introduces a read-only, deterministic replay and policy evaluation engine (`internal/eval/`, HTTP `/v1/replays`, and CLI `fabric eval`):

- **Endpoints and identifiers:**
  - `POST /v1/replays` (requires `Idempotency-Key`, returns `201` on new evaluation / `200` on idempotent replay; IDs `EV<n>` from `replay_evaluation_ids`).
  - `GET /v1/replays` (lists bounded `EvalReportSummary` records visible to the caller).
  - `GET /v1/replays/{id}` (returns the full persisted `EvalReport`).
  - Access control mirrors monitoring/job inspection: self-scoped callers with `jobs:read` may replay their own jobs/sessions; non-delegated owners with `monitoring:read` or `audit:read` may replay any job, session, or trace under their owner namespace. Foreign-owner or unauthorized cross-subject requests fail closed (`403`/`404`).
- **Immutable recorded inputs:** Replays evaluate immutable recorded data from a `job` (`J<n>`), `session` (`AS<n>`), `trace` (`tr_<hex>`), or offline JSON fixture directory (`fabric eval suite --fixtures <dir>`) against an optional candidate `ReplayPolicy` (allowed projects, preapproved/requestable/prohibited profiles, CPU/memory/timeout ceilings, `require_migratable_checkpoints`, target OS/arch preference per [ADR-008](0008-automatic-compute-selection.md), and expected terminal state).
- **Strict `side_effects: "disabled"` invariant (defense in depth):** Enforced simultaneously at four layers:
  1. **OpenAPI (`v1.9.0`):** `side_effects: {type: string, const: disabled}` required on `CreateReplayRequest` and `EvalReport`.
  2. **Go API & `internal/eval/`:** Any value other than `"disabled"` returns `400 INVALID_ARGUMENT`; the engine holds read-only trace snapshots and never dispatches Workers, mutates `jobs`/`attempts`/`approvals`/`services`, or makes outbound workload network calls.
  3. **PostgreSQL (`009.sql`):** `CHECK (side_effects = 'disabled')` on `replay_evaluations`.
  4. **CLI (`fabric eval`):** Refuses any non-`"disabled"` mode and supports fully offline suite execution (`exit 0` on pass, `exit 1` on regression).
- **Bounded, redacted `eval-report.json`:** Every report is capped at `<= 128 KiB` (enforced in Go and via PostgreSQL `CHECK (octet_length(report_json) <= 131072)`), sets `redacted: true`, strips bearer tokens, secrets, raw stdout/stderr, and raw file bodies, and records `diffs` (`check`, `passed`, `recorded`, `candidate`, `reason_code`, optional `detail`), `pass_rate`, and `summary` (including `migrations_observed` and `migrated_from_device_ids`). Every server-side replay emits a `replay.run` audit event.

### 5. Schema `8 -> 9` (`009.sql`) and Protocol Compatibility

- `internal/store/009.sql` is purely additive over schemas `1..8`: adds nullable/defaulted columns on `checkpoints` and `attempts`, creates `checkpoint_upload_ids`, `replay_evaluation_ids`, `checkpoint_uploads`, `checkpoint_upload_blobs`, `checkpoint_blobs`, and `replay_evaluations`. Zero existing rows are mutated.
- All additive fields on existing protobuf messages (`CheckpointPolicy.migratable`, `CheckpointRef.storage_mode/portable/source_os/source_arch/durable_blob_count/durable_bytes`, `CommitCheckpointRequest.checkpoint_upload_id/portable`) use proto3 `optional` presence so serialized defaults and JSON/OpenAPI examples remain 100% compatible with Step 1–18 artifacts.

## Consequences

- Interrupted migratable `batch` workloads can pause on Windows AMD64, upload deduplicated segments to the Controller, and resume cleanly on Oracle Linux ARM64 (or any eligible Worker) with full SHA-256 and record-continuity verification before `AcceptAttempt`.
- Non-portable and `LOCAL_ONLY` workloads retain strict locality guarantees with zero unintended cross-device movement.
- Operators and agent developers gain repeatable, zero-side-effect regression testing over recorded production/staging traces (`POST /v1/replays` and offline `fabric eval suite`).
- Live Oracle ARM64 upgrade from `:step14` (schema `8`) to `:step19` (schema `9`) follows the paired-backup, isolated precheck, and `:step14` rollback rehearsal discipline documented in [controller-oracle.md](../controller-oracle.md).
