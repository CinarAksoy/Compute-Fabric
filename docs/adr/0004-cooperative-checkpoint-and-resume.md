# ADR 004 · Cooperative checkpoints and resume

**Status:** Specified for Step 6 implementation and verification.

## Context

Step 5 introduced owner-idle admission and immediate preemption (`LOCAL_STOP`) for trusted CPU and GPU jobs. Immediate termination protects the local owner, but discards in-flight work. Step 6 adds opt-in cooperative checkpointing and resume for a trusted CPU batch workload (`batch` in workspace `demo`) on the Windows Worker, while preserving existing `sum` and `gpu_demo` fingerprints, results, and stop behavior.

## Decisions

### 1. Opt-in capability, claim version, and backwards compatibility

- Cooperative checkpointing is opt-in per job via `checkpoint_policy` (`{version: 1, format_version: 1, runtime_version: 1}`), required for `command_id: "batch"` and forbidden for `sum` and `gpu_demo`.
- Absent `checkpoint_policy` preserves the exact canonical JSON representation and SHA-256 fingerprint of existing CPU and GPU submissions.
- Workers advertise checkpoint readiness only when the trusted `batch` executable is configured, via `capabilities.checkpoint` (`version: 1, format_version: 1, runtime_version: 1`) and `supported_commands` entry `{command_id: "batch", workspace_id: "demo"}`.
- Scheduling a checkpointable job requires `ClaimWorkRequest.checkpoint_version = 1` in addition to heartbeat `capabilities.checkpoint.version = 1`. Legacy Workers (`checkpoint_version = 0`) never receive `batch` offers or resume replays.

### 2. Local durable files and Controller-owned metadata

- Checkpoint data files live on the Worker in an isolated per-job directory under the configured job workspace (`<workspace>/jobs/<job_id>/`). Worker keys, Worker state directory, and Controller credentials remain outside the application workspace.
- The child process receives only attempt-specific paths (its request signal file, staging directory, and immutable resume manifest path if resuming). All paths are resolved under the assigned job root; traversal, symlinks, and unexpected files are rejected.
- Output is written to immutable segment files covering contiguous record ID ranges. The generation manifest is published last via temporary file, `fsync`, and atomic replacement (`localstate.Write`). Next generations never modify committed segments; the previous generation manifest is retained until the Controller acknowledges its replacement.
- The Controller stores authoritative checkpoint metadata (`checkpoint_id`, `job_id`, `source_attempt_id`, `device_id`, `generation`, `format_version`, `runtime_version`, `processed_records`, `total_records`, `input_digest`, `manifest_digest`, `segment_count`, `total_bytes`, `pause_reason`). The Worker verifies local file bytes, ranges, and digests before commit and again before resume.
- Resume is strictly bound to `(owner, device_id, job_id, input_digest, runtime_version, format_version)`. Cross-device migration is deferred to a later storage design. If the bound local checkpoint is missing, corrupted, or incompatible, the Worker declines pre-launch with `CHECKPOINT_UNAVAILABLE`, leaving the job `PAUSED` with a visible reason rather than silently restarting at record 1.

### 3. States, leasing, fencing, and pause accounting

- `JobState` adds `CHECKPOINTING` and `PAUSED`. `AttemptState` adds `CHECKPOINTING` and `CHECKPOINTED`.
- `CHECKPOINTING` is a live reservation state: it participates in `live_job` and `live_device` unique indexes, lease renewal, startup/periodic reconciliation, and device discovery (`slot_reserved: true`).
- `BeginCheckpoint` moves a live `RUNNING` attempt and job to `CHECKPOINTING` without extending the lease. During a network partition, the Worker still saves and exits locally; `CommitCheckpoint` accepts a valid unexpired attempt in either `RUNNING` or `CHECKPOINTING`.
- `CommitCheckpoint` requires explicit `confirmed_process_exited: true` and `confirmed_files_verified: true`. In one PostgreSQL transaction it inserts the checkpoint record, closes the attempt as `CHECKPOINTED`, moves the job to `PAUSED`, refunds the current execution charge once (`used = used - 1`), and releases both live reservation indexes.
- `CommitCheckpoint` and `ReportResult` serialize under the Controller transaction lock. Only one outcome wins. If a process finishes its final record during `CHECKPOINTING`, `ReportResult` may close the `CHECKPOINTING` attempt as `SUCCEEDED` (or `FAILED` on error). Once closed as `CHECKPOINTED`, late results fail with `FAILED_PRECONDITION`.
- Identical replays of `CommitCheckpoint` on the latest `CHECKPOINTED` attempt return the original acknowledgment with `replayed: true` without changing the checkpoint pointer or execution budget. Conflicting payloads return `ALREADY_EXISTS`; superseded or expired attempts return `FAILED_PRECONDITION`.
- On expiry during `CHECKPOINTING`, reconciliation applies the standard loss policy (`LOST`, or `QUEUED` if `retry_on_loss` and budget permit). Previously committed checkpoints remain intact; orphan files from the expired attempt are never promoted.
- Bounded pause cycles: each job allows at most 20 committed cooperative pauses (`pause_count <= 20`) and at most 2 consecutive zero-progress pauses (`zero_progress_pauses <= 2`, reset whenever `processed_records` advances). Attempt IDs and fencing tokens always increase.

### 4. Owner-activity pause vs manual pause

- `PauseReason` distinguishes `OWNER_ACTIVITY` from `MANUAL`.
- **Owner-activity pause:** triggered locally by the Worker's idle watchdog even when disconnected. Admission blocks immediately; lease renewals stop so a hung writer cannot extend the lease; saving is bounded by the earliest of the owner save grace deadline (default 4 s), runtime timeout, and existing local lease deadline (with cleanup margin). Emergency stop (`worker stop`) and authorization denial bypass save grace and terminate immediately. Once the bound Worker completes a full continuous idle interval and cooldown and sends a fresh `READY` heartbeat (or eligible claim), an `OWNER_ACTIVITY`-paused job with an available checkpoint returns to `QUEUED` and receives a new offer carrying the exact checkpoint identity.
- **Manual pause:** requested via `POST /v1/jobs/{id}/pause` (`jobs:control` scope, caller-owned, idempotent via `Idempotency-Key` in `job_controls`). Delivered to the Worker via `HeartbeatResponse` (5 s polling bound), `RenewLeaseResponse`, and `AcceptAttemptResponse`. Job lookup displays `pause_pending: true` until committed. Manual pauses never auto-resume; they require explicit `POST /v1/jobs/{id}/resume` (`jobs:control` scope, idempotent). A manual `worker stop` always takes precedence and blocks local admission.

## Consequences

- Default single-execution (`max_execution_attempts: 1`) batch jobs can pause and resume multiple times without exhausting their failure/loss budget.
- Existing `sum` and `gpu_demo` jobs, schema-2 databases, and legacy Step 4/5 Workers continue operating without modification.
- Automatic cross-device checkpoint transfer and NVIDIA VRAM checkpointing remain separate follow-on work.
