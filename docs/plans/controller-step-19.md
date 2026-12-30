# Step 19 · Cross-Device Checkpoint Migration and Agent Replay/Evaluation

**Status — Planned (pending implementation).** Depends on [Step 17](controller-step-17.md) (native Linux Worker execution for live cross-OS migration), [Step 18](controller-step-18.md) (Python/TypeScript SDK ergonomics and checkpoint interop), [Step 6](controller-step-6.md) (cooperative checkpoints), [Step 7](controller-step-7.md) (content-addressed resumable blob/artifact storage), and [Step 12](controller-step-12.md) (durable sessions and correlated monitoring). This is the final plan of [Phase 6](../phase-6.md), introducing additive **`OpenAPI v1.9.0`**, additive `worker.proto` checkpoint migration RPCs, and PostgreSQL migration **`009.sql` (schema `8 -> 9`)**.

**Scope guardrails (per [architecture.md](../architecture.md), [product.md](../product.md), and [controller-oracle.md](../controller-oracle.md)).**
- **Backward-compatible schema & protocol evolution (`8 -> 9`):** `OpenAPI v1.9.0`, `worker.proto` (`checkpoint_version = 2` capability gating), and `internal/store/009.sql` preserve 100% compatibility with all Step 1–18 jobs, local-only checkpoints, snapshots, artifacts, containers, approvals, sessions, services, and `checkpoint_version = 1` Workers. Legacy Workers continue handling local-only checkpoints and never receive remote-migration offers.
- **Explicit portability gating (no unsafe migration):** only checkpoints explicitly marked `portable: true` (architecture-independent record formats such as `batch` `format_version = 1`) whose manifest and immutable segments are durably committed in Controller storage (`storage_mode = DURABLE_CONTROLLER`) may migrate to another Worker. Architecture-locked or CUDA/GPU checkpoints stay `portable: false` and strictly pinned to compatible/originating targets.
- **Fenced uploads, quota enforcement, and atomic integrity:** every checkpoint blob upload/read validates the active attempt's fencing token, counts against Controller subject/global storage quotas (`internal/store/store.go`), deduplicates unchanged segments in the existing content-addressed `blobs` table, and requires full SHA-256 + record-continuity verification on the target Worker **before** `AcceptAttempt` (so transfer errors never consume execution attempts).
- **Deterministic replay/evaluation with side effects disabled by default:** replay runs (`POST /v1/replays`, `fabric eval`) enforce `side_effects: "disabled"` in the OpenAPI schema, Go validator, PostgreSQL `CHECK` constraint, and CLI engine. In Step 19 v1, replay/evaluation NEVER launches live Workers, mutates services, grants approvals, or calls external networks; every report strips secrets and raw file bodies.
- **Safe Oracle ARM64 `8 -> 9` upgrade discipline:** follows [controller-oracle.md](../controller-oracle.md) strictly — paired DB + artifact backup, isolated `8 -> 9` precheck, isolated `:step14` rollback rehearsal, live switch, live Windows AMD64 → Oracle Linux ARM64 migration trial, clean identity revocation, and zero impact on `project-infinity`.

**Goal.** Enable interrupted portable jobs to migrate seamlessly across heterogeneous Workers (e.g., paused on a Windows AMD64 PC and resumed to 100% exact completion on an Oracle Linux ARM64 Worker) via durable content-addressed Controller checkpoints, and provide a deterministic, zero-side-effect replay & evaluation harness for recorded jobs, sessions, and agent routing/policy decisions.

**First milestone.** Start a `10,000`-record migratable `batch` job (`OS=ANY, ARCH=ANY`) on the home Windows AMD64 Worker, pause it mid-run so its verified checkpoint uploads to the Oracle `:step19` Controller, keep the Windows Worker paused while resuming the Oracle Linux ARM64 Worker, watch the Linux Worker download, SHA-256-verify, and finish all `10,000` records (`0` missing, `0` duplicate, `0` corrupt, `migrated_from_device_id = W_win`), and run `fabric eval replay --job <Jn>` to produce a zero-side-effect `eval-report.json`.

## 19.1 Define Cross-Device Checkpoint Migration and Replay/Eval contracts (`ADR-015`)

- [x] Draft [ADR-015](../adr/0015-checkpoint-migration-and-replay-eval.md) (`docs/adr/0015-checkpoint-migration-and-replay-eval.md`) covering:
  - Durable checkpoint lifecycle (`LOCAL_ONLY` vs `DURABLE_CONTROLLER`), content-addressed incremental segment upload reusing Step 7's `blobs` table & `artifact.Volume` (only new segments upload on generation `N+1`), quota accounting, retention, and garbage collection in `CleanupStorage` and `verify-storage`.
  - Portability & cross-device scheduling policy: locality-first preference (origin Worker claims first if `READY`), cross-device claim eligibility (`storage_mode == DURABLE_CONTROLLER && portable == true && checkpoint_version >= 2` + matching `format_version`, `runtime_version`, and `JobSpec.Requirements`), and `migrated_from_device_id` provenance in attempts, timelines, and audit events.
  - Cross-device verification semantics in [checkpoint.go](../../internal/checkpoint/checkpoint.go): `Binding.DeviceID` validates the checkpoint's *producing* `origin_device_id` during restore, while new segments/manifests produced after migration carry the resuming Worker's `device_id`.
  - Deterministic Replay & Evaluation architecture (`POST /v1/replays`, `GET /v1/replays`, `GET /v1/replays/{id}` with ID `EV<n>`, plus offline/CLI `fabric eval`): immutable recorded-trace inputs, candidate routing/delegation/approval policy evaluation, strict `side_effects: "disabled"` invariant, and structured redacted `eval-report.json`.
- [ ] Extend [openapi.yaml](../../api/v1/openapi.yaml) (`v1.8.0` -> `v1.9.0`), [worker.proto](../../proto/fabric/worker/v1/worker.proto), [controller-v1.md](../contracts/controller-v1.md), and [validate_step1.py](../../tests/contracts/validate_step1.py):
  - Additive `CheckpointPolicy.migratable` (`bool`, default `false`) and additive `CheckpointRef` fields (`storage_mode`, `portable`, `source_os`, `source_arch`, `durable_blob_count`, `durable_bytes`), plus `migrated_from_device_id` on attempt/timeline summaries.
  - Additive fenced `WorkerService` RPCs gated on `checkpoint_version = 2`:
    - `BeginCheckpointUpload` (declares manifest digest + segment `(file, sha256, size)` list; returns `upload_id` `CU<n>`, `missing_blobs` for incremental dedup, and `chunk_size_bytes = 32768`; enforces subject/global storage quota).
    - `WriteCheckpointBlobChunk` (resumable `32 KiB` chunk upload with SHA-256 verification on completion).
    - `ReadCheckpointManifest` (returns committed canonical manifest JSON + segment descriptors for the offered `resume_checkpoint_id`).
    - `ReadCheckpointBlobChunk` (streams segment blob chunks in `32 KiB` windows to the resuming Worker).
  - Additive `CommitCheckpointRequest` fields (`optional string checkpoint_upload_id`, `optional bool portable`): Controller verifies every referenced manifest/segment blob is durably staged and matches `manifest_digest` / `total_bytes` before atomically committing `storage_mode = DURABLE_CONTROLLER`.
  - Additive Replay/Evaluation HTTP endpoints (`OpenAPI v1.9.0`):
    - `POST /v1/replays` (idempotent via `Idempotency-Key`, requires `monitoring:read` / `audit:read` or self-scoped `jobs:read` on caller's own job/session; requires `side_effects: "disabled"`).
    - `GET /v1/replays` and `GET /v1/replays/{id}` (returns structured `eval-report` summary, per-check diffs, pass rate, and provenance; never raw credentials or file contents).
- [ ] Add PostgreSQL migration `internal/store/009.sql` (schema `8 -> 9`) and wire `case 8 -> 9` in [store.go](../../internal/store/store.go):
  - Additive columns on `checkpoints`: `storage_mode text NOT NULL DEFAULT 'LOCAL_ONLY' CHECK (storage_mode IN ('LOCAL_ONLY','DURABLE_CONTROLLER'))`, `portable boolean NOT NULL DEFAULT false`, `source_os text`, `source_arch text`, `manifest_json bytea`, `expires_at timestamptz`.
  - Additive column on `attempts`: `migrated_from_device bigint REFERENCES devices(id)`.
  - Sequences & tables: `checkpoint_upload_ids` (`CU<n>`), `checkpoint_uploads`, `checkpoint_upload_blobs`, `checkpoint_blobs` (FK to `checkpoints(id)` and `blobs(owner, subject, sha256)`), and `replay_evaluation_ids` (`EV<n>`) + `replay_evaluations` (`CHECK (side_effects = 'disabled')`, bounded `report_json`).

**Exit check.** `tests/contracts/validate_step1.py` passes with valid `OpenAPI v1.9.0` HTTP examples, parsed protobuf examples covering all 19 RPCs, and 0 broken links; `009.sql` upgrades cleanly from schemas `1..8` without mutating existing rows.

## 19.2 Implement Controller durable checkpoint storage, cross-device scheduler, and GC

- [ ] Implement fenced checkpoint blob storage in `internal/store/` and `internal/transport/grpc.go`:
  - `BeginCheckpointUpload`: validates attempt fencing token, checks `JobSpec.CheckpointPolicy`, enforces `SubjectQuotaBytes` and `GlobalBudgetBytes` (reusing `internal/store/artifacts.go` accounting), identifies blobs already present in `blobs(owner, subject, sha256)`, and creates staging entries only for `missing_blobs`.
  - `WriteCheckpointBlobChunk`: validates attempt fence + offset continuity, writes to `artifact.Volume` staging key, verifies SHA-256 on final byte, and promotes atomically into `blobs`.
  - `CommitCheckpoint`: when `checkpoint_upload_id` is supplied, validates every segment SHA-256 + canonical manifest JSON against `manifest_digest`, `total_bytes`, and `processed_records`, links rows in `checkpoint_blobs`, and commits `storage_mode = 'DURABLE_CONTROLLER'`, `portable = true` in the same advisory-locked transaction.
  - `ReadCheckpointManifest` & `ReadCheckpointBlobChunk`: validates active offered/running attempt's fencing token and confirms the requested blob belongs to `attempt.resume_checkpoint` before streaming chunks (zero cross-job or cross-owner blob access).
  - Extend `CleanupStorage` and `controller verify-storage` to verify all committed `checkpoint_blobs` digests on disk and garbage-collect unreferenced/expired checkpoint blobs once superseded by a newer generation or terminal job state (`SUCCEEDED`/`FAILED`/`CANCELLED`).
- [ ] Update scheduler & claim logic in [work.go](../../internal/store/work.go) and [rules.go](../../internal/scheduler/rules.go):
  - For a `PAUSED` job with `CurrentCheckpoint != nil`:
    - If `cp.Device == w.ID`: eligible for local fast-path resume on any Worker with `checkpoint_version >= 1` and matching `(format_version, runtime_version)`.
    - If `cp.Device != w.ID`: eligible ONLY when `cp.StorageMode == "DURABLE_CONTROLLER"`, `cp.Portable == true`, `r.GetCheckpointVersion() >= 2`, Worker `capabilities.checkpoint.version >= 2`, `(format_version, runtime_version)` match, and `JobSpec.Requirements` (`OS`, `ARCH`, CPU, RAM) fit effective Worker capacity.
    - Prefer locality when selecting work (or when the originating device is also fresh and `READY`), and set `attempts.migrated_from_device = cp.Device` when resuming on a different Worker, recording `checkpoint.migrate` in `audit_events`.
  - Ensure `RejectAttempt(DECLINE_REASON_CHECKPOINT_UNAVAILABLE)` from a migrating Worker refunds the attempt cleanly without corrupting the durable checkpoint.

**Exit check.** Real disposable PostgreSQL 17 integration tests verify `1..8 -> 9` migration, fenced upload/download (stale fence rejected), incremental dedup (existing segment not re-uploaded), storage quota rejection, `LOCAL_ONLY` / `portable=false` checkpoints stay strictly pinned to origin device, durable `portable=true` checkpoints migrate cleanly from `W1` to `W2` with `migrated_from_device` audit trail, and `CleanupStorage` / `verify-storage` reclaim superseded checkpoint blobs cleanly.

## 19.3 Implement Worker durable checkpoint upload and cross-device restore

- [ ] Update [checkpoint.go](../../internal/checkpoint/checkpoint.go) and [helper.go](../../internal/checkpoint/helper.go):
  - Extend `Open(...)` / `Binding` so restore verification validates the checkpoint manifest's `DeviceID` against `sourceDeviceID` (from `CheckpointRef.device_id`), while stamping the *current* Worker's `deviceID` on newly produced generation manifests and `final-manifest.json`.
  - Preserve full backward compatibility for same-device resumes (`sourceDeviceID == deviceID`) and existing unit tests.
- [ ] Add `internal/worker/checkpoint_sync.go` and integrate into [worker.go](../../internal/worker/worker.go):
  - Advertise `checkpoint.version = 2` when `batch` is configured.
  - **On cooperative pause of a `migratable: true` job:** after `batch` exits with code `75` and local `VerifyManifest` succeeds, call `BeginCheckpointUpload`, upload only `missing_blobs` (manifest JSON + new segment files) in `32 KiB` chunks while renewing lease / respecting grace margin, and commit with `checkpoint_upload_id` + `portable: true`. If upload fails (e.g., quota full or transient disconnect within grace), degrade safely by committing `LOCAL_ONLY` rather than discarding verified local progress!
  - **On receiving a `WorkOffer` with `resume_checkpoint.device_id != w.Device` and `storage_mode == DURABLE_CONTROLLER`:** BEFORE calling `AcceptAttempt`, call `ReadCheckpointManifest` + `ReadCheckpointBlobChunk` for each segment not already present locally, write atomically into `jobs/<jobID>/{manifests,segments}` via `localstate.Write`, and run full `checkpoint.VerifyManifest` (SHA-256 + every record line + `manifest_digest` bound to `cp.DeviceId`). Decline with `DECLINE_REASON_CHECKPOINT_UNAVAILABLE` (consuming `0` execution attempts) on any corruption or transfer failure; proceed to `AcceptAttempt` and launch `batch` only after 100% verification passes.

**Exit check.** Worker unit & fault tests verify incremental multi-generation upload dedup, fallback to `LOCAL_ONLY` on upload timeout, pre-accept cross-device download & SHA-256 verification, rejection of tampered segment chunks without consuming execution attempts, and zero residual temp files on abort.

## 19.4 Implement Deterministic Replay and Evaluation Mode (`internal/eval/`, `/v1/replays`, `fabric eval`)

- [ ] Implement `internal/eval/` deterministic replay & evaluation engine:
  - Strictly enforces `side_effects == "disabled"` (zero Worker dispatch, zero approval mutation, zero service mutation, zero outbound workload network calls).
  - Supports replaying immutable recorded traces from a `job_id` (`J<n>`), `session_id` (`AS<n>`), `trace_id` (`tr_<hex>`), or local JSON trace fixture bundle against a candidate evaluation configuration (delegation policy overrides, compute-selection preferences per `ADR-008`, resource/approval thresholds, and expected outcome assertions).
  - Emits deterministic structured `EvalReport` (`eval-report.json`, bounded `<= 128 KiB`): `eval_id` (`EV<n>`), `source_type`, `source_id`, `side_effects: "disabled"`, `total_checks`, `passed`, `failed`, `diffs` (recorded decision vs replayed candidate decision with explicit reason codes), `pass_rate`, timing/checkpoint summary, and explicit `redacted: true` scrubbing of any token/credential/path patterns.
- [ ] Wire Controller endpoints (`POST /v1/replays`, `GET /v1/replays`, `GET /v1/replays/{id}`) in `internal/store/` and `internal/transport/http.go`:
  - Scoped strictly to authenticated `(owner, subject)` for self-owned resources, or non-delegated owner `monitoring:read` / `audit:read` across the owner's namespace; foreign-owner/subject requests return `403`/`404`.
  - Rejects any request attempting `side_effects != "disabled"` with `400 INVALID_ARGUMENT`.
  - Records `replay.run` in `audit_events` and proves zero new `jobs`, `attempts`, `approvals`, or `services` rows are created during replay.
- [ ] Add CLI commands in `cmd/fabric/`:
  - `fabric submit` / `fabric batch` additive `--migratable` flag (sets `checkpoint_policy.migratable = true`) and `fabric inspect <Jn>` displaying checkpoint `storage_mode`, `portable`, and `migrated_from_device_id`.
  - `fabric eval replay (--job <Jn> | --session <ASn> | --trace <tr_...>) [--policy <file.json>] [--out eval-report.json]`
  - `fabric eval suite --fixtures <dir> [--policy <file.json>] [--out eval-report.json]` (offline deterministic regression runner returning exit code `0` on full pass and `1` on policy/routing regression, with checked-in sample recorded trace fixtures under `tests/eval/fixtures/`).

**Exit check.** Unit and PostgreSQL 17 integration tests verify `POST /v1/replays` idempotency, strict rejection of non-`"disabled"` `side_effects`, zero DB side effects (`jobs`/`attempts`/`approvals`/`services` row counts unchanged), accurate policy-change diff detection, secret redaction in `eval-report.json`, and `fabric eval suite` pass/regression exit codes.

## 19.5 Oracle ARM64 `8 -> 9` Upgrade & Live Windows AMD64 → Oracle Linux ARM64 Migration Trial

- [ ] Build the Step 19 release binaries (`linux/arm64` Controller/Worker/CLI/batch, `windows/amd64` Worker/CLI/batch) from a single clean Git revision (`CGO_ENABLED=0 -trimpath -buildvcs=true`) with recorded SHA-256 digests.
- [ ] Upgrade Oracle ARM64 Controller (`51.170.38.26`, `~/compute-fabric-step4`) from `:step14` (schema `8`) to `:step19` (schema `9`) strictly following [controller-oracle.md](../controller-oracle.md):
  1. Confirm `0` live attempts; capture paired `backups/pre-step19.dump`, `backups/artifacts-pre-step19.tar.gz`, `backups/controller.pre-step19`, and `backups/callers.json.pre-step19`.
  2. Rehearse isolated schema `8 -> 9` upgrade (`fabric_step19_precheck`) and `:step14` schema `8` rollback (`fabric_step19_rollback`) with paired artifact restore; confirm identical historical job diffs and passing `verify-storage`.
  3. Activate `compute-fabric-step4-controller:step19` (also tagged `:local`) on live schema `9`; confirm `verify-storage`, `0` live attempts, and `project-infinity` healthy.
- [ ] Run the **Live Cross-Device Checkpoint Migration Trial (Windows AMD64 → Oracle Linux ARM64)**:
  1. Connect both the **home Windows 11 AMD64 Worker (`W_win`)** and the **Oracle Linux ARM64 Worker (`W_lin`, Step 17)** to the live `:step19` Oracle Controller.
  2. Pause `W_lin`, submit a `10,000`-record migratable `batch` job (`OS=ANY, ARCH=ANY`, `--migratable`) so `W_win` starts Attempt `A1`.
  3. Trigger mid-run pause on `W_win` -> verify `W_win` saves `C1`, uploads verified manifest + segment blobs to Oracle Controller (`storage_mode=DURABLE_CONTROLLER`, `portable=true`), and commits `PAUSED` (`processed_records > 0 && < 10000`).
  4. Keep `W_win` paused/offline, resume `W_lin` (Oracle Linux ARM64) -> verify Oracle Controller offers Attempt `A2` with `C1` to `W_lin`, `W_lin` downloads and SHA-256-verifies `C1` before `AcceptAttempt`, processes the remaining records on ARM64 Linux, and completes `SUCCEEDED` with `migrated_from_device_id = W_win`.
  5. Verify the completed 10,000-record output matches `demo.BatchReferenceDigest(10000)` (`0` missing, `0` duplicate, `0` corrupt records across the Windows AMD64 + Linux ARM64 segments).
  6. Run `fabric eval replay --job <Jn> --out eval-report.json` against the migrated job on Oracle -> verify `side_effects: "disabled"`, zero new attempts created, `migrated_from_device_id` reflected, and `0` secrets in the report.
  7. Clean up completely: revoke temporary Workers and callers with verified `HTTP 401` hot-reload, run `verify-storage`, confirm `0` live attempts, and confirm `project-infinity` remains healthy and untouched.

**Exit check.** Live cross-OS/cross-architecture (`Windows AMD64 -> Linux ARM64`) checkpoint migration, `8 -> 9` upgrade & `:step14` rollback rehearsals, and zero-side-effect replay evaluation all pass with full checksums and evidence recorded.

## 19.6 Acceptance and verification

| Acceptance case | Passing evidence |
| --- | --- |
| `DurableCheckpointUploadAndQuota` | Real PG17 integration tests verify fenced `BeginCheckpointUpload`/`WriteCheckpointBlobChunk`/`CommitCheckpoint`, incremental segment dedup, subject/global storage quota enforcement, and `CleanupStorage`/`verify-storage` GC |
| `CrossDeviceCheckpointMigrationWinToLinux` | Live Oracle trial proves `10,000`-record `batch` paused on Windows AMD64 (`W_win`) downloads, SHA-256-verifies, and completes on Oracle Linux ARM64 (`W_lin`) with `0` missing / `0` dup / `0` corrupt records and `migrated_from_device_id` recorded |
| `NonPortableCheckpointStaysPinned` | PG17 integration tests prove `LOCAL_ONLY` and `portable=false` (e.g., GPU/arch-locked) checkpoints are never offered to a different Worker and `checkpoint_version=1` legacy Workers stay unaffected |
| `CorruptBlobOrStaleFenceRejected` | Fault & PG17 tests prove stale fencing tokens are rejected on blob upload/read and a tampered checkpoint blob causes pre-accept `DECLINE_REASON_CHECKPOINT_UNAVAILABLE` with `0` execution attempts consumed |
| `DeterministicReplayZeroSideEffects` | PG17 + CLI tests prove `POST /v1/replays` and `fabric eval` reject non-`"disabled"` `side_effects`, create `0` new jobs/attempts/approvals/services, accurately flag policy/routing diffs, and redact all secrets |
| `OracleSchema8To9AndRollback` | Isolated paired-artifact `8 -> 9` upgrade and `:step14` rollback rehearsals pass identically; live `:step19` runs on schema `9` with passing `verify-storage` and `project-infinity` healthy |

- [ ] Run `gofmt -l .`, `go build ./...`, `go vet ./...`, `tests/contracts/validate_step1.py`, full unit/MCP/faults tests, disposable PostgreSQL 17 integration suite (`1..8 -> 9`), `apps/dashboard` tests, Step 18 Python/TypeScript SDK regression tests, and the Oracle `8 -> 9` + live cross-device migration trial.
- [ ] Update [interfaces.md](../interfaces.md), [controller-oracle.md](../controller-oracle.md), [agent-client.md](../agent-client.md), [README.md](../../README.md), and [roadmap.md](../roadmap.md) with Step 19 verification records.

**Completion.** Compute Fabric completes [Phase 6 (Steps 17–19)](../phase-6.md) with native Windows & Linux job execution and overflow, first-class Python and TypeScript SDKs, verified cross-device checkpoint migration across heterogeneous OS/architectures, and deterministic zero-side-effect replay and evaluation.
