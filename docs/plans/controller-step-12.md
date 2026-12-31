# Step 12 · Agent sessions, monitoring, and remote compute dispatch

**Status — Implementation complete; release record pending (2026-12-30).** The review fixes (stale-session handling, per-call traces, job timelines, transition telemetry, session least privilege, session caps and retention, Controller request logs) pass locally against a disposable PostgreSQL database. Still open: rebuilding the release from a recorded Git revision, repeating the isolated Oracle migration and rollback rehearsal with that image, and redeploying it to Oracle (see 12.5). Depends on [Step 11](controller-step-11.md) (automatic compute selection and persistent host setup) and [Step 6](controller-step-6.md) (cooperative checkpoints and resume). This is the first of two plans completing **Phase 4 (Agents and services)** in the [roadmap](../roadmap.md); [Step 13](controller-step-13.md) completes the service registry, health checks, and private service lifecycle.

**Goal.** Give long-running and remote agents durable session state, structured monitoring across the full MCP → Controller → Worker lifecycle, and controlled compute access beyond the single offline `go-test` profile — culminating in an agent running on the Oracle host dispatching a checkpointable workload to the home Windows Worker through the upgraded Oracle Controller.

**First milestone.** Start a durable agent session on the Controller, submit a checkpointable `batch` job under that session through `fabric-mcp` (or `AgentClient`), trigger an owner-activity pause (`CHECKPOINTING` -> `PAUSED`), restart the agent process, recover the active session and job ID from Controller state, wait for resume, and retrieve both the verified result and the correlated monitoring summary.

## 12.1 Define session, monitoring, and multi-workload contracts

- [x] Draft `ADR-009` ([0009-agent-sessions-monitoring-and-dispatch.md](../adr/0009-agent-sessions-monitoring-and-dispatch.md)) covering:
  - Durable agent session ownership, lifecycle (`ACTIVE`, `IDLE`, `CLOSED`, `EXPIRED`), bounded state payload size, and retention.
  - End-to-end correlation (`trace_id`, `session_id`, `operation_id`, `request_id`) across local MCP, Controller HTTP, PostgreSQL, Worker gRPC, and audit events without capturing prompts, raw source code, or secrets.
  - Safe expansion of MCP / `AgentClient` compute dispatch beyond offline `go-test` (starting with bounded checkpointable `batch`, `gpu_demo` capability-matched jobs, and an optional second offline container profile such as `python-test` if needed) while keeping arbitrary shell execution and unapproved images prohibited.
- [x] Extend the [HTTP API](../../api/v1/openapi.yaml) (`v1.6.0`), [Worker protocol](../../proto/fabric/worker/v1/worker.proto) (additive trace/correlation metadata and Worker-reported phase timings), [Controller contract](../contracts/controller-v1.md), and [validate_step1.py](../../tests/contracts/validate_step1.py) while preserving all Step 1–11 job fingerprints, snapshots, and legacy Worker compatibility.
- [x] Add PostgreSQL migration `007.sql` under `internal/store/` introducing:
  - `agent_sessions` (ID `AS<n>`, `owner`, `subject`, `project_alias`, `state`, `state_json` bounded to e.g. `16 KiB`, `version` for optimistic concurrency, `created_at`, `updated_at`, `expires_at`).
  - Nullable `session_id` and `trace_id` columns on `jobs`, `approvals`, and `audit_events` for deterministic correlation.
  - `job_telemetry` (or attempt timing columns) capturing `queue_ms`, `staging_ms`, `runtime_ms`, `checkpoint_ms`, `interruptions`, `checkpoints_committed`, `error_code`, and optional bounded caller-reported `usage_json` (`input_tokens`, `output_tokens`, `estimated_cost_usd`, labeled explicitly as caller-reported).

**Exit check.** `validate_step1.py` passes with valid worked examples for agent sessions, monitoring summaries, and multi-workload dispatch; migration `007.sql` upgrades cleanly from schemas `1..6` and preserves all existing records.

## 12.2 Implement persistent agent sessions and task history

- [x] Add session endpoints in `internal/transport/http.go` and `internal/store/` scoped to the authenticated `(owner, subject)`:
  - `POST /v1/agent-sessions` (idempotent via `X-Fabric-Idempotency-Key`, returns `AS<n>`).
  - `GET /v1/agent-sessions` and `GET /v1/agent-sessions/{id}` (returns session metadata, bounded `state_json`, and linked jobs/approvals/artifacts history).
  - `PATCH /v1/agent-sessions/{id}` (optimistic lock via `expected_version` -> `409 STATE_CONFLICT` on stale writers; rejects oversized or secret-bearing fields).
  - `POST /v1/agent-sessions/{id}/close` (transitions to `CLOSED`; closed sessions reject new job attachments).
- [x] Enforce least-privilege scopes in `internal/identity/identity.go`: delegated agents require explicit `sessions:write` / `sessions:read` and can only read/mutate their own `(owner, subject)` sessions. Non-delegated owners holding `audit:read` or `sessions:admin` can list and inspect any of their agents' sessions (`CanInspectAnySession`), but only `sessions:admin` can close another subject's session (`CanAdminSessions`); a read-only `audit:read` token gets `403 FORBIDDEN` on close.
- [x] Bound session storage: at most 20 `ACTIVE`/`IDLE` sessions per `(owner, subject)` (`409 STATE_CONFLICT` beyond that), a partial index on `expires_at` for the per-transaction expiry reconcile, and storage cleanup that clears `state_json` on old `CLOSED`/`EXPIRED` sessions and deletes the unreferenced ones after the audit retention window.
- [x] Add owner CLI inspection and control commands in `cmd/fabric/`: `fabric sessions list [--subject <sub|all>] [--state ACTIVE]`, `fabric sessions inspect <ASn>`, and `fabric sessions close <ASn>`.
- [x] Integrate durable session binding into `internal/client/agent.go` and `integrations/mcp/journal.go` so restarting an agent process recovers its active `session_id`, pending jobs, and paused checkpoint status directly from the Controller even if local ephemeral memory is cleared.

**Exit check.** Real PostgreSQL integration tests verify session creation replay, optimistic-locking conflicts, foreign-subject isolation (`404`), closed-session enforcement, retention expiry cleanup, and full agent-process restart recovery.

## 12.3 Add end-to-end monitoring, correlation, and usage telemetry

- [x] Propagate a validated `X-Fabric-Trace-Id` (or generate `tr_<16-hex>`) from `fabric-mcp` / `AgentClient` -> Controller HTTP -> `jobs`/`attempts`/`audit_events` -> Worker gRPC (`ClaimWorkResponse` / `ReportResultRequest` / `CommitCheckpointRequest`) and structured JSON logs without logging raw credentials or file bodies. `fabric-mcp` uses a fresh trace per tool call (sessions group jobs through `session_id`), and the Controller writes one JSON log line per HTTP request with the route template, status, duration, `request_id`, `trace_id`, and owner/subject.
- [x] Record deterministic lifecycle metrics per job/attempt in PostgreSQL: queue wait time, workspace staging time, execution runtime, checkpoint save time, interruption count (`OWNER_ACTIVITY` vs manual `PAUSE`), retry count, terminal classification, and Worker ID. Every transition (pause, resume, cancel, decline, checkpoint, offer and lease expiry, report) stamps `updated_at`, terminal states stamp `completed_at` and the telemetry classification, and Worker timings are clamped to 24 hours.
- [x] Support optional, clearly labeled caller-reported agent usage metadata (`POST /v1/agent-sessions/{id}/usage` or job/session annotation: `model`, `input_tokens`, `output_tokens`, `estimated_cost_usd`) bounded and validated so monitoring surfaces token/cost visibility when an agent provides it without requiring an LLM for classic jobs.
- [x] Add read-only monitoring endpoints (`GET /v1/monitoring/summary`, `GET /v1/monitoring/jobs/{id}/timeline`) restricted to owner scope (`monitoring:read` / `audit:read`) and a concise CLI command (`fabric monitor [--window 24h] [--subject <sub|all>]`) displaying active devices, queue depth, completion/failure/interruption counts, p50/p95 queue and run durations, and checkpoint progress preserved.

**Exit check.** Integration tests verify one `trace_id` links an MCP call, HTTP submission, PostgreSQL job/attempt rows, Worker execution/checkpoint records, and audit events; secret-redaction tests confirm zero token or `.env` leakage in logs, timelines, and monitoring responses.

## 12.4 Extend agent compute dispatch beyond offline `go-test`

- [x] Extend `integrations/mcp/` and `internal/client/agent.go` so authorized agents can discover and submit bounded non-`go-test` workloads already supported by the Controller and Worker:
  - **Cooperative checkpointable `batch`** (`fabric_submit_job` or profile-aware submission scoped by `preapproved_profiles` / `requestable_profiles` / `prohibited_profiles` and resource ceilings).
  - **GPU-capable `gpu_demo`** (matching `capabilities.gpu` VRAM/runtime requirements from [Step 5](controller-step-5.md); stays cleanly queued or `blocked` with explicit `NO_COMPATIBLE_WORKER` when no NVIDIA Worker is ready).
- [x] Surface `CHECKPOINTING` and `PAUSED` states cleanly in `fabric_get_job` and `RouteRecommendation` ([ADR-008](../adr/0008-automatic-compute-selection.md)):
  - Report `pause_reason` (`OWNER_ACTIVITY`, `MANUAL`), `committed_checkpoint` progress (`processed_records` / `total_records`), `resume_eligible`, and actionable next step (`wait_for_owner_idle`, `resume_job`, or `check_alternate_worker`).
  - Support bounded failover/wait behavior: when an agent's job pauses due to home-owner activity, the agent can either wait for automatic idle resume on the home Worker or query `fabric_discover_profiles` for another eligible Worker when policy allows restartable fallback.
- [x] Keep the MCP tool surface strictly bounded and audited (no shell, no arbitrary file reads, no profile editing, no approval decisions; preserve Step 11's `local_only`, `disabled`, and `auto` selection guarantees for coding agents).

**Exit check.** Unit, protocol, and PostgreSQL integration tests verify that Step 11 `go-test` selection behavior is 100% unchanged, unauthorized `batch`/`gpu_demo` submissions fail closed (`FORBIDDEN` or `APPROVAL_REQUIRED`), and an agent observes `PAUSED` -> idle resume -> `SUCCEEDED` with verified progress.

## 12.5 Upgrade Oracle Controller and prove Oracle-agent -> Home-Worker dispatch

- [x] Build the Step 12 release (`linux/arm64` Controller + `fabric-mcp` + `fabric`, `linux/amd64` `watchdog`, `windows/amd64` Worker/CLI/batch/MCP) from a single recorded Git revision (`55c3b5fc6dc46f5e6b95c13d4a573faead0f51cf`, Go `1.27.5`, `-trimpath -buildvcs=true`) with SHA-256 checksums: `controller` (`2f2509dc…5a0111f3`), `fabric-linux-arm64` (`6af5d7f6…41885975`), `fabric-mcp-linux-arm64` (`37806849…93cb7d3a`), `worker.exe` (`92cf3ad2…ca4eed8d`), `fabric.exe` (`04923a02…7a1b2ed`), `fabric-mcp.exe` (`318207e5…4f94f2184`), `batch.exe` (`e1c8370e…02f695fc`).
- [x] Upgrade the dedicated Oracle ARM64 Controller (`<oracle-host>`, `~/compute-fabric-step4`) from `:step9` to `:step12` following [controller-oracle.md](../controller-oracle.md):
  - Confirm `0` live attempts, capture `backups/pre-step12.dump`, `backups/artifacts-pre-step12.tar.gz`, `backups/controller.pre-step12`, and `backups/callers.json.pre-step12`.
  - Run isolated schema `6 -> 7` migration (`fabric_step12_recheck`) and `:step9` rollback (`fabric_step12_rollback_recheck`) on the final release image (`sha256:cec0af1b…1d3635a7`, built from `55c3b5f`) paired with an isolated restore of `backups/artifacts-pre-step12.tar.gz`, verifying identical 30-job diffs and passing `verify-storage` (`84` blobs / `12` snapshots / `36` artifacts).
  - Activate `compute-fabric-step4-controller:step12` (also tagged `:local`) on live schema `7`, confirming auto-creation of `idx_agent_sessions_active_expiry` and `idx_audit_events_owner_resource`, `verify-storage` (`50` blobs / `8` snapshots / `12` artifacts), `0` live attempts, and `project-infinity` healthy.
- [x] Run the **separate-host Phase 4 milestone**: run a delegated agent client (`fabric-mcp` + Go protocol/agent harness on the **Oracle ARM64 VM itself**, not on the Windows host) connecting locally to the Oracle Controller (`127.0.0.1:18443`), while the **home Windows AMD64 PC** runs an enrolled Worker over the outbound SSH tunnel:
  - The Oracle agent opens a persistent session `AS<n>`, discovers the home Worker's capabilities, and submits a 10,000-record checkpointable `batch` job (plus verifies GPU discovery accurately reflects available hardware).
  - Trigger an owner pause / checkpoint mid-run, restart the Oracle-side agent process, verify the agent recovers `AS<n>` and `J<n>` from the Controller, waits for resume on the home Worker, and verifies the completed 10,000-record output and `fabric monitor` timeline. The Oracle trial used a **manual** pause and a **manual** resume (see [controller-oracle.md](../controller-oracle.md)). The owner-activity pause followed by automatic re-claim was verified only in the local PostgreSQL integration test, where gRPC calls simulate the Worker.
  - Record clearly whether an actual NVIDIA GPU Worker was attached; keep physical NVIDIA CUDA execution and VRAM-release measurements explicitly tracked on [Step 5](controller-step-5.md) if run on the AMD Radeon host.

**Exit check.** True two-host agent-to-worker execution passes end-to-end on Oracle ARM64 -> Windows AMD64; temporary Workers and test callers are revoked with verified live `HTTP 401` hot-reload, `0` active attempts remain, `verify-storage` passes, and unrelated services (`project-infinity`) remain healthy and untouched.

## 12.6 Acceptance and verification

| Acceptance case | Passing evidence |
| --- | --- |
| `SessionRestartRecovery` | Agent creates `AS1`, submits job `J1`, restarts with empty in-memory state, recovers `AS1` + `J1`, enforces optimistic locking (`409`) and foreign-subject isolation (`404`) |
| `MonitoringCorrelationAndRedaction` | One `trace_id` correlates MCP -> HTTP -> DB -> gRPC -> Worker -> audit; `GET /v1/monitoring/summary` and `fabric monitor` report accurate durations, interruptions, and optional usage with `0` secret leaks. Local PostgreSQL tests also cover pause/cancel/decline transition telemetry, timeline isolation between jobs sharing a trace, and request logs without credentials |
| `AgentCheckpointWaitAndFailover` | Delegated agent submits `batch` job, observes `PAUSED` (`OWNER_ACTIVITY`) with verified progress, waits through idle recovery, and confirms 10,000-record completion without duplicate execution. Owner-activity pause and automatic re-claim: simulated Worker in the local PostgreSQL test. Oracle trial: manual pause and manual resume only |
| `MultiWorkloadBoundary` | Step 11 `go-test` routing unchanged; unauthorized `batch`/`gpu_demo` rejected (`FORBIDDEN`/`APPROVAL_REQUIRED`); GPU request never assigned to CPU-only Worker |
| `OracleUpgradeAndRollback` | Isolated `6 -> 7` migration and `:step9` rollback repeated on the final release image (`55c3b5f`, `sha256:cec0af1b…1d3635a7`) with paired `artifacts-pre-step12.tar.gz` (`84` blobs / `12` snapshots / `36` artifacts, `30`-job diff `IDENTICAL`); live `:step12` active on schema `7` with repaired indexes |
| `OracleAgentToHomeWorker` | Agent process running on Oracle ARM64 dispatches work through Oracle Controller to home Windows Worker, survives agent restart + job pause/resume, and cleans up cleanly |

- [x] Run `gofmt`, `go build ./...`, `go vet ./...`, `tests/contracts/validate_step1.py`, full unit/MCP suites, disposable PostgreSQL integration tests (including migrations `1..6 -> 7`), Step 9–11 MCP regression tests, and the Oracle separate-host trial. The PostgreSQL suite first ran during the review-fix round (2026-12-30), on a disposable local PostgreSQL 17.5 instance on Windows 11 AMD64. The Oracle trial predates those fixes.
- [x] Update [agent-client.md](../agent-client.md), [interfaces.md](../interfaces.md), and [controller-oracle.md](../controller-oracle.md) with session, monitoring, and `:step12` upgrade records.

**Completion.** Agents have durable Controller-backed sessions, end-to-end correlated monitoring, and safe access to checkpointable/GPU-aware compute across separate hosts. [Step 13](controller-step-13.md) builds the private service registry and health checks on top of this foundation to finish Phase 4.
