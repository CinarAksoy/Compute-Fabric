# ADR 007 · Local MCP server and delegated coding-agent permissions

**Status:** Adopted for Step 9. Builds on [ADR-001](0001-controller-and-worker-boundaries.md), [ADR-005](0005-workspace-snapshots-and-artifacts.md), and [ADR-006](0006-isolated-container-execution.md).

## Context

Step 8 verified that a programmatic `AgentClient` can discover an owner-approved `go-test` container profile, upload an immutable workspace snapshot, execute isolated tests on a remote Worker, and diagnose failures from structured `test-report.json` output. To expose this workflow safely to coding agents (Claude Code, Codex, and protocol test harnesses) via the Model Context Protocol (MCP), Compute Fabric needs:

1. A strict trust boundary separating the coding host/LLM, the local stdio MCP adapter, the remote Controller, and the remote Worker.
2. Delegated agent identities whose permissions, project grants, profile policies, and resource ceilings are independently enforced by the Controller on every request.
3. Explicit, idempotent job cancellation and out-of-band human owner approval for requestable operations outside preapproved grants.
4. Bounded, schema-validated MCP tools that keep raw credentials, local source files, and unbounded workload output out of model context and prevent prompt-injection escalation.

## Decisions

### 1. Trust boundary and component responsibilities

| Component | Trust level & identity | Responsibilities | Explicitly prohibited |
| --- | --- | --- | --- |
| **Coding Host (LLM / IDE)** | Untrusted tool caller operating within owner's editor | Chooses MCP tools, inspects bounded structured responses, proposes and applies local source edits through the host's own editing controls. | Cannot modify MCP server config, read Controller tokens, override project roots/limits, edit profiles, run shell commands via Fabric, or decide approvals. |
| **Local MCP Process (`cmd/fabric-mcp`)** | Local stdio adapter bound to one owner-configured delegated identity | Validates owner config outside the repo, enforces canonical local project roots and Step 7 exclusions, streams snapshot bytes directly to Controller, maintains private operation journal, enforces response/slice bounds and concurrency caps, tags all workload output as untrusted data, writes MCP frames to `stdout` and redacted diagnostics to `stderr`. | Cannot bypass Controller authorization, grant approvals, expose raw source files or credentials in tool outputs, or accept tool-supplied Controller URLs, CAs, roots, or elevated limits. |
| **Controller (`cmd/controller`)** | Remote policy, state, and audit authority | Authenticates every HTTP request against live caller policy, enforces scopes, delegated project grants, profile preapproval/requestable/prohibited rules, resource ceilings, single-use atomic approval consumption, idempotent job submission & cancellation, Worker capability gating (`cancel_version=1`), and durable audit logging. | Never trusts client-supplied local filesystem paths as proof of provenance; never allows delegated subjects to self-approve or read other subjects' resources. |
| **Worker (`cmd/worker`)** | Owner-controlled compute host (mTLS) | Enforces local owner priority, emergency stop, pinned container image/profile verification, PID-1 lease watchdog, and prompt cancellation cleanup (`RESULT_OUTCOME_CANCELLED`) while preserving live slot reservation until confirmed exit or lease expiry. | Never accepts arbitrary commands/images/mounts from job specs; never claims process exit without observed container termination. |

#### Owner-configured local MCP settings (outside the repository)

The owner supplies a JSON configuration file via `FABRIC_MCP_CONFIG` (or `--config`), stored outside any configured project repository. `fabric-mcp` refuses to start if the config file resides inside any allowed project root, contains unknown JSON fields, or fails validation:

- `controller_url`: HTTPS origin (`https://host[:port]`) — tool arguments cannot override.
- `trusted_ca_file`: PEM CA bundle path — tool arguments cannot override.
- `token_file`: Path to a private bearer token file (mode 0600 on Unix, owner-only ACL on Windows), re-read cleanly on credential rotation without leaking contents to stdout/stderr.
- `state_dir`: Private directory for the operation journal (`journal/`), outside project roots.
- `projects`: Map of public `project_alias` (`^[a-z0-9][a-z0-9._-]{0,63}$`) to `{root, allowed_subpaths?, extra_exclusions?}`. Roots are canonicalized and verified to be real directories (no symlinks/reparse points).
- `limits`: Hard local ceilings (`max_cpu_cores`, `max_memory_mib`, `max_timeout_seconds`, `max_concurrent_requests`, `max_response_bytes`, `max_slice_bytes`, `max_failures_per_page`, `default_request_timeout_seconds`).

### 2. Delegated agent identity and scope separation

Delegated agent credentials use `"type": "delegated"` in `callers.json`, separate from legacy static callers (`"type": "static"` or omitted):

- Legacy static callers keep Step 1–8 behavior unchanged (including empty `allowed_profiles` meaning all profiles when `profiles:run` is held).
- Delegated callers require a `delegation` policy block:
  - `allowed_projects`: explicit list of public project aliases; empty grants **zero** projects.
  - `preapproved_profiles`: explicit list of profiles executable directly with `profiles:run`; empty grants **zero** profiles.
  - `requestable_profiles`: profiles not preapproved directly, for which the agent may submit a bounded approval request (`approvals:request`).
  - `prohibited_profiles`: explicitly forbidden profiles (overrides preapproved/requestable; cannot be executed or requested).
  - `max_cpu_cores`, `max_memory_mib`, `max_timeout_seconds`: owner delegation ceiling enforced on both direct submission and approval requests.
- Scope map:
  - `devices:read`: discovery (`GET /v1/devices`)
  - `workspaces:write`: snapshot upload & commit (`POST/GET/DELETE /v1/workspace-uploads*`, `PATCH .../blobs/*`, `POST .../commit`)
  - `workspaces:read`: snapshot inspection (`GET /v1/snapshots/{id}`)
  - `jobs:submit` + `profiles:run` (or valid consumed `approval_id`): execution (`POST /v1/jobs`)
  - `jobs:read`: job inspection (`GET /v1/jobs/{id}`)
  - `artifacts:read`: test report & bounded artifact slice reads (`GET /v1/jobs/{id}/artifacts*`)
  - `jobs:control`: job cancellation (`POST /v1/jobs/{id}/cancel`)
  - `approvals:request`: agent approval request creation & caller-scoped status polling (`POST /v1/approvals`, `GET /v1/approvals/{id}`)
  - `approvals:decide`: **human owner only** (`GET /v1/approvals`, `GET /v1/approvals/{id}`, `POST /v1/approvals/{id}/decision`, `POST /v1/approvals/{id}/revoke`). Delegated callers cannot hold `approvals:decide` (rejected at config load AND at request time), and a subject can never approve its own request.
  - `audit:read`: owner audit query (`GET /v1/audit-events`).
- Credential rotation and revocation: Controller rechecks `callers.json` atomically on modification and honors `"revoked": true` or entry removal immediately during an active session. Multiple token digests may temporarily map to the same `(owner, subject)` during rotation.

### 3. Excluded tools (hard boundary)

The MCP server exposes **only** the 9 typed tools below. It deliberately excludes:
- Any shell / arbitrary command execution tool
- Any arbitrary filesystem read/write tool
- Any execution profile creation or editing tool
- Any approval review, approval decision, or revocation tool (owner decisions happen exclusively through owner-authenticated `fabric approvals ...` or direct HTTPS calls outside the agent toolset)

### 4. Versioned MCP tool contracts (Schema v1)

All 9 tools accept strict JSON objects (unknown fields and invalid combinations are rejected with `INVALID_ARGUMENT`) and return versioned structured JSON (`schema_version: 1`, `correlation_id: "mcp_..."`) bounded by `max_response_bytes` (default `32768`, hard cap `65536` bytes).

#### Common error envelope and retry guidance

Every tool error returns `isError: true` with structured JSON:
```json
{
  "schema_version": 1,
  "correlation_id": "mcp_9f2a4c1d8b7e6a50",
  "error": {
    "code": "APPROVAL_REQUIRED",
    "message": "Owner approval is required to run profile go-test on project calc-demo.",
    "retryable": false,
    "guidance": "request_approval",
    "controller_request_id": "req_0123456789abcdef",
    "approval_descriptor": {
      "requestable": true,
      "operation": "SUBMIT_GO_TEST",
      "project_alias": "calc-demo",
      "snapshot_id": "S4",
      "manifest_digest": "4f97137437c0f0bc4dab6cd85fdce08c4f8ed248cd1f8824720488f5f4dcdfb7",
      "profile_id": "go-test",
      "profile_version": 1,
      "profile_revision": "c611e2cdc8de53527c524b96d4bce2b873df092b12748d591a707ed491488c1d",
      "target_os": "LINUX",
      "target_arch": "AMD64",
      "cpu_cores": 2,
      "memory_mib": 1024,
      "timeout_seconds": 90,
      "submission_key": "mcp-sub-01"
    }
  }
}
```

Stable error codes: `INVALID_ARGUMENT`, `UNAUTHENTICATED`, `FORBIDDEN`, `APPROVAL_REQUIRED`, `NOT_FOUND`, `IDEMPOTENCY_CONFLICT`, `STATE_CONFLICT`, `EXPIRED`, `RECAPTURE_REQUIRED`, `QUOTA_EXCEEDED`, `RANGE_NOT_SATISFIABLE`, `RATE_LIMITED`, `UNAVAILABLE`, `CANCELLED`, `INTERNAL_ERROR`.

Guidance values: `wait`, `refresh_discovery`, `request_approval`, `repair_inputs`, `recapture_snapshot`, `retry_same_operation`, `do_not_retry`.

#### Tool catalog, limits, examples, and lost-response semantics

1. **`fabric_discover_profiles`** (`devices:read`)
   - **Limits:** `profile_id` <= 64 chars, `target_os`/`target_arch` enum, max 32 targets returned, response <= `max_response_bytes`.
   - **Valid example:** Input `{"profile_id":"go-test","target_os":"LINUX","target_arch":"AMD64"}` -> returns permitted projects, targets with distinct `host_os`/`host_arch` vs `target_os`/`target_arch`, `status` (`READY`, `BUSY`, `STALE`, `OFFLINE`, `INCOMPATIBLE`, `REVOKED`), clamped `effective_limits`, `profile_revision`, `fresh`.
   - **Denial example:** Token missing `devices:read` -> `FORBIDDEN` (`do_not_retry`).
   - **Lost response:** Pure read; safe to retry immediately with identical arguments.

2. **`fabric_prepare_snapshot`** (`workspaces:write`)
   - **Limits:** `project_alias` must match owner config, `selected_paths` <= 64 relative paths (each <= 240 chars, no `..`, no absolute paths, no symlinks), file count <= 5000, total bytes <= 64 MiB, `excluded_summary` capped at 50 sample entries + reason counts, raw file bytes never returned.
   - **Valid example:** Input `{"project_alias":"calc-demo","operation_id":"op-snap-1","selected_paths":["go.mod","calc.go","calc_test.go"]}` -> returns `snapshot_id`, `manifest_digest`, `file_count`, `total_bytes`, `reused_blobs`, `excluded_count`, `excluded_summary`, `replayed`.
   - **Denial example:** Unknown `project_alias`, path escape (`../secret`), or token lacking `workspaces:write` -> `FORBIDDEN` or `INVALID_ARGUMENT` before any bytes leave the machine.
   - **Lost response:** Private operation journal records `(operation_id, manifest_digest, upload_key, session_id, snapshot_id)`. Retrying with the same `operation_id` after disconnect or MCP restart either returns the committed snapshot (`replayed: true`) or resumes uploading only missing chunks if local bytes still match `manifest_digest`. If local files were edited before commit, returns `RECAPTURE_REQUIRED` (`recapture_snapshot`) and never silently uploads changed bytes under the old operation.

3. **`fabric_submit_tests`** (`jobs:submit`, plus `profiles:run` or valid `approval_id`)
   - **Limits:** `cpu_cores` 1..64 (clamped/checked against local & delegation ceiling), `memory_mib` 256..1048576, `timeout_seconds` 1..300, `operation_id` <= 96 chars.
   - **Valid example:** Input `{"project_alias":"calc-demo","operation_id":"op-run-1","snapshot_id":"S4","manifest_digest":"...","profile_id":"go-test","profile_version":1,"profile_revision":"...","target_os":"LINUX","target_arch":"AMD64","cpu_cores":2,"memory_mib":1024,"timeout_seconds":90}` -> returns `job_id`, `replayed`, `submission_key`, `suggested_poll_delay_ms`.
   - **Denial example:** Profile in `requestable_profiles` without `approval_id` -> `APPROVAL_REQUIRED` (`request_approval`) with exact `approval_descriptor`; profile in `prohibited_profiles` or exceeding ceiling -> `FORBIDDEN` (`do_not_retry`).
   - **Lost response:** Journal persists one stable `submission_key` per `operation_id` before calling `POST /v1/jobs`. Retrying with the same `operation_id` after network drop or MCP restart replays the exact `Idempotency-Key` and returns the single durable `job_id` (`replayed: true`). Changing inputs under the same `operation_id` returns `IDEMPOTENCY_CONFLICT`.

4. **`fabric_get_job`** (`jobs:read`)
   - **Limits:** Valid `job_id` (`^J[1-9][0-9]{0,17}$`), bounded `compact_summary` <= 4 KiB, max 16 artifact references.
   - **Valid example:** Input `{"job_id":"J15"}` -> returns `state`, `execution_attempts_used`, `latest_attempt`, `scheduling_status`, `suggested_poll_delay_ms`, `cancel_pending`, `cancellation_outcome`, `artifacts[]`, `untrusted_data: true`.
   - **Denial example:** Foreign subject's `job_id` -> `NOT_FOUND`.
   - **Lost response:** Pure read; safe to retry. An MCP client timeout ends only the local read while the remote job keeps running and stays queryable.

5. **`fabric_get_test_report`** (`artifacts:read`)
   - **Limits:** `failure_limit` 1..20 (default 10), `failure_offset` >= 0, `max_output_chars` 256..4096 (default 1024), total response <= `max_response_bytes`.
   - **Valid example:** Input `{"job_id":"J15","attempt_id":"A16","failure_offset":0,"failure_limit":10}` -> returns `classification`, `actionable_summary`, `process`, `evidence`, `summary`, paginated `failures[]` (`package`, `test`, `expected`, `actual`, `source_file`, `source_line`, bounded `output`, `truncated`), `total_failures`, `next_failure_offset`, `untrusted_data: true`, `untrusted_output_notice`.
   - **Denial example:** Foreign job or missing `artifacts:read` -> `NOT_FOUND` / `FORBIDDEN`; expired artifact -> `EXPIRED`.
   - **Lost response:** Pure read; safe to retry.

6. **`fabric_read_artifact_slice`** (`artifacts:read`)
   - **Limits:** `offset` >= 0, `length` 1..`max_slice_bytes` (default 8192, hard cap 16384), valid `job_id` + `artifact_id` (or `artifact_name`), optional `attempt_id`.
   - **Valid example:** Input `{"job_id":"J15","artifact_id":"R4","offset":0,"length":4096}` -> returns `artifact_id`, `attempt_id`, `name`, `media_type`, `offset`, `length`, `total_size`, `has_more`, `next_offset`, `content`, `log_source: "persisted_artifact"`, `untrusted_data: true`, `untrusted_output_notice`.
   - **Denial example:** Foreign job/artifact -> `NOT_FOUND`; expired artifact -> `EXPIRED`; out-of-range offset -> `RANGE_NOT_SATISFIABLE`.
   - **Lost response:** Pure read; safe to retry with the same `offset` and `length`.

7. **`fabric_cancel_job`** (`jobs:control`)
   - **Limits:** Valid `job_id`, `operation_id` <= 96 chars, optional `reason` <= 128 printable ASCII chars.
   - **Valid example:** Input `{"job_id":"J15","operation_id":"op-cancel-1","reason":"superseded by new edit"}` -> returns `job_id`, `state`, `disposition` (`CANCELLED`, `CANCEL_REQUESTED`, `ALREADY_CANCELLED`, `ALREADY_TERMINAL`), `cancel_pending`, `cancellation_outcome`, `replayed`.
   - **Denial example:** Missing `jobs:control` -> `FORBIDDEN`; foreign job -> `NOT_FOUND`.
   - **Lost response:** Backed by idempotent `POST /v1/jobs/{id}/cancel` with stable `Idempotency-Key` derived from `operation_id`; retrying returns the durable disposition (`replayed: true`). Distinct from MCP request cancellation and upload transfer cancellation.

8. **`fabric_request_approval`** (`approvals:request`)
   - **Limits:** Valid `project_alias`, `snapshot_id`, `manifest_digest`, `profile_*`, `cpu_cores`/`memory_mib`/`timeout_seconds` within ceilings, `reason` <= 256 printable ASCII chars, `expires_in_seconds` 60..3600 (default 600).
   - **Valid example:** Input proposing `SUBMIT_GO_TEST` with exact snapshot digest, profile revision, limits, and `submission_key` -> returns `approval_id` (`P1`), `state: "PENDING"`, `proposed_action`, `expires_at`, `replayed`.
   - **Denial example:** Prohibited profile, limits above delegation ceiling, unknown project, or missing `approvals:request` -> `FORBIDDEN`.
   - **Lost response:** Journaled by `operation_id` and backed by `Idempotency-Key` on `POST /v1/approvals`; retrying recovers the same `approval_id` (`replayed: true`).

9. **`fabric_get_approval`** (`approvals:request` or `approvals:decide`)
   - **Limits:** Valid `approval_id` (`^P[1-9][0-9]{0,17}$`).
   - **Valid example:** Input `{"approval_id":"P1"}` -> returns `approval_id`, `state` (`PENDING`, `APPROVED`, `DENIED`, `EXPIRED`, `CONSUMED`, `REVOKED`), `expires_at`, `decided_at`, `decision_note`, `consumed_job_id`, `proposed_action`.
   - **Denial example:** Cross-subject `approval_id` guess -> `NOT_FOUND`.
   - **Lost response:** Pure read; safe to retry.

### 5. Cancellation and approval state transitions

- **Job cancellation (`POST /v1/jobs/{id}/cancel`):**
  - `QUEUED` or `PAUSED` -> atomically `CANCELLED` (`CANCELLED_BEFORE_LAUNCH`).
  - `LEASED` (`OFFERED`) -> atomically attempt `CANCELLED`, job `CANCELLED` (`CANCELLED_BEFORE_LAUNCH`); any racing `AcceptAttempt` is refused with `FailedPrecondition` so no new launch grant is ever issued.
  - `RUNNING` / `CHECKPOINTING` -> sets `cancel_requested = true` while preserving `RUNNING` and the Worker's live slot reservation. Stop intent flows to the Worker on `HeartbeatResponse.cancel_requested_attempt` and `RenewLeaseResponse.cancel_requested`. When the Worker terminates the container and reports `RESULT_OUTCOME_CANCELLED`, attempt and job close as `CANCELLED` (`TERMINATION_CONFIRMED`). If the Worker disconnects and the lease expires, attempt closes as `LOST` and job closes as `CANCELLED` (`WORKER_UNREACHABLE`), never claiming observed process exit from lease expiry alone. A cancelled job is never retried automatically.
  - Worker gating: delegated / project-scoped jobs require `ClaimWorkRequest.cancel_version == 1`. Legacy Step 8 Workers (`cancel_version == 0`) remain compatible for legacy static callers while being excluded from cancel-gated delegated work.
- **Human approval (`POST /v1/approvals`, `POST /v1/approvals/{id}/decision`, `POST /v1/approvals/{id}/revoke`):**
  - States: `PENDING` -> `APPROVED` | `DENIED` | `EXPIRED` | `REVOKED`; `APPROVED` -> `CONSUMED` | `EXPIRED` | `REVOKED`.
  - Authorization is rechecked at request time, decision time, and submission/use time.
  - Consumption happens inside the same database transaction as `INSERT INTO jobs` with `UNIQUE(approval_id)` on `jobs`. Identical replays of `(owner, subject, submission_key, canonical_spec)` return the existing job; concurrent or modified submissions cannot consume the grant twice.

### 6. Auditability and data minimization

- PostgreSQL `audit_events` records `occurred_at`, `actor_type`, `owner`, `subject`, `action`, `resource_id`, `outcome`, `detail`, `project_alias`, `operation_id`, `request_id`, and bounded `metadata_json` for upload, snapshot, job submission, cancellation, approval request/decision/revoke/consume, and authorization denials.
- Raw bearer tokens, source file contents, and unrestricted logs are never stored in `audit_events`.
- Access to `GET /v1/audit-events` requires `audit:read` (non-delegated owner scope) and is strictly scoped to the caller's `owner`. Retention cleanup prunes expired audit records after `FABRIC_AUDIT_RETENTION` (default 30 days).

## Consequences

- Coding agents can run the complete test-diagnose-edit-rerun loop through standard MCP stdio tools without shell access, credential exposure, or arbitrary filesystem access.
- Every security boundary holds even if a client bypasses the local MCP server and calls Controller HTTPS endpoints directly.
- Existing Step 1–8 static callers, job fingerprints, snapshots, and `AgentClient` workflows remain fully compatible.
