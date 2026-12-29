# ADR 008 · Automatic compute selection for coding agents

**Status:** Adopted for Step 11. Builds on [ADR-001](0001-controller-and-worker-boundaries.md), [ADR-006](0006-isolated-container-execution.md), and [ADR-007](0007-mcp-server-and-delegated-permissions.md).

## Context

Step 10 showed that both Claude Code and Codex CLI complete the full remote test-diagnose-fix-rerun loop once instructed to use Compute Fabric, but both defaulted to local `go test ./...` when given the ordinary owner prompt (*"Run the tests for my current changes. Find the failure and verify the fix."*) on a host with local Go installed.

Automatically choosing between local execution and Compute Fabric requires separating **host task awareness**, **Fabric policy and capability facts**, and **Controller/Worker enforcement** without weakening least privilege, leaking local filesystem paths or secrets, or moving small platform-independent tests to a remote Worker unnecessarily.

## Decisions

### 1. Division of responsibility (where the decision lives)

| Layer | What it knows | What it decides | What it cannot do |
| --- | --- | --- | --- |
| **Coding host (Claude Code / Codex)** | The user's prompt, repository files, build tags, local OS/arch, and whether local Go or local Linux containers are available. | Decides whether to inspect Fabric (`fabric_discover_profiles`), whether to run locally, or whether to invoke `fabric_prepare_snapshot` and `fabric_submit_tests`. | Cannot widen project permissions, override `local_only` or `disabled` policy, bypass denied approvals, or alter execution profiles. |
| **Local MCP server (`cmd/fabric-mcp`)** | Owner-managed project aliases, selection preferences (`local_only`, `auto`, `prefer_fabric`, `disabled`), local limits, private phase timing history, and discovered Worker capabilities. | Publishes concise MCP initialization instructions (`ServerOptions.Instructions`) exposing only safe project aliases and modes; returns a deterministic, read-only `RouteRecommendation` from `fabric_discover_profiles`; enforces `local_only`/`disabled` and denied-approval guards before uploading or submitting. | Cannot execute arbitrary shell commands, inspect project source before transfer is chosen, run project scripts to estimate workload size, or grant Controller approvals. |
| **Controller (`cmd/controller`) & Worker (`cmd/worker`)** | Authoritative caller scopes, delegation grants, single-use approvals, Worker liveness/freshness, slot reservation, and local owner priority. | Enforce authorization, profile revisions, placement, and local admission independently of host recommendations. | Never trust a host recommendation as proof of permission or local availability. |

### 2. Owner-managed project preferences (outside the checkout)

Each entry in `config.json` under `projects.<alias>` carries optional owner-managed selection controls stored outside every repository:

- `preference`: `"auto"` (default), `"local_only"`, or `"prefer_fabric"`.
- `disabled`: boolean (default `false`); explicitly disables Fabric for that project without removing unrelated MCP servers or local tools.

Precedence order:
1. **Explicit task restriction** (`explicit_local_only: true`) -> always `local` (`EXPLICIT_LOCAL_ONLY`).
2. **Non-test edit** (`workload_kind: "docs"`) -> `no_op` (`DOCS_NO_TEST_WORK`); zero uploads or jobs.
3. **Owner project policy** -> unauthorized (`PROJECT_UNAUTHORIZED`), `disabled` (`PROJECT_DISABLED`), or `local_only` (`PROJECT_LOCAL_ONLY`). `fabric_prepare_snapshot`, `fabric_submit_tests`, and `fabric_request_approval` independently reject `disabled` and `local_only` projects with `FORBIDDEN` (`do_not_retry`).
4. **Supported profile scope (v1)** -> only the offline isolated `go-test` Linux profile is supported. Shell commands, GPU workloads, other languages, Windows targets, and suites requiring network or external services return `unsupported` (`UNSUPPORTED_WORKLOAD`, `EXTERNAL_SERVICES_UNSUPPORTED`, `INCOMPATIBLE_TARGET_OS`).
5. **Target equivalence & local capacity** -> distinguishes `sufficient`, `insufficient` (missing local Go), `incompatible_os` (for example, Linux-required tests on a Windows host without local Linux containers), and `unknown` (local capacity not reported). A Windows host offering local Linux containers (`local_linux_containers: true`) is treated as locally eligible for Linux tests in `auto` mode (`LOCAL_CONTAINERS_AVAILABLE`).
6. **Selection outcome**:
   - Required Linux target / incompatible local OS / missing local Go + ready Worker -> `fabric` (`LINUX_TARGET_REQUIRED_FABRIC` / `LOCAL_TOOLCHAIN_MISSING_FABRIC_READY`).
   - Busy single slot -> `wait` (`WORKER_BUSY`, `wait_and_refresh`).
   - Exceeded limits or offline/stale Worker with no equivalent local option -> `blocked` (`LIMITS_EXCEED_PROFILE` / `NO_COMPATIBLE_WORKER`).
   - `prefer_fabric` + compatible ready Worker -> `fabric` with `policy_assisted: true` (`POLICY_PREFER_FABRIC`); falls back to local only when no Worker is available and equivalent local execution is confirmed (`FABRIC_UNAVAILABLE_LOCAL_FALLBACK`).
   - `auto` + small native test with equivalent local Go -> `local` (`LOCAL_SUFFICIENT_AUTO`).
   - `auto` + unknown local capacity -> keeps `local_capacity_status: "unknown"` explicit rather than pretending local capacity is insufficient.

### 3. Read-only discovery and separated phase telemetry

- `fabric_discover_profiles` is strictly read-only and never captures or uploads files or invokes project scripts.
- Phase durations (`discovery_ms`, `snapshot_ms`, `transfer_ms`, `queue_ms`, `runtime_ms`, `retrieval_ms`) are measured separately and stored privately in `<state_dir>/journal/phase-metrics.json` (bounded to the last 50 records).
- `recommendation.measured_history` is populated **only** when comparable records exist for the same `(project_alias, profile_id, profile_revision, target_os, target_arch)`. On cold start, `measured_history` is omitted and selection relies strictly on owner preference and compatibility.

### 4. Error guidance and safe recovery

- Missing-scope `403 FORBIDDEN` in the Controller (`internal/transport/http.go`) returns `guidance: "do_not_retry"`, never `request_approval`.
- `integrations/mcp` emits `guidance: "request_approval"` **only** when the Controller returns `APPROVAL_REQUIRED` with a `requestable: true` `approval_descriptor`. Older Controllers returning `request_approval` alongside generic `FORBIDDEN` are normalized to `do_not_retry`.
- Terminal negative approval states (`DENIED`, `EXPIRED`, `REVOKED`) observed via `fabric_get_approval` are persisted in the private journal so `fabric_submit_tests` refuses silent resubmission with `STATE_CONFLICT` (`do_not_retry`).
- If Worker availability changes after `fabric_prepare_snapshot`, the snapshot journal entry is preserved so refreshing `fabric_discover_profiles` reuses the committed snapshot. Lost submission acknowledgments recover the existing job ID via the journaled `submission_key`. Changed source files require a new snapshot and a new `operation_id`.

## Consequences

- Coding agents discover Compute Fabric from MCP initialization instructions and tool descriptions while keeping the existing 9-tool surface unchanged.
- Simple native tests remain local with zero uploads, while Linux-required tests on Windows hosts and `prefer_fabric` projects route cleanly to Fabric with an explainable reason code.
- Local-only policies, disabled projects, missing scopes, and denied approvals cannot be bypassed by agent hints or older Controller error guidance.
