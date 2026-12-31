# Step 14 · Owner Web Dashboard and Loopback BFF

**Status — Completed (2026-12-30, commit `48b9399`):** Implemented and verified end-to-end across `OpenAPI v1.8.0` (schema `8`, zero DB migration), loopback-only Go BFF (`cmd/fabric-dashboard` / `internal/dashboard/`), embedded React + TypeScript + Vite SPA (`apps/dashboard/` -> `internal/dashboard/dist/`), real disposable PostgreSQL 17 integration tests (`59/59` as originally recorded; see the count note in the verification record), live local Controller + Worker + `fabric-mcp` + `fabric-dashboard` verification, and live Oracle ARM64 `:step14` upgrade and SSH-tunneled verification. Interactive Chrome visual inspection was skipped because Chrome remote debugging was unavailable on this host (`DevToolsActivePort` absent), so no browser session exercised the UI; see verification record below. **Review fixes (2026-12-30):** the Step 14 review findings (local-process launch-token session, inspector output withholding, verification-record corrections, and hardening) are implemented in the working tree after `7f2281b`; the release checksums and Oracle `:step14` deployment recorded below predate them, and the Oracle redeploy is pending. Depends on [Step 12](controller-step-12.md) (durable agent sessions, correlated monitoring, and usage telemetry) and [Step 13](controller-step-13.md) (private service registry and health checks). This is the first of three plans delivering **Phase 5 (Beta)** in the [roadmap](../roadmap.md); [Step 15](controller-step-15.md) adds the native desktop tray and offline local owner controls, and [Step 16](controller-step-16.md) adds the guided installer, onboarding, benchmarks, and beta release gate.

**Scope guardrails (per [product.md](../product.md), [architecture.md](../architecture.md), and [ADR-007](../adr/0007-mcp-server-and-delegated-permissions.md)).**
- **Loopback-only owner control plane:** the dashboard Backend-for-Frontend (`cmd/fabric-dashboard` / `internal/dashboard/`) binds strictly to `127.0.0.1:<port>` (default `127.0.0.1:18080`) and refuses `0.0.0.0` or non-loopback listeners. It is a local owner UI, not a public multi-tenant web portal.
- **Zero raw Controller credentials in the browser:** the Go BFF holds the Controller HTTPS URL, `FABRIC_TRUSTED_CA`, and owner bearer token (`FABRIC_CALLER_TOKEN` / `FABRIC_CALLER_TOKEN_FILE`) strictly server-side. Raw tokens are never returned to the SPA, stored in `localStorage`/`sessionStorage`, embedded in URLs, or written to logs.
- **Fail-closed browser security:** mutating BFF routes require strict loopback `Host` + `Origin`/`Sec-Fetch-Site` validation and a per-process random CSRF token (`HttpOnly; SameSite=Strict` cookie + `X-Fabric-CSRF` header) to block cross-site request forgery and DNS rebinding from untrusted browser tabs.
- **Untrusted workload output framing:** job stdout/stderr, `test-report.json` fields, `diagnostic.txt` slices, and service probe diagnostics are always rendered as escaped text (never raw HTML) with explicit untrusted-data framing.
- **Zero PostgreSQL schema migration:** Step 14 extends the Controller HTTP API additively (`OpenAPI v1.8.0`) over existing schema `8` tables, keeping all Step 1–13 CLI, MCP, and Worker contracts backward-compatible.

**Verified local toolchain (Windows AMD64 host):** `go 1.27.5`, `node v24.13.0`, `npm 11.6.2`. The SPA (`apps/dashboard/`) is built with React + TypeScript + Vite and embedded into `cmd/fabric-dashboard` via `//go:embed` so the runtime binary is a single self-contained Go executable with zero Node runtime dependency.

**Goal.** Give the owner a clean, local, loopback-only web dashboard covering Overview, Devices, Jobs, Agents & Approvals, Private Services, and Monitoring & Analytics — including one-click inspection and approval/denial/revocation of delegated agent requests, live checkpoint progress, artifact/test-report inspection, and labeled energy estimates.

**First milestone.** Start `fabric-dashboard` against a running Controller (local or Oracle via SSH tunnel), open `http://127.0.0.1:18080`, view live devices and queue health, trigger an agent `APPROVAL_REQUIRED` request from `fabric-mcp`, inspect and approve it in one click from the Approvals queue, follow the resulting job's checkpoint progress and `test-report.json` artifact, and inspect correlated monitoring metrics without any Controller bearer token ever reaching the browser.

## 14.1 Define Dashboard architecture and additive Controller API (`v1.8.0`)

- [x] Draft `ADR-011` (`docs/adr/0011-owner-web-dashboard-and-bff.md`) covering:
  - Loopback-only Go BFF (`cmd/fabric-dashboard`) + embedded React/TypeScript/Vite SPA (`apps/dashboard/`) architecture.
  - Browser-to-BFF security model: loopback bind enforcement, `Host`/`Origin`/`Sec-Fetch-Site` checks, per-process CSRF double-submit protection, strict CSP (`default-src 'self'; script-src 'self'; object-src 'none'; frame-ancestors 'none'`), and zero browser token storage.
  - Additive owner read/control extensions on the Controller (`GET /v1/jobs`, non-delegated `jobs:admin` scope, and additive productive-compute duration metrics on `GET /v1/monitoring/summary`) without mutating PostgreSQL schema `8` or weakening delegated caller isolation.
- [x] Extend [openapi.yaml](../../api/v1/openapi.yaml) to `v1.8.0`, [controller-v1.md](../contracts/controller-v1.md), and [validate_step1.py](../../tests/contracts/validate_step1.py) with:
  - `GET /v1/jobs` (query params: `state`, `command_id`, `subject`, `limit` `1..100` default `25`, opaque `cursor`):
    - Regular callers and delegated agents (`jobs:read`) see only their own `(owner, subject)` jobs; passing a foreign `subject` or `subject=all` returns `403 FORBIDDEN`.
    - Non-delegated owner tokens holding `jobs:admin`, `monitoring:read`, or `audit:read` may pass `subject=all` or a specific subject under the same owner (mirroring `GET /v1/agent-sessions`).
  - Non-delegated owner scope `jobs:admin` in `internal/identity/identity.go` (strictly forbidden on `delegated` callers):
    - Permits owner-wide read (`GET /v1/jobs`, `GET /v1/jobs/{id}`, `GET /v1/jobs/{id}/artifacts*`) and owner emergency intervention (`POST /v1/jobs/{id}/pause`, `/resume`, `/cancel`) across jobs submitted by their own delegated agents, recorded in `audit_events` with the owner's `subject`.
    - Read-only `audit:read` / `monitoring:read` tokens remain strictly unable to pause, resume, or cancel foreign-subject jobs (`403 FORBIDDEN`).
  - Additive optional duration fields on `MonitoringSummary` (`GET /v1/monitoring/summary`): `compute_ms` (`total_runtime_ms`, `cpu_runtime_ms`, `gpu_runtime_ms`, `window_ms`) computed from existing schema `8` `job_telemetry` / `job_attempts` rows.

**Exit check.** `validate_step1.py` passes with valid OpenAPI `v1.8.0` examples for `GET /v1/jobs` and `MonitoringSummary.compute_ms`; existing Step 1–13 tests pass unchanged with zero schema migration.

## 14.2 Implement Controller `GET /v1/jobs`, `jobs:admin`, and compute duration summary

- [x] Implement `ListJobs` in `internal/store/` and `GET /v1/jobs` in `internal/transport/http.go`:
  - Returns bounded job summaries ordered newest-first by numeric job ID with keyset pagination (`next_cursor`), including `job_id`, `subject`, `command_id`, `state`, `project_alias`, `session_id`, `trace_id`, `pause_reason`, `current_checkpoint` (`processed_records`/`total_records`), `latest_attempt` summary (`attempt_id`, `worker_id`, `state`), `created_at`, `updated_at`, and `completed_at`.
  - Never returns raw `stdout`/`stderr` blobs in list rows (fetched on demand via `GET /v1/jobs/{id}`).
- [x] Wire `jobs:admin` scope enforcement in `internal/identity/identity.go` (`CanAdminJobs`, `CanInspectAnyJob`) and `internal/transport/http.go` for `GET /v1/jobs*`, `GET /v1/jobs/{id}/artifacts*`, and `POST /v1/jobs/{id}/{pause,resume,cancel}`.
- [x] Populate additive `compute_ms` in `internal/store/` for `GET /v1/monitoring/summary` (separating `cpu_runtime_ms` and `gpu_runtime_ms` based on `selected_gpu_id` / `gpu` requirement).
- [x] Add `fabric jobs [--state S] [--subject <sub|all>] [--limit N]` to `cmd/fabric/` and helper methods in `internal/client/`.

**Exit check.** Real disposable PostgreSQL 17 integration tests verify `GET /v1/jobs` filtering/pagination, delegated foreign-subject isolation (`403`/`404`), `jobs:admin` owner intervention on a delegated agent's job with audit logging, read-only `audit:read` mutation rejection (`403`), and accurate `compute_ms` aggregation.

## 14.3 Build loopback-only Go BFF (`cmd/fabric-dashboard` & `internal/dashboard/`)

| BFF route (loopback `127.0.0.1:<port>`) | Upstream Controller call | Security controls |
| --- | --- | --- |
| `GET /` and `/assets/*` | Embedded SPA bundle (`//go:embed`) | Strict CSP, `nosniff`, `frame-ancestors 'none'`; sets `HttpOnly; SameSite=Strict` session cookie |
| `GET /api/bootstrap` | `GET /v1/devices` + `GET /v1/monitoring/summary` + BFF metadata | Returns CSRF token, Controller URL (redacted display), capabilities/scope flags — never raw bearer token |
| `GET /api/overview` | Aggregated `devices`, `monitoring/summary`, `approvals?state=PENDING`, `services`, `audit-events?limit=15` | Bounded fan-out with per-call timeout and partial-failure reporting |
| `GET /api/devices` | `GET /v1/devices` | Read-only proxy |
| `GET /api/jobs`, `GET /api/jobs/{id}`, `GET /api/jobs/{id}/timeline`, `GET /api/jobs/{id}/artifacts*` | Corresponding `/v1/jobs*` & `/v1/monitoring/jobs/{id}/timeline` | Bounded artifact text preview (`<= 64 KiB`), `X-Content-Type-Options: nosniff`, `Content-Disposition: attachment` on raw download |
| `POST /api/jobs`, `/pause`, `/resume`, `/cancel` | `POST /v1/jobs*` (auto-generates or forwards validated `Idempotency-Key`) | Loopback `Host` + `Origin` + `Sec-Fetch-Site: same-origin` + `X-Fabric-CSRF` required |
| `GET /api/approvals`, `GET /api/approvals/{id}`, `POST /api/approvals/{id}/{approve,deny,revoke}` | `/v1/approvals*` | CSRF + origin checks; idempotency key per decision |
| `GET /api/sessions`, `GET /api/sessions/{id}`, `POST /api/sessions/{id}/close` | `/v1/agent-sessions*` | CSRF + origin checks |
| `GET /api/services`, `GET /api/services/{id}`, `GET /api/services/{id}/events`, `POST /api/services`, `POST /api/services/{id}/{stop,start}` | `/v1/services*` | CSRF + origin checks; validates loopback-only hints |
| `GET /api/monitoring/summary`, `GET /api/audit-events` | `/v1/monitoring/summary`, `/v1/audit-events` | Read-only proxy with query allowlist |

- [x] Implement `internal/dashboard/` server:
  - Enforce loopback-only bind (`127.0.0.1` or `[::1]`): fail fast on startup if `--listen` / `FABRIC_DASHBOARD_LISTEN` specifies `0.0.0.0`, `::`, or a non-loopback IP.
  - Reject any request whose `Host` header is not the configured loopback `host:port` (prevents DNS rebinding).
  - For all non-`GET`/`HEAD` requests under `/api/*`, require matching loopback `Origin` (or `Sec-Fetch-Site: same-origin`), valid `HttpOnly; SameSite=Strict` cookie, and constant-time matching `X-Fabric-CSRF` header (`403 FORBIDDEN` otherwise).
  - *(Review fix)* Issue the session cookie only through `POST /api/auth/exchange` with the one-time launch token printed at startup (URL fragment `#launch=<token>`); every other `/api/*` route except `GET /api/health` returns `401 UNAUTHENTICATED` without the session, before any Controller call.
  - Propagate a fresh `X-Fabric-Trace-Id` per BFF action, cap upstream response sizes, strip/redact any `Authorization` header in logs and errors, and support `FABRIC_CALLER_TOKEN_FILE` (preferred) or `FABRIC_CALLER_TOKEN`.
- [x] Add `cmd/fabric-dashboard/main.go` (and optional `fabric dashboard` launcher hint in `cmd/fabric/main.go`) supporting `--listen 127.0.0.1:18080`, `--open` (opens default browser to loopback URL), and `--dev-proxy` (development-only proxy to local Vite dev server on `127.0.0.1`).

**Exit check.** Go unit tests (`internal/dashboard/*_test.go`) verify non-loopback bind rejection, DNS-rebinding `Host` rejection, missing/invalid CSRF rejection (`403`), cross-origin `Origin` rejection (`403`), zero bearer token exposure in any response body/header/log, and clean upstream error mapping (`401`/`403`/`409`/`503`). *(Review fix: the original commit tested only `403`/`404` mapping; `TestUpstreamErrorMapping` now covers upstream `401` → `CONTROLLER_UNAUTHENTICATED`, `409`, `503`, and an unreachable Controller. `TestUnauthenticatedLocalProcessGetsNoSessionOrUpstreamAccess` proves a local process without the launch token gets `401` and zero Controller calls even with forged `Origin`/`Sec-Fetch-Site`.)*

## 14.4 Build Owner Web Dashboard SPA (`apps/dashboard/`)

- [x] Initialize `apps/dashboard/` with React + TypeScript + Vite (`package.json`, `tsconfig.json`, `vite.config.ts`, Vitest + Testing Library), building static assets directly into `internal/dashboard/dist/` (or copied during build step with a checked-in placeholder for `go build ./...` when SPA build hasn't run, or reproducible `npm run build` wired into verification).
- [x] Implement the 6 core owner screens per [product.md](../product.md) with clear visual hierarchy, responsive desktop layout, auto-refresh polling (with pause-polling toggle), and accessible keyboard navigation:
  1. **Overview**: status summary cards (Devices Ready/Busy/Stale, Queue Depth, Active/Paused Jobs, Pending Approvals counter with direct CTA, Private Services Healthy/Unhealthy), recent audit events, and Controller connectivity indicator.
  2. **Devices**: table/cards for every `W<n>` showing display name, registration status, availability (`READY`/`BUSY`/`BLOCKED`), heartbeat freshness age, OS/arch, CPU/RAM + active service reservation headroom, GPU UUID/VRAM/driver details (or explicit "No GPU advertised"), container `go-test` profiles, and service policy (`DISABLED`/`ON_DEMAND`/`ALWAYS_ON`).
  3. **Jobs**: filter bar (`state`, `command_id`, `subject`), paginated job table, bounded classic job submit modal (`sum`, `batch`, `gpu_demo`), and slide-over Job Inspector displaying:
     - Lifecycle state badge, trace/session correlation links, and attempt table.
     - Checkpoint progress bar (`processed_records / total_records`, `pause_reason`, `resume_eligible`).
     - Action controls: **Pause (`--checkpoint`)**, **Resume**, and **Cancel** (with reason prompt and confirmation).
     - Correlated timeline (`queue_ms`, `staging_ms`, `runtime_ms`, `checkpoint_ms`, audit events) and **Artifacts & Test Report** tab parsing structured `test-report.json` (pass/fail summary, failing test file/line/expected/actual) and bounded `diagnostic.txt` slice viewer with explicit **Untrusted workload output** framing.
  4. **Agents & Approvals**:
     - **Pending Approvals Queue** (`state=PENDING` highlighted first, filterable to all states): shows requester subject, `project_alias`, `snapshot_id`, truncated `manifest_digest`, file count + sample files, `profile_id`/`revision`, `cpu_cores`/`memory_mib`/`timeout_seconds`, reason, and live expiry countdown; one-click **Approve**, **Deny**, and **Revoke** buttons with optional owner note.
     - **Agent Sessions (`AS<n>`)**: active/idle/closed/expired table, expandable bounded `state_json`, linked jobs/approvals/artifacts, caller-reported token/cost summary, and owner **Close Session** button.
     - **Audit Log**: filterable (`action`, `subject`) bounded recent owner audit trail.
  5. **Private Services**: registry of `SV<n>`/`SI<n>` with health badges (`HEALTHY`/`UNHEALTHY`/`CRASH_LOOP_BACKOFF`/`STOPPED`/`LOST`), target device, reserved CPU/RAM, restart count & backoff status, loopback endpoint hint + copyable `ssh -L 127.0.0.1:<port>:127.0.0.1:<port> ...` command, bounded health event history, and owner **Deploy**, **Stop**, and **Start** controls.
  6. **Monitoring & Analytics**: time window selector (`1h`, `24h`, `7d`), subject filter, available window vs productive compute hours (`CPU` + `GPU`), p50/p95 latencies (`queue`, `staging`, `runtime`, `checkpoint`), interruption counts (`OWNER_ACTIVITY` vs manual) and checkpoint records preserved, caller-reported agent token/cost panel (explicitly badged `Caller-reported`), and a clearly labeled **Energy Estimate** panel calculating `kWh = average_watts × measured_run_hours / 1000` × owner-entered tariff (persisted locally as non-sensitive UI preference only; explicitly labeled as an estimate, never metered truth).

**Exit check.** `npm run typecheck`, `npm run build`, and `npm test` (Vitest component & API-mock tests covering approval decision flows, CSRF header injection, untrusted output escaping, checkpoint progress rendering, and energy calculation) all pass cleanly. *(Review fix: the original suite covered Approve only; it now also covers Deny, Revoke, malformed and truncated `test-report.json`, withheld output, the launch-token exchange and unlock form, session loss, bootstrap-once polling, and forbidden-part skipping.)*

## 14.5 Live verification (Local Controller + Oracle Controller via SSH tunnel)

- [x] Build `cmd/fabric-dashboard` with embedded SPA assets (`go build ./...`, `go vet ./...`, `go test ./...`).
- [x] Run live end-to-end verification against a local disposable PostgreSQL 17 Controller + enrolled local Windows Worker. This was scripted HTTP automation against the BFF (cookie/CSRF/CSP/MCP/checkpoint), not a browser session; the interactive Chrome check is still pending remote debugging enablement:
  - Verified embedded `GET /` and `/api/bootstrap` (pre-review-fix behavior, where these issued the session cookie) with strict CSP (`default-src 'self'`), `HttpOnly; SameSite=Strict` cookie, DNS-rebinding `Host` rejection (`403`), cross-origin/missing-CSRF rejection (`403`), and `0` Bearer tokens in HTML, JSON, cookies, or logs.
  - Triggered real `fabric-mcp` session `AS1` (caller-reported `1450 in / 420 out / $0.0185`), snapshot `S1`, and pending approval `P1` -> approved `P1` via BFF `/api/approvals/P1/approve` -> confirmed `fabric-mcp` `fabric_get_approval` returned `APPROVED`.
  - Submitted `batch` `1000000` (unpaced `10k`–`50k` completed faster than the 5 s heartbeat interval on this host) -> paused via `/api/jobs/J6/pause` (`C1 45682/1000000`, `MANUAL`, `resume_eligible=true`) -> resumed to `SUCCEEDED` (`checkpoint_ms=16`, `runtime_ms=85563`, `manual_pause_interruptions=1`, `checkpoints_committed=1`), submitted `sum 1 100 -> 5050` (`J3`), and verified `compute_ms` (`total=94766`, `cpu=94766`, `gpu=0`, `window_ms=86400000`).
- [x] Verify live against the **Oracle ARM64 Controller** over an authenticated loopback SSH tunnel (`ssh -N -L 127.0.0.1:18443:127.0.0.1:18443 ubuntu@<oracle-host>`):
  - Upgraded Oracle to `:step14` (commit `48b9399ea31189a92ca828bc864a430a40d6966a`, schema `8`, zero DB migration; backup `backups/pre-step14.dump` captured, `:step13` preserved). Verified `GET /v1/jobs` (`J31 SUCCEEDED 3600/10000`), `J31/timeline`, `AS1`, `services`, `monitoring/summary` (`compute_ms: total=17171 cpu=17171 gpu=0`), `audit`, clean logs, hot-reload `401` revocation after restoring `callers.json`, `0` live attempts, and `project-infinity` healthy.

**Exit check.** *Partially met.* Local and Oracle-tunneled checks passed as scripted HTTP automation against `fabric-dashboard`, and temporary test callers/jobs were cleaned up with unrelated Oracle services untouched. No interactive browser walkthrough ran locally or over the Oracle tunnel; UI rendering is covered by Vitest/Testing Library only. A browser walkthrough of the review-fixed build (launch URL, unlock form, dashboard screens) remains pending.

## 14.6 Acceptance and verification

| Acceptance case | Passing evidence |
| --- | --- |
| `DashboardLoopbackAndCSRFBoundary` | Automated Go tests prove non-loopback `--listen` fails fast (including `127.0.0.2` and `+80`), DNS-rebinding `Host` rejected (`403`), cross-origin/missing-CSRF `POST /api/*` rejected (`403`), no session without the one-time launch token (`401`, zero Controller calls), CSP/security headers present, raw Controller token never appears in HTML, JSON, or cookies, and raw Controller, launch, session, and CSRF tokens never appear in logs |
| `JobListAndOwnerAdminScope` | Real PostgreSQL 17 integration tests verify `GET /v1/jobs` pagination/filtering, delegated foreign-subject isolation (`403`/`404`), non-delegated `jobs:admin` intervention on agent jobs with `job_subject`/`owner_admin` audit metadata, `audit:read` mutation denial (`403`), `audit:read`/`monitoring:read` receiving `output_withheld` instead of another subject's `stdout`/`stderr`, and an owner admin pause that only `jobs:admin` can resume (`TestStep14OwnerAdminPauseRequiresAdminResume`) |
| `DashboardApprovalWorkflow` | Vitest covers the Approve, Deny, and Revoke UI flows with CSRF headers. Live: a scripted HTTP call to the BFF `POST /api/approvals/P1/approve` approved a real `fabric-mcp` request and `fabric_get_approval` returned `APPROVED`. Deny and Revoke were not exercised live, and no browser click was recorded |
| `DashboardCheckpointAndArtifacts` | *Partial.* Live: BFF HTTP automation paused and resumed a 1,000,000-record `batch` on the local Worker (`C1 45682/1000000`, `SUCCEEDED`); `10k`–`50k` runs finished before a pause could land. Progress-bar rendering and escaped `test-report.json` / `diagnostic.txt` rendering with untrusted-output framing are verified by Vitest only; no live `go-test` job or browser rendering was run |
| `DashboardServicesAndMonitoring` | *Partial.* Live HTTP checks confirmed Monitoring `compute_ms` and interruption totals and the services list; loopback host sanitization is also unit-tested. Deploy/Stop/Start through the dashboard was not exercised live. The energy estimate formula (`kWh = watts × hours / 1000 × tariff`) is verified by Vitest |
| `OracleTunneledDashboardCheck` | `fabric-dashboard` (pre-review-fix build) connected to the Oracle ARM64 Controller over a loopback SSH tunnel with pinned CA and returned live state through its HTTP API (scripted, no browser), leaving `0` active attempts and unrelated services untouched. Re-check after the pending `:step14` redeploy |

- [x] Run `gofmt -l .`, `go build ./...`, `go vet ./...`, `npm run typecheck && npm run test && npm run build` (in `apps/dashboard/`), `tests/contracts/validate_step1.py`, full Go unit + disposable PostgreSQL 17 integration tests, and live local + Oracle-tunneled verification.
- [x] Update [interfaces.md](../interfaces.md), [README.md](../../README.md), and [roadmap.md](../roadmap.md) with Step 14 verification records.

## Verification record (2026-12-30)

- **Source revision:** `48b9399ea31189a92ca828bc864a430a40d6966a` (`go version go1.27.5 windows/amd64`, `node v24.13.0`, `npm 11.6.2`).
- **Release artifacts (`%LOCALAPPDATA%\ComputeFabric\step14`, `-trimpath -buildvcs=true`):**
  - `controller` (`linux/arm64`): SHA-256 `9945bbbb29e6c8c74087f6059bca0b73ad706dcba5b7ed40e0247a43983bb866`
  - `fabric-dashboard.exe` (`windows/amd64`): SHA-256 `86b3cafcbdc56f4b31359d2142a462631b54dc6a56b95a07dc92a8bf84dbfbf5`
  - `fabric.exe` (`windows/amd64`): SHA-256 `196b95856093571500734969d3f136d56d15b2f631b1a01cd09774b5203c56ae`
- **Automated suites:**
  - `validate_step1.py`: OpenAPI `3.1` (`v1.8.0`) valid, `135` HTTP examples valid, `57` textproto examples / `15` RPCs valid, `336` local Markdown links valid.
  - `apps/dashboard`: `npm audit --omit=dev` `0` vulnerabilities, `npm run typecheck` passed, `npm run test` (`5/5` Vitest + Testing Library), `npm run build` (`index-CVKGJK-i.js` 84.49 KiB gzip, `index-BeOYBaGO.css` 2.91 KiB gzip embedded into `internal/dashboard/dist/`).
  - Go unit/BFF/MCP/faults/integration: `gofmt -l .` clean, `go build ./...` & `go vet ./...` passed, `internal/dashboard` & `internal/transport` & `integrations/mcp` & `tests/faults` (`13.7s`) passed, disposable local PostgreSQL 17 `tests/integration/...` `59/59` passed (`90.6s`, including `TestStep14JobListAdminScopeAndComputeMS`). *Count note (review): at `48b9399`/`7f2281b`, `tests/integration` defines 59 `func Test*` functions, one of which is `TestMain`, so it holds 58 runnable top-level tests; the review did not reproduce this run.*
- **Live Oracle ARM64 `:step14` deployment & SSH-tunneled check:**
  - Docker image `compute-fabric-step4-controller:step14` / `:local` `sha256:45598946525381b547c3063603b63941db976a899d5c942bc67ebcaec799275f` (previous `:step13` preserved: `sha256:73ed60356013deed45b12cead3435311d5be51420373ad4304f6e3a870aa2766`).
  - Schema stayed `8` (zero migration), `verify-storage` `{"blobs_verified":50,"snapshots_verified":8,"artifacts_verified":12}`, `0` live attempts, `31` terminal jobs preserved (`19 SUCCEEDED`, `9 FAILED`, `3 LOST`), `project-infinity Up 4 days (healthy)`.
  - `fabric-dashboard.exe --listen 127.0.0.1:18081` verified live against Oracle `step12-owner` over loopback SSH tunnel (`127.0.0.1:18443`): all 7 capabilities `ok`, `J31 SUCCEEDED 3600/10000`, `AS1 CLOSED`, `compute_ms={total_runtime_ms:17171,cpu_runtime_ms:17171,gpu_runtime_ms:0,window_ms:2592000000}`, zero secret leaks, and temporary caller revoked cleanly (`HTTP 401` hot-reload verified).
- **Open note:** Interactive Chrome DevTools visual walkthrough could not connect because Chrome remote debugging (`DevToolsActivePort`) was not enabled on this host; component rendering, untrusted XSS escaping, CSRF headers, `:step13` fallback, and energy calculations are covered by Vitest/Testing Library and live HTTP/cookie/CSRF/CSP/MCP/checkpoint automation.

### Review-fix verification & final Oracle redeploy (2026-12-30, commit `816c82dfd1f4f95853f920252d748be68d93bff7`)

- **Scope:** Fixes for the Step 14 review: one-time launch-token session for the BFF (M1), `output_withheld` for read-only inspectors (M2), verification-record corrections (M3, including the `fabric.exe` checksum above, which had two stray hex digits), live token-file reload with rotated-token redaction, `--open` environment scrubbing, the owner admin-pause hold, bootstrap-once and `10 s` visibility-aware polling with forbidden-part skipping, SHA-256-verified downloads with `4`-way concurrency, safe `test-report.json` parsing with an error boundary, `guidance` redaction, strict `127.0.0.1`/`[::1]` listen parsing, and `X-Fabric-Trace-Id` on artifact range reads. Schema stays `8`; no migration.
- **Environment:** Windows 11 Pro `10.0.26300` (`amd64`), `go1.27.5 windows/amd64`, `node v24.13.0`, `npm 11.6.2`, disposable PostgreSQL `17.5` (`x86_64-windows`) on `127.0.0.1:55435`, stopped and deleted afterward.
- **Final release checksums (`%LOCALAPPDATA%\ComputeFabric\step14`, built from `816c82d` with `-trimpath -buildvcs=true`):**
  - `controller` (`linux/arm64`): `00f656c7d4882c5ade78002a8857cf2c632b10352e610bc2a3da5fb0b4cf2a4b` (`compute-fabric-step4-controller:step14` / `:local` `sha256:9a5e0a43481ebdb862327c7959bf40bc01a2bd38e461d69195fd4908969b8671`)
  - `fabric-dashboard.exe` (`windows/amd64`): `b62289ee59faa57938d741df54dc73817beec99ec0951666df06fe185986f70d`
  - `fabric.exe` (`windows/amd64`): `666955d9c2dec28f7e1edf6f5865cf48758ca83f111437e420a56cd22f5fb848`
- **Results:**
  - `apps/dashboard`: `npm run typecheck` passed, `npm run test` `17/17`, `npm run build` (`index-CN9z-nrd.js` 295.34 kB / 86.82 kB gzip, `index-Dor7zlnu.css` 11.02 kB / 2.96 kB gzip). The embedded `internal/dashboard/dist/` is byte-identical (SHA-256, all 3 files) to a second fresh `vite build` into a temporary directory.
  - `gofmt -l .` clean; `go build ./...` and `go vet ./...` passed.
  - `validate_step1.py`: OpenAPI `3.1` valid, `135` HTTP examples, `57` textproto examples / `15` RPCs, `336` local Markdown links.
  - `go test -count=1 ./cmd/... ./internal/... ./integrations/mcp/... ./tests/faults/...` passed.
  - PostgreSQL `go test -count=1 ./internal/store/... ./tests/integration/...`: `internal/store` `4/4`, `tests/integration` `59/59` top-level tests (`87.0 s`; the 58 pre-existing tests plus the new `TestStep14OwnerAdminPauseRequiresAdminResume`, with `TestStep14JobListAdminScopeAndComputeMS` extended) and `2/2` subtests (`TestStep13SchemaUpgradeFrom1To8`), counted from `--- PASS` lines in `go test -v`; `0` failed, `0` skipped. Disabling either the output-withholding rule or the admin-pause hold makes the corresponding test fail.
  - **Oracle redeploy (`816c82d`):** Activated `compute-fabric-step4-controller:step14` / `:local` (`sha256:9a5e0a43…b8671`) on schema `8` (`verify-storage`: `{"blobs_verified":50,"snapshots_verified":8,"artifacts_verified":12}`, `0` live attempts, `project-infinity Up 4 days (healthy)`). Interactive browser click-through remains open.

**Completion.** Owners have a secure, loopback-only web control plane for devices, jobs, agent approvals, private services, and monitoring. [Step 15](controller-step-15.md) adds the lightweight native desktop tray and offline local owner controls directly on the Worker machine.
