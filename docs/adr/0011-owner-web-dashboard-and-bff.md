# ADR-011: Owner web dashboard, loopback BFF, and owner job administration

- **Status:** Accepted (Step 14)
- **Date:** 2026-12-30
- **Supersedes / extends:** Extends [ADR-001](0001-controller-and-worker-boundaries.md), [ADR-004](0004-cooperative-checkpoint-and-resume.md), [ADR-007](0007-mcp-server-and-delegated-permissions.md), [ADR-009](0009-agent-sessions-monitoring-and-dispatch.md), and [ADR-010](0010-private-service-registry-and-health.md).

## Context

Phase 4 (Steps 9–13) completed delegated MCP workflows, durable agent sessions, correlated monitoring, and owner-controlled private services over PostgreSQL schema `8`. Operating those workflows solely through CLI subcommands becomes error-prone when owners need to inspect pending approval requests (`P<n>`), watch live cooperative checkpoint progress, review untrusted `test-report.json` / `diagnostic.txt` artifacts, track private service health and restarts, or compare productive compute hours against energy assumptions.

At the same time, introducing a browser-based UI must preserve Compute Fabric's security boundaries:

1. **No public multi-tenant web portal:** v1 targets a single owner controlling their own devices through a local desktop browser.
2. **No Controller bearer credentials in the browser:** Exposing raw `FABRIC_CALLER_TOKEN` values to JavaScript, `localStorage`/`sessionStorage`, cookies, DOM attributes, or URLs would turn any XSS bug or browser extension into full Controller authority.
3. **Browser-origin threats:** Untrusted browser tabs can issue cross-site requests or DNS-rebinding attacks against loopback HTTP servers if `Host`, `Origin`/`Sec-Fetch-Site`, and CSRF checks are absent.
4. **Untrusted workload output:** Job `stdout`/`stderr`, `test-report.json` fields, `diagnostic.txt` slices, and service probe diagnostics originate from workload processes and must never execute as HTML or scripts.
5. **Zero schema churn:** Step 14 should remain strictly additive over PostgreSQL schema `8` so existing Step 1–13 CLI, MCP, and Worker contracts continue operating unchanged.

## Decision

### 1. Loopback-only Go BFF with embedded SPA

- **`cmd/fabric-dashboard` / `internal/dashboard/`:** A standalone Go Backend-for-Frontend binary that embeds the production React + TypeScript + Vite SPA bundle (`apps/dashboard/` compiled into `internal/dashboard/dist/`) via `//go:embed`. Runtime deployments require zero Node.js dependency.
- **Strict loopback bind:** `--listen` / `FABRIC_DASHBOARD_LISTEN` defaults to `127.0.0.1:18080` and accepts only explicit numeric loopback IP literals (`127.0.0.1` or `[::1]`). `0.0.0.0`, `::`, LAN addresses, and arbitrary hostnames fail fast at startup.
- **Server-side Controller credentials:** The BFF holds `FABRIC_CONTROLLER_URL`, `FABRIC_TRUSTED_CA`, and the owner bearer token (`FABRIC_CALLER_TOKEN_FILE`, preferred, or `FABRIC_CALLER_TOKEN`) strictly in process memory. Raw tokens are never returned in HTTP responses, cookies, HTML, error strings, or logs.

### 2. Browser-to-BFF security boundary

- **Anti-DNS-rebinding `Host` validation:** Every HTTP request (`GET /`, `/assets/*`, `/api/*`) must carry a `Host` header matching the exact bound loopback `host:port`; mismatches receive `403 FORBIDDEN`.
- **Origin and Fetch Metadata checks:** Every non-`GET`/`HEAD` request under `/api/*` validates `Sec-Fetch-Site` (when present, must equal `same-origin`) and `Origin` (when present, must equal `http://<boundHostPort>`). Requests carrying neither a matching `Origin` nor `Sec-Fetch-Site: same-origin` are rejected with `403 FORBIDDEN`.
- **Per-process session cookie + CSRF double-submit token:** `GET /` and `GET /api/bootstrap` issue an `HttpOnly; SameSite=Strict; Path=/` cookie (`fabric_dash_session`) holding a random 32-byte per-process session identifier. `GET /api/bootstrap` returns a separate per-process random `csrf_token` held only in JavaScript memory; mutating `/api/*` routes require both the valid session cookie and a constant-time matching `X-Fabric-CSRF` header (`403 FORBIDDEN` otherwise).
- **Strict Content Security Policy and headers:** All responses emit `Content-Security-Policy: default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; font-src 'self'; connect-src 'self'; object-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'`, `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, and `Referrer-Policy: no-referrer`. API responses set `Cache-Control: no-store`. The SPA uses zero inline scripts, zero inline style attributes, and zero `dangerouslySetInnerHTML`.
- **Bounded untrusted previews and downloads:** Artifact text previews cap reads at `64 KiB`, verify `X-Content-SHA256` when fetching a complete artifact, and return JSON flagged `untrusted_data: true`. Raw downloads force `Content-Type: application/octet-stream`, `X-Content-Type-Options: nosniff`, and `Content-Disposition: attachment`.
- **Per-action trace propagation & safe logging:** Every BFF action attaches a fresh `X-Fabric-Trace-Id`, caps upstream response sizes, maps `401`/`403`/`404`/`409`/`410`/`413`/`415`/`503` cleanly, and redacts any credential material before logging or returning errors.

### 3. Additive Controller API (`OpenAPI v1.8.0`, schema `8` unchanged)

- **`GET /v1/jobs` (keyset-paginated job listing):** Supports `state`, `command_id`, `subject`, `limit` (`1..100`, default `25`), and numeric `cursor` (newest-first by numeric job ID). Returns lightweight `JobSummary` rows including `current_checkpoint` progress and `latest_attempt` summary (`attempt_id`, `worker_id`, `state`), never raw `stdout`/`stderr` blobs.
  - Regular and delegated callers with `jobs:read` see only their own `(owner, subject)` jobs; passing a foreign `subject` or `subject=all` returns `403 FORBIDDEN`.
  - Non-delegated owner tokens holding `jobs:admin`, `monitoring:read`, or `audit:read` may pass `subject=all` or a specific subject within the same owner namespace (mirroring `GET /v1/agent-sessions`).
- **Non-delegated owner scope `jobs:admin`:** Added to `internal/identity` and strictly forbidden on `delegated` callers both in `ParseCallers` and at runtime (`CanAdminJobs`, `CanInspectAnyJob`):
  - `CanInspectAnyJob()` (`jobs:admin`, `monitoring:read`, `audit:read`) grants owner-wide read on `GET /v1/jobs` and `GET /v1/jobs/{id}`.
  - `CanAdminJobs()` (`jobs:admin` only) grants owner-wide read on `GET /v1/jobs/{id}/artifacts*` and emergency intervention (`POST /v1/jobs/{id}/pause`, `/resume`, `/cancel`) across jobs submitted by their own delegated agents, recording `audit_events` with the owner's `subject` and `job_subject` metadata.
  - Read-only `audit:read` / `monitoring:read` tokens remain strictly unable to mutate foreign-subject jobs (`403 FORBIDDEN`) or read foreign artifact contents (`403 FORBIDDEN`).
- **Additive `compute_ms` on `GET /v1/monitoring/summary`:** Optional `compute_ms` object (`total_runtime_ms`, `cpu_runtime_ms`, `gpu_runtime_ms`, `window_ms`) computed over existing schema `8` `job_telemetry`, `jobs`, and `attempts` tables, classifying GPU runtime whenever `requirements.gpu` is present or any attempt recorded `selected_gpu_id`.
- **Energy estimate transparency:** The dashboard's Energy Estimate panel computes `kWh = average_watts × measured_run_hours / 1000 × tariff` strictly in the browser using non-sensitive user preferences persisted in `localStorage`, always labeled explicitly as an estimate rather than metered power.

## Consequences

- **Zero database migration:** PostgreSQL stays at schema `8`; `:step13` and `:step14` share identical table layouts and backup formats.
- **Backward compatibility with older Controllers:** If `fabric-dashboard` connects to a `:step13` Controller returning `404` on `GET /v1/jobs`, the Jobs screen reports the unsupported endpoint gracefully while Devices, Approvals, Sessions, Services, Monitoring, and direct Job lookup remain usable.
- **Handoff to Step 15:** Browser-based remote/local oversight complements Step 15's native desktop tray and offline local owner controls directly on the Worker host.
