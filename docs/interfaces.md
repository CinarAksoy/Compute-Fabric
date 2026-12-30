# Client Interfaces (CLI, HTTP API, and MCP)

The implemented Controller contract lives in the versioned [HTTP API](../api/v1/openapi.yaml) (`v1.8.0`), [Worker protocol](../proto/fabric/worker/v1/worker.proto), [Controller contract](contracts/controller-v1.md), [ADR-007](adr/0007-mcp-server-and-delegated-permissions.md), [ADR-008](adr/0008-automatic-compute-selection.md), [ADR-009](adr/0009-agent-sessions-monitoring-and-dispatch.md), [ADR-010](adr/0010-private-service-registry-and-health.md), [ADR-011](adr/0011-owner-web-dashboard-and-bff.md), and [Agent Client & MCP Guide](agent-client.md).

## CLI (`cmd/fabric`)

```sh
fabric init client [--controller-url URL] [--ca PATH] [--token-stdin] [--smoke-test] [--yes]
fabric init worker [--controller-url URL] [--grpc-address HOST:PORT] [--ca PATH] [--device-name NAME] [--profile personal|server] [--idle-threshold 5m] [--bin-dir DIR] [--token-stdin] [--yes]
fabric version
fabric devices
fabric jobs [--state S] [--command C] [--subject <sub|all>] [--limit N] [--cursor C]
fabric run sum 1 100
fabric run gpu_demo 1000000 10
fabric run batch 10000
fabric retry <submission-key>
fabric job J1
fabric pause J3 --checkpoint [--key <key>]
fabric resume J3 [--key <key>]
fabric cancel J6 [--reason "superseded by edit"] [--key <key>]
fabric approvals list [--state PENDING]
fabric approvals inspect P1
fabric approvals approve P1 [--note "approved for calc-demo"] [--key <key>]
fabric approvals deny P1 [--note "limits too high"] [--key <key>]
fabric approvals revoke P1 [--note "revoked"] [--key <key>]
fabric sessions list [--subject <sub|all>] [--state ACTIVE] [--limit N]
fabric sessions inspect AS1
fabric sessions close AS1 [--reason "completed"]
fabric services list [--state HEALTHY]
fabric services deploy --name demo-api --profile service-demo [--device W1] [--cpu 1] [--memory 64] [--restart always] [--key <key>]
fabric services inspect SV1
fabric services stop SV1 [--key <key>]
fabric services start SV1 [--key <key>]
fabric services events SV1 [--limit 20]
fabric monitor [--window 24h] [--subject <sub|all>]
fabric monitor job J1
fabric audit [--limit 25] [--action approval.approve] [--subject codex-agent]
fabric dashboard
```

For guided end-to-end onboarding and release checksum verification, see [quickstart.md](quickstart.md). `worker version`, `fabric-dashboard --version`, and `fabric-bench --version` print the same reproducible `buildinfo` version/commit metadata embedded at release build time.

Owner approval review/decision (`fabric approvals ...`), owner-wide job inspection/intervention (`jobs:admin`), session administration (`fabric sessions ...`), private service management (`fabric services deploy|stop|start ...`), operational monitoring (`fabric monitor ...`), and audit inspection (`fabric audit`) run under owner-authenticated human credentials outside the coding agent's MCP toolset.

## Owner Web Dashboard & Loopback BFF (`cmd/fabric-dashboard`)

```sh
fabric-dashboard --listen 127.0.0.1:18080 --open
```

On startup it prints a one-time launch URL (`http://127.0.0.1:18080/#launch=<token>`) to stdout; `--open` opens it. The browser exchanges the token for its session cookie, and the console then prints the next launch URL for another browser.

- Single self-contained Go binary embedding the React + TypeScript + Vite SPA (`apps/dashboard/` -> `internal/dashboard/dist/`) via `//go:embed` (zero runtime Node.js dependency).
- Binds strictly to numeric loopback (`127.0.0.1` or `[::1]`) and holds `FABRIC_CONTROLLER_URL`, `FABRIC_TRUSTED_CA`, and `FABRIC_CALLER_TOKEN_FILE` (or `FABRIC_CALLER_TOKEN`) strictly server-side.
- Issues the `HttpOnly; SameSite=Strict` session cookie only through the one-time launch-token exchange; every `/api/*` route except `GET /api/health` returns `401` without it, so a local process that reaches the port but never saw the launch URL gets no owner authority.
- Enforces anti-DNS-rebinding `Host` checks, `Origin` / `Sec-Fetch-Site: same-origin` checks, the session cookie + `X-Fabric-CSRF` header on mutations, strict CSP (`default-src 'self'`), bounded `<= 64 KiB` untrusted artifact previews, SHA-256-verified `Content-Disposition: attachment` downloads (at most 4 concurrent), and per-request re-reads of `FABRIC_CALLER_TOKEN_FILE`.
- Covers Overview, Devices, Jobs (with checkpoint progress, escaped `test-report.json` / `diagnostic.txt` viewer, Pause/Resume/Cancel), Agents & Approvals (one-click Approve/Deny/Revoke, Sessions, Audit Log), Private Services (Deploy/Stop/Start, Events, SSH tunnel copy hint), and Monitoring & Analytics (`compute_ms` and explicitly labeled energy estimates).

## Local MCP Server (`cmd/fabric-mcp`)

The local MCP server runs over standard input/output (`stdio`) configured by an out-of-repo owner config (`FABRIC_MCP_CONFIG`):

| MCP tool | Backing HTTP / `AgentClient` operation | Required scope(s) |
| --- | --- | --- |
| `fabric_discover_profiles` | `GET /v1/devices` (`ListDeviceInfos`, `DiscoverProfile`) | `devices:read` |
| `fabric_prepare_snapshot` | `POST/GET /v1/workspace-uploads`, `PATCH .../blobs/{sha}`, `POST .../commit` | `workspaces:write` |
| `fabric_submit_tests` | `POST /v1/jobs` (`SubmitGoTest`, optional `X-Fabric-Approval-Id`) | `jobs:submit` + (`profiles:run` or approved `approval_id`) |
| `fabric_get_job` | `GET /v1/jobs/{id}` (`GetJob`) | `jobs:read` |
| `fabric_get_test_report` | `GET /v1/jobs/{id}/artifacts*` (`FetchTestReport`) | `artifacts:read` |
| `fabric_read_artifact_slice` | `GET /v1/jobs/{id}/artifacts/{artifact_id}/content` (`ReadArtifactRange`) | `artifacts:read` |
| `fabric_cancel_job` | `POST /v1/jobs/{id}/cancel` (`CancelJob`) | `jobs:control` |
| `fabric_request_approval` | `POST /v1/approvals` (`RequestApproval`) | `approvals:request` |
| `fabric_get_approval` | `GET /v1/approvals/{id}` (`GetApproval`) | `approvals:request` (caller-scoped) |
| `fabric_session` | `POST/GET/PATCH /v1/agent-sessions*`, `.../close`, `.../usage` | `sessions:write` / `sessions:read` |
| `fabric_submit_job` | `POST /v1/jobs` (`SubmitBatch`, `SubmitGPUDemo`, optional `X-Fabric-Session-Id`) | `jobs:submit` + `profiles:run` |
| `fabric_discover_services` | `GET /v1/services` (`ListServices`, read-only allowlist) | `services:read` + `delegation.allowed_services` |

MCP excludes shell execution, arbitrary file reads, profile editing, and human approval decisions. All workload output is bounded and tagged as untrusted data.

## Failing-Test, Approval, Edit, and Rerun Exchange

1. **Discover permitted target:** Agent calls `fabric_discover_profiles({"profile_id":"go-test","target_os":"LINUX","target_arch":"AMD64"})` -> receives active target `W1` (`host_os: WINDOWS`, `target_os: LINUX`, `profile_revision: c611e2...`, clamped limits).
2. **Capture snapshot:** Agent calls `fabric_prepare_snapshot({"project_alias":"calc-demo","operation_id":"snap-1"})` -> `fabric-mcp` walks the owner-configured root, excludes `.env` and `.git` locally, uploads missing blobs directly to Controller, and returns `{"snapshot_id":"S4","manifest_digest":"...","file_count":3,"excluded_count":2}`.
3. **Submit (or request approval when outside preapproved grants):**
   - Agent calls `fabric_submit_tests({"project_alias":"calc-demo","operation_id":"run-1","snapshot_id":"S4",...})`.
   - If `go-test` is `requestable` (not preapproved), Controller returns `403 APPROVAL_REQUIRED` with `approval_descriptor`.
   - Agent calls `fabric_request_approval(...)` -> receives `approval_id: "P1", state: "PENDING"`.
   - Owner runs `fabric approvals inspect P1` and `fabric approvals approve P1` in a separate owner-authenticated terminal.
   - Agent polls `fabric_get_approval({"approval_id":"P1"})` -> sees `state: "APPROVED"`, then retries `fabric_submit_tests` with `approval_id: "P1"` -> Controller consumes `P1` atomically and returns `job_id: "J15"`.
4. **Poll and diagnose failure:**
   - Agent polls `fabric_get_job({"job_id":"J15"})` at `suggested_poll_delay_ms` until `state: "FAILED"`.
   - Agent calls `fabric_get_test_report({"job_id":"J15"})` -> receives `classification: "ASSERTION_FAILURE"`, `failures: [{"package":"example.com/remotetest","test":"TestMultiply","source_file":"math_test.go","source_line":7,"expected":"12","actual":"7"}]`, `untrusted_data: true`.
   - Optionally calls `fabric_read_artifact_slice({"job_id":"J15","artifact_id":"R4","offset":0,"length":2048})` for bounded `diagnostic.txt` lines (`log_source: "persisted_artifact"`).
5. **Apply authorized edit and verify fix:**
   - Coding host edits `math.go` (`a + b` -> `a * b`).
   - Agent calls `fabric_prepare_snapshot({"project_alias":"calc-demo","operation_id":"snap-2"})` -> returns distinct `snapshot_id: "S5"` reusing unchanged blobs.
   - Agent submits `fabric_submit_tests({"project_alias":"calc-demo","operation_id":"run-2","snapshot_id":"S5",...})` -> `job_id: "J16"` -> `fabric_get_test_report({"job_id":"J16"})` confirms `classification: "PASSED"` while `J15` remains retrievable.

## Planned SDKs

Standalone Python and TypeScript SDKs remain planned for a later phase. Go clients use [`internal/client.AgentClient`](../internal/client/agent.go).

Source: [Turkish design v1.0](../Compute_Fabric_Urun_ve_Teknik_Tasarim_v1.0.pdf), pp. 8–10, 13.
