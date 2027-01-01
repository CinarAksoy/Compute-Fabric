# Configuration, Binaries & Scopes Reference

This reference documents every executable in `cmd/`, every `FABRIC_*` environment variable read by the codebase, the `callers.json` authentication schema, all 19 caller scopes (including owner-only `jobs:exec`), CLI exit codes, and default state directories.

---

## 1. Executables (`cmd/`)

| Binary | Role | Target Platforms |
| --- | --- | --- |
| `controller` (`cmd/controller`) | Control plane: HTTPS v1.9.0 API, mTLS gRPC `WorkerService` (19 RPCs), PostgreSQL schema v9 store (21 tables), scheduler, lease reconciler, artifact & checkpoint volume, replay evaluator, admin subcommands (`issue-token`, `inspect-token`, `revoke-token`, `revoke-device`, `verify-storage`). | Linux (ARM64/AMD64), Windows (AMD64) |
| `worker` (`cmd/worker`) | Compute node daemon & offline owner-control CLI (`enroll`, `start`, `stop`, `status`, `pause`, `resume`, `policy`, `version`). | Windows AMD64 & Linux ARM64/AMD64 (verified native host runners, `DOCKER_LINUX` `go-test`, and private Docker services) |
| `fabric` (`cmd/fabric`) | Owner CLI: guided onboarding (`init client`, `init worker`), device discovery, job submission/control, approvals, sessions, private services, monitoring, and audit inspection. | Windows AMD64, Linux ARM64/AMD64, macOS ARM64/AMD64 (cross-compiled) |
| `fabric-dashboard` (`cmd/fabric-dashboard`) | Loopback-only Owner Web Dashboard BFF embedding the compiled React + TypeScript + Vite SPA (`internal/dashboard/dist/`). | Windows AMD64, Linux ARM64/AMD64, macOS ARM64/AMD64 (cross-compiled) |
| `fabric-tray` (`cmd/fabric-tray`) | Pure-Go, zero-CGO native Windows system tray (`-H=windowsgui`) for offline local Worker control. | Windows AMD64 (non-Windows builds compile with unsupported stub) |
| `fabric-mcp` (`cmd/fabric-mcp`) | Local stdio MCP server exposing 12 strictly bounded tools for coding agents (Claude Code, Codex, custom MCP clients). | Windows AMD64, Linux ARM64/AMD64, macOS ARM64/AMD64 (cross-compiled) |
| `fabric-bench` (`cmd/fabric-bench`) | Reproducible Phase 5 benchmark harness generating structured JSON + Markdown reports. | Windows AMD64, Linux ARM64/AMD64 |
| `watchdog` (`cmd/watchdog`) | Static Linux PID-1 in-container lease and runtime watchdog mounted read-only into `go-test` containers. | Linux AMD64 (and ARM64) |
| `sum` (`cmd/sum`) | Trusted allowlisted CPU demo workload (`sum <start> <end>`, inclusive `1..1,000,000`). | Windows AMD64, Linux |
| `gpu_demo` (`cmd/gpu_demo`) | Opt-in NVIDIA CUDA PTX JIT GPU workload (`gpu_demo <elements> <rounds>`), requires `FABRIC_IDLE_ONLY=true` and NVIDIA driver/NVML. | Windows AMD64 |
| `batch` (`cmd/batch`) | Trusted cooperative checkpoint/resume CPU batch workload (`batch <records>`, `1..1,000,000`). | Windows AMD64 |
| `inventory` (`cmd/inventory`) | Trusted allowlisted snapshot verification workload emitting `inventory.json` with computed manifest digest. | Windows AMD64 |
| `service_demo` (`cmd/service_demo`) | Reference hardened HTTP private service (`/healthz`, authenticated `/status`, `/echo`) for Docker private service hosting. | Linux ARM64/AMD64 |

---

## 2. Default Local State Directories

State directories are managed by `internal/localstate` and always reside outside any project repository with owner-only ACLs (`0700` on Unix, owner+SYSTEM DACL on Windows).

| OS | Default Base Directory | Subdirectories |
| --- | --- | --- |
| **Windows** | `%LOCALAPPDATA%\ComputeFabric\` | `cli\`, `worker\`, `bin\`, `demo\` |
| **macOS** | `~/Library/Application Support/ComputeFabric/` | `cli/`, `worker/` |
| **Linux** | `${XDG_CONFIG_HOME:-~/.config}/ComputeFabric/` | `cli/`, `worker/` |

Override with `FABRIC_CLI_STATE` (for `fabric` / `fabric-dashboard` profile discovery) or `FABRIC_WORKER_STATE` (for `worker` / `fabric-tray` / `fabric-dashboard --worker-state`).

---

## 3. Environment Variables

### Controller (`cmd/controller`)

| Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `FABRIC_DATABASE_URL` | Yes | — | PostgreSQL connection string (pgx v5 pool, max 8 connections; auto-applies embedded migrations `001.sql`–`008.sql`). |
| `FABRIC_HTTP_ADDR` | Yes (daemon) | — | HTTPS listener bind address (e.g. `127.0.0.1:8443` or `:8443`). |
| `FABRIC_GRPC_ADDR` | Yes (daemon) | — | Worker mTLS gRPC listener bind address (e.g. `127.0.0.1:8444` or `:8444`). |
| `FABRIC_TLS_CERT` | Yes (daemon) | — | Path to Controller server TLS certificate PEM (TLS 1.3 minimum). |
| `FABRIC_TLS_KEY` | Yes (daemon) | — | Path to Controller server TLS private key PEM. |
| `FABRIC_CA_CERT` | Yes (daemon) | — | Path to CA certificate PEM used to verify and sign Worker client certificates. |
| `FABRIC_CA_KEY` | Yes (daemon) | — | Path to CA private key PEM for signing Worker enrollment CSRs. |
| `FABRIC_CALLERS_FILE` | Yes (daemon) | — | Path to `callers.json` (hot-reloaded automatically on file change). |
| `FABRIC_ARTIFACT_DIR` | Optional | *(disabled)* | Persistent volume directory for workspace snapshot blobs, staging files, and artifacts. Required for snapshots, artifacts, and `verify-storage`. |
| `FABRIC_STORAGE_BUDGET_BYTES` | Optional | Store default | Global artifact volume byte budget. |
| `FABRIC_SUBJECT_QUOTA_BYTES` | Optional | Store default | Per-`(owner, subject)` storage byte quota. |
| `FABRIC_UPLOAD_SESSION_TTL` | Optional | `1h` | Expiration duration for open workspace upload sessions. |
| `FABRIC_SNAPSHOT_TTL` | Optional | `24h` | Retention duration for committed snapshots (active/paused jobs pin snapshots). |
| `FABRIC_ARTIFACT_TTL` | Optional | `24h` | Retention duration for committed artifacts (`410 EXPIRED` past deadline). |
| `FABRIC_AUDIT_RETENTION` | Optional | `720h` (30d) | Retention window for audit events, expired closed sessions, and old service health events. |

### Worker (`cmd/worker`)

| Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `FABRIC_CONTROLLER_URL` | Yes (`enroll`/`start`) | — | Controller HTTPS origin (e.g. `https://127.0.0.1:8443`). |
| `FABRIC_GRPC_ADDRESS` | Yes (`start`) | — | Controller mTLS gRPC `host:port` (e.g. `127.0.0.1:8444`). |
| `FABRIC_TRUSTED_CA` | Yes (`enroll`/`start`) | — | Path to Controller public CA PEM. |
| `FABRIC_DEVICE_NAME` | Yes (`enroll`) | — | Display name (`^[A-Za-z0-9][A-Za-z0-9 _.-]{0,63}$`). |
| `FABRIC_WORKER_STATE` | Optional | OS default `worker` dir | Absolute local fixed-drive path for mTLS identity, journals, `status.json`, `pause`, `stop`, and `policy.json`. |
| `FABRIC_DEMO_WORKSPACE` | Yes (`start`) | — | Absolute path to the isolated job workspace directory (`demo`). |
| `FABRIC_SUM_EXECUTABLE` | Yes (`start`) | — | Absolute path to preinstalled `sum` executable. |
| `FABRIC_ALLOW_OWNER_EXEC` | Optional | `false` (`true` via `fabric up` / `compose.yaml` / `fabric init worker`) | Set `true` to allow non-delegated owner `exec` jobs (`fabric run -- <command>`) in a credential-scrubbed direct-`argv` process. |
| `FABRIC_AUTO_ENROLL_TOKEN_FILE` | Optional | *(none)* | Internal bootstrap token file consumed once on first start when `identity.json` is absent (used by `compose.yaml`). |
| `FABRIC_IDLE_ONLY` | Optional | `false` | Set `true` to enable Windows owner-idle admission (reserves 1 CPU when `> 1` and 512 MiB RAM). |
| `FABRIC_IDLE_THRESHOLD` | Optional | `5m` | Continuous idle duration before admitting work (`1s`–`24h`). |
| `FABRIC_GPU_EXECUTABLE` | Optional | *(disabled / unverified)* | Experimental path to `gpu_demo.exe` (excluded from release bundles and launch claims pending physical NVIDIA verification). |
| `FABRIC_BATCH_EXECUTABLE` | Optional | *(disabled)* | Absolute path to cooperative-checkpoint `batch.exe`. |
| `FABRIC_INVENTORY_EXECUTABLE` | Optional | *(disabled)* | Absolute path to workspace snapshot `inventory.exe`. |
| `FABRIC_GOTEST_IMAGE` | Optional | *(disabled)* | Immutable digest-pinned Go image (`repo@sha256:...` or `sha256:...`) for offline `go-test` container profile. |
| `FABRIC_WATCHDOG_EXECUTABLE` | Required with `FABRIC_GOTEST_IMAGE` | — | Absolute path to static Linux ELF `watchdog` binary. |
| `FABRIC_DOCKER_BIN` | Optional | `docker` | Path to Docker CLI executable. |
| `FABRIC_GOTEST_MAX_CPU` | Optional | `2` | Max CPU cores for `go-test` containers. |
| `FABRIC_GOTEST_MAX_MEMORY_MIB` | Optional | `1024` | Max RAM (MiB) for `go-test` containers (must exceed `tmp + cache`). |
| `FABRIC_GOTEST_MAX_PIDS` | Optional | `128` | Max PIDs (`--pids-limit`) for `go-test` containers. |
| `FABRIC_GOTEST_TMP_MIB` | Optional | `128` | Bounded `/tmp` `tmpfs` size (MiB). |
| `FABRIC_GOTEST_CACHE_MIB` | Optional | `256` | Bounded `/cache/go-build` `tmpfs` size (MiB). |
| `FABRIC_GOTEST_MAX_TIMEOUT` | Optional | `120` | Max execution timeout (seconds, `1..300`) for `go-test`. |
| `FABRIC_SERVICE_POLICY` | Optional | `DISABLED` | Private service admission policy: `DISABLED`, `ON_DEMAND`, or `ALWAYS_ON` (`ALWAYS_ON` rejected when `FABRIC_IDLE_ONLY=true`). |
| `FABRIC_SERVICE_DEMO_IMAGE` | Optional | *(disabled)* | Immutable digest-pinned `service-demo` image for private services. |
| `FABRIC_SERVICE_MAX_CPU` | Optional | `2` | Total CPU cores reservable by private services on this Worker. |
| `FABRIC_SERVICE_MAX_MEMORY_MIB` | Optional | `512` | Total RAM (MiB) reservable by private services on this Worker. |
| `FABRIC_SERVICE_PORT_START` | Optional | `19100` | Start of approved loopback port range (`1024..65535`). |
| `FABRIC_SERVICE_PORT_END` | Optional | `19199` | End of approved loopback port range (`>= port_start`). |
| `FABRIC_SERVICE_TOKEN_FILE` | Optional | *(none)* | Worker-local file holding optional bearer token for `service-demo` (never sent to Controller or MCP). |

### CLI, Dashboard, Tray, MCP & Tests

| Variable | Consumer(s) | Description |
| --- | --- | --- |
| `FABRIC_CONTROLLER_URL` | `fabric`, `fabric-dashboard`, `fabric-bench` | Controller HTTPS origin (falls back to `client.json`). |
| `FABRIC_TRUSTED_CA` | `fabric`, `fabric-dashboard`, `fabric-bench` | Controller CA PEM path (falls back to `client.json`). |
| `FABRIC_CALLER_TOKEN_FILE` | `fabric`, `fabric-dashboard`, `fabric-bench` | Private file holding owner bearer token (preferred; re-read per request by Dashboard). |
| `FABRIC_CALLER_TOKEN` | `fabric`, `fabric-dashboard` | Fallback inline bearer token (avoid in shell history). |
| `FABRIC_CLI_STATE` | `fabric`, `fabric-dashboard` | CLI state directory (`client.json` profile & submission journal). |
| `FABRIC_DASHBOARD_LISTEN` | `fabric-dashboard` | Default `--listen` loopback address (`127.0.0.1:18080`). |
| `FABRIC_DASHBOARD_URL` | `fabric-tray` | Default `--dashboard-url` loopback URL (`http://127.0.0.1:18080`). |
| `FABRIC_MCP_CONFIG` | `fabric-mcp` | Path to out-of-repo MCP JSON configuration file. |
| `FABRIC_TEST_DATABASE_URL` | `go test` | Disposable PostgreSQL 17 URL for integration/E2E tests (tests isolate in temporary schemas and skip when unset). |

---

## 4. Caller Authentication (`callers.json`) & Scopes

The Controller loads `FABRIC_CALLERS_FILE` as a strict JSON array (unknown fields rejected) and hot-reloads changes automatically without restarting. Each entry hashes the exact bearer token with lowercase hex SHA-256 (`sha256`). Setting `"revoked": true` or removing an entry revokes access immediately.

### Example `callers.json` (Owner + Delegated Agent)

```json
[
  {
    "owner": "local-owner",
    "subject": "owner-cli",
    "type": "static",
    "sha256": "<64-hex-sha256-of-owner-token>",
    "scopes": [
      "devices:read",
      "jobs:submit",
      "jobs:read",
      "jobs:control",
      "jobs:admin",
      "workspaces:write",
      "workspaces:read",
      "artifacts:read",
      "profiles:run",
      "approvals:decide",
      "sessions:read",
      "sessions:admin",
      "services:read",
      "services:manage",
      "monitoring:read",
      "audit:read"
    ]
  },
  {
    "owner": "local-owner",
    "subject": "claude-agent",
    "type": "delegated",
    "sha256": "<64-hex-sha256-of-agent-token>",
    "scopes": [
      "devices:read",
      "workspaces:write",
      "workspaces:read",
      "jobs:submit",
      "jobs:read",
      "jobs:control",
      "artifacts:read",
      "profiles:run",
      "approvals:request",
      "sessions:write",
      "sessions:read",
      "services:read"
    ],
    "delegation": {
      "allowed_projects": ["calc-demo"],
      "allowed_services": ["demo-api"],
      "preapproved_profiles": ["go-test", "batch"],
      "requestable_profiles": ["gpu_demo"],
      "prohibited_profiles": [],
      "max_cpu_cores": 2,
      "max_memory_mib": 1024,
      "max_timeout_seconds": 120
    }
  }
]
```

### Complete Caller Scope Table (18 Scopes)

| Scope | Delegated Allowed? | Grants |
| --- | --- | --- |
| `devices:read` | Yes | `GET /v1/devices` (owner's registered devices, capabilities, reservations). |
| `jobs:submit` | Yes | `POST /v1/jobs` (submit work within caller/delegation policy). |
| `jobs:read` | Yes | `GET /v1/jobs`, `GET /v1/jobs/{id}` (own `(owner, subject)` jobs). |
| `jobs:control` | Yes | `POST /v1/jobs/{id}/pause`, `/resume`, `/cancel` (own jobs; cannot override owner admin-pause hold). |
| `jobs:admin` | **No (Owner only)** | Owner-wide `GET /v1/jobs?subject=all`, full job output & artifact reads across subjects, emergency pause/resume/cancel across delegated agents (sets admin-pause hold). |
| `workspaces:write` | Yes | `POST/GET/DELETE /v1/workspace-uploads*`, `PATCH .../blobs/{digest}`, `POST .../commit`. |
| `workspaces:read` | Yes | `GET /v1/snapshots/{id}` (own subject snapshots). |
| `artifacts:read` | Yes | `GET /v1/jobs/{id}/artifacts*` (metadata + resumable HTTP `Range` content reads). |
| `profiles:run` | Yes | Execute container/workloads (`allowed_profiles` for static; explicit `preapproved_profiles` for delegated). |
| `approvals:request` | Yes | `POST /v1/approvals`, `GET /v1/approvals/{id}` (caller-scoped approval requests for `requestable_profiles`). |
| `approvals:decide` | **No (Owner only)** | `GET /v1/approvals`, `POST /v1/approvals/{id}/decision`, `POST /v1/approvals/{id}/revoke`. |
| `sessions:write` | Yes | `POST/PATCH /v1/agent-sessions*`, `.../close`, `.../usage` (own subject; max 20 active/idle sessions). |
| `sessions:read` | Yes | `GET /v1/agent-sessions*` (own subject). |
| `sessions:admin` | **No (Owner only)** | Owner-wide session listing (`subject=all`), inspection, and forced `close` of any agent session. |
| `services:read` | Yes | `GET /v1/services*` (all owner services for static; `delegation.allowed_services` only with redacted diagnostics for delegated). |
| `services:manage` | **No (Owner only)** | `POST /v1/services`, `POST /v1/services/{id}/stop`, `POST /v1/services/{id}/start`. |
| `monitoring:read` | **No (Owner only)** | `GET /v1/monitoring/summary`, `GET /v1/monitoring/jobs/{id}/timeline`, owner-wide job/session read inspection (outputs withheld without `jobs:admin`). |
| `audit:read` | **No (Owner only)** | `GET /v1/audit-events`, plus read-only monitoring and owner-wide job/session inspection (outputs withheld without `jobs:admin`). |

---

## 5. CLI Exit Codes (`cmd/fabric`)

| Exit Code | Meaning | Typical HTTP / Client Condition |
| --- | --- | --- |
| `0` | Success | `200`, `201`, or successful local command. |
| `1` | Local configuration or unexpected error | Unreadable file, local state error, or unexpected `5xx`. |
| `2` | Invalid arguments or payload | Usage error, `400 INVALID_ARGUMENT`, `413`, `415`. |
| `3` | Authentication or authorization failure | `401 UNAUTHENTICATED`, `403 FORBIDDEN` / `APPROVAL_REQUIRED`. |
| `4` | Resource not found | `404 NOT_FOUND` (unknown or foreign-subject ID). |
| `5` | Conflict or expired resource | `409 IDEMPOTENCY_CONFLICT` / `STATE_CONFLICT`, `410 EXPIRED`. |
| `6` | Transient unavailability / lost response | `503 UNAVAILABLE` or transport drop (safe to retry with saved `submission-key`). |
