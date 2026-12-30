# Step 18 · Python and TypeScript SDKs

**Status — Verified (2026-12-31).** Governed by [ADR-014](../adr/0014-python-and-typescript-sdks.md). Depends on [Step 16](controller-step-16.md) (Phase 5 `client.json` profile and owner-ACL token file conventions) and consumes the existing `OpenAPI v1.8.0` Controller API. Zero PostgreSQL migration, zero `worker.proto` changes, and zero Oracle Controller redeploy are required. This is the second of three plans in [Phase 6](../phase-6.md); [Step 17](controller-step-17.md) delivers native Linux Worker job execution, and [Step 19](controller-step-19.md) adds cross-device checkpoint migration and agent replay/evaluation.

**Verified local toolchain (Windows 11 AMD64 host).**
- **Python:** `Python 3.10.0`, `pip 26.1.2`, stdlib `unittest`, `http.client`, `ssl`, `hashlib`, `json`, `pathlib`, `venv`. Because `pytest` is not pre-installed globally on this host, the Python SDK (`sdk/python/`) MUST have **zero mandatory third-party runtime dependencies** and pass completely via `python -m unittest discover` out of the box, while remaining 100% compatible with `pytest` and `pip install -e .` in virtual environments.
- **TypeScript / Node:** `Node v24.13.0`, `npm 11.6.2`. The TypeScript SDK (`sdk/typescript/`) targets strict ESM TypeScript (`"strict": true`, `"noUncheckedIndexedAccess": true`, matching `apps/dashboard/`'s TypeScript `^5.8.3` + Vitest `^3.1.4` dev toolchain) with **zero third-party runtime dependencies** (`"dependencies": {}`), using Node 24's built-in `node:https` / `node:crypto` / `node:fs` (or `undici` TLS dispatcher where appropriate) so per-client custom CA pinning works cleanly across multiple in-process clients without mutating global `NODE_EXTRA_CA_CERTS`.

**Scope guardrails (per [product.md](../product.md), [architecture.md](../architecture.md), [profile.go](../../internal/client/profile.go), and [ADR-004](../adr/0004-cooperative-checkpoint-and-resume.md)).**
- **Strict HTTPS + pinned CA trust (fail closed):** both SDKs reject non-`https://` Controller URLs, reject URLs containing userinfo/paths/query/fragments (matching `ValidateControllerOrigin`), enforce certificate verification against the pinned CA bundle, and NEVER expose an `insecure_skip_verify` / `rejectUnauthorized: false` bypass.
- **Zero credential leakage:** bearer tokens are read from `FABRIC_CALLER_TOKEN_FILE` / `client.json`'s `token_file` (with live reload on each request or mtime change so rotated tokens work in long-running processes) or `FABRIC_CALLER_TOKEN`, kept strictly out of `repr`/`str`/`JSON.stringify`/inspect/exception messages/debug logs, and never stored inside `client.json`.
- **Exact Step 16 `client.json` profile contract:** `from_profile()` / `fromProfile()` enforces `version == 1`, `<= 8 KiB`, absolute `trusted_ca` and `token_file` paths, and rejects unknown fields (including any accidentally embedded `token` or secret key).
- **Verified workspace & artifact integrity:** snapshot uploads enforce Compute Fabric's canonical POSIX relative path rules and secret/VCS denylist (rejecting `..`, symlinks, `.git`, `.env`, private keys, and oversized payloads before network transfer); artifact downloads stream atomically and verify exact `size` and `SHA-256` against `ArtifactRef`, deleting partial/corrupt files on mismatch.
- **Explicit error taxonomy:** Controller HTTP errors (`401 UNAUTHENTICATED`, `403 FORBIDDEN`, `403 APPROVAL_REQUIRED`, `404 NOT_FOUND`, `409 STATE_CONFLICT`, `409 IDEMPOTENCY_CONFLICT`, `400 INVALID_ARGUMENT`, `503 UNAVAILABLE`) map to typed exception/error classes carrying `code`, `status`, `request_id`, `trace_id`, and `retryable` (never auto-retrying `400`/`401`/`403`/`409`).

**Goal.** Deliver clean, idiomatic, strictly typed **Python (`sdk/python/`)** and **TypeScript (`sdk/typescript/`)** SDKs covering the full `OpenAPI v1.8.0` surface — plus a cross-language-verified Python cooperative checkpoint helper (`compute_fabric.checkpoint`) — verified by both fast offline unit tests and live end-to-end tests against a real local Controller + disposable PostgreSQL 17 + enrolled Worker.

**First milestone.** From a fresh Python script (`examples/sum_job.py`) and a TypeScript test (`sdk/typescript/tests/e2e.live.test.ts`), connect via `from_profile()` / `fromProfile()` using a Step 16 `client.json` + pinned CA + ACL token file, discover devices, submit a `sum` job with idempotency replay verification, upload a workspace snapshot for `inventory`, download and SHA-256-verify `inventory.json`, pause/resume a `batch` job, and inspect monitoring summary without ever logging a token.

## 18.1 Define SDK contracts, error taxonomy, and checkpoint interop (`ADR-014`)

- [x] Draft [ADR-014](../adr/0014-python-and-typescript-sdks.md) (`docs/adr/0014-python-and-typescript-sdks.md`) covering:
  - Package layout (`sdk/python/compute_fabric/`, `sdk/typescript/src/`), zero-mandatory-runtime-dependency transport architecture (Python stdlib `http.client`/`ssl`; Node 24 built-in `node:https` with per-client `https.Agent({ ca, rejectUnauthorized: true })` and `AbortSignal` timeouts), and TLS/profile/token-reload security invariants.
  - Typed `OpenAPI v1.8.0` operation coverage matrix across both SDKs:

| Domain | `OpenAPI v1.8.0` endpoints | Python (`Client`) | TypeScript (`FabricClient`) |
| --- | --- | --- | --- |
| Auth & config | `client.json` + `token` file / env | `Client.from_env()`, `Client.from_profile()` | `FabricClient.fromEnv()`, `FabricClient.fromProfile()` |
| Devices | `GET /v1/devices` | `list_devices()` | `listDevices()` |
| Jobs | `POST/GET /v1/jobs`, `GET /v1/jobs/{id}`, `POST /v1/jobs/{id}/{pause,resume,cancel}` | `submit_job`, `list_jobs`, `get_job`, `wait_job`, `pause_job`, `resume_job`, `cancel_job` | `submitJob`, `listJobs`, `getJob`, `waitJob`, `pauseJob`, `resumeJob`, `cancelJob` |
| Workspaces & Artifacts | `POST /v1/workspace-uploads`, `PATCH .../blobs/{digest}`, `POST .../commit`, `GET /v1/jobs/{id}/artifacts`, `GET .../content` | `upload_snapshot`, `list_artifacts`, `download_artifact` | `uploadSnapshot`, `listArtifacts`, `downloadArtifact` |
| Approvals | `POST/GET /v1/approvals*`, `POST /v1/approvals/{id}/decision`, `POST /v1/approvals/{id}/revoke` | `request_approval`, `list_approvals`, `get_approval`, `approve_approval`, `deny_approval`, `revoke_approval` | `requestApproval`, `listApprovals`, `getApproval`, `approveApproval`, `denyApproval`, `revokeApproval` |
| Sessions & Usage | `POST/GET/PATCH /v1/agent-sessions*`, `POST .../usage`, `POST .../close` | `create_session`, `list_sessions`, `get_session`, `update_session`, `record_session_usage`, `close_session` | `createSession`, `listSessions`, `getSession`, `updateSession`, `recordSessionUsage`, `closeSession` |
| Private Services | `GET/POST /v1/services*`, `POST .../stop`, `POST .../start`, `GET .../events` | `list_services`, `get_service`, `deploy_service`, `stop_service`, `start_service`, `list_service_events` | `listServices`, `getService`, `deployService`, `stopService`, `startService`, `listServiceEvents` |
| Monitoring & Audit | `GET /v1/monitoring/summary`, `GET /v1/monitoring/jobs/{id}/timeline`, `GET /v1/audit-events` | `monitoring_summary`, `job_timeline`, `list_audit_events` | `getMonitoringSummary`, `getJobTimeline`, `listAuditEvents` |

  - Structured error hierarchy (`FabricError` base with typed subclasses for `AuthenticationError`, `ForbiddenError`, `ApprovalRequiredError`, `NotFoundError`, `StateConflictError`, `IdempotencyConflictError`, `ValidationError`, `ServiceUnavailableError`, `IntegrityError`).
  - Python Cooperative Checkpoint SDK (`compute_fabric.checkpoint`) wire compatibility with [checkpoint.go](../../internal/checkpoint/checkpoint.go) (`FormatVersion=1`, `RuntimeVersion=1`, `ExitCodeCheckpointed=75`, canonical manifest JSON, immutable segment naming, `checkpoint.request` polling, atomic write-through + `fsync` + `os.replace`, symlink/traversal rejection).

**Exit check.** `ADR-014` covers every security guardrail and maps cleanly onto `api/v1/openapi.yaml` (`v1.8.0`); `tests/contracts/validate_step1.py` passes with zero broken links.

## 18.2 Implement Python SDK (`sdk/python/`)

- [x] Create `sdk/python/pyproject.toml` (PEP 621 metadata, `requires-python = ">=3.10"`, zero runtime dependencies, optional `dev = ["pytest>=8.0"]`) and package modules under `sdk/python/compute_fabric/`:
  - `config.py`: `ClientConfig`, `from_env()`, `from_profile(profile_dir=None)` resolving `FABRIC_CLI_STATE` or OS default config dir (`%LOCALAPPDATA%\ComputeFabric\cli` on Windows, `$XDG_CONFIG_HOME/ComputeFabric/cli` on Linux, `~/Library/Application Support/ComputeFabric/cli` on macOS), strict `https://` origin check, `client.json` unknown-field & `8 KiB` cap rejection, CA PEM validation, and live token-file reload.
  - `errors.py`: typed error hierarchy with redacted `str`/`repr` ensuring tokens and auth headers are never surfaced.
  - `models.py`: frozen `@dataclass` typed models (`Device`, `Job`, `JobSummary`, `JobList`, `CheckpointRef`, `ArtifactRef`, `SnapshotUploadResult`, `Approval`, `AgentSession`, `Service`, `MonitoringSummary`, `JobTimeline`, `AuditEvent`) with forward-compatible unknown-field tolerance on server responses.
  - `transport.py`: stdlib HTTPS client (`http.client.HTTPSConnection` + pinned `ssl.SSLContext(PROTOCOL_TLS_CLIENT)` with `load_verify_locations(cafile=...)` and `check_hostname = True`), per-request timeout, automatic `X-Fabric-Trace-Id` generation (`tr_<16-hex>`), bounded response cap, and explicit idempotency key forwarding.
  - `snapshots.py` & `artifacts.py`: canonical POSIX workspace walker (rejecting symlinks, `..`, `.git`, `.env*`, `*.pem`/`*.key`, oversized files), resumable `32 KiB`–`256 KiB` chunked blob upload skipping server-reported existing blobs, and Range-resumable artifact download writing atomically to temp file + SHA-256 verification before `os.replace`.
  - `client.py`: high-level `Client` (context-manager supported, safe `__repr__`) exposing all `OpenAPI v1.8.0` methods plus `wait_job(job_id, poll_interval=1.0, timeout=None, stop_on_paused=False)`.
  - `checkpoint.py`: `CheckpointHelper` implementing Compute Fabric's cooperative checkpoint contract (`open()`, `should_checkpoint()`, `record_segment()`, `save_checkpoint()`, `complete()`, `verify_manifest()`, `EXIT_CODE_CHECKPOINTED = 75`) with atomic `fsync` + `os.replace` and strict symlink/traversal protection matching [checkpoint.go](../../internal/checkpoint/checkpoint.go) and [helper.go](../../internal/checkpoint/helper.go).
- [x] Add runnable example scripts in `sdk/python/examples/`:
  - `sum_job.py`: connects via `Client.from_profile()` (or `from_env()`), lists devices, submits `sum 1 100`, waits for completion, and prints structured output.
  - `checkpoint_batch.py`: demonstrates a Python batch processor using `compute_fabric.checkpoint.CheckpointHelper` to save verified progress when `checkpoint.request` appears and resume cleanly on restart with `0` missing / `0` duplicate records.

**Exit check.** `python -m unittest discover -s sdk/python/tests -v` passes with zero external packages installed; `compute_fabric.checkpoint` manifests and segments pass a cross-language Go `checkpoint.VerifyManifest` interop test and vice versa.

## 18.3 Implement TypeScript SDK (`sdk/typescript/`)

- [x] Create `sdk/typescript/package.json` (`"type": "module"`, `"dependencies": {}`, `devDependencies`: `typescript`, `vitest`, `@types/node`), `tsconfig.json` (`strict: true`, `noUncheckedIndexedAccess: true`, `declaration: true`, `outDir: "dist"`), and `vitest.config.ts`.
- [x] Implement strictly typed modules under `sdk/typescript/src/`:
  - `config.ts`: `FabricClient.fromEnv()` and `FabricClient.fromProfile(profileDir?)` enforcing strict `https://` origin validation, `client.json` unknown-field & `8 KiB` rejection, absolute `trusted_ca`/`token_file` checks, and live token-file reload on each request.
  - `errors.ts`: typed error class hierarchy (`FabricError` + `AuthenticationError`, `ForbiddenError`, `ApprovalRequiredError`, `NotFoundError`, `StateConflictError`, `IdempotencyConflictError`, `ValidationError`, `ServiceUnavailableError`, `IntegrityError`) with custom `toJSON()` and `Symbol.for("nodejs.util.inspect.custom")` guaranteeing zero bearer token leakage.
  - `types.ts`: complete TypeScript interfaces & literal union types mirroring `OpenAPI v1.8.0` (`JobState`, `AttemptState`, `PauseReason`, `ServiceState`, `Device`, `SubmitJobRequest`, `Job`, `JobList`, `SnapshotUploadResult`, `ArtifactRef`, `Approval`, `AgentSession`, `Service`, `MonitoringSummary`, `JobTimeline`, `AuditEvent`).
  - `transport.ts`: zero-dependency Node 24 `node:https` transport with per-client `https.Agent({ ca, rejectUnauthorized: true })` (never mutating global TLS env vars), `AbortSignal` timeouts, automatic `X-Fabric-Trace-Id`, and bounded response/stream handling.
  - `snapshots.ts` & `artifacts.ts`: canonical POSIX workspace scanner with secret/symlink/traversal denylist, resumable chunked blob uploads reusing existing blobs, and Range-resumable streaming artifact downloads with `node:crypto` SHA-256 verification and atomic temp-file rename.
  - `client.ts` & `index.ts`: `FabricClient` exposing every `OpenAPI v1.8.0` operation, `waitJob(...)`, idempotency key helpers, and safe non-enumerable token storage.
- [x] Add runnable example `sdk/typescript/examples/sum-job.ts`.

**Exit check.** In `sdk/typescript/`: `npm ci` (or `npm install`), `npm audit --omit=dev` (`0` vulnerabilities), `npm run typecheck`, `npm run build`, and `npm test` (Vitest) all pass cleanly on Node `v24.13.0`.

## 18.4 Cross-language interop and live Controller E2E verification

- [x] Add a Go↔Python cooperative checkpoint interoperability test (run under `go test ./internal/checkpoint/...` or a dedicated verification test invoking `python`):
  - Python `compute_fabric.checkpoint` writes a checkpoint at record `4500/10000` -> Go `checkpoint.VerifyManifest` verifies it with 0 errors -> Go `checkpoint.Open` resumes `4501..10000` -> `VerifyFinalOutput` matches `BatchReferenceDigest(10000)`.
  - Go `checkpoint.Helper` writes a checkpoint at record `3000/10000` -> Python `CheckpointHelper` verifies and restores `3001..10000` -> final output matches `BatchReferenceDigest(10000)` with `0` missing / `0` duplicate records.
- [x] Run live end-to-end tests for **both** SDKs against a real local Controller + disposable PostgreSQL 17.5 + enrolled local Windows Worker (using Step 16's `client.json` + pinned self-signed CA + ACL token file):
  - **Python E2E (`sdk/python/tests/test_e2e_live.py`, `FABRIC_E2E_LIVE=1`):** `from_profile()` auth, `list_devices`, `sum 1 100 -> 5050` + idempotency replay (`replayed=True`) + `IdempotencyConflictError` (`409`) on changed body, `inventory` snapshot upload + verified `download_artifact` SHA-256 check, `batch` pause -> checkpoint -> resume -> `SUCCEEDED`, `create_session`/`update_session`/`close_session`, `monitoring_summary`, `ForbiddenError` (`403`) on unauthorized delegated scope, and live token-file rotation reload without recreating `Client`.
  - **TypeScript E2E (`sdk/typescript/tests/e2e.live.test.ts`, `FABRIC_E2E_LIVE=1`):** `fromProfile()` auth with pinned CA (plus negative test proving wrong CA fails TLS verification!), `listDevices`, `submitJob`/`waitJob` (`sum 1 100 -> 5050`) + `IdempotencyConflictError`, `uploadSnapshot` + `inventory` + verified `downloadArtifact`, `batch` pause/resume, `createSession`/`closeSession`, `getMonitoringSummary`, `ForbiddenError` on unauthorized scope, and live token-file rotation reload.

**Exit check.** Both Python and TypeScript live E2E suites pass end-to-end against real local Controller + disposable PostgreSQL 17 + enrolled Worker with zero leaked tokens, zero residual processes, and clean temporary PostgreSQL teardown.

## 18.5 Acceptance and verification

| Acceptance case | Passing evidence |
| --- | --- |
| `PythonSDKUnitAndZeroDep` | `python -m unittest discover -s sdk/python/tests -v` passes on stock Python 3.10.0 with zero third-party packages; covers config/profile validation, TLS pinning, error taxonomy, snapshots/artifacts, and `compute_fabric.checkpoint` |
| `TypeScriptSDKStrictAndZeroRuntimeDep` | `sdk/typescript`: `npm run typecheck`, `npm run build`, `npm test` (Vitest), and `npm audit --omit=dev` (`0` vulns, `"dependencies": {}`) all pass on Node `v24.13.0` |
| `ProfileTLSAndSecretRedaction` | Both SDKs load Step 16 `client.json`, reject `http://` URLs and unknown/secret profile fields, reject untrusted CAs, hot-reload rotated token files, and leak `0` bearer tokens in `repr`/inspect/errors/logs |
| `CrossLanguageCheckpointInterop` | Automated Go ↔ Python test confirms checkpoints produced by Python `compute_fabric.checkpoint` resume cleanly in Go `internal/checkpoint` and vice versa with `0` missing / `0` duplicate records |
| `LiveControllerE2EBothSDKs` | Both Python and TypeScript E2E tests pass live against local Controller + disposable PG17 + enrolled Worker across `devices`, `sum`, `inventory` (snapshot + SHA-256 artifact), `batch` (pause/resume), `sessions`, `monitoring`, and `403`/`409` error paths |

- [x] Run `gofmt -l .`, `go build ./...`, `go vet ./...`, `go test ./...`, `python -m unittest discover -s sdk/python/tests -v`, `sdk/typescript` (`typecheck`, `test`, `build`), `tests/contracts/validate_step1.py`, and the live local PG17 E2E run for both SDKs.
- [x] Update [interfaces.md](../interfaces.md), [quickstart.md](../quickstart.md), [README.md](../../README.md), and [roadmap.md](../roadmap.md) with Python & TypeScript SDK usage and verification records.

## Verification record (2026-12-31)

- **Python SDK (`sdk/python/`, `Python 3.10.0`, zero runtime dependencies):**
  - Offline unit tests (`python -m unittest discover -s sdk/python/tests -v`): `12/12` passed (`1` live E2E skipped when `FABRIC_E2E_LIVE` unset) — covers Step 16 `client.json` validation (rejecting `http://`, embedded `token`/unknown fields, oversized `> 8 KiB`, relative paths, invalid PEM), live token-file reload, zero-secret redaction in `repr`/`str`/errors, full HTTP error taxonomy (`401`/`403`/`APPROVAL_REQUIRED`/`404`/`409` state & idempotency/`400`/`422`/`503`), canonical snapshot exclusions & chunked uploads, Range-chunked SHA-256-verified artifact downloads (deleting corrupt temps), and `compute_fabric.checkpoint`.
  - Cross-language checkpoint interop (`go test -v ./internal/checkpoint -run TestGoPythonCheckpointInterop`): `PythonToGo` (`4500/10000` checkpoint written by Python, verified & resumed by Go) and `GoToPython` (`3000/10000` checkpoint written by Go, verified & resumed by Python) both passed with exact `BatchReferenceDigest(10000)` (`212d800df4aa99af9f2399a6817d080fd2fec920f8d6d83e804626926a9aba60`), `0` missing / `0` duplicate records.
- **TypeScript SDK (`sdk/typescript/`, `Node v24.13.0`, `npm 11.6.2`, `"dependencies": {}`):**
  - `npm audit --omit=dev`: `0` vulnerabilities.
  - `npm run typecheck` (`tsc --noEmit`, `strict: true`, `noUncheckedIndexedAccess: true`) and `npm run build` (`tsc`) passed cleanly.
  - Offline Vitest (`npm test`): `8/8` passed (`1` live E2E skipped when `FABRIC_E2E_LIVE` unset).
- **Live local Controller + disposable PostgreSQL 17.5 + enrolled Windows Worker (`W1`) E2E:**
  - **Python (`test_e2e_live.py`, `13/13` passed in `44.74 s`) + `examples/sum_job.py` (`J4 SUCCEEDED -> 5050`):** verified `Client.from_profile()` against Step 16 `client.json` + pinned self-signed CA + ACL token file, `list_devices()`, `sum 1 100 -> 5050` + idempotency replay (`replayed=True`) + `409 IdempotencyConflictError`, `upload_snapshot` (`.env` excluded) + `inventory` + SHA-256-verified `download_artifact` (`inventory.json`), `batch 500000` mid-run `pause_job` -> `PAUSED` + checkpoint -> `resume_job` -> `SUCCEEDED`, `create_session`/`update_session`/`record_session_usage`/`close_session`, `monitoring_summary`, `403 ForbiddenError` on read-only caller, and live token-file rotation reload.
  - **TypeScript (`e2e.live.test.ts`, `9/9` passed in `44.68 s`):** verified negative wrong-CA TLS rejection (`ServiceUnavailableError` / `TLS_ERROR` via per-client `https.Agent`), `FabricClient.fromProfile()`, `listDevices()`, `submitJob`/`waitJob` (`sum 1 100 -> 5050`) + replay + `409 IdempotencyConflictError`, `uploadSnapshot` + `inventory` + SHA-256-verified `downloadArtifact`, `batch 500000` pause/resume -> `SUCCEEDED`, `createSession`/`closeSession`, `getMonitoringSummary`, `403 ForbiddenError`, and live token-file rotation reload.
  - Temporary Worker, Controller, PostgreSQL 17 cluster, and temp directory removed cleanly with zero residual processes.

**Completion.** Developers and custom agents can drive Compute Fabric natively from Python and TypeScript with strict TLS, Step 16 profile ergonomics, verified transfers, and cooperative Python checkpointing. [Step 19](controller-step-19.md) builds cross-device checkpoint migration and deterministic replay/evaluation on top of the multi-OS Worker and SDK stack.
