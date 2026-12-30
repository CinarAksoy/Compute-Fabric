# ADR-014: Python and TypeScript SDKs over OpenAPI v1.8.0

- **Status:** Accepted (Step 18)
- **Date:** 2026-12-31
- **Supersedes / extends:** Extends [ADR-004](0004-cooperative-checkpoint-and-resume.md), [ADR-005](0005-workspace-snapshots-and-artifacts.md), [ADR-007](0007-mcp-server-and-delegated-permissions.md), [ADR-009](0009-agent-sessions-monitoring-and-dispatch.md), [ADR-010](0010-private-service-registry-and-health.md), and [ADR-011](0011-owner-web-dashboard-and-bff.md).

## Context

Through Step 17, Compute Fabric exposes its `OpenAPI v1.8.0` control plane via the Go CLI (`cmd/fabric`), the local MCP server (`cmd/fabric-mcp`), the loopback Owner Web Dashboard (`cmd/fabric-dashboard`), and internal Go [`AgentClient`](../../internal/client/agent.go). [product.md](../product.md) and [architecture.md](../architecture.md) designate Python and TypeScript as first-class developer and custom-agent SDK surfaces so applications can submit jobs, stream verified workspace snapshots/artifacts, manage durable agent sessions and private services, and write cooperatively checkpointing Python workloads without shelling out to `fabric`.

Step 18 builds both SDKs under four strict constraints:
1. **Zero schema or protocol breakage:** Both SDKs consume the existing `OpenAPI v1.8.0` Controller surface (`schema 8`, zero DB migration, zero `worker.proto` change, no Oracle Controller redeploy).
2. **Zero mandatory third-party runtime dependencies:** `sdk/python/` uses Python 3.10+ stdlib (`http.client`, `ssl`, `hashlib`, `json`, `pathlib`, `dataclasses`, `unittest`), passing `python -m unittest discover` with zero third-party packages installed while supporting `pip install -e .` and `pytest`. `sdk/typescript/` uses strict ESM TypeScript (`"strict": true`, `"noUncheckedIndexedAccess": true`) over Node 24 built-in `node:https`, `node:crypto`, `node:fs`, `node:path` (`"dependencies": {}`).
3. **Fail-closed TLS, exact Step 16 `client.json` validation, and zero secret leakage:** Both SDKs enforce strict `https://` origin validation matching [`ValidateControllerOrigin`](../../internal/client/profile.go), per-client pinned CA verification with no `insecure_skip_verify` / `rejectUnauthorized: false` escape hatch, live token-file reload on every request, and redacted `repr`/`str`/`toJSON`/`util.inspect`/error output.
4. **Cross-language cooperative checkpoint compatibility:** `compute_fabric.checkpoint` writes and verifies the exact byte-for-byte manifest and immutable segment wire format consumed by Go's [`internal/checkpoint`](../../internal/checkpoint/checkpoint.go).

## Decision

### 1. Package layout and zero-dependency transport

- **Python (`sdk/python/`):** `pyproject.toml` + `compute_fabric/{__init__,config,errors,models,transport,snapshots,artifacts,client,checkpoint}.py` + `examples/{sum_job,checkpoint_batch}.py` + `tests/`.
  - `transport.py` builds a dedicated `ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)` per client (`load_verify_locations(cafile=config.trusted_ca)`, `verify_mode = ssl.CERT_REQUIRED`, `check_hostname = True`, `minimum_version = ssl.TLSVersion.TLSv1_2`), connects via `http.client.HTTPSConnection` (never following redirects automatically), injects `Authorization: Bearer <live-token>` and `X-Fabric-Trace-Id: tr_<16-hex>`, and enforces a bounded response cap (`16 MiB` for JSON).
- **TypeScript (`sdk/typescript/`):** `package.json` (`"type": "module"`, `"dependencies": {}`) + `tsconfig.json` + `src/{index,config,errors,types,transport,snapshots,artifacts,client}.ts` + `examples/sum-job.ts` + `tests/`.
  - `transport.ts` creates a per-client `node:https` `Agent({ ca, rejectUnauthorized: true })` (never mutating process-global `NODE_EXTRA_CA_CERTS`, so multiple in-process clients can pin different CAs simultaneously), enforces `AbortSignal` timeouts, injects `X-Fabric-Trace-Id`, and stores credentials in private/non-enumerable state with custom `toJSON()` and `Symbol.for("nodejs.util.inspect.custom")` redaction.

### 2. Strict Step 16 `client.json` profile & live token reload

Both `Client.from_profile(profile_dir=None)` (Python) and `FabricClient.fromProfile(profileDir?)` (TypeScript) match [`internal/client/profile.go`](../../internal/client/profile.go):
- Resolve default directory via `FABRIC_CLI_STATE`, or OS user config dir (`%LOCALAPPDATA%\ComputeFabric\cli` on Windows, `~/Library/Application Support/ComputeFabric/cli` on macOS, `${XDG_CONFIG_HOME:-~/.config}/ComputeFabric/cli` on Linux).
- Enforce `client.json` size `<= 8192` bytes, strict JSON object decoding rejecting unknown fields (including any accidentally embedded `token` or secret keys), `version == 1`, valid HTTPS origin `controller_url` (no userinfo, path beyond `/`, query, or fragment), absolute `trusted_ca` and `token_file` paths, and valid PEM certificates (`<= 1 MiB`) in `trusted_ca`.
- Re-read `token_file` (`<= 4096` bytes, trimmed, rejecting empty or whitespace-containing tokens) on every request so rotated credentials work seamlessly without recreating the client. `from_env()` / `fromEnv()` reads `FABRIC_CONTROLLER_URL`, `FABRIC_TRUSTED_CA`, and `FABRIC_CALLER_TOKEN_FILE` (preferred, live-reloaded) or `FABRIC_CALLER_TOKEN`.

### 3. Complete `OpenAPI v1.8.0` operation matrix

| Domain | `OpenAPI v1.8.0` endpoints | Python (`Client`) | TypeScript (`FabricClient`) |
| --- | --- | --- | --- |
| Auth & config | `client.json` + `token` file / env | `Client.from_env()`, `Client.from_profile()` | `FabricClient.fromEnv()`, `FabricClient.fromProfile()` |
| Devices | `GET /v1/devices` | `list_devices()` | `listDevices()` |
| Jobs | `POST/GET /v1/jobs`, `GET /v1/jobs/{id}`, `POST /v1/jobs/{id}/{pause,resume,cancel}` | `submit_job`, `list_jobs`, `get_job`, `wait_job`, `pause_job`, `resume_job`, `cancel_job` | `submitJob`, `listJobs`, `getJob`, `waitJob`, `pauseJob`, `resumeJob`, `cancelJob` |
| Workspaces & Artifacts | `POST /v1/workspace-uploads`, `PATCH .../blobs/{digest}`, `POST .../commit`, `GET /v1/snapshots/{id}`, `GET /v1/jobs/{id}/artifacts*`, `GET .../content` | `upload_snapshot`, `list_artifacts`, `get_artifact`, `download_artifact` | `uploadSnapshot`, `listArtifacts`, `getArtifact`, `downloadArtifact` |
| Approvals | `POST/GET /v1/approvals*`, `POST /v1/approvals/{id}/decision`, `POST /v1/approvals/{id}/revoke` | `request_approval`, `list_approvals`, `get_approval`, `approve_approval`, `deny_approval`, `revoke_approval` | `requestApproval`, `listApprovals`, `getApproval`, `approveApproval`, `denyApproval`, `revokeApproval` |
| Sessions & Usage | `POST/GET/PATCH /v1/agent-sessions*`, `POST .../usage`, `POST .../close` | `create_session`, `list_sessions`, `get_session`, `update_session`, `record_session_usage`, `close_session` | `createSession`, `listSessions`, `getSession`, `updateSession`, `recordSessionUsage`, `closeSession` |
| Private Services | `GET/POST /v1/services*`, `POST .../stop`, `POST .../start`, `GET .../events` | `list_services`, `get_service`, `deploy_service`, `stop_service`, `start_service`, `list_service_events` | `listServices`, `getService`, `deployService`, `stopService`, `startService`, `listServiceEvents` |
| Monitoring & Audit | `GET /v1/monitoring/summary`, `GET /v1/monitoring/jobs/{id}/timeline`, `GET /v1/audit-events` | `monitoring_summary`, `job_timeline`, `list_audit_events` | `getMonitoringSummary`, `getJobTimeline`, `listAuditEvents` |

### 4. Structured error taxonomy

Every non-2xx Controller response maps to a typed subclass of `FabricError` carrying `code`, `status`, `request_id`, `trace_id`, `retryable`, `retry_after_seconds`, `guidance`, and optional `approval_descriptor`:

| HTTP Status / Code | Error Class | Auto-retry |
| --- | --- | --- |
| `401 UNAUTHENTICATED` | `AuthenticationError` | Never |
| `403 APPROVAL_REQUIRED` | `ApprovalRequiredError` | Never |
| `403 FORBIDDEN` | `ForbiddenError` | Never |
| `404 NOT_FOUND` / `410 EXPIRED` | `NotFoundError` | Never |
| `409 IDEMPOTENCY_CONFLICT` | `IdempotencyConflictError` | Never |
| `409 STATE_CONFLICT` / `OFFSET_CONFLICT` | `StateConflictError` | Never |
| `400 INVALID_ARGUMENT` / `413` / `415` | `ValidationError` | Never |
| `422 INTEGRITY_ERROR` / local SHA-256 mismatch | `IntegrityError` | Never |
| `503 UNAVAILABLE` / transport failure | `ServiceUnavailableError` | Caller-controlled (`retryable=True`) |

### 5. Verified workspace snapshots & Range-resumable artifacts

- **Workspace uploads:** Walk the target directory rejecting symlinks (`lstat`), path traversal (`..`), Windows reserved device names, and the full owner-safety denylist from [`capture.go`](../../internal/workspace/capture.go) (`.git`, `.env`, `.env.*`, `*.pem`, `*.key`, `secrets`, `.aws`, `.ssh`, `node_modules`, `__pycache__`, `.venv`, etc.) before reading any excluded file bytes. Compute the exact Go-compatible canonical manifest JSON (`{"version":1,"files":[...]}`) and SHA-256 digest, call `POST /v1/workspace-uploads`, upload only `missing_blobs` in bounded chunks via `PATCH .../blobs/{sha256}` with `Upload-Offset`, and commit via `POST .../commit`.
- **Artifact downloads:** Fetch `ArtifactRef`, stream via `Range: bytes=<start>-<end>` into a sibling temporary file, flush to disk (`fsync`), verify exact byte length and `SHA-256` against `ArtifactRef`, delete the temp file and throw `IntegrityError` on any mismatch, and atomically replace `dest_path` only on verified success.

### 6. Python cooperative checkpoint interop (`compute_fabric.checkpoint`)

`compute_fabric.checkpoint` mirrors [`internal/checkpoint/checkpoint.go`](../../internal/checkpoint/checkpoint.go) and [`helper.go`](../../internal/checkpoint/helper.go) identically:
- `FORMAT_VERSION = 1`, `RUNTIME_VERSION = 1`, `EXIT_CODE_CHECKPOINTED = 75`, `MAX_MANIFEST_BYTES = 1 MiB`, `MAX_SEGMENT_BYTES = 64 MiB`, `MAX_TOTAL_BYTES = 256 MiB`, `MAX_SEGMENTS = 1000`, `MAX_GENERATIONS = 20`.
- Exact deterministic batch encoding (`fabric-batch-v1:<total>`, `fabric-record-v1:<id>`, `<id>,<16-hex>\n`), immutable segment naming (`seg-<attempt>-g<gen>-<start>-<end>.dat`), canonical manifest naming (`gen-<gen>.json` and `output/final-manifest.json`), compact JSON serialization (`separators=(",", ":")`), atomic write + `os.fsync` + `os.replace`, and symlink/traversal rejection (`validate_root`, `safe_path`).
- Cross-language interop is verified bidirectionally in `internal/checkpoint/python_interop_test.go` (Python checkpoint at `4500/10000` resumed by Go, and Go checkpoint at `3000/10000` resumed by Python).

## Consequences

- Developers and custom coding agents can integrate directly from Python 3.10+ or Node 24 TypeScript with zero third-party runtime dependency bloat and full parity with Go's security boundaries.
- `api/v1/openapi.yaml` (`v1.8.0`), `proto/`, and PostgreSQL schema `8` remain unchanged.
- [Step 19](../plans/controller-step-19.md) can extend both SDKs additively for portable cross-device checkpoint migration and deterministic replay/evaluation (`OpenAPI v1.9.0`).
