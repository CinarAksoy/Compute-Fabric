# Step 9 · MCP server and delegated agent permissions

**Status — Verified (local + Oracle `:step9` upgrade and `TestOracleStep9MCPRemoteWorkflow` PASS on 2026-12-29).** Build on the [Step 8 handoff](controller-step-8.md), [agent client & MCP guide](../agent-client.md), and [Go client](../../internal/client/agent.go). This plan implements a local MCP server using standard input and output. The Controller remains the authority for remote operations.

**Owner request:** “Run the tests for my current changes. Find the failure and verify the fix.”

The coding agent discovers the approved Go test profile, captures an authorized project snapshot, and starts a remote job. It reads a short failure report, makes an authorized edit through its coding environment, and submits a new snapshot. The owner only needs to intervene if the operation falls outside existing grants and can be approved.

**First milestone.** Start the real MCP executable from a protocol test client and call `fabric_discover_profiles` using a read-only identity. Verify that the client sees the available execution target and cannot upload files or submit jobs. Use a disposable project and scoped test credentials throughout.

## 9.1 Define the trust boundary and tool contracts

- [x] Drafted [ADR-007](../adr/0007-mcp-server-and-delegated-permissions.md). Mapped the coding host, local MCP process (`cmd/fabric-mcp`), Controller, and Worker to their responsibilities. The owner configures Controller origin, trusted CA, credential source, allowed project roots, state directory, and maximum resource limits outside the repository (`integrations/mcp/config.go`). Tool arguments cannot override them.
- [x] Specified versioned (`schema_version: 1`) input and structured output schemas for all 9 tools in [ADR-007](../adr/0007-mcp-server-and-delegated-permissions.md) and [schemas.go](../../integrations/mcp/schemas.go). Strict JSON decoding rejects unknown fields, duplicate keys, trailing tokens, and invalid combinations. Enforced explicit limits for paths (`<= 64`), file counts (`<= 2000`/`5000`), execution time (`1..300 s`), response bytes (default `32 KiB`, hard cap `64 KiB`), slice bytes (default `8 KiB`, hard cap `16 KiB`), failures per page (default `10`, hard cap `20`), and stable error codes, retry guidance, and correlation IDs (`mcp_<16-hex>`).
- [x] Updated [interfaces.md](../interfaces.md) and [agent-client.md](../agent-client.md) with a complete failing-test, approval, edit, and rerun exchange. Extended the [HTTP API](../../api/v1/openapi.yaml) (`v1.5.0`), [Worker protocol](../../proto/fabric/worker/v1/worker.proto), [Controller contract](../contracts/controller-v1.md), and [validate_step1.py](../../tests/contracts/validate_step1.py) while preserving all Step 1–8 job fingerprints, snapshots, and `AgentClient` behavior.

| MCP tool | Backing operation | Agent receives |
| --- | --- | --- |
| `fabric_discover_profiles` | `ListDeviceInfos` | Permitted projects, targets (`host_os` separate from `target_os`), profile revisions, clamped limits, freshness, availability |
| `fabric_prepare_snapshot` | Prepare, upload missing blobs (`BeginOrResumeUploadWithProject`), commit | Snapshot ID, digest, counts, reused blobs, safe exclusions summary (never raw source bytes) |
| `fabric_submit_tests` | `SubmitGoTest` (`SubmitJobWithApproval`) | Job ID, replay flag, submission key, or actionable `APPROVAL_REQUIRED` descriptor |
| `fabric_get_job` | `GetJob` | State, attempt, scheduling guidance, `suggested_poll_delay_ms`, `cancel_pending`, `cancellation_outcome`, bounded summary, artifact refs |
| `fabric_get_test_report` | `FetchTestReport` | Classification, totals, paginated bounded failures, evidence quality, `untrusted_data: true` |
| `fabric_read_artifact_slice` | `ListArtifacts`, `GetArtifact`, `ReadArtifactRange` | Bounded diagnostics with `attempt_id`, `offset`, `length`, `has_more`, `next_offset`, `log_source: "persisted_artifact"`, `untrusted_data: true` |
| `fabric_cancel_job` | `POST /v1/jobs/{id}/cancel` (`CancelJob`) | `CANCELLED`, `CANCEL_REQUESTED`, `ALREADY_CANCELLED`, or `ALREADY_TERMINAL` + `cancellation_outcome` |
| `fabric_request_approval` | `POST /v1/approvals` (`RequestApproval`) | Request ID (`P<n>`), exact proposed action + file summary, expiry, replay flag |
| `fabric_get_approval` | `GET /v1/approvals/{id}` (`GetApproval`) | Caller-scoped status: `PENDING`, `APPROVED`, `DENIED`, `EXPIRED`, `CONSUMED`, or `REVOKED` |

**Exit check.** Each tool has a valid example, a denial example, a size bound, and defined lost-response semantics in [ADR-007](../adr/0007-mcp-server-and-delegated-permissions.md). `ListTools` returns exactly 9 tools — no shell, arbitrary file-read, profile-editing, or approval-decision tool.

## 9.2 Start a local MCP server

- [x] Added thin [cmd/fabric-mcp/main.go](../../cmd/fabric-mcp/main.go) and handlers in [integrations/mcp/](../../integrations/mcp/server.go) pinned to the official Go MCP SDK (`github.com/modelcontextprotocol/go-sdk v1.9.1`). Implemented initialization, capability negotiation, tool listing, tool calls, cancellation of in-flight requests, and clean exit (`0`) on EOF.
- [x] Constructed one scoped `AgentClient` per configured identity with live `token_file` reading. Kept protocol JSON-RPC frames exclusively on `stdout` and redacted diagnostics on `stderr`. Validated owner configuration before accepting calls and rejected malformed messages without logging project content or credentials.
- [x] Implemented `fabric_discover_profiles` separating host OS/arch from execution target OS/arch and rendering `READY`, `BUSY`, `STALE`, `OFFLINE`, `INCOMPATIBLE`, and `REVOKED` devices accurately. Propagated caller deadlines and capped concurrent requests (`max_concurrent_requests`).

**Exit check.** `TestMCPReadOnlyDiscovery` launches the real `fabric-mcp.exe` subprocess over stdio, lists all 9 tools, discovers a real registered `go-test` profile (`WINDOWS` host / `LINUX/AMD64` target), verifies denied writes (`FORBIDDEN`), verifies every stdout frame parses as valid JSON-RPC, confirms zero token leaks on stderr, and exits cleanly (`0`) on EOF.

## 9.3 Delegate a bounded identity

- [x] Gave each delegated agent a stable `(owner, subject)` under `type: "delegated"` bound to owner-managed `project_alias` grants and access policy. Authenticated at the Controller on every HTTP operation using live-reloaded `ReloadableCallers` (`FABRIC_CALLERS_FILE`). Scoped all reads, writes, approvals, and replay keys to the authenticated principal.
- [x] Separated `DelegationPolicy` from legacy static callers in [identity.go](../../internal/identity/identity.go). For delegated agents, empty `allowed_projects` and `preapproved_profiles` grant zero access; distinguished `preapproved_profiles`, `requestable_profiles`, and `prohibited_profiles` with resource ceilings. Preserved all Step 1–8 static callers and verified schema `5 -> 6` (and `1..4 -> 6`) migrations.
- [x] Enforced `devices:read`, `workspaces:write`, `workspaces:read`, `jobs:submit` + (`profiles:run` or consumed approval), `jobs:read`, `artifacts:read`, `jobs:control`, `approvals:request`, and non-delegated owner-only `approvals:decide` and `audit:read`.
- [x] Constrained local filesystem access to canonical owner-configured roots outside config/state dirs plus Step 7 exclusions. Stored only public `project_alias` and snapshot references remotely; Controller independently verifies `project_alias` grants at upload, approval request, and job submission.

**Exit check.** `TestDelegatedIdentityBoundariesRotationAndRevocation`, `internal/identity` tests, and `TestMCPProjectBoundary` exercise missing scopes, empty allowlists, cross-subject guesses (`404`), untrusted in-repo config rejection, live credential rotation and revocation during an active Controller session, and direct HTTP calls bypassing MCP while leaving durable state unchanged except for audit records.

## 9.4 Capture and submit the working tree

- [x] `fabric_prepare_snapshot` accepts `project_alias` and permitted relative `selected_paths`, includes authorized uncommitted changes, rejects path escapes/symlinks and excluded secrets (`.env`, `.git`, etc.) before upload, keeps raw file bytes out of tool responses, and enforces transfer permission (`workspaces:write`) separately from test execution approval.
- [x] Streamed through Step 7's resumable upload path with private operation journaling ([journal.go](../../integrations/mcp/journal.go)) storing capture identity, upload session, committed snapshot, and submission key. Retries with original bytes or returns `RECAPTURE_REQUIRED` if the working tree changed before commit.
- [x] `fabric_submit_tests` submits the exact snapshot digest and discovered `go-test` revision with bounded CPU, memory, and timeout, keeps one stable `submission_key` per `operation_id` across disconnects and MCP restarts, returns `job_id` immediately, and uses a fresh key and snapshot for a corrected run.

**Exit check.** `TestMCPSubmitReplay` drops HTTP responses after snapshot commit and after job submission commit via a hijacking HTTPS proxy, restarts `fabric-mcp.exe` on the same private `state_dir`, recovers one snapshot (`S1`) and one durable job (`J1`), verifies `.env` stayed local, verifies mid-operation edit triggers `RECAPTURE_REQUIRED`, and verifies a fresh `operation_id` produces a distinct snapshot (`S2`).

## 9.5 Make results useful to the coding agent

- [x] `fabric_get_job` returns scheduling guidance (`scheduling_status`), `suggested_poll_delay_ms`, `cancel_pending`, and `cancellation_outcome`, distinguishing unavailable capacity, incompatible targets, profile revision mismatch, expired inputs, missing approval, and terminal failures. Local MCP timeouts end only the client wait while remote jobs remain queryable.
- [x] `fabric_get_test_report` retrieves the report for the intended attempt (including failed tests), preserving classification, package, test name, expected/actual values, source location (`file:line`), evidence quality, pagination, and truncation flags within `max_response_bytes`.
- [x] `fabric_read_artifact_slice` restricts reads to authorized persisted artifacts and bounded byte ranges (`max_slice_bytes`), tags all workload output with `untrusted_data: true` and `untrusted_output_notice`, and explicitly reports `log_source: "persisted_artifact"`.

**Exit check.** `TestMCPTestFixRerun` reproduces Step 8's `TestMultiply` failure (expected `12`, actual `7`), edits `math.go` locally, captures `S2` (reusing 2 blobs), verifies passing `J2`, restarts the Controller, and retrieves both reports cleanly. `TestMCPBoundedEvidence` confirms oversized/prompt-injection output remains bounded untrusted data.

## 9.6 Add explicit cancellation and human approval

### Job cancellation

- [x] Added idempotent `POST /v1/jobs/{id}/cancel` (`jobs:control`) with `job_controls` persistence and full transition coverage across `QUEUED`, `PAUSED`, `LEASED`/`OFFERED`, `RUNNING`/`CHECKPOINTING`, `CANCELLED`, and terminal states. Cancelled jobs are never retried automatically.
- [x] Cancelled `QUEUED`/`PAUSED`/`OFFERED` jobs atomically (`CANCELLED_BEFORE_LAUNCH`), blocking racing `AcceptAttempt` launch grants (`FailedPrecondition`). For `RUNNING` jobs, delivered stop intent via `HeartbeatResponse.cancel_requested_attempt` and `RenewLeaseResponse.cancel_requested`, gated delegated project-scoped work on `ClaimWorkRequest.cancel_version = 1`, and preserved the live Worker slot until confirmed cleanup or lease expiry.
- [x] Recorded `TERMINATION_CONFIRMED` when Worker reports `RESULT_OUTCOME_CANCELLED` and `WORKER_UNREACHABLE` (attempt `LOST`, job `CANCELLED`) on lease expiry without claiming observed process exit. Kept MCP request cancellation, upload cancellation, and remote job cancellation distinct.

### Human approval

- [x] Extended `403 APPROVAL_REQUIRED` with `approval_descriptor` for requestable operations. Bound each `approvals` row (`P<n>`, migration `006.sql`) to owner, requester subject, project alias, snapshot ID & digest, profile version/revision/target, CPU/memory/timeout limits, expiry, submission key, and canonical `spec_fingerprint`. Rejected requests beyond owner delegation ceilings or for prohibited profiles.
- [x] Added owner-authenticated review and decision endpoints (`GET /v1/approvals`, `GET /v1/approvals/{id}`, `POST /v1/approvals/{id}/decision`, `POST /v1/approvals/{id}/revoke`) and CLI commands (`fabric approvals list|inspect|approve|deny|revoke`) outside the MCP toolset displaying affected files, destination, and limits. Self-approval and delegated decision attempts are refused.
- [x] Consumed approved grants atomically with `POST /v1/jobs` (`X-Fabric-Approval-Id`, DB `UNIQUE(approval_id)`). Identical replays after lost ack return the existing job (`replayed: true`); concurrent submissions, changed inputs, denied/expired/revoked grants cannot create a second job. Rechecked authorization at request, decision, and use time.

**Exit check.** `TestJobCancellationTransitionsAndPartition`, `TestHumanApprovalLifecycleRacesAndAudit`, `TestMCPApprovalRace`, and `TestMCPCancelDuringPartition` verify approval, denial, expiry, revocation, self-approval refusal, lost-ack replay, concurrent submission races, cancellation before launch, live container cancellation (`0` residual containers), partitioned Worker expiry + stale-report fencing, and owner local stop (`worker stop`).

## 9.7 Audit and prove the end-to-end workflow

- [x] Extended `audit_events` (`006.sql`) with `project_alias`, `operation_id`, `request_id`, and bounded `metadata_json`, recording uploads, snapshots, submissions, cancellations, approval requests/decisions/revocations/consumptions, and authorization denials without storing raw tokens, source files, or unrestricted logs. Restricted `GET /v1/audit-events` (`fabric audit`) to non-delegated owner scope `audit:read` and enforced `AuditRetention` cleanup (default 30 days).
- [x] Ran contract validator, `gofmt`, `go build ./...`, `go vet ./...`, all unit tests, real PostgreSQL 17 integration & schema migration checks (`1..5 -> 6`), Windows Docker container regression tests, and all 7 local MCP subprocess acceptance suites (recorded below).
- [x] Repeat the workflow through Oracle (`TestOracleStep9MCPRemoteWorkflow`) with a dedicated delegated identity and isolated fixture. *(Verified on 2026-12-29 after isolated schema `5 -> 6` precheck, `:step8` rollback check, and live `:step9` upgrade.)*

| Acceptance case | Evidence |
| --- | --- |
| `MCPReadOnlyDiscovery` | PASS (`19.34 s`): real stdio `fabric-mcp.exe` lists 9 tools, discovers `W1` (`WINDOWS` host -> `LINUX/AMD64` `go-test`), refuses snapshot/submit (`FORBIDDEN`), exits `0` on EOF |
| `MCPProjectBoundary` | PASS (`41.13 s`): rejects in-repo config, unconfigured alias, path escape `../`, excludes `.env` canary, blocks foreign subject job/report/artifact reads (`NOT_FOUND`) |
| `MCPSubmitReplay` | PASS (`15.40 s`): drops commit & submit replies, restarts `fabric-mcp.exe`, recovers one `S1` and one `J1` (`replayed=true`), enforces `RECAPTURE_REQUIRED` on mid-op edit, produces distinct `S2` on fresh op |
| `MCPTestFixRerun` | PASS (`63.48 s`): `S1`/`J1` fails `TestMultiply` (expected `12`, actual `7`, report `1567 B`, `diagnostic.txt` slice `983 B`) -> edit -> `S2` (reused `2` blobs) / `J2` passes (`1172 B`), both survive Controller restart |
| `MCPBoundedEvidence` | PASS (`40.85 s`): 7 noisy prompt-injection failures stay bounded (`report_page1=5311 B <= 8192 B`, `slice=1024 B <= 1024 B`, `has_more=true`, `untrusted_data=true`) |
| `MCPApprovalRace` | PASS (`40.24 s`): `APPROVAL_REQUIRED` -> `fabric_request_approval` (`P1`) -> owner `fabric.exe approvals inspect/approve` -> lost-ack replay -> `J1` `SUCCEEDED`, reuse denied, audit verified |
| `MCPCancelDuringPartition` | PASS (`60.44 s`): live container `J1` cancelled (`TERMINATION_CONFIRMED`, `0` residual containers); partitioned Worker `J2` closed `CANCELLED` (`WORKER_UNREACHABLE`, `1` attempt, no retry); `worker stop` verified |
| `MCPRemoteWorkflow` | PASS (`65.94 s`, `0` skips, 2026-12-29): Oracle `:step9` schema `6`, `device=W20`, `S8`/`J19` (`FAILED`, report `1574 B`, `P1`) -> fix -> `S9` (`reused=2`)/`J20` (`SUCCEEDED`, report `1177 B`, `P2`), Controller restarted, `audit=14`, `verify-storage` (`29` blobs, `9` snapshots, `15` artifacts) |

**Step 10 handoff.** Published redacted local launch configuration, required delegated & owner permissions, known limitations, and the exact owner prompt in [agent-client.md](../agent-client.md#step-10-handoff--local-launch-configuration-and-known-limitations). All evidence below is from the Go MCP SDK protocol harness (`tests/e2e/step9_mcp_windows_test.go`), kept separate from Step 10's real Claude Code and Codex conversation sessions.

## Verification record — 2026-12-28

### Platform, versions, and build provenance

- Base Git revision: `92d5a74` plus Step 9 changes; Go `go1.27.5 windows/amd64`; MCP SDK `github.com/modelcontextprotocol/go-sdk v1.9.1`; Python `3.10` / validation venv (`libprotoc 31.1`, `grpcio-tools`); PostgreSQL `17` (`C:\Program Files\PostgreSQL\17\bin`); Docker Desktop `29.4.3` (WSL2 Linux engine).
- Cross-platform Step 9 release built with `-trimpath -buildvcs=true` into `%LOCALAPPDATA%\ComputeFabric\step9`:
  - `controller` (`linux/arm64`): `7995F5914E646FB038FB7768077A1E3D59DB0E0169BD1251D1FC37AFA674B5BB`
  - `watchdog` (`linux/amd64`): `6BCA901280AFC4FBE3AC227975B0C9E38A78680DF30F6B68CDE70311ACCBF2BC`
  - `worker.exe` (`windows/amd64`): `7DC5C4805755189270447131B8C63620DB37EC9BAB171335FAB1ED7C7A4AFEBA`
  - `fabric.exe` (`windows/amd64`): `A073E881C59DB58BC72619085E35566CFA33A6CBED52D3C270958382AD9DC053`
  - `fabric-mcp.exe` (`windows/amd64`): `43D59FA3BF9FED40F365F5B564723D8AC45A2178FA414FAB65661E00462E66FC`
  - `sum.exe`: `36D0694BB066DFB09C042178DC94957783E539AA52529F918DC1E3BC8EACF1D7`
  - `gpu_demo.exe`: `4DEB7A860810F00161AF951B43ABFF5424BB3525E5AC2DA8D3F0EB40281E4BA7`
  - `batch.exe`: `A24C7BF590005F5149CCF2A5CF6CAB98B80EB1F65F98854C68220D7BFE9CA6AA`
  - `inventory.exe`: `0E19549EBDEE10845A6CD58A9D506C09FBD71EBB897F34014387E86E2C6AD05F`
  - `process.exe`: `BFCBB312077AEDE88D15137913439B945CCC3B32195BBB8B48CB6AF42B065C97`
- Formatting, build, vet, and contract validation:
  - `gofmt -l .`, `go build ./...`, `go vet ./...` clean.
  - `python tests/contracts/validate_step1.py`: PASS — OpenAPI `3.1` (`1.5.0`) valid with `108` HTTP examples valid; enrollment CSR/cert valid; protobuf compiled with `50` textproto examples parsed across all `13` RPCs; all Step 1–9 worked HTTP/protobuf examples agree; `163` local Markdown links valid.

### Unit and real PostgreSQL 17 integration suites

- `go test -count=1 ./internal/... ./integrations/... ./cmd/... ./tests/faults/...`: PASS across all packages (`internal/identity`, `integrations/mcp`, `internal/worker`, `internal/execution`, `internal/gotest`, `internal/workspace`, `internal/artifact`, `internal/checkpoint`, `internal/demo`, `internal/policy`, `internal/store`, `internal/telemetry`, `cmd/batch`, `cmd/controller`, `cmd/inventory`, `tests/faults`; `0` failures).
- Disposable PostgreSQL `17` cluster (`FABRIC_TEST_DATABASE_URL`):
  - `cmd/controller`: `TestGracefulShutdown` PASS (`1.14 s`).
  - `internal/store`: `TestResultAtExactExpiry` (`0.99 s`), `TestCheckpointCommitAtExactExpiry` (`0.52 s`) PASS.
  - `tests/integration`: all `46` tests PASS (`51.08 s`, `0` skipped), including `TestDelegatedIdentityBoundariesRotationAndRevocation` (`1.47 s`), `TestJobCancellationTransitionsAndPartition` (`1.07 s`), `TestHumanApprovalLifecycleRacesAndAudit` (`1.02 s`), `TestStep9UpgradeFromSchema5` (`1.15 s`), plus schema upgrades from `1 -> 6`, `2 -> 6`, `3 -> 6`, `4 -> 6`, and all Step 2–8 suites.

### Measured Windows + Docker Desktop WSL2 + `fabric-mcp.exe` subprocess e2e suites

- `go test -count=1 -v ./tests/e2e -run '^TestMCP' -timeout 10m` (`281.24 s`, `0` skipped, `0` residual Fabric containers):
  - `TestMCPReadOnlyDiscovery` (`19.34 s`): PASS (`W1`, `WINDOWS` host -> `LINUX/AMD64` `go-test`, `9` tools).
  - `TestMCPProjectBoundary` (`41.13 s`): PASS (`S1`, `1` excluded `.env`, `J1`, foreign reads blocked).
  - `TestMCPSubmitReplay` (`15.40 s`): PASS (`S1` replayed, `J1` replayed, `RECAPTURE_REQUIRED`, distinct `S2`).
  - `TestMCPTestFixRerun` (`63.48 s`): PASS (`J1` fail report `1567 B`, `diagnostic.txt` slice `983 B`; `J2` pass report `1172 B`, `2` blobs reused; both survive Controller restart).
  - `TestMCPBoundedEvidence` (`40.85 s`): PASS (`report_page1=5311 B <= 8192 B`, `7` total failures, `slice=1024 B <= 1024 B`, `has_more=true`).
  - `TestMCPApprovalRace` (`40.24 s`): PASS (`P1` approved via `fabric.exe`, `J1` `SUCCEEDED`, reuse denied, audit verified).
  - `TestMCPCancelDuringPartition` (`60.44 s`): PASS (`J1` `TERMINATION_CONFIRMED`, `J2` `WORKER_UNREACHABLE`, `0` residual containers).
- Step 8 Docker regression (`go test -count=1 -v ./tests/e2e -run '^(TestAgentTestFixRerun|TestProfileBoundary)$'`, `109.82 s`, `0` residual Fabric containers):
  - `TestAgentTestFixRerun` (`68.87 s`): PASS.
  - `TestProfileBoundary` (`40.64 s`): PASS.
- Oracle live trial (2026-12-29, after isolated `fabric_step9_precheck` schema `5 -> 6` migration and `fabric_step9_rollback` `:step8` checks and live `:step9` activation on `<oracle-host>`):
  - `go test ./tests/e2e -run '^TestOracleStep9MCPRemoteWorkflow$' -count=1 -v -timeout 8m` (`65.94 s`, `0` skips): **PASS** (`device=W20`, `J19` FAIL `1574 B`, `J20` PASS `1177 B`, `S8` -> `S9` `reused=2`, `audit=14`, `verify-storage` `{"blobs_verified":29,"snapshots_verified":9,"artifacts_verified":15}`).
