# Step 13 · Private service registry, health checks, and lifecycle

**Status — Completed (2026-12-30).** Depends on [Step 12](controller-step-12.md) (sessions, monitoring, and upgraded Controller). This plan completes the remaining **Phase 4 (Agents and services)** deliverables in the [roadmap](../roadmap.md) and [system design](../architecture.md): private long-running services with a registry, health checks, restart policy, strict separation from preemptible jobs, and read-only agent discovery.

**Scope guardrails (per [architecture.md](../architecture.md) and [product.md](../product.md)).**
- Covers **owner-approved private services** (e.g., internal inference endpoints, helper APIs, or reference HTTP services) on owner-controlled hardware, accessed over authenticated loopback/tunnel links — **not** public internet ingress, third-party hosting, or stateful database relocation/HA.
- **Always-on services are strictly separated from preemptible jobs:** `idle-only` Workers refuse always-on services by default, active service CPU/RAM reservations are subtracted from preemptible job scheduling capacity, and owner emergency stop (`worker stop`) always terminates local services immediately.

**First milestone.** Deploy an owner-approved digest-pinned private HTTP health/echo container service to an `always-on` Worker, observe it register as `HEALTHY` in the Controller registry while subtracting its reserved CPU/RAM from preemptible job capacity, forcibly kill the container once to prove bounded restart + recovery to `HEALTHY`, verify `worker stop` terminates it immediately, and discover its status via `fabric services` and read-only MCP.

## 13.1 Define service boundaries, states, and contracts

- [x] Draft `ADR-010` (`docs/adr/0010-private-service-registry-and-health.md`) covering:
  - Service domain model: `Service` (owner-defined desired spec, alias, approved service profile, restart policy, health probe config, desired state `RUNNING` | `STOPPED`), `ServiceInstance` (placement on a specific `device_id`, fenced generation/incarnation token, runtime state `PENDING` | `STARTING` | `HEALTHY` | `UNHEALTHY` | `CRASH_LOOP_BACKOFF` | `STOPPING` | `STOPPED` | `LOST`), and bounded `ServiceHealthEvent` history.
  - Strict policy separation: only Workers advertising explicit `capabilities.service` (and policy `ALWAYS_ON` or `ON_DEMAND` with configured service reserves) are eligible; `idle-only` Workers reject always-on service assignments locally and at the scheduler.
  - Security & network boundary: loopback-only binding (`127.0.0.1:<port>` inside an approved port range), no `0.0.0.0` host exposure, digest-pinned owner-approved images, `--read-only`, `--cap-drop=ALL`, `--security-opt=no-new-privileges:true`, non-root UID/GID, and no arbitrary shell/image overrides.
- [x] Extend [openapi.yaml](../../api/v1/openapi.yaml) (`v1.7.0`), [worker.proto](../../proto/fabric/worker/v1/worker.proto), [controller-v1.md](../contracts/controller-v1.md), and [validate_step1.py](../../tests/contracts/validate_step1.py) while keeping all Step 1–12 job/checkpoint/workspace/container/MCP contracts backward-compatible (`service_version = 1` capability gating so legacy Workers never receive service assignments).
- [x] Add PostgreSQL migration `008.sql` under `internal/store/` for `services` (`SV<n>`), `service_instances` (`SI<n>`), `service_health_events`, and unique constraints preventing duplicate live placements or port collisions on the same Worker.

**Exit check.** `validate_step1.py` passes with worked HTTP and protobuf examples for service registration, health reporting, capacity reservation, and stop; migration `008.sql` upgrades cleanly from schemas `1..7`.

## 13.2 Define constrained owner-approved service profiles

| Service profile field | v1 rule (`internal/execution/service_profile.go`) |
| --- | --- |
| Identity & revision | Named profile ID, version, and immutable SHA-256 `profile_revision` computed from canonical JSON |
| Image | Preloaded, digest-pinned OCI image (`repo@sha256:...`); never auto-pulled from untrusted input |
| Hardening | `--read-only`, `--cap-drop=ALL`, `--security-opt=no-new-privileges:true`, non-root user, `--restart=no` (Worker owns restart & backoff, never Docker daemon auto-restart) |
| Network & endpoint | Loopback-only host binding (`127.0.0.1:<port>` from owner-approved port range) + optional shared-secret/bearer header check; never `0.0.0.0` |
| Reservations | Explicit `cpu_cores`, `memory_mib`, `pids_limit`, and `tmpfs` bounds reserved exclusively while the service is active |
| Health probe | Loopback HTTP `GET <path>` (or TCP connect) with bounded interval, timeout, `unhealthy_threshold`, and `startup_grace_s` |
| Restart policy | `never`, `on-failure`, or `always` with exponential backoff (`1s -> 2s -> 4s -> ... -> 60s`) and circuit breaker (`max_restarts_in_window` -> `CRASH_LOOP_BACKOFF`) |

- [x] Build a tiny deterministic reference private service image/binary (e.g., `cmd/service_demo/` or pinned lightweight HTTP server exposing `/healthz` and an authenticated `/echo` or `/status` endpoint with controllable failure/crash triggers for acceptance testing).
- [x] Validate all service profile configurations at Worker startup; advertise `capabilities.service` (including `service_policy`, `max_service_cpu`, `max_service_memory_mib`, approved port range, and installed service profile revisions) only when runtime probes succeed.

**Exit check.** Unit tests verify deterministic `profile_revision`, rejection of `0.0.0.0` bindings, rejection of arbitrary images/args, and clean fallback when service capabilities are disabled.

## 13.3 Implement Controller service registry, placement, and capacity accounting

- [x] Implement owner-authenticated service management endpoints (`services:manage` non-delegated owner scope) and scoped read endpoints (`services:read` for owners and explicitly permitted delegated agents):
  - `POST /v1/services` (idempotent registration + placement onto an eligible `always-on` / `on-demand` Worker, or explicit target device).
  - `GET /v1/services` and `GET /v1/services/{id}` (desired spec, live instance state, latest health probe summary, restart count, reserved resources, and private endpoint metadata).
  - `POST /v1/services/{id}/stop` and `POST /v1/services/{id}/start` (idempotent lifecycle transitions).
  - `GET /v1/services/{id}/events` (bounded recent health transitions and restart events).
- [x] Update `internal/scheduler/` and `internal/store/` so active service CPU and RAM reservations on a Worker are subtracted from available capacity before offering preemptible batch/test/GPU jobs (`sum`, `batch`, `go-test`, `gpu_demo`). Never schedule a job whose resource request exceeds `device_available - active_service_reservations`.
- [x] Reconcile stale service heartbeats on the Controller: if a Worker stops heartbeating past its freshness window, mark its service instances `LOST` (and exclude them from healthy service discovery) without claiming confirmed container stop.

**Exit check.** Real PostgreSQL integration tests verify service registration replay, `idle-only` Worker rejection, preemptible job capacity subtraction (a job exceeding remaining headroom stays `QUEUED`), stale Worker `LOST` reconciliation, and audit logging of every service mutation.

## 13.4 Implement Worker service supervisor, health probes, and emergency stop

- [x] Add a dedicated service supervisor (`internal/worker/service.go`) running alongside—but isolated from—the single preemptible job slot:
  - Synchronizes desired services from the Controller over gRPC (`SyncServices` / `ReportServiceStatus` RPCs or dedicated heartbeat extension) gated on `service_version = 1`.
  - Labels managed service containers with `com.computefabric.managed=true`, `com.computefabric.kind=service`, `com.computefabric.worker_state_hash`, and `com.computefabric.service_instance_id` so job recovery and service recovery never collide and unrelated containers remain untouched.
  - Journals active service instances atomically in `internal/localstate/` so Worker crashes and restarts reconcile existing containers cleanly without leaking orphans.
- [x] Run bounded non-blocking health probes against each managed service's loopback endpoint, reporting state transitions (`STARTING` -> `HEALTHY` -> `UNHEALTHY` -> `CRASH_LOOP_BACKOFF`) and bounded last-probe diagnostics to the Controller.
- [x] Enforce owner priority and safety invariants:
  - `worker stop` (local emergency stop) immediately stops and removes all local managed service containers even while disconnected from the Controller, and blocks new service launches until cleared.
  - Device revocation (`UNAUTHENTICATED`/`PERMISSION_DENIED`) or Controller desired state `STOPPED` triggers immediate container teardown and confirmed `STOPPED` reporting.
  - On `CRASH_LOOP_BACKOFF`, halt automatic restarts and surface the failure to the owner rather than looping indefinitely.

**Exit check.** Worker unit tests (`internal/worker/service_test.go`, `service_fixes_test.go`, fake runtime) verify startup reconciliation, bounded restart backoff after container exit, circuit breaking into `CRASH_LOOP_BACKOFF`, non-blocking emergency-stop teardown during a hung RPC/probe, revocation teardown, `worker stop` container sweep, and fail-closed auth; live Oracle ARM64 Docker verified hardened launch, forced `docker kill` restart recovery, and connected `worker stop` teardown. Concurrent `go-test` + service container execution on Docker WSL2 remains unverified while Docker Desktop is stopped locally.

## 13.5 Add CLI controls, private endpoint access, and read-only MCP discovery

- [x] Add CLI commands in `cmd/fabric/`:
  - `fabric services list [--state HEALTHY]`
  - `fabric services deploy --name <alias> --profile <id> [--device <WID>] [--cpu <n>] [--memory <mib>] [--key <key>]`
  - `fabric services inspect <SVn>`
  - `fabric services stop <SVn> [--key <key>]`
  - `fabric services events <SVn> [--limit 20]`
- [x] Document authenticated private access patterns in [worker-local.md](../worker-local.md) and [agent-client.md](../agent-client.md) (local loopback binding + SSH port-forwarding or local proxy; zero public port exposure; redacted operator diagnostics hidden from delegated callers).
- [x] Add read-only service discovery to `integrations/mcp/` (`fabric_discover_services`, gated on `services:read` and explicit `allowed_services` in `DelegationPolicy`):
  - Exposes only permitted service aliases, health status (`HEALTHY` / `UNHEALTHY` / `STOPPED`), profile ID, target Worker availability, and safe private access hints (never raw host paths, tokens, or unpermitted services).
  - Agents cannot deploy, modify, or stop services over MCP in v1 (`services:manage` remains owner-only, consistent with [ADR-007](../adr/0007-mcp-server-and-delegated-permissions.md)).

**Exit check.** MCP subprocess tests verify a delegated agent with `services:read` discovers only its allowlisted healthy service, sees `UNHEALTHY`/`LOST` accurately when probes fail, and receives `FORBIDDEN` (`do_not_retry`) on any attempt to mutate services directly via HTTP.

## 13.6 Oracle upgrade, Phase 4 exit gate, and verification

| Acceptance case | Passing evidence |
| --- | --- |
| `ServiceLifecycleAndRestart` | **Measured on Oracle ARM64 Docker** (`W27`, `SV1`/`SI1`) + **simulated Worker tests:** deploys on `always-on` Worker, transitions `STARTING` -> `HEALTHY`, survives forced `docker kill` via bounded restart back to `HEALTHY` (`restarts=1`), stops cleanly (`0` residual containers) |
| `ServiceCapacityIsolation` | **Real PostgreSQL 17 integration tests** (`TestStep13ServiceRegistryCapacityPolicyAndMCPBoundary`, `TestStep13ReviewFixesStoreAndHTTPBoundaries`): bidirectional CPU/RAM reservation accounting blocks over-budget jobs (`QUEUED`) and over-budget services (`409`); live concurrent `go-test` + service Docker WSL2 trial remains pending when Docker Desktop is active |
| `ServicePolicyAndEmergencyStop` | **Real PostgreSQL 17 + simulated Worker tests** (`TestServiceSupervisorEmergencyStopDuringPartitionAndOrphanReconcile`, `service_fixes_test.go`) + **measured Oracle connected `worker stop`:** `idle-only` Worker refuses always-on service; non-blocking stop watcher terminates containers immediately even during blocked RPC/partition and reports confirmed `STOPPED` only after verified removal (real network-partitioned Docker `worker stop` remains simulated locally) |
| `ServiceCrashLoopAndRecovery` | **Simulated Worker unit tests** (`service_test.go`, `service_fixes_test.go`): failing service hits restart cap -> `CRASH_LOOP_BACKOFF`; Worker shutdown/crash + restart reconciles orphaned service containers under launch gates while leaving unrelated containers untouched |
| `ServiceMCPDiscoveryBoundary` | **Real PostgreSQL 17 + stdio `fabric-mcp` tests + Oracle ARM64 trial:** delegated agent discovers allowlisted healthy service via `fabric_discover_services` (12 tools), cannot see non-allowlisted services or operator diagnostics (`GET /v1/services*` + `/events` redacted), and cannot mutate services (`403 FORBIDDEN`) |
| `OraclePrivateServiceWorkflow` | **Measured on Oracle ARM64:** `:step12` -> `:step13` (schema `7 -> 8`, isolated paired-artifact precheck & `:step12` rollback `IDENTICAL`), hardened Docker `service-demo` verified end-to-end with bearer auth, `docker kill` recovery, MCP discovery, clean teardown, and `verify-storage` pass |

- [x] Upgrade Oracle ARM64 Controller (`:step12` -> `:step13`) using the standard backup, isolated `7 -> 8` migration precheck, `:step12` rollback check, live switch, remote acceptance test, and cleanup procedure in [controller-oracle.md](../controller-oracle.md).
- [x] Run full regression verification: `gofmt`, `go build ./...`, `go vet ./...`, `tests/contracts/validate_step1.py`, unit/MCP/faults tests, disposable local PostgreSQL 17 integration suite (`1..7 -> 8`), and live Oracle ARM64 hardened Docker private-service acceptance.
- [x] Update [roadmap.md](../roadmap.md), [README.md](../../README.md), [interfaces.md](../interfaces.md), and [controller-oracle.md](../controller-oracle.md) to mark **Phase 4 (Agents and services)** complete and record the handoff to **Phase 5 (Beta: Dashboard, Desktop Tray, and Installer)**.

## Verification record (2026-12-30)

- **Source revisions & toolchain:**
  - Step 13 implementation commit: `6c4746da6990ddba956997e4ebb1c58db42f0f75`
  - Dedicated service-only Worker placement fix commit: `1deca31318e9f6ba60f7bba4f71a3f13a6ce352f`
  - Step 13 review-fix & hardening commit: `9bcd614bf17a2f1ad908a28085e876636430e813` (C1–C2 owner-stop & revocation teardown, M1–M8 non-blocking stop watcher, `dispatched_at`, dedicated ICC-disabled service bridge, fail-closed auth, delegated diagnostic redaction, `LOST -> STOPPED` resolution, and bidirectional capacity checks)
  - Toolchain: `go version go1.27.5 windows/amd64`, `libprotoc 31.1`, `protoc-gen-go` / `protoc-gen-go-grpc`, Python `tests/contracts/validate_step1.py`.
- **Release checksums (SHA-256, built from `9bcd614`):**
  - `controller` (`linux/arm64`): `07f40365006c88b369a963f122227a03f6fa11403948727120c2964d4f45da55` (`compute-fabric-step4-controller:step13` / `:local` `sha256:73ed60356013deed45b12cead3435311d5be51420373ad4304f6e3a870aa2766`)
  - `worker` (`linux/arm64`): `06ab24337895538fbee523f2708d02602eb8625fea9c902c3d51f56169c19b28`
  - `fabric` (`linux/arm64`): `2b7c6fef0051611f3a2346962e139d4a2eb0418c2ec559f5790419eeded22571`
  - `fabric-mcp` (`linux/arm64`): `4924e64d2d4a0b50393c55ce11e358c13fa9de91f6196a2d80fa69cca210e52d`
  - `service_demo` (`linux/arm64`): `d307fc451329ebb6018f4d3347462186860171d950325e7e17e216e7fd878dbb` (`compute-fabric-service-demo:step13` `sha256:4b7d78a88cfd03a78a85eafc00e2b7979b83f6b1bfe72f5ad6e1f68d5f6f98f3`)
- **Automated & local verification (Windows 10/11 amd64, local disposable PostgreSQL 17.5):**
  - `gofmt -l .` (clean), `go build ./...`, `go vet ./...`, and `tests/contracts/validate_step1.py` (`OpenAPI 3.1 valid; 134 HTTP examples valid`, `57 textproto examples parsed; all 15 RPCs covered`, `271 local Markdown links valid`).
  - Unit, MCP, and fault tests passed (`internal/...`, `cmd/...`, `integrations/mcp/...`, `tests/faults/...`), including `service_test.go`, `service_fixes_test.go`, and `TestDiscoverServicesToolReadOnlyAndRedacted`.
  - Full disposable PostgreSQL 17 integration suite passed across all Step 1–13 tests (`internal/store` `2.27 s`, `tests/integration` `85.13 s`), including `TestStep13SchemaUpgradeFrom1To8` (`schema_1_to_8` + `schema_7_to_8`), `TestStep13ServiceRegistryCapacityPolicyAndMCPBoundary`, `TestStep13ReviewFixesStoreAndHTTPBoundaries`, and prior-step upgrades. (Temporary cluster on port `55434` stopped and removed; existing service on port `5432` untouched.)
  - *Note on runtime coverage:* Local Windows Docker Desktop daemon was not started during this run; real hardened Docker container execution was verified on **Oracle ARM64 (`Ubuntu 22.04.5 LTS`, `linux/arm64`, Docker Engine)** rather than Docker WSL2. The `worker` job-runner remains Windows-only (`runner_other.go` reports `0` CPU/RAM on Linux), so concurrent `go-test` + service execution on the same Docker host remains a candidate verification item when Docker Desktop is active.
- **Oracle ARM64 live upgrade & verification (`instance-20261206-1510`, Ubuntu 22.04.5 LTS ARM64):**
  - Paired pre-upgrade backups (`pre-step13.dump`, `artifacts-pre-step13.tar.gz`) rehearsed in isolated databases: `fabric_step13_precheck` (`7 -> 8`, `verify-storage` `50`/`8`/`12`, `31` jobs `IDENTICAL`) and `fabric_step13_rollback` (`:step12` schema `7`, `verify-storage` `50`/`8`/`12`, `31` jobs `IDENTICAL`).
  - Live `:step13` (`1deca31`) deployed on schema `8`; `W27` deployed `SV1`/`SI1` (`oracle-demo-api`, `service-demo v1`, `1 CPU`, `64 MiB`, loopback `127.0.0.1:19100`, `--read-only`, `--cap-drop=ALL`, `--security-opt=no-new-privileges:true`, `--restart=no`, UID/GID `65532:65532`), verified `/healthz` `200`, unauth `/status` `401`, bearer-auth `/status` & `/echo` `200`, forced `docker kill` recovery back to `HEALTHY` in 4 s (`restarts=1`), stdio `fabric-mcp` `fabric_discover_services` (12 tools, redacted output), delegated mutation `403 FORBIDDEN` (`do_not_retry`), and immediate `worker stop` teardown (`0` residual containers, Controller recorded `STOPPED`).
  - Full teardown verified: `W25`–`W27` revoked, `callers.json` restored with hot-reload `HTTP 401` confirmed, `0` residual service containers, `0` live attempts, `verify-storage` (`50`/`8`/`12`), and unrelated `project-infinity` healthy and untouched.

**Completion.** Compute Fabric finishes Phase 4 with durable agent sessions, correlated monitoring, separate-host Oracle-agent compute dispatch, and an owner-controlled private service registry with active health checks, bounded restarts, and strict capacity/owner-priority isolation.
