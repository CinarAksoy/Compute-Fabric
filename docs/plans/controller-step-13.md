# Step 13 · Private service registry, health checks, and lifecycle

**Status — Planned.** Depends on [Step 12](controller-step-12.md) (sessions, monitoring, and upgraded Controller). This plan completes the remaining **Phase 4 (Agents and services)** deliverables in the [roadmap](../roadmap.md) and [system design](../architecture.md): private long-running services with a registry, health checks, restart policy, strict separation from preemptible jobs, and read-only agent discovery.

**Scope guardrails (per [architecture.md](../architecture.md) and [product.md](../product.md)).**
- Covers **owner-approved private services** (e.g., internal inference endpoints, helper APIs, or reference HTTP services) on owner-controlled hardware, accessed over authenticated loopback/tunnel links — **not** public internet ingress, third-party hosting, or stateful database relocation/HA.
- **Always-on services are strictly separated from preemptible jobs:** `idle-only` Workers refuse always-on services by default, active service CPU/RAM reservations are subtracted from preemptible job scheduling capacity, and owner emergency stop (`worker stop`) always terminates local services immediately.

**First milestone.** Deploy an owner-approved digest-pinned private HTTP health/echo container service to an `always-on` Worker, observe it register as `HEALTHY` in the Controller registry while subtracting its reserved CPU/RAM from preemptible job capacity, forcibly kill the container once to prove bounded restart + recovery to `HEALTHY`, verify `worker stop` terminates it immediately, and discover its status via `fabric services` and read-only MCP.

## 13.1 Define service boundaries, states, and contracts

- [ ] Draft `ADR-010` (`docs/adr/0010-private-service-registry-and-health.md`) covering:
  - Service domain model: `Service` (owner-defined desired spec, alias, approved service profile, restart policy, health probe config, desired state `RUNNING` | `STOPPED`), `ServiceInstance` (placement on a specific `device_id`, fenced generation/incarnation token, runtime state `PENDING` | `STARTING` | `HEALTHY` | `UNHEALTHY` | `CRASH_LOOP_BACKOFF` | `STOPPING` | `STOPPED` | `LOST`), and bounded `ServiceHealthEvent` history.
  - Strict policy separation: only Workers advertising explicit `capabilities.service` (and policy `ALWAYS_ON` or `ON_DEMAND` with configured service reserves) are eligible; `idle-only` Workers reject always-on service assignments locally and at the scheduler.
  - Security & network boundary: loopback-only binding (`127.0.0.1:<port>` inside an approved port range), no `0.0.0.0` host exposure, digest-pinned owner-approved images, `--read-only`, `--cap-drop=ALL`, `--security-opt=no-new-privileges:true`, non-root UID/GID, and no arbitrary shell/image overrides.
- [ ] Extend [openapi.yaml](../../api/v1/openapi.yaml) (`v1.7.0`), [worker.proto](../../proto/fabric/worker/v1/worker.proto), [controller-v1.md](../contracts/controller-v1.md), and [validate_step1.py](../../tests/contracts/validate_step1.py) while keeping all Step 1–12 job/checkpoint/workspace/container/MCP contracts backward-compatible (`service_version = 1` capability gating so legacy Workers never receive service assignments).
- [ ] Add PostgreSQL migration `008.sql` under `internal/store/` for `services` (`SV<n>`), `service_instances` (`SI<n>`), `service_health_events`, and unique constraints preventing duplicate live placements or port collisions on the same Worker.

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

- [ ] Build a tiny deterministic reference private service image/binary (e.g., `cmd/service_demo/` or pinned lightweight HTTP server exposing `/healthz` and an authenticated `/echo` or `/status` endpoint with controllable failure/crash triggers for acceptance testing).
- [ ] Validate all service profile configurations at Worker startup; advertise `capabilities.service` (including `service_policy`, `max_service_cpu`, `max_service_memory_mib`, approved port range, and installed service profile revisions) only when runtime probes succeed.

**Exit check.** Unit tests verify deterministic `profile_revision`, rejection of `0.0.0.0` bindings, rejection of arbitrary images/args, and clean fallback when service capabilities are disabled.

## 13.3 Implement Controller service registry, placement, and capacity accounting

- [ ] Implement owner-authenticated service management endpoints (`services:manage` non-delegated owner scope) and scoped read endpoints (`services:read` for owners and explicitly permitted delegated agents):
  - `POST /v1/services` (idempotent registration + placement onto an eligible `always-on` / `on-demand` Worker, or explicit target device).
  - `GET /v1/services` and `GET /v1/services/{id}` (desired spec, live instance state, latest health probe summary, restart count, reserved resources, and private endpoint metadata).
  - `POST /v1/services/{id}/stop` and `POST /v1/services/{id}/start` (idempotent lifecycle transitions).
  - `GET /v1/services/{id}/events` (bounded recent health transitions and restart events).
- [ ] Update `internal/scheduler/` and `internal/store/` so active service CPU and RAM reservations on a Worker are subtracted from available capacity before offering preemptible batch/test/GPU jobs (`sum`, `batch`, `go-test`, `gpu_demo`). Never schedule a job whose resource request exceeds `device_available - active_service_reservations`.
- [ ] Reconcile stale service heartbeats on the Controller: if a Worker stops heartbeating past its freshness window, mark its service instances `LOST` (and exclude them from healthy service discovery) without claiming confirmed container stop.

**Exit check.** Real PostgreSQL integration tests verify service registration replay, `idle-only` Worker rejection, preemptible job capacity subtraction (a job exceeding remaining headroom stays `QUEUED`), stale Worker `LOST` reconciliation, and audit logging of every service mutation.

## 13.4 Implement Worker service supervisor, health probes, and emergency stop

- [ ] Add a dedicated service supervisor (`internal/worker/service.go`) running alongside—but isolated from—the single preemptible job slot:
  - Synchronizes desired services from the Controller over gRPC (`SyncServices` / `ReportServiceStatus` RPCs or dedicated heartbeat extension) gated on `service_version = 1`.
  - Labels managed service containers with `com.computefabric.managed=true`, `com.computefabric.kind=service`, `com.computefabric.worker_state_hash`, and `com.computefabric.service_instance_id` so job recovery and service recovery never collide and unrelated containers remain untouched.
  - Journals active service instances atomically in `internal/localstate/` so Worker crashes and restarts reconcile existing containers cleanly without leaking orphans.
- [ ] Run bounded non-blocking health probes against each managed service's loopback endpoint, reporting state transitions (`STARTING` -> `HEALTHY` -> `UNHEALTHY` -> `CRASH_LOOP_BACKOFF`) and bounded last-probe diagnostics to the Controller.
- [ ] Enforce owner priority and safety invariants:
  - `worker stop` (local emergency stop) immediately stops and removes all local managed service containers even while disconnected from the Controller, and blocks new service launches until cleared.
  - Device revocation (`UNAUTHENTICATED`/`PERMISSION_DENIED`) or Controller desired state `STOPPED` triggers immediate container teardown and confirmed `STOPPED` reporting.
  - On `CRASH_LOOP_BACKOFF`, halt automatic restarts and surface the failure to the owner rather than looping indefinitely.

**Exit check.** Worker and Docker WSL2 tests verify startup reconciliation, bounded restart backoff after container kill, circuit breaking into `CRASH_LOOP_BACKOFF`, immediate teardown on `worker stop` during Controller outage, and zero collision with concurrent `go-test`/`batch` jobs.

## 13.5 Add CLI controls, private endpoint access, and read-only MCP discovery

- [ ] Add CLI commands in `cmd/fabric/`:
  - `fabric services list [--state HEALTHY]`
  - `fabric services deploy --name <alias> --profile <id> [--device <WID>] [--cpu <n>] [--memory <mib>] [--key <key>]`
  - `fabric services inspect <SVn>`
  - `fabric services stop <SVn> [--key <key>]`
  - `fabric services events <SVn> [--limit 20]`
- [ ] Document authenticated private access patterns in [worker-local.md](../worker-local.md) and [agent-client.md](../agent-client.md) (local loopback binding + SSH port-forwarding or private tailnet access; zero public port exposure; bounded service log retrieval via persisted/redacted diagnostics).
- [ ] Add read-only service discovery to `integrations/mcp/` (`fabric_discover_services`, gated on `services:read` and explicit `allowed_services` in `DelegationPolicy`):
  - Exposes only permitted service aliases, health status (`HEALTHY` / `UNHEALTHY` / `STOPPED`), profile ID, target Worker availability, and safe private access hints (never raw host paths, tokens, or unpermitted services).
  - Agents cannot deploy, modify, or stop services over MCP in v1 (`services:manage` remains owner-only, consistent with [ADR-007](../adr/0007-mcp-server-and-delegated-permissions.md)).

**Exit check.** MCP subprocess tests verify a delegated agent with `services:read` discovers only its allowlisted healthy service, sees `UNHEALTHY`/`LOST` accurately when probes fail, and receives `FORBIDDEN` (`do_not_retry`) on any attempt to mutate services directly via HTTP.

## 13.6 Oracle upgrade, Phase 4 exit gate, and verification

| Acceptance case | Passing evidence |
| --- | --- |
| `ServiceLifecycleAndRestart` | Service deploys on `always-on` Worker, transitions `STARTING` -> `HEALTHY`, survives one forced container kill via bounded restart back to `HEALTHY`, and stops cleanly via `fabric services stop` (`0` residual containers) |
| `ServiceCapacityIsolation` | Active service reserves CPU/RAM; preemptible `go-test` fitting in remaining headroom runs concurrently without disrupting service health; over-budget job stays `QUEUED` |
| `ServicePolicyAndEmergencyStop` | `idle-only` Worker refuses always-on service; `worker stop` during Controller network partition terminates local service container immediately and reports `STOPPED` on reconnect |
| `ServiceCrashLoopAndRecovery` | Failing service hits restart cap -> `CRASH_LOOP_BACKOFF` (stops thrashing); Worker crash + restart reconciles orphaned service container cleanly while leaving unrelated containers untouched |
| `ServiceMCPDiscoveryBoundary` | Delegated agent discovers allowlisted healthy service via `fabric_discover_services`, cannot see non-allowlisted services, and cannot mutate services (`403 FORBIDDEN`) |
| `OraclePrivateServiceWorkflow` | Oracle upgraded `:step12` -> `:step13` (schema `7 -> 8`, isolated precheck & `:step12` rollback verified); private service registered and health-checked end-to-end; clean teardown and `verify-storage` pass |

- [ ] Upgrade Oracle ARM64 Controller (`:step12` -> `:step13`) using the standard backup, isolated `7 -> 8` migration precheck, `:step12` rollback check, live switch, remote acceptance test, and cleanup procedure in [controller-oracle.md](../controller-oracle.md).
- [ ] Run full regression verification: `gofmt`, `go build ./...`, `go vet ./...`, `tests/contracts/validate_step1.py`, unit/MCP tests, disposable PostgreSQL integration suite (`1..7 -> 8`), Windows Docker e2e suites, and Oracle acceptance.
- [ ] Update [roadmap.md](../roadmap.md), [README.md](../../README.md), [interfaces.md](../interfaces.md), and [controller-oracle.md](../controller-oracle.md) to mark **Phase 4 (Agents and services)** complete and record the handoff to **Phase 5 (Beta: Dashboard, Desktop Tray, and Installer)**.

**Completion.** Compute Fabric finishes Phase 4 with durable agent sessions, correlated monitoring, separate-host Oracle-agent compute dispatch, and an owner-controlled private service registry with active health checks, bounded restarts, and strict capacity/owner-priority isolation.
