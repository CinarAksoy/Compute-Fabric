# ADR-010: Private service registry, health checks, and lifecycle isolation

- **Status:** Accepted (Step 13)
- **Date:** 2026-12-30
- **Supersedes / extends:** Extends [ADR-001](0001-controller-and-worker-boundaries.md), [ADR-002](0002-job-attempt-and-lease-protocol.md), [ADR-003](0003-owner-idle-and-gpu-placement.md), [ADR-006](0006-isolated-container-execution.md), [ADR-007](0007-mcp-server-and-delegated-permissions.md), and [ADR-009](0009-agent-sessions-monitoring-and-dispatch.md).

## Context

Steps 1–12 delivered enrolled mTLS Workers, owner-idle preemption, GPU placement, cooperative checkpointing, immutable workspace snapshots, hardened container execution (`go-test`), delegated MCP permissions, automatic compute selection, durable agent sessions, and correlated monitoring. Completing Phase 4 (Agents and services) requires owner-approved private long-running services (such as internal helper APIs, inference endpoints, or reference HTTP health services) without weakening owner priority, preemptible job capacity guarantees, or security boundaries:

1. **Long-running services differ from batch jobs:** A private service stays running across many client requests, requires active health probing, bounded restart backoff with a crash-loop circuit breaker, and a Controller-backed registry.
2. **Strict isolation from preemptible jobs:** Services must never starve or silently collide with `sum`, `batch`, `inventory`, `go-test`, or `gpu_demo` jobs. Active service CPU/RAM reservations must be subtracted from preemptible job capacity, and `idle-only` Workers must refuse always-on services by default.
3. **Owner priority and local safety:** Local emergency stop (`worker stop`) must immediately terminate managed service containers even while disconnected from the Controller. Unrelated host containers (for example game servers or user workloads) must never be touched.
4. **Private-only network exposure and read-only agent discovery:** v1 exposes services strictly on loopback (`127.0.0.1:<port>`) for authenticated SSH port-forwarding or private tailnet links—never public internet ingress (`0.0.0.0`) or third-party hosting. Delegated agents may discover only explicitly allowlisted services and may never deploy, mutate, or stop services.

## Decision

### 1. Service domain model

- **`Service` (`SV<n>`):** Owner-defined desired specification with unique `(owner, alias)` and idempotency key `(owner, subject, idempotency_key)`:
  - Opaque monotonic ID `SV<n>` (`^SV[1-9][0-9]{0,17}$`).
  - Owner-approved `profile_id`, `profile_version`, and immutable SHA-256 `profile_revision`.
  - Optional pinned `target_device_id` (`W<n>`).
  - Desired state: `RUNNING` | `STOPPED`.
  - Reserved `cpu_cores`, `memory_mib`, restart policy (`never` | `on-failure` | `always`), loopback `endpoint_port` within the Worker's approved port range, `health_path`, and `auth_required` flag (secrets are never stored in PostgreSQL or returned by discovery).
- **`ServiceInstance` (`SI<n>`):** Concrete fenced placement on a specific `device_id`:
  - Opaque monotonic ID `SI<n>` (`^SI[1-9][0-9]{0,17}$`) and monotonic per-service `generation` fencing token (`1..999999999999999999`).
  - Runtime states: `PENDING` | `STARTING` | `HEALTHY` | `UNHEALTHY` | `CRASH_LOOP_BACKOFF` | `STOPPING` | `STOPPED` | `LOST`.
  - Partial unique indexes enforce at most one live instance per service and zero loopback port collisions on the same Worker (`PENDING`, `STARTING`, `HEALTHY`, `UNHEALTHY`, `CRASH_LOOP_BACKOFF`, `STOPPING`).
  - Tracks `restart_count`, `consecutive_failures`, `last_health_at`, `last_probe_status`, `last_probe_ms`, bounded redacted `last_diagnostic` (max 256 ASCII chars), `last_reported_at`, and `backoff_until`.
- **`ServiceHealthEvent`:** Bounded append-only transition and restart history (`REGISTERED`, `PLACED`, `STATE_CHANGED`, `RESTARTED`, `HEALTH_PROBE`, `STOP_REQUESTED`, `START_REQUESTED`, `STOPPED`, `LOST`, `CRASH_LOOP`). Retrieved via `GET /v1/services/{id}/events?limit=20` (1..100). Storage cleanup retains up to the newest 100 events per service and purges older rows past the audit retention window.

### 2. Strict policy separation and capacity accounting

- **Capability gating (`service_version = 1`):** Only Workers advertising `Capabilities.service` (`version = 1`) and policy `ALWAYS_ON` or `ON_DEMAND` with verified runtime probes and approved profiles are eligible for service placement. Legacy Workers and Workers with policy `DISABLED` never receive service assignments.
- **`idle-only` protection:** Workers started with `FABRIC_IDLE_ONLY=true` reject `FABRIC_SERVICE_POLICY=ALWAYS_ON` at startup and default to `DISABLED`. Any always-on service assignment (`restart_policy = always` or `policy != ALWAYS_ON` for always-on deployment) is refused both at the Controller scheduler and locally on the Worker.
- **Capacity subtraction for preemptible jobs:** Active service instances on a Worker—including `PENDING`, `STARTING`, `HEALTHY`, `UNHEALTHY`, `CRASH_LOOP_BACKOFF`, `STOPPING`, and `LOST` (until confirmed `STOPPED` or reconciled)—reserve `reserved_cpu_cores` and `reserved_memory_mib`. The Controller subtracts these totals from the Worker's advertised allocatable CPU and RAM before calling `scheduler.SelectAssignment` for any preemptible job (`sum`, `batch`, `inventory`, `go-test`, `gpu_demo`), and reports `reserved_service_cpu_cores`, `reserved_service_memory_mib`, `available_cpu_cores`, and `available_memory_mib` additively on `GET /v1/devices`. Over-budget jobs remain `QUEUED` with `INSUFFICIENT_CAPACITY` diagnostics.
- **Isolated supervisor:** On the Worker, `ServiceSupervisor` runs independently from the single preemptible job slot (`busy`). Running services do not block compatible jobs fitting in remaining headroom, and jobs do not interrupt healthy services.

### 3. Security, network, and container isolation boundaries

- **Owner-approved digest-pinned profiles:** Every service profile is defined in local Worker configuration (`internal/execution/service_profile.go`) with a canonical SHA-256 `profile_revision` covering all security-relevant fields. Images must be preloaded and pinned by `sha256` digest; callers can never supply arbitrary images, shell commands, mounts, ports outside the Worker's range, or environment overrides.
- **Hardened container runtime:** Every service container enforces `--read-only`, `--cap-drop=ALL`, `--security-opt=no-new-privileges:true`, non-root `user`, `--restart=no` (Worker owns restart & backoff, never Docker daemon auto-restart), `--cpus`, `--memory`/`--memory-swap`, `--pids-limit`, bounded `--tmpfs=/tmp:rw,noexec,nosuid,nodev,size=<n>m`, and zero host volume mounts.
- **Loopback-only binding:** Host port bindings must strictly use `127.0.0.1:<host_port>:<container_port>`. `0.0.0.0`, `::`, wildcard, or public interface bindings are rejected at profile validation and again prior to container creation. Optional shared-secret bearer auth is loaded strictly from a Worker-local file (`FABRIC_SERVICE_TOKEN_FILE`), never stored in the Controller database or exposed to MCP/CLI callers.
- **Non-colliding ownership labels & atomic journal:** Managed service containers carry `com.computefabric.managed=true`, `com.computefabric.kind=service`, `com.computefabric.worker_state_hash`, `com.computefabric.device_id`, `com.computefabric.service_id`, `com.computefabric.service_instance_id`, `com.computefabric.service_generation`, `com.computefabric.profile_id`, and `com.computefabric.profile_revision`. Job container recovery (`ContainerRunner.Recover`) explicitly skips `kind=service` containers, and service recovery strictly skips containers missing `kind=service` or matching `worker_state_hash`. Atomic journals under `localstate` (`services-<device>.json` and `services-pending-<device>.json`) reconcile running or orphaned containers across Worker crashes and flush pending `STOPPED` confirmations on reconnect.

### 4. Health probing, bounded restarts, and emergency stop

- **Health probing:** The Worker probes `http://127.0.0.1:<host_port><health_path>` without redirects or proxies using bounded timeouts and response caps. `STARTING` transitions to `HEALTHY` on HTTP 200; consecutive failures past `unhealthy_threshold` transition to `UNHEALTHY`.
- **Exponential backoff and circuit breaker:** Unexpected container exits under `on-failure` or `always` trigger bounded exponential backoff (`1s -> 2s -> 4s -> ... -> 60s`). Once restarts within `restart_window_s` reach `max_restarts_in_window`, the supervisor transitions the instance to `CRASH_LOOP_BACKOFF` and halts automatic restarts until the owner explicitly stops and restarts the service.
- **Stale heartbeat reconciliation:** When a Worker's heartbeat goes stale past `Freshness` (15 s) or the device is revoked/expired, Controller reconciliation marks live service instances `LOST` without claiming confirmed container stop, emits a `LOST` event and audit entry, and excludes them from healthy discovery. When the Worker reconnects with matching `(instance_id, generation)`, `ReportServiceStatus` reconciles the instance back to its true state (`HEALTHY`/`UNHEALTHY`/`STARTING` if desired `RUNNING`, or `STOPPED` if torn down).
- **Emergency stop and revocation:** Detecting `worker stop` (`stop` marker file) or device revocation (`UNAUTHENTICATED`/`PERMISSION_DENIED`) immediately terminates and removes all local managed service containers even while disconnected from the Controller, persists pending `STOPPED` (`confirmed_stopped=true`) reports, and blocks new launches until cleared.

### 5. Authorization and read-only MCP discovery

- **Owner mutations (`services:manage`):** `POST /v1/services`, `POST /v1/services/{id}/stop`, and `POST /v1/services/{id}/start` require non-delegated owner scope `services:manage`. Delegated callers receive `403 FORBIDDEN` (`guidance: "do_not_retry"`), and `ParseCallers` rejects `services:manage` on delegated identities.
- **Scoped read & MCP discovery (`services:read`):** `GET /v1/services`, `GET /v1/services/{id}`, and `GET /v1/services/{id}/events` accept owners with `services:read` or delegated agents with `services:read` and explicit `delegation.allowed_services`. Unpermitted service lookups return `404 NOT_FOUND` (and are omitted from list responses). `fabric-mcp` exposes one read-only tool, `fabric_discover_services` (12th tool overall), returning only allowlisted aliases, health state, profile ID, target Worker availability, reservation summary, and safe private access hints—never host paths, container IDs, tokens, or unpermitted services.

## Consequences

- **Schema migration `008.sql`:** Upgrades cleanly from schemas `1..7` while preserving all existing devices, jobs, attempts, checkpoints, snapshots, artifacts, approvals, sessions, telemetry, and audit history.
- **Backward compatibility:** Protobuf additions (`Capabilities.service`, `SyncServices`, `ReportServiceStatus`) use new field numbers and RPCs; older Workers remain fully compatible and never receive service assignments.
- **Phase 4 completion:** Compute Fabric completes Phase 4 (Agents and services) with durable sessions, correlated monitoring, separate-host compute dispatch, and owner-controlled private services, handing off to Phase 5 (Dashboard, Desktop Tray, and Installer).
