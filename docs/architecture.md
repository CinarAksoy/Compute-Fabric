# System Architecture

Compute Fabric is a self-hosted distributed compute platform implemented as a single Go module (`cmd/` + `internal/` + `apps/tray/` + `integrations/mcp/`) paired with an embedded React + TypeScript + Vite Owner Web Dashboard (`apps/dashboard/` -> `internal/dashboard/dist/`). Its architecture is engineered around one non-negotiable invariant: **the local machine owner always retains priority and offline stop authority, even during a Controller outage or network partition.**

All major architectural boundaries are recorded in [ADR-001](adr/0001-controller-and-worker-boundaries.md) through [ADR-015](adr/0015-checkpoint-migration-and-replay-eval.md), the step-by-step delivery history (Phases 1–6 · Steps 1–19) is tracked in [roadmap.md](roadmap.md) and [phase-6.md](phase-6.md), and the wire contracts live in [OpenAPI v1.9.0](../api/v1/openapi.yaml) and [worker.proto](../proto/fabric/worker/v1/worker.proto) (`19` unary mTLS RPCs).

---

## 1. High-Level Topology

```mermaid
flowchart TB
  subgraph Clients["Owner & Coding-Agent Clients"]
    CLI["fabric CLI\n(cmd/fabric)"]
    Dash["Owner Web Dashboard\n(cmd/fabric-dashboard + apps/dashboard)\nLoopback BFF + Embedded SPA"]
    MCP["Local MCP Server (stdio)\n(cmd/fabric-mcp + integrations/mcp)\n12 Bounded Tools"]
    Agent["Coding Host\n(Claude Code / Codex / Go AgentClient)"]
    Agent --> MCP
  end

  subgraph ControlPlane["Controller (cmd/controller · Linux ARM64/AMD64 or Windows)"]
    HTTP["HTTPS v1.9.0 API\nTLS 1.3 · Hot-Reloaded callers.json"]
    GRPC["mTLS gRPC WorkerService\n19 Unary RPCs · Ed25519 Client Certs"]
    Sched["Scheduler, Policy & Reconciler\n(1 s expiry loop + TX advisory lock)"]
    PG[("PostgreSQL 17\nSchema v9 · 21 Tables")]
    Vol[("Artifact Volume\nOpaque Content-Addressed Blobs")]
    HTTP --> Sched
    GRPC --> Sched
    Sched --> PG
    Sched --> Vol
  end

  subgraph WorkerHost["Worker Node (cmd/worker · Outbound mTLS Only)"]
    WD["Worker Daemon\nLease Watchdog · IdleGate · Local Control"]
    HostRun["Host Job Runner\nWindows Job Objects\n(sum, batch, inventory, gpu_demo)"]
    ContRun["Container Runner (Docker WSL2/Linux)\nHardened go-test + PID-1 Watchdog"]
    SvcSup["ServiceSupervisor\nIsolated Private Services\n(127.0.0.1 only · ICC-disabled bridge)"]
    Tray["Native Windows Tray\n(cmd/fabric-tray + apps/tray)\nZero Sockets · Owner-ACL Files"]
    WD --> HostRun
    WD --> ContRun
    WD --> SvcSup
    Tray <-->|status.json / pause / stop / policy.json| WD
  end

  CLI -->|HTTPS Bearer| HTTP
  Dash -->|HTTPS Server-Side Token| HTTP
  MCP -->|HTTPS Delegated Token| HTTP
  WD -->|Outbound mTLS gRPC| GRPC
```

---

## 2. Core Components & Codebase Layout

### Executables (`cmd/`)

| Binary | Responsibility |
| --- | --- |
| `cmd/controller` | Single-process Control Plane: TLS 1.3 HTTPS API (`OpenAPI v1.9.0`), mTLS gRPC `WorkerService` (`19` unary RPCs), PostgreSQL schema `v9` store (`21` tables), scheduler, 1-second lease/service/session reconciler, artifact & durable checkpoint volume manager, deterministic zero-side-effect replay evaluator, and admin subcommands (`issue-token`, `inspect-token`, `revoke-token`, `revoke-device`, `verify-storage`). |
| `cmd/worker` | Compute daemon & offline owner-control CLI (`enroll`, `start`, `stop`, `status`, `pause`, `resume`, `policy`, `version`). Enforces local owner priority, monotonic lease deadlines, Windows Job Object & Linux process-group/cgroup-v2 supervision, cooperative & portable checkpoints, snapshot staging, container runs, and isolated private services. |
| `cmd/fabric` | Owner CLI: guided onboarding (`fabric init client|worker`), device discovery, job lifecycle (`run`, `retry`, `jobs`, `job`, `pause`, `resume`, `cancel`), human approvals (`approvals`), agent sessions (`sessions`), private services (`services`), replay evaluation (`eval`), monitoring (`monitor`), and audit queries (`audit`). |
| `cmd/fabric-dashboard` | Loopback-only Go BFF embedding the compiled React/Vite SPA (`internal/dashboard/dist/`). Holds Controller credentials server-side, authenticates browsers via a one-time `#launch=<token>` exchange into an `HttpOnly; SameSite=Strict` cookie + CSRF token, and exposes optional same-host `--worker-state` controls. |
| `cmd/fabric-tray` | Pure-Go zero-CGO native Windows system tray (`-H=windowsgui`) built over platform-neutral `apps/tray/` presenter/icons and `internal/localcontrol/` files. Opens zero network ports. |
| `cmd/fabric-mcp` | Local stdio MCP server exposing 12 strictly bounded tools (`integrations/mcp/`) with out-of-repo owner config, durable operation journal, automatic compute selection, and prompt-injection output tagging. |
| `cmd/fabric-bench` | Reproducible benchmark harness emitting structured JSON and Markdown baselines (`docs/benchmarks/phase5-baseline.md`). |
| `cmd/watchdog` | Static Linux ELF PID-1 container lease and runtime watchdog mounted read-only inside `go-test` containers. |
| `cmd/{sum,gpu_demo,batch,inventory,service_demo}` | Trusted preinstalled workloads: CPU `sum`, opt-in NVIDIA CUDA PTX JIT `gpu_demo`, cooperative checkpoint `batch`, immutable snapshot `inventory`, and hardened HTTP reference private service `service_demo`. |

### Internal Packages (`internal/`)

| Package | Responsibility |
| --- | --- |
| `internal/transport` | HTTPS router, strict JSON validation, trace/request ID correlation, structured JSON stderr logs, mTLS gRPC `WorkerAuth` interceptor, and `WorkerService` RPC handlers. |
| `internal/identity` | Hot-reloading `callers.json` (`ReloadableCallers`), static vs delegated caller policy enforcement, 18 granular scopes, Ed25519 CSR verification, and 30-day `urn:fabric:worker:W<n>` certificate issuance. |
| `internal/scheduler` | Pure scheduling rules, canonical `JobSpec` normalization & SHA-256 fingerprinting, capability/GPU/checkpoint/workspace/container/service matching, capacity subtraction, retry & fencing semantics. |
| `internal/store` | PostgreSQL 17 `pgx/v5` pool (max 8 connections), embedded migrations (`001.sql`–`009.sql`, schema version `9`, `21` tables), transaction advisory lock serialization, atomic assignment/checkpoint/artifact/approval/session/service/replay transitions, and storage integrity verification. |
| `internal/artifact` | Persistent content-addressed blob & staging volume (`FABRIC_ARTIFACT_DIR`) with opaque storage keys, atomic publish, and reader pinning against concurrent cleanup. |
| `internal/worker` | Worker orchestration loop: heartbeats, claim/accept/renew/report state machine, cooperative checkpoint coordination, workspace staging/artifact upload, `ServiceSupervisor`, and local-control poller (`200 ms`). |
| `internal/execution` | Host process runner (`Windows Job Objects` with `KILL_ON_JOB_CLOSE`; Linux process-group + optional delegated cgroup v2 supervisor in `runner_linux.go`), Docker `ContainerRunner` (`go-test` v1), and `ServiceRunner` (dedicated ICC-disabled bridge, `127.0.0.1` loopback bind). |
| `internal/policy` | Owner-idle gate (`IdleGate`, hysteresis/cooldowns, active console check) and local policy evaluation (quiet hours, foreground executable exclusions). |
| `internal/telemetry` | Hardware & privacy-preserving activity probes: Windows `GetLastInputInfo` + active console session check, optional foreground `.exe` basename guard, CPU/RAM resources, and NVIDIA NVML GPU inventory. |
| `internal/localcontrol` | Owner-ACL local control files (`status.json`, `pause`, `stop`, `policy.json`), PID + freshness liveness verification, emergency-stop confirmation, and fail-closed `policy.json` validation. |
| `internal/localstate` | Cross-platform owner-only state directory resolution (`%LOCALAPPDATA%`, `~/Library/Application Support`, `$XDG_CONFIG_HOME`), directory locking, Windows DACL / Unix `0700` ACLs, and atomic durable file writes. |
| `internal/checkpoint` | Immutable segment writer, canonical checkpoint manifests, verification, and cooperative child-process signaling (`batch`). |
| `internal/workspace` | Deterministic local workspace capture, cross-platform safe POSIX path validation, pre-read secret exclusions (`.git`, `.env*`, keys), reparse/symlink rejection, and mid-capture mutation detection (`ErrSourceChanged`). |
| `internal/gotest` | `go test -json` event stream parser producing structured `test-report.json` classifications, failure summaries, and bounded diagnostics. |
| `internal/client` | Typed HTTPS `AgentClient`, mTLS enrollment helper, CLI `client.json` profile loader, and private service client helpers. |
| `internal/dashboard` | Loopback BFF server, embedded SPA asset handler (`//go:embed dist`), launch-token session/CSRF/CSP middleware, bounded verified artifact preview/download, and optional `/api/local-worker/*` handlers. |
| `internal/demo` | Shared argument validation and deterministic reference algorithms for `sum`, `gpu_demo`, and `batch`. |
| `internal/buildinfo` | Reproducible release build metadata (`Version`, `Commit`, `Date`) injected via `-ldflags -X`. |

---

## 3. Authoritative Data Model (PostgreSQL Schema v9 · 21 Tables)

PostgreSQL is the single durable writer for all coordination state. All mutable transitions acquire a PostgreSQL transaction advisory lock and sample `clock_timestamp()` under the lock, while unique constraints independently enforce idempotency and live reservations.

| Migration | Tables & Sequences Added | Capabilities Unlocked |
| --- | --- | --- |
| `001.sql` | `jobs`, `devices`, `enrollment_tokens`, `attempts` (`job_ids`, `worker_ids`, `attempt_ids`) | Enrollment, mTLS devices, idempotent CPU jobs, single-slot leasing & fencing |
| `002.sql` | Nullable `selected_gpu_id` on `attempts` | Opt-in NVIDIA GPU v1 placement |
| `003.sql` | `checkpoints`, `job_controls` (`checkpoint_ids`) | Cooperative checkpointing (`CHECKPOINTING`/`PAUSED`), manual pause/resume |
| `004.sql` | `blobs`, `snapshots`, `snapshot_blobs`, `upload_sessions`, `upload_session_blobs`, `artifacts`, `artifact_uploads`, `audit_events` | Immutable workspace snapshots, resumable chunked transfers, fenced artifacts, audit log |
| `005.sql` | Nullable `profile_revision`, `image_digest` on `attempts` | Isolated offline `go-test` container execution provenance |
| `006.sql` | `approvals` (`approval_ids`), cancellation & `project_alias` columns | Delegated MCP identities, explicit job cancellation, single-use human approvals |
| `007.sql` | `agent_sessions`, `job_telemetry`, `agent_session_usage` (`agent_session_ids`), `session_id`/`trace_id` correlation | Durable agent sessions (`AS<n>`), end-to-end trace correlation, p50/p95 monitoring |
| `008.sql` | `services`, `service_instances`, `service_health_events`, `service_controls` (`service_ids`, `service_instance_ids`) | Owner-controlled private service registry, health probes, bounded restarts, capacity reservation |
| `009.sql` | `checkpoint_uploads`, `checkpoint_upload_blobs`, `checkpoint_blobs`, `replay_evaluations` (`checkpoint_upload_ids`, `replay_evaluation_ids`), portable checkpoint & `migrated_from_device` columns | Durable content-addressed cross-device checkpoint migration (`checkpoint_version = 2`) and deterministic zero-side-effect replay/evaluation (`POST /v1/replays`, `fabric eval`) |

> [!NOTE]
> Steps 14–18 (Owner Web Dashboard, Desktop Tray, guided installer & benchmarks, native Linux Worker runner, and zero-dependency Python/TypeScript SDKs) ran cleanly on schema version `8`; Step 19 introduced additive migration `009.sql` (`schema 9`), `OpenAPI v1.9.0`, and `4` checkpoint-blob RPCs (`19` unary RPCs total on `WorkerService`). See [roadmap.md](roadmap.md) and [phase-6.md](phase-6.md) for the complete Step 1–19 verification history.

---

## 4. Job Lifecycle, Leasing & Fencing

```mermaid
stateDiagram-v2
  [*] --> QUEUED : POST /v1/jobs (Idempotency-Key)
  QUEUED --> LEASED : ClaimWork (10 s offer, fencing_token++)
  LEASED --> QUEUED : Offer expired / RejectAttempt (pre-launch)
  LEASED --> RUNNING : AcceptAttempt (30 s lease, budget charged)
  RUNNING --> QUEUED : RejectAttempt (confirmed_never_launched, refund)
  RUNNING --> RUNNING : RenewLease (sequential, +30 s)
  RUNNING --> CHECKPOINTING : Owner activity / manual pause (batch)
  CHECKPOINTING --> PAUSED : CommitCheckpoint (verified + exited, refund)
  PAUSED --> QUEUED : Owner idle again / POST /v1/jobs/{id}/resume
  RUNNING --> SUCCEEDED : ReportResult (EXITED code 0)
  RUNNING --> FAILED : ReportResult (error/timeout/stop, no retry)
  RUNNING --> QUEUED : ReportResult / Lease expiry (retry budget left)
  RUNNING --> LOST : Lease expired (no loss retry)
  QUEUED --> CANCELLED : POST /v1/jobs/{id}/cancel
  LEASED --> CANCELLED : POST /v1/jobs/{id}/cancel
  PAUSED --> CANCELLED : POST /v1/jobs/{id}/cancel
  RUNNING --> CANCELLED : Cancel confirmed / unreachable
  SUCCEEDED --> [*]
  FAILED --> [*]
  LOST --> [*]
  CANCELLED --> [*]
```

### Fixed v1 Timing & Lease Invariants

| Parameter | Value | Enforcement |
| --- | --- | --- |
| Heartbeat / Freshness | `5 s` interval / `< 15 s` fresh | Heartbeat freshness governs admission; active attempts rely on their own lease. |
| Offer lifetime | `10 s` | Authorizes acceptance only; never consumes execution budget. |
| Running lease | `30 s` | Renewed every `10 s` with strictly sequential `renewal_sequence`. |
| Local stop margin | `5 s` | Worker computes `local_deadline = monotonic_request_start + remaining_ms - 5000ms` (no wall-clock dependency). |
| Fencing tokens | Monotonic `1..999999999999999999` | Every attempt update validates `(worker_id, attempt_id, fencing_token, unexpired)`. Superseded attempts always fail with `FAILED_PRECONDITION`. |
| Reconciliation | Startup, pre-op, and every `1 s` | Database clock equality (`now >= expires_at`) expires leases before late updates can commit. |

---

## 5. Scheduling, Owner Priority & Capacity Isolation

1. **Eligibility filtering:** Active mTLS registration, fresh heartbeat (`< 15 s`), `AVAILABILITY_READY`, matching owner, unreserved job slot, compatible OS/architecture, required command/workspace/capability version (`gpu_version`, `checkpoint_version`, `workspace_version`, `container_version`, `cancel_version`), and sufficient remaining CPU/RAM after subtracting active private service reservations (`reserved_service_cpu_cores`, `reserved_service_memory_mib`).
2. **Deterministic placement:** Selects the oldest eligible queued job by numeric job ID. GPU jobs deterministically bind one stable NVIDIA UUID (`CUDA_PTX_60`, `>= 256 MiB` allocatable VRAM after reserve) and **never** fall back to CPU.
3. **Owner-idle admission (`ADR-003`, `ADR-012`):**
   - `IdleGate` samples Windows `GetLastInputInfo` every `100 ms` independently of heartbeats and RPCs.
   - Requires the active unlocked console session, default input desktop, continuous idle duration (default `5 m`), and `2 s` recovery cooldown.
   - Reserves 1 logical CPU (when `> 1` available), `512 MiB` RAM, and `256 MiB` VRAM.
   - Local `policy.json` hot-reloads every `200 ms` (supporting quiet hours and optional foreground `.exe` basename guards) and fails closed to `POLICY_ERROR` if malformed.
4. **Cooperative checkpoint & resume (`ADR-004`):**
   - On owner activity or manual pause (`POST /v1/jobs/{id}/pause`), `batch` writes immutable record segments and an atomic manifest within a bounded save grace period (`4 s` default), exits, and commits `CHECKPOINTED`/`PAUSED` (refunding the execution charge).
   - Owner-activity pauses automatically requeue when the bound Worker becomes idle again; manual pauses require explicit `POST /v1/jobs/{id}/resume` (and respect owner `jobs:admin` holds).

---

## 6. Workspaces, Containers, Agents & Private Services

- **Immutable workspace snapshots & artifacts (`ADR-005`):** Clients capture sorted relative POSIX manifests (`S<n>`, SHA-256 `manifest_digest`), excluding `.git`, `.env*`, and keys prior to reading bytes, and stream only missing blobs via resumable HTTP `PATCH`. Workers stage inputs over mTLS gRPC (`32 KiB` chunks) and commit declared output artifacts (`R<n>`) atomically inside `ReportResult`.
- **Isolated `go-test` containers (`ADR-006`):** Runs `go test -json -count=1 ./...` in a preloaded digest-pinned Linux/AMD64 image with `--network=none`, `--read-only`, `--cap-drop=ALL`, `no-new-privileges`, non-root `65532:65532`, cgroup v2 CPU/RAM/PIDs limits, and the static Linux PID-1 `watchdog` enforcing lease expiry autonomously even if the Windows Worker crashes.
- **Coding-agent MCP & automatic compute selection (`ADR-007`, `ADR-008`, `ADR-009`):** `fabric-mcp` exposes 12 strictly bounded tools over stdio using an out-of-repo owner config and private operation journal. `fabric_discover_profiles` returns deterministic read-only route recommendations (`local`, `fabric`, `wait`, `blocked`, `unsupported`, `no_op`), `fabric_session` manages durable `AS<n>` sessions with optimistic locking and secret rejection, and every tool call propagates a fresh `X-Fabric-Trace-Id`.
- **Private services (`ADR-010`):** Managed by a dedicated `ServiceSupervisor` (`SyncServices` / `ReportServiceStatus`) completely separate from the single preemptible job slot. Services bind strictly to `127.0.0.1:<port>` on an ICC-disabled Worker bridge, run HTTP health probes with bounded exponential restart backoff (`1 s -> 60 s`) and `CRASH_LOOP_BACKOFF` circuit breaking, and tear down immediately on `worker stop` or device revocation.

---

## 7. Further Reading

- [Security Architecture, Trust Boundaries & Privacy Model](security-and-privacy.md)
- [Owner Web Dashboard & Desktop Tray Guide](dashboard-and-tray.md)
- [Configuration, Binaries & Scopes Reference](configuration.md)
- [Controller v1 Wire Contract](contracts/controller-v1.md) & [OpenAPI v1.9.0](../api/v1/openapi.yaml)
- [Delivery Roadmap & Step 1–19 Verification History](roadmap.md) & [Phase 6 Overview](phase-6.md)
- [Phase 5 Reproducible Benchmark Baseline](benchmarks/phase5-baseline.md)
- [Development, Testing & Release Guide](development.md)
- [Original Turkish Product & Technical Design v1.0](../Compute_Fabric_Urun_ve_Teknik_Tasarim_v1.0.pdf)
