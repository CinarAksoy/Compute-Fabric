# System design

The v1.0 proposal starts with a Go modular monolith, a worker daemon with platform adapters, and a CLI. The architecture must tolerate a worker going offline or reclaiming its hardware between assignment and completion.

The proposed first CPU milestone is detailed in [ADR-001](adr/0001-controller-and-worker-boundaries.md) for deployment and communication, and [ADR-002](adr/0002-job-attempt-and-lease-protocol.md) for job state and recovery.

## Roles and deployment

| Role | Responsibility | Proposed implementation |
| --- | --- | --- |
| Controller | Enrollment, identity, versioned API, durable queue, scheduler, job state, policies, events | Go and PostgreSQL on a suitable host, initially a Linux VPS |
| Worker | Report capabilities, heartbeat and activity, enforce local policy, execute attempts, manage checkpoints | Go daemon, optional local SQLite state, systemd on Linux, Windows service with a session helper, macOS daemon/agent later |
| Client | Discover devices, submit work, observe results and request control operations | CLI, HTTPS API, Python/TypeScript SDKs, MCP, React/TypeScript dashboard, Tauri tray |

The proposed worker transport is gRPC with mutual TLS (mTLS). Workers initiate secure outbound connections so a home router can keep inbound ports closed. Tailscale or an existing secure network is an option. Payload transfers can bypass the controller. Store artifacts locally or in S3-compatible storage, and use structured logs and OpenTelemetry for observability.

The first test topology has a laptop client, an Oracle Linux VPS controller with an optional CPU worker, and a home Windows worker with an RTX 4060 Ti (8 GB VRAM) and 32 GB RAM. Verify the VPS architecture, available capacity, and network permissions. Reserve CPU and RAM separately for colocated controller and worker processes. VPS uptime is an assumption to test.

## Implemented v1 Controller

The [Step 2 implementation plan](plans/controller-step-2.md) builds the Controller for the first CPU job. HTTPS receives job submissions, device discovery, job lookups, and enrollment requests. A separate gRPC listener authenticates Workers through mutual TLS. The Controller is a single Go process using an eight-connection PostgreSQL pool.

| Go package | Responsibility |
| --- | --- |
| `cmd/controller` | Validate configuration, start listeners, run periodic recovery, drain and shut down |
| `internal/transport` | Validate and decode HTTP requests, authenticate the gRPC connection, map protocol errors |
| `internal/identity` | Caller scope checks, certificate signing and Worker identity |
| `internal/scheduler` | CPU eligibility, retry rules, identifier and lease semantics |
| `internal/store` | Migrations, durable jobs and registrations, assignment transactions, expiry and result persistence |

The client submits a job with an idempotency key and can disconnect immediately. A fresh, ready Worker polls for work and gets a ten-second offer for the oldest eligible job. Acceptance charges the execution budget and grants a 30-second lease. The Worker renews the lease while running and supplies its result after execution. The Controller stores that result and releases the reservation in the same transaction. A lookup after restart retrieves the durable result.

Each assignment has its own attempt ID and a monotonically increasing per-job fencing token. A superseded token cannot update the current job. The Controller reconciles expired attempts at startup, before state operations, and every second. PostgreSQL serializes transactions through one advisory lock, with unique constraints independently enforcing submission identities and live job/device reservations. This simple serialization strategy is appropriate for the initial CPU milestone. A higher-throughput scheduler can later replace it with narrower locks while retaining the invariants.

Follow the [local Controller guide](controller-local.md) to run the service and PostgreSQL acceptance suite. Worker process execution, owner-priority enforcement, and the remote deployment remain subsequent tasks.

## Scheduling and owner priority

1. Filter by reachability, OS, architecture, runtime, authorization, local policy, GPU type, and required VRAM.
2. Rank eligible workers by wait time, available resources, data locality, cost, and interruption risk.
3. Reserve a worker with a lease. The worker rechecks current local conditions and may reject the assignment, returning the job to the queue.
4. On local activity, an idle-only worker immediately blocks new work. It gives running work a bounded grace period to stop or checkpoint, then terminates it if necessary.

| Policy | Admission rule |
| --- | --- |
| Idle-only | Admit after the configured idle interval and yield when the owner returns |
| Adaptive | Admit limited work within owner-defined reserves and activity thresholds |
| Always-on | Continuously accept eligible work while reserving resources for services |
| Scheduled / on-demand | Admit during configured windows or after a manual trigger |
| Overflow | Use an alternative worker when primary devices are unavailable |

Signals may include time since input, active application category, CPU/GPU/RAM/VRAM usage, temperature, disk, battery or power, connectivity, and blocked hours. Availability varies by platform. Use hysteresis or cooldowns to avoid rapid switching. Five minutes idle followed by preemption on game launch is an example policy. GPU utilization limits depend on device and runtime support. The proposed hardware adapters include NVIDIA NVML and platform-specific OS/Apple adapters.

## Durable execution

| Mode | What happens on interruption |
| --- | --- |
| Restartable | Stop and run from the beginning on the next attempt |
| Suspendable | Freeze the process temporarily. It may retain RAM and VRAM |
| Checkpointable | The application saves progress, then exits to release resources |
| Migratable | Resume on another worker with a compatible runtime and checkpoint format |

Normal execution follows `QUEUED → LEASED → RUNNING → SUCCEEDED / FAILED`. Cooperative preemption follows `RUNNING → CHECKPOINTING → PAUSED → QUEUED` in the later GPU milestone. In the first CPU contract, heartbeat loss blocks new assignments, while running lease expiry determines when an accepted attempt becomes `LOST`. Record transitions transactionally, reconcile after scheduler restart, and reject late results from superseded leases using fencing tokens. Retry only when the job policy permits it. External effects require idempotency handling and appropriate approval because an attempt may execute more than once.

### Checkpoint and resume protocol

1. The application receives an SDK checkpoint request. It writes versioned output files and an atomic manifest containing job ID, attempt ID, format version, progress, runtime, and checksum.
2. The worker transfers the complete checkpoint to durable storage or registers a verified local copy. The controller marks the job paused only after commit.
3. Resume creates a new attempt with the last verified checkpoint as input. If no compatible worker can access and restore it, wait or restart from the beginning when policy permits.
4. If the grace period expires, terminate the process to honor owner priority. Recovery can preserve progress through the last durable checkpoint.

Example checkpoint contents include completed record IDs for embeddings, model and optimizer state plus training step for PyTorch, or completed media segments. General process snapshots, CUDA checkpointing, and CRIU are research topics. Cross-platform resume depends on workload compatibility.

## Runtime, workspaces, and services

Start with a controlled process runner for trusted owner code. Later options include Linux containers, WSL2/Docker on Windows, and a platform-specific macOS runtime. Select OCI images by target architecture. A CUDA workload needs an explicitly compatible target to resume.

Each job defines a working directory, input manifest, dependency versions or image digest, resource request, environment references, and output directory. Verify files by content hash. Plan incremental sync, transfer size limits, interrupted upload recovery, and cleanup. Apply access controls and retention to logs, model weights, reports, screenshots produced by jobs, and checkpoints.

Batch work fits idle-only or adaptive policies. Workflows add dependency graphs and retries. Development environments reserve resources, and background agents require persistent state and permissions. Long-running services such as FastAPI, Node.js, or Ollama need a registry, health checks, restart policy, port forwarding, and authenticated private endpoints. Separate always-on services from preemptible jobs. Stateful databases require explicit volume persistence, backup, and consistency design before relocation.

## Identity, privacy, and isolation

- Enroll devices with short-lived, single-use tokens. Authenticate devices with certificates and mTLS, and support credential rotation and revocation.
- Default file access to denied. Grant only the job workspace and allowlisted files. Run workers under limited accounts with platform-specific privileges.
- Use short-lived secret access, encryption at rest, redacted logs, and artifacts free of plaintext secrets. Apply egress policy, timeouts, CPU/RAM/disk limits, and supported GPU controls.
- Use trusted images, signed releases, checksums, dependency scans, security updates, and audit events free of sensitive data.
- Keep emergency stop and owner-priority enforcement local during disconnection. Collect only necessary activity signals, exclude keystroke contents and personal screenshots, and provide retention and deletion controls.
- The initial trust boundary covers the owner's devices and trusted code. Third-party code would require stronger isolation such as VMs or microVMs, distinct identities, and stricter network and file boundaries.

## Domain model and proposed repository layout

| Object | Core data or role |
| --- | --- |
| Device | Identity, OS/architecture, capabilities, policy, heartbeat |
| JobSpec | Command, workspace, resources, interruption mode, retry policy, priority |
| Attempt / Lease | Assigned worker, expiry, fencing token, execution state |
| Checkpoint | Manifest, artifact reference, compatibility metadata |
| Artifact | Digest, storage URI, retention |
| Policy, Agent, Approval, Service, AuditEvent | Owner rules, scoped callers, human decisions, service registration, and accountability |

The proposed monorepo groups binaries in `cmd/{controller,worker,fabric}/`; private packages in `internal/{scheduler,execution,policy,identity,store,transport,artifact,checkpoint,telemetry}/`; and protocol definitions in `proto/` and `api/`. SDKs would live in `sdk/{python,typescript}/`, with `integrations/mcp/`, `apps/{dashboard,tray}/`, `deploy/`, and `tests/{integration,e2e,faults}/` alongside `docs/`.

Source: [Turkish design v1.0](../Compute_Fabric_Urun_ve_Teknik_Tasarim_v1.0.pdf), pp. 4–9, 12, 16.
