# Delivery and acceptance

The first demo starts on a laptop. A job travels through the Oracle controller to the home RTX worker. When the owner returns, the application checkpoints and the worker releases the GPU. When the PC is idle again, the job resumes and produces a verifiable artifact. The MVP should support this workflow in real daily use for one week.

## Development order

| Phase | Planned work | Evidence to collect |
| --- | --- | --- |
| 0 · Validation | Check Oracle and home PC connectivity, architecture, GPU access, and competing tools. Interview 10–20 potential users | Record the actual test topology, setup experience, and user needs |
| 1 · Core, month 1 | Linux controller, Windows/Linux worker prototypes, enrollment, mTLS, CLI, durable queue, logs, heartbeat, basic authorization | Complete a real job across two devices |
| 2 · Intelligent compute, month 2 | Idle detection, GPU/RAM filtering, preemption, cooperative checkpoint SDK, resume | Show that returning to the PC releases resources |
| 3 · Execution, month 3 | Workspace sync, artifacts, trusted container runtime, policies, Python SDK, recovery | Document crash-test results and isolation boundaries |
| 4 · Agents and services, month 4 | MCP, agent identity, basic approvals, registry and health checks, agent state and monitoring | An agent on Oracle uses the home GPU for a job |
| 5 · Beta, months 5–6 | Dashboard, tray, installer, documentation, benchmarks, fixes, macOS prototype, external tests | Measure setup success, repeat use, and concrete benefits |
| 6 · Later releases | Advanced checkpointing and migration, stronger isolation, replay and evaluation, TypeScript SDK, mobile, managed controller, Teams | Validate prerequisites as each capability enters scope |

Month estimates assume a single developer and are provisional.

## First engineering tasks

Follow the [Controller Step 1 implementation plan](plans/controller-step-1.md) for the first two tasks, including the HTTP and Worker contracts and their review criteria.

Use the [Controller Step 2 implementation plan](plans/controller-step-2.md) to build and verify the local Controller core before the Oracle deployment in task 3.

The [Step 3 Worker and CLI plan](plans/controller-step-3.md) records the local CPU workflow. [Step 4](plans/controller-step-4.md) covers Oracle deployment and remote failure tests. [Step 5](plans/controller-step-5.md) begins intelligent compute with owner activity, GPU placement, and measured resource release. [Step 6](plans/controller-step-6.md) adds cooperative checkpoint and resume with a 10,000-record CPU batch.

1. Review [ADR-001](adr/0001-controller-and-worker-boundaries.md) for controller, worker, transport, and deployment boundaries.
2. Review [ADR-002](adr/0002-job-attempt-and-lease-protocol.md) for the job state machine, lease and fencing semantics, retry rules, and checkpoint protocol. Specify the versioned API and worker protocol before building the scheduler.
3. Stand up the controller skeleton on Oracle. Enroll the home worker securely and observe its heartbeat.
4. Run a CPU job from the CLI and verify logs and results. Discover GPU capability, then run a compatible remote GPU job.
5. Build an idle-aware batch demo that checkpoints and resumes. Automate owner-return and disconnection scenarios. Exercise eligible job rescheduling on a Linux CPU worker.

Track OS and GPU capabilities by platform, beginning with Windows RTX and Linux. Validate outbound connectivity, sleep and recovery behavior, and controller backup. Consider Wake-on-LAN only on compatible networks and hardware. Keep unverified platform assumptions visible in test results.

## Acceptance targets

These are engineering targets for future measurements.

| Area | Passing evidence |
| --- | --- |
| Setup | With prerequisites ready, enroll the first worker in under 5 minutes and run the first remote job in under 10 minutes |
| Local activity | Block admission of new jobs within 2 seconds of local input |
| Resource release | Measure GPU memory release within the configured grace period for a checkpoint-aware sample |
| Resume | Process 10,000 records, resume from the last verified checkpoint, and check the output for missing and duplicate records |
| Fault handling | Exercise controller kill/restart, offline worker, network partition, and lease expiry. Check reconciliation and rejection of stale results |
| Security | Verify unauthorized enrollment and job rejection, token revocation, access boundaries, secret redaction, and local emergency stop |
| Compatibility | Exercise Windows/Linux and x86_64/ARM64 capability matching. Incompatible work must never be assigned |
| Beta | Target 20 testers and record setup success, repeat usage, and interviews about actual benefit |

The two-second target measures admission blocking. GPU memory release has its own measurement against the workload's grace period.

## Test strategy and release decision

Use unit tests for scheduler scoring, job transitions, policies, and idempotency. Integration tests should exercise the controller/worker protocol and storage. Run end-to-end tests on Oracle and the home PC. Inject disk-full conditions, interrupted uploads, worker crashes, duplicate deliveries, and controller reboots. Check authorization and sandbox boundaries against the threat model.

Record CPU/GPU job duration, checkpoint duration, resource-release latency, worker overhead, estimated energy use, failed retries, and the rate of user intervention. A failure in security or owner-priority tests blocks a broad beta release.

Source: [Turkish design v1.0](../Compute_Fabric_Urun_ve_Teknik_Tasarim_v1.0.pdf), pp. 4–6, 12–16.
