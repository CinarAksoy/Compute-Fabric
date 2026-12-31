# Delivery and acceptance

The first demo starts on a laptop. A job travels through the Oracle controller to the home RTX worker. When the owner returns, the application checkpoints and the worker releases the GPU. When the PC is idle again, the job resumes and produces a verifiable artifact. The MVP should support this workflow in real daily use for one week.

## Development order

| Phase | Planned work | Evidence to collect |
| --- | --- | --- |
| 0 · Validation | Check Oracle and home PC connectivity, architecture, GPU access, and competing tools. Interview 10–20 potential users | Record the actual test topology, setup experience, and user needs |
| 1 · Core, month 1 | Linux controller, Windows/Linux worker prototypes, enrollment, mTLS, CLI, durable queue, logs, heartbeat, basic authorization | Complete a real job across two devices |
| 2 · Intelligent compute, month 2 | Idle detection, GPU/RAM filtering, preemption, cooperative checkpoint SDK, resume | Show that returning to the PC releases resources |
| 3 · Execution, month 3 | Workspace sync, artifacts, trusted container runtime, policies, recovery | Run the failed-test and corrected-rerun workflow and document isolation boundaries |
| 4 · Agents and services, month 4 | MCP, agent identity, basic approvals, registry and health checks, agent state and monitoring | **Software & Oracle ARM64 milestones completed (2026-12-30, Steps 9–13):** delegated MCP server (12 bounded tools), human approvals, automatic compute selection, durable agent sessions (`AS<n>`), correlated monitoring, separate-host Oracle-agent -> home Windows CPU batch dispatch, and owner-controlled private service registry (`SV<n>`/`SI<n>`, schema `8`) verified. Hardware-gated home NVIDIA RTX GPU execution remains pending on [Step 5](plans/controller-step-5.md) |
| 5 · Beta, months 5–6 | Dashboard, tray, installer, documentation, benchmarks, fixes, macOS prototype, external tests | **Software readiness complete (2026-12-30, Steps 14–16, commit `dc579a8`):** Dashboard, pure-Go tray, cross-platform release bundles, `< 10 min` onboarding, and benchmark baseline verified; Tier 2 hardware/interactive trials (NVIDIA RTX Step 5, WSL2 concurrent Step 13, Chrome/taskbar walkthroughs, macOS hardware) and Tier 3 20-tester beta remain open |
| 6 · Later releases | [Phase 6 (Steps 17–19)](phase-6.md): native Linux Worker job runner & multi-OS overflow, Python and TypeScript SDKs, cross-device checkpoint migration, and deterministic replay/evaluation; post-Beta / Phase 6B defers stronger microVM isolation, mobile, managed controller, and Teams | **Phase 6 software & Oracle milestones completed (2026-12-31, Steps 17–19):** native Linux ARM64/AMD64 runner & Windows ↔ Linux overflow (`c0eb8d9`), zero-dep Python & TypeScript SDKs (`43d913d`), and durable cross-device checkpoint migration (`Windows AMD64 -> Oracle Linux ARM64`) + deterministic zero-side-effect replay/evaluation on Oracle `:step19` schema `9` (`7136dba`) verified; hardware-gated Tier 2/3 trials and Phase 6B items remain visibly open |

Month estimates assume a single developer and are provisional.

## Implementation sequence

The [Controller Step 1 plan](plans/controller-step-1.md) covers the HTTP and Worker contracts and their review criteria.

The [Controller Step 2 plan](plans/controller-step-2.md) covers the local Controller core and PostgreSQL verification.

The [Step 3 Worker and CLI plan](plans/controller-step-3.md) records the local CPU workflow. [Step 4](plans/controller-step-4.md) covers Oracle deployment and remote failure tests. [Step 5](plans/controller-step-5.md) begins intelligent compute with owner activity, GPU placement, and measured resource release. [Step 6](plans/controller-step-6.md) adds cooperative checkpoint and resume with a 10,000-record CPU batch.

### Coding-agent workflow

The owner asks a coding agent to run tests and explain failures. The agent selects authorized project files, submits an approved workload, and retrieves structured results. The CLI supports diagnostics and manual recovery.

| Step | Deliverable | Acceptance |
| --- | --- | --- |
| [7 · Workspaces and artifacts](plans/controller-step-7.md) | Immutable snapshots and scoped, resumable file transfer | A programmatic client verifies a remote inventory after the Worker disconnects |
| [8 · Isolated execution](plans/controller-step-8.md) | An owner-approved container profile for project tests | A client identifies a failing Go test from a report, submits a corrected snapshot, and verifies the passing run |
| [9 · MCP and agent permissions](plans/controller-step-9.md) | Local MCP server, delegated identity, cancellation, approvals, and audit | A protocol client completes the remote test-and-fix workflow within delegated permissions |
| [10 · Coding-agent integration](plans/controller-step-10.md) | Real Claude Code and Codex workflows | Both clients completed guided remote runs. Both selected local Go in the unguided baseline. |
| [11 · Automatic compute selection](plans/controller-step-11.md) | Discovery, project preferences, workload matching, and reusable host setup | Completed: both agents achieved `3/3` independent Linux-required runs from MCP server instructions alone, kept native tests local with zero uploads, and completed local + Oracle representative workflows |

### Completing Phase 4 (Agents and services)

| Step | Deliverable | Acceptance |
| --- | --- | --- |
| [12 · Agent sessions, monitoring, and remote dispatch](plans/controller-step-12.md) | Durable agent sessions, correlated monitoring/usage telemetry, multi-workload dispatch (`batch`/`gpu_demo`), and Oracle Controller upgrade | **Completed (2026-12-30, `55c3b5f` / `d7345c0`):** Oracle ARM64 Controller upgraded to `:step12` (schema `7`) after paired-artifact isolated `6 -> 7` & `:step9` rollback rehearsals; Oracle-side agent opened `AS1`, dispatched 10,000-record `batch` `J31` to home Windows Worker `W24`, survived mid-run manual pause (`C2` `3600/10000`) and agent restart, resumed to `SUCCEEDED`, and verified correlated monitoring (`tr_d52105d175a8425d`). Review fixes verified on disposable PostgreSQL 17 (`58/58` integration tests) and redeployed live on Oracle |
| [13 · Private service registry and health checks](plans/controller-step-13.md) | Owner-approved private service profiles, Controller registry, Worker health probes & bounded restarts, strict capacity separation from preemptible jobs, and read-only MCP discovery | **Completed (2026-12-30):** Oracle ARM64 Controller upgraded to `:step13` (schema `8`) with isolated paired-artifact `7 -> 8` & `:step12` rollback rehearsals passing; live hardened Docker ARM64 `service-demo` (`SV1`/`SI1`) reached `HEALTHY` on loopback `127.0.0.1:19100`, survived forced `docker kill` restart back to `HEALTHY` (`restarts=1`), was discovered read-only via `fabric-mcp` (`12` tools; delegated mutation `403 FORBIDDEN`), and tore down on `worker stop` (`0` residual containers). Local PostgreSQL 17 integration tests verify `1..7 -> 8` migration, `idle-only` rejection, bidirectional job/service capacity accounting, `dispatched_at` stop safety, delegated diagnostic redaction, and `LOST -> STOPPED` resolution; concurrent `go-test` + service Docker WSL2 and physical NVIDIA GPU trials remain open. Ready for **Phase 5 (Beta: Dashboard, Desktop Tray, and Installer)** |

### Phase 5 (Beta: Dashboard, desktop tray, and installer)

| Step | Deliverable | Acceptance |
| --- | --- | --- |
| [14 · Owner Web Dashboard and Loopback BFF](plans/controller-step-14.md) | Loopback-only Go BFF (`cmd/fabric-dashboard`) holding Controller CA & bearer token server-side, embedded React/TypeScript/Vite SPA (`apps/dashboard/`) covering Overview, Devices, Jobs, Agents & Approvals, Private Services, and Monitoring & Analytics, plus additive `OpenAPI v1.8.0` `GET /v1/jobs` and `jobs:admin` (`ADR-011`) | **Completed (2026-12-30, commit `48b9399`):** `validate_step1.py` (`135` HTTP examples, `336` links), `apps/dashboard` (`typecheck`, `5/5` Vitest, `build`, `0` runtime audit vulns), Go unit/BFF/MCP/faults + `59/59` PG17 integration tests, live local stack (`P1` approval via BFF -> `fabric-mcp`, `J6` 1M-record `batch` pause/checkpoint `C1 45682/1000000`/resume -> `SUCCEEDED`, `sum -> 5050`, `compute_ms`), and live Oracle ARM64 `:step14` upgrade (schema `8`, zero migration, `0` live attempts, `project-infinity` healthy) verified over loopback SSH tunnel (`J31`, `AS1`, `compute_ms=17171`). Interactive Chrome visual walkthrough skipped (Chrome remote debugging unavailable on host) |
| [15 · Desktop Tray and Local Owner Controls](plans/controller-step-15.md) | Pure-Go zero-CGO native Windows system tray (`cmd/fabric-tray`, `apps/tray/`) + owner-ACL local control/status channel (`internal/localcontrol/`) with live status, one-click pause/resume, offline emergency stop, and zero-content-capture idle/quiet-hours/app-guard policy (`ADR-012`) | **Completed (2026-12-30, commit `bb93fed`):** `CGO_ENABLED=0 -ldflags="-H=windowsgui"` `fabric-tray.exe` (`16.2 MiB` idle RSS, single-instance mutex verified), Linux/AMD64 cross-compile, `validate_step1.py` (`342` links), static privacy API audit (`0` forbidden APIs), `apps/dashboard` (`typecheck`, `18/18` Vitest, build), full `go test ./...` (`197.8 ms` pause reaction, fail-closed `policy.json`), and live disposable PG17 Windows runtime verification (`batch 50000` `PAUSED_LOCAL` in `304 ms`, `C1` checkpoint -> resume -> `SUCCEEDED`, offline `worker stop` mid-job with Controller killed -> Job Object exit `188 ms`, `STOPPED_EMERGENCY`, `0` residual processes, `icacls` owner+SYSTEM ACLs, optional Dashboard `--worker-state` `401` unauth / `200` auth). Interactive desktop menu click/balloon/`notepad.exe` focus and live Docker Desktop sweep remain unverified |
| [16 · Guided Installer, Onboarding, Benchmarks, and Beta Readiness](plans/controller-step-16.md) | Reproducible cross-platform release bundles (`deploy/release/`), guided `fabric init` & Windows/Linux installers (`deploy/installer/`), reproducible benchmark harness (`cmd/fabric-bench`), macOS client cross-compilation & prototype matrix, [quickstart.md](quickstart.md), and tiered Beta release gate | **Completed — Phase 5 software readiness (2026-12-30, commit `dc579a8`):** all 5 `CGO_ENABLED=0 -trimpath -buildvcs=true` bundles built with verified `SHA256SUMS.txt` (`TestVerifyChecksumFile`); clean-dir onboarding **`4.91 s`** enroll (`< 5 min`), **`6.53 s`** first remote job (`J1 sum 1 100 -> 5050`, `< 10 min`), `client.json` zero-secret profile, owner+SYSTEM ACLs, clean uninstall preserving unrelated files; [phase5-baseline.md](benchmarks/phase5-baseline.md) records `174.26 ms` local pause (`< 2 s`), `sum` p50 `2072.21 ms`, `10,000`-record `batch` `0` missing / `0` dup / `0` corrupt (live `J12` + `@5000` barrier `26.36 ms` pause / `567.88 ms` resume), `60 s` idle overhead (`worker` `21.49 MiB`, `fabric-tray` `56.59 MiB`), honest `SKIPPED_DOCKER_UNAVAILABLE` & `HARDWARE_UNAVAILABLE`; full `go test ./...`, `apps/dashboard` (`19/19`), `validate_step1.py`, and disposable PG17 integration (`90.888s`) passed. Tier 2 hardware/interactive trials (Step 5 RTX GPU, Step 13 WSL2 concurrent, Step 14 Chrome, Step 15 taskbar/`notepad.exe`/Docker sweep, macOS hardware) and Tier 3 20-tester beta ([beta-feedback.md](templates/beta-feedback.md)) remain visibly open |

### Phase 6 (Platform expansion: Linux runner, SDKs, migration & replay)

See the [Phase 6 overview](phase-6.md) for why Steps 17–19 are sequenced ahead of broad external Beta and which Phase 6B capabilities (microVM third-party isolation, mobile app, managed cloud Controller, Teams RBAC/billing, and hardware-gated Tier 2/3 trials) remain deferred.

| Step | Deliverable | Acceptance |
| --- | --- | --- |
| [17 · Native Linux Worker job runner and multi-OS fallback](plans/controller-step-17.md) | Linux process-group + optional cgroup v2 job supervisor (`runner_linux.go`), `/proc/meminfo` host telemetry, native `DOCKER_LINUX` `go-test` (ARM64 & AMD64), Windows ↔ Linux CPU overflow, and updated Linux release bundles (`ADR-013`, schema `8`, zero DB migration) | **Completed (2026-12-31, commit `c0eb8d9`):** native Oracle ARM64 Ubuntu 22.04.5 LTS (`6.8.0-1071-oracle`, `pgid_only`, capped `2` CPUs/`1024 MiB`) passed `execution.test`/`telemetry.test`/`localcontrol.test`, headless fail-closed `idle-only` (`W29`, `ACTIVITY_PROBE_UNAVAILABLE`), all 4 workloads (`J32` `sum`, `J33`/`J34` `batch` + barrier `10000`, `J35` `inventory`, `J37`/`J38` `DOCKER_LINUX` `go-test` fail → pass), live Windows `W30` ↔ Oracle `W28` `OS=ANY/ANY` overflow + strict `OS=WINDOWS`/`OS=LINUX` isolation (`J39`–`J45`), mid-run `worker stop` (`J46`, `0` survivors, `STOPPED_EMERGENCY`, `2085 ms` incl. sweep + cooldown), `HTTP 401` hot-reload revocation, `verify-storage` (`65/12/21`), and `project-infinity` untouched; all 5 release bundles (`SHA256SUMS.txt`, `controller-client-full-worker`) & Oracle `install-linux.sh`/`uninstall-linux.sh` verified. Also fixed native Linux `DOCKER_LINUX` `0644`/`0755` bind-mount permissions |
| [18 · Python and TypeScript SDKs](plans/controller-step-18.md) | Zero-mandatory-dep Python 3.10+ SDK (`sdk/python/`) with `compute_fabric.checkpoint` interop helper and examples; strict ESM zero-runtime-dep TypeScript SDK (`sdk/typescript/`) for Node 24 (`ADR-014`, `OpenAPI v1.8.0`, schema `8`, zero DB migration) | **Completed (2026-12-31):** zero-dep Python SDK (`12/12` offline unit + `13/13` live PG17 E2E + `examples/sum_job.py` `J4 -> 5050`), strict ESM TypeScript SDK (`npm audit --omit=dev` `0` vulns, `"dependencies": {}`, `typecheck`, `build`, `8/8` offline + `9/9` live PG17 E2E incl. wrong-CA TLS rejection), bidirectional Go↔Python cooperative checkpoint interop (`PythonToGo` `4500/10000` & `GoToPython` `3000/10000`, `0` missing/`0` dup), Step 16 `client.json` validation, live token-file rotation, `403`/`409` error taxonomy, and zero secret leakage verified |
| [19 · Cross-device checkpoint migration and agent replay/evaluation](plans/controller-step-19.md) | Durable content-addressed checkpoint upload/download (`checkpoint_version = 2`), portable cross-device resume (`Windows AMD64 -> Oracle Linux ARM64`), deterministic zero-side-effect replay & evaluation (`POST /v1/replays`, `fabric eval`), and Oracle `8 -> 9` upgrade (`ADR-015`, `OpenAPI v1.9.0`, `009.sql`) | **Completed (2026-12-31, commit `7136dba`):** `OpenAPI v1.9.0` (`147` HTTP examples) + `19`-RPC `worker.proto` (`70` textproto examples) + `validate_step1.py` (`586` links), `66/66` disposable PG17 integration tests (`1..8 -> 9`, fenced upload/dedup/quota/GC, non-portable pinning, replay idempotency/zero-side-effects), Worker fault tests, `apps/dashboard` (`19/19`), Python (`13/13`) & TypeScript (`8/8`) SDKs, and offline `fabric eval suite` (`3/3`) passed. Oracle ARM64 `:step19` upgraded to schema `9` after paired-artifact isolated `8 -> 9` & `:step14` rollback rehearsals (`JOBS_DIFF=IDENTICAL`); live Windows AMD64 (`W32`) → Oracle Linux ARM64 (`W31`) `500,000`-record migratable `batch` (`J48`, `C4` `11,830/500,000` -> `migrated_from_device_id=W32`) matched reference digest `c14a550d…0662cf` (`0` missing/`0` dup/`0` corrupt), `fabric eval replay --job J48` produced redacted zero-side-effect `EV1` (`4/4`) & strict-policy `EV2` (`5/6` flagging `ROUTING_OS_MISMATCH`), temporary `W31`/`W32` & `step19-owner` revoked (`HTTP 401` hot-reload), `verify-storage` (`27/8/9/0`) and `project-infinity` healthy |

Steps 7–8 use a programmatic test client before MCP integration. The working sequence prioritizes the agent workflow ahead of standalone SDKs. Keep the Step 5–6 physical GPU, input, and sleep/resume trials visible in their verification records.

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
