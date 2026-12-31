# Step 8 · Isolated test execution for coding agents

**Status — Implemented; software, PostgreSQL 17, Windows + Docker Desktop WSL2 runtime, and Oracle remote agent workflow verified on 2026-12-28.** Depends on [Step 7](controller-step-7.md) for immutable inputs, verified output, and scoped transfers. This step covers trusted owner projects on owner-controlled hardware. Third-party workloads require a separate isolation review.

**User request:** “Run the tests for my current changes and tell me what failed.”

The coding agent discovers an eligible Worker, captures the approved project files, and submits a named test profile. The Worker runs the snapshot in a fresh container. The agent reads a structured failure report, makes an authorized correction in the local working tree, and submits a new snapshot. The original failure stays available for comparison.

**First milestone.** Run an offline Go fixture with one intentional assertion failure. Retrieve the package, test name, expected value, actual value, and source location through the Step 7 client. Repeat with the corrected snapshot and verify a passing report. Start with a standard-library-only fixture to make the run reproducible without network access.

## 8.1 Choose and verify the runtime

- [x] Draft [ADR-006](../adr/0006-isolated-container-execution.md) covering authority, supported OS and architecture, runtime prerequisites, image provenance, limits, cleanup, and failure handling. Verified Linux containers (`linux/amd64`) on the existing Windows/amd64 Worker through an owner-configured local Docker Engine with WSL2 (`DOCKER_WSL2`).
- [x] Built and ran disposable platform probes running a digest-pinned image (`golang@sha256:8bee1901f1e530bfb4a7850aa7a479d17ae3a18beb6e09064ed54cfd245b7191`) as non-root `65532:65532`, verifying Windows path mapping, read-only mounts, `tmpfs` `exec`/`noexec` permissions, cgroup v2 CPU/memory/PIDs enforcement, and descendant cleanup.
- [x] Implemented an independent runtime-side static Linux/amd64 PID-1 lease and runtime watchdog ([cmd/watchdog/main.go](../../cmd/watchdog/main.go)) that polls `/run/fabric-control/deadline` and `/run/fabric-control/stop` in-process without forking, terminating the container and all descendants via kernel PID-namespace reaping even if the Windows Worker crashes (`TerminateProcess`) or loses daemon connectivity.
- [x] Advertise `capabilities.container` and `go-test` only when all required runtime controls (Linux Docker Engine, cgroup v2 memory & PIDs limits, seccomp, ELF watchdog binary, and exact local pinned image digest + platform) pass live probing. Missing controls disable only the container profile while preserving `sum`, `gpu_demo`, `batch`, and `inventory`.

**Exit check.** Killed the host client/Worker during a long-running probe and live Worker run; verified the container and descendants exited autonomously by the safe lease deadline (`ExitCode=137`). Documented platform restrictions (interactive WSL2 session, `tmpfs` cgroup memory accounting, host suspend/resume clock checks, single-tenant trust boundary) in [ADR-006](../adr/0006-isolated-container-execution.md).

## 8.2 Define a constrained execution profile

The owner installs and enables a versioned profile. The agent requests its ID and a snapshot. The Worker resolves every privileged setting from its own approved configuration.

| Profile field | Implemented v1 rule (`internal/execution/profile.go`) |
| --- | --- |
| ID and version | `go-test` version 1, `LINUX/AMD64` CPU target |
| Image | Owner-approved Go toolchain image pinned by immutable `sha256` digest and platform (`golang@sha256:8bee1901f1e530bfb4a7850aa7a479d17ae3a18beb6e09064ed54cfd245b7191`, preloaded locally; never auto-pulled) |
| Operation | Fixed argument vector `["/usr/local/go/bin/go", "test", "-json", "-count=1", "./..."]` supervised by `/run/fabric-bin/watchdog` with `GOTOOLCHAIN=local`, `GOPROXY=off`, `GOSUMDB=off` |
| Files | Read-only input snapshot (`/workspace/src:ro`), read-only control dir (`/run/fabric-control:ro`), private bounded `tmpfs` `/tmp` (`128 MiB`, `exec,nosuid,nodev`) and `/cache/go-build` (`256 MiB`, `noexec,nosuid,nodev`); reports written outside container by trusted host collector |
| Network and credentials | `--network=none`. Explicit environment allowlist only (`HOME`, `GOCACHE`, `GOTMPDIR`, `GOPROXY=off`, `GOSUMDB=off`, `GOTOOLCHAIN=local`, `CGO_ENABLED=0`, `PATH`, clamped `GOMAXPROCS`). Host credentials, Worker identity, and Docker socket stay outside the workload |
| Resource limits | Bound CPU (`--cpus`, default `2`), RAM (`--memory` = `--memory-swap`, default `1024 MiB`), PIDs (`--pids-limit`, default `128`), temporary storage (`tmpfs` caps), report size (`4 MiB` raw / `1 MiB` events), and elapsed runtime (default `120 s`, max `300 s`) |
| Output | Structured `test-report.json`, bounded `test-events.jsonl`, human-readable `diagnostic.txt`, and compact summary in job stdout |

- [x] Defined immutable `profile_revision` (64-hex SHA-256 of canonical profile JSON in [profile.go](../../internal/execution/profile.go)), recorded `profile_revision` and `image_digest` on every `attempts` row (migration `005.sql`) and in `test-report.json`, and enforced `409 IDEMPOTENCY_CONFLICT` if the requested profile revision changes under an existing submission key.
- [x] Rejected arbitrary image selection, shell strings, entrypoint overrides, host paths, extra mounts, elevated permissions, and environment injection (`400 INVALID_ARGUMENT`). Separated profile execution approval into `profiles:run` (plus optional `allowed_profiles` per caller), returning `403 APPROVAL_REQUIRED` with `guidance: "request_approval"` when approval is missing.
- [x] Enforced `--read-only`, `--cap-drop=ALL`, `--security-opt=no-new-privileges:true`, `--user 65532:65532`, `--restart=no`, preloaded digest verification, and host-side bounded report collection.

**Exit check.** Permitted callers discover and submit `go-test`; negative integration and e2e tests confirm callers cannot broaden file, network, resource, approval, or runtime permissions.

## 8.3 Extend discovery, submission, and scheduling

- [x] Added typed operations (`ListDeviceInfos`, `DiscoverProfile`, `SubmitGoTest`, `FetchTestReport`) in [agent.go](../../internal/client/agent.go), bumped [openapi.yaml](../../api/v1/openapi.yaml) to `1.4.0`, extended [worker.proto](../../proto/fabric/worker/v1/worker.proto) and [controller-v1.md](../contracts/controller-v1.md#11-step-8-additive-isolated-container-execution-profile-contract), and extended [validate_step1.py](../../tests/contracts/validate_step1.py). Advertised `capabilities.container.profiles[]` target OS/arch independently of host OS.
- [x] Included `snapshot` (`snapshot_id`, `manifest_digest`), `execution_profile` (`profile_id`, `version`, `revision`, `target_os`, `target_arch`), and resource requirements in canonical `JobSpec` and its SHA-256 fingerprint while preserving all Step 1–7 canonical fingerprints byte-for-byte. Authorized caller ownership/scope at submission and rechecked locally on the Worker before execution.
- [x] Required `ClaimWorkRequest.workspace_version = 1` and `ClaimWorkRequest.container_version = 1`, matching profile revision, target OS/arch, installed image digest, and capacity/timeout bounds. Rechecked image digest and policy locally after staging. Kept legacy Workers (`container_version = 0`) ineligible for offers and offer replays.
- [x] Added structured `scheduling_status` (`ELIGIBLE`, `RUNTIME_UNAVAILABLE`, `INSUFFICIENT_CAPACITY`, `INCOMPATIBLE_TARGET`, `PROFILE_REVISION_MISMATCH`) with client `action` guidance (`wait`, `refresh_discovery`, `request_approval`, `repair_inputs`), `403 APPROVAL_REQUIRED`, `410 EXPIRED`, and bounded pre-launch declines (`DECLINE_REASON_RUNTIME_UNAVAILABLE`, `DECLINE_REASON_PROFILE_UNAVAILABLE`, capped at 3).

**Exit check.** Integration and Worker fault tests verify only container-capable Workers receive `go-test`, removing the approved image after an offer prevents launch and sends a confirmed decline, and all existing `sum`, `gpu_demo`, `batch`, and `inventory` tests still pass.

## 8.4 Implement the supervised container lifecycle

- [x] Added [container.go](../../internal/execution/container.go) and [worker/container.go](../../internal/worker/container.go), integrating with Worker assignment, renewal, and owner-activity paths. Created containers with `--restart=no` and stable attempt names/labels, journaling `active-container` atomically before `docker start`.
- [x] Staged verified Step 7 inputs, connected bounded stdout/stderr and event capture, rechecked lease/profile/image digest/owner policy immediately before `docker create` and `docker start`, and preserved irreversible local attempt journaling so duplicate acceptance or restart cannot relaunch an attempt.
- [x] Enforced earliest runtime, lease, and local stop deadlines with both the in-container PID-1 watchdog (refreshed on each `RenewLease`) and an independent host watchdog goroutine; confirmed container exit and removal via `docker inspect` before clearing `active-container`, blocking admission (`unsafe=true`) if cleanup is uncertain.
- [x] Reconciled only containers matching this Worker's exact `com.computefabric.managed=true` and `com.computefabric.worker_state_hash` labels on startup (`Recover`), preserving unrelated containers and shared images, and failing closed when daemon access is lost with an active journal.
- [x] Treated `go-test` as restartable (requiring explicit retry policy for additional attempts), terminating immediately on owner stop/activity while preserving the Step 6 cooperative checkpoint path for `batch`.

**Exit check.** Exercised hanging jobs, descendant processes, owner stop, revocation, abrupt Worker crash, daemon loss, and restart recovery; verified zero residual Fabric containers and zero cross-job file access.

## 8.5 Give the agent actionable results

- [x] Implemented a trusted, bounded Go test event collector ([internal/gotest/collector.go](../../internal/gotest/collector.go)) parsing `go test -json` outside the container, recording package, test, outcome, elapsed time, source location (`file:line`), and expected/actual values while classifying `PASSED`, `ASSERTION_FAILURE`, `BUILD_ERROR`, `MISSING_DEPENDENCY`, `TIMEOUT`, `OOM_KILLED`, `OWNER_INTERRUPTED`, `INFRASTRUCTURE_FAILURE`, and `UNKNOWN`.
- [x] Kept process exit status authoritative, marked all test output explicitly as untrusted workload data (`untrusted_output_notice`), and surfaced malformed, incomplete, or truncated evidence (`evidence.complete`, `malformed_lines`, `events_truncated`, `diagnostics_truncated`, `warnings`).
- [x] Published `test-report.json`, `test-events.jsonl`, and `diagnostic.txt` via the Step 7 fenced artifact protocol for both passing and failing runs, bound to `(job_id, attempt_id, snapshot_id, manifest_digest, profile_revision, image_digest)` with compact summary JSON in job stdout.
- [x] Demonstrated failing snapshot -> structured diagnosis -> authorized local edit -> second snapshot with blob reuse -> passing rerun while keeping the original failed attempt readable and the local checkout untouched by the runtime.

**Exit check.** `TestAgentTestFixRerun` and `TestOracleStep8RemoteAgentWorkflow` verify structured failure diagnosis, selective `diagnostic.txt` retrieval, passing rerun, preserved original failure report, and actionable `MISSING_DEPENDENCY` without network access.

## 8.6 Acceptance and handoff to MCP

| Test | Passing evidence |
| --- | --- |
| `AgentTestFixRerun` | Two distinct snapshot digests, one failed assertion (`calc_test.go:9`, expected `5`, actual `4`), one verified passing rerun, both reports retrievable, plus offline `MISSING_DEPENDENCY` |
| `ProfileBoundary` | Undeclared files, host canaries, Docker socket, ambient credentials, read-only root/input/control mounts, non-root `65532:65532`, outbound network, and unauthorized API overrides all blocked |
| `RuntimeLimitEnforcement` | Controlled fixtures demonstrate timeout (`TIMED_OUT`), `96 MiB` tmpfs cap (`ENOSPC`), `768 MiB` memory cap (`OOM_KILLED`), `64` PIDs cap, and bounded event truncation (`events_truncated=true`) |
| `RuntimeAuthorityLoss` | Measured cleanup after owner stop (`1.188 s`), revocation (`2.126 s`), and abrupt Worker crash (autonomous PID-1 watchdog exit code `137` at `22.512 s` before lease expiry; job `LOST`, no relaunch) |
| `RuntimeRecovery` | Restart reconciles owned container, preserves unrelated running container and shared Go image, prevents duplicate launch, and succeeds on subsequent work |
| `RemoteAgentWorkflow` | Local programmatic `AgentClient` submits failing + fixed tests through Oracle `:step8`, Windows Worker runs hardened Linux containers, both reports survive Oracle Controller restart |

- [x] Recorded OS, runtime backend, engine and image versions, build revision, applied limits, observed exit times, cleanup evidence, and skips below, separating simulated fault checks from measured platform results.
- [x] Documented profile enable/disable/removal, stranded container recovery, rollback to Step 7, and supported/blocked host capability matrix in [worker-local.md](../worker-local.md#7-isolated-container-execution-profile-go-test-v1) and [controller-oracle.md](../controller-oracle.md#step-8-upgrade).
- [x] Documented operation schemas, scopes, error/scheduling guidance, reproducible Go example, Step 9 MCP tool mapping, and remaining Step 9 cancellation/approval requirements in [agent-client.md](../agent-client.md#isolated-go-test-workflow--step-9-mcp-handoff-step-8).

**Completion.** A coding-agent test client can run and diagnose a trusted project test remotely without manual CLI steps. The execution profile respects owner policy, enforces its limits, and produces verifiable results. Actual Claude Code and Codex sessions are a separate acceptance milestone.

## Verification record — 2026-12-28

### Platform, versions, and build provenance

- Base Git revision: `9f5d25d` plus Step 8 changes; Go `go1.27.5 windows/amd64`; Python `3.10.0`; `libprotoc 31.1` (`grpcio-tools 1.78.0`).
- Local Worker host & container backend (measured): Windows/amd64, Docker Desktop `29.4.3`, WSL2 Linux kernel `6.6.114.1-microsoft-standard-WSL2`, `OSType=linux`, `Architecture=x86_64`, `CgroupDriver=cgroupfs`, `CgroupVersion=2`, `MemoryLimit=true`, `SwapLimit=true`, `PidsLimit=true`, `SecurityOptions=[name=seccomp,profile=builtin, name=cgroupns]`.
- Pinned Go toolchain image: `golang@sha256:8bee1901f1e530bfb4a7850aa7a479d17ae3a18beb6e09064ed54cfd245b7191` (`linux/amd64`, Go `1.24.13`, default `go-test` v1 `profile_revision`: `c611e2cdc8de53527c524b96d4bce2b873df092b12748d591a707ed491488c1d`).
- Formatting, build, vet, and contract validation: `gofmt -l .`, `go build ./...`, `go vet ./...`, and `git diff --check` clean.
- `python tests/contracts/validate_step1.py`: PASS — OpenAPI `3.1` (`1.4.0`) valid with `78` HTTP examples valid; enrollment CSR/cert valid; protobuf compiled with `45` textproto examples parsed across all `13` RPCs; shared states/outcomes/specs/GPU/batch/workspace/container-profile examples agree; `132` local Markdown links valid.

### Simulated / unit and PostgreSQL 17 integration suites

- Disposable PostgreSQL `17.5` cluster on `127.0.0.1:55498` (`FABRIC_TEST_DATABASE_URL`):
  - `internal/execution`: PASS (`TestContainerProfileRevisionDeterminismAndValidation`).
  - `internal/gotest`: PASS (`TestCollectorAssertionFailureAndPromptInjectionSafety`, `TestCollectorMissingDependencyBuildErrorAndUnknown`).
  - `internal/worker`: all `15` tests PASS (including simulated fault tests `TestWorkerStartupRecoveryBlocksAdmissionWhenDaemonLostWithJournal` and `TestWorkerDeclinesGoTestWhenApprovedImageRemovedAfterOffer`, plus all Step 3/5/6/7 tests).
  - `cmd/batch`, `cmd/inventory`, `internal/artifact`, `internal/checkpoint`, `internal/demo`, `internal/policy`, `internal/store` (`TestResultAtExactExpiry`, `TestCheckpointCommitAtExactExpiry`), `internal/telemetry`, `tests/faults`: all PASS (`TestGracefulShutdown` skipped when `FABRIC_TEST_DATABASE_URL` unset in unit run; `TestLocalNVIDIAProbe` reported `0` local NVIDIA devices).
  - `tests/integration`: all `42` tests PASS, including `TestContainerProfileSubmissionBoundariesAndApproval`, `TestContainerSchedulingCompatibilityLegacyWorkersAndDeclineBounds`, `TestContainerUpgradeFromSchema4`, `TestWorkspaceUpgradeFromSchema3`, `TestCheckpointUpgradeFromSchema2`, `TestGPUStorageUpgradePreservesCPUHistory`, `TestStartupAndIncompatibleSchema`, and all prior Step 2/5/6/7 suites.

### Measured Windows + Docker Desktop WSL2 e2e acceptance results

- Disposable Step 8.1 probe measurements:
  - Cold `go test -json` under `--user 65532:65532 --read-only --cap-drop=ALL --security-opt=no-new-privileges:true --network=none --restart=no`: `PROBE3_EXIT=0`, `17,140 ms`, `watchdog pid=1`, `uid=65532 gid=65532`.
  - Independent PID-1 watchdog across client death: killed host `docker start -a` at `1,146 ms` while container ran two `sleep 300` descendants with a 4 s lease deadline -> container exited autonomously at `3,841 ms` (`State.Running=false`, `ExitCode=137`) with zero host `docker kill` calls.
- Full Step 8 Windows + Docker WSL2 e2e suite (`tests/e2e`, `0` residual Fabric-labeled containers verified post-run):
  - `TestAgentTestFixRerun` (`91.88 s`): PASS — `S1` (`6dee17665501`) -> `J1` FAILED (`R1`, `ASSERTION_FAILURE`, `example.com/calc.TestAdd`, `calc_test.go:9`, expected `5`, actual `4`, `diagnostic.txt` verified) -> authorized edit -> `S2` (`c7fadb0db26b`, `2` blobs reused) -> `J2` SUCCEEDED (`R4`, `PASSED`), `J1` report still readable; offline external import fixture -> `MISSING_DEPENDENCY`.
  - `TestProfileBoundary` (`45.43 s`): PASS — `J1` verified `uid=65532`, `gid=65532`, read-only `/`, `/workspace/src`, and `/run/fabric-control`, missing `/var/run/docker.sock`, excluded `.env`, inaccessible host canary, zero ambient credentials, blocked outbound TCP (`--network=none`), plus negative HTTP checks (`403 APPROVAL_REQUIRED`, `400 INVALID_ARGUMENT` on image override).
  - `TestRuntimeLimitEnforcement` (`153.57 s`): PASS — applied limits `2 CPU / 768 MiB RAM / 64 PIDs / 96 MiB tmpfs / 192 MiB cache`: hang test -> `TIMED_OUT`; `128 MiB` write into `/tmp` -> `ENOSPC` (`SUCCEEDED`); `900 MiB` allocation -> `OOM_KILLED`; `100` subprocess spawns -> blocked at PIDs limit (`SUCCEEDED`); stdout flood -> `events_truncated=true`.
  - `TestRuntimeAuthorityLoss` (`107.53 s`): PASS — `OwnerStop`: container terminated and reported `LOCAL_STOP` in `1.188 s`; `Revocation`: container cleaned up in `2.126 s` after `revoke-device W1`; `WorkerCrashIndependentWatchdog`: after abrupt `TerminateProcess` on `worker.exe`, container `a3fc750b090c` + `sleep 300` descendant exited autonomously (`code=137`) `22.512 s` after Worker kill (before 30 s lease expiry), Controller closed `J1` as `LOST` (`execution_attempts_used=1`).
  - `TestRuntimeRecovery` (`103.95 s`): PASS — restarted Worker reconciled crashed owned container `50e00d03e1e7`, left unrelated `fabric-unrelated-1798481040958335300` running untouched, preserved shared Go image, prevented duplicate launch of `J1` (`LOST`), and completed post-recovery `J2` `SUCCEEDED`.
- Local Steps 1–7 Windows regression suite (`tests/e2e`, `199.93 s`): PASS — `TestLocalBinaryWorkflow` (`43.06 s`), `TestBatchResume10000` (`42.40 s`), `TestSnapshotRoundTrip` (`21.70 s`), `TestResumeInterruptedTransfer` (`25.86 s`), `TestIncrementalSnapshot` (`21.15 s`), `TestArtifactAccessAndFencing` (`21.20 s`), and `TestRetentionAndRestore` (`24.18 s`).

### Oracle Controller upgrade, rollback check, and remote workflow trial

- Release built with `-trimpath -buildvcs=true` (Linux `arm64` Controller, Linux `amd64` static `watchdog`, Windows `amd64` binaries) into `%LOCALAPPDATA%\ComputeFabric\step8`:
  - `controller`: `215ee32ee9c568e5f8b528e50e26b85950db946268fe739582090dce4dfca04a` (verified via `sha256sum` on Oracle)
  - `watchdog`: `b42ab9d0a92235ff8621103a455217a7a31486c0051486b107e20c2b361eeef3`
  - `worker.exe`: `cfb6d40f1a44b5b39992d6dde3c61df50557b43f30dea23f0f1c6b5d3c72b2d8`
  - `fabric.exe`: `19a8b13d0694eb459853a5ff78c31bf92e8310941c50deee9f5d32e5c4d4508b`
  - `sum.exe`: `af2f6a84eb8bd359e17e85bd36499d3933704b65656db58ddd66ad1ec9c9676a`
  - `gpu_demo.exe`: `3109f83fd62c47a0642fa827f8dc85ea6c7096e4c863b8d3b1b3d312397c6e5c`
  - `batch.exe`: `7af2f3925363763542e96cd395364113137b143861337d7fd75693c4600a05f8`
  - `inventory.exe`: `0e6fd0e7d91a45eaa8a6224feb0e691b6f883408e6279fd1ae00fa7f2849ae5d`
  - `process.exe`: `61950efc1f10ccde02206d9f3f9b162913a7e417c3c6c1a41b59e0c392162e56`
- Oracle pre-upgrade & rollback verification on `ubuntu@<oracle-host>` (`~/compute-fabric-step4`):
  - Verified `LIVE_ATTEMPTS=0`, snapshotted all `13` existing jobs, captured `backups/pre-step8.dump`, `backups/controller.pre-step8`, and `backups/compose.yaml.pre-step8`, built `compute-fabric-step4-controller:step8` (`sha256:02aea8518e0af168a166848cc859e056679e4597d5cd822637f6f6b0b3844c07`).
  - Isolated migration check (`fabric_step8_precheck`): restored dump, ran `:step8 verify-storage` (`blobs_verified=6`, `snapshots_verified=2`, `artifacts_verified=1`) -> `PRECHECK_SCHEMA=5`, `PRECHECK_DIFF=IDENTICAL`, dropped temp DB.
  - Isolated rollback check (`fabric_step8_rollback`): restored dump, ran `:step7 verify-storage` (`blobs_verified=6`, `snapshots_verified=2`, `artifacts_verified=1`) -> `ROLLBACK_SCHEMA=4`, `ROLLBACK_DIFF=IDENTICAL`, dropped temp DB.
  - Provisioned scoped `step8-agent` caller (`jobs:submit`, `jobs:read`, `devices:read`, `workspaces:write`, `workspaces:read`, `artifacts:read`, `profiles:run`, `allowed_profiles: ["go-test"]`), recreated only `controller` with `:step8` (also tagged `:local`) -> `LIVE_SCHEMA=5`, `LIVE_DIFF=IDENTICAL`.
- Live remote trials (logs at `%LOCALAPPDATA%\ComputeFabric\step8\oracle-test.log`, `oracle-regressions.log`, and `oracle-step5-regression.log`):
  - `TestOracleStep8RemoteAgentWorkflow` (`71.50 s`): PASS — Windows Worker `W17` enrolled and advertised `go-test` (`LINUX/AMD64`); `S4` -> `J15` FAILED (`R3`, `TestMultiply`, expected `12`, actual `7`); fixed `S5` (`reused=2`) -> `J16` SUCCEEDED (`R6`) in `56.27 s`; both `R3` and `R6` survived Worker stop and Oracle Controller restart; `verify-storage` reported `{"blobs_verified":17,"snapshots_verified":5,"artifacts_verified":8}`.
  - `TestOracleStep7RemoteInventory` (`17.85 s`): PASS — `W18`/`J17`/`A18` `SUCCEEDED` (`4.38 s`), `S6`/`S7` (`reused=2`, `84 B` incremental), `R9` verified, `verify-storage` reported `{"blobs_verified":19,"snapshots_verified":7,"artifacts_verified":9}`.
  - `TestOracleStep5CPURegression` (`15.46 s`): PASS — `W19`/`J18`/`A19` `SUCCEEDED`, exit `0`, stdout `5050`, completion `3.21 s`; Controller restart and submission replay preserved result.
  - Post-test verification: `LIVE_ATTEMPTS=0`, `W16`/`W17`/`W18`/`W19` all revoked (`t`), `compute-fabric-step4-controller-1` (`:step8`) and `compute-fabric-step4-database-1` healthy, unrelated `project-infinity` container untouched (`Up 2 days (healthy)`), and `0` local residual Fabric containers.
