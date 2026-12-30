# Step 17 · Native Linux Worker Job Runner and Multi-OS Fallback

**Status — Verified (2026-12-31).** Governed by [ADR-013](../adr/0013-linux-worker-job-runner-and-overflow.md). Depends on [Step 16](controller-step-16.md) (Phase 5 software readiness, release packaging, and installers) and builds directly on [Step 3](controller-step-3.md), [Step 6](controller-step-6.md), [Step 7](controller-step-7.md), [Step 8](controller-step-8.md), and [Step 13](controller-step-13.md). This is the first of three plans in [Phase 6](../phase-6.md); [Step 18](controller-step-18.md) adds Python and TypeScript SDKs, and [Step 19](controller-step-19.md) adds cross-device checkpoint migration and agent replay/evaluation.

**Scope guardrails (per [architecture.md](../architecture.md), [product.md](../product.md), and [CLAUDE.md](../../CLAUDE.md)).**
- **Zero database migration / zero protocol break:** Step 17 stays on PostgreSQL schema `8`, `OpenAPI v1.8.0`, and existing `worker.proto`. The live Oracle ARM64 `:step14` Controller requires **no redeploy**.
- **Confirmed Linux process-tree termination:** every host job executes in an isolated Linux process group (`Setpgid: true`) with an atomic pre-launch journal (`active-job`) and negative-PID `SIGKILL` (`kill(-pgid, SIGKILL)`) teardown. When delegated cgroup v2 is writable, per-attempt `memory.max`, `pids.max`, and atomic `cgroup.kill` are applied; when unavailable for unprivileged users, the runner falls back cleanly to process-group supervision and reports the active supervision mode explicitly (never silently claiming unenforced cgroup limits).
- **Least-privilege non-root execution:** matching the Windows non-elevated guardrail in [runner_windows.go](../../internal/execution/runner_windows.go), `runner_linux.go` refuses to run jobs as `root` (`os.Geteuid() == 0`) by default and launches children with a minimal sanitized environment that never inherits `FABRIC_*` credentials or enrollment tokens.
- **Fail-closed headless Linux activity policy:** dedicated Linux servers run explicitly with `FABRIC_IDLE_ONLY=false` (always-on job admission, still honoring local `worker pause`, `policy.json` quiet hours, and `worker stop`). If `FABRIC_IDLE_ONLY=true` is configured on headless Linux where no desktop idle probe exists, `SampleActivity()` continues returning `Activity{Valid: false}` so admission fails **closed** rather than fabricating idle time.
- **Strict OS/Arch & Oracle coexistence safety:** `OS=LINUX`/`OS=WINDOWS` and `ARCH=AMD64`/`ARCH=ARM64` matching remains strict (incompatible jobs are never assigned), while `OS=ANY, ARCH=ANY` jobs overflow cleanly across Windows and Linux. All Oracle ARM64 trials cap allocatable CPU/RAM, use isolated state directories and Docker labels (`com.computefabric.worker_state_hash`), and leave `project-infinity` healthy and untouched.

**Goal.** Replace the non-Windows job-runner stub ([runner_other.go](../../internal/execution/runner_other.go)) and zero-resource stub ([resources_other.go](../../internal/telemetry/resources_other.go)) with a production-grade Linux process-group + optional cgroup v2 supervisor, native `/proc/meminfo` resource telemetry, and native `DOCKER_LINUX` `go-test` (ARM64 and AMD64) support — proving all four job workloads natively on Oracle Linux ARM64 and live **Windows ↔ Linux CPU job overflow**.

**First milestone.** Enroll a Linux ARM64 Worker on Oracle Ubuntu 22.04.5 LTS alongside the home Windows AMD64 Worker against the Oracle Controller, verify `sum`, `batch` (10,000-record cooperative checkpoint/resume), `inventory`, and `DOCKER_LINUX` `go-test` running natively on Linux, pause the Windows Worker, submit an `OS=ANY, ARCH=ANY` job from Windows, and watch it overflow cleanly to the Oracle Linux ARM64 Worker while `OS=WINDOWS` jobs remain strictly queued.

## 17.1 Define Linux Worker job supervision, telemetry, and overflow contract (`ADR-013`)

- [x] Draft [ADR-013](../adr/0013-linux-worker-job-runner-and-overflow.md) (`docs/adr/0013-linux-worker-job-runner-and-overflow.md`) covering:
  - Process-group supervision (`Setpgid: true`, negative-PGID `SIGKILL`, `stdin` bound to `/dev/null`, bounded `16 KiB` stdout/stderr pipes, monotonic `CLOCK_BOOTTIME` / `CLOCK_MONOTONIC` elapsed timing, and minimal allowlisted child environment).
  - PID-reuse-safe crash recovery journal (`active-job` JSON storing `pgid`, `pid`, `/proc/<pid>/stat` `start_ticks`, `attempt_id`, and optional `cgroup_path`) so `Recover()` never kills an unrelated process after a reboot or PID wraparound and returns `ErrUncertain` if cleanup cannot be confirmed.
  - Optional cgroup v2 supervision (`memory.max`, `pids.max`, `cgroup.kill`) under a delegated subtree (`FABRIC_CGROUP_ROOT` or writable current cgroup), explicit capability/mode reporting (`cgroup_v2` vs `pgid_only`) in structured logs and `status.json`, and clean fallback when unprivileged cgroup delegation is absent.
  - Linux host telemetry (`/proc/meminfo` `MemTotal`/`MemAvailable` + `runtime.NumCPU()`, optional `FABRIC_ALLOCATABLE_CPU` / `FABRIC_ALLOCATABLE_MEMORY_MIB` caps for colocated Controller + Worker hosts) and explicit headless server (`always-on`) vs fail-closed `idle-only` semantics.
  - Native `DOCKER_LINUX` `go-test` architecture selection (`AMD64` and `ARM64`) and strict `OS`/`ARCH` vs `OS=ANY, ARCH=ANY` overflow rules.

**Exit check.** `ADR-013` is reviewed against [architecture.md](../architecture.md), [runner_windows.go](../../internal/execution/runner_windows.go), and [container.go](../../internal/execution/container.go); `tests/contracts/validate_step1.py` passes with zero broken links and zero breaking changes to `OpenAPI v1.8.0` or `worker.proto`.

## 17.2 Implement Linux process-group + optional cgroup v2 supervisor (`internal/execution/`)

- [x] Update build tags on [runner_other.go](../../internal/execution/runner_other.go) to `//go:build !windows && !linux` (keeping macOS/other platforms cleanly stubbed and blocked until native support exists).
- [x] Implement `internal/execution/runner_linux.go` (`//go:build linux`) with full behavioral parity to [runner_windows.go](../../internal/execution/runner_windows.go):
  - `Clock()` using monotonic/boottime clock (`unix.ClockGettime(unix.CLOCK_BOOTTIME, ...)` with `CLOCK_MONOTONIC` fallback) so elapsed lease/timeout measurements survive host suspend.
  - `Ready()` returning `true` only when `os.Geteuid() != 0`, `runtime.GOARCH` is `"amd64"` or `"arm64"`, and `r.Configured()` passes.
  - Pre-launch atomic journal (`filepath.Join(r.State, "active-job")`) persisted via `localstate.Write` before execution and removed only after confirmed process-group / cgroup emptiness.
  - Child launch with `exec.Cmd` + `SysProcAttr{Setpgid: true}`, `/dev/null` stdin, bounded concurrent `16 KiB` stdout/stderr pipe drains, `Dir: r.Workspace`, and minimal sanitized environment (`PATH=/usr/local/bin:/usr/bin:/bin`, `HOME=<r.Workspace>`, `LANG=C.UTF-8` — zero `FABRIC_*` vars).
  - Cooperative checkpoint loop matching Windows semantics: polls `guard.Continue()`, `timeout`, and `guard.CheckpointRequested()`, atomically writes `guard.CheckpointFile`, tightens grace deadline if `MANUAL` escalates to `OWNER_ACTIVITY`, and terminates the entire process tree if grace expires (`RESULT_OUTCOME_LOCAL_STOP`).
  - Confirmed tree cleanup: issues `cgroup.kill` (when attached to a per-attempt cgroup) and `syscall.Kill(-pgid, syscall.SIGKILL)`, reaps the direct child, and polls `/proc` (or `cgroup.procs` / `kill(-pgid, 0) == ESRCH`) for up to `4 s` until zero processes remain; returns `ErrUncertain` if any descendant survives.
  - `Recover()` reading `active-job`, verifying `start_ticks` from `/proc/<pid>/stat` (and/or checking `cgroup_path`), killing any surviving members of the recorded group/cgroup, confirming exit, and removing `active-job` (returning `ErrUncertain` on corrupt journal or unconfirmed cleanup).
- [x] Implement optional cgroup v2 helper (`internal/execution/cgroup_linux.go`, `//go:build linux`) with platform-neutral config/parsing tests:
  - Detects unified cgroup v2 mount and writable delegated subtree (via `FABRIC_CGROUP_ROOT` or self-cgroup probe).
  - Creates a per-attempt child directory `fabric-<state-hash>-<attempt>`, writes `memory.max` and `pids.max` when configured, moves the child PID into `cgroup.procs`, uses `cgroup.kill` on teardown, and removes the empty cgroup directory.
  - Exposes `SupervisionMode() string` (`"cgroup_v2"` or `"pgid_only"`) for structured startup logs and `localcontrol.StatusSnapshot` visibility.
- [x] Harden `internal/localcontrol/proc_other.go` (or add `proc_linux.go`) so Linux `ProcessAlive(pid)` reads `/proc/<pid>/stat` and returns `false` for zombie (`Z`) or dead (`X`) processes instead of treating zombies as live.

**Exit check.** `GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build ./...` and `GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build ./...` compile cleanly; Linux unit tests (`internal/execution/runner_linux_test.go`, executed natively on Oracle Linux ARM64) verify grandchild process-tree termination on timeout and `LOCAL_STOP`, cooperative checkpoint signaling & grace expiry, `Recover()` cleanup + PID-reuse rejection, minimal environment scrubbing (zero `FABRIC_*` vars), non-root `Ready()` guard, and cgroup v2 probe/fallback behavior.

## 17.3 Implement Linux host telemetry and `DOCKER_LINUX` `go-test` architecture support

- [x] Update [resources_other.go](../../internal/telemetry/resources_other.go) build tag to `//go:build !windows && !linux` and add `internal/telemetry/resources_linux.go` (`//go:build linux`) plus a shared pure parser (`internal/telemetry/meminfo.go` + `meminfo_test.go` runnable on Windows and Linux):
  - Reads `/proc/meminfo` (`MemTotal` and `MemAvailable` in KiB -> MiB) and `runtime.NumCPU()`, clamped to protocol bounds (`1..64` logical cores, `1..1048576 MiB`).
  - Supports optional explicit owner caps (`FABRIC_ALLOCATABLE_CPU`, `FABRIC_ALLOCATABLE_MEMORY_MIB`) validated at startup in `cmd/worker/main.go` so a colocated Controller + Worker VPS reserves CPU/RAM cleanly without starving PostgreSQL or unrelated services.
- [x] Confirm headless Linux idle-policy behavior in `internal/telemetry/activity_other.go` and `internal/worker/`:
  - `FABRIC_IDLE_ONLY=false` (server mode): Worker admits jobs immediately while honoring `worker pause`, `worker resume`, `worker stop`, and `policy.json` quiet hours (`blocked_executables` remains harmlessly inactive on headless Linux without claiming desktop focus telemetry).
  - `FABRIC_IDLE_ONLY=true` without a valid probe: `SampleActivity()` returns `Activity{Valid: false}`, keeping admission strictly `BLOCKED` (fail-closed) and surfacing a clear diagnostic in `status.json`.
- [x] Update `DefaultGoTestProfile` in [profile.go](../../internal/execution/profile.go) and `cmd/worker/main.go`:
  - Resolve `TargetArch` cleanly from optional `FABRIC_GOTEST_ARCH` (`AMD64` | `ARM64`), defaulting to `ARM64` when running on `linux/arm64` and `AMD64` on `amd64` (including Windows Docker WSL2).
  - Verify [container.go](../../internal/execution/container.go) advertises `runtime: "DOCKER_LINUX"` on Linux Docker Engine with verified `MemoryLimit`, `PidsLimit`, `seccomp`, digest-pinned Go image matching `linux/<arch>`, and architecture-matched static Linux `watchdog` ELF.

**Exit check.** Unit tests verify `/proc/meminfo` parsing (normal, malformed, missing, overflow clamping), allocatable CPU/RAM caps, `DefaultGoTestProfile` canonical revision determinism across `AMD64` and `ARM64`, and headless Linux fail-closed `idle-only` vs `always-on` policy behavior.

## 17.4 Update Linux release bundles, installer, and documentation

- [x] Update [build-release.ps1](../../deploy/release/build-release.ps1) and [build-release.sh](../../deploy/release/build-release.sh) to build and bundle `sum`, `batch`, and `inventory` into both `compute-fabric-<ver>-linux-arm64.tar.gz` and `compute-fabric-<ver>-linux-amd64.tar.gz`, updating archive role metadata from `controller-client-service-worker` to `controller-client-full-worker`.
- [x] Update [install-linux.sh](../../deploy/installer/install-linux.sh) and `deploy/installer/uninstall-linux.sh` to install/uninstall `sum`, `batch`, and `inventory` and replace the obsolete "Native host job execution remains blocked" message with Linux Worker setup guidance (including `FABRIC_ALLOCATABLE_CPU`/`MEMORY_MIB` and `DOCKER_LINUX` `go-test`).
- [x] Update `tests/release/` archive verification tests to assert `sum`, `batch`, and `inventory` are present in the Linux bundles with matching `SHA256SUMS.txt`.
- [x] Update [quickstart.md](../quickstart.md), [worker-local.md](../worker-local.md), and [README.md](../../README.md) platform compatibility matrices to mark Linux AMD64/ARM64 native job execution (`sum`, `batch`, `inventory`, `DOCKER_LINUX` `go-test`) as verified while keeping macOS Worker and physical NVIDIA RTX GPU explicitly labeled open/blocked.

**Exit check.** `deploy/release/build-release.ps1` builds all 5 archives cleanly with `CGO_ENABLED=0 -trimpath -buildvcs=true`, `go test ./tests/release` passes, and `validate_step1.py` reports 0 broken links.

## 17.5 Live Oracle ARM64 Linux Worker and Windows ↔ Linux Multi-OS Overflow Trial

- [x] Build the Linux ARM64 bundle (`worker`, `sum`, `batch`, `inventory`, `watchdog`, `fabric`) from a clean Git revision and stage it in an isolated temporary directory on Oracle ARM64 (`51.170.38.26`, Ubuntu 22.04.5 LTS, unprivileged `ubuntu` user).
- [x] Run Go tests natively on Oracle Linux ARM64 (`go test ./internal/execution/... ./internal/telemetry/... ./internal/localcontrol/...` if Go toolchain is present, or cross-compiled `go test -c` test binaries transferred and executed directly on Oracle ARM64!) to measure real Linux `runner_linux_test.go` process-group / cgroup v2 behavior on the target kernel.
- [x] Enroll a temporary Oracle Linux ARM64 Worker (`W_lin`, capped at `FABRIC_ALLOCATABLE_CPU=2`, `FABRIC_ALLOCATABLE_MEMORY_MIB=1024`, `FABRIC_IDLE_ONLY=false`) against the live `:step14` Oracle Controller (`127.0.0.1:18443` / `127.0.0.1:18444`) and verify all 4 workloads natively on Linux ARM64:
  1. `sum 1 100 -> 5050` (`OS=LINUX, ARCH=ARM64`).
  2. `batch 10000` with mid-run pause (`CHECKPOINTING -> PAUSED`, `C<n>`) -> resume -> `SUCCEEDED` (`0` missing, `0` duplicate, `0` corrupt records; reference digest match).
  3. `inventory` with uploaded workspace snapshot -> verified `inventory.json` artifact + SHA-256 match.
  4. `go-test` over native `DOCKER_LINUX` (`linux/arm64` digest-pinned Go image + ARM64 `watchdog`, `--network=none`, `--read-only`, `--cap-drop=ALL`) -> failing test report + corrected rerun passing report.
- [x] Run the **Windows ↔ Linux CPU Overflow Trial** with both the home Windows 11 AMD64 Worker (`W_win`) and Oracle Linux ARM64 Worker (`W_lin`) active simultaneously on the Oracle Controller:
  1. Submit `OS=LINUX, ARCH=ARM64` job -> confirm assignment exclusively to `W_lin`.
  2. Submit `OS=WINDOWS, ARCH=AMD64` job -> confirm assignment exclusively to `W_win`.
  3. Pause `W_win` (`worker pause`) and submit `OS=ANY, ARCH=ANY` `sum` and `batch` jobs from the Windows CLI -> confirm automatic overflow to `W_lin` (`SUCCEEDED`) while a simultaneous `OS=WINDOWS` job stays strictly `QUEUED` (never mis-scheduled onto Linux).
  4. Resume `W_win`, pause `W_lin`, and verify `OS=ANY, ARCH=ANY` runs on `W_win` while an `OS=LINUX` job stays strictly `QUEUED`.
- [x] Exercise Linux `worker stop` emergency stop mid-run on `W_lin` -> verify immediate process-group termination (`< 2 s`), `0` residual child processes, `0` residual `fabric-*` containers, and `STOPPED_EMERGENCY` in `status.json`.
- [x] Clean up completely on Oracle: revoke temporary Worker(s) and test caller(s) with verified live `HTTP 401` hot-reload, remove temporary trial directories/images, confirm `0` live attempts, `verify-storage` passes, and `project-infinity` remains healthy and untouched.

**Exit check.** All 4 native Linux ARM64 workloads, cross-OS overflow, strict OS/Arch isolation, and Linux offline emergency stop pass with recorded Git SHA, binary SHA-256 digests, supervision mode (`cgroup_v2` vs `pgid_only`), and timings.

## 17.6 Acceptance and verification

| Acceptance case | Passing evidence |
| --- | --- |
| `LinuxProcessGroupAndTreeCleanup` | Native Linux ARM64 test binary verifies grandchild process trees exit with `0` survivors on timeout, `LOCAL_STOP`, checkpoint deadline expiry, and crash `Recover()` (including PID-reuse guard and zero `FABRIC_*` env leakage) |
| `LinuxCgroupV2AndFallback` | Unit + native Linux tests verify cgroup v2 detection/limits when delegated and clean `pgid_only` fallback with truthful capability/mode reporting when unprivileged delegation is absent |
| `LinuxTelemetryAndHeadlessPolicy` | `/proc/meminfo` parser + live Oracle heartbeat advertise real Linux CPU/RAM (respecting `FABRIC_ALLOCATABLE_*` caps); `FABRIC_IDLE_ONLY=true` fails closed (`BLOCKED`) on headless Linux; `FABRIC_IDLE_ONLY=false` honors `worker pause`, quiet hours, and `worker stop` |
| `LinuxAllFourWorkloadsLive` | Live Oracle ARM64 Ubuntu 22.04.5 LTS Worker completes `sum`, `batch 10000` (pause/checkpoint/resume, `0` missing/`0` dup), `inventory` (snapshot + SHA-256 artifact), and `DOCKER_LINUX` `go-test` (ARM64 fail -> fix -> pass) |
| `WindowsLinuxCPUOverflowAndStrictMatch` | Concurrent Windows AMD64 + Oracle Linux ARM64 trial proves `OS=ANY, ARCH=ANY` overflows from paused Windows to Oracle Linux and back, while `OS=WINDOWS` and `OS=LINUX` jobs are never assigned to an incompatible OS |
| `LinuxReleaseBundleAndInstaller` | `build-release.ps1` produces verified `SHA256SUMS.txt` with `sum`/`batch`/`inventory` in both Linux ARM64 & AMD64 tarballs; `install-linux.sh` installs and cleans up cleanly; `project-infinity` untouched on Oracle |

- [x] Run `gofmt -l .`, `go build ./...`, `go vet ./...`, `GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build ./...`, `GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build ./...`, `go test ./...`, `tests/contracts/validate_step1.py`, native Linux ARM64 test binaries, release bundle build, and live Oracle overflow trial.
- [x] Record exact Git revision, binary SHA-256 checksums, Oracle kernel/cgroup supervision mode, and overflow timings in this plan and [roadmap.md](../roadmap.md).

## Verification record (2026-12-31)

- **Host & runtime:** Oracle ARM64 `instance-20261206-1510` (`Linux 6.8.0-1071-oracle #75~22.04.1-Ubuntu aarch64`, unprivileged `uid=1001(ubuntu)`, `4` vCPUs, `23980 MiB` RAM total / `6466 MiB` available, Docker `OSType=linux Arch=aarch64 CgroupVersion=2 MemLimit=true PidsLimit=true seccomp`).
- **Controller:** Live `:step14` Oracle ARM64 Controller (`schema 8`, zero migration, zero redeploy, zero `worker.proto`/`OpenAPI v1.8.0` change).
- **Supervision mode:** `pgid_only` (Oracle session cgroup `/sys/fs/cgroup/user.slice/user-1001.slice/session-*.scope` is owned by `root:root` without user delegation; Worker truthfully reports `supervision_mode: "pgid_only"` in startup logs and `status.json`).
- **Native ARM64 unit test binaries (`execution.test`, `telemetry.test`, `localcontrol.test`):** All passed on `6.8.0-1071-oracle`: monotonic `CLOCK_BOOTTIME` clock, non-root `Ready()`, minimal env scrubbing (zero `FABRIC_*` leakage) & bounded `16384`-byte stdout truncation, grandchild cleanup on timeout (`508 ms`) and `LOCAL_STOP` (`307 ms`), cooperative checkpoint exit `75` (`170 ms`) & `MANUAL -> OWNER_ACTIVITY` grace tightening (`483 ms`), `Recover()` corrupt/launching fail-closed, `start_ticks` + `boot_id` PID-reuse guards, live leader+grandchild cleanup, unwritable `CgroupRoot` fallback, `TestLocalActivityProbe` (`valid=false`), and `TestProcessAliveTreatsZombieAsDead`.
- **Native `DOCKER_LINUX` bind-mount permission fix discovered live:** Initial `go-test` (`J36`) exited `137` because `control/deadline` and `input/` were `0600`/`0700` (masked on Windows NTFS/WSL2 Docker Desktop) and unreadable by container UID `65532:65532`. Fixed in `internal/execution/container.go` (`writeControlFile` atomically publishes `0644` before rename in `0755` `control/`) and `internal/worker/container.go` (`input/` dirs `0755` / files `0644`, host parent `attempts/<id>` kept `0700`, fail-closed on chmod error or symlink).
- **Headless idle-only fail-closed check (`W29`):** `FABRIC_IDLE_ONLY=true` reported `admission_state: "BLOCKED_ACTIVITY"`, `last_error_code: "ACTIVITY_PROBE_UNAVAILABLE"`, Controller `availability: "BLOCKED"`, and `/proc/meminfo` capacity minus idle reserve (`3` CPUs, `5910 MiB`).
- **All 4 workloads live on `W28` (`FABRIC_IDLE_ONLY=false`, capped `2` CPUs / `1024 MiB`, `DOCKER_LINUX` `go-test` `revision: 80156d4075c9ed3f18d45aa778ce596379eb8144a16a53bed2de6630bee3f6ec`):**
  1. `sum 1 100`: `J32` -> `5050` (`0.44 s`).
  2. `batch 10000`: `J33` -> `COMPLETED`, digest `212d800df4aa99af9f2399a6817d080fd2fec920f8d6d83e804626926a9aba60` (exact match to standalone reference and Step 12 Windows AMD64 `J31`); live mid-run pause/checkpoint/resume verified on `batch 1000000` (`J34`, `C3` `gen=1` `244524/1000000` -> `COMPLETED` digest `bbcd452691056b5a9707c4d2ca8883e4bdfe22a01abaf83e48a0dfabe887eea3`, `8.98 s`); barrier-paused `batch 10000` (`@5000/10000` -> resume) verified `0` missing, `0` duplicate, `0` corrupt records.
  3. `inventory`: `J35` (`S20`, `2` files, `inventory.json` SHA-256 `37419591e9933f7b2d0fb6d27376a795cccb6835cc1a54b03a74814e819ca4cc`, `1.85 s`).
  4. `DOCKER_LINUX` ARM64 `go-test` (`golang@sha256:8bee1901f1e530bfb4a7850aa7a479d17ae3a18beb6e09064ed54cfd245b7191` + ARM64 `watchdog`): failing run `J37` (`ASSERTION_FAILURE`, `calc_test.go:7`, `got 5 want 4`, `10850 ms`, SHA-256 `5630973fb0f552140c0c1e53581bafaceacd0b380894a777ffd632fe072ee877`) -> passing rerun `J38` (`PASSED`, `1/1`, `10755 ms`, SHA-256 `d2e50501d20b1a49432aaa82934f0fd78fc0001780996b27c16ab795fba5cd4c`).
- **Live Windows AMD64 (`W30`) ↔ Oracle Linux ARM64 (`W28`) overflow & strict OS/Arch isolation:**
  - `OS=LINUX/ARM64`: `J39` -> `W28` (`55`).
  - `OS=WINDOWS/AMD64`: `J40` -> `W30` (`210`).
  - `W30` paused -> `OS=ANY/ANY` overflowed to `W28` (`J42` `sum` `5050`, `J43` `batch 10000` digest match) while `OS=WINDOWS/AMD64` `J41` stayed strictly `QUEUED` (`0` attempts, `4.58 s`), then completed on `W30` after resume.
  - `W28` paused -> `OS=ANY/ANY` overflowed to `W30` (`J45` `sum` `1275`) while `OS=LINUX/ARM64` `J44` stayed strictly `QUEUED` (`0` attempts, `5.65 s`), then completed on `W28` after resume.
- **Mid-run Linux emergency stop (`J46`, `batch 1000000` on `W28`):** `worker stop` recorded `stop`, swept `0` service containers, terminated `A49` (`RESULT_OUTCOME_LOCAL_STOP` acknowledged `21:32:09.131Z`), and exited `worker` cleanly (`STOPPED_EMERGENCY`, `stop_confirmed: true`) in `2085 ms` wall-clock (including Docker sweep + `2 s` Worker poll cooldown before exit), leaving `0` residual `batch` processes and `0` residual `com.computefabric.managed=true` containers.
- **Oracle cleanup:** Revoked `W28`, `W29`, `W30`; restored original `identity/callers.json` with verified live `HTTP 401` hot-reload for `step17-owner`; removed `/tmp/s17-trial` and temporary `golang:1.24-alpine` image; `verify-storage` passed (`{"blobs_verified":65,"snapshots_verified":12,"artifacts_verified":21}`); `live_attempts=0`; `total_jobs=46`; `project-infinity` untouched (`Up 5 days (healthy)`).

**Completion.** Compute Fabric gains full native Linux AMD64/ARM64 job execution and verified Windows ↔ Linux CPU overflow with zero Controller migration, laying the live multi-OS Worker foundation required for cross-device checkpoint migration in [Step 19](controller-step-19.md).
