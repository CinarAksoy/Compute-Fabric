# ADR-013: Native Linux Worker job runner, host telemetry, and multi-OS overflow

- **Status:** Accepted (Step 17)
- **Date:** 2026-12-31
- **Supersedes / extends:** Extends [ADR-001](0001-controller-and-worker-boundaries.md), [ADR-002](0002-job-attempt-and-lease-protocol.md), [ADR-004](0004-cooperative-checkpoint-and-resume.md), [ADR-006](0006-isolated-container-execution.md), and [ADR-012](0012-desktop-tray-and-local-owner-control.md).

## Context

Through Phase 5 (`v0.5.0-beta.1`, commit `dc579a8`), Linux Workers could supervise hardened private Docker services (`service-demo`, Step 13), while native host job execution remained stubbed in `internal/execution/runner_other.go` (`Ready() == false`) and host capacity reported `0, 0` in `internal/telemetry/resources_other.go`. `DefaultGoTestProfile` also defaulted unconditionally to `TargetArch: "AMD64"`, preventing native `linux/arm64` `DOCKER_LINUX` `go-test` runs.

Step 17 enables full native Linux AMD64 and ARM64 Worker job execution and live Windows ↔ Linux CPU overflow against the existing Oracle ARM64 `:step14` Controller with **zero database migration**, **zero `worker.proto` change**, and **zero `OpenAPI v1.8.0` break**.

## Decision

### 1. Isolated process-group supervision (`internal/execution/runner_linux.go`)

Every host job executes with behavioral parity to the Windows Job Object runner (`runner_windows.go`):

- **Non-root execution guard:** `Runner.Ready()` returns `true` only when `os.Geteuid() != 0`, `runtime.GOARCH` is `"amd64"` or `"arm64"`, and `Runner.Configured()` passes. Running host jobs as `root` is refused by default.
- **Process-group isolation:** Children spawn with `SysProcAttr{Setpgid: true}` so the child PID is its own process-group ID (`pgid == pid`). On normal exit, timeout, `LOCAL_STOP`, or checkpoint-grace expiry, teardown issues negative-PGID `SIGKILL` (`kill(-pgid, SIGKILL)`), reaps the direct child, and polls `/proc` until zero live non-zombie processes remain in the group (up to `4 s`). If cleanup cannot be confirmed, `Run()` returns `ErrUncertain`, blocking further admission.
- **Bounded pipes and closed stdin:** Child `stdin` binds to `/dev/null`; `stdout` and `stderr` drain concurrently through OS pipes into bounded `16 KiB` capture buffers so a grandchild holding a pipe cannot deadlock `cmd.Wait()`.
- **Minimal sanitized environment:** Children receive only `PATH=/usr/local/bin:/usr/bin:/bin`, `HOME=<workspace>`, and `LANG=C.UTF-8`. Zero `FABRIC_*` credentials, tokens, or caller variables are inherited.
- **Sleep-inclusive monotonic clock:** `Clock()` reads `unix.CLOCK_BOOTTIME` (falling back to `unix.CLOCK_MONOTONIC`) so lease deadlines and runtime timeouts advance accurately across host suspend/resume.
- **Cooperative checkpoint parity:** The monitor loop polls `guard.Continue()`, runtime timeout, and `guard.CheckpointRequested()`, atomically writes `guard.CheckpointFile`, notifies the Controller asynchronously via `OnCheckpointSignal`, tightens the grace deadline if `MANUAL` escalates to `OWNER_ACTIVITY`, and terminates the entire process tree if the grace period expires (`RESULT_OUTCOME_LOCAL_STOP`).
- **Zombie-aware local liveness:** `internal/localcontrol/proc_linux.go` parses `/proc/<pid>/stat` and treats zombie (`Z`/`X`) PIDs as dead in `ProcessAlive(pid)`, preventing stale Workers from appearing alive while awaiting reap.

### 2. PID-reuse-safe crash recovery journal (`active-job`)

Before invoking `cmd.Start()`, the runner atomically writes `<FABRIC_WORKER_STATE>/active-job` as bounded JSON (`version: 1`):

```json
{
  "version": 1,
  "worker_state_hash": "<sha256-of-clean-state-dir>",
  "attempt_id": "A12",
  "phase": "launching|running",
  "pid": 12345,
  "pgid": 12345,
  "start_ticks": 987654,
  "boot_id": "<kernel-boot-id>",
  "cgroup_path": "/sys/fs/cgroup/.../fabric-<hash12>-A12"
}
```

Immediately after `cmd.Start()`, the runner reads field 22 (`starttime` ticks) from `/proc/<pid>/stat` (guaranteed stable while the child is unreaped) and atomically updates `active-job` to `phase: "running"`.

On startup, `Recover()` enforces:
1. Corrupt journals, unknown versions, invalid attempt IDs, mismatched `worker_state_hash`, or `pgid_only` journals stranded in `phase: "launching"` with `pid == 0` fail **closed** with `ErrUncertain` and leave `active-job` intact.
2. If `boot_id` is recorded and differs from `/proc/sys/kernel/random/boot_id`, the host rebooted and ephemeral PIDs/cgroups are gone; `active-job` is removed without signaling anything.
3. If `cgroup_path` is recorded, it is validated strictly to reside beneath the allowed cgroup root and carry the `fabric-<hash12>-` prefix before emptying (`cgroup.kill` / `cgroup.procs`) and removing the directory.
4. For `pgid_only` recovery, `/proc/<pid>/stat` must match both `start_ticks` and `pgrp` before issuing `kill(-pgid, SIGKILL)`. Any mismatch or missing `/proc/<pid>/stat` skips signaling to prevent killing an unrelated process after PID wraparound.

### 3. Optional delegated cgroup v2 supervision (`internal/execution/cgroup_linux.go`)

- The runner probes unified cgroup v2 via `FABRIC_CGROUP_ROOT` (if explicitly configured under `/sys/fs/cgroup`) or `/proc/self/cgroup` (`0::` line).
- A root qualifies **only** if a temporary probe directory can actually be created and cleaned up inside it (and writable `cgroup.procs` exists). Unprivileged Linux shells without systemd `Delegate=yes` fall back cleanly to `pgid_only`.
- When delegated cgroup v2 is available, each attempt gets an isolated child directory `fabric-<state-hash-12>-<attempt>`, writes `memory.max` and `pids.max` when configured and exposed by the delegated subtree, attaches the child PID atomically via `UseCgroupFD`/`CgroupFD` (with `cgroup.procs` write fallback), terminates via atomic `cgroup.kill` (falling back to iterating `cgroup.procs` on kernels lacking `cgroup.kill`), confirms `cgroup.procs` is empty, and removes the directory.
- **Explicit capability reporting:** The active supervision mode (`"cgroup_v2"` or `"pgid_only"`, and `"job_object"` on Windows) is logged at Worker startup and published in `status.json` as `supervision_mode` (`omitempty`). The Worker never silently claims cgroup enforcement when operating in `pgid_only` mode.

### 4. Linux host telemetry and headless activity policy

- `internal/telemetry/meminfo.go` parses `/proc/meminfo` (`MemTotal` and `MemAvailable` in KiB converted to MiB) without overflow, returning `0` (fail-closed) when `MemAvailable` is missing or malformed. `resources_linux.go` pairs it with `runtime.NumCPU()`, clamped to protocol bounds (`1..64` cores, `1..1048576` MiB).
- Optional startup caps `FABRIC_ALLOCATABLE_CPU` (`1..64`) and `FABRIC_ALLOCATABLE_MEMORY_MIB` (`1..1048576`) cap advertised job capacity before any idle-mode reserve subtraction, protecting colocated Controller/PostgreSQL/unrelated services on shared VPS hosts.
- **Headless activity policy:** Dedicated Linux servers run explicitly with `FABRIC_IDLE_ONLY=false` (always-on admission, still honoring local `worker pause`, `worker resume`, `policy.json` quiet hours, and `worker stop`; `blocked_executables` remains harmlessly inactive without claiming desktop focus telemetry). When `FABRIC_IDLE_ONLY=true` is set on headless Linux with no desktop idle probe, `SampleActivity()` returns `Activity{Valid: false}`, keeping admission strictly `BLOCKED` (`ACTIVITY_PROBE_UNAVAILABLE` in `status.json`).

### 5. Native `DOCKER_LINUX` `go-test` architecture selection and overflow

- `execution.DefaultGoTestProfileForArch(imageRef, imageDigest, arch)` resolves optional `FABRIC_GOTEST_ARCH` (`AMD64` | `ARM64`), defaulting to `ARM64` on `linux/arm64` and `AMD64` elsewhere (including Windows Docker WSL2). `DefaultGoTestProfile` delegates cleanly to it so existing callers retain compatibility.
- `ContainerRunner.Probe` advertises `runtime: "DOCKER_LINUX"` on native Linux Docker Engine after verifying `OSType=linux`, `MemoryLimit`, `PidsLimit`, `seccomp`, the static ELF `watchdog` matching the host arch, and the exact digest-pinned image matching `linux/<arch>`.
- **Native Linux bind-mount permissions:** Unlike Windows Docker Desktop (NTFS/WSL2), native Linux Docker enforces POSIX ownership and modes against container user `65532:65532`. `ContainerRunner` therefore publishes `control/deadline` and `control/stop` atomically at mode `0644` (immune to `umask 077`) in a `0755` `control/` directory, and `handleGoTest` sets `input/` directories to `0755` and regular files to `0644` (failing closed on error or unexpected symlink) while keeping the host parent `attempts/<id>/` directory at mode `0700`.
- Scheduler matching remains strictly enforced: `OS=WINDOWS` / `OS=LINUX` and `ARCH=AMD64` / `ARCH=ARM64` jobs never cross onto an incompatible OS or architecture, while `OS=ANY, ARCH=ANY` jobs overflow cleanly across Windows AMD64 and Linux ARM64/AMD64 Workers.

## Consequences

- Linux AMD64 and ARM64 Workers run `sum`, `batch` (cooperative checkpoint/resume), `inventory`, and native `DOCKER_LINUX` `go-test` alongside private Docker services (`service-demo`).
- macOS remains cleanly stubbed (`//go:build !windows && !linux`) until native `launchd` and `IOHIDSystem` support exists.
- Linux release bundles (`compute-fabric-<ver>-linux-{arm64,amd64}.tar.gz`) include `sum`, `batch`, and `inventory` with role `controller-client-full-worker`.
- Zero changes to `proto/`, `api/v1/openapi.yaml`, or PostgreSQL schema `8`; live Oracle `:step14` Controller requires no redeploy.
