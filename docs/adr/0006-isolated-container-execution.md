# ADR 006 · Isolated container execution for coding-agent test profiles

**Status:** Verified for Windows/amd64 hosts running Linux/amd64 containers via local Docker Engine with WSL2 (Step 8). Third-party multi-tenant workloads remain out of scope and require a separate isolation review.

## Context

Step 7 established immutable workspace snapshots (`S<id>`), scoped chunked transfers, and fenced artifact publication (`R<id>`) for trusted preinstalled executables (`inventory`). Coding agents now need to run project tests (`go test -json -count=1 ./...`) on an immutable snapshot of an owner's working tree inside an isolated container without exposing host files, credentials, Docker engine access, or outbound network connectivity, and without allowing a runaway container to survive Worker crashes or lease expiration.

## Decisions

### 1. Candidate runtime selection and verified platform controls

- **First target runtime:** Linux containers (`linux/amd64`) executed on the existing Windows/amd64 Worker through an owner-configured local Docker Engine backed by WSL2 (`DOCKER_WSL2`), or natively on a Linux host (`DOCKER_LINUX`).
- **Required runtime controls verified before advertisement:**
  - Local Docker Engine reachable with `OSType == "linux"`.
  - Cgroup v2 (`CgroupVersion == "2"`) with active `MemoryLimit == true` and `PidsLimit == true` enforcement (verified on Docker Desktop `29.4.3`, WSL2 kernel `6.6.114.1-microsoft-standard-WSL2`, cgroupfs v2).
  - Built-in seccomp profile active (`name=seccomp,profile=builtin`).
  - Preloaded owner-approved image verified locally by immutable `sha256` digest and exact target platform (`linux/amd64`). The Worker **never** pulls images during scheduling or launch.
  - Static Linux/amd64 PID-1 watchdog binary (`cmd/watchdog`, ELF binary) verified present locally.
- **Fail-closed capability advertisement:** Container profiles are advertised in `Capabilities.container` only when every required control and image digest check passes. If the daemon is stopped, cgroup limits are missing, or the approved image is removed, the Worker drops container profile advertisement immediately while preserving existing host-executable workflows (`sum`, `gpu_demo`, `batch`, `inventory`).

### 2. Independent runtime-side stop deadline across Worker crash and disconnect

The existing Windows Job Object (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`) supervises host executables, but a container created through the Docker daemon runs inside the WSL2 Linux VM and can outlive a killed or disconnected Windows Worker. Step 8 enforces the absolute stop deadline with two independent layers:

1. **In-container PID-1 lease and runtime watchdog (`cmd/watchdog`):**
   - A small static Linux/amd64 Go binary is bind-mounted read-only at `/run/fabric-bin/watchdog:ro` and configured as the container `--entrypoint` (PID 1 of the container's isolated PID namespace).
   - Because PID 1 runs as a single static binary polling in-process without calling `fork`, it remains functional even if the workload exhausts `--pids-limit`. Linux marks PID 1 `SIGNAL_UNKILLABLE` inside its PID namespace, and `--cap-drop=ALL`, `--security-opt=no-new-privileges:true`, and seccomp block `ptrace`.
   - The Worker mounts a private per-attempt control directory read-only at `/run/fabric-control:ro` containing a single Unix-millisecond timestamp file `deadline` (initialized to the safe lease stop deadline and refreshed atomically on each `RenewLease`) and an optional `stop` marker.
   - PID 1 spawns the fixed profile command in its own process group (`Setpgid: true`) and polls every 100 ms: if `/run/fabric-control/stop` appears, `now >= deadline` (e.g. Worker crashed or lost daemon connectivity), or monotonic elapsed time reaches `timeout_seconds`, PID 1 sends `SIGKILL` to `-pgid` and exits (`124` for timeout, `137` for lease/stop). Exiting PID 1 causes the Linux kernel to immediately `SIGKILL` and reap every remaining descendant process in the container's PID namespace.
2. **Host-side Worker watchdog and startup reconciliation:**
   - While running, the Worker monitors monotonic lease deadlines, owner activity, emergency stop, and revocation independently of `docker start -a` and log collection. On interruption it writes `/run/fabric-control/stop`, issues `docker kill`, confirms `State.Running == false` via `docker inspect`, removes the container (`docker rm -f`), and clears its attempt scratch/control files.
   - Every Fabric container is created with `--restart=no`, ownership labels (`com.computefabric.managed=true`, `com.computefabric.worker_state_hash`, `device_id`, `job_id`, `attempt_id`, `profile_id`, `profile_revision`), and an atomic pre-start journal (`active-container`) written **before** `docker start`.
   - On restart (`Recover`), the Worker reconciles only containers matching its journaled ID and exact `worker_state_hash` label, never touching unrelated containers or shared images. If daemon access is unavailable while an unresolved container journal exists, `Recover` fails closed and keeps Worker admission `BLOCKED`.

### 3. Constrained execution profile (`go-test` v1)

- **Profile definition:** `profile_id: "go-test"`, `version: 1`, target `LINUX/AMD64`, pinned image digest (trialed with `golang@sha256:8bee1901f1e530bfb4a7850aa7a479d17ae3a18beb6e09064ed54cfd245b7191`, Go 1.24.13 on Alpine), fixed argument vector `["/usr/local/go/bin/go", "test", "-json", "-count=1", "./..."]`.
- **Immutable `profile_revision`:** Lowercase 64-hex SHA-256 of the canonical JSON covering profile ID, version, target platform, image digest, command vector, network mode, read-only rootfs, non-root UID/GID (`65532:65532`), dropped capabilities, `no-new-privileges`, resource limits (`max_cpu_cores`, `max_memory_mib`, `max_pids`, `tmp_mib`, `cache_mib`, `max_timeout_seconds`, `max_report_bytes`), and explicit environment allowlist (`HOME=/tmp`, `GOCACHE=/cache/go-build`, `GOTMPDIR=/tmp`, `GOPROXY=off`, `GOSUMDB=off`, `GOTOOLCHAIN=local`, `CGO_ENABLED=0`, `PATH=...`, plus `GOMAXPROCS` clamped to requested CPU cores).
- **Filesystems and isolation:**
  - Read-only root filesystem (`--read-only`).
  - Read-only staged snapshot bind mount (`/workspace/src:ro`).
  - Private bounded `tmpfs` mounts: `/tmp:rw,exec,nosuid,nodev,size=<tmp_mib>m` (requires `exec` so `go test` can execute compiled test binaries) and `/cache/go-build:rw,noexec,nosuid,nodev,size=<cache_mib>m`.
  - No host output directory mounted into the container: the trusted Worker captures bounded container stdout/stderr outside the container and writes `test-report.json`, `test-events.jsonl`, and `diagnostic.txt` on the host side before uploading via Step 7's fenced artifact protocol.
  - `--network=none`; no host credentials, Worker mTLS key, or Docker socket mounted.
- **Strict rejection of overrides and explicit approval:**
  - Callers cannot specify custom images, shell strings, entrypoint overrides, host paths, extra mounts, elevated permissions, or arbitrary environment variables.
  - Container profile execution requires the explicit caller scope `profiles:run` (and optional per-caller `allowed_profiles` restriction). Callers lacking profile approval receive HTTP `403 APPROVAL_REQUIRED` with `guidance: "request_approval"`.

### 4. Platform trial measurements and restrictions

- **Disposable probe & independent watchdog trial (2026-12-28):**
  - Host: Windows/amd64, Docker Desktop `29.4.3`, WSL2 Linux kernel `6.6.114.1-microsoft-standard-WSL2`, cgroupfs v2, `MemoryLimit=true`, `PidsLimit=true`, `seccomp=builtin`.
  - Image: `golang@sha256:8bee1901f1e530bfb4a7850aa7a479d17ae3a18beb6e09064ed54cfd245b7191` (`linux/amd64`, Go `1.24.13`).
  - Verified findings:
    1. Cold stdlib compilation with `--memory=256m --memory-swap=256m` and unconstrained `GOMAXPROCS` triggered genuine cgroup v2 OOM kills (`signal: killed`); setting `GOMAXPROCS` to requested CPU cores and `--memory=768m` (accounting for in-memory `tmpfs` build cache) completed cold `go test -json` cleanly in `17.1 s` as `uid=65532 gid=65532`.
    2. Docker `tmpfs` mounts default to `noexec`; `/tmp` explicitly enables `exec,nosuid,nodev` while `/cache/go-build` keeps `noexec,nosuid,nodev`.
    3. Killing the host `docker start -a` client at `1,146 ms` while running two background `sleep 300` descendants with a 4 s lease deadline resulted in autonomous container + descendant termination by PID-1 watchdog at `3,841 ms` (`State.Running=false`, `ExitCode=137`) with zero host `docker kill` calls.
- **Known platform restrictions documented before unattended use:**
  - Docker Desktop on Windows requires WSL2 to be running in the owner's interactive session; if the daemon stops or WSL2 restarts, containers created with `--restart=no` exit and the Worker blocks container profile admission until recovery confirms no owned container remains.
  - Because `tmpfs` counts against container cgroup memory on Linux, `max_memory_mib` must stay comfortably above `tmp_mib + cache_mib` (default `1024 MiB` RAM for `128 MiB` `/tmp` + `256 MiB` `/cache/go-build` so cold standard-library builds including `net` never hit `ENOSPC`).
  - Host suspend/resume relies on WSL2 clock resynchronization and `GetTickCount64` monotonic checks on the Windows Worker; if the host clock jumps past `deadline`, both the Worker and PID-1 watchdog terminate immediately. Unattended production use across long sleep/resume cycles should be verified per host before enabling.
  - Third-party untrusted multi-tenant code requires microVM/gVisor/Kata-level isolation rather than standard Docker/WSL2 containers.

## Consequences

- Coding agents can submit immutable snapshots to an owner-approved offline `go-test` profile on a Windows/amd64 Worker targeting Linux/amd64 containers, receive structured failure reports (`test-report.json`) even for failing tests, and iterate safely without host or network exposure.
- Legacy Workers (`container_version = 0`) never receive `go-test` offers or replays, and existing `sum`, `gpu_demo`, `batch`, and `inventory` workflows remain completely unchanged.
