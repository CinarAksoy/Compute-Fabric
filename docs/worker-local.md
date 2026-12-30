# Run the Worker and CLI locally

The first CPU workflow uses a Windows/amd64 Worker, a Controller with PostgreSQL, the `fabric` CLI, and a standalone `sum.exe` program. The Worker starts blocked, enrolls with a one-use token, and uses its own verified certificate for the gRPC connection. Run the Worker from a standard, non-elevated Windows account with access to the configured executable, workspace and private local state. A dedicated standard account is suitable for unattended execution of trusted owner code.

## 1. Build and configure

Follow the [Controller setup](controller-local.md) to create the database, test CA, scoped caller credentials and listening addresses. Start the Controller in its own terminal. Build the local executables from the repository root.

```powershell
$bin = Join-Path $env:LOCALAPPDATA 'ComputeFabric/bin'
$demo = Join-Path $env:LOCALAPPDATA 'ComputeFabric/demo'
New-Item -ItemType Directory -Force $bin,$demo | Out-Null
go build -o "$bin/worker.exe" ./cmd/worker
go build -o "$bin/fabric.exe" ./cmd/fabric
go build -o "$bin/sum.exe" ./cmd/sum
```

In the Worker terminal, configure only the Worker settings. Copy the public CA certificate where the Worker account can read it. Retain signing keys and database credentials on the Controller.

```powershell
$bin = Join-Path $env:LOCALAPPDATA 'ComputeFabric/bin'
$demo = Join-Path $env:LOCALAPPDATA 'ComputeFabric/demo'
$env:FABRIC_CONTROLLER_URL = 'https://127.0.0.1:8443'
$env:FABRIC_GRPC_ADDRESS = '127.0.0.1:8444'
$env:FABRIC_TRUSTED_CA = "$env:LOCALAPPDATA/fabric-dev-identity/ca.pem"
$env:FABRIC_DEVICE_NAME = 'home-worker'
$env:FABRIC_WORKER_STATE = "$env:LOCALAPPDATA/ComputeFabric/worker"
$env:FABRIC_DEMO_WORKSPACE = $demo
$env:FABRIC_SUM_EXECUTABLE = "$bin/sum.exe"
```

Use absolute paths on a local fixed drive for the private state directory. The default state directory is `%LOCALAPPDATA%\ComputeFabric\worker`. Windows ACLs restrict state access to the running account and SYSTEM. The Worker locks its state directory and certificate identity while running. A certificate belongs to one Worker and its local state. Enrollment keys must stay on the machine that generated them.

The executable and workspace must be configured to advertise the `sum` / `demo` pair. The adapter reports allocatable logical CPUs and available physical memory, bounded to v1 protocol limits. It requires a working Windows Job Object adapter and at least one logical CPU and 64 MiB of available memory for admission. Windows/amd64 is the verified runtime target. Other platform adapters remain blocked. Run known, trusted owner code in the allowlisted executable.

## 2. Enroll and start

From the Controller administrator terminal, issue the one-use token using the owner associated with the CLI token.

```powershell
$enrollmentToken = (& "$config/controller.exe" issue-token local-owner) | ConvertFrom-Json
```

Transfer the token privately to the Worker terminal as `$enrollmentToken`. Pipe it to standard input, then start the Worker.

```powershell
$enrollmentToken | & "$bin/worker.exe" enroll
Remove-Variable enrollmentToken
& "$bin/worker.exe" start
```

The enrollment command prints the device ID. It generates a fresh Ed25519 private key locally and saves the verified certificate, chain and key as one atomic identity record. `start` reloads the existing identity. It cleans up any outstanding local Job Object before admitting work. Structured logs show device IDs, attempt IDs, process IDs, lease events and process exits.

If enrollment fails after sending the request, reconcile the token from the Controller administrator terminal using `inspect-token -` and `revoke-token -` as described in the [Controller guide](controller-local.md#4-local-administrator-operations). Issue a fresh token and enroll with `worker enroll` if no identity was saved. For an existing registration, first stop the Worker and revoke the old device from the Controller. Run `worker enroll --replace` with a fresh token to atomically save a new key and device ID. Expired or revoked credentials block admission.

## 3. Discover devices, submit and retrieve

In the CLI terminal, configure the public CA and load the scoped caller credential created in the Controller guide privately as `$callerToken`. The CLI state directory defaults to `%LOCALAPPDATA%\ComputeFabric\cli`. The `FABRIC_CALLER_TOKEN_FILE` setting can reference a private file containing the bearer token instead of setting `FABRIC_CALLER_TOKEN` in the environment.

```powershell
$bin = Join-Path $env:LOCALAPPDATA 'ComputeFabric/bin'
$env:FABRIC_CONTROLLER_URL = 'https://127.0.0.1:8443'
$env:FABRIC_TRUSTED_CA = "$env:LOCALAPPDATA/fabric-dev-identity/ca.pem"
$env:FABRIC_CALLER_TOKEN = $callerToken
$env:FABRIC_CLI_STATE = "$env:LOCALAPPDATA/ComputeFabric/cli"
& "$bin/fabric.exe" devices
$jobId = & "$bin/fabric.exe" run sum 1 100
& "$bin/fabric.exe" job $jobId
```

Device discovery prints the registration, capabilities, availability, heartbeat freshness and Controller reservation as separate fields. A ready Worker normally polls every two seconds. `run` submits one logical CPU, 64 MiB, a 60-second runtime limit and one execution attempt. The job ID is written to standard output and the submission key to standard error. Use the job command again until the job reaches a terminal state. A successful example displays `SUCCEEDED`, exit code zero and decoded stdout `5050`.

The CLI saves the exact request and random submission key before sending it. If the response disappears or the service returns 503, use the recorded key after restarting the CLI under the same owner and caller subject.

```powershell
$submissionKey = 'paste-the-printed-submission-key'
& "$bin/fabric.exe" retry $submissionKey
```

The journal retains submission records, so a known key can be replayed again after a successful response. A new `run` command deliberately creates a new key. Use the same Controller origin and caller subject when retrying, including after token rotation. CLI exit codes are 0 for a successful command, 2 for invalid inputs, 3 for authorization failures, 4 for a missing job, 5 for conflicting submissions, 6 for unavailable or lost-response requests, and 1 for local configuration or other errors.

## 4. Stop the Worker and recover

In another terminal using the same `FABRIC_WORKER_STATE` setting and executable, request local stop.

```powershell
$bin = Join-Path $env:LOCALAPPDATA 'ComputeFabric/bin'
$env:FABRIC_WORKER_STATE = "$env:LOCALAPPDATA/ComputeFabric/worker"
& "$bin/worker.exe" stop
```

The command writes a persistent owner-stop marker. The running Worker detects it locally, blocks new admission, terminates the active process tree and reports the outcome when possible. Ctrl+C in the Worker terminal also initiates shutdown. The Worker may spend a few seconds acknowledging the final outcome and heartbeat. If the Controller is offline, the Worker saves an unresolved result for replay on the next explicit `worker start`. Starting again clears the owner-stop marker, recovers local runtime state, and establishes a fresh heartbeat before claiming.

A running grant lasts 30 seconds on the Controller. The Worker uses elapsed time from the grant request start, the returned remaining duration and a five-second safety margin. It begins terminating the tree an additional second before that local deadline. It tries to renew every ten seconds and waits one second before retrying the same renewal sequence after a transport failure. The watchdog and job runtime timeout operate separately from network RPCs. The Windows Job Object contains descendants before the initial thread is resumed, and the kill-on-close limit covers abrupt Worker process exit. The Worker verifies tree exit before clearing its local execution journal. Windows [elapsed-time documentation](https://learn.microsoft.com/en-us/windows/win32/sysinfo/windows-time) describes the sleep-inclusive timer used by the adapter. See the Step 3 record for measured and simulated checks.

After stopping the Worker, restart the Controller using the original database. Run `fabric job $jobId` again. The result is read from PostgreSQL. Heartbeat freshness turns false after 15 seconds without a committed heartbeat, while a live outstanding reservation is tracked independently.

## 5. Runtime verification

Use the disposable PostgreSQL cluster and test database from the [Controller guide](controller-local.md#1-database). The runtime tests create isolated schemas, temporary certificates, binaries and local workspaces. Long-running fixtures are used only inside tests. The trusted executable allowlist includes `sum` and the separately opted-in GPU demo.

```powershell
go build ./...
go test ./...
go vet ./...
go test ./tests/integration ./internal/store ./cmd/controller -count=1 -v
go test ./internal/demo ./internal/worker ./tests/faults -count=1 -v
go test ./tests/e2e -count=1 -v
git diff --check
```

The e2e and PostgreSQL integration tests require `FABRIC_TEST_DATABASE_URL` and skip when it is missing. To verify the two-machine workflow, use the Step 4 cases described in the [delivery plan](roadmap.md) and the [Step 3 verification record](plans/controller-step-3.md).

## 6. Owner-idle mode and GPU demonstration

CPU work retains the previous admission behavior by default. To enable owner-idle admission, run the Worker in the owner's unlocked, active Windows console session with a standard account. It requires valid, recent elapsed-input samples before it can claim work. A service session, disconnected session, secure desktop, other interactive user or unverified sample blocks work. The default idle interval is five minutes; a full interval of valid observation and a two-second cooldown are required after a relevant interruption. The configurable idle threshold is between one second and 24 hours. The Worker polls the activity signal independently of connectivity and terminates the job tree on activity. The manual stop marker continues to require an explicit restart.

```powershell
$env:FABRIC_IDLE_ONLY = 'true'
$env:FABRIC_IDLE_THRESHOLD = '5m'
```

Owner-idle mode reserves 512 MiB RAM and one logical CPU when more than one CPU exists. On a Windows amd64 NVIDIA machine, install the NVIDIA driver including CUDA driver and NVML libraries, then build the trusted GPU demo executable. The GPU executable uses the driver's PTX JIT; the CUDA toolkit is unnecessary for building it. Keep the normal sum executable configured as well. GPU admission requires owner-idle mode and the opt-in GPU executable setting.

```powershell
go build -o "$bin/gpu_demo.exe" ./cmd/gpu_demo
$env:FABRIC_GPU_EXECUTABLE = "$bin/gpu_demo.exe"
& "$bin/worker.exe" start
```

On another terminal with the existing CLI configuration:

```powershell
& "$bin/fabric.exe" devices
& "$bin/fabric.exe" run gpu_demo 1000000 10
& "$bin/fabric.exe" job J1 # use the submitted job ID
```

`devices` displays GPU v1 capability snapshots, stable UUIDs, sample age, compatible runtime and allocatable VRAM after a 256 MiB reserve. A missing NVIDIA runtime produces an empty GPU array; eligible CPU work remains available during idle. GPU submissions request a single GPU, at least 256 MiB allocatable VRAM, and return a verified checksum and selected UUID. Use the job ID to retrieve the result or an interruption reason; retry a submission with its original key as before. With no compatible, fresh GPU the job remains queued. There is no automatic CPU fallback for GPU jobs.

Stop and restart the Worker with `FABRIC_GPU_EXECUTABLE` removed and `FABRIC_IDLE_ONLY=false` to return to default CPU behavior, or keep idle-only mode enabled for CPU work. If the process outcome is uncertain, keep the Worker blocked until startup recovery confirms cleanup. See the [Step 5 record](plans/controller-step-5.md) for the actual platform matrix and outstanding NVIDIA workload, physical input, resource-release, and sleep/resume trials.

## 7. Isolated container execution profile (`go-test` v1)

The `go-test` execution profile runs `go test -json -count=1 ./...` against an immutable Step 7 snapshot inside a hardened, offline Linux container (`linux/amd64`) supervised by a static Linux PID-1 lease/runtime watchdog (`cmd/watchdog`). See [ADR-006](adr/0006-isolated-container-execution.md) for isolation boundaries and platform trial measurements.

### Enable the profile

1. Ensure Docker Desktop (WSL2 Linux engine, cgroup v2, seccomp) is running, and preload an owner-approved Go image pinned by immutable `sha256` digest (the Worker never auto-pulls images at runtime):

```powershell
docker pull --platform linux/amd64 golang:1.24-alpine
docker image inspect golang:1.24-alpine --format '{{json .RepoDigests}} {{.Os}}/{{.Architecture}}'
```

2. Build the static Linux/amd64 PID-1 watchdog binary from the same source revision:

```powershell
$bin = Join-Path $env:LOCALAPPDATA 'ComputeFabric/bin'
$env:GOOS = 'linux'; $env:GOARCH = 'amd64'; $env:CGO_ENABLED = '0'
go build -trimpath -o "$bin/watchdog" ./cmd/watchdog
Remove-Item Env:GOOS,Env:GOARCH,Env:CGO_ENABLED
```

3. Configure the Worker with the pinned image digest and watchdog binary path, plus optional resource bounds (clamped to profile policy):

```powershell
$env:FABRIC_GOTEST_IMAGE = 'golang@sha256:8bee1901f1e530bfb4a7850aa7a479d17ae3a18beb6e09064ed54cfd245b7191'
$env:FABRIC_WATCHDOG_EXECUTABLE = "$bin/watchdog"
# Optional overrides (defaults: 2 CPUs, 1024 MiB RAM, 128 PIDs, 128 MiB /tmp, 256 MiB cache, 120 s timeout)
$env:FABRIC_GOTEST_MAX_CPU = '2'
$env:FABRIC_GOTEST_MAX_MEMORY_MIB = '1024'
$env:FABRIC_GOTEST_MAX_PIDS = '128'
$env:FABRIC_GOTEST_TMP_MIB = '128'
$env:FABRIC_GOTEST_CACHE_MIB = '256'
$env:FABRIC_GOTEST_MAX_TIMEOUT = '120'
& "$bin/worker.exe" start
```

The Worker computes the immutable `profile_revision` SHA-256 over all execution settings and advertises `capabilities.container` (v1) and `go-test` only when the live runtime probe confirms Linux Docker Engine, cgroup v2 memory/PIDs limits, seccomp, ELF watchdog binary, and exact local image digest match.

### Disable, remove, and recover stranded resources

- **Disable the profile:** Stop the Worker (`worker stop`), remove `FABRIC_GOTEST_IMAGE` and `FABRIC_WATCHDOG_EXECUTABLE` from the environment, and start the Worker again. Existing `sum`, `gpu_demo`, `batch`, and `inventory` workflows continue normally. On startup, the Worker still reconciles any leftover `active-container` journal before admitting work.
- **Remove the pinned image:** After disabling the profile and confirming zero running Fabric containers, remove only the pinned image if no longer needed (`docker rmi golang@sha256:...`). If an approved image is removed while a Worker is running, the Worker declines any pending `go-test` offer with `PROFILE_UNAVAILABLE`, never launches, and drops `go-test` from its next heartbeat.
- **Recover stranded containers manually:** Fabric labels every container it creates with `com.computefabric.managed=true`, `com.computefabric.worker_state_hash`, `com.computefabric.device_id`, and `com.computefabric.attempt_id` (`--restart=no`). Inspect and remove only Fabric-owned containers without touching unrelated workloads or shared images:

```powershell
docker ps -a --filter label=com.computefabric.managed=true
docker rm -f <fabric-container-id>
```

If an abrupt Worker crash leaves an `active-container` journal while Docker Desktop is stopped, restarting the Worker keeps admission `BLOCKED` until Docker Engine is reachable and startup recovery confirms cleanup.

### Host capability matrix

| Host platform | Container target | Status | Required controls and notes |
| --- | --- | --- | --- |
| Windows/amd64 + Docker Desktop (WSL2, cgroup v2, seccomp) | `LINUX/AMD64` | **Supported (verified)** | Requires interactive WSL2 session, preloaded digest-pinned image, static ELF `watchdog`, and `max_memory_mib` above `tmp_mib + cache_mib` (default `1024 MiB`). |
| Windows/amd64 without Docker / WSL2 stopped / missing pinned image | — | **Blocked (container profile disabled)** | Worker drops `capabilities.container` and `go-test` automatically; native `sum`, `gpu_demo`, `batch`, and `inventory` remain unaffected. |
| Linux/amd64 & Linux/arm64 + Docker Engine (cgroup v2, seccomp) | `LINUX/AMD64`, `LINUX/ARM64` | **Supported (`DOCKER_LINUX`)** | Native Linux process-group + optional delegated cgroup v2 host runner (`runner_linux.go`, [ADR-013](adr/0013-linux-worker-job-runner-and-overflow.md)). Set `FABRIC_GOTEST_IMAGE` to a digest-pinned image matching `linux/<arch>` and `FABRIC_WATCHDOG_EXECUTABLE` to the matching static Linux ELF `watchdog` (optional `FABRIC_GOTEST_ARCH=AMD64|ARM64`). |
| macOS / ARM64 hosts / Windows containers | — | **Blocked** | Not verified; container execution profiles remain disabled. |
| Multi-tenant / untrusted third-party code | — | **Blocked (out of scope)** | Standard Docker/WSL2 containers cover trusted owner projects on owner hardware only; third-party code requires microVM/gVisor-class isolation. |

## 8. Owner-approved private services (Step 13)

Long-running private services (such as internal helper APIs or the `service-demo` reference health/echo service) run in a dedicated `ServiceSupervisor` isolated from the single preemptible job slot. See [ADR-010](adr/0010-private-service-registry-and-health.md).

### Enable on an `ALWAYS_ON` or `ON_DEMAND` Worker

- **Owner-idle separation:** `FABRIC_IDLE_ONLY=true` defaults `FABRIC_SERVICE_POLICY=DISABLED` and rejects `FABRIC_SERVICE_POLICY=ALWAYS_ON` at startup so always-on services never run on idle-only personal machines.
- **Digest-pinned profile & loopback-only binding:** Build or preload the approved image and supply its immutable `sha256` digest plus an approved loopback port range:

```sh
FABRIC_SERVICE_POLICY=ALWAYS_ON
FABRIC_SERVICE_DEMO_IMAGE=sha256:<64-hex-image-id-or-repo@sha256:...>
FABRIC_SERVICE_MAX_CPU=2
FABRIC_SERVICE_MAX_MEMORY_MIB=512
FABRIC_SERVICE_PORT_START=19100
FABRIC_SERVICE_PORT_END=19199
# Optional Worker-local bearer token file (never sent to Controller or MCP):
# FABRIC_SERVICE_TOKEN_FILE=/path/to/service-token.txt
```

Every managed service container enforces `--read-only`, `--cap-drop=ALL`, `--security-opt=no-new-privileges:true`, `--restart=no` (Worker owns exponential backoff `1s -> 60s` and `CRASH_LOOP_BACKOFF` circuit breaker), non-root user `65532:65532`, zero host volume mounts, and strict loopback binding (`127.0.0.1:<port>`).

### Private access patterns (no public port exposure)

- **Same host:** Connect directly to `http://127.0.0.1:<port>/healthz` (and authenticated `/status` or `/echo` with `Authorization: Bearer <token>` if configured).
- **Remote owner client (SSH port-forward):** Forward only the loopback port over authenticated SSH:

```powershell
ssh -i $key -o ExitOnForwardFailure=yes -N -L 127.0.0.1:19100:127.0.0.1:19100 ubuntu@<worker-host>
```

- **Remote private access (SSH port-forward or local proxy):** Because services bind strictly to `127.0.0.1:<port>` on the Worker host (and run inside a dedicated ICC-disabled Docker bridge network), remote clients on a private network or tailnet must reach them through an owner-authorized SSH port-forward or local reverse proxy—never publish `0.0.0.0:<port>` or expose services to the public internet.
- **Bounded redacted diagnostics:** Retrieve lifecycle transitions, restart counts, HTTP probe status, and bounded redacted diagnostics (`<= 256` ASCII chars) with `fabric services inspect <SVn>` and `fabric services events <SVn> [--limit 20]`.
- **Emergency stop:** `worker stop` immediately terminates and removes all local managed service containers (`label=com.computefabric.kind=service`) even while disconnected from the Controller, without touching unrelated host containers, and reports `STOPPED` on reconnect.

## 9. Offline local owner controls and Windows system tray (Step 15)

All local owner controls operate strictly through owner-ACL-protected files under `FABRIC_WORKER_STATE` (`status.json`, `pause`, `stop`, `policy.json`) with zero network listeners and full offline authority even while the Controller is unreachable. See [ADR-012](adr/0012-desktop-tray-and-local-owner-control.md).

### Offline CLI commands (no Controller required)

```powershell
& "$bin/worker.exe" status [--json]
& "$bin/worker.exe" pause [--no-checkpoint] [--reason <text>]
& "$bin/worker.exe" resume
& "$bin/worker.exe" policy show
& "$bin/worker.exe" policy set --idle-only true --idle-threshold 5m --cooldown 2s --quiet-hours 22:00-07:00 --block-exe obs64.exe
& "$bin/worker.exe" policy reset
& "$bin/worker.exe" stop
```

- `pause` blocks new admission immediately (`< 500 ms` local monitor loop) and cooperatively checkpoints a running `batch` job by default (`--no-checkpoint` blocks new admission only).
- `policy.json` hot-reloads without restarting the Worker; malformed or oversized `policy.json` files fail closed to `POLICY_ERROR` (`AVAILABILITY_BLOCKED` on the Controller). Errors name the field and index only, never the offending value or a local path.
- `policy.json` overrides only the fields it contains. `worker policy set`, the tray, and the Dashboard write only what you change, so omitted `idle_only`, `idle_threshold_seconds`, and `cooldown_seconds` keep the Worker's startup `FABRIC_IDLE_ONLY`, `FABRIC_IDLE_THRESHOLD`, and cooldown. Turning idle-only off requires an explicit `--idle-only false` (or **Idle-Only Mode** off in the tray or Dashboard).
- `status` reports `STOPPING_EMERGENCY` after `worker stop` until the Worker exits or confirms that its jobs and services halted, then `STOPPED_EMERGENCY` (`stop_confirmed: true` in `--json`).
- Pause, quiet hours, and the app guard gate jobs only; managed services keep running until `worker stop`. Enabling `idle_only` at runtime stops services that an idle-only Worker refuses at startup (see [ADR-012](adr/0012-desktop-tray-and-local-owner-control.md)).
- Privacy boundary: activity and optional app-exclusion rules check strictly `GetLastInputInfo` elapsed time and lowercased foreground executable basenames (`[a-z0-9][a-z0-9._-]{0,63}\.exe`). Zero keystrokes, window titles, clipboard contents, or screenshots are read, and executable names never leave the local machine.

### Pure-Go Windows system tray (`cmd/fabric-tray`)

```powershell
$env:CGO_ENABLED = '0'
go build -ldflags="-H=windowsgui" -o "$bin/fabric-tray.exe" ./cmd/fabric-tray
Remove-Item Env:CGO_ENABLED
& "$bin/fabric-tray.exe" --state-dir "$env:LOCALAPPDATA/ComputeFabric/worker" --dashboard-url "http://127.0.0.1:18080"
```

The tray uses a named mutex in the logon session's `Local\` namespace (`Local\ComputeFabricTray-<state-hash>`) so duplicate launches in the same session exit cleanly with code `0`, renders dynamic Green/Blue/Amber/Red/Gray status icons and tooltips, provides one-click **Pause/Resume Work**, **Emergency Stop Now**, **Owner Policy** presets (idle-only on/off, idle threshold, quiet hours, edit `policy.json`), **Open Owner Dashboard**, and **Quit Tray** (leaving a running Worker active). **Emergency Stop Now** reports "completed" only after the Worker confirms; otherwise it reports "Emergency stop requested; waiting for worker exit".

To expose optional same-host controls inside the Owner Web Dashboard as well, pass `--worker-state` (or set `FABRIC_WORKER_STATE`) to `fabric-dashboard.exe`; all `/api/local-worker/*` routes stay strictly gated behind Step 14's loopback `Host`, launch-token session cookie, `Origin`/`Sec-Fetch-Site`, and `X-Fabric-CSRF` protections.

## 10. Platform compatibility & macOS prototype matrix

See [quickstart.md](quickstart.md) for guided installation (`install-windows.ps1` / `fabric init`) and release checksum verification.

| Target | Client / MCP / Dashboard | Worker runtime | Notes |
| --- | --- | --- | --- |
| Windows AMD64 | Supported (verified) | Supported (verified CPU, Job Objects, tray, offline stop) | Physical NVIDIA RTX CUDA/`gpu_demo` ([Step 5](plans/controller-step-5.md)) and Docker WSL2 concurrent `go-test` + service ([Step 13](plans/controller-step-13.md)) remain open hardware trials. |
| Linux ARM64 & AMD64 | Supported (Controller & CLI/MCP verified on ARM64; cross-compiled AMD64) | Supported (`runner_linux.go`, `sum`, `batch`, `inventory`, `DOCKER_LINUX` `go-test`, private Docker services) | Non-root execution required. Use `FABRIC_IDLE_ONLY=false` on headless servers (`true` fails closed with `ACTIVITY_PROBE_UNAVAILABLE`); optional `FABRIC_ALLOCATABLE_CPU`, `FABRIC_ALLOCATABLE_MEMORY_MIB`, and `FABRIC_CGROUP_ROOT` (`cgroup_v2` vs `pgid_only` reported in `status.json`). |
| macOS ARM64 & AMD64 | Cross-compiled (`CGO_ENABLED=0`); physical Mac smoke test **open** | **Prototype / Blocked** | Uses `~/Library/Application Support/ComputeFabric/` (`os.UserConfigDir()`). Worker requires a `launchd`/process-group supervisor, `IOHIDSystem` `HIDIdleTime` idle probe, and container runtime validation before job execution can be enabled. |
