# Compute Fabric Quickstart (Phase 5 Beta)

Get a first-time owner client and Windows Worker enrolled in under **5 minutes** and run your first remote job (`sum` + `batch` checkpoint/resume) in under **10 minutes**, without administrator rights or external runtimes.

> [!NOTE]
> The installers run strictly as a standard, non-elevated user and write secrets/identities with owner-only ACLs (`%LOCALAPPDATA%\ComputeFabric\` on Windows, `~/Library/Application Support/ComputeFabric/` on macOS, `${XDG_CONFIG_HOME:-~/.config}/ComputeFabric/` on Linux). Never pass bearer tokens or enrollment tokens as CLI flags.

## 1. Prerequisites and obtaining a release bundle

You need:
- A reachable Compute Fabric Controller HTTPS URL, gRPC address, trusted CA PEM file (`ca.pem`), an owner bearer token, and a single-use 43-character Worker enrollment token.
- Optional: Docker Desktop (WSL2, cgroup v2) for hardened `go-test` containers and private `service-demo` services.
- Optional: NVIDIA driver with NVML/CUDA for opt-in `gpu_demo` execution (CPU workloads work with no GPU).

### Option A: Build the release bundle locally from source (works immediately)

If no pre-built binary archive is published on [GitHub Releases](https://github.com/CinarAksoy/Compute-Fabric/releases) yet, build the reproducible release bundle locally with **Go 1.27.5+** (the embedded dashboard SPA in `internal/dashboard/dist/` is already included, so Node.js is only needed if you pass `-RebuildDashboard` / `--rebuild-dashboard`):

**Windows (PowerShell):**

```powershell
git clone https://github.com/CinarAksoy/Compute-Fabric.git
cd Compute-Fabric
.\deploy\release\build-release.ps1
cd dist\release
```

**Linux / macOS:**

```sh
git clone https://github.com/CinarAksoy/Compute-Fabric.git
cd Compute-Fabric
./deploy/release/build-release.sh
cd dist/release
```

### Option B: Download from GitHub Releases (when published)

When pre-built archives are published on [GitHub Releases](https://github.com/CinarAksoy/Compute-Fabric/releases), download the archive matching your platform together with `SHA256SUMS.txt` into an empty directory.

### Verify checksums and extract

From the directory containing the archive and `SHA256SUMS.txt` (`dist\release` if built locally):

**Windows (PowerShell):**

```powershell
$archive = "compute-fabric-0.5.0-beta.1-windows-amd64.zip"
$expected = (Get-Content SHA256SUMS.txt | Where-Object { $_ -like "*  $archive" }) -split "  " | Select-Object -First 1
$actual = (Get-FileHash -Algorithm SHA256 $archive).Hash.ToLowerInvariant()
if ($actual -ne $expected) { throw "SHA-256 mismatch for $archive" }
Expand-Archive -Path $archive -DestinationPath .\compute-fabric-bundle -Force
```

**Linux / macOS:**

```sh
sha256sum -c --ignore-missing SHA256SUMS.txt
# macOS alternative: shasum -a 256 -c --ignore-missing SHA256SUMS.txt
tar -xzf compute-fabric-0.5.0-beta.1-darwin-arm64.tar.gz   # or linux-amd64 / linux-arm64
```

## 2. Deploy or connect to a Controller

- **Local development Controller (PostgreSQL 17):** see [controller-local.md](controller-local.md).
- **Oracle Cloud ARM64 Controller (Docker Compose):** see [controller-oracle.md](controller-oracle.md).

From the Controller administrator terminal, issue:
1. A scoped owner caller bearer token (stored privately; never echoed into logs or shell history).
2. A single-use 43-character Worker enrollment token (`controller issue-token <owner>`).

## 3. Guided installation and Worker enrollment (`< 5 min`)

From the extracted Windows bundle directory (no elevation required):

```powershell
cd .\compute-fabric-bundle
.\install-windows.ps1 -AddToPath -CreateShortcuts
```

This installs the binaries into `%LOCALAPPDATA%\ComputeFabric\bin`, creates optional Start Menu shortcuts (`Compute Fabric Tray`, `Compute Fabric Dashboard`), and writes `install-manifest.json` so uninstall removes only files created by the installer.

### Configure the owner CLI client (`fabric init client`)

```powershell
$bin = "$env:LOCALAPPDATA\ComputeFabric\bin"
& "$bin\fabric.exe" init client
```

The wizard prompts for Controller HTTPS URL and CA certificate path, prints the CA's SHA-256 fingerprint for manual verification, reads the owner bearer token from **hidden stdin**, verifies live authentication via `GET /v1/devices`, writes the ACL-protected token file (`%LOCALAPPDATA%\ComputeFabric\cli\token`), and saves a non-secret `client.json` profile so `fabric` and `fabric-dashboard` work without re-exporting environment variables.

### Enroll and start the Worker (`fabric init worker`)

```powershell
& "$bin\fabric.exe" init worker --bin-dir "$bin"
```

The wizard checks prerequisites (CPU/RAM, installed executables, optional Docker daemon, optional NVIDIA NVML), lets you choose **Personal PC (`personal`, default `idle-only`, 5m threshold)** or **Dedicated Server (`server`, `always-on`)**, pipes the 43-char enrollment token via hidden stdin to `worker enroll`, persists non-secret `worker-config.json`, starts `worker.exe` and `fabric-tray.exe`, and waits until `status.json` reports live connectivity.

To opt in to starting `fabric-tray.exe` automatically when you sign in to Windows (current-user `HKCU\...\Run`, no elevation), pass `-EnableAutostart` to `install-windows.ps1`.

### Clean uninstall (Windows)

```powershell
& "$env:LOCALAPPDATA\ComputeFabric\bin\uninstall-windows.ps1"
```

This runs `worker stop`, stops only processes launched from the install directory, removes only recorded shortcuts/Run entries/files (preserving unrelated files), and keeps `%LOCALAPPDATA%\ComputeFabric\{worker,cli,demo}` intact unless you explicitly pass `-PurgeData` and type `DELETE`.

## 4. First remote job and Owner Web Dashboard (`< 10 min`)

```powershell
& "$bin\fabric.exe" devices
& "$bin\fabric.exe" run sum 1 100
& "$bin\fabric.exe" job J1   # replace J1 with the printed job ID; expects SUCCEEDED / 5050
```

Exercise cooperative checkpoint and resume with a 10,000-record batch:

```powershell
& "$bin\fabric.exe" run batch 10000
& "$bin\fabric.exe" pause J2 --checkpoint   # run while RUNNING
& "$bin\fabric.exe" job J2                  # verify PAUSED + checkpoint progress
& "$bin\fabric.exe" resume J2
& "$bin\fabric.exe" job J2                  # verify SUCCEEDED
```

Open the loopback-only Owner Web Dashboard (zero tokens ever enter the browser):

```powershell
& "$bin\fabric.exe" dashboard
& "$bin\fabric-dashboard.exe" --listen 127.0.0.1:18080 --worker-state "$env:LOCALAPPDATA\ComputeFabric\worker" --open
```

The console prints a one-time launch URL (`http://127.0.0.1:18080/#launch=<token>`) and `--open` exchanges it for an `HttpOnly; SameSite=Strict` session cookie. Local owner controls work **100% offline** even if the Controller is stopped — via the system tray (`fabric-tray.exe`) or `worker status|pause|resume|policy|stop` (see [ADR-012](adr/0012-desktop-tray-and-local-owner-control.md)).

## 5. Optional next steps

- **Python & TypeScript SDKs:** integrate directly over `OpenAPI v1.8.0` using Step 16's `client.json` profile with zero mandatory runtime dependencies via `sdk/python/` (`Client.from_profile()`, plus Go-compatible `compute_fabric.checkpoint`) and `sdk/typescript/` (`FabricClient.fromProfile()`) — see [interfaces.md](interfaces.md#programmatic-sdks-python-typescript-and-go) and [ADR-014](adr/0014-python-and-typescript-sdks.md).
- **Coding-agent MCP integration:** configure `fabric-mcp` using [agent-client.md](agent-client.md) (12 bounded tools; human approvals stay outside MCP).
- **Private Docker services (`service-demo`) & `go-test` containers:** follow Sections 7–8 of [worker-local.md](worker-local.md).
- **External beta testing:** copy [beta-feedback.md](templates/beta-feedback.md) to collect structured setup timing, repeat-usage, and trust feedback.
- **Measured Phase 5 baseline:** see [phase5-baseline.md](benchmarks/phase5-baseline.md) and [phase5-baseline.json](benchmarks/phase5-baseline.json).

## 6. Platform compatibility & macOS prototype matrix

| Platform / Target | Components | Build & Runtime Status | Notes |
| --- | --- | --- | --- |
| **Windows AMD64** | `fabric`, `worker`, `fabric-mcp`, `fabric-dashboard`, `fabric-tray`, `fabric-bench`, `sum`, `batch`, `inventory`, `gpu_demo`, Linux `watchdog` | **Verified (CPU, tray offline stop, Dashboard, installer)** | Pure-Go `CGO_ENABLED=0` binaries (`fabric-tray.exe` with `-H=windowsgui`). Physical NVIDIA RTX CUDA/`gpu_demo` ([Step 5](plans/controller-step-5.md)) and Docker WSL2 concurrent `go-test` + service ([Step 13](plans/controller-step-13.md)) remain open hardware trials. |
| **Linux ARM64 & AMD64** | `controller`, `worker`, `fabric`, `fabric-mcp`, `fabric-dashboard`, `fabric-bench`, `sum`, `batch`, `inventory`, `watchdog`, `service_demo` | **Verified (ARM64 Oracle native runner + `DOCKER_LINUX` `go-test` + `service-demo`); Cross-compiled (AMD64)** | Non-root process-group + optional delegated cgroup v2 supervisor (`runner_linux.go`, [ADR-013](adr/0013-linux-worker-job-runner-and-overflow.md)), `/proc/meminfo` telemetry, optional `FABRIC_ALLOCATABLE_CPU` / `FABRIC_ALLOCATABLE_MEMORY_MIB` caps, headless `FABRIC_IDLE_ONLY=false` server mode (fail-closed if `true`). |
| **macOS ARM64 & AMD64 (Client)** | `fabric`, `fabric-mcp`, `fabric-dashboard` | **Cross-compiled (`CGO_ENABLED=0`); hardware smoke test OPEN** | Zero Windows-only dependencies; stores state under `~/Library/Application Support/ComputeFabric/` via `os.UserConfigDir()`. Not yet executed on physical macOS hardware. |
| **macOS (Worker)** | Omitted from release bundle | **Prototype / Blocked for job execution** | Requires a `launchd`/process-group supervisor replacing Windows Job Objects, an `IOHIDSystem` `HIDIdleTime` activity probe, and container runtime (Colima/Docker/Apple Virtualization) validation. |

See [roadmap.md](roadmap.md) and [controller-step-16.md](plans/controller-step-16.md) for the full 3-tier Beta Release Gate Checklist.
