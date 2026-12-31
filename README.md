# Compute Fabric

**Let your coding agents use your gaming PC, and get it back the moment you sit down.**

![A batch job runs on an idle gaming PC, checkpoints and stops when you touch the mouse, and resumes automatically after you step away](docs/assets/owner-priority-demo.gif)

Compute Fabric connects Claude Code, Codex, or the `fabric` CLI on your laptop to a non-elevated Worker on your home Windows PC (and Linux servers) over outbound-only mTLS. When your PC is idle, queued jobs run; the instant you move the mouse, the Worker blocks new work locally in `< 200 ms`, checkpoints and stops active work, and gives you back 100% of your machine—even if the Controller is offline.

---

## Install

Requires **Go 1.27.5+** to build from source (or grab a prebuilt archive from [GitHub Releases](https://github.com/CinarAksoy/Compute-Fabric/releases)) and a reachable Controller ([local PostgreSQL 17 guide](docs/controller-local.md) · [Oracle Cloud ARM64 Docker Compose guide](docs/controller-oracle.md)). No administrator rights are required on the Worker PC.

```powershell
# 1. Build (or download) the Windows bundle and install into %LOCALAPPDATA%\ComputeFabric\bin
git clone https://github.com/CinarAksoy/Compute-Fabric.git
cd Compute-Fabric
.\deploy\release\build-release.ps1
Expand-Archive -Path .\dist\release\compute-fabric-0.5.0-beta.1-windows-amd64.zip -DestinationPath .\compute-fabric-bundle -Force
.\compute-fabric-bundle\install-windows.ps1 -AddToPath -CreateShortcuts

# 2. Connect your CLI / agent profile (reads bearer token from hidden stdin; verifies CA fingerprint)
fabric init client

# 3. Enroll your PC in idle-only mode (5m idle threshold) and launch the Worker + system tray
fabric init worker
```

Full checksum verification, Linux installer steps, and clean uninstall instructions live in [docs/quickstart.md](docs/quickstart.md).

---

## Example

Submit a 10,000-record checkpoint-aware job from your laptop (or let Claude Code / Codex submit work through `fabric-mcp` — see [docs/agent-client.md](docs/agent-client.md)). Touch the mouse on your PC—or pause locally—and watch it checkpoint cleanly and resume without losing or duplicating a single record:

```powershell
# On your laptop: dispatch a 10,000-record batch job to your idle PC
fabric run batch 10000
# -> J1 (RUNNING on W1)

# Sit down at your PC and move the mouse (or pause manually / from the Windows tray):
# Worker detects input via Win32 GetLastInputInfo, flushes verified checkpoint C1, and exits.
fabric job J1
# -> state: PAUSED (PAUSE_REASON_OWNER_ACTIVE), checkpoint: C1 (4800 / 10000 records)

# Walk away. Once your PC is continuously idle for 5 minutes, J1 automatically resumes from 4,800:
fabric job J1
# -> state: SUCCEEDED (10000 / 10000 records · 0 missing · 0 duplicate)
```

Need your machine back right now with the network unplugged? Right-click the Windows tray icon and click **Emergency Stop Now**, or run `worker stop` locally.

---

## How it compares to `jobd` and `gpushift`

| Capability | [gpushift](https://pypi.org/project/gpushift/) | [jobd](https://github.com/musharna/jobd) | Compute Fabric |
| --- | --- | --- | --- |
| **Primary topology** | Single shared GPU workstation (`pip install`) | Multi-machine LAN / Tailscale queue (`FastAPI` + `SQLite`) | Laptop / remote agents -> home Windows PC & Linux servers (`Go` + `PostgreSQL 17`) |
| **When you sit down at the PC** | Steps aside on local GPU contention | Priority job preemption (`SIGTERM` grace window) | Local Win32 input detection (`< 200 ms`), Windows tray, and **100% offline** pause & emergency stop |
| **Checkpoint & resume** | Hooks / script-level step-aside | Writes to `JOBD_CHECKPOINT_DIR`; manually resubmit to resume | Verified SHA-256 segments, **auto-resume on idle**, plus cross-OS/arch checkpoint migration |
| **Coding-agent safety (MCP)** | Local shell / hook wrapper | Built-in MCP server (`JOBD_API_TOKEN`, arbitrary commands) | Bounded 12-tool `fabric-mcp`, **allowlisted profiles only**, `--network=none` test containers, out-of-band human approvals |
| **Network & auth model** | Local machine | Shared bearer token over LAN / Tailscale | Outbound-only Worker mTLS (Ed25519 certs, no open home ports) + scoped/revokable callers |

- **Pick `gpushift`** if you and your coding agent live on the **same single workstation** and you want a zero-infra `pip install` GPU queue.
- **Pick `jobd`** if you want a lightweight, `pueue`-style **arbitrary command queue across trusted Tailscale Linux boxes** with minimal setup.
- **Pick Compute Fabric** if a remote or laptop coding agent is borrowing **a personal Windows gaming PC you actively use**, and you want instant mouse-touch yield, automatic checkpoint/resume, offline kill-switch authority, and strict guardrails so an agent cannot run arbitrary shell commands.

---

## Honest limits

- **Allowlisted workloads only (no arbitrary `bash -c`):** Callers and MCP agents can only invoke owner-approved command/container profiles (`go-test`, `batch`, `sum`, `inventory`, `gpu_demo`, `service-demo`, or SDK checkpoint workloads). Arbitrary shell execution is rejected by design.
- **Single-owner trust model, not hostile multi-tenancy:** Isolation relies on Windows Job Objects, Linux process groups / cgroup v2, and hardened `--network=none --read-only` Docker containers—not Firecracker microVMs or gVisor. Only run code and agents you control.
- **Requires PostgreSQL 17 for the Controller:** The control plane uses PostgreSQL 17 for transactional fencing and state recovery rather than an embedded SQLite file.
- **Current platform & hardware gaps:**
  - **No macOS Worker yet:** macOS archives ship the client tools (`fabric`, `fabric-mcp`, `fabric-dashboard`, cross-compiled; physical Mac smoke test still open). Worker execution runs on **Windows AMD64** and **Linux AMD64/ARM64** only.
  - **Desktop mouse/keyboard idle detection is Windows-only today:** Linux Workers run in headless server mode (`FABRIC_IDLE_ONLY=false`) and fail closed if `idle-only` is enabled.
  - **Hardware trials still open:** Physical NVIDIA RTX GPU preemption ([Step 5](docs/plans/controller-step-5.md)) and concurrent Windows Docker Desktop WSL2 `go-test` + private service execution ([Step 13](docs/plans/controller-step-13.md)) are implemented and unit-tested, with physical hardware benchmark runs tracked openly in [docs/roadmap.md](docs/roadmap.md).

---

## Documentation & Community

- **Guides & Architecture:** [Quickstart](docs/quickstart.md) · [Coding-Agent & MCP Guide](docs/agent-client.md) · [Owner Dashboard & Tray](docs/dashboard-and-tray.md) · [System Architecture](docs/architecture.md) · [Security & Privacy Model](docs/security-and-privacy.md)
- **Reference & Evidence:** [Configuration & CLI Reference](docs/configuration.md) · [Python & TypeScript SDKs](docs/interfaces.md) · [Benchmarks](docs/benchmarks/phase5-baseline.md) · [Delivery Roadmap & Verification History](docs/roadmap.md)
- **Project:** [Contributing](CONTRIBUTING.md) · [Security Policy](SECURITY.md) · [Apache-2.0 License](LICENSE)
