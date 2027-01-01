# Compute Fabric

**Run your own workloads and bounded coding-agent tests on your idle home PC, and get it back the moment you sit down.**

![A checkpoint-aware job runs on an idle PC, checkpoints and stops when you touch the mouse, and resumes automatically after you step away](docs/assets/owner-priority-demo.gif)

Compute Fabric connects the `fabric` CLI (plus Claude Code or Codex via `fabric-mcp`) on your laptop to a non-elevated Worker on your home Windows PC and Linux servers over outbound-only mTLS. **You** can run your own commands (`fabric run -- python train.py`) with automatic workspace syncing, output artifacts, and cooperative checkpointing—while **coding agents remain strictly restricted to owner-approved profiles** (`go-test` in `--network=none` containers). The instant you move the mouse, the Worker blocks new work locally in `< 200 ms`, checkpoints or stops active work, and returns 100% of your machine—even if the Controller is offline.

---

## One-Command Quickstart

Visitors no longer need to manually install PostgreSQL, mint OpenSSL CA files, hash `callers.json`, or juggle bearer and enrollment tokens. Pick either Docker Compose or native single-command local mode:

### Option A: Docker Compose (PostgreSQL 17 + Controller + Python-ready Linux Worker)

```sh
git clone https://github.com/CinarAksoy/Compute-Fabric.git
cd Compute-Fabric
docker compose up -d

# Run your own command immediately (auto-discovers ./.fabric-local credentials & syncs your project files)
go build -o fabric ./cmd/fabric   # or fabric.exe on Windows / prebuilt release binary
./fabric devices
./fabric run -- python -c "import platform; print('Running on', platform.node())"
```

### Option B: Single Native Local Mode (`fabric up`)

Starts a managed local PostgreSQL 17 instance (using local `pg_ctl` or Docker automatically), generates Ed25519 mTLS certificates and owner credentials, launches the Controller + native host Worker, and configures your CLI profile in one command:

```powershell
# Build (or extract from GitHub Releases) and bring up the entire local stack
go build -o fabric.exe ./cmd/fabric
.\fabric.exe up

# Run any command in your current project directory
.\fabric.exe run -- python train.py --epochs 5

# Tear down the local stack anytime
.\fabric.exe down
```

Multi-machine setup (`fabric init client` on your laptop + `fabric init worker` on a separate home Windows PC or Oracle Cloud server), checksum verification, and clean uninstall steps live in [docs/quickstart.md](docs/quickstart.md).

---

## Run Your Own Command vs. Bounded Coding Agents

### 1. Owner commands (`fabric run -- ...`, requires non-delegated `jobs:exec`)

When **you** submit work as the owner, `fabric run` snapshots your working directory (excluding `.git`, `.env*`, keys, `.venv`, and `node_modules` before reading bytes), stages it on an eligible Worker, executes your direct `argv` command (never `sh -c` shell interpolation), streams output, and collects any files written to `$FABRIC_OUTPUT_DIR`:

```powershell
# Sync current directory, run your Python script, and download output artifacts to ./results
fabric run --download-out ./results -- python train.py --lr 1e-3

# Opt into cooperative checkpointing (--checkpoint / --migratable):
# Touching the mouse (or `fabric pause <job-id> --checkpoint`) signals $FABRIC_CHECKPOINT_REQUEST_FILE;
# UserCheckpoint saves state to $FABRIC_CHECKPOINT_STATE_DIR (exit 75), pauses cleanly as C1, and auto-resumes when idle again!
# (The Docker Compose worker ships with both `compute_fabric` and `numpy` preinstalled.)
fabric run --dir examples --download-out ./results --checkpoint --migratable -- python train_checkpointed.py
```

Need your machine back right now with the network unplugged? Right-click the Windows tray icon and click **Emergency Stop Now**, or run `worker stop` locally.

### 2. Delegated coding agents (`fabric-mcp`, strictly restricted to approved profiles)

Delegated agent tokens (`"type": "delegated"`) **cannot** hold `jobs:exec`, cannot submit `exec` jobs (`403 FORBIDDEN`), and cannot request human approvals for arbitrary commands. Agents connected through `fabric-mcp` remain strictly confined to 12 bounded tools and owner-approved, digest-pinned execution profiles (such as offline `--network=none --read-only` `go-test` containers)—see [docs/agent-client.md](docs/agent-client.md).

---

## How it compares to `jobd`

| Capability | [jobd](https://github.com/musharna/jobd) | Compute Fabric |
| --- | --- | --- |
| **Primary topology** | Multi-machine LAN / Tailscale queue (`FastAPI` + `SQLite`) | Single-command local (`fabric up` / `docker compose up`) or laptop -> home Windows PC & Linux servers (`Go` + `PostgreSQL 17`) |
| **Running your own commands** | Arbitrary commands for any token holder | `fabric run -- python train.py` **strictly limited to owner (`jobs:exec`)** with automatic workspace snapshot & output artifact sync |
| **Coding-agent safety (MCP)** | Built-in MCP server (`JOBD_API_TOKEN`, arbitrary commands) | Bounded 12-tool `fabric-mcp`; **agents restricted to approved digest-pinned profiles** (`--network=none` containers) + human approvals |
| **When you sit down at the PC** | Priority job preemption (`SIGTERM` grace window) | Local Win32 input detection (`< 200 ms`), Windows tray, and **100% offline** pause & emergency stop |
| **Checkpoint & resume** | Writes to `JOBD_CHECKPOINT_DIR`; manually resubmit to resume | Verified SHA-256 segments (`UserCheckpoint`), **auto-resume on idle**, plus cross-OS/arch checkpoint migration |
| **Network & auth model** | Shared bearer token over LAN / Tailscale | Outbound-only Worker mTLS (Ed25519 certs, no open home ports) + scoped/revokable callers |

---

## Honest limits

- **Workspace snapshot & artifact size limits:** Default limits are **256 MiB per file**, **1 GiB per workspace snapshot** (up to 2,000 files), and **256 MiB per output artifact** (default Controller storage quotas: 2 GiB per subject / 4 GiB global, configurable via `FABRIC_STORAGE_BUDGET_BYTES` and `FABRIC_SUBJECT_QUOTA_BYTES`). Multi-gigabyte datasets or model weights should live on the Worker or be fetched inside the job rather than uploaded in a workspace snapshot.
- **CPU & container workloads only at launch (no GPU support claimed):** All launch workflows—owner `exec` commands, CPU `batch` checkpoint/migration, `DOCKER_LINUX` `go-test` containers, and private Docker services—are verified on **CPU** across Windows AMD64 and Linux ARM64/AMD64. NVIDIA GPU scheduling is **not** included in launch claims until verified end-to-end on physical NVIDIA hardware.
- **Single-owner trust model, not hostile multi-tenancy:** Owner `exec` commands run directly under the non-elevated Worker user inside Windows Job Objects or Linux process groups / cgroup v2 with a credential-scrubbed environment—not Firecracker microVMs or gVisor. Delegated coding agents cannot invoke `exec` and stay locked to `--network=none --read-only` container profiles.
- **Current platform gaps:**
  - **No macOS Worker yet:** macOS archives ship the client tools (`fabric`, `fabric-mcp`, `fabric-dashboard`, cross-compiled; physical Mac smoke test still open). Worker execution runs on **Windows AMD64** and **Linux AMD64/ARM64** only.
  - **Desktop mouse/keyboard idle detection is Windows-only today:** Linux Workers run in server mode (`FABRIC_IDLE_ONLY=false`) and fail closed if `idle-only` is enabled.

---

## Documentation & Community

- **Guides & Architecture:** [Quickstart](docs/quickstart.md) · [Coding-Agent & MCP Guide](docs/agent-client.md) · [Owner Dashboard & Tray](docs/dashboard-and-tray.md) · [System Architecture](docs/architecture.md) · [Security & Privacy Model](docs/security-and-privacy.md)
- **Reference & Evidence:** [Configuration & CLI Reference](docs/configuration.md) · [Python & TypeScript SDKs](docs/interfaces.md) · [Benchmarks](docs/benchmarks/phase5-baseline.md) · [Delivery Roadmap & Verification History](docs/roadmap.md)
- **Project:** [Contributing](CONTRIBUTING.md) · [Security Policy](SECURITY.md) · [Apache-2.0 License](LICENSE)
