# Compute Fabric

**Owner-first self-hosted compute orchestration across your personal computers and cloud servers.**

Submit batch jobs, isolated Linux container test runs, coding-agent workloads, and private services from a laptop or remote agent to your idle home desktop or self-hosted VPS—while guaranteeing that **the local PC owner always has priority**, even when the Controller is offline.

![Go 1.27.5+](https://img.shields.io/badge/Go-1.27.5%2B-00ADD8?logo=go&logoColor=white)
![React 19 + TypeScript](https://img.shields.io/badge/Dashboard-React%2019%20%2B%20TypeScript-61DAFB?logo=react&logoColor=black)
![PostgreSQL 17](https://img.shields.io/badge/Store-PostgreSQL%2017%20(Schema%20v9)-4169E1?logo=postgresql&logoColor=white)
![OpenAPI v1.9.0](https://img.shields.io/badge/HTTP%20API-OpenAPI%20v1.9.0-6BA539)
![gRPC mTLS](https://img.shields.io/badge/Worker%20RPC-gRPC%20mTLS%20(19%20RPCs)-244C5A)
![Status](https://img.shields.io/badge/Status-Phase%206%20Complete%20(Steps%201--19)-success)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

> [!NOTE]
> **Project Status (Phases 1–6 Complete · Steps 1–19):** All 19 planned software steps are implemented and verified across PostgreSQL schema `9`, `OpenAPI v1.9.0`, and the 19-RPC mTLS `WorkerService`, including a live Oracle Cloud ARM64 Controller (`:step19`) with native Linux & Windows Workers, zero-dependency Python & TypeScript SDKs, live cross-OS/cross-architecture (`Windows AMD64 -> Oracle Linux ARM64`) durable checkpoint migration, and deterministic zero-side-effect replay/evaluation (`POST /v1/replays`, `fabric eval`). Tier 2 hardware/interactive trials (physical NVIDIA RTX GPU Step 5, WSL2 concurrent Step 13, interactive browser/taskbar walkthroughs, physical macOS hardware) and the Tier 3 20-tester external beta remain visibly tracked in [roadmap.md](docs/roadmap.md) and [phase-6.md](docs/phase-6.md). The working name is still under consideration; this repository is licensed under Apache-2.0.

---

## Why Compute Fabric?

Most developers already own powerful desktops or workstations that sit idle for hours every day, alongside lightweight laptops or small cloud VPS instances. Compute Fabric turns that hardware into a private, fault-tolerant compute pool without sacrificing desktop responsiveness, privacy, or security:

- **Owner Priority First (Even Offline):** Windows Workers monitor elapsed input (`GetLastInputInfo`), quiet hours, and optional foreground `.exe` exclusions locally—blocking new admission in `< 200 ms`, terminating or checkpointing active work when you sit back down, and supporting 100% offline pause/resume and emergency stop via the pure-Go Windows system tray or CLI.
- **Cooperative Checkpoint & Resume:** Interruptible workloads (`batch`) save verified, content-addressed progress segments within a bounded grace period and automatically resume under a fresh fenced attempt when your machine goes idle again—verified with **0 missing, 0 duplicate, 0 corrupt** records across 10,000-record runs.
- **Zero-Trust Outbound mTLS & Hardened Sandboxes:** Workers initiate outbound-only TLS 1.3 / mTLS Ed25519 connections (no open home-router ports). Isolated `go-test` runs execute inside `--network=none --read-only` digest-pinned Linux containers supervised by an independent static Linux PID-1 lease watchdog.
- **Safe Coding-Agent Compute over MCP:** A local stdio MCP server (`fabric-mcp`, 12 strictly bounded tools) lets Claude Code, Codex, and custom agents discover targets, route work automatically (`local` vs `fabric`), upload secret-filtered immutable snapshots, run isolated Linux tests, persist `AS<n>` sessions, and request **out-of-band human approvals**—with zero shell access or credential leakage.
- **Private Long-Running Services:** Host owner-approved Docker services (`service-demo`, helper APIs) on `ALWAYS_ON` / `ON_DEMAND` Workers with HTTP health probes, exponential restart backoff, crash-loop circuit breaking, strict `127.0.0.1` loopback binding, and dedicated CPU/RAM reservation subtracted from preemptible job capacity.
- **Loopback Owner Web Dashboard & Native Desktop Tray:** Inspect and control your entire fabric through a single-binary embedded React SPA (`fabric-dashboard`, authenticated via one-time `#launch=<token>` + `HttpOnly; SameSite=Strict` cookie + CSRF) and a zero-CGO native Windows tray (`fabric-tray`).

---

## Architecture Overview

```mermaid
flowchart TB
  subgraph Clients["Owner & Coding-Agent Clients"]
    CLI["fabric CLI\n(init · jobs · approvals · services · monitor)"]
    Dash["fabric-dashboard\n(Loopback BFF + Embedded React SPA)"]
    MCP["fabric-mcp (stdio · 12 Bounded Tools)\nClaude Code · Codex · Custom Agents"]
  end

  subgraph Controller["Controller · cmd/controller (Linux ARM64/AMD64 or Windows)"]
    API["TLS 1.3 HTTPS API (v1.9.0)\nHot-reloaded callers.json · Replays · Audit"]
    RPC["mTLS gRPC WorkerService (19 RPCs)\nPer-RPC Ed25519 Cert & Checkpoint Sync"]
    PG[("PostgreSQL 17\nSchema v9 · 21 Tables\nFenced Leases · Checkpoints · Replays")]
    Blob[("Artifact Volume\nOpaque Content-Addressed Blobs")]
    API --> PG
    RPC --> PG
    API --> Blob
    RPC --> Blob
  end

  subgraph Worker["Worker Host · cmd/worker (Non-Elevated · Outbound mTLS Only)"]
    Daemon["Worker Daemon\nIdleGate · Monotonic Lease Watchdog · Local Policy"]
    Host["Host Runner (Windows Job Objects)\nsum · batch · inventory · gpu_demo"]
    Docker["Container Runner (Docker WSL2/Linux)\nOffline go-test + PID-1 Watchdog"]
    Svc["ServiceSupervisor\nPrivate Services (127.0.0.1 · ICC-disabled)"]
    Tray["fabric-tray (Pure-Go Win32 · Zero Sockets)\nstatus.json · pause · stop · policy.json"]
    Daemon --> Host
    Daemon --> Docker
    Daemon --> Svc
    Tray <-->|Owner-ACL Local Files| Daemon
  end

  CLI -->|HTTPS Bearer| API
  Dash -->|HTTPS Server-Side Token| API
  MCP -->|HTTPS Delegated Token| API
  Daemon -->|Outbound mTLS gRPC| RPC
```

> Deep dive: [System Architecture](docs/architecture.md) · [Security & Privacy Model](docs/security-and-privacy.md) · [Wire Contract (v1)](docs/contracts/controller-v1.md)

---

## Measured Phase 5 Baseline

Recorded reproducibly via `cmd/fabric-bench` on `windows/amd64` (`0.5.0-beta.1`, commit `dc579a8`, `go1.27.5`). Full JSON & Markdown records live in [docs/benchmarks/phase5-baseline.md](docs/benchmarks/phase5-baseline.md).

| Benchmark | Measured Result | Acceptance Target |
| --- | --- | --- |
| Clean-directory Worker enrollment (`fabric init worker`) | **`4.91 s`** | `< 5 min` |
| End-to-end first remote job (`sum 1 100 -> 5050`) | **`6.53 s`** | `< 10 min` |
| Local owner pause -> `status.json` `PAUSED_LOCAL` | **`174.26 ms`** | `< 2 s` |
| Sequential CPU `sum` latency (`N=10`) | p50 **`2.07 s`**, runtime p50 **`47 ms`** | Baseline |
| `10,000`-record `batch` checkpoint & resume (`@5000` barrier) | Pause **`26.36 ms`**, resume **`567.88 ms`**, **`0`** missing / **`0`** dup / **`0`** corrupt | `0` missing / `0` dup |
| Idle background footprint (`60 s` window) | `worker`: **`21.49 MiB`** RSS (`0.010%` host CPU) · `fabric-tray`: **`56.59 MiB`** RSS (`0.002%` host CPU) | Low background overhead |

---

## Quick Start

### Option A: Guided Phase 5 Beta Onboarding (`< 10 min`, No Admin Rights)

Follow [docs/quickstart.md](docs/quickstart.md) for checksum verification (`SHA256SUMS.txt`) and full walkthroughs. On Windows (PowerShell, non-elevated):

```powershell
# 1. Build (or download from GitHub Releases) and extract the Windows bundle, then install into %LOCALAPPDATA%\ComputeFabric\bin
.\deploy\release\build-release.ps1
Expand-Archive -Path .\dist\release\compute-fabric-0.5.0-beta.1-windows-amd64.zip -DestinationPath .\compute-fabric-bundle -Force
.\compute-fabric-bundle\install-windows.ps1 -AddToPath -CreateShortcuts

# 2. Configure the owner CLI client (reads token via hidden stdin; verifies CA fingerprint & live auth)
fabric init client

# 3. Enroll and launch the local Worker + Windows System Tray (defaults to idle-only 5m)
fabric init worker

# 4. Discover devices and run your first remote jobs
fabric devices
fabric run sum 1 100        # returns job ID (e.g. J1)
fabric job J1               # SUCCEEDED -> 5050

# 5. Exercise cooperative checkpoint and resume on a 10,000-record batch
fabric run batch 10000      # returns e.g. J2
fabric pause J2 --checkpoint
fabric resume J2
fabric job J2               # SUCCEEDED (verified digest, 0 missing / 0 duplicate)

# 6. Open the loopback-only Owner Web Dashboard (zero tokens ever enter the browser)
fabric-dashboard --listen 127.0.0.1:18080 --worker-state "$env:LOCALAPPDATA\ComputeFabric\worker" --open
```

### Option B: Build & Run From Source

Requires **Go 1.27.5+** (and **PostgreSQL 17** for running a local Controller or integration tests):

```powershell
# Build and test the entire Go module
go build ./...
go test ./...
go vet ./...

# Inspect CLI and Worker help
go run ./cmd/fabric help
go run ./cmd/worker help
go run ./cmd/sum 1 100
```

- **Run a local PostgreSQL 17 Controller:** [docs/controller-local.md](docs/controller-local.md)
- **Deploy the Controller on Oracle Cloud ARM64 (Docker Compose):** [docs/controller-oracle.md](docs/controller-oracle.md)
- **Configure Worker workloads (GPU, `go-test`, private services, tray):** [docs/worker-local.md](docs/worker-local.md)

---

## Core Capabilities & Surfaces

### 1. Owner Web Dashboard & Native Windows Tray
- **Owner Web Dashboard (`cmd/fabric-dashboard`):** Single static Go binary embedding the React 19 + TypeScript SPA (`apps/dashboard/`). Covers **Overview**, **Devices**, **Jobs** (checkpoint progress, escaped `test-report.json` / `diagnostic.txt` viewer, Pause/Resume/Cancel), **Agents & Approvals** (one-click Approve/Deny/Revoke, Sessions, Audit Log), **Private Services**, and **Monitoring & Analytics** (`compute_ms` + explicitly labeled Energy Estimates).
- **Pure-Go Windows Tray (`cmd/fabric-tray`):** Zero CGO, zero network listeners, live Green/Blue/Amber/Red/Gray status icons, one-click **Pause/Resume Work**, **Emergency Stop Now**, **Owner Policy** presets (idle threshold, quiet hours, app exclusions), and **Quit Tray** (leaving the Worker running).
- **Offline Local Controls:** `worker status|pause|resume|policy|stop` operate directly on owner-ACL files in `FABRIC_WORKER_STATE` even when the Controller is down.

> Guide: [Owner Web Dashboard & Desktop Tray Guide](docs/dashboard-and-tray.md)

### 2. Coding-Agent MCP Server (`cmd/fabric-mcp`)
Exposes **12 strictly bounded stdio tools** for Claude Code, Codex CLI, and custom MCP hosts:

| Category | MCP Tools |
| --- | --- |
| **Discovery & Routing** | `fabric_discover_profiles` (read-only route recommendation: `local` / `fabric` / `wait` / `blocked`), `fabric_discover_services` (read-only allowlisted private services) |
| **Workspaces & Execution** | `fabric_prepare_snapshot` (secret-filtered, resumable), `fabric_submit_tests` (isolated offline `go-test`), `fabric_submit_job` (policy-gated `batch` / `gpu_demo`), `fabric_cancel_job` |
| **Inspection & Artifacts** | `fabric_get_job`, `fabric_get_test_report` (structured failures), `fabric_read_artifact_slice` (capped `<= 16 KiB`, tagged `untrusted_data: true`) |
| **Approvals & Sessions** | `fabric_request_approval`, `fabric_get_approval` (decisions remain strictly human-only outside MCP), `fabric_session` (durable `AS<n>` recovery & caller-reported usage) |

> Guides: [Agent Client & MCP Guide](docs/agent-client.md) · [Claude Code Template](docs/templates/CLAUDE.fabric.md) · [Codex Template](docs/templates/AGENTS.fabric.md)

### 3. Security & Zero-Content-Capture Privacy
- **18 granular caller scopes** in hot-reloaded `callers.json`; 6 owner-only scopes (`jobs:admin`, `approvals:decide`, `audit:read`, `sessions:admin`, `monitoring:read`, `services:manage`) are strictly forbidden on delegated agent identities.
- **Zero content capture (statically audited):** Activity detection uses only Win32 `GetLastInputInfo` elapsed time and optional lowercased foreground `.exe` basenames—never keystrokes, window titles, clipboard data, or screenshots, and local app names/paths never leave the Worker host.
- **Defense-in-depth isolation:** Pre-read secret exclusions (`.git`, `.env*`, `*.key`), `--network=none --read-only` digest-pinned containers, independent PID-1 lease watchdog, dedicated ICC-disabled service bridges bound strictly to `127.0.0.1`, and loopback BFF one-time launch tokens with strict CSP/CSRF/Host checks.

> Deep dive: [Security Architecture, Trust Boundaries & Privacy Model](docs/security-and-privacy.md)

---

## Repository Structure

One root `go.mod` builds all 13 Go executables alongside the embedded React dashboard SPA.

| Path | Description |
| --- | --- |
| `cmd/controller` | Control plane server (HTTPS v1.8.0 + mTLS gRPC + PG17 store + admin subcommands) |
| `cmd/worker` | Compute daemon & offline owner-control CLI (`enroll`, `start`, `stop`, `status`, `pause`, `resume`, `policy`) |
| `cmd/fabric` | Owner CLI (`init`, `devices`, `jobs`, `run`, `pause`, `resume`, `cancel`, `approvals`, `sessions`, `services`, `monitor`, `audit`) |
| `cmd/fabric-dashboard` | Loopback-only Owner Web Dashboard BFF embedding `internal/dashboard/dist/` |
| `cmd/fabric-tray` | Pure-Go zero-CGO native Windows system tray (`-H=windowsgui`) |
| `cmd/fabric-mcp` | Local stdio MCP server for coding agents (12 bounded tools) |
| `cmd/fabric-bench` | Reproducible Phase 5 benchmark harness (JSON + Markdown reports) |
| `cmd/watchdog` | Static Linux ELF PID-1 in-container lease & runtime watchdog |
| `cmd/{sum,gpu_demo,batch,inventory,service_demo}` | Trusted allowlisted CPU, NVIDIA CUDA PTX, cooperative checkpoint, snapshot inventory, and private HTTP service workloads |
| `internal/` | 18 private Go packages (`artifact`, `buildinfo`, `checkpoint`, `client`, `dashboard`, `demo`, `execution`, `gotest`, `identity`, `localcontrol`, `localstate`, `policy`, `scheduler`, `store`, `telemetry`, `transport`, `worker`, `workspace`) |
| `apps/dashboard/` & `apps/tray/` | React 19 + TypeScript + Vite Owner Web Dashboard SPA and platform-neutral tray presenter/icons |
| `sdk/python/` & `sdk/typescript/` | Zero-runtime-dependency Python 3.10+ SDK (with Go-compatible `compute_fabric.checkpoint`) and strict ESM TypeScript SDK (Node 24) over `OpenAPI v1.8.0` ([ADR-014](docs/adr/0014-python-and-typescript-sdks.md)) |
| `integrations/mcp/` | MCP server implementation, strict tool schemas, automatic compute selection, and durable operation journal |
| `api/v1/openapi.yaml` & `proto/` | Versioned HTTP OpenAPI 3.1 contract (`v1.8.0`) and gRPC `WorkerService` protobuf definitions |
| `deploy/` | Reproducible release builders (`deploy/release/`), non-elevated Windows/Linux installers (`deploy/installer/`), and Oracle ARM64 Docker Compose stack (`deploy/oracle-step4/`) |
| `tests/` | Contract validator (`validate_step1.py`), PostgreSQL integration tests, Windows/Oracle E2E tests, fault injection, and release checksum checks |
| `docs/` | Architecture, guides, references, 12 ADRs, wire contracts, benchmarks, templates, and Step 1–16 verification records |

---

## Platform Compatibility

| Platform | Client / MCP / Dashboard | Worker & Runtime | Status |
| --- | --- | --- | --- |
| **Windows AMD64** | Supported (verified) | **Verified:** CPU jobs, Windows Job Objects, cooperative checkpoints, `go-test` Docker WSL2, pure-Go tray, offline stop, installer | Physical NVIDIA RTX CUDA/`gpu_demo` ([Step 5](docs/plans/controller-step-5.md)) and concurrent WSL2 `go-test` + service ([Step 13](docs/plans/controller-step-13.md)) remain open hardware trials. |
| **Linux ARM64 & AMD64** | Cross-compiled; Controller & MCP verified on ARM64 | **Verified (Step 17):** Controller (Oracle ARM64), native Linux job runner (`sum`, `batch`, `inventory`, `pgid_only` / optional `cgroup_v2`), `DOCKER_LINUX` `go-test`, private Docker `service-demo`, and Windows ↔ Linux overflow | Non-root execution with `FABRIC_IDLE_ONLY=false` on headless servers (fail-closed if `true`), `/proc/meminfo` telemetry, and optional `FABRIC_ALLOCATABLE_*` caps ([ADR-013](docs/adr/0013-linux-worker-job-runner-and-overflow.md)). |
| **macOS ARM64 & AMD64** | Cross-compiled (`CGO_ENABLED=0`); physical Mac smoke test open | **Prototype / Blocked** (omitted from release bundle) | Client uses `~/Library/Application Support/ComputeFabric/`. Worker requires a `launchd` supervisor and `IOHIDSystem` idle probe. |

---

## Documentation Hub

| Topic | Document |
| --- | --- |
| **Get Started** | [Quickstart (Phase 5 Beta)](docs/quickstart.md) — checksum verification, installer, `fabric init`, first jobs, and Dashboard |
| **Architecture** | [System Architecture](docs/architecture.md) — topology, 18 internal packages, PostgreSQL v8 schema, state machines, and scheduling |
| **Security & Privacy** | [Security Architecture & Privacy Model](docs/security-and-privacy.md) — trust boundaries, mTLS, scopes, sandboxing, BFF auth, zero-content capture |
| **Dashboard & Tray** | [Owner Web Dashboard & Desktop Tray Guide](docs/dashboard-and-tray.md) — all 6 SPA screens, launch tokens, tray icons/menus, `policy.json` |
| **Configuration Reference** | [Configuration, Binaries & Scopes Reference](docs/configuration.md) — all 13 binaries, every `FABRIC_*` env var, `callers.json`, 18 scopes, CLI exit codes |
| **Controller Setup** | [Local Controller Guide (PG17)](docs/controller-local.md) · [Oracle ARM64 Docker Compose Guide](docs/controller-oracle.md) |
| **Worker & CLI Setup** | [Worker & CLI Operations Guide](docs/worker-local.md) — enrollment, idle-only/GPU, `go-test` containers, private services, offline controls |
| **CLI, HTTP & MCP** | [Client Interfaces](docs/interfaces.md) · [Agent Client & MCP Guide](docs/agent-client.md) · [OpenAPI v1.8.0](api/v1/openapi.yaml) · [Worker Protobuf](proto/fabric/worker/v1/worker.proto) · [Controller v1 Contract](docs/contracts/controller-v1.md) |
| **Development & Releases** | [Development, Testing & Release Guide](docs/development.md) · [Contributor Guidelines](CLAUDE.md) |
| **Benchmarks & Beta** | [Phase 5 Benchmark Baseline](docs/benchmarks/phase5-baseline.md) · [Delivery & Beta Gates](docs/roadmap.md) · [External Beta Feedback Template](docs/templates/beta-feedback.md) |
| **Design & ADRs** | [Product Design](docs/product.md) · [ADR-001](docs/adr/0001-controller-and-worker-boundaries.md)–[ADR-014](docs/adr/0014-python-and-typescript-sdks.md) · [Original Turkish Design v1.0 (PDF)](Compute_Fabric_Urun_ve_Teknik_Tasarim_v1.0.pdf) |

---

## License

Licensed under the [Apache License, Version 2.0](LICENSE).

---

*The English documentation organizes and extends the [original Turkish product and technical design, v1.0](Compute_Fabric_Urun_ve_Teknik_Tasarim_v1.0.pdf) (12 December 2026) by Çınar Aksoy.*
