<div align="center">

<img src="docs/assets/hero.svg" alt="Compute Fabric — Owner-First Self-Hosted Compute Orchestration" width="100%" />

<br />
<br />

[![Go 1.27.5+](https://img.shields.io/badge/Go-1.27.5%2B-00ADD8?style=for-the-badge&logo=go&logoColor=white)](go.mod)
[![React 19 + TypeScript](https://img.shields.io/badge/Dashboard-React%2019%20%2B%20TS-0F172A?style=for-the-badge&logo=react&logoColor=61DAFB)](apps/dashboard/package.json)
[![PostgreSQL 17](https://img.shields.io/badge/PostgreSQL%2017-Schema%20v8-336791?style=for-the-badge&logo=postgresql&logoColor=white)](docs/architecture.md#3-authoritative-data-model-postgresql-schema-v8)
[![OpenAPI v1.8.0](https://img.shields.io/badge/OpenAPI-v1.8.0-10B981?style=for-the-badge&logo=openapiinitiative&logoColor=white)](api/v1/openapi.yaml)
[![gRPC mTLS](https://img.shields.io/badge/gRPC%20mTLS-15%20RPCs-244C5A?style=for-the-badge&logo=grpc&logoColor=white)](proto/fabric/worker/v1/worker.proto)
[![MCP Server](https://img.shields.io/badge/MCP-12%20Bounded%20Tools-6366F1?style=for-the-badge)](docs/agent-client.md)

<p align="center">
  <strong>Turn your idle home PCs and cloud servers into a private, fault-tolerant compute pool</strong><br />
  without sacrificing desktop responsiveness, local privacy, or zero-trust security.
</p>

<p align="center">
  <a href="#quick-start">Quick Start</a> &nbsp;·&nbsp;
  <a href="#architecture">Architecture</a> &nbsp;·&nbsp;
  <a href="#benchmarks">Benchmarks</a> &nbsp;·&nbsp;
  <a href="#control-surfaces">Dashboard, Tray &amp; MCP</a> &nbsp;·&nbsp;
  <a href="#security">Security</a> &nbsp;·&nbsp;
  <a href="#documentation">Documentation</a>
</p>

</div>

---

> [!NOTE]
> **Release Status — `v0.5.0-beta.1` (Phases 1–5 Software Milestones Complete):** Steps 1–16 are implemented and verified across PostgreSQL schema `8`, `OpenAPI v1.8.0`, and the 15-RPC mTLS `WorkerService`, including a live Oracle Cloud ARM64 Controller (`:step14`). Open Tier 2 hardware/interactive trials (physical NVIDIA RTX GPU Step 5, WSL2 concurrent Step 13, interactive browser/taskbar walkthroughs, physical macOS client check) and the Tier 3 20-tester external beta are tracked transparently in [roadmap.md](docs/roadmap.md) and [controller-step-16.md](docs/plans/controller-step-16.md). The working name and open-source license are still under consideration.

---

## ✨ What Compute Fabric Does

<table>
  <tr>
    <td width="50%" valign="top">
      <h3>🖥️ Owner Priority First — Even Offline</h3>
      Windows Workers monitor elapsed input (<code>GetLastInputInfo</code>), quiet hours, and optional foreground <code>.exe</code> exclusions locally. New admission blocks in <strong>&lt; 200 ms</strong> when you return, and pause/resume or emergency stop works <strong>100% offline</strong> via the native system tray or CLI even if the Controller is down.
    </td>
    <td width="50%" valign="top">
      <h3>🔄 Cooperative Checkpoint &amp; Resume</h3>
      Interruptible workloads (<code>batch</code>) save verified, content-addressed progress segments within a bounded grace period and automatically resume under a new fenced attempt when your PC goes idle again—verified with <strong>0 missing, 0 duplicate, 0 corrupt</strong> records across 10,000-record runs.
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <h3>🔒 Zero-Trust Outbound mTLS &amp; Sandboxes</h3>
      Workers open <strong>outbound TLS 1.3 / mTLS Ed25519</strong> connections only—no open home-router ports. Isolated Linux <code>go-test</code> runs execute inside <code>--network=none --read-only</code> digest-pinned containers supervised by an independent static Linux PID-1 lease watchdog.
    </td>
    <td width="50%" valign="top">
      <h3>🤖 Safe Coding-Agent Compute (MCP)</h3>
      A local stdio MCP server (<code>fabric-mcp</code>, <strong>12 strictly bounded tools</strong>) lets Claude Code, Codex, and custom agents route work automatically (<code>local</code> vs <code>fabric</code>), upload secret-filtered immutable snapshots, recover durable <code>AS&lt;n&gt;</code> sessions, and request <strong>out-of-band human approvals</strong>.
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <h3>📊 Loopback Web Dashboard &amp; Native Tray</h3>
      Manage everything from a single-binary embedded React 19 SPA (<code>fabric-dashboard</code>, secured by one-time <code>#launch=&lt;token&gt;</code> + <code>HttpOnly; SameSite=Strict</code> cookie + CSRF) paired with a pure-Go, zero-CGO Windows taskbar tray (<code>fabric-tray</code>) with zero network sockets.
    </td>
    <td width="50%" valign="top">
      <h3>⚙️ Isolated Private Services</h3>
      Host owner-approved long-running Docker services (<code>service-demo</code>, internal APIs) on <code>ALWAYS_ON</code> / <code>ON_DEMAND</code> Workers with HTTP health probes, exponential backoff, crash-loop circuit breaking, strict <code>127.0.0.1</code> loopback binding, and reserved CPU/RAM subtracted from batch capacity.
    </td>
  </tr>
</table>

---

<a id="benchmarks"></a>
## ⚡ Measured Phase 5 Baseline

Measured reproducibly with [`cmd/fabric-bench`](cmd/fabric-bench) on `windows/amd64` (`0.5.0-beta.1`, commit `dc579a8`, `go1.27.5`).

<div align="center">

| ⚡ Clean Enrollment | 🚀 First Remote Job | 🛑 Local Pause Reaction | ✅ 10k Batch Integrity | 🪶 Idle Worker RSS |
| :---: | :---: | :---: | :---: | :---: |
| **`4.91 s`**<br /><sub>Target: <code>&lt; 5 min</code></sub> | **`6.53 s`**<br /><sub>Target: <code>&lt; 10 min</code></sub> | **`174.26 ms`**<br /><sub>Target: <code>&lt; 2 s</code></sub> | **`0` / `0` / `0`**<br /><sub>Missing / Dup / Corrupt</sub> | **`21.49 MiB`**<br /><sub><code>0.010%</code> host CPU</sub> |

</div>

<details>
<summary><strong>View full Phase 5 benchmark breakdown</strong> (see <a href="docs/benchmarks/phase5-baseline.md">phase5-baseline.md</a>)</summary>

<br />

| Benchmark | Mode | Measured Result | Target / Reference |
| --- | --- | --- | --- |
| Clean-directory Worker enrollment (`fabric init worker`) | `measured_external` | **`4.91 s`** (`enroll_ok=true`) | `< 5 min` |
| First remote job end-to-end (`sum 1 100 -> 5050`) | `measured_external` | **`6.53 s`** (`first_job_ok=true`) | `< 10 min` |
| Local pause -> `status.json` `PAUSED_LOCAL` | `measured_live` | **`174.26 ms`** (`meets_2s=true`) | `< 2 s` |
| Sequential CPU `sum` latency (`N=10`) | `measured_live` | End-to-end p50 **`2.07 s`** · runtime p50 **`47 ms`** | Baseline |
| `10,000`-record `batch` deterministic barrier (`@5000`) | `measured_deterministic_barrier` | Pause **`26.36 ms`** · resume **`567.88 ms`** · `digest_ok=true` | `0` missing / `0` dup |
| Idle footprint (`60 s`): `worker` / `fabric-tray` | `measured_live` | `worker` **`21.49 MiB`** RSS · `fabric-tray` **`56.59 MiB`** RSS | Low background footprint |
| Private service & GPU hardware benchmarks | Honest capability gating | `SKIPPED_DOCKER_UNAVAILABLE` / `HARDWARE_UNAVAILABLE` | Hardware-gated trials |

</details>

---

<a id="architecture"></a>
## 🏗️ Architecture

```mermaid
flowchart TB
  classDef client fill:#0F172A,stroke:#38BDF8,stroke-width:1.5px,color:#F8FAFC
  classDef control fill:#111827,stroke:#818CF8,stroke-width:1.5px,color:#F8FAFC
  classDef store fill:#0F293A,stroke:#38BDF8,stroke-width:1.5px,color:#E0F2FE
  classDef worker fill:#0B1F1E,stroke:#2DD4BF,stroke-width:1.5px,color:#F0FDFA
  classDef tray fill:#1E1B2E,stroke:#F59E0B,stroke-width:1.5px,color:#FEF3C7

  subgraph Clients["Owner & Coding-Agent Clients"]
    CLI["fabric CLI<br/>init · jobs · approvals · services · monitor"]:::client
    Dash["fabric-dashboard<br/>Loopback BFF + Embedded React 19 SPA"]:::client
    MCP["fabric-mcp (stdio · 12 Bounded Tools)<br/>Claude Code · Codex · Custom Agents"]:::client
  end

  subgraph Controller["Controller · cmd/controller (Linux ARM64/AMD64 or Windows)"]
    API["TLS 1.3 HTTPS API (v1.8.0)<br/>Hot-Reloaded callers.json · 18 Scopes"]:::control
    RPC["mTLS gRPC WorkerService (15 RPCs)<br/>Per-RPC Ed25519 Cert & Revocation"]:::control
    PG[("PostgreSQL 17<br/>Schema v8 · 17 Tables<br/>Fenced Leases · Audit Log")]:::store
    Blob[("Artifact Volume<br/>Opaque Content-Addressed Blobs")]:::store
    API --> PG
    RPC --> PG
    API --> Blob
    RPC --> Blob
  end

  subgraph Worker["Worker Host · cmd/worker (Non-Elevated · Outbound mTLS Only)"]
    Daemon["Worker Daemon<br/>IdleGate · Monotonic Watchdog · Local Policy"]:::worker
    Host["Host Runner (Windows Job Objects)<br/>sum · batch · inventory · gpu_demo"]:::worker
    Docker["Container Runner (Docker WSL2/Linux)<br/>Offline go-test + PID-1 Watchdog"]:::worker
    Svc["ServiceSupervisor<br/>Private Services (127.0.0.1 · ICC-Disabled)"]:::worker
    Tray["fabric-tray (Pure-Go Win32 · Zero Sockets)<br/>status.json · pause · stop · policy.json"]:::tray
    Daemon --> Host
    Daemon --> Docker
    Daemon --> Svc
    Tray <-->|Owner-ACL Files| Daemon
  end

  CLI -->|HTTPS Bearer| API
  Dash -->|Server-Side Token| API
  MCP -->|Delegated Token| API
  Daemon -->|Outbound mTLS gRPC| RPC
```

> Deep dive into packages, state machines, and PostgreSQL schema v8: **[System Architecture](docs/architecture.md)** · **[Wire Contract v1](docs/contracts/controller-v1.md)**

---

<a id="quick-start"></a>
## 🚀 Quick Start

### 1. Guided Phase 5 Beta Setup (`< 10 min`, No Admin Rights)

Download a verified release bundle (`SHA256SUMS.txt` instructions in [docs/quickstart.md](docs/quickstart.md)) and run in a standard PowerShell terminal:

```powershell
# 1. Install binaries into %LOCALAPPDATA%\ComputeFabric\bin (optional Start Menu shortcuts)
.\install-windows.ps1 -AddToPath -CreateShortcuts

# 2. Configure the owner CLI profile (reads bearer token via hidden stdin; verifies CA fingerprint)
fabric init client

# 3. Enroll and launch the local Worker + Windows System Tray (defaults to idle-only 5m)
fabric init worker

# 4. Discover devices & run your first remote CPU job
fabric devices
fabric run sum 1 100         # returns job ID (e.g. J1)
fabric job J1                # SUCCEEDED -> 5050

# 5. Exercise cooperative checkpoint & resume on a 10,000-record batch
fabric run batch 10000       # returns e.g. J2
fabric pause J2 --checkpoint
fabric resume J2
fabric job J2                # SUCCEEDED (verified digest, 0 missing / 0 duplicate)

# 6. Open the loopback-only Owner Web Dashboard (zero tokens ever enter the browser)
fabric-dashboard --listen 127.0.0.1:18080 --worker-state "$env:LOCALAPPDATA\ComputeFabric\worker" --open
```

### 2. Build & Verify From Source

Requires **Go 1.27.5+** (plus **PostgreSQL 17** for running a local Controller or database integration suites, and **Node 20+** if editing the dashboard SPA):

```powershell
go build ./...
go test ./...
go vet ./...
```

- **Local PostgreSQL 17 Controller:** [docs/controller-local.md](docs/controller-local.md)
- **Oracle Cloud ARM64 Docker Compose Controller:** [docs/controller-oracle.md](docs/controller-oracle.md)
- **Worker workloads (GPU, `go-test` containers, private services, offline controls):** [docs/worker-local.md](docs/worker-local.md)

---

<a id="control-surfaces"></a>
## 🎛️ Control Surfaces & MCP

<table>
  <tr>
    <td width="33%" valign="top">
      <h4>🌐 Owner Web Dashboard</h4>
      <code>cmd/fabric-dashboard</code><br /><br />
      Single Go binary embedding the React 19 SPA across 6 screens: <strong>Overview</strong>, <strong>Devices</strong>, <strong>Jobs</strong> (checkpoint progress &amp; escaped report previews), <strong>Agents &amp; Approvals</strong>, <strong>Private Services</strong>, and <strong>Monitoring &amp; Analytics</strong> (<code>compute_ms</code> + labeled energy estimates).<br /><br />
      <a href="docs/dashboard-and-tray.md#1-owner-web-dashboard-fabric-dashboard">Dashboard Guide →</a>
    </td>
    <td width="33%" valign="top">
      <h4>🪟 Native Windows Tray</h4>
      <code>cmd/fabric-tray</code><br /><br />
      Pure-Go, zero-CGO taskbar app (<code>-H=windowsgui</code>) with dynamic Green / Blue / Amber / Red / Gray icons, one-click <strong>Pause/Resume</strong>, <strong>Emergency Stop Now</strong>, idle/quiet-hours presets, and <code>policy.json</code> hot-reload—<strong>100% offline</strong> with zero network sockets.<br /><br />
      <a href="docs/dashboard-and-tray.md#2-native-windows-desktop-tray-fabric-tray">Tray &amp; Offline Guide →</a>
    </td>
    <td width="34%" valign="top">
      <h4>🔌 Local MCP Server</h4>
      <code>cmd/fabric-mcp</code><br /><br />
      12 strictly bounded stdio tools for <strong>Claude Code</strong>, <strong>Codex CLI</strong>, and custom agents: read-only target/service discovery, automatic local-vs-Fabric routing, secret-filtered snapshots, isolated <code>go-test</code>, durable <code>AS&lt;n&gt;</code> sessions, and human approval requests.<br /><br />
      <a href="docs/agent-client.md">Agent &amp; MCP Guide →</a>
    </td>
  </tr>
</table>

<details>
<summary><strong>Explore all 12 MCP tools &amp; CLI command groups</strong></summary>

<br />

| Category | MCP Tools (`cmd/fabric-mcp`) | Owner CLI (`cmd/fabric`) |
| --- | --- | --- |
| **Onboarding & Discovery** | `fabric_discover_profiles`, `fabric_discover_services` | `fabric init client\|worker`, `fabric devices`, `fabric version` |
| **Workspaces & Execution** | `fabric_prepare_snapshot`, `fabric_submit_tests`, `fabric_submit_job`, `fabric_cancel_job` | `fabric run sum\|batch\|gpu_demo`, `fabric retry`, `fabric pause`, `fabric resume`, `fabric cancel` |
| **Inspection & Artifacts** | `fabric_get_job`, `fabric_get_test_report`, `fabric_read_artifact_slice` | `fabric jobs`, `fabric job <id>` |
| **Approvals & Sessions** | `fabric_request_approval`, `fabric_get_approval`, `fabric_session` | `fabric approvals list\|inspect\|approve\|deny\|revoke`, `fabric sessions list\|inspect\|close` |
| **Services & Monitoring** | *(read-only discovery via `fabric_discover_services`)* | `fabric services list\|deploy\|inspect\|stop\|start\|events`, `fabric monitor`, `fabric audit` |

</details>

---

<a id="security"></a>
## 🛡️ Security & Privacy Guarantees

Compute Fabric enforces defense in depth at every layer rather than trusting any single client or host process:

| Boundary | Enforcement |
| --- | --- |
| **Identity & Scopes** | TLS 1.3 + Ed25519 mTLS Worker certs checked on every RPC; hot-reloaded `callers.json` with 18 scopes; 6 owner-only scopes (`jobs:admin`, `approvals:decide`, `audit:read`, `sessions:admin`, `monitoring:read`, `services:manage`) are strictly forbidden on delegated identities. |
| **Zero Content Capture** | Statically audited Windows activity detection uses only `GetLastInputInfo` elapsed time and optional lowercased foreground `.exe` basenames—**zero** keystrokes, window titles, clipboard reads, or screenshots, and zero local-app exfiltration. |
| **Container & Service Isolation** | Pre-read secret exclusions (`.git`, `.env*`, keys); `--network=none --read-only --cap-drop=ALL` digest-pinned `go-test` containers with static Linux PID-1 lease watchdog; private services bound strictly to `127.0.0.1` on an ICC-disabled bridge. |
| **Dashboard BFF Hardening** | Strict numeric loopback bind (`127.0.0.1` / `[::1]`), server-side token storage, one-time `#launch=<token>` exchange into `HttpOnly; SameSite=Strict` cookie, exact `Host` / `Origin` / `Sec-Fetch-Site` / `X-Fabric-CSRF` checks, strict CSP, and SHA-256-verified downloads. |

> Full threat model & audit details: **[Security Architecture & Privacy Model](docs/security-and-privacy.md)**

---

## 🗺️ Platform Support & Repository Map

| Platform | Client / MCP / Dashboard | Worker & Runtime | Current Status |
| --- | --- | --- | --- |
| **Windows AMD64** | Verified | **Verified:** CPU jobs, Windows Job Objects, checkpoints, `go-test` Docker WSL2, pure-Go tray, offline stop, installer | Physical NVIDIA RTX GPU ([Step 5](docs/plans/controller-step-5.md)) and concurrent WSL2 `go-test` + service ([Step 13](docs/plans/controller-step-13.md)) remain open hardware trials. |
| **Linux ARM64 & AMD64** | Cross-compiled; Controller & MCP verified on ARM64 | **Verified:** Oracle ARM64 Controller & Docker private `service-demo`; **Blocked:** native host job runner | `internal/execution/runner_other.go` blocks native host job runs pending a Linux cgroup/process-group supervisor. |
| **macOS ARM64 & AMD64** | Cross-compiled (`CGO_ENABLED=0`); physical Mac test open | **Prototype / Blocked** (omitted from release bundle) | Client uses `~/Library/Application Support/ComputeFabric/`. Worker requires `launchd` supervision and `IOHIDSystem` idle probe. |

<details>
<summary><strong>Explore the monorepo layout (13 Go binaries · 18 internal packages · React SPA)</strong></summary>

<br />

| Path | Description |
| --- | --- |
| `cmd/controller` | Control plane (TLS 1.3 HTTPS v1.8.0 + mTLS gRPC + PG17 store + admin subcommands) |
| `cmd/worker` | Compute daemon & offline owner-control CLI (`enroll`, `start`, `stop`, `status`, `pause`, `resume`, `policy`) |
| `cmd/fabric` | Owner CLI (`init`, `devices`, `jobs`, `run`, `pause`, `resume`, `cancel`, `approvals`, `sessions`, `services`, `monitor`, `audit`) |
| `cmd/fabric-dashboard` | Loopback-only Owner Web Dashboard BFF embedding `internal/dashboard/dist/` |
| `cmd/fabric-tray` | Pure-Go zero-CGO native Windows system tray (`-H=windowsgui`) |
| `cmd/fabric-mcp` | Local stdio MCP server for coding agents (12 bounded tools) |
| `cmd/fabric-bench` | Reproducible Phase 5 benchmark harness (JSON + Markdown baselines) |
| `cmd/watchdog` | Static Linux ELF PID-1 in-container lease & runtime watchdog |
| `cmd/{sum,gpu_demo,batch,inventory,service_demo}` | Trusted allowlisted CPU, NVIDIA CUDA PTX, cooperative checkpoint, snapshot inventory, and private HTTP service workloads |
| `internal/` | 18 private Go packages (`artifact`, `buildinfo`, `checkpoint`, `client`, `dashboard`, `demo`, `execution`, `gotest`, `identity`, `localcontrol`, `localstate`, `policy`, `scheduler`, `store`, `telemetry`, `transport`, `worker`, `workspace`) |
| `apps/dashboard/` & `apps/tray/` | React 19 + TypeScript + Vite Dashboard SPA and platform-neutral tray presenter/icons |
| `integrations/mcp/` | MCP server handlers, strict tool schemas, automatic compute selection, and durable operation journal |
| `api/v1/openapi.yaml` & `proto/` | Versioned OpenAPI 3.1 HTTP spec (`v1.8.0`) and gRPC `WorkerService` protobuf definitions |
| `deploy/` | Reproducible release builders (`deploy/release/`), Windows/Linux installers (`deploy/installer/`), Oracle ARM64 Compose stack (`deploy/oracle-step4/`) |
| `tests/` | Contract validator (`validate_step1.py`), PostgreSQL integration tests, Windows/Oracle E2E, fault injection, and release checksum checks |

</details>

---

<a id="documentation"></a>
## 📚 Documentation Hub

<table>
  <tr>
    <td width="50%" valign="top">
      <h4>Getting Started &amp; Operations</h4>
      <ul>
        <li><a href="docs/quickstart.md"><strong>Quickstart (Phase 5 Beta)</strong></a> — checksum verification, installers, <code>fabric init</code>, first jobs</li>
        <li><a href="docs/dashboard-and-tray.md"><strong>Dashboard &amp; Desktop Tray Guide</strong></a> — all 6 SPA screens, launch tokens, tray icons, <code>policy.json</code></li>
        <li><a href="docs/controller-local.md"><strong>Local Controller Guide (PG17)</strong></a> — local DB, Ed25519 certs, admin commands</li>
        <li><a href="docs/controller-oracle.md"><strong>Oracle ARM64 Deployment Guide</strong></a> — Docker Compose, SSH tunnels, upgrades &amp; rollbacks</li>
        <li><a href="docs/worker-local.md"><strong>Worker &amp; CLI Operations Guide</strong></a> — enrollment, GPU, <code>go-test</code>, private services, offline stop</li>
      </ul>
    </td>
    <td width="50%" valign="top">
      <h4>Architecture, Contracts &amp; Development</h4>
      <ul>
        <li><a href="docs/architecture.md"><strong>System Architecture</strong></a> — topology, 18 packages, PostgreSQL v8 schema, state machines</li>
        <li><a href="docs/security-and-privacy.md"><strong>Security &amp; Privacy Model</strong></a> — trust boundaries, mTLS, sandboxing, zero content capture</li>
        <li><a href="docs/configuration.md"><strong>Configuration &amp; Scopes Reference</strong></a> — all 13 binaries, env vars, <code>callers.json</code>, 18 scopes</li>
        <li><a href="docs/interfaces.md"><strong>Client Interfaces</strong></a> &amp; <a href="docs/agent-client.md"><strong>Agent Client &amp; MCP Guide</strong></a></li>
        <li><a href="docs/development.md"><strong>Development, Testing &amp; Releases</strong></a> · <a href="CLAUDE.md"><strong>Contributor Guide</strong></a></li>
      </ul>
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <h4>Wire Contracts &amp; ADRs</h4>
      <ul>
        <li><a href="api/v1/openapi.yaml"><strong>HTTP API — OpenAPI v1.8.0</strong></a></li>
        <li><a href="proto/fabric/worker/v1/worker.proto"><strong>Worker gRPC — worker.proto (15 RPCs)</strong></a></li>
        <li><a href="docs/contracts/controller-v1.md"><strong>Controller v1 State &amp; Failure Contract</strong></a></li>
        <li><a href="docs/adr/0001-controller-and-worker-boundaries.md"><strong>ADR-001</strong></a> through <a href="docs/adr/0012-desktop-tray-and-local-owner-control.md"><strong>ADR-012</strong></a></li>
      </ul>
    </td>
    <td width="50%" valign="top">
      <h4>Benchmarks, Templates &amp; Roadmap</h4>
      <ul>
        <li><a href="docs/benchmarks/phase5-baseline.md"><strong>Phase 5 Benchmark Baseline</strong></a> (<a href="docs/benchmarks/phase5-baseline.json">JSON</a>)</li>
        <li><a href="docs/roadmap.md"><strong>Delivery Plan &amp; Beta Release Gates</strong></a></li>
        <li><a href="docs/product.md"><strong>Product Design</strong></a> · <a href="docs/templates/beta-feedback.md"><strong>Beta Feedback Template</strong></a></li>
        <li><a href="docs/templates/CLAUDE.fabric.md"><strong>Claude Code Template</strong></a> · <a href="docs/templates/AGENTS.fabric.md"><strong>Codex Template</strong></a></li>
      </ul>
    </td>
  </tr>
</table>

---

<div align="center">
  <sub>
    The English documentation organizes and extends the
    <a href="Compute_Fabric_Urun_ve_Teknik_Tasarim_v1.0.pdf">original Turkish product and technical design, v1.0</a>
    (12 December 2026) by Çınar Aksoy.
  </sub>
</div>
