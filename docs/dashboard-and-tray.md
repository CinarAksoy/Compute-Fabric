# Owner Web Dashboard & Desktop Tray Guide

Compute Fabric provides two complementary visual control surfaces for machine owners:

1. **Owner Web Dashboard (`cmd/fabric-dashboard` + `apps/dashboard/`):** A loopback-only Go Backend-for-Frontend (BFF) embedding a React + TypeScript + Vite SPA for cluster-wide oversight of devices, jobs, coding-agent approvals, sessions, private services, and analytics.
2. **Native Windows Desktop Tray (`cmd/fabric-tray` + `apps/tray/`):** A pure-Go, zero-CGO Windows taskbar tray app communicating with the local Worker strictly through owner-ACL-protected files (`internal/localcontrol/`), guaranteeing **100% offline owner control** even when the Controller is unreachable.

See [ADR-011](adr/0011-owner-web-dashboard-and-bff.md) and [ADR-012](adr/0012-desktop-tray-and-local-owner-control.md) for architectural decisions.

---

## 1. Owner Web Dashboard (`fabric-dashboard`)

### Starting the Dashboard

If you already configured your client with `fabric init client`, `fabric-dashboard` automatically reads `%LOCALAPPDATA%\ComputeFabric\cli\client.json` (or `~/.config/ComputeFabric/cli/client.json` on Linux, `~/Library/Application Support/ComputeFabric/cli/client.json` on macOS):

```powershell
fabric-dashboard --listen 127.0.0.1:18080 --open
```

To enable optional **same-host local Worker controls** inside the Overview and Devices screens (pause/resume, policy editing, and offline emergency stop), pass `--worker-state`:

```powershell
fabric-dashboard --listen 127.0.0.1:18080 --worker-state "$env:LOCALAPPDATA\ComputeFabric\worker" --open
```

#### Command-line flags

| Flag | Environment fallback | Default | Description |
| --- | --- | --- | --- |
| `--listen` | `FABRIC_DASHBOARD_LISTEN` | `127.0.0.1:18080` | Strict numeric loopback address (`127.0.0.1:<port>` or `[::1]:<port>`). Non-loopback hosts fail fast at startup. |
| `--controller-url` | `FABRIC_CONTROLLER_URL` | `client.json` | Controller HTTPS origin. |
| `--trusted-ca` | `FABRIC_TRUSTED_CA` | `client.json` | Path to Controller CA certificate PEM. |
| `--token-file` | `FABRIC_CALLER_TOKEN_FILE` | `client.json` | Path to owner bearer token file, re-read per upstream request for zero-restart rotation (preferred over `FABRIC_CALLER_TOKEN`). |
| `--open` | — | `false` | Launch the default browser to the one-time launch URL (strips `FABRIC_CALLER_TOKEN` from browser env). |
| `--worker-state` | `FABRIC_WORKER_STATE` | *(disabled)* | Optional local Worker state directory to enable same-host `/api/local-worker/*` controls. |
| `--docker-bin` | `FABRIC_DOCKER_BIN` | `docker` | Optional Docker CLI path used during local emergency-stop container sweeps. |
| `--dev-proxy` | — | *(disabled)* | Development-only loopback Vite dev server URL (e.g. `http://127.0.0.1:5173`). |
| `--version` | — | `false` | Print build version metadata and exit. |

### One-Time Launch Token & Session Security

Compute Fabric never exposes Controller bearer tokens to the browser (`localStorage`, `sessionStorage`, cookies, DOM, or URLs). Instead:

1. On startup, `fabric-dashboard` prints a one-time launch URL to `stdout` (never to structured logs):
   ```text
   http://127.0.0.1:18080/#launch=<64-hex-token>
   ```
2. The token travels only in the URL fragment (`#launch=...`), which browsers never transmit in HTTP requests or `Referer` headers.
3. On load, the SPA reads the fragment, strips it via `history.replaceState` before rendering, and calls `POST /api/auth/exchange`.
4. The BFF verifies the launch token in constant time, sets an `HttpOnly; SameSite=Strict; Path=/` session cookie (`fabric_dash_session`), returns a per-process `csrf_token`, and immediately rotates the launch token (printing the next one-time URL to `stdout` for any additional browser).
5. Every `/api/*` route except `GET /api/health` and `POST /api/auth/exchange` requires the session cookie (`401 UNAUTHENTICATED` otherwise). Every mutation additionally enforces:
   - Exact bound loopback `Host` header (anti-DNS-rebinding)
   - Same-origin `Origin` and/or `Sec-Fetch-Site: same-origin`
   - Constant-time `X-Fabric-CSRF` header
   - Strict CSP (`default-src 'self'`, zero inline scripts/styles, zero `dangerouslySetInnerHTML`)

If your browser strips the URL fragment or the BFF restarts, the SPA displays the **Unlock Screen** where you can paste the printed launch URL or 64-hex token.

### Dashboard Screens

The SPA polls only the currently visible screen every `10 s` (pausing automatically while the browser tab is hidden) and skips overview parts for which your owner token lacks scope so scoped tokens do not generate repeated denial audit events.

| Screen | What you can view and control |
| --- | --- |
| **Overview** | Cluster health summary, active/fresh Workers, queued/running/paused job counts, pending approval badge, recent audit activity, and optional same-host Local Worker quick controls. |
| **Devices** | Registered Workers (`W<n>`), OS/arch, allocatable vs service-reserved CPU/RAM, NVIDIA GPU v1 snapshots (UUID, allocatable VRAM, sample age), container/service profile capabilities, heartbeat freshness, and live slot reservation status. |
| **Jobs** | Keyset-paginated job listing (`GET /v1/jobs`, filterable by state, command, and subject via `jobs:admin`), direct job ID lookup, live cooperative checkpoint progress (`processed_records / total_records`), owner Pause / Resume / Cancel controls, job timeline, escaped `test-report.json` / `diagnostic.txt` artifact previews (`<= 64 KiB`, `untrusted_data: true`), and SHA-256-verified artifact downloads (`<= 16 MiB`, max 4 concurrent). |
| **Agents & Approvals** | Pending and historical human approval requests (`P<n>`) with one-click **Approve**, **Deny**, and **Revoke** actions (`approvals:decide`), durable agent sessions (`AS<n>`) with state/linked jobs and owner **Close** (`sessions:admin`), and owner audit log (`audit:read`). |
| **Private Services** | Registered private services (`SV<n>`), active instance (`SI<n>`) health state, restart count, HTTP probe latency, loopback port (`127.0.0.1:<port>`), copyable SSH port-forward command, Deploy / Stop / Start controls (`services:manage`), and health event history. |
| **Monitoring & Analytics** | Rolling time-window summary (`24h`, etc.), queue/staging/runtime/checkpoint p50/p95 latencies, owner-activity vs manual interruptions, preserved checkpoint records, CPU vs GPU `compute_ms`, caller-reported LLM token/cost usage (`caller_reported: true`), and an explicitly labeled browser-side **Energy Estimate** (`kWh = average_watts × run_hours / 1000 × tariff`, persisted only in `localStorage`). |

> [!NOTE]
> When connecting `fabric-dashboard` to an older `:step13` Controller that does not implement `GET /v1/jobs`, the Jobs screen gracefully indicates that list pagination is unavailable while direct job lookup and all other screens continue working.

### Frontend Development Workflow

To iterate on the React SPA (`apps/dashboard/`) with live hot reload while keeping BFF authentication active:

```powershell
# Terminal 1: start Vite dev server on loopback
cd apps/dashboard
npm install
npm run dev -- --host 127.0.0.1 --port 5173

# Terminal 2: run Go BFF proxying UI requests to Vite
go run ./cmd/fabric-dashboard --listen 127.0.0.1:18080 --dev-proxy http://127.0.0.1:5173 --open
```

To rebuild the embedded production assets committed to `internal/dashboard/dist/`:

```powershell
cd apps/dashboard
npm run typecheck
npm test
npm run build
# Copy apps/dashboard/dist/* -> internal/dashboard/dist/ (or run deploy/release/build-release.ps1 -RebuildDashboard)
```

---

## 2. Native Windows Desktop Tray (`fabric-tray`)

`fabric-tray` is a pure-Go, zero-CGO (`CGO_ENABLED=0 -ldflags="-H=windowsgui"`) Windows system tray executable using native Win32 APIs (`Shell_NotifyIconW`, `CreatePopupMenu`, `TrackPopupMenuEx`, `CreateIconIndirect`). It opens **zero network sockets** and enforces single-instance operation per state directory per logon session via the named mutex `Local\ComputeFabricTray-<state-hash>`.

### Launching the Tray

```powershell
fabric-tray --state-dir "$env:LOCALAPPDATA\ComputeFabric\worker" --dashboard-url "http://127.0.0.1:18080"
```

| Flag | Environment fallback | Default | Description |
| --- | --- | --- | --- |
| `--state-dir` | `FABRIC_WORKER_STATE` | `%LOCALAPPDATA%\ComputeFabric\worker` | Worker local state directory (owner-ACL-protected). |
| `--dashboard-url` | `FABRIC_DASHBOARD_URL` | `http://127.0.0.1:18080` | Strict loopback Dashboard URL opened by **Open Owner Dashboard**. |
| `--docker-bin` | `FABRIC_DOCKER_BIN` | `docker` | Optional Docker CLI path for emergency-stop service container sweeps. |
| `--poll-interval` | — | `1s` | Local `status.json` refresh interval (`250ms`–`30s`). |

### Status Icons & Meanings

| Icon Color | States | Meaning |
| --- | --- | --- |
| **Green** | `READY` | Worker is connected and eligible to claim work when idle policy permits. |
| **Blue** | `BUSY` | Worker is actively executing a job (tooltip shows job ID, command, and checkpoint progress if applicable). |
| **Amber** | `PAUSED_LOCAL`, `BLOCKED_ACTIVITY`, `BLOCKED_QUIET_HOURS`, `BLOCKED_APP` | New job admission is paused locally by the owner, active input, quiet hours, or a blocked foreground app. |
| **Red** | `STOPPING_EMERGENCY`, `STOPPED_EMERGENCY`, `REVOKED`, `UNSAFE`, `POLICY_ERROR` | Emergency stop active/pending, device revoked, unsafe state, or malformed `policy.json` (fail-closed). |
| **Gray** | `OFFLINE`, `STOPPED` | Worker process is not running, or `status.json` is stale (`> 5 s` old / future-skewed / dead PID). |

### Context Menu Actions

All menu toggles use explicit state-setting actions (for example `Pause Work` vs `Resume Work`, `Idle-Only On` vs `Idle-Only Off`) so clicking an item always applies the exact state displayed on the label:

- **Status summary lines (read-only):** Current state, Controller connectivity (`CONNECTED` / `DISCONNECTED`), active job metadata, managed service count, and active policy summary.
- **Pause Work / Resume Work:** Atomically writes or clears the `pause` marker. Pausing blocks new admission within `< 500 ms` and cooperatively checkpoints a running `batch` job without requiring a Worker restart.
- **Emergency Stop Now:** Writes the persistent `stop` marker, sweeps owned Docker service containers (`com.computefabric.kind=service`), and waits up to `10 s` for Worker exit/confirmation. Reports "completed" only when `stop_confirmed` is true; otherwise reports "Emergency stop requested; waiting for worker exit".
- **Owner Policy submenu:**
  - **Idle-Only Mode** (On / Off)
  - **Idle Threshold** presets (`1 min`, `5 min`, `10 min`, `15 min`, `30 min`)
  - **Quiet Hours** quick toggle (`22:00–07:00`) or clear
  - **Edit `policy.json`...** (opens the file in your default editor; UTF-8 BOM from Notepad is handled safely)
- **Open Owner Dashboard:** Launches the configured loopback Dashboard URL.
- **Quit Tray:** Exits only `fabric-tray.exe`; a running `worker.exe` continues uninterrupted.

---

## 3. Offline Local Owner Controls (`internal/localcontrol/`)

Everything the tray does is also available from the command line without contacting the Controller:

```powershell
worker status [--json]
worker pause [--no-checkpoint] [--reason "presenting"]
worker resume
worker policy show
worker policy set --idle-only true --idle-threshold 5m --cooldown 2s --quiet-hours 22:00-07:00 --block-exe obs64.exe
worker policy reset
worker stop
```

### Local Control Files under `FABRIC_WORKER_STATE`

Every file is written atomically (`temp + Sync + MoveFileEx` / rename) under owner-only permissions (`D:P(A;OICI;FA;;;SY)(A;OICI;FA;;;<owner-sid>)` on Windows, `0700`/`0600` on Unix):

| File | Max Size | Writer | Behavior |
| --- | --- | --- | --- |
| `status.json` | `32 KiB` | Worker | Live state snapshot updated on transitions and every `1 s`. Readers cross-check `worker_pid` liveness and `<= 5 s` freshness. |
| `pause` | `2 KiB` | Tray / CLI / Dashboard | Local admission pause marker (`reason`, `requested_at`, `checkpoint_running`). Corrupt existing `pause` files fail closed as paused. |
| `stop` | — | Tray / CLI / Dashboard | Persistent emergency-stop marker. Kills active Job Objects and owned Docker service containers offline; persists until explicit `worker start`. |
| `policy.json` | `8 KiB` | Tray / CLI / Dashboard | Hot-reloaded every `200 ms` by SHA-256 digest. Omitted fields inherit Worker startup env (`FABRIC_IDLE_ONLY`, `FABRIC_IDLE_THRESHOLD`, `2 s` cooldown). Malformed files fail closed to `POLICY_ERROR` (`AVAILABILITY_BLOCKED`). |

### Example `policy.json`

```json
{
  "version": 1,
  "idle_only": true,
  "idle_threshold_seconds": 300,
  "cooldown_seconds": 2,
  "quiet_hours": [
    { "start": "22:00", "end": "07:00" }
  ],
  "blocked_executables": [
    "obs64.exe",
    "cyberpunk2077.exe"
  ]
}
```

Validation rules:
- `version`: must be `1`.
- `idle_threshold_seconds`: `1..86400` (optional; inherits `FABRIC_IDLE_THRESHOLD` when omitted).
- `cooldown_seconds`: `0..3600` (optional; inherits `2` when omitted).
- `quiet_hours`: up to `8` daily local-time `HH:MM` windows (`start > end` wraps overnight).
- `blocked_executables`: up to `32` lowercase `.exe` basenames matching `^[a-z0-9][a-z0-9._-]{0,63}\.exe$` (no paths, wildcards, or regexes).

### Local Controls vs Managed Services

- **Pause, quiet hours, app guard, and `POLICY_ERROR`** gate only the preemptible **job slot**. Running managed services stay up until you run **Emergency Stop** (`worker stop`, Tray, or Dashboard).
- **Enabling `idle_only: true` at runtime** enforces the same startup rule immediately: under `FABRIC_SERVICE_POLICY=ALWAYS_ON`, the Worker withdraws service capability and stops/tombstones incompatible running services (even offline); under `ON_DEMAND`, always-restart services are stopped while non-`always` on-demand services continue.

### Privacy Guarantee

- Idle timing uses only Win32 `GetLastInputInfo`, `GetTickCount64`, active console session ID, and default desktop check.
- The optional foreground-app guard runs **only** when `blocked_executables` is non-empty and reads strictly the lowercased process executable basename (`GetForegroundWindow` -> `GetWindowThreadProcessId` -> `QueryFullProcessImageNameW` -> `filepath.Base`).
- **Zero** keyboard hooks, window titles, clipboard contents, or screenshots are ever captured. Executable names, quiet hours, and pause reasons never leave the local machine.
