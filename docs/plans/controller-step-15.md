# Step 15 · Desktop Tray and Local Owner Controls

**Status — Planned.** Depends on [Step 14](controller-step-14.md) (Owner Web Dashboard) and the owner-priority Worker foundations from [Step 5](controller-step-5.md), [Step 6](controller-step-6.md), and [Step 13](controller-step-13.md). This is the second of three plans delivering **Phase 5 (Beta)** in the [roadmap](../roadmap.md); [Step 16](controller-step-16.md) completes the guided installer, onboarding, benchmarks, and beta release gate.

**Toolchain decision (verified on Windows AMD64 host).** `cargo`/`rustc` and `gcc` are **not installed** on this host, while `go 1.27.5 windows/amd64` and `golang.org/x/sys v0.41.0` are already in `go.mod`. Rather than blocking Phase 5 on a Rust/Tauri/WebView2 toolchain, Step 15 implements a **zero-CGO, pure-Go native Windows system tray application** (`cmd/fabric-tray` + `apps/tray/`) using Win32 `Shell_NotifyIconW` (`shell32.dll`, `user32.dll`, `gdi32.dll`, `kernel32.dll`), compiling cleanly with `CGO_ENABLED=0 go build -ldflags="-H=windowsgui" ./cmd/fabric-tray` into a tiny standalone binary (~4–8 MiB RSS) with zero external runtime dependencies. The local Worker control protocol (`internal/localcontrol/`) is file/IPC-based and shell-agnostic, so a future Tauri or macOS MenuBar shell can adopt the exact same local contract without Worker changes.

**Scope guardrails (per [product.md](../product.md), [architecture.md](../architecture.md), and [CLAUDE.md](../../CLAUDE.md)).**
- **100% offline owner authority:** local status inspection, local admission pause/resume, activity policy edits, and immediate emergency stop (`worker stop` parity) MUST work locally even when the Controller is unreachable, crashed, or network-partitioned.
- **Strict privacy boundary (zero content capture):** activity and optional app-exclusion detection collect ONLY elapsed time since last OS input (`GetLastInputInfo`) and, when explicitly configured by the owner, the foreground process **executable basename** (e.g., `cyberpunk2077.exe`, `obs64.exe`). Never capture keystrokes, mouse coordinates, clipboard contents, window titles, or screenshots.
- **Owner-only local ACLs:** all local status, policy, and control files in `FABRIC_WORKER_STATE` use the existing `internal/localstate/` owner + SYSTEM Windows DACL protections and atomic temp-write + flush + rename (`localstate.Write`). Never open a network listener for tray control.
- **Fail-closed safety:** malformed or unreadable local `policy.json` never loosens admission; the Worker falls back to blocked/safe mode and surfaces a clear local error in `status.json` and the tray tooltip/menu.

**Goal.** Put one-click owner control in the Windows system tray so the PC owner can see live local Worker status at a glance, pause/resume job admission, adjust idle/quiet-hours/app-exclusion rules, jump to the local Owner Dashboard, and trigger an immediate offline-capable emergency stop at any time.

**First milestone.** Run `worker.exe start` and `fabric-tray.exe` on Windows 11, observe the tray icon change live across `IDLE/READY` -> `RUNNING (batch J<n>)` -> `PAUSED (local)` -> `BLOCKED (activity or app rule)`, trigger one-click **Pause Admission** and **Resume Admission**, then disconnect/stop the Controller and trigger one-click **Emergency Stop** from the tray to verify immediate local process/container termination (`< 2s`) and confirmed `STOPPED` status while offline.

## 15.1 Define local Worker status, control, and policy contract (`ADR-012`)

- [ ] Draft `ADR-012` (`docs/adr/0012-desktop-tray-and-local-owner-control.md`) covering:
  - Rationale for pure-Go Win32 `Shell_NotifyIconW` (`CGO_ENABLED=0`) over Tauri/WebView2 on the current Windows toolchain, while keeping the local control contract shell-agnostic for future macOS/Linux/Tauri frontends.
  - Owner-ACL-protected state files under `FABRIC_WORKER_STATE`:
    - `status.json` (Worker-written, atomic snapshot refreshed on state transitions and every `1s`): schema version, Worker PID, start timestamp, device ID, Controller connectivity (`CONNECTED` | `DISCONNECTED`), admission state (`READY` | `BUSY` | `PAUSED_LOCAL` | `BLOCKED_ACTIVITY` | `BLOCKED_QUIET_HOURS` | `BLOCKED_APP` | `STOPPED_EMERGENCY` | `REVOKED` | `UNSAFE`), effective policy summary, active job metadata (`job_id`, `attempt_id`, `command_id`, `checkpoint_progress`, `started_at` — zero stdout/payloads/secrets), active service summaries (`service_id`, `alias`, `state`, `host_port`), last error code, and `updated_at`.
    - `pause` (Tray/CLI-written atomic marker): local admission pause (`reason`, `requested_at`, `checkpoint_running: bool`); distinct from `stop` so pausing does not require a full Worker restart.
    - `stop` (existing Step 3/13 emergency stop marker): immediately terminates active job trees AND local managed service containers, persisting until explicit `worker start`.
    - `policy.json` (Tray/CLI-written atomic local owner policy override): `idle_only` (`bool`), `idle_threshold_seconds` (`1..86400`), `quiet_hours` (optional local-time daily windows `HH:MM–HH:MM`), `blocked_executables` (bounded allow-validated list of `<= 32` lowercase `.exe` basenames, e.g. games/creative apps, matched strictly by executable basename without paths or regexes), and `updated_at`.
  - Explicit privacy invariant: zero keyboard hooks (`SetWindowsHookEx`), zero `GetWindowTextW` title reads, zero screen capture APIs, zero telemetry exfiltration of foreground app names to the Controller (Controller receives only generic `AVAILABILITY_BLOCKED` / `OWNER_ACTIVITY`, never which app or game the owner is running!).

**Exit check.** `ADR-012` reviewed against [architecture.md](../architecture.md) and [CLAUDE.md](../../CLAUDE.md); `tests/contracts/validate_step1.py` passes with 0 broken links.

## 15.2 Implement `internal/localcontrol/` and Worker live status/policy loop

- [ ] Create `internal/localcontrol/` providing atomic read/write/validation helpers built on `internal/localstate/`:
  - `StatusSnapshot` writer/reader with stale-PID liveness check (Windows `OpenProcess` `SYNCHRONIZE` / `GetExitCodeProcess` + `updated_at` staleness window `> 5s` -> Tray displays `WORKER OFFLINE` rather than stale `READY`).
  - `LocalPolicy` validator & atomic persistence (`policy.json`): validates bounds (`idle_threshold_seconds`, `quiet_hours` syntax, `blocked_executables` strict `[a-z0-9._-]+\.exe` basename regex, max file size `8 KiB`).
  - `PauseMarker` (`SetPaused` / `ClearPaused` / `IsPaused`) and unified `TriggerEmergencyStop` invoking the exact same `stop` marker + immediate local Job Object / managed service container sweep path as `worker stop`.
- [ ] Extend `internal/policy/` with:
  - Quiet-hours evaluator (local wall clock, handles overnight windows like `22:00–07:00`).
  - Foreground-executable matcher (`internal/telemetry/foreground_windows.go`, stubbed on non-Windows) using ONLY `GetForegroundWindow` -> `GetWindowThreadProcessId` -> `OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION)` -> `QueryFullProcessImageNameW` -> `filepath.Base` (lowercased). Explicitly never calls `GetWindowTextW` or any input/screen hook.
- [ ] Integrate `internal/localcontrol/` into `internal/worker/worker.go` and `cmd/worker/main.go`:
  - Publish `status.json` atomically on startup, every state transition, job start/checkpoint/end, service state change, and `1s` tick; remove/mark `STOPPED` cleanly on graceful exit.
  - Watch `pause` and `policy.json` on the existing fast local monitor loop (`<= 500ms` reaction time, completely independent of Controller RPCs):
    - When `pause` appears: immediately flip `announcedReady` false, block new claims (`AVAILABILITY_BLOCKED`), and if a checkpointable `batch` job is running, trigger cooperative local checkpoint + `PAUSED` (`OWNER_ACTIVITY`) before releasing the slot.
    - When `policy.json` changes: atomically validate and hot-reload `IdleGate`, quiet hours, and `blocked_executables`. If `policy.json` is malformed or tampered, fail closed to `BLOCKED` and record a local policy error in `status.json` (never silently fall back to unrestricted admission!).
    - Never leak foreground executable names or local quiet-hours config in Controller heartbeats or logs (report only `AVAILABILITY_BLOCKED` / `OWNER_ACTIVITY`).
  - Add CLI parity commands: `worker status`, `worker pause`, `worker resume` (all working 100% offline against `FABRIC_WORKER_STATE`).

**Exit check.** Unit and fault tests (`internal/localcontrol/*_test.go`, `internal/policy/*_test.go`, `internal/worker/*_test.go`) verify `< 500ms` local pause blocking, offline emergency stop during hung/unreachable Controller gRPC, quiet-hours overnight wraparound, foreground executable matching, malformed `policy.json` fail-closed behavior, and zero app-name leakage into Controller protobuf messages.

## 15.3 Implement pure-Go Windows System Tray (`apps/tray/` & `cmd/fabric-tray/`)

- [ ] Structure shared UI logic in `apps/tray/` (platform-neutral state presenter, menu model, status formatting, icon state selection) and Windows Win32 shell in `cmd/fabric-tray/` (`*_windows.go` + explicit non-Windows stub `*_other.go` printing unsupported-platform message so `go build ./...` remains cross-platform clean):
  - **Dynamic tray icon & tooltip** (embedded deterministic ICO/DIB resources generated cleanly in Go — zero external asset files needed at runtime):
    - Green (`READY` — idle, accepting work)
    - Blue (`BUSY` — running job `<J#>` or `<N>` active services)
    - Amber (`PAUSED_LOCAL` / `BLOCKED_ACTIVITY` / `BLOCKED_QUIET_HOURS` / `BLOCKED_APP` / `DISCONNECTED`)
    - Red (`STOPPED_EMERGENCY` / `REVOKED` / `POLICY_ERROR`)
    - Gray (`WORKER OFFLINE`)
  - **Native right-click context menu** (always responsive on a dedicated Win32 message-pump goroutine locked to OS thread via `runtime.LockOSThread()`, never blocked by file/IPC I/O):
    - Read-only status header lines: Worker state + Device ID, Controller connectivity, Active job + checkpoint progress (if any), Active private services count.
    - **Pause Work (Local)** / **Resume Work** toggle (one-click `pause` marker).
    - **Emergency Stop Now** (writes `stop` marker + triggers immediate local job/service sweep; shows Windows balloon/toast confirmation once teardown completes, even offline).
    - **Owner Policy** submenu:
      - Toggle **Idle-Only Mode** (on/off)
      - Quick **Idle Threshold** presets (`1 min`, `5 min`, `10 min`, `15 min`, `30 min`)
      - Toggle **Gaming / Creative App Guard** (opens lightweight local policy editor / loopback settings dialog or edits `policy.json` via validated native form / local dashboard policy drawer)
      - **Quiet Hours** quick preset / configure
    - **Open Owner Dashboard** (launches default browser to `http://127.0.0.1:18080` if `fabric-dashboard` is reachable, or prompts to start it).
    - **Quit Tray** (exits tray UI cleanly without killing a running Worker unless the user clicked Emergency Stop).
- [ ] Single-instance guard using a per-user Windows named mutex (`Local\ComputeFabricTray-<state-hash>`) so double-clicking `fabric-tray.exe` never spawns duplicate tray icons.

**Exit check.** `CGO_ENABLED=0 go build -ldflags="-H=windowsgui" ./cmd/fabric-tray` succeeds cleanly on Windows AMD64; `apps/tray` unit tests verify state-to-icon/menu mapping, offline stale-PID handling, and menu action dispatch without requiring an interactive desktop.

## 15.4 Optional local policy panel integration with Dashboard (`127.0.0.1`)

- [ ] Allow `fabric-dashboard` (when running on the same Windows host as the local Worker with `FABRIC_WORKER_STATE` configured) to optionally read `status.json` and edit `policy.json` through CSRF-protected loopback routes (`GET /api/local-worker/status`, `POST /api/local-worker/policy`, `POST /api/local-worker/pause`, `POST /api/local-worker/stop`) so owners can comfortably configure custom quiet-hours schedules and blocked `.exe` lists in the browser UI while the Tray remains the instant 1-click daily control.
- [ ] Keep this integration strictly optional and loopback-only: if `FABRIC_WORKER_STATE` is not present (e.g., laptop Dashboard managing a remote home Worker via Oracle), the Dashboard cleanly omits local-machine controls.

**Exit check.** Automated tests verify Dashboard local-worker endpoints enforce the same CSRF/loopback boundary, validate `policy.json` strictly, and degrade cleanly when no local Worker state exists.

## 15.5 Live Windows runtime & offline fault verification

- [ ] Run real Windows 11 desktop verification with a live local Controller + Windows Worker + `fabric-tray.exe`:
  - Verify `fabric-tray.exe` launches cleanly with single-instance mutex, low idle overhead (record RSS MiB and CPU %), and accurate live status transitions across `READY` -> `BUSY` (`batch 10000`) -> `PAUSED_LOCAL` -> `READY`.
  - Verify local **Pause Work** blocks new job admission in `< 2s` and cooperatively checkpoints a running `batch` job.
  - Verify **Offline Emergency Stop**: kill/stop the local Controller process while a job (and, if Docker Desktop is active, a managed service container) is running, click **Emergency Stop Now** in the tray (and test `worker stop` parity), and confirm immediate local process termination (`< 2s`), `STOPPED_EMERGENCY` state in `status.json`, zero residual child processes, and clean reconciliation once the Controller returns.
  - Verify foreground-app guard: add a benign test executable (e.g., `notepad.exe`) to `blocked_executables`, focus it, confirm `status.json` transitions to `BLOCKED_APP` within `2s` while Controller heartbeat shows only `AVAILABILITY_BLOCKED` with zero mention of `notepad.exe`.
  - Static privacy audit: grep `internal/telemetry/`, `internal/policy/`, `internal/localcontrol/`, `apps/tray/`, and `cmd/fabric-tray/` to confirm zero references to keyboard hook APIs (`SetWindowsHookEx`), window title APIs (`GetWindowText`), clipboard APIs, or screen capture APIs.

**Exit check.** All Windows runtime and offline fault scenarios pass with recorded latency measurements and zero residual processes.

## 15.6 Acceptance and verification

| Acceptance case | Passing evidence |
| --- | --- |
| `TrayBuildAndSingleInstance` | `CGO_ENABLED=0 go build -ldflags="-H=windowsgui" ./cmd/fabric-tray` succeeds on Windows AMD64 without Rust/GCC; second launch exits cleanly via per-user mutex |
| `LocalPauseAndPolicyHotReload` | Unit + live Windows Worker tests confirm one-click Pause blocks new work in `< 2s`, triggers cooperative checkpoint on running `batch`, and `policy.json` changes reload in `< 500ms` (malformed JSON fails closed to `BLOCKED`) |
| `OfflineEmergencyStop` | Fault test + live Windows run with Controller killed/unreachable confirm Tray Emergency Stop terminates active Job Object tree (and managed containers when present) in `< 2s` and persists `stop` marker until explicit `worker start` |
| `PrivacyAndNoContentCapture` | Automated tests + static API audit confirm only elapsed input time and configured executable basename are checked; zero keystrokes, window titles, or screenshots captured; app names never sent to Controller |
| `StaleWorkerDetectionAndACL` | Unit tests verify dead Worker PID or stale `status.json` displays `WORKER OFFLINE`; `localstate` Windows ACLs restrict `status.json`, `pause`, `stop`, and `policy.json` to current user + SYSTEM |

- [ ] Run `gofmt -l .`, `go build ./...`, `go vet ./...`, `go test ./...`, `tests/contracts/validate_step1.py`, and Windows runtime verification.
- [ ] Update [worker-local.md](../worker-local.md), [README.md](../../README.md), and [roadmap.md](../roadmap.md) with Step 15 tray and local-control verification records.

**Completion.** Owners have zero-dependency native desktop tray visibility and guaranteed offline-capable local priority controls on Windows. [Step 16](controller-step-16.md) packages the full stack into a guided installer, captures reproducible Beta benchmarks, documents macOS client/prototype status, and establishes the honest Beta release gate.
