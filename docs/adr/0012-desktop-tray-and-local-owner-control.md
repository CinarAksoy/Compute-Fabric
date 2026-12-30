# ADR-012: Desktop tray, offline local owner controls, and privacy boundary

- **Status:** Accepted (Step 15)
- **Date:** 2026-12-30
- **Supersedes / extends:** Extends [ADR-001](0001-controller-and-worker-boundaries.md), [ADR-003](0003-owner-idle-and-gpu-placement.md), [ADR-004](0004-cooperative-checkpoint-and-resume.md), [ADR-010](0010-private-service-registry-and-health.md), and [ADR-011](0011-owner-web-dashboard-and-bff.md).

## Context

Steps 3–14 established owner-priority admission, emergency stop (`worker stop`), owner-idle preemption (`GetLastInputInfo`), cooperative checkpoint/resume, private services, and the loopback Owner Web Dashboard (`fabric-dashboard`). However, PC owners still lacked an always-present, zero-dependency desktop control surface to see live Worker status, pause/resume admission, tune idle/quiet-hours/app-exclusion rules, and trigger emergency stop directly on the Worker machine when the Controller is unreachable.

Step 15 introduces local owner controls under three constraints:

1. **Current Windows host toolchain:** Neither Rust/Cargo nor GCC is installed on the verified Windows AMD64 host, while Go `1.27.5` and `golang.org/x/sys v0.41.0` are already present in `go.mod`. Blocking Phase 5 on Tauri/WebView2/CGO would stall delivery without improving the security or offline-reliability boundary.
2. **100% offline owner authority:** Status inspection, admission pause/resume, activity policy edits, and emergency stop MUST continue working locally when the Controller is stopped, crashed, or network-partitioned. Tray controls must never open a network listener.
3. **Strict zero-content-capture privacy:** Activity detection and optional game/creative-app exclusions must never capture keystrokes, mouse coordinates, clipboard data, window titles, or screenshots, and foreground executable names must never leave the local machine.

## Decision

### 1. Pure-Go Win32 native tray over a shell-agnostic local contract

- **`cmd/fabric-tray` + `apps/tray/`:** Build a standalone, zero-CGO Windows GUI executable (`CGO_ENABLED=0 go build -ldflags="-H=windowsgui" ./cmd/fabric-tray`) using Win32 `Shell_NotifyIconW`, `CreatePopupMenu`, `TrackPopupMenuEx`, `CreateIconIndirect`, and a per-user named mutex (`Local\ComputeFabricTray-<state-hash>`) via `golang.org/x/sys/windows`. Platform-neutral state presentation, icon generation, menu construction, and action dispatch live in `apps/tray/`, so a future Tauri, Linux AppIndicator, or macOS MenuBar shell can adopt the exact same local control contract without changing the Worker.
- **No tray network listener:** `fabric-tray` communicates with the local Worker strictly through owner-ACL-protected files in `FABRIC_WORKER_STATE`. Non-Windows builds compile cleanly with an explicit unsupported-platform stub (`cmd/fabric-tray/tray_other.go`).
- **Dedicated UI thread:** Win32 window creation and message pumping stay isolated on an OS-locked thread (`runtime.LockOSThread()`), while status polling, `policy.json` edits, and emergency-stop teardown execute asynchronously on background goroutines so the taskbar menu never blocks.

### 2. Owner-ACL-protected local control protocol (`internal/localcontrol/`)

All files live under `FABRIC_WORKER_STATE`, reusing `internal/localstate/` protections (absolute path outside the repository, local fixed drive, no symlink traversal, Windows DACL `D:P(A;OICI;FA;;;SY)(A;OICI;FA;;;<current-user-sid>)`, and atomic temp-write + `Sync` + `MoveFileEx` with `MOVEFILE_REPLACE_EXISTING|MOVEFILE_WRITE_THROUGH`):

| File | Writer | Bounds | Purpose |
| --- | --- | --- | --- |
| `status.json` | Worker | `<= 32 KiB` | Atomic live snapshot refreshed on transitions and every `1 s`: `schema_version`, `worker_pid`, `started_at`, `device_id`, `connectivity` (`CONNECTED` \| `DISCONNECTED`), `admission_state` (`READY` \| `BUSY` \| `PAUSED_LOCAL` \| `BLOCKED_ACTIVITY` \| `BLOCKED_QUIET_HOURS` \| `BLOCKED_APP` \| `STOPPED_EMERGENCY` \| `REVOKED` \| `UNSAFE` \| `POLICY_ERROR` \| `STOPPED`), `effective_policy` summary (counts only, no app names), `active_job` metadata (`job_id`, `attempt_id`, `command_id`, `checkpoint_progress`, `started_at` — zero stdout/args/secrets), `active_services` summaries (`service_id`, `alias`, `state`, `host_port`), sanitized `last_error_code`/`last_error`, and `updated_at`. |
| `pause` | Tray / CLI / optional Dashboard | `<= 2 KiB` | Atomic JSON pause marker (`reason`, `requested_at`, `checkpoint_running: bool`). Distinct from `stop` so resuming does not require a Worker restart. Any unreadable/corrupt existing `pause` file fails closed as paused with `checkpoint_running: true`. |
| `stop` | Tray / CLI / optional Dashboard | existing marker | Persistent emergency-stop marker with full `worker stop` parity: terminates active Job Object trees AND owned managed service containers (`label=com.computefabric.kind=service`) even while disconnected from the Controller, persisting until explicit `worker start`. |
| `policy.json` | Tray / CLI / optional Dashboard | `<= 8 KiB` | Atomic local owner policy override: `version` (`1`), `idle_only` (`bool`), `idle_threshold_seconds` (`1..86400`), optional `cooldown_seconds` (`0..3600`, default `2`), optional `quiet_hours` (up to `8` local-time daily `{start, end}` `HH:MM` windows, supporting overnight wraparound such as `22:00`–`07:00`), optional `blocked_executables` (up to `32` strictly validated lowercase `[a-z0-9][a-z0-9._-]{0,63}\.exe` basenames — no paths, wildcards, or regexes), and `updated_at`. |

#### Stale Worker liveness check

Readers (`fabric-tray`, `worker status`, optional Dashboard) treat `status.json` as live only when **both**:
1. `worker_pid` is still alive (`OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION|SYNCHRONIZE)` + `WaitForSingleObject(h, 0) == WAIT_TIMEOUT` and `GetExitCodeProcess == STILL_ACTIVE` on Windows; `kill(pid, 0)` on Unix), and
2. `now - updated_at <= 5s`.

If either check fails, readers synthesize `OFFLINE` (gray icon) rather than displaying stale `READY` — except when a persistent `stop` marker exists, in which case `STOPPED_EMERGENCY` (red icon) remains visible until explicit `worker start`.

#### Fail-closed policy hot-reload

The Worker polls `pause` and `policy.json` every `200 ms` (reacting well within `< 500 ms`), reading `policy.json` by bounded byte content and SHA-256 digest so same-tick atomic replacements are never missed.
- Missing `policy.json` uses the Worker's startup environment policy (`FABRIC_IDLE_ONLY`, `FABRIC_IDLE_THRESHOLD`, default `2 s` cooldown).
- Present and valid `policy.json` atomically replaces the effective `IdleGate` threshold/cooldown/enabled state, quiet hours, and blocked-executable list (strict JSON decoding with unknown fields and trailing data rejected).
- Present but malformed, oversized, or unreadable `policy.json` **never loosens admission**: the Worker immediately transitions to `POLICY_ERROR` (`AVAILABILITY_BLOCKED` on the Controller), blocks new claims, cooperatively checkpoints running `batch` jobs, and surfaces the error in `status.json` and the tray UI.

### 3. Strict privacy boundary (zero content capture)

- **Idle timing:** `internal/telemetry/activity_windows.go` continues using only `GetLastInputInfo`, `GetTickCount64`, session state, and input desktop name (`Default` check for lock screen/secure desktop).
- **Optional foreground-executable guard:** `internal/telemetry/foreground_windows.go` runs **only** when `blocked_executables` is non-empty and calls strictly: `GetForegroundWindow` -> `GetWindowThreadProcessId` -> `OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION)` -> `QueryFullProcessImageNameW` -> lowercased `filepath.Base`.
- **Forbidden APIs:** Zero references to keyboard/mouse hooks (`SetWindowsHookEx`), window title reads (`GetWindowTextW`), clipboard APIs (`GetClipboardData`, `OpenClipboard`), or screen capture APIs (`BitBlt`, `PrintWindow`, `GetDC` capture).
- **No exfiltration:** Foreground executable names, quiet-hours schedules, and local pause reasons are never placed in gRPC heartbeats, checkpoint/result requests, `status.json`, or Worker logs. The Controller observes only generic `AVAILABILITY_BLOCKED` / `OWNER_ACTIVITY`.

### 4. Optional Dashboard local-worker integration

When `fabric-dashboard` is explicitly configured with `--worker-state` / `FABRIC_WORKER_STATE` on the same host as the Worker, it exposes four optional loopback routes strictly behind [ADR-011](0011-owner-web-dashboard-and-bff.md)'s full boundary (exact `Host`, launch-token session cookie, `Origin`/`Sec-Fetch-Site`, and `X-Fabric-CSRF` on all mutations):
- `GET /api/local-worker/status`
- `POST /api/local-worker/policy`
- `POST /api/local-worker/pause`
- `POST /api/local-worker/stop` (requires `{"confirm": true}`)

When `FABRIC_WORKER_STATE` is unset, `bootstrap.local_worker_enabled` is `false`, the routes return `404 LOCAL_WORKER_DISABLED`, and the SPA omits local-machine controls cleanly.

## Consequences

- Owners get a tiny, standalone, zero-dependency Windows system tray with immediate offline pause/resume, policy presets, and emergency stop parity with `worker stop`.
- `proto/`, `api/v1/openapi.yaml`, and PostgreSQL schema `8` require zero changes.
- Non-Windows hosts retain cross-platform buildability (`go build ./...`), while native tray shells for macOS/Linux remain deferred to later steps without reworking `internal/localcontrol/`.
