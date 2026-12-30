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

- **`cmd/fabric-tray` + `apps/tray/`:** Build a standalone, zero-CGO Windows GUI executable (`CGO_ENABLED=0 go build -ldflags="-H=windowsgui" ./cmd/fabric-tray`) using Win32 `Shell_NotifyIconW`, `CreatePopupMenu`, `TrackPopupMenuEx`, `CreateIconIndirect`, and a named mutex (`Local\ComputeFabricTray-<state-hash>`) via `golang.org/x/sys/windows`. The `Local\` namespace is scoped to the logon session, not the user: one tray runs per state directory per session, and the same user signed in to two sessions (for example console plus RDP) can run one tray in each. Platform-neutral state presentation, icon generation, menu construction, and action dispatch live in `apps/tray/`, so a future Tauri, Linux AppIndicator, or macOS MenuBar shell can adopt the exact same local control contract without changing the Worker.
- **No tray network listener:** `fabric-tray` communicates with the local Worker strictly through owner-ACL-protected files in `FABRIC_WORKER_STATE`. Non-Windows builds compile cleanly with an explicit unsupported-platform stub (`cmd/fabric-tray/tray_other.go`).
- **Dedicated UI thread:** Win32 window creation and message pumping stay isolated on an OS-locked thread (`runtime.LockOSThread()`), while status polling, `policy.json` edits, and emergency-stop teardown execute asynchronously on background goroutines so the taskbar menu never blocks.
- **Explicit actions:** The menu shows **Pause Work** or **Resume Work**, and **Idle-Only Mode** checked or unchecked, from the state it rendered; each item carries a distinct action (`Pause`/`Resume`, `Idle-Only On`/`Off`) that sets the state rather than toggling the current file, so a click never does the opposite of its label when another client changed the files while the menu was open. The menu is read with `TPM_RETURNCMD`, so the tray window handles no `WM_COMMAND` messages.

### 2. Owner-ACL-protected local control protocol (`internal/localcontrol/`)

All files live under `FABRIC_WORKER_STATE`, reusing `internal/localstate/` protections (absolute path outside the repository, local fixed drive, no symlink traversal, Windows DACL `D:P(A;OICI;FA;;;SY)(A;OICI;FA;;;<current-user-sid>)`, and atomic temp-write + `Sync` + `MoveFileEx` with `MOVEFILE_REPLACE_EXISTING|MOVEFILE_WRITE_THROUGH`):

| File | Writer | Bounds | Purpose |
| --- | --- | --- | --- |
| `status.json` | Worker | `<= 32 KiB` | Atomic live snapshot refreshed on transitions and every `1 s`: `schema_version`, `worker_pid`, `started_at`, `device_id`, `connectivity` (`CONNECTED` \| `DISCONNECTED`), `admission_state` (`READY` \| `BUSY` \| `PAUSED_LOCAL` \| `BLOCKED_ACTIVITY` \| `BLOCKED_QUIET_HOURS` \| `BLOCKED_APP` \| `STOPPING_EMERGENCY` \| `STOPPED_EMERGENCY` \| `REVOKED` \| `UNSAFE` \| `POLICY_ERROR` \| `STOPPED`; the Worker writes `STOPPED_EMERGENCY` only in its final snapshot, after the job slot and service supervisor halted), `effective_policy` summary (counts only, no app names), `active_job` metadata (`job_id`, `attempt_id`, `command_id`, `checkpoint_progress`, `started_at` — zero stdout/args/secrets), `active_services` summaries (`service_id`, `alias`, `state`, `host_port`), sanitized `last_error_code`/`last_error`, and `updated_at`. |
| `pause` | Tray / CLI / optional Dashboard | `<= 2 KiB` | Atomic JSON pause marker (`reason`, `requested_at`, `checkpoint_running: bool`). Distinct from `stop` so resuming does not require a Worker restart. Any unreadable/corrupt existing `pause` file fails closed as paused with `checkpoint_running: true`. |
| `stop` | Tray / CLI / optional Dashboard | existing marker | Persistent emergency-stop marker with full `worker stop` parity: terminates active Job Object trees AND owned managed service containers (`label=com.computefabric.kind=service`) even while disconnected from the Controller, persisting until explicit `worker start`. |
| `policy.json` | Tray / CLI / optional Dashboard | `<= 8 KiB` | Atomic local owner policy override: `version` (`1`), optional `idle_only` (`bool`; omitted keeps the startup `FABRIC_IDLE_ONLY`), optional `idle_threshold_seconds` (`1..86400`; omitted keeps `FABRIC_IDLE_THRESHOLD`), optional `cooldown_seconds` (`0..3600`; omitted keeps the startup cooldown, `2 s`), optional `quiet_hours` (up to `8` local-time daily `{start, end}` `HH:MM` windows, supporting overnight wraparound such as `22:00`–`07:00`), optional `blocked_executables` (up to `32` strictly validated lowercase `[a-z0-9][a-z0-9._-]{0,63}\.exe` basenames — no paths, wildcards, or regexes), and `updated_at`. |

#### Stale Worker liveness check

Readers (`fabric-tray`, `worker status`, optional Dashboard) treat `status.json` as live only when **both**:
1. `worker_pid` is still alive (`OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION|SYNCHRONIZE)` + `WaitForSingleObject(h, 0) == WAIT_TIMEOUT` and `GetExitCodeProcess == STILL_ACTIVE` on Windows; `kill(pid, 0)` on Unix), and
2. `now - updated_at <= 5s`.

If either check fails, readers synthesize `OFFLINE` (gray icon) rather than displaying stale `READY`. An `updated_at` more than `5 s` in the future also counts as stale, so a skewed or hand-edited timestamp cannot keep a dead Worker looking live.

#### Emergency-stop confirmation

Readers report a stop truthfully through `admission_state` and `stop_confirmed`:
- `STOPPED_EMERGENCY` with `stop_confirmed: true` only when the `worker_pid` process is gone, or the Worker wrote its final `STOPPED_EMERGENCY` snapshot with no `active_job`. It also covers a `stop` marker with no `status.json` at all (no Worker has published).
- `STOPPING_EMERGENCY` with `stop_confirmed: false` while a `stop` marker exists and the Worker process is still running without that confirmation, including when its snapshot is stale (a hung Worker may still own a running job) or `status.json` is unreadable.

The tray waits up to `10 s` and the Dashboard stop route up to `5 s` for confirmation; if the stop is still pending they say "Emergency stop requested; waiting for worker exit" instead of claiming it completed. A reused PID with a stale snapshot keeps the pending state until that process exits; the reader errs toward "not yet confirmed".

#### Fail-closed policy hot-reload

The Worker polls `pause` and `policy.json` every `200 ms` (reacting well within `< 500 ms`), reading `policy.json` by bounded byte content and SHA-256 digest so same-tick atomic replacements are never missed.
- Missing `policy.json` uses the Worker's startup environment policy (`FABRIC_IDLE_ONLY`, `FABRIC_IDLE_THRESHOLD`, default `2 s` cooldown).
- Present and valid `policy.json` is an overlay on that startup policy: fields it sets replace the effective `IdleGate` enabled state, threshold, and cooldown, quiet hours, and blocked-executable list; fields it omits keep the startup values (strict JSON decoding with unknown fields and trailing data rejected; a leading UTF-8 BOM, as Notepad may write, is ignored).
- Writers never create a policy that loosens owner priority by accident. The tray quick actions, `worker policy set`, and the Dashboard start a missing `policy.json` from an empty override set and write only the fields the owner changed; `idle_only` is written only when the owner explicitly turns Idle-Only on or off. A quiet-hours or threshold edit on a Worker started with `FABRIC_IDLE_ONLY=true` therefore keeps idle-only admission (and GPU capability) on. The Dashboard shows the effective values from `status.json` and offers "Inherit Worker startup setting" as the default.
- Present but malformed, oversized, or unreadable `policy.json` **never loosens admission**: the Worker immediately transitions to `POLICY_ERROR` (`AVAILABILITY_BLOCKED` on the Controller), blocks new claims, cooperatively checkpoints running `batch` jobs, and surfaces the error in `status.json` and the tray UI.
- Policy errors name the field and list index only (for example `blocked_executables[0]: must be a lowercase .exe basename without path separators`) and never echo the offending value, an unknown key, or a timestamp. File errors name only the base file name (`open policy.json: Access is denied.`), and every error shown in `status.json`, the CLI, the tray, or the Dashboard API (`last_error`, `policy_error`, `pause_error`, `status_error`, `sweep_note`) has absolute paths replaced with `[path]`, so neither executable names nor the owner's profile path leave the policy file.

### 3. Strict privacy boundary (zero content capture)

- **Idle timing:** `internal/telemetry/activity_windows.go` continues using only `GetLastInputInfo`, `GetTickCount64`, session state, and input desktop name (`Default` check for lock screen/secure desktop).
- **Optional foreground-executable guard:** `internal/telemetry/foreground_windows.go` runs **only** when `blocked_executables` is non-empty and calls strictly: `GetForegroundWindow` -> `GetWindowThreadProcessId` -> `OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION)` -> `QueryFullProcessImageNameW` -> lowercased `filepath.Base`.
- **Foreground guard fails open:** If the foreground process cannot be identified (for example `OpenProcess` returns `Access is denied` for an elevated or protected process, or no window has focus), the guard treats it as not blocked. The app guard is a convenience for games and creative tools, not a security boundary; idle detection, quiet hours, pause, and emergency stop still apply.
- **Forbidden APIs:** Zero references to keyboard/mouse hooks (`SetWindowsHookEx`), window title reads (`GetWindowTextW`), clipboard APIs (`GetClipboardData`, `OpenClipboard`), or screen capture APIs (`BitBlt`, `PrintWindow`, `GetDC` capture).
- **No exfiltration:** Foreground executable names, quiet-hours schedules, and local pause reasons are never placed in gRPC heartbeats, checkpoint/result requests, `status.json`, or Worker logs. The Controller observes only generic `AVAILABILITY_BLOCKED` / `OWNER_ACTIVITY`.

### 4. Optional Dashboard local-worker integration

When `fabric-dashboard` is explicitly configured with `--worker-state` / `FABRIC_WORKER_STATE` on the same host as the Worker, it exposes four optional loopback routes strictly behind [ADR-011](0011-owner-web-dashboard-and-bff.md)'s full boundary (exact `Host`, launch-token session cookie, `Origin`/`Sec-Fetch-Site`, and `X-Fabric-CSRF` on all mutations):
- `GET /api/local-worker/status`
- `POST /api/local-worker/policy`
- `POST /api/local-worker/pause`
- `POST /api/local-worker/stop` (requires `{"confirm": true}`)

When `FABRIC_WORKER_STATE` is unset, `bootstrap.local_worker_enabled` is `false`, the routes return `404 LOCAL_WORKER_DISABLED`, and the SPA omits local-machine controls cleanly.

Every mutating local-worker route requires `Content-Type: application/json` (UTF-8 or no charset) like the other BFF mutations. `GET /api/local-worker/status` returns `policy` only for a valid `policy.json`; it never fabricates one for a missing file.

### 5. Local controls and managed services

- **Local controls gate the job slot only.** Pause Work (`pause`), quiet hours, the app guard, and `POLICY_ERROR` block new preemptible jobs and checkpoint a running `batch` job. Managed services keep running and stay advertised. To stop services locally, use emergency stop (`worker stop`, the tray, or the Dashboard), which halts the job slot and every managed service container.
- **Runtime `idle_only` follows the startup rule.** Startup refuses `FABRIC_IDLE_ONLY=true` with `FABRIC_SERVICE_POLICY=ALWAYS_ON`, and an idle-only supervisor refuses always-restart services. The service supervisor reads the Worker's live idle-only setting, so enabling `idle_only` in `policy.json` applies the same rule at once: under `ALWAYS_ON` the Worker withdraws `capabilities.service`; under `ON_DEMAND` it refuses new always-restart assignments; and in both cases it stops and tombstones running services that idle-only refuses, including while the Controller is unreachable. On-demand services with other restart policies keep running.
- We chose enforcement over rejecting the conflicting `policy.json`. Rejection would put the Worker in `POLICY_ERROR` while `ALWAYS_ON` services kept running during owner activity, which contradicts owner priority.
- Turning `idle_only` off again re-advertises service capability but does not relaunch tombstoned instances; the Controller must place them again.

## Consequences

- Owners get a tiny, standalone, zero-dependency Windows system tray with immediate offline pause/resume, policy presets, and emergency stop parity with `worker stop`.
- `proto/`, `api/v1/openapi.yaml`, and PostgreSQL schema `8` require zero changes.
- Non-Windows hosts retain cross-platform buildability (`go build ./...`), while native tray shells for macOS/Linux remain deferred to later steps without reworking `internal/localcontrol/`.
