# Step 15 · Desktop Tray and Local Owner Controls

**Status — Completed (2026-12-30, commit `bb93fed`; interactive desktop tray UI walkthrough, live interactive `notepad.exe` focus test, and Docker Desktop container-sweep check remain open below).** Depends on [Step 14](controller-step-14.md) (Owner Web Dashboard) and the owner-priority Worker foundations from [Step 5](controller-step-5.md), [Step 6](controller-step-6.md), and [Step 13](controller-step-13.md). This is the second of three plans delivering **Phase 5 (Beta)** in the [roadmap](../roadmap.md); [Step 16](controller-step-16.md) completes the guided installer, onboarding, benchmarks, and beta release gate.

**Toolchain decision (verified on Windows AMD64 host).** `cargo`/`rustc` and `gcc` are **not installed** on this host, while `go 1.27.5 windows/amd64` and `golang.org/x/sys v0.41.0` are already in `go.mod`. Rather than blocking Phase 5 on a Rust/Tauri/WebView2 toolchain, Step 15 implements a **zero-CGO, pure-Go native Windows system tray application** (`cmd/fabric-tray` + `apps/tray/`) using Win32 `Shell_NotifyIconW` (`shell32.dll`, `user32.dll`, `gdi32.dll`, `kernel32.dll`), compiling cleanly with `CGO_ENABLED=0 go build -ldflags="-H=windowsgui" ./cmd/fabric-tray` into a standalone zero-dependency binary (`17,303,040` bytes on disk because `internal/execution` transitively links `grpc`/`protobuf`; measured idle `WorkingSet` RSS **`16.2 MiB`**, `Private` **`46.48 MiB`**, CPU `0.047 s`). The local Worker control protocol (`internal/localcontrol/`) is file/IPC-based and shell-agnostic, so a future Tauri or macOS MenuBar shell can adopt the exact same local contract without Worker changes.

**Scope guardrails (per [product.md](../product.md), [architecture.md](../architecture.md), and [CLAUDE.md](../../CLAUDE.md)).**
- **100% offline owner authority:** local status inspection, local admission pause/resume, activity policy edits, and immediate emergency stop (`worker stop` parity) MUST work locally even when the Controller is unreachable, crashed, or network-partitioned.
- **Strict privacy boundary (zero content capture):** activity and optional app-exclusion detection collect ONLY elapsed time since last OS input (`GetLastInputInfo`) and, when explicitly configured by the owner, the foreground process **executable basename** (e.g., `cyberpunk2077.exe`, `obs64.exe`). Never capture keystrokes, mouse coordinates, clipboard contents, window titles, or screenshots.
- **Owner-only local ACLs:** all local status, policy, and control files in `FABRIC_WORKER_STATE` use the existing `internal/localstate/` owner + SYSTEM Windows DACL protections and atomic temp-write + flush + rename (`localstate.Write`). Never open a network listener for tray control.
- **Fail-closed safety:** malformed or unreadable local `policy.json` never loosens admission; the Worker falls back to blocked/safe mode and surfaces a clear local error in `status.json` and the tray tooltip/menu.

**Goal.** Put one-click owner control in the Windows system tray so the PC owner can see live local Worker status at a glance, pause/resume job admission, adjust idle/quiet-hours/app-exclusion rules, jump to the local Owner Dashboard, and trigger an immediate offline-capable emergency stop at any time.

**First milestone.** Run `worker.exe start` and `fabric-tray.exe` on Windows 11, observe the tray icon change live across `IDLE/READY` -> `RUNNING (batch J<n>)` -> `PAUSED (local)` -> `BLOCKED (activity or app rule)`, trigger one-click **Pause Admission** and **Resume Admission**, then disconnect/stop the Controller and trigger one-click **Emergency Stop** from the tray to verify immediate local process/container termination (`< 2s`) and confirmed `STOPPED` status while offline.

## 15.1 Define local Worker status, control, and policy contract (`ADR-012`)

- [x] Draft `ADR-012` (`docs/adr/0012-desktop-tray-and-local-owner-control.md`) covering pure-Go Win32 `Shell_NotifyIconW`, owner-ACL-protected state files (`status.json`, `pause`, `stop`, `policy.json` with `cooldown_seconds`), stale-PID/freshness checks, fail-closed `policy.json` hot-reload, strict zero-content-capture privacy boundary, and optional Dashboard loopback integration.

**Exit check.** Passed: `ADR-012` added and `tests/contracts/validate_step1.py` passed (`342` local Markdown links valid; zero `proto/`, `api/v1/openapi.yaml`, or schema `8` changes).

## 15.2 Implement `internal/localcontrol/` and Worker live status/policy loop

- [x] Created `internal/localcontrol/` (`control.go`, `proc_windows.go`, `proc_other.go`, `control_test.go`) with:
  - Atomic bounded `StatusSnapshot` writer/reader (`status.json`), `FILE_SHARE_DELETE` shared reads on Windows (eliminating `MoveFileEx` `Access is denied` races under concurrent Tray/CLI/Dashboard polling), stale-PID liveness (`OpenProcess` + `WaitForSingleObject(0)` + `GetExitCodeProcess == STILL_ACTIVE`) and `> 5s` freshness check -> `OFFLINE` (preserving `STOPPED_EMERGENCY` when `stop` marker exists).
  - Strict `LocalPolicy` validator & atomic persistence (`policy.json`, `<= 8 KiB`, `idle_only`, `idle_threshold_seconds`, optional `cooldown_seconds`, `quiet_hours`, `blocked_executables` matching `^[a-z0-9][a-z0-9._-]{0,63}\.exe$`).
  - `PauseMarker` (`SetPaused` / `ClearPaused` / `ReadPause` failing closed on corrupt markers) and unified `TriggerEmergencyStop` (always writes `stop` before running optional owned-service container sweeper).
- [x] Extended `internal/policy/` (`local.go`, `idle.go`, `local_test.go`) with quiet-hours evaluation (including overnight wraparound), foreground executable basename matching, and lock-safe hot-reloadable `IdleGate.SetPolicy` / `Config`.
- [x] Added `internal/telemetry/foreground.go`, `foreground_windows.go`, `foreground_other.go` using strictly `GetForegroundWindow` -> `GetWindowThreadProcessId` -> `OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION)` -> `QueryFullProcessImageNameW` -> lowercased `filepath.Base`.
- [x] Integrated `internal/localcontrol/` into `internal/worker/localcontrol.go`, `internal/worker/worker.go`, `internal/worker/container.go`, `internal/worker/service.go`, and `cmd/worker/main.go` (`worker status [--json]`, `worker pause [--no-checkpoint] [--reason <text>]`, `worker resume`, `worker policy <show|set|reset>`).

**Exit check.** Passed: `internal/localcontrol`, `internal/policy`, `internal/telemetry`, and `internal/worker` (`TestLocalPausePolicyHotReloadAndPrivacy`: `197.8 ms` local pause reaction, quiet hours, blocked app with zero heartbeat/status leakage, malformed `policy.json` fail-closed `POLICY_ERROR` + `AVAILABILITY_BLOCKED`, offline emergency stop) all passed.

## 15.3 Implement pure-Go Windows System Tray (`apps/tray/` & `cmd/fabric-tray/`)

- [x] Implemented platform-neutral presentation, deterministic 32×32 BGRA + 1bpp AND-mask icon generator, menu builder, and action dispatcher in `apps/tray/` (`icons.go`, `presenter.go`, `presenter_test.go`).
- [x] Implemented zero-CGO native Win32 shell in `cmd/fabric-tray/` (`main.go`, `tray_windows.go`, `tray_other.go`, `main_test.go`, `tray_windows_test.go`): `Shell_NotifyIconW`, `TaskbarCreated` recovery, OS-locked UI thread (`runtime.LockOSThread()`), async background polling & menu action dispatch, `NIF_INFO` balloon notifications, single-instance named mutex in the logon session's `Local\` namespace (`Local\ComputeFabricTray-<state-hash>`, one tray per state directory per session), and clean non-Windows stub.

**Exit check.** Passed: `CGO_ENABLED=0 go build -ldflags="-H=windowsgui" ./cmd/fabric-tray` succeeded; `GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build ./...` succeeded; `apps/tray` and `cmd/fabric-tray` tests verified state/icon/tooltip mapping, Win32 AMD64 struct sizes (`NOTIFYICONDATAW=976`, `WNDCLASSEXW=80`, `MSG=48`, `ICONINFO=32`), and real Windows single-instance mutex exclusion.

## 15.4 Optional local policy panel integration with Dashboard (`127.0.0.1`)

- [x] Added optional `--worker-state` / `FABRIC_WORKER_STATE` integration in `cmd/fabric-dashboard/main.go`, `internal/dashboard/local_worker.go`, `internal/dashboard/server.go`, and `apps/dashboard/src/components/LocalWorkerPanel.tsx` (`GET /api/local-worker/status`, `POST /api/local-worker/policy`, `POST /api/local-worker/pause`, `POST /api/local-worker/stop`), strictly behind Step 14's exact `Host`, launch-token session cookie, `Origin`/`Sec-Fetch-Site`, and `X-Fabric-CSRF` checks. Cleanly returns `404 LOCAL_WORKER_DISABLED` and omits the panel when unset.

**Exit check.** Passed: `internal/dashboard` tests (`TestLocalWorkerRoutesDisabledByDefault`, `TestLocalWorkerRoutesAuthCSRFAndActions`), `apps/dashboard` (`typecheck`, `18/18` Vitest tests, Vite build), and live loopback BFF smoke test (`401` unauthenticated, `200` authenticated `local_worker_enabled=true` -> `STOPPED_EMERGENCY`) passed.

## 15.5 Live Windows runtime & offline fault verification

- [x] Verified live against a disposable local PostgreSQL 17.5 cluster (`postgres.exe` started directly, deleted cleanly after run) with `controller.exe`, `worker.exe`, `fabric.exe`, `batch.exe`, `fabric-tray.exe`, and `fabric-dashboard.exe` on Windows 11 AMD64:
  - `worker.exe enroll` (`W1`), `worker.exe start`, `worker.exe status --json` -> `READY` / `CONNECTED` / `live=true`; zero secrets in `status.json`.
  - `icacls` confirmed strictly `NT AUTHORITY\SYSTEM` + current owner (`CINAR\ernos`) on `worker-state`, `status.json`, `policy.json`, `pause`, and `stop`.
  - `fabric-tray.exe` launched cleanly (`RSS=16.2 MiB`, `Private=46.48 MiB`, `CPU=0.047 s`); second launch exited with code `0` leaving exactly `1` running `fabric-tray` process.
  - Offline CLI `worker policy set` / `show` / `reset` hot-reloaded live in `status.json` (`source=policy.json thresh=600s cooldown=3s quiet=1 blocked=1`); zero leak of `nonexistentgame999.exe`.
  - Live `batch 50000` (`J1`/`A1`): transitioned `READY` -> `BUSY` -> `worker pause` reached `PAUSED_LOCAL` in **`304 ms`** (earlier run **`188.1 ms`**) -> cooperative checkpoint `C1` (`2911/50000`, `PAUSED`, `OWNER_ACTIVITY`) -> `worker resume` -> `A2` `JOB_STATE_SUCCEEDED` (`elapsed_ms=5734`).
  - Live offline emergency stop (`J2`/`A3`): killed `controller.exe` mid-run, invoked `worker stop`; Job Object terminated `batch.exe` (`elapsed_ms=188`, earlier run **`62 ms`**), saved pending result durably, exited `worker.exe` in `2085.5 ms` (final dead-Controller gRPC drain), persisted `STOPPED_EMERGENCY` (`stop_marker=True`), `0` residual `batch.exe` processes.
  - Static privacy API audit returned zero hits for `SetWindowsHookEx`, `GetWindowText`, `OpenClipboard`, `GetClipboardData`, `BitBlt`, `PrintWindow`, `GetAsyncKeyState`, `GetKeyState`, or `RegisterRawInput` (only `procGetCursorPos` inside `tray_windows.go` for right-click menu placement).
  - **Honest unverified items (non-interactive session):** right-clicking the live taskbar icon menu visually, interactive balloon toast observation, interactive `notepad.exe` window-focus test against real `GetForegroundWindow`, and live Docker Desktop managed service container teardown during `worker stop` (Docker Desktop daemon was stopped during verification) were not exercised interactively. Note also: Oracle ARM64 Controller requires **no redeploy** because `proto/`, `api/v1/openapi.yaml`, and PostgreSQL schema `8` are unchanged (`:step14` remains compatible).

**Exit check.** Passed for automated unit, fault, cross-platform build, contract, dashboard, and non-interactive live Windows runtime checks.

## 15.6 Acceptance and verification

| Acceptance case | Passing evidence |
| --- | --- |
| `TrayBuildAndSingleInstance` | **Passed:** `CGO_ENABLED=0 go build -ldflags="-H=windowsgui" ./cmd/fabric-tray` succeeded without Rust/GCC; live second launch exited `0` with `1` process via the per-session mutex; `TestSingleInstanceMutexAndNotifyIconLayout` passed |
| `LocalPauseAndPolicyHotReload` | **Passed:** `TestLocalPausePolicyHotReloadAndPrivacy` (`197.8 ms` pause reaction; malformed JSON -> `POLICY_ERROR` + `AVAILABILITY_BLOCKED`); live `batch 50000` `worker pause` reached `PAUSED_LOCAL` in `304 ms` (`188.1 ms` prior run), checkpointed `C1`, resumed to `SUCCEEDED`; offline `worker policy set/reset` reloaded live |
| `OfflineEmergencyStop` | **Passed (CPU Job Object; Docker Desktop stopped):** live killed Controller mid-`batch 50000`, `worker stop` killed Job Object tree in `188 ms` (`62 ms` prior run), persisted `STOPPED_EMERGENCY`, `0` residual processes; mocked sweeper verified in `internal/localcontrol`, `apps/tray`, and `internal/dashboard` |
| `PrivacyAndNoContentCapture` | **Passed:** static API audit zero forbidden API hits; unit + live tests confirmed blocked executable names never appear in `status.json`, logs, or Controller heartbeats |
| `StaleWorkerDetectionAndACL` | **Passed:** `TestStatusFreshnessAndDeadPID` verified stale `> 5s` and dead PID -> `OFFLINE` (preserving `STOPPED_EMERGENCY` when `stop` marker exists); live `icacls` verified strictly `NT AUTHORITY\SYSTEM` + current owner on `status.json`, `policy.json`, `pause`, `stop` |

### Verified Windows AMD64 binary SHA-256 checksums

| Binary | Size (bytes) | SHA-256 |
| --- | --- | --- |
| `batch.exe` | 5,257,216 | `21ab9f7c2db07d4f547a9a608751bb114d9f64904c87c42790cac088bc891010` |
| `controller.exe` | 27,302,912 | `a25f1fa8a94f3ffd3c4d2450c93b70792a56ada39c94416f545f091446d97af4` |
| `fabric-dashboard.exe` | 21,395,456 | `abc6999f4ed1f7aae0d4ea00b5991c668f999f90c70c0c194f52d74150445050` |
| `fabric-tray.exe` (`CGO_ENABLED=0 -ldflags="-H=windowsgui"`) | 17,303,040 | `e2dae9759793e7255c944ae310fc3a9e97a6e73e4f4fca9830f710de7f3a8215` |
| `fabric.exe` | 18,950,656 | `15bafa8710f4b4e50135f95f16e79a43df72022fee8e16754bcb955f082b7b0d` |
| `sum.exe` | 2,733,056 | `bb0c0b6a23668212c7b995ee745e5839e8331172d45870b0e43a25346da080ac` |
| `worker.exe` | 21,107,712 | `c81bdfbd908e05e1b32c59dbcfe6fac63be298e591265c1bacbf54786328a5b8` |

### Command results

- `gofmt -l` (touched packages): clean
- `go build ./...`: exit `0`
- `CGO_ENABLED=0 go build -ldflags="-H=windowsgui" ./cmd/fabric-tray`: exit `0`
- `GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build ./...`: exit `0`
- `go vet ./...`: exit `0`
- `go test ./...`: exit `0` (PG integration tests skipped when `FABRIC_TEST_DATABASE_URL` unset; `internal/store`, `internal/scheduler`, `internal/transport`, `cmd/controller` unchanged in Step 15)
- `apps/dashboard`: `npm run typecheck`, `npm run test` (`18/18` passed), `npm run build` (`302.64 kB` JS / `11.02 kB` CSS)
- `tests/contracts/validate_step1.py`: exit `0` (`135` HTTP examples, `57` textproto examples, `15` RPCs, `342` local Markdown links)

### Review fixes after `bb93fed`

The Step 15 review (REQUEST_CHANGES) found one critical and three major defects, fixed with regression tests:

- **C1, idle-only silently disabled:** `policy.json` `idle_only`, `idle_threshold_seconds`, and `cooldown_seconds` are optional overrides; omitted fields keep the Worker's startup values. The tray, `worker policy set`, and the Dashboard write only fields the owner changed and never write `idle_only` without an explicit choice. Tests: `TestPolicyEditsKeepStartupIdleOnly` (tray quiet hours, threshold preset, and Edit `policy.json`; CLI read-modify-write; Dashboard save; Worker reload keeps idle-only on), `TestPolicySetKeepsStartupIdleOnly`, `TestQuickEditsNeverWriteIdleOnly`, `TestLocalWorkerPolicyKeepsStartupIdleOnly`, and a Vitest case.
- **M1, executable names in `status.json`:** policy errors name the field and index only, and file errors and every UI-facing error field drop absolute paths. Tests: `TestInvalidPolicyNeverLeaksIntoStatus` (whole raw `status.json` checked for `secretgame` and the state path), `TestPolicyErrorsNeverEchoValues`, `TestLocalWorkerErrorsOmitPaths`.
- **M2, unconfirmed emergency stop:** readers report `STOPPING_EMERGENCY` (`stop_confirmed: false`) until the Worker process exits or writes its final `STOPPED_EMERGENCY` snapshot with no active job; the tray and Dashboard say "Emergency stop requested; waiting for worker exit" when the bounded wait ends first. Tests: `TestEmergencyStopConfirmationIsTruthful`, `TestStatusSnapshotConfirmsStopOnlyOnExit`, `TestEmergencyStopReportsPendingUntilWorkerConfirms`, `TestStatusReportsPendingEmergencyStop`.
- **M3, runtime `idle_only` bypassed the `ALWAYS_ON` rule:** the service supervisor reads the live idle-only setting and stops refused services even while the Controller is unreachable. Tests: `TestWorkerPolicyIdleOnlyReachesServiceSupervisor`, `TestRuntimeIdleOnlyStopsAlwaysOnServices`.
- **Minor:** explicit tray Pause/Resume and Idle-Only On/Off actions, UTF-8 BOM tolerance, future-dated `updated_at` treated as stale, strict Content-Type on `POST /api/local-worker/policy`, tray `WM_COMMAND` handler removed and nil guard added, and ADR-012 now documents foreground-guard fail-open, the per-session mutex, and the job-only scope of local pause.

**Evidence (2026-12-30, Windows 11 Pro AMD64, automated only):**
- `gofmt -l .` is empty.
- `go build ./...` and `go vet ./...` pass on Windows and on a `linux/amd64` (`CGO_ENABLED=0`) cross-build.
- The tray builds with `CGO_ENABLED=0 -H=windowsgui` to `17,319,936` bytes.
- Scoped `go test` passes for `internal/localcontrol`, `internal/policy`, `internal/telemetry`, `internal/dashboard`, `apps/tray`, `internal/worker`, `cmd/...` and `integrations/mcp`.
- `apps/dashboard` passes `typecheck`, Vitest `19/19` and `build`; the embedded `dist/` is byte-identical to a fresh build.
- `validate_step1.py` reports `342` links.
- Live Windows runtime checks were not re-run for these fixes.

- [x] Run `gofmt -l .`, `go build ./...`, `go vet ./...`, `go test ./...`, `tests/contracts/validate_step1.py`, and Windows runtime verification.
- [x] Update [worker-local.md](../worker-local.md), [README.md](../../README.md), and [roadmap.md](../roadmap.md) with Step 15 tray and local-control verification records.

**Completion.** Owners have zero-dependency native desktop tray visibility and guaranteed offline-capable local priority controls on Windows. [Step 16](controller-step-16.md) packages the full stack into a guided installer, captures reproducible Beta benchmarks, documents macOS client/prototype status, and establishes the honest Beta release gate.
