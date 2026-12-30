# Step 16 · Guided Installer, Onboarding, Benchmarks, and Beta Readiness

**Status — Completed (2026-12-30, implementation commit `dc579a8`; Tier 2 hardware/interactive trials and Tier 3 external 20-tester beta gates remain explicitly open below).** Depends on [Step 14](controller-step-14.md) (Owner Web Dashboard) and [Step 15](controller-step-15.md) (Desktop Tray & Local Owner Controls). This is the final plan of **Phase 5 (Beta)** in the [roadmap](../roadmap.md), turning the verified Compute Fabric binaries into a reproducible, easy-to-onboard Beta package with measured performance baselines, honest platform compatibility records, and a clear release gate.

**Scope guardrails (per [roadmap.md](../roadmap.md), [product.md](../product.md), and [CLAUDE.md](../../CLAUDE.md)).**
- **Standard-user, reversible installation:** installers run under a standard non-elevated Windows user account (installing to `%LOCALAPPDATA%\ComputeFabric\`), never require admin/SYSTEM takeover for basic onboarding, write private tokens/identities with owner-only ACLs, and provide a clean uninstaller.
- **No unverified hardware claims:** physical NVIDIA RTX GPU execution & VRAM-release measurements ([Step 5](controller-step-5.md)), Docker Desktop WSL2 concurrent `go-test` + service execution ([Step 13](controller-step-13.md)), native macOS Worker execution, and the 20-tester external beta study remain explicitly tracked and visibly marked open until executed on real target hardware/testers.
- **Measured vs simulated honesty:** every benchmark report records exact host OS, architecture, CPU/RAM/GPU, Go version, Git commit SHA, and whether each check was measured live (local/Oracle) or simulated.

**Goal.** Make first-time setup reliably meet the [roadmap](../roadmap.md) targets (**`< 5 min` Worker enrollment**, **`< 10 min` first remote job**), publish reproducible release packaging and benchmark tooling, verify macOS client/dashboard cross-compilation and document macOS Worker prototype boundaries, and complete all software/security/owner-priority Beta release gates.

**First milestone.** Start from a clean Windows user directory with only the Step 16 release bundle and a Controller URL + CA + tokens, run the guided setup (`install-windows.ps1` + `fabric init`), enroll a Worker and run the built-in remote smoke job (`sum` + `batch` checkpoint/resume) in under 10 minutes wall-clock time, then run the reproducible benchmark suite to generate a signed-commit Markdown/JSON report.

## 16.1 Reproducible release packaging (`deploy/release/`)

- [x] Add reproducible build scripts (`deploy/release/build-release.ps1` for Windows host and `deploy/release/build-release.sh` for Linux/CI) that build from a clean Git revision with `-trimpath -buildvcs=true` and `CGO_ENABLED=0`, embedding version/commit/date metadata via `-ldflags`:
  - **Windows AMD64 bundle** (`compute-fabric-<ver>-windows-amd64.zip`): `fabric.exe`, `worker.exe`, `fabric-mcp.exe`, `fabric-dashboard.exe` (with embedded Vite SPA), `fabric-tray.exe` (`-H=windowsgui`), `sum.exe`, `batch.exe`, `inventory.exe`, `gpu_demo.exe`, `watchdog` (`linux/amd64` static ELF for Docker WSL2 `go-test`), plus `install-windows.ps1` and `uninstall-windows.ps1`.
  - **Linux ARM64 & AMD64 bundles** (`compute-fabric-<ver>-linux-{arm64,amd64}.tar.gz`): `controller`, `worker`, `fabric`, `fabric-mcp`, `fabric-dashboard`, `watchdog`, `service_demo`, plus `install-linux.sh`.
  - **macOS ARM64 & AMD64 client bundles** (`compute-fabric-<ver>-darwin-{arm64,amd64}.tar.gz`): `fabric`, `fabric-mcp`, `fabric-dashboard` (client + MCP + web dashboard verified via cross-compile; Worker omitted or explicitly labeled experimental prototype — see 16.4).
- [x] Emit deterministic `SHA256SUMS.txt` and `release-manifest.json` (Git revision, Go version, Node version, target triples, binary SHA-256 digests) and verify archive checksum validation in an automated test.

**Exit check.** Passed on Windows AMD64 from clean commit `dc579a8`: all 5 release archives built with `CGO_ENABLED=0 -trimpath -buildvcs=true` (zero `-dirty` flag), `watchdog` (`linux/amd64`) matched bit-for-bit across the Windows and Linux bundles, and `SHA256SUMS.txt` passed both bundler self-verification and `go test ./tests/release`.

## 16.2 Guided onboarding (`fabric init`) and installers (`deploy/installer/`)

- [x] Add `fabric init` subcommand in `cmd/fabric/` (plus `deploy/installer/install-windows.ps1`, `deploy/installer/uninstall-windows.ps1`, `deploy/installer/install-linux.sh`, and `deploy/installer/uninstall-linux.sh`) guiding a new owner through two clean flows:
  1. **Owner Client + Dashboard Setup (`fabric init client`):**
     - Prompts for Controller HTTPS URL and CA certificate path, prints the CA's SHA-256 fingerprint for owner verification, and tests HTTPS trust against the Controller.
     - Reads the owner bearer token from hidden stdin (never CLI flags, never echoed) and stores it in ACL-protected `%LOCALAPPDATA%\ComputeFabric\cli\token` (or `$XDG_CONFIG_HOME/ComputeFabric/cli/token` with `0600`).
     - Writes a clean non-secret client profile (`client.json`: Controller URL, CA path, token file path) so subsequent `fabric` and `fabric-dashboard` invocations work without re-exporting environment variables.
     - Verifies live auth (`GET /v1/devices`) and offers an optional smoke-test run (`sum 1 100`).
  2. **Worker Enrollment Wizard (`fabric init worker` / `install-windows.ps1`):**
     - Checks host prerequisites (Windows user session, available CPU/RAM, installed executables, optional Docker Desktop/WSL2 availability, optional NVIDIA driver/NVML presence — clearly reporting what is ready vs optional).
     - Prompts for device display name and owner policy preset: **Personal PC (`idle-only`, 5m idle threshold — default)** vs **Dedicated Server (`always-on`)**.
     - Reads the single-use 43-char enrollment token via hidden stdin, invokes `worker enroll`, verifies certificate persistence, starts `worker` + `fabric-tray`, and polls until the Worker reports `READY` on the Controller.
     - Optionally creates per-user Start Menu shortcuts and opt-in user-logon startup entries (standard user Registry Run key or non-elevated user Scheduled Task for `fabric-tray.exe` and `fabric-dashboard.exe`; never installs silent background elevation).
     - Prints wall-clock enrollment elapsed time and next steps (Dashboard URL + sample job command).
- [x] Implement clean `deploy/installer/uninstall-windows.ps1`:
  - Invokes `worker stop`, stops `fabric-tray` and `fabric-dashboard`, removes user shortcuts and logon entries, removes installed binaries, and asks explicit confirmation before deleting `%LOCALAPPDATA%\ComputeFabric` identities/state.

**Exit check.** Passed live on Windows 11 AMD64: clean-directory install (`1.98 s`) + Worker enrollment (`4.91 s` total, `worker enroll` `640 ms`, `READY` in `2.03 s`) + client auth & remote smoke job `J1 sum 1 100 -> 5050` (`6.53 s` total, well under `< 5 min` / `< 10 min`). `fabric devices` succeeded via `client.json` alone with zero secret leakage; `icacls` confirmed strictly `NT AUTHORITY\SYSTEM` + current owner; `uninstall-windows.ps1` removed all `12` installed files, manifest, Start Menu shortcuts, and `HKCU\...\Run` entry while preserving unrelated `keep-me.txt` and `worker-state\identity.json`.

## 16.3 Reproducible benchmark harness (`tests/benchmarks/` & `cmd/fabric-bench`)

- [x] Build a reproducible benchmark runner (`cmd/fabric-bench`) capturing every engineering metric required by [roadmap.md](../roadmap.md):

| Metric | Measurement method | Target / Reference |
| --- | --- | --- |
| Worker enrollment & first job time | Timed clean-directory onboarding run (`install-windows.ps1` + `fabric init`) | `< 5 min` enroll, `< 10 min` first job |
| Local activity admission block latency | Simulated/measured input event -> `status.json` & Worker admission `BLOCKED` | `< 2 s` |
| CPU `sum` end-to-end & queue latency | `N=10` sequential jobs against local Controller + Windows Worker (p50/p95) | Baseline recorded |
| 10,000-record `batch` checkpoint & resume | Run `batch 10000`, trigger mid-run pause (`CHECKPOINTING` -> `PAUSED`), resume, verify `0` missing / `0` duplicate records, record checkpoint duration | `100%` exact integrity; duration recorded |
| Worker & Tray idle overhead | Sample `worker.exe` and `fabric-tray.exe` CPU % and RSS MiB over 60s idle window | Low background footprint recorded |
| Private service startup & restart latency | Deploy `service-demo`, time `PENDING -> HEALTHY`, kill container, time recovery to `HEALTHY` (when Docker active) | Baseline recorded (or explicitly skipped if Docker stopped) |
| GPU `gpu_demo` & VRAM-release latency | Run opt-in CUDA workload + owner-activity release check on NVIDIA NVML host | Auto-skips with `HARDWARE_UNAVAILABLE: no NVIDIA NVML device` on non-NVIDIA hosts |

- [x] Output both machine-readable JSON ([phase5-baseline.json](../benchmarks/phase5-baseline.json)) and a concise human-readable Markdown report ([phase5-baseline.md](../benchmarks/phase5-baseline.md)) stamped with Git commit, Go version, host hardware, and measured-vs-simulated tags.

**Exit check.** Passed against disposable local PostgreSQL 17.5 + Windows AMD64 Worker + `fabric-tray.exe` (`dc579a8`): `PAUSED_LOCAL` in `174.26 ms`, `sum` p50 `2072.21 ms` / p95 `2108.90 ms`, `10,000`-record `batch` `0` missing / `0` duplicate / `0` corrupt (`digest_matched=true`; deterministic `@5000` barrier pause `26.36 ms` + resume `567.88 ms`), `60 s` idle overhead (`worker` `21.49 MiB` avg RSS / `0.010%` host CPU; `fabric-tray` `56.59 MiB` avg RSS / `0.002%` host CPU), honest `SKIPPED_DOCKER_UNAVAILABLE` and `HARDWARE_UNAVAILABLE: no NVIDIA NVML device detected on this host`.

## 16.4 macOS client support and Worker prototype assessment

- [x] Verify clean cross-compilation of macOS client, MCP server, and loopback Dashboard binaries (`GOOS=darwin GOARCH=arm64` and `amd64`, `CGO_ENABLED=0`) as part of `deploy/release/`:
  - Confirm `fabric`, `fabric-mcp`, and `fabric-dashboard` have zero Windows-only dependencies and store state cleanly under `~/Library/Application Support/ComputeFabric/` (`localstate.Directory` via `os.UserConfigDir()`).
- [x] Document the **macOS Prototype & Platform Compatibility Matrix** cleanly in [quickstart.md](../quickstart.md) and [worker-local.md](../worker-local.md):
  - **macOS Client / MCP / Dashboard (`darwin/arm64`, `darwin/amd64`):** cross-compiled and included in release bundles; hardware smoke test on a physical Mac remains tracked as open until executed.
  - **macOS Worker (`darwin`):** explicitly documented as **prototype / blocked for job execution** (requires a macOS `launchd`/process-group supervisor replacing Windows Job Objects, `IOHIDSystem` `HIDIdleTime` activity probe, and container runtime/Apple Virtualization or Colima/Docker validation). Do not claim unverified macOS Worker execution.
  - **Linux Worker (`linux/amd64`, `linux/arm64`):** private Docker services (`service-demo`) verified live on Oracle ARM64; native job process runner (`runner_other.go`) remains explicitly documented as pending cgroup/process-group supervisor work.

**Exit check.** Passed: `windows/amd64`, `linux/amd64`, `linux/arm64`, `darwin/arm64`, and `darwin/amd64` `CGO_ENABLED=0` builds all exited `0` with zero errors.

## 16.5 Documentation polish and Beta release gate

- [x] Author a concise, end-to-end [quickstart.md](../quickstart.md) walking a new user through:
  1. Prerequisites and release bundle checksum verification (`SHA256SUMS.txt`).
  2. Controller deployment (local or Oracle VPS reference pointing to [controller-local.md](../controller-local.md) and [controller-oracle.md](../controller-oracle.md)).
  3. Guided Worker enrollment (`install-windows.ps1` / `fabric init`) and Tray setup.
  4. First remote job (`sum` + `batch` checkpoint/resume) and opening the Owner Web Dashboard (`http://127.0.0.1:18080`).
  5. Optional coding-agent MCP setup ([agent-client.md](../agent-client.md)) and private services ([worker-local.md](../worker-local.md)).
- [x] Update [README.md](../../README.md), [interfaces.md](../interfaces.md), and [roadmap.md](../roadmap.md) so project status, CLI commands, Dashboard, Tray, and Quickstart links are completely up to date and consistent.
- [x] Publish an explicit **3-tier Beta Release Gate Checklist** below (and in [roadmap.md](../roadmap.md)) and add [beta-feedback.md](../templates/beta-feedback.md).

**Exit check.** Passed: all Tier 1 software/security/owner-priority gates passed with recorded evidence; Tier 2 hardware/interactive trials and Tier 3 external 20-tester beta gates remain visibly open without overstated claims.

### 3-Tier Beta Release Gate Checklist (2026-12-30, commit `dc579a8`)

1. **Tier 1 — Software, Security & Owner-Priority Gates (blocking for external beta invites): PASSED**
   - [x] `gofmt -l .` clean, `go build ./...`, `go vet ./...`, and `tests/contracts/validate_step1.py` passed (`135` HTTP examples, `57` textproto examples, `15` RPCs).
   - [x] Full `go test ./... -count=1` passed (including `apps/tray`, `cmd/*`, `integrations/mcp`, `internal/*`, `tests/faults`, `tests/release`).
   - [x] `apps/dashboard` passed `typecheck`, `19/19` Vitest tests, and Vite production build (`index-Dor7zlnu.css`, `index-uyGEoQgZ.js`).
   - [x] Disposable PostgreSQL 17.5 integration suite passed (`tests/integration` `90.888s`, `internal/store` `2.991s`, `cmd/controller` `2.023s`).
   - [x] Security & owner-priority controls verified: owner-only ACLs (`icacls`), non-secret `client.json` (unknown/secret fields rejected), zero token echo/CLI-flag exposure, Dashboard loopback/launch-token/CSRF boundary (Step 14), Tray privacy audit & offline emergency stop `< 2 s` (Step 15).
   - [x] Reproducible release bundles built from clean commit `dc579a8` (`CGO_ENABLED=0 -trimpath -buildvcs=true`) with verified `SHA256SUMS.txt`.
   - [x] Clean-directory onboarding timed at **`4.91 s`** Worker enrollment (`< 5 min`) and **`6.53 s`** first remote job (`< 10 min`), plus verified clean uninstall preserving unrelated user files.
2. **Tier 2 — Hardware-Gated & Interactive Open Trials: OPEN**
   - [ ] Physical NVIDIA RTX GPU Worker trial ([Step 5](controller-step-5.md)): real CUDA `gpu_demo`, physical OS input preemption, and measured VRAM-release latency within grace period.
   - [ ] Windows Docker Desktop WSL2 concurrent `go-test` + `service-demo` capacity-isolation trial ([Step 13](controller-step-13.md)).
   - [ ] Interactive Chrome visual click-through of the Owner Web Dashboard ([Step 14](controller-step-14.md)).
   - [ ] Interactive Windows taskbar menu walkthrough, balloon toast check, live `notepad.exe` `GetForegroundWindow` focus check, and live Docker Desktop container-sweep check on `worker stop` ([Step 15](controller-step-15.md)).
   - [ ] Physical macOS (`darwin/arm64`) smoke test for `fabric`, `fabric-mcp`, and `fabric-dashboard`.
3. **Tier 3 — External Beta Program Gate: OPEN**
   - [ ] Recruit **20 external testers** and record setup completion rate, time-to-first-job, 7-day repeat usage, owner-interruption trust, and concrete benefit using [beta-feedback.md](../templates/beta-feedback.md).
   - [ ] Resolve open non-code project decisions: final project name, domain, and open-source license (`Apache-2.0` vs `MIT`).

## 16.6 Acceptance and verification

| Acceptance case | Passing evidence |
| --- | --- |
| `ReproducibleReleaseBundle` | **Passed (`dc579a8`):** `deploy/release/build-release.ps1` built all 5 Windows/Linux/macOS archives (`CGO_ENABLED=0 -trimpath -buildvcs=true`, `git_dirty=false`) with verified `SHA256SUMS.txt` and `TestVerifyChecksumFile` (`FABRIC_RELEASE_DIR`) |
| `GuidedOnboardingTiming` | **Passed:** clean-dir `install-windows.ps1` (`1.98 s`) + `fabric init worker` (`4.91 s` total, `enroll` `640 ms`, `READY` `2.03 s`) + `fabric init client --smoke-test` (`6.53 s` total, `J1 sum 1 100 -> 5050`), owner+SYSTEM `icacls`, `client.json` zero secret leak, clean uninstall preserving `keep-me.txt` and `identity.json` |
| `BenchmarkBaselineReport` | **Passed:** [phase5-baseline.md](../benchmarks/phase5-baseline.md) / [phase5-baseline.json](../benchmarks/phase5-baseline.json) record `sum` p50 `2072.21 ms` / p95 `2108.90 ms`, `10,000`-record `batch` `0` missing / `0` dup / `0` corrupt (live `J12` `pause_hit=false` + deterministic `@5000` barrier `26.36 ms` pause / `567.88 ms` resume), `174.26 ms` local pause (`< 2 s`), `60 s` idle overhead (`worker` `21.49 MiB` / `0.010%` host CPU, `fabric-tray` `56.59 MiB` / `0.002%` host CPU), `SKIPPED_DOCKER_UNAVAILABLE`, and `HARDWARE_UNAVAILABLE` GPU skip |
| `CrossPlatformMatrixHonesty` | **Passed:** `darwin/arm64`, `darwin/amd64`, `linux/arm64`, `linux/amd64`, and `windows/amd64` `CGO_ENABLED=0` builds exited `0`; macOS Worker, Linux native job runner, physical NVIDIA RTX GPU, and WSL2 concurrent trials stay explicitly labeled blocked/open |
| `BetaSecurityAndOwnerPriorityGate` | **Passed (Tier 1):** `validate_step1.py`, full `go test ./...`, `apps/dashboard` (`19/19` Vitest), disposable PG17 integration (`tests/integration` `90.888s`, `internal/store` `2.991s`, `cmd/controller` `2.023s`), ACL checks, and zero-secret checks passed; Tier 2 hardware/interactive and Tier 3 20-tester beta gates remain visibly open |

### Release archive SHA-256 checksums (`0.5.0-beta.1`, commit `dc579a8de5b14b4aff89c7aafe26d4f0f61ad295`, `2026-12-30T20:26:40Z`)

| Archive | Size (bytes) | SHA-256 |
| --- | --- | --- |
| `compute-fabric-0.5.0-beta.1-darwin-amd64.tar.gz` | 16,686,241 | `ea7fa0e69d67b4c8594a2a83067c721a517fa0365fb00051a9875d08af4638d0` |
| `compute-fabric-0.5.0-beta.1-darwin-arm64.tar.gz` | 15,388,001 | `bbc4d05cdad6f57f8db5221bc35aa4442f851a9a1e17179c1f98378ab83110b8` |
| `compute-fabric-0.5.0-beta.1-linux-amd64.tar.gz` | 37,071,988 | `7be6aa3a2c489e9bce83292da7c35ac848a183fdde67eaaf6f38623462ff8eb5` |
| `compute-fabric-0.5.0-beta.1-linux-arm64.tar.gz` | 33,412,395 | `79f7a8f4b129e7f674642d0e00671698d1412e2187ce8e4d5058a0f56c65b8f3` |
| `compute-fabric-0.5.0-beta.1-windows-amd64.zip` | 41,327,624 | `c45af8eb44747598ff9fefd4e7f2bf9cae282893891def41da0b1aba75111f07` |

Key Windows AMD64 binaries in `compute-fabric-0.5.0-beta.1-windows-amd64.zip`: `fabric.exe` (`b3c274bc47935ae00c555dd89013dd92fe15ea48aa995a20928dcef0106ba873`), `worker.exe` (`fcd9b19f589ed403c3e9da5ddee73d885be834442979c8076dd9a4189afe5e46`), `fabric-mcp.exe` (`3baa18c29e5707ec024711b745f94d2578e6ea0ba6d00b749a1615fafb59efb4`), `fabric-dashboard.exe` (`b68b420e04ce14df65543bc594c430d76aa63bbe51f8ec3207c5026bfdd89109`), `fabric-tray.exe` (`e25361079bee3c32f919b5c6b04adfb1d0c711ff557211964992747c4f30bcb6`), `fabric-bench.exe` (`fd666425724b566e2dfe3e9381f4eb058fc81ca306597fcfc764bdeeaca84b5f`), and Linux `watchdog` (`b066bf827ff83e1b9a15ee7da764358a9734557fa3a4479630c864ab23898c3d`, bit-identical to the Linux AMD64 bundle).

### Honest notes

- Oracle ARM64 Controller requires **no redeploy** because Step 16 introduces zero `proto/`, `api/v1/openapi.yaml`, or PostgreSQL schema `8` changes (`:step14` remains compatible; `project-infinity` untouched).
- `deploy/release/build-release.sh` and `deploy/installer/{install,uninstall}-linux.sh` were written for POSIX/Linux hosts and not executed natively on this Windows host (PowerShell counterparts were executed end-to-end).

- [x] Run full repository verification (`gofmt -l .`, `go build ./...`, `go vet ./...`, `go test ./...`, `apps/dashboard` tests/build, `tests/contracts/validate_step1.py`, disposable PostgreSQL 17 integration suite, release bundle build + checksum check, timed onboarding run, and benchmark harness).
- [x] Record exact Git revision, binary SHA-256 digests, onboarding timings, and benchmark measurements in this plan's verification section and [roadmap.md](../roadmap.md).

**Completion.** Compute Fabric completes **Phase 5 (Beta)** software readiness with a secure Owner Web Dashboard, zero-dependency Windows Desktop Tray with offline emergency stop, guided `< 10 min` onboarding and release packaging, reproducible benchmarks, and a transparent Beta release gate ready for hardware GPU validation and external beta testers.
