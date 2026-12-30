# Step 16 · Guided Installer, Onboarding, Benchmarks, and Beta Readiness

**Status — Planned.** Depends on [Step 14](controller-step-14.md) (Owner Web Dashboard) and [Step 15](controller-step-15.md) (Desktop Tray & Local Owner Controls). This is the final plan of **Phase 5 (Beta)** in the [roadmap](../roadmap.md), turning the verified Compute Fabric binaries into a reproducible, easy-to-onboard Beta package with measured performance baselines, honest platform compatibility records, and a clear release gate.

**Scope guardrails (per [roadmap.md](../roadmap.md), [product.md](../product.md), and [CLAUDE.md](../../CLAUDE.md)).**
- **Standard-user, reversible installation:** installers run under a standard non-elevated Windows user account (installing to `%LOCALAPPDATA%\ComputeFabric\`), never require admin/SYSTEM takeover for basic onboarding, write private tokens/identities with owner-only ACLs, and provide a clean uninstaller.
- **No unverified hardware claims:** physical NVIDIA RTX GPU execution & VRAM-release measurements ([Step 5](controller-step-5.md)), Docker Desktop WSL2 concurrent `go-test` + service execution ([Step 13](controller-step-13.md)), native macOS Worker execution, and the 20-tester external beta study remain explicitly tracked and visibly marked open until executed on real target hardware/testers.
- **Measured vs simulated honesty:** every benchmark report records exact host OS, architecture, CPU/RAM/GPU, Go version, Git commit SHA, and whether each check was measured live (local/Oracle) or simulated.

**Goal.** Make first-time setup reliably meet the [roadmap](../roadmap.md) targets (**`< 5 min` Worker enrollment**, **`< 10 min` first remote job**), publish reproducible release packaging and benchmark tooling, verify macOS client/dashboard cross-compilation and document macOS Worker prototype boundaries, and complete all software/security/owner-priority Beta release gates.

**First milestone.** Start from a clean Windows user directory with only the Step 16 release bundle and a Controller URL + CA + tokens, run the guided setup (`install-windows.ps1` + `fabric init`), enroll a Worker and run the built-in remote smoke job (`sum` + `batch` checkpoint/resume) in under 10 minutes wall-clock time, then run the reproducible benchmark suite to generate a signed-commit Markdown/JSON report.

## 16.1 Reproducible release packaging (`deploy/release/`)

- [ ] Add reproducible build scripts (`deploy/release/build-release.ps1` for Windows host and `deploy/release/build-release.sh` for Linux/CI) that build from a clean Git revision with `-trimpath -buildvcs=true` and `CGO_ENABLED=0`, embedding version/commit/date metadata via `-ldflags`:
  - **Windows AMD64 bundle** (`compute-fabric-<ver>-windows-amd64.zip`): `fabric.exe`, `worker.exe`, `fabric-mcp.exe`, `fabric-dashboard.exe` (with embedded Vite SPA), `fabric-tray.exe` (`-H=windowsgui`), `sum.exe`, `batch.exe`, `inventory.exe`, `gpu_demo.exe`, `watchdog` (`linux/amd64` static ELF for Docker WSL2 `go-test`), plus `install-windows.ps1` and `uninstall-windows.ps1`.
  - **Linux ARM64 & AMD64 bundles** (`compute-fabric-<ver>-linux-{arm64,amd64}.tar.gz`): `controller`, `worker`, `fabric`, `fabric-mcp`, `fabric-dashboard`, `watchdog`, `service_demo`, plus `install-linux.sh`.
  - **macOS ARM64 & AMD64 client bundles** (`compute-fabric-<ver>-darwin-{arm64,amd64}.tar.gz`): `fabric`, `fabric-mcp`, `fabric-dashboard` (client + MCP + web dashboard verified via cross-compile; Worker omitted or explicitly labeled experimental prototype — see 16.4).
- [ ] Emit deterministic `SHA256SUMS.txt` and `release-manifest.json` (Git revision, Go version, Node version, target triples, binary SHA-256 digests) and verify archive checksum validation in an automated test.

**Exit check.** `deploy/release/build-release.ps1` produces all target bundles cleanly on the Windows AMD64 host with verified `SHA256SUMS.txt` and zero dirty/untracked artifacts leaked into the repo.

## 16.2 Guided onboarding (`fabric init`) and installers (`deploy/installer/`)

- [ ] Add `fabric init` subcommand in `cmd/fabric/` (plus `deploy/installer/install-windows.ps1`, `deploy/installer/uninstall-windows.ps1`, and `deploy/installer/install-linux.sh`) guiding a new owner through two clean flows:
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
- [ ] Implement clean `deploy/installer/uninstall-windows.ps1`:
  - Invokes `worker stop`, stops `fabric-tray` and `fabric-dashboard`, removes user shortcuts and logon entries, removes installed binaries, and asks explicit confirmation before deleting `%LOCALAPPDATA%\ComputeFabric` identities/state.

**Exit check.** Timed clean-directory walkthrough on Windows AMD64 completes Worker enrollment in `< 5 min` and first remote job (`sum` + `batch` checkpoint/resume) in `< 10 min`, verified by automated CLI tests (`cmd/fabric/*_test.go`) and a live timed onboarding log.

## 16.3 Reproducible benchmark harness (`tests/benchmarks/` & `cmd/fabric-bench`)

- [ ] Build a reproducible benchmark runner (`cmd/fabric-bench` or `tests/benchmarks/`) capturing every engineering metric required by [roadmap.md](../roadmap.md):

| Metric | Measurement method | Target / Reference |
| --- | --- | --- |
| Worker enrollment & first job time | Timed clean-directory onboarding run (`install-windows.ps1` + `fabric init`) | `< 5 min` enroll, `< 10 min` first job |
| Local activity admission block latency | Simulated/measured input event -> `status.json` & Worker admission `BLOCKED` | `< 2 s` |
| CPU `sum` end-to-end & queue latency | `N=10` sequential jobs against local Controller + Windows Worker (p50/p95) | Baseline recorded |
| 10,000-record `batch` checkpoint & resume | Run `batch 10000`, trigger mid-run pause (`CHECKPOINTING` -> `PAUSED`), resume, verify `0` missing / `0` duplicate records, record checkpoint duration | `100%` exact integrity; duration recorded |
| Worker & Tray idle overhead | Sample `worker.exe` and `fabric-tray.exe` CPU % and RSS MiB over 60s idle window | Low background footprint recorded |
| Private service startup & restart latency | Deploy `service-demo`, time `PENDING -> HEALTHY`, kill container, time recovery to `HEALTHY` (when Docker active) | Baseline recorded (or explicitly skipped if Docker stopped) |
| GPU `gpu_demo` & VRAM-release latency | Run opt-in CUDA workload + owner-activity release check on NVIDIA NVML host | Auto-skips with `HARDWARE_UNAVAILABLE: no NVIDIA NVML device` on non-NVIDIA hosts |

- [ ] Output both machine-readable JSON and a concise human-readable Markdown report (`docs/benchmarks/phase5-baseline.md` created during Step 16 execution) stamped with Git commit, Go version, host hardware, and measured-vs-simulated tags.

**Exit check.** Running the benchmark suite locally against a disposable PostgreSQL 17 Controller + local Windows Worker produces a clean, reproducible report with `0` missing/duplicate checkpoint records and `< 2s` admission blocking verified.

## 16.4 macOS client support and Worker prototype assessment

- [ ] Verify clean cross-compilation of macOS client, MCP server, and loopback Dashboard binaries (`GOOS=darwin GOARCH=arm64` and `amd64`, `CGO_ENABLED=0`) as part of `deploy/release/`:
  - Confirm `fabric`, `fabric-mcp`, and `fabric-dashboard` have zero Windows-only dependencies and store state cleanly under `~/Library/Application Support/ComputeFabric/` (`localstate.Directory` via `os.UserConfigDir()`).
- [ ] Document the **macOS Prototype & Platform Compatibility Matrix** cleanly in `docs/quickstart.md` and [worker-local.md](../worker-local.md):
  - **macOS Client / MCP / Dashboard (`darwin/arm64`, `darwin/amd64`):** cross-compiled and included in release bundles; hardware smoke test on a physical Mac remains tracked as open until executed.
  - **macOS Worker (`darwin`):** explicitly documented as **prototype / blocked for job execution** (requires a macOS `launchd`/process-group supervisor replacing Windows Job Objects, `IOHIDSystem` `HIDIdleTime` activity probe, and container runtime/Apple Virtualization or Colima/Docker validation). Do not claim unverified macOS Worker execution.
  - **Linux Worker (`linux/amd64`, `linux/arm64`):** private Docker services (`service-demo`) verified live on Oracle ARM64; native job process runner (`runner_other.go`) remains explicitly documented as pending cgroup/process-group supervisor work.

**Exit check.** Cross-compilation for `windows/amd64`, `linux/amd64`, `linux/arm64`, `darwin/arm64`, and `darwin/amd64` passes with zero errors, and the platform compatibility matrix accurately reflects verified vs candidate/blocked targets.

## 16.5 Documentation polish and Beta release gate

- [ ] Author a concise, end-to-end `docs/quickstart.md` walking a new user through:
  1. Prerequisites and release bundle checksum verification (`SHA256SUMS.txt`).
  2. Controller deployment (local or Oracle VPS reference pointing to [controller-local.md](../controller-local.md) and [controller-oracle.md](../controller-oracle.md)).
  3. Guided Worker enrollment (`install-windows.ps1` / `fabric init`) and Tray setup.
  4. First remote job (`sum` + `batch` checkpoint/resume) and opening the Owner Web Dashboard (`http://127.0.0.1:18080`).
  5. Optional coding-agent MCP setup ([agent-client.md](../agent-client.md)) and private services ([worker-local.md](../worker-local.md)).
- [ ] Update [README.md](../../README.md), [interfaces.md](../interfaces.md), and [roadmap.md](../roadmap.md) so project status, CLI commands, Dashboard, Tray, and Quickstart links are completely up to date and consistent.
- [ ] Publish an explicit **Beta Release Gate Checklist** (inside Step 16's verification record and [roadmap.md](../roadmap.md)) separating three clear tiers:
  1. **Software, Security & Owner-Priority Gates (blocking for external beta invites):**
     - `gofmt`, `go build ./...`, `go vet ./...`, `tests/contracts/validate_step1.py`, full unit/MCP/faults/dashboard/tray suites green.
     - Disposable PostgreSQL 17 integration suite (all Steps 1–16) green.
     - Security & owner-priority checks green: unauthorized enrollment/job rejection, token revocation hot-reload (`401`), Dashboard loopback/CSRF/zero-token-in-browser boundary, Tray zero-content-capture privacy audit, and offline emergency stop (`< 2s`).
     - Reproducible release archives built from a single clean Git revision with verified `SHA256SUMS.txt`.
     - Clean-directory onboarding timed at `< 5 min` Worker enrollment and `< 10 min` first remote job.
  2. **Hardware-Gated Open Trials (tracked visibly; required before claiming GPU / macOS / WSL2-concurrent support):**
     - Physical NVIDIA RTX GPU Worker trial ([Step 5](controller-step-5.md)): real CUDA `gpu_demo`, real physical input preemption, and measured VRAM-release latency within grace period.
     - Windows Docker Desktop WSL2 concurrent `go-test` + `service-demo` capacity-isolation trial ([Step 13](controller-step-13.md)).
     - Physical macOS (`darwin/arm64`) client/MCP/dashboard smoke test.
  3. **External Beta Program Gate (post-release human validation per [roadmap.md](../roadmap.md) & [product.md](../product.md)):**
     - Recruit target **20 external testers**; provide structured feedback/interview template (`docs/templates/beta-feedback.md` created during Step 16) recording setup completion rate, time-to-first-job, 7-day repeat usage, owner-interruption trust, and concrete benefit vs alternatives.
     - Track open non-code project decisions (final project name, domain, OSS license Apache-2.0 vs MIT).

**Exit check.** All Tier 1 software/security/owner-priority gates pass with recorded evidence; Tier 2 hardware trials and Tier 3 external 20-tester beta gates are explicitly tracked without overstated claims.

## 16.6 Acceptance and verification

| Acceptance case | Passing evidence |
| --- | --- |
| `ReproducibleReleaseBundle` | `deploy/release/build-release.ps1` builds Windows/Linux/macOS bundles cleanly from one recorded Git revision (`CGO_ENABLED=0 -trimpath -buildvcs=true`) with passing `SHA256SUMS.txt` verification |
| `GuidedOnboardingTiming` | Clean-directory Windows onboarding (`install-windows.ps1` + `fabric init`) completes Worker enrollment in `< 5 min` and first remote job (`sum` + `batch`) in `< 10 min` with ACL-protected token/state files and verified clean uninstall |
| `BenchmarkBaselineReport` | Benchmark runner records CPU `sum` latency, 10,000-record `batch` checkpoint/resume (`0` missing / `0` duplicate), `< 2s` local activity blocking, Worker & Tray idle CPU/RSS overhead, and honest `HARDWARE_UNAVAILABLE` GPU skip when run without NVIDIA hardware |
| `CrossPlatformMatrixHonesty` | `darwin/arm64`, `darwin/amd64`, `linux/arm64`, `linux/amd64`, and `windows/amd64` builds pass; macOS Worker execution and physical NVIDIA RTX GPU trials remain explicitly labeled unverified/open |
| `BetaSecurityAndOwnerPriorityGate` | Full regression suite (`validate_step1.py`, unit, MCP, faults, PostgreSQL 17 integration, Dashboard CSRF/loopback, Tray offline stop & privacy audit) passes with `0` security or owner-priority failures |

- [ ] Run full repository verification (`gofmt -l .`, `go build ./...`, `go vet ./...`, `go test ./...`, `apps/dashboard` tests/build, `tests/contracts/validate_step1.py`, disposable PostgreSQL 17 integration suite, release bundle build + checksum check, timed onboarding run, and benchmark harness).
- [ ] Record exact Git revision, binary SHA-256 digests, onboarding timings, and benchmark measurements in this plan's verification section and [roadmap.md](../roadmap.md).

**Completion.** Compute Fabric completes **Phase 5 (Beta)** software readiness with a secure Owner Web Dashboard, zero-dependency Windows Desktop Tray with offline emergency stop, guided `< 10 min` onboarding and release packaging, reproducible benchmarks, and a transparent Beta release gate ready for hardware GPU validation and external beta testers.
