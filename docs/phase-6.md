# Phase 6 · Platform Expansion (Steps 17–19)

Phase 6 extends Compute Fabric from a single-OS Windows job Worker + Go CLI/MCP stack into a true multi-OS compute fabric with first-class developer SDKs, cross-device checkpoint migration, and deterministic replay/evaluation.

## Why Steps 17–19 come ahead of broad external Beta

[Phase 5 (Steps 14–16)](roadmap.md) completed Beta software readiness on commit `dc579a8`: the loopback Owner Web Dashboard, zero-CGO Windows Desktop Tray with offline emergency stop, reproducible cross-platform release bundles, `< 10 min` guided onboarding, and the reproducible benchmark baseline are all implemented and verified.

However, the remaining Beta exit gates — Tier 2 hardware/interactive trials (physical NVIDIA RTX GPU execution, Windows Docker Desktop WSL2 concurrency, physical macOS hardware) and Tier 3 external 20-tester recruitment — depend on external hardware availability and tester scheduling. Pulling **Steps 17, 18, and 19** forward lets us close three high-leverage software capabilities immediately on our verified local Windows 11 AMD64 + Oracle ARM64 Ubuntu 22.04.5 LTS topology:

1. **Multi-OS CPU execution & overflow ([Step 17](plans/controller-step-17.md)):** Linux Workers currently run private Docker services (`service-demo`), while native job execution is stubbed in [runner_other.go](../internal/execution/runner_other.go). Implementing a real Linux process-group + optional cgroup v2 supervisor unlocks native `sum`, `batch`, `inventory`, and `DOCKER_LINUX` `go-test` execution on Linux AMD64/ARM64 and proves live **Windows ↔ Linux CPU overflow** (`OS=ANY, ARCH=ANY`).
2. **Programmatic developer & agent SDKs ([Step 18](plans/controller-step-18.md)):** [product.md](product.md) and [architecture.md](architecture.md) designate Python and TypeScript as first-class client surfaces alongside the Go CLI and MCP server. Building zero-bloat, strict-TLS SDKs over `OpenAPI v1.8.0` — including a Python cooperative checkpoint helper compatible with Compute Fabric's atomic manifest/segment contract — lets developers and custom agents integrate without shelling out to `fabric`.
3. **Migratable checkpoints & safe replay/evaluation ([Step 19](plans/controller-step-19.md)):** Today's cooperative checkpoints ([Step 6](plans/controller-step-6.md)) are pinned to the originating Worker's local disk. Uploading verified portable checkpoints into Controller durable blob storage enables a `PAUSED` batch job to migrate seamlessly from a paused Windows AMD64 PC to an Oracle Linux ARM64 Worker with zero missing or duplicate records, while deterministic replay/evaluation lets owners validate routing, delegation, and approval policies against recorded traces with live side effects disabled by default.

## Phase 6 plan summary

| Step | Plan | ADR (planned) | Core deliverables | API / Proto / DB impact |
| --- | --- | --- | --- | --- |
| **17** | [Native Linux Worker job runner and multi-OS fallback](plans/controller-step-17.md) | `ADR-013` | `runner_linux.go` (`Setpgid` + `-pgid` `SIGKILL`, optional cgroup v2), `/proc/meminfo` telemetry, native `DOCKER_LINUX` `go-test` (ARM64 & AMD64), Windows ↔ Linux CPU overflow, updated Linux release bundles & installer | `OpenAPI v1.8.0`, unchanged `worker.proto`, **schema `8` (zero migration, no Oracle Controller redeploy)** |
| **18** | [Python and TypeScript SDKs](plans/controller-step-18.md) | `ADR-014` | Zero-mandatory-dep Python 3.10+ SDK (`sdk/python/`) with `compute_fabric.checkpoint` interop helper + examples; strict ESM zero-runtime-dep TypeScript SDK (`sdk/typescript/`) for Node 24; unit + live local Controller/PG17 E2E suites | `OpenAPI v1.8.0`, unchanged `worker.proto`, **schema `8` (zero migration, no Oracle Controller redeploy)** |
| **19** | [Cross-device checkpoint migration and agent replay/evaluation](plans/controller-step-19.md) | `ADR-015` | Durable content-addressed checkpoint upload/download (`checkpoint_version = 2`), portable cross-device resume (`Windows AMD64 -> Oracle Linux ARM64`), deterministic zero-side-effect replay & evaluation (`POST /v1/replays`, `fabric eval`), Oracle `8 -> 9` upgrade & `:step14` rollback rehearsal | Additive **`OpenAPI v1.9.0`**, additive `worker.proto` checkpoint blob RPCs, **PostgreSQL `009.sql` (`schema 8 -> 9`)** |

## Dependency order

```mermaid
flowchart LR
    S16["Step 16 (Phase 5 Software Readiness, Schema 8, OpenAPI v1.8.0)"]
    S17["Step 17 · Native Linux Worker Runner & Overflow (Schema 8)"]
    S18["Step 18 · Python & TypeScript SDKs (Schema 8)"]
    S19["Step 19 · Cross-Device Checkpoint Migration & Replay/Eval (Schema 9, OpenAPI v1.9.0)"]

    S16 --> S17
    S16 --> S18
    S17 --> S19
    S18 --> S19
```

- **Step 17** and **Step 18** both run cleanly against existing schema `8` and `OpenAPI v1.8.0` without touching the live Oracle `:step14` Controller.
- **Step 19** depends on **Step 17** so the live cross-device checkpoint migration trial executes end-to-end between the home Windows AMD64 Worker and the Oracle Linux ARM64 Worker, and aligns with **Step 18**'s Python checkpoint helper contract.

## Cross-cutting security and operational invariants

Every Phase 6 step preserves the non-negotiable guarantees from [architecture.md](architecture.md) and [CLAUDE.md](../CLAUDE.md):

- **Owner priority and offline emergency stop:** Linux Workers enforce local `worker pause`, `worker stop`, and `policy.json` quiet hours even during a Controller outage, fail closed if `FABRIC_IDLE_ONLY=true` lacks a valid activity probe, and guarantee zero surviving descendant processes before reporting completion or stop.
- **Fail-closed TLS and zero secret leakage:** Python and TypeScript SDKs accept only `https://` origins with explicit CA pinning, load credentials strictly from ACL-protected token files (with live reload) or env vars, reject unknown/secret fields in `client.json`, and never print tokens in `repr`, logs, exceptions, checkpoints, or replay reports.
- **Fenced durability and strict compatibility:** Cross-device checkpoint blob transfers validate per-attempt fencing tokens, enforce Controller storage quotas, verify SHA-256 + record integrity before `AcceptAttempt`, and strictly refuse to migrate non-portable (e.g., CUDA/arch-locked) checkpoints.
- **Zero live side effects in replay/evaluation:** Replay runs (`POST /v1/replays`, `fabric eval`) enforce `side_effects: "disabled"` in the OpenAPI schema, Go validator, and PostgreSQL `CHECK` constraint — never dispatching live Workers, mutating services, or granting approvals.
- **Safe Oracle operations:** Every Oracle ARM64 trial isolates Worker state and Docker labels (`com.computefabric.worker_state_hash`), follows the paired-artifact backup + isolated migration/rollback rehearsal in [controller-oracle.md](controller-oracle.md) for Step 19, revokes temporary test identities with live `HTTP 401` verification, and leaves unrelated services (`project-infinity`) healthy and untouched.

## Deferred to post-Beta / Phase 6B

The following capabilities from [product.md](product.md) and [roadmap.md](roadmap.md) remain explicitly **out of scope for Steps 17–19** and deferred to post-Beta / Phase 6B:

- **Stronger isolation for untrusted third-party code:** Firecracker/microVMs, gVisor, distinct multi-tenant hardware identities, and any public compute marketplace (payments, hardware attestation, fraud controls).
- **Mobile companion app:** push notifications, mobile approval decisions, and remote device controls.
- **Managed cloud Controller & Teams:** Personal Pro hosted control plane, shared team pools, multi-user RBAC, budgets, and commercial billing.
- **Hardware-gated Tier 2 trials & native macOS Worker:** physical NVIDIA RTX GPU CUDA/VRAM-release verification ([Step 5](plans/controller-step-5.md)), Windows Docker Desktop WSL2 concurrent `go-test` + `service-demo` trial ([Step 13](plans/controller-step-13.md)), interactive Chrome/Windows taskbar walkthroughs ([Step 14](plans/controller-step-14.md), [Step 15](plans/controller-step-15.md)), physical macOS smoke test, and future macOS `launchd`/`IOHIDSystem` Worker execution.
- **Tier 3 external Beta program & non-code decisions:** 20-tester cohort evaluation ([beta-feedback.md](templates/beta-feedback.md)), final product name/domain, and open-source license choice (`Apache-2.0` vs `MIT`).
