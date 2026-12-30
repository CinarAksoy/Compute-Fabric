# Compute Fabric

Compute Fabric is a proposed self-hosted platform for running jobs across personal computers and cloud servers. A developer could submit a batch job from a laptop, run it on an idle GPU at home, and have the worker give the GPU back when someone starts using the PC. A checkpoint-aware job could then resume from saved progress.

**Project status (Phase 5 software readiness complete — Step 16, 2026-12-30, commit `dc579a8`):** Compute Fabric has completed Phases 1–5 software milestones (Steps 1–16) across PostgreSQL schema `8` (`OpenAPI v1.8.0`, gRPC `WorkerService` with 15 RPCs). The live Oracle ARM64 Controller (`:step14`, commit `816c82d` + verification record `9a2db87`; zero contract/schema changes in Steps 15–16) supports enrolled mTLS Workers, owner-idle preemption, opt-in GPU placement, cooperative checkpoint/resume, immutable workspace snapshots/artifacts, hardened offline `go-test` containers, delegated MCP access (12 bounded tools including read-only `fabric_discover_services`), durable agent sessions, correlated monitoring with `compute_ms`, owner-approved private services, owner-wide `jobs:admin` + paginated `GET /v1/jobs`, the loopback-only Owner Web Dashboard (`cmd/fabric-dashboard` embedding `apps/dashboard/` with optional same-host `--worker-state` controls), the pure-Go zero-CGO Windows desktop tray + offline owner-ACL local control channel (`cmd/fabric-tray`, `apps/tray/`, `internal/localcontrol/`, `worker status|pause|resume|policy`), reproducible cross-platform release bundles (`deploy/release/`), guided `fabric init` & non-elevated Windows/Linux installers (`deploy/installer/`), and the reproducible benchmark harness (`cmd/fabric-bench`). Measured clean-directory Windows onboarding achieved **`4.91 s`** Worker enrollment (`< 5 min`) and **`6.53 s`** first remote job (`< 10 min`). See [quickstart.md](docs/quickstart.md), [phase5-baseline.md](docs/benchmarks/phase5-baseline.md), [roadmap.md](docs/roadmap.md), and the [Step 16 verification record](docs/plans/controller-step-16.md) for checksums and the open Tier 2 hardware/interactive trials (physical NVIDIA RTX GPU Step 5, WSL2 concurrent Step 13, Chrome/taskbar walkthroughs, macOS hardware) and Tier 3 20-tester external beta gates. The working name and open-source license are still under consideration.

## Go development

Open the repository root as a single Go module. Use Go 1.27.5 or later. In VS Code, the Go extension uses `gopls` for language support and Delve (`dlv`) for debugging.

From the repository root, run a command directly or check the entire Go module:

```sh
go run ./cmd/fabric help
go run ./cmd/worker help
go run ./cmd/sum 1 100
go build ./...
go test ./...
go vet ./...
```

For Controller configuration, local PostgreSQL, TLS credentials, administrator commands, and real-database integration tests, follow the [local Controller guide](docs/controller-local.md).

For enrollment, Worker startup, CPU job submission, result retrieval, and emergency stop, follow the [Worker and CLI guide](docs/worker-local.md).

## How the repository fits together

One root `go.mod` gives the executables a shared dependency list. Each directory under `cmd/` is a separate Go program with its own `main()`. The user invokes `fabric`, the Worker polls for an eligible job, the Controller grants execution authority, and the Worker runs the preinstalled job program.

| Directory | What belongs here |
| --- | --- |
| `cmd/{fabric,fabric-bench,fabric-dashboard,fabric-mcp,fabric-tray,controller,worker,watchdog,sum,gpu_demo,batch,inventory,service_demo}/` | CLI (including `fabric init`), reproducible benchmark harness, loopback-only Owner Web Dashboard BFF (embedded React SPA), local stdio MCP server, pure-Go Windows system tray (`CGO_ENABLED=0`), Controller, Worker, container PID-1 watchdog, standalone CPU demo, opt-in NVIDIA CUDA demo, cooperative checkpoint batch executable, allowlisted snapshot inventory executable, and reference private HTTP health/echo service (`service-demo`). |
| `internal/` | Private Go packages for scheduler, policy, identity, store, transport, execution, gotest, checkpoint, workspace, artifact, client, localcontrol, localstate, dashboard, and telemetry. For example, worker selection belongs in `internal/scheduler/` and launching a local process belongs in `internal/execution/`. |
| `proto/` and `api/` | Versioned Worker protocol definitions and HTTP API contracts, respectively. |
| `sdk/{python,typescript}/` and `integrations/mcp/` | Future client libraries and implemented local stdio MCP server handlers, strict schemas, and durable operation journal. |
| `apps/dashboard/` and `apps/tray/` / `deploy/` | Owner Web Dashboard SPA (React + TypeScript + Vite, compiled into `internal/dashboard/dist/`), platform-neutral desktop tray presenter/icons (`apps/tray/`), and deployment files. |
| `tests/{integration,e2e,faults}/` | Cross-component, end-to-end, and failure-recovery tests. Put Go unit tests beside the package they exercise as `*_test.go`. |
| `docs/` | Product scope, architecture, interface proposals, and delivery criteria. |

## Project documentation

| Start here | What it covers |
| --- | --- |
| [Quickstart (Phase 5 Beta)](docs/quickstart.md) | Release checksum verification, guided `fabric init` & installer, first job, Dashboard, and platform compatibility matrix |
| [Benchmark baseline](docs/benchmarks/phase5-baseline.md) | Reproducible Phase 5 baseline measurements (onboarding, `sum` latency, 10k `batch` integrity, idle RSS/CPU, honest GPU/Docker skips) |
| [Beta feedback template](docs/templates/beta-feedback.md) | Structured questionnaire for the 20-tester external beta program |
| [CLAUDE.md](CLAUDE.md) | Working guidance for Claude Code and contributors |
| [Product design](docs/product.md) | Users, MVP, agent and desktop experiences, commercial hypotheses |
| [System design](docs/architecture.md) | Device roles, scheduling, execution, data model, security boundaries |
| [Proposed interfaces](docs/interfaces.md) | CLI examples, Python SDK sketch, REST and MCP operations |
| [Controller v1 contract](docs/contracts/controller-v1.md) | CPU and versioned GPU job API, Worker messages, state transitions, failure cases and verification |
| [Worker and CLI local setup](docs/worker-local.md) | Enroll a Worker, submit `sum`, stop locally and retrieve results |
| [Programmatic agent client guide](docs/agent-client.md) | Scoped Go client operations for snapshots, resumable transfers, verified artifacts, and backup/restore |
| [Delivery and acceptance](docs/roadmap.md) | First demo, development order, open decisions, and measurable release gates |

The English guides organize the [original Turkish product and technical design, v1.0](Compute_Fabric_Urun_ve_Teknik_Tasarim_v1.0.pdf), dated 12 December 2026, by Çınar Aksoy.
