# Compute Fabric

Compute Fabric is a proposed self-hosted platform for running jobs across personal computers and cloud servers. A developer could submit a batch job from a laptop, run it on an idle GPU at home, and have the worker give the GPU back when someone starts using the PC. A checkpoint-aware job could then resume from saved progress.

**Project status:** The v1 CPU workflow connects the PostgreSQL-backed Controller, CLI, and Windows/amd64 Worker. A locally enrolled Worker can claim and execute the preinstalled `sum` program, supervise its process tree, and return results that survive Controller restart. See the [Step 3 verification record](docs/plans/controller-step-3.md) for local acceptance and pending platform and two-machine checks. The working name and open-source license are still under consideration.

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
| `cmd/{fabric,fabric-mcp,controller,worker,watchdog,sum,gpu_demo,batch,inventory}/` | CLI, local stdio MCP server, Controller, Worker, container PID-1 watchdog, standalone CPU demo, opt-in NVIDIA CUDA demo, cooperative checkpoint batch executable, and allowlisted snapshot inventory executable. |
| `internal/` | Private Go packages for scheduler, policy, identity, store, transport, execution, gotest, checkpoint, workspace, artifact, client, and telemetry. For example, worker selection belongs in `internal/scheduler/` and launching a local process belongs in `internal/execution/`. |
| `proto/` and `api/` | Versioned Worker protocol definitions and HTTP API contracts, respectively. |
| `sdk/{python,typescript}/` and `integrations/mcp/` | Future client libraries and implemented local stdio MCP server handlers, strict schemas, and durable operation journal. |
| `apps/{dashboard,tray}/` and `deploy/` | Future user interfaces and deployment files. |
| `tests/{integration,e2e,faults}/` | Cross-component, end-to-end, and failure-recovery tests. Put Go unit tests beside the package they exercise as `*_test.go`. |
| `docs/` | Product scope, architecture, interface proposals, and delivery criteria. |

## Project documentation

| Start here | What it covers |
| --- | --- |
| [CLAUDE.md](CLAUDE.md) | Working guidance for Claude Code and contributors |
| [Product design](docs/product.md) | Users, MVP, agent and desktop experiences, commercial hypotheses |
| [System design](docs/architecture.md) | Device roles, scheduling, execution, data model, security boundaries |
| [Proposed interfaces](docs/interfaces.md) | CLI examples, Python SDK sketch, REST and MCP operations |
| [Controller v1 contract](docs/contracts/controller-v1.md) | CPU and versioned GPU job API, Worker messages, state transitions, failure cases and verification |
| [Worker and CLI local setup](docs/worker-local.md) | Enroll a Worker, submit `sum`, stop locally and retrieve results |
| [Programmatic agent client guide](docs/agent-client.md) | Scoped Go client operations for snapshots, resumable transfers, verified artifacts, and backup/restore |
| [Delivery and acceptance](docs/roadmap.md) | First demo, development order, open decisions, and measurable release gates |

The English guides organize the [original Turkish product and technical design, v1.0](Compute_Fabric_Urun_ve_Teknik_Tasarim_v1.0.pdf), dated 12 December 2026, by Çınar Aksoy.
