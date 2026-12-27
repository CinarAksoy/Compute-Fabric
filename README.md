# Compute Fabric

Compute Fabric is a proposed self-hosted platform for running jobs across personal computers and cloud servers. A developer could submit a batch job from a laptop, run it on an idle GPU at home, and have the worker give the GPU back when someone starts using the PC. A checkpoint-aware job could then resume from saved progress.

**Project status:** The Controller has a PostgreSQL-backed v1 CPU job implementation with HTTPS submission and device enrollment, mutual-TLS Worker RPCs, and lease recovery. The Worker and CLI remain scaffolds. The working name and open-source license are still under consideration.

## Go development

Open the repository root as a single Go module. Use Go 1.27.5 or later. In VS Code, the Go extension uses `gopls` for language support and Delve (`dlv`) for debugging.

From the repository root, run a command directly or check the entire Go module:

```sh
go run ./cmd/fabric
go run ./cmd/worker
go build ./...
go test ./...
go vet ./...
```

For Controller configuration, local PostgreSQL, TLS credentials, administrator commands, and real-database integration tests, follow the [local Controller guide](docs/controller-local.md).

## How the repository fits together

One root `go.mod` gives the three executables a shared dependency list. Each directory under `cmd/` is a separate Go program with its own `main()`. For the planned job flow, the user invokes `fabric` on a laptop, the controller chooses an eligible device, and the worker on that device runs the job.

| Directory | What belongs here |
| --- | --- |
| `cmd/{fabric,controller,worker}/` | Startup code for each executable. Wire its dependencies here. |
| `internal/` | Private Go packages for scheduler, policy, identity, store, transport, execution, checkpoint, artifact, and telemetry. For example, worker selection belongs in `internal/scheduler/` and launching a local process belongs in `internal/execution/`. |
| `proto/` and `api/` | Versioned Worker protocol definitions and HTTP API contracts, respectively. |
| `sdk/{python,typescript}/` and `integrations/mcp/` | Future client libraries and MCP adapter. |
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
| [Controller v1 contract](docs/contracts/controller-v1.md) | First CPU job API, Worker messages, state transitions, failure cases and verification |
| [Delivery and acceptance](docs/roadmap.md) | First demo, development order, open decisions, and measurable release gates |

The English guides organize the [original Turkish product and technical design, v1.0](Compute_Fabric_Urun_ve_Teknik_Tasarim_v1.0.pdf), dated 12 December 2026, by Çınar Aksoy.
