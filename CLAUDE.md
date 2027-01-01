# Working on Compute Fabric

Compute Fabric is a self-hosted distributed compute platform for scheduling batch jobs, isolated container test runs, coding-agent workloads, and private services across personal computers and self-hosted servers. **The local computer owner always has priority.**

Phases 1–6 software milestones (Steps 1–19) plus owner-only custom command execution (`fabric run -- ...`, `jobs:exec`) and one-command bootstrap (`docker compose up` / `fabric up`) are implemented on PostgreSQL schema `9` (`21` tables), `OpenAPI v1.10.0`, and 19-RPC gRPC `WorkerService`. GPU scheduling remains excluded from launch claims until verified on physical NVIDIA hardware. Always inspect the current tree before changing contracts or reporting platform status.

## Where to start

- **System & component architecture:** [docs/architecture.md](docs/architecture.md)
- **Configuration, binaries, env vars & scopes:** [docs/configuration.md](docs/configuration.md)
- **Security & privacy boundaries:** [docs/security-and-privacy.md](docs/security-and-privacy.md)
- **Client interfaces (CLI, Dashboard BFF, MCP):** [docs/interfaces.md](docs/interfaces.md) and [docs/agent-client.md](docs/agent-client.md)
- **Dashboard & native tray controls:** [docs/dashboard-and-tray.md](docs/dashboard-and-tray.md)
- **Wire contracts:** [docs/contracts/controller-v1.md](docs/contracts/controller-v1.md), [api/v1/openapi.yaml](api/v1/openapi.yaml), and [proto/fabric/worker/v1/worker.proto](proto/fabric/worker/v1/worker.proto)
- **Architecture decisions:** [ADR-001](docs/adr/0001-controller-and-worker-boundaries.md) through [ADR-015](docs/adr/0015-checkpoint-migration-and-replay-eval.md)
- **Product scope & delivery gates:** [docs/product.md](docs/product.md) and [docs/roadmap.md](docs/roadmap.md)

## Non-negotiable engineering constraints

- **Offline owner priority & privacy:** Enforce owner priority, local pause, `policy.json` hot-reload (fail-closed), and emergency stop on the Worker—including during a Controller outage. A disconnected Worker must decline new work. Collect only elapsed activity timing and optional lowercased foreground `.exe` basenames; never record keystrokes, window titles, clipboard contents, or screenshots, and never exfiltrate local app names or paths.
- **Defense in depth:** Start with trusted owner code (`jobs:exec` for owner-submitted `exec` commands) and owner-approved digest-pinned profiles for delegated agents on owner-controlled devices. Enforce scoped identities, owner-only non-delegated scopes (`jobs:exec`, `jobs:admin`, `approvals:decide`, `audit:read`, `sessions:admin`, `monitoring:read`, `services:manage`), human approvals outside MCP, and loopback BFF launch-token + CSRF protections independently at every layer.
- **Scheduling & capacity isolation:** Filter Workers by capabilities, policy, and remaining capacity (subtracting active private service CPU/RAM reservations) before placement. Recheck locally when accepting a lease. Never fall back to CPU for a GPU job, and never allow `ALWAYS_ON` services on `idle-only` Workers.
- **Durable fenced state:** Persist job, checkpoint, artifact, approval, session, and service transitions transactionally in PostgreSQL. Fence stale attempts with monotonic tokens, commit and verify checkpoints before marking a job `PAUSED`, and resume under a new attempt.
- **LLM-independent core:** Keep classic CLI/batch/GPU/service workflows fully usable without an LLM or MCP client.

## Verification

Follow [docs/development.md](docs/development.md) for full test tiers:

```sh
go build ./...
go test ./...
go vet ./...
```

- **PostgreSQL 17 integration & E2E suites:** Set `FABRIC_TEST_DATABASE_URL` to a disposable test database (see [docs/controller-local.md](docs/controller-local.md)) and run `go test ./tests/integration ./internal/store ./cmd/controller ./tests/e2e ./tests/faults -count=1`.
- **Dashboard SPA changes:** Run `npm run typecheck`, `npm test`, and `npm run build` in `apps/dashboard/`, sync `apps/dashboard/dist/` to `internal/dashboard/dist/`, and run `go test ./internal/dashboard ./cmd/fabric-dashboard -count=1`.
- **Contract & link validation:** Run `tests/contracts/validate_step1.py` after any OpenAPI, protobuf, contract, or Markdown documentation change.
- **Truthful reporting:** Distinguish simulated failures from real measurements on the Oracle controller and home PC. Record tested OS, architecture, runtime, and hardware whenever claiming compatibility or timing.
