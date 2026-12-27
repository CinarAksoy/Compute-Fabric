# Working on Compute Fabric

Compute Fabric schedules work across a user's own machines and cloud servers. The local computer owner always has priority. This repository is at the design stage. Check the current tree before giving setup instructions or reporting implementation progress.

## Where to start

- For scope or UX changes, read the [product design](docs/product.md).
- For worker, controller, storage, or policy changes, read the [system design](docs/architecture.md).
- For client-facing changes, consult the [proposed interfaces](docs/interfaces.md). Command names, endpoints, and package names are provisional.
- For implementation order and verification, use the [delivery plan](docs/roadmap.md). Review [ADR-001](docs/adr/0001-controller-and-worker-boundaries.md) for deployment and transport boundaries and [ADR-002](docs/adr/0002-job-attempt-and-lease-protocol.md) for the job protocol. Both are specified for Step 1 and pending maintainer review. Use the [Controller v1 contract](docs/contracts/controller-v1.md) and its versioned schemas when implementing the first CPU workflow.

## Constraints to carry into implementation

- Enforce owner priority and emergency stop on the worker, including during a controller outage. A disconnected worker must decline new work. Collect activity timing without recording keystrokes or screen contents.
- Start with trusted owner code on owner-controlled devices. Use scoped identities, an explicit per-job workspace, and least privilege. Agent compute access follows the same policy checks as human clients.
- Filter workers by capabilities and policy before scoring them. Recheck locally when accepting a lease. An available CPU worker is a fallback only for a compatible job.
- Persist job transitions transactionally. Fence stale attempts, commit and verify checkpoints before marking a job paused, and resume under a new attempt. Retries must respect side effects and the job's retry policy.
- Keep classic batch jobs usable without an LLM. Prioritize the laptop-to-home-GPU demo over later service hosting, team features, or marketplace work.

## Verification

Run `go build ./...`, `go test ./...`, and `go vet ./...` from the repository root. The executable entry points and their roles are listed in the [README](README.md). For Controller changes, follow the [local Controller guide](docs/controller-local.md) and run the PostgreSQL acceptance suite with a disposable test database. For scheduling and recovery changes, identify the state or policy transition under test. Distinguish simulated failures from measurements on the Oracle controller and home PC. Record the tested OS, architecture, runtime, and hardware when claiming compatibility or resource-release timing.
