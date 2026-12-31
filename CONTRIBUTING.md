# Contributing to Compute Fabric

Thanks for helping build Compute Fabric! Whether you are testing on physical GPU/macOS hardware, improving platform support, tightening security invariants, or refining documentation, contributions are very welcome.

## Core Engineering Invariants

Every pull request must preserve these non-negotiable guarantees (detailed in [docs/architecture.md](docs/architecture.md) and [docs/security-and-privacy.md](docs/security-and-privacy.md)):

1. **The local machine owner always wins (even offline):** Worker pause, `policy.json` hot-reload (fail-closed on malformed config), idle detection, and emergency stop must work locally without Controller connectivity.
2. **Zero content capture:** Activity probes may inspect only elapsed input timing (e.g., `GetLastInputInfo`) and optional lowercased foreground executable basenames—never keystrokes, window titles, clipboard contents, or screen pixels, and local app names/paths must never be sent to the Controller.
3. **Bounded coding-agent permissions:** `fabric-mcp` exposes typed, allowlisted tools only. Human approvals (`approvals:decide`) and administrative overrides (`jobs:admin`, `services:manage`) must remain strictly outside delegated agent identities.
4. **Fenced durability:** Job attempts, checkpoints, artifacts, approvals, and services transition transactionally in PostgreSQL using monotonic fencing tokens. Never fall back to CPU for a GPU job.
5. **Honest verification reporting:** Always distinguish unit/simulated tests from measurements on real hardware. Record the exact OS, architecture, runtime, and hardware tested.

## Development Quickcheck

See [docs/development.md](docs/development.md) for the full build, PostgreSQL 17 integration, dashboard, and release-bundle guide.

Before opening a pull request, run:

```powershell
# 1. Build, unit tests, and static checks (no database required)
go build ./...
go test ./...
go vet ./...
```

- **If you touch `internal/store`, `cmd/controller`, scheduling, or worker protocols:** set `FABRIC_TEST_DATABASE_URL` to a disposable PostgreSQL 17 database ([docs/controller-local.md](docs/controller-local.md)) and run:
  ```powershell
  go test ./tests/integration ./internal/store ./cmd/controller ./tests/e2e ./tests/faults -count=1
  ```
- **If you touch `apps/dashboard/`:** run `npm run typecheck`, `npm test`, and `npm run build` in `apps/dashboard/`, copy `apps/dashboard/dist/` into `internal/dashboard/dist/`, and run `go test ./internal/dashboard ./cmd/fabric-dashboard -count=1`.
- **If you touch `api/v1/openapi.yaml`, `proto/`, `docs/contracts/`, or any Markdown links:** run the contract and link validator:
  ```powershell
  python tests/contracts/validate_step1.py
  ```

## Where to Contribute

- Browse open [**good first issues** and **help wanted** issues](https://github.com/CinarAksoy/Compute-Fabric/issues) for well-scoped tasks (Linux desktop idle detection, macOS `IOHIDSystem` / `launchd` Worker support, physical RTX GPU & WSL2 trials, and agent workflow examples).
- Use [**GitHub Discussions**](https://github.com/CinarAksoy/Compute-Fabric/discussions) for architecture questions, setup help, and feature ideas before starting large changes.
- Report security issues privately via [SECURITY.md](SECURITY.md).

## License

By contributing to Compute Fabric, you agree that your contributions will be licensed under the [Apache License, Version 2.0](LICENSE).
