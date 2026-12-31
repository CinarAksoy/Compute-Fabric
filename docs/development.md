# Development, Testing, Benchmarking & Release Guide

This guide covers building Compute Fabric from source, running every test and contract validation tier, developing the embedded web dashboard, running the reproducible benchmark harness, and assembling cross-platform release bundles.

---

## 1. Prerequisites

| Tool | Required For | Version |
| --- | --- | --- |
| **Go** | All backend binaries, Worker, CLI, Tray, MCP, Bench | `1.27.5+` |
| **Node.js & npm** | Rebuilding/testing `apps/dashboard/` React SPA | Node 20+ / npm 10+ |
| **PostgreSQL** | Local Controller & real-database integration/E2E suites | PostgreSQL 17 |
| **OpenSSL** | Generating local dev Ed25519 CA & server certs (Git for Windows includes it) | OpenSSL 3+ |
| **Python 3.10+** | Contract validator (`tests/contracts/validate_step1.py`) & `protoc` regeneration | Python 3.10+ |
| **Docker Desktop (WSL2)** / **Docker Engine** | Optional: `go-test` container tests, `service-demo` tests, Oracle Compose deploy | cgroup v2 + seccomp |

---

## 2. Building From Source

The entire Go codebase lives in a single root module (`github.com/CinarAksoy/Compute-Fabric`):

```powershell
# Build all packages and verify static analysis
go build ./...
go vet ./...

# Run individual entrypoints directly
go run ./cmd/fabric help
go run ./cmd/worker help
go run ./cmd/sum 1 100
```

### Pure-Go Windows System Tray (Zero CGO)

```powershell
$env:CGO_ENABLED = '0'
go build -ldflags="-H=windowsgui" -o fabric-tray.exe ./cmd/fabric-tray
Remove-Item Env:CGO_ENABLED
```

### Static Linux PID-1 Watchdog (for `go-test` containers)

```powershell
$env:GOOS = 'linux'; $env:GOARCH = 'amd64'; $env:CGO_ENABLED = '0'
go build -trimpath -o watchdog ./cmd/watchdog
Remove-Item Env:GOOS,Env:GOARCH,Env:CGO_ENABLED
```

### Owner Web Dashboard SPA (`apps/dashboard/`)

`cmd/fabric-dashboard` embeds the compiled production bundle from `internal/dashboard/dist/` via `//go:embed`. When modifying TypeScript/React code:

```powershell
Push-Location apps/dashboard
npm ci
npm run typecheck
npm test
npm run build
Pop-Location

# Sync build output into the Go embed directory
Remove-Item -Recurse -Force internal/dashboard/dist
Copy-Item -Recurse -Force apps/dashboard/dist internal/dashboard/dist
go test ./internal/dashboard ./cmd/fabric-dashboard -count=1
```

---

## 3. Running Tests & Verification Suites

### Tier 1: Fast Unit & Package Tests (No Database Required)

```powershell
go test ./...
go vet ./...
```

Tests requiring PostgreSQL automatically skip when `FABRIC_TEST_DATABASE_URL` is unset.

### Tier 2: Real PostgreSQL 17 Integration, E2E & Fault Tests

Start a disposable local PostgreSQL 17 instance following [controller-local.md](controller-local.md#1-database) and export `FABRIC_TEST_DATABASE_URL`:

```powershell
$env:FABRIC_TEST_DATABASE_URL = 'postgres://fabric@127.0.0.1:55482/fabric_test?sslmode=disable'

# Controller, store migrations (001..008), scheduling, approvals, sessions, services, jobs:admin
go test ./tests/integration ./internal/store ./cmd/controller -count=1 -v

# Worker runtime, local controls, fault injection
go test ./internal/demo ./internal/worker ./internal/localcontrol ./tests/faults -count=1 -v

# End-to-end Windows runtime, replay, checkpoint, workspace, container, and MCP suites
go test ./tests/e2e -count=1 -v
```

Every PostgreSQL test creates an isolated temporary schema, runs migrations cleanly, and drops the schema on completion.

### Tier 3: Contract, OpenAPI, Protobuf & Markdown Link Validation

`tests/contracts/validate_step1.py` validates:
- OpenAPI 3.1 schema syntax and all published HTTP examples in [api/v1/openapi.yaml](../api/v1/openapi.yaml)
- Enrollment CSR, Ed25519 signature, URI SAN, and 30-day certificate validity examples
- Protobuf compilation (`proto/fabric/worker/v1/worker.proto`), all 19 `WorkerService` RPCs, and all `textproto` examples in [controller-v1.md](contracts/controller-v1.md)
- Cross-contract enum and worked-example parity between HTTP JSON and Protobuf
- Every local Markdown link in `*.md` and `docs/**/*.md`

```powershell
$venv = Join-Path $env:TEMP 'fabric-step1-validation'
python -m venv $venv
& "$venv/Scripts/python.exe" -m pip install -q openapi-spec-validator jsonschema referencing pyyaml cryptography grpcio-tools==1.78.0
& "$venv/Scripts/python.exe" tests/contracts/validate_step1.py
```

### Tier 4: Frontend Vitest & Typecheck

```powershell
Push-Location apps/dashboard
npm run typecheck
npm test
Pop-Location
```

### Regenerating gRPC / Protobuf Bindings

Only needed when modifying [proto/fabric/worker/v1/worker.proto](../proto/fabric/worker/v1/worker.proto):

```powershell
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.11
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.0
$env:PATH = "$(go env GOPATH)\bin;$env:PATH"
& "$venv/Scripts/python.exe" -m grpc_tools.protoc -I proto `
  --go_out=proto --go_opt=paths=source_relative `
  --go-grpc_out=proto --go-grpc_opt=paths=source_relative `
  proto/fabric/worker/v1/worker.proto
```

---

## 4. Reproducible Benchmarks (`cmd/fabric-bench`)

`fabric-bench` runs end-to-end onboarding/latency/integrity/overhead benchmarks against a live Controller + Worker and outputs structured JSON and Markdown reports:

```powershell
go run ./cmd/fabric-bench `
  --controller-url https://127.0.0.1:8443 `
  --ca "$env:LOCALAPPDATA\fabric-dev-identity\ca.pem" `
  --token-file "$env:LOCALAPPDATA\ComputeFabric\cli\token" `
  --worker-state "$env:LOCALAPPDATA\ComputeFabric\worker" `
  --batch-exe "$env:LOCALAPPDATA\ComputeFabric\bin\batch.exe" `
  --sum-runs 10 `
  --batch-records 10000 `
  --idle-window 60s `
  --json-out docs/benchmarks/phase5-baseline.json `
  --md-out docs/benchmarks/phase5-baseline.md
```

Honest capability reporting: if Docker is inactive or no NVIDIA NVML GPU is present, `fabric-bench` explicitly records `SKIPPED_DOCKER_UNAVAILABLE` and `HARDWARE_UNAVAILABLE` rather than fabricating metrics. See [phase5-baseline.md](benchmarks/phase5-baseline.md) for the latest recorded baseline.

---

## 5. Building Reproducible Release Bundles

Release scripts compile all 5 platform archives with `CGO_ENABLED=0 -trimpath -buildvcs=true` and embedded `internal/buildinfo` metadata (`Version`, `Commit`, `Date`), accompanied by `SHA256SUMS.txt` and `release-manifest.json`:

**Windows (PowerShell):**
```powershell
.\deploy\release\build-release.ps1 -Version 0.5.0-beta.1 -RebuildDashboard
```

**Linux / macOS (Bash):**
```sh
./deploy/release/build-release.sh --version 0.5.0-beta.1 --rebuild-dashboard
```

| Archive | Target | Included Binaries & Scripts |
| --- | --- | --- |
| `compute-fabric-<ver>-windows-amd64.zip` | Windows AMD64 | `fabric.exe`, `worker.exe`, `fabric-mcp.exe`, `fabric-dashboard.exe`, `fabric-tray.exe`, `fabric-bench.exe`, `sum.exe`, `batch.exe`, `inventory.exe`, `gpu_demo.exe`, Linux `watchdog`, `install-windows.ps1`, `uninstall-windows.ps1` |
| `compute-fabric-<ver>-linux-arm64.tar.gz` | Linux ARM64 | `controller`, `worker`, `fabric`, `fabric-mcp`, `fabric-dashboard`, `fabric-bench`, `watchdog`, `service_demo`, `install-linux.sh`, `uninstall-linux.sh` |
| `compute-fabric-<ver>-linux-amd64.tar.gz` | Linux AMD64 | Same as Linux ARM64 |
| `compute-fabric-<ver>-darwin-arm64.tar.gz` | macOS Apple Silicon | Client bundle: `fabric`, `fabric-mcp`, `fabric-dashboard` |
| `compute-fabric-<ver>-darwin-amd64.tar.gz` | macOS Intel | Client bundle: `fabric`, `fabric-mcp`, `fabric-dashboard` |

Verify generated checksums with `go test ./tests/release -count=1`.

---

## 6. Architecture Decision Records (ADRs)

Major protocol, security, and runtime boundaries are tracked under `docs/adr/`:

| ADR | Topic |
| --- | --- |
| [ADR-001](adr/0001-controller-and-worker-boundaries.md) | Controller, Worker, and deployment boundaries |
| [ADR-002](adr/0002-job-attempt-and-lease-protocol.md) | Jobs, attempts, leases, fencing tokens, and recovery |
| [ADR-003](adr/0003-owner-idle-and-gpu-placement.md) | Owner-idle admission and one-GPU placement |
| [ADR-004](adr/0004-cooperative-checkpoint-and-resume.md) | Cooperative checkpoints and resume |
| [ADR-005](adr/0005-workspace-snapshots-and-artifacts.md) | Immutable workspace snapshots and verifiable artifacts |
| [ADR-006](adr/0006-isolated-container-execution.md) | Isolated offline container execution (`go-test` + PID-1 watchdog) |
| [ADR-007](adr/0007-mcp-server-and-delegated-permissions.md) | Local MCP server and delegated coding-agent permissions |
| [ADR-008](adr/0008-automatic-compute-selection.md) | Automatic compute selection for coding agents |
| [ADR-009](adr/0009-agent-sessions-monitoring-and-dispatch.md) | Durable agent sessions, correlated monitoring, and multi-workload dispatch |
| [ADR-010](adr/0010-private-service-registry-and-health.md) | Private service registry, health checks, and lifecycle isolation |
| [ADR-011](adr/0011-owner-web-dashboard-and-bff.md) | Owner web dashboard, loopback BFF, and `jobs:admin` |
| [ADR-012](adr/0012-desktop-tray-and-local-owner-control.md) | Pure-Go desktop tray, offline local controls, and privacy boundary |
| [ADR-013](adr/0013-linux-worker-job-runner-and-overflow.md) | Native Linux Worker job runner and Windows ↔ Linux overflow |
| [ADR-014](adr/0014-python-and-typescript-sdks.md) | Zero-dependency Python and TypeScript SDKs |
| [ADR-015](adr/0015-checkpoint-migration-and-replay-eval.md) | Cross-device checkpoint migration and deterministic zero-side-effect replay/eval |
