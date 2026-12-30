# Security Architecture, Trust Boundaries & Privacy Model

Compute Fabric is designed for a single owner running trusted workloads and delegated coding agents across their own personal computers and self-hosted servers. Security, isolation, and local owner priority are enforced independently at every layer—never relying on a single component or client honesty.

---

## 1. Trust Boundaries at a Glance

```mermaid
flowchart LR
  subgraph Untrusted["Untrusted / Bounded Callers"]
    LLM["Coding Agent / LLM Host"]
    Tab["External Browser Tabs / Local Processes"]
  end

  subgraph LocalBoundary["Owner Workstation Boundary"]
    MCP["fabric-mcp (stdio)\nOut-of-repo config\nLocal exclusions & caps"]
    BFF["fabric-dashboard (127.0.0.1)\nServer-side token\nOne-time launch token + CSRF"]
    CLI["fabric CLI\nOwner bearer token"]
    Tray["fabric-tray (Windows)\nZero sockets\nOwner-ACL files only"]
  end

  subgraph ControlPlane["Controller Host (TLS 1.3 + PG17)"]
    HTTP["HTTPS API :8443\nHot-reloaded callers.json\nScope & delegation checks"]
    GRPC["mTLS gRPC :8444\nEd25519 client certs\nPer-RPC revocation check"]
    PG[("PostgreSQL v8 +\nOpaque Artifact Volume")]
  end

  subgraph ComputeNode["Worker Host (Non-Elevated)"]
    W["worker daemon\nLocal IdleGate + Policy\nWindows Job Objects"]
    C["go-test Container\n--network=none --read-only\nPID-1 Watchdog"]
    S["Private Service\n127.0.0.1 only\nICC-disabled bridge"]
  end

  LLM -->|MCP stdio| MCP
  Tab -.->|Blocked by Host/Origin/Cookie| BFF
  MCP -->|HTTPS Delegated Token| HTTP
  BFF -->|HTTPS Owner Token| HTTP
  CLI -->|HTTPS Owner Token| HTTP
  HTTP --> PG
  GRPC --> PG
  W -->|Outbound mTLS Only| GRPC
  Tray -->|Owner-ACL Files| W
  W --> C
  W --> S
```

### Trust Scope & Explicit Non-Goals (v1)

- **In scope:** Trusted owner code and owner-approved container/service profiles running on owner-controlled machines, with delegated coding agents restricted by allowlists, resource ceilings, and human approvals.
- **Out of scope (v1):** Multi-tenant untrusted third-party code execution (requires microVM/gVisor/Kata-class isolation), public unauthenticated web portals, and public internet ingress to private services.

---

## 2. Transport Security & Device Identity

### Separate Listeners & TLS 1.3
- The Controller binds two distinct TLS 1.3 listeners:
  - **HTTPS (`FABRIC_HTTP_ADDR`)**: Server-authenticated TLS for CLI, Dashboard BFF, MCP server, and one-time Worker enrollment.
  - **gRPC (`FABRIC_GRPC_ADDR`)**: Mutual TLS (`RequireAndVerifyClientCert`) exclusively for enrolled Workers.
- Workers open **outbound connections only**—home routers never need open inbound ports.

### Ed25519 Worker Enrollment & Per-RPC Revocation
1. An administrator issues a single-use, 32-byte (43-char base64url) enrollment token (`controller issue-token <owner>`) with a **10-minute** TTL. Only its SHA-256 digest is stored in PostgreSQL.
2. The Worker generates a fresh Ed25519 private key locally (never leaving the Worker machine) and sends a signed PKCS#10 CSR over server-authenticated HTTPS (`POST /v1/enrollments`).
3. The Controller ignores CSR identity/extension requests, allocates `W<n>`, issues a **30-day** `clientAuth` certificate with URI SAN `urn:fabric:worker:W<n>`, and records its fingerprint and token linkage atomically.
4. Every single unary gRPC RPC verifies the certificate chain, URI SAN, registered SHA-256 fingerprint, certificate validity, and active (non-revoked) database status—even on an already-established TLS connection.
5. Revoking a device (`controller revoke-device W<n>`) immediately rejects renewals and result reports (`PERMISSION_DENIED`) and triggers local teardown of active jobs and managed service containers.

---

## 3. Caller Isolation, Delegated Agents & Human Approvals

### Static Owner vs Delegated Agent Identities
- `callers.json` stores only SHA-256 digests of bearer tokens and hot-reloads on disk modification for zero-restart rotation and immediate revocation (`"revoked": true` or removal).
- Six **owner-only scopes** (`jobs:admin`, `approvals:decide`, `audit:read`, `sessions:admin`, `monitoring:read`, `services:manage`) are strictly prohibited on `"type": "delegated"` identities—rejected both at config load (`ParseCallers`) and at request time.
- Every resource (upload sessions, blobs, snapshots, jobs, artifacts, approvals, agent sessions) is scoped to `(owner, subject)`. Cross-subject lookups return `404 NOT_FOUND` to prevent enumeration.
- Blob deduplication is partitioned per `(owner, subject)` with random opaque on-disk storage keys, preventing cross-subject side-channel inference.

### Delegated Agent Hard Boundaries (`fabric-mcp`)
- Configuration (`FABRIC_MCP_CONFIG`) must live **outside every configured project root**; `fabric-mcp` refuses to start otherwise.
- `fabric-mcp` exposes exactly **12 typed, bounded tools** and deliberately excludes shell execution, arbitrary file read/write, profile editing, and approval decisions.
- All tool responses are size-bounded (`max_response_bytes`), artifact slices are capped (`<= 16 KiB`), and all workload-derived output is explicitly tagged `"untrusted_data": true` to defend against prompt injection.
- **Human-in-the-loop approvals (`P<n>`):** When an agent requests a `requestable_profiles` workload, the Controller returns `403 APPROVAL_REQUIRED` with an exact `approval_descriptor`. Only an owner-authenticated human (`fabric approvals approve P<n>` or Dashboard) can approve it; consumption is atomic and single-use (`UNIQUE(approval_id)` on `jobs`).
- **Owner admin-pause hold:** If an owner pauses a delegated agent's job via `jobs:admin`, the agent cannot resume it (`403 FORBIDDEN`) until an owner with `jobs:admin` resumes it.
- **Secret rejection in session state:** `agent_sessions.state_json` (max `16 KiB`) recursively rejects secret key names (`token`, `secret`, `password`, `api_key`, `private_key`, etc.) and secret value patterns (PEM blocks, `Bearer ...`, `sk-`, `ghp_`, `AKIA`, `xox?-`).

---

## 4. Offline Owner Priority & Zero-Content-Capture Privacy

### Local Authority Survives Controller Outages
- **Emergency stop (`worker stop` / Tray / Dashboard):** Writes an owner-ACL `stop` marker, terminates active Windows Job Object process trees (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`), and directly sweeps owned Docker service containers (`com.computefabric.kind=service`)—even if the Controller is down or the Worker daemon is unresponsive.
- **Monotonic lease stop deadlines:** Workers derive local stop deadlines strictly from monotonic elapsed time (`request_start + remaining_ms - 5000ms`), never wall clocks, and terminate processes locally if renewals cannot commit before the safety margin.
- **Fail-closed `policy.json`:** Malformed, oversized (`> 8 KiB`), or unreadable `policy.json` immediately transitions the Worker to `POLICY_ERROR` (`AVAILABILITY_BLOCKED`), never loosening owner priority.

### Strict Privacy Boundary
- **Activity detection (`internal/telemetry/activity_windows.go`):** Reads strictly `GetLastInputInfo` elapsed time, `GetTickCount64`, active console session ID, and default desktop accessibility (blocks on lock screen, RDP, fast user switching, or sleep/resume gaps).
- **Optional app-exclusion guard (`internal/telemetry/foreground_windows.go`):** Runs only when `blocked_executables` is configured; inspects only the lowercased foreground executable basename (`[a-z0-9][a-z0-9._-]{0,63}\.exe`).
- **Zero content capture (statically audited):** Zero calls to `SetWindowsHookEx`, `GetWindowTextW`, `GetClipboardData`, `OpenClipboard`, `BitBlt`, or screen-capture APIs.
- **Zero local-data exfiltration:** Foreground app names, quiet-hours schedules, pause reasons, and absolute local paths are stripped/excluded from gRPC heartbeats, `status.json` summaries, error messages, and Controller logs.

---

## 5. Workspace Snapshots, Container Sandboxing & Private Services

### Snapshot Capture Safety
- Local capture enforces cross-platform safe relative POSIX paths: rejects `..`, absolute paths, symlinks/junctions/reparse points, Windows reserved device names (`CON`, `NUL`, `COM1`, etc.), alternate data streams (`:`), and case/NFC collisions.
- Sensitive paths (`.git`, `.env*`, `*.pem`, `*.key`, `secrets/`, `*.secret`, `.aws/`, `.ssh/`) are excluded **before opening or reading file bytes**.
- Mid-capture or mid-upload local file edits abort with `ErrSourceChanged` (`RECAPTURE_REQUIRED`).

### Hardened `go-test` Containers & PID-1 Watchdog
- Images must be preloaded locally and pinned by immutable `sha256` digest (`--pull=never`); callers can never override images, entrypoints, mounts, or environment variables.
- Runtime flags: `--network=none`, `--read-only`, `--cap-drop=ALL`, `--security-opt=no-new-privileges:true`, non-root UID/GID `65532:65532`, `--restart=no`, cgroup v2 `--cpus`, `--memory`/`--memory-swap`, `--pids-limit`, read-only snapshot bind (`/workspace/src:ro`), bounded `/tmp` and `/cache/go-build` `tmpfs`, and zero host output mounts.
- Static Linux PID-1 watchdog (`cmd/watchdog`) enforces the lease deadline and runtime timeout inside the container PID namespace independently of the host Worker—if the Worker crashes, PID 1 exits on deadline expiry and the Linux kernel `SIGKILL`s all descendants.

### Private Service Isolation (`ADR-010`)
- Always-on services are refused on `FABRIC_IDLE_ONLY=true` Workers both at startup and on runtime `policy.json` changes.
- Service containers enforce `--pull=never`, `--read-only`, `--cap-drop=ALL`, `--security-opt=no-new-privileges:true`, non-root user, zero host volume mounts, a dedicated Worker-owned Docker bridge with inter-container communication disabled (`enable_icc=false`), and strict loopback binding (`127.0.0.1:<port>`).
- Optional service bearer tokens load strictly from `FABRIC_SERVICE_TOKEN_FILE` on the Worker host and fail closed if unreadable; tokens are never stored in PostgreSQL or returned to CLI/MCP callers.

---

## 6. Owner Web Dashboard BFF Security (`ADR-011`)

- Binds strictly to numeric loopback (`127.0.0.1` or `[::1]`).
- Holds Controller CA and owner bearer token strictly server-side; redacts current and recently rotated tokens from upstream errors and logs.
- Defends against both external browser tabs (DNS-rebinding `Host` check, `Origin`/`Sec-Fetch-Site`, CSRF token, strict CSP) and local same-machine processes (one-time 32-byte `#launch=<token>` exchanged for `HttpOnly; SameSite=Strict` session cookie, rotated immediately after first exchange).
- Verifies full SHA-256 digest and byte length on artifact downloads (max `16 MiB`, max `4` concurrent) and full-file previews (max `64 KiB`), serving downloads with `Content-Type: application/octet-stream`, `X-Content-Type-Options: nosniff`, and `Content-Disposition: attachment`.
