# Security Policy

Compute Fabric is built around strict local owner authority, zero-content-capture privacy, outbound-only Worker mTLS, and bounded coding-agent permissions. See [docs/security-and-privacy.md](docs/security-and-privacy.md) for the full threat model and trust boundaries.

## Supported Versions

| Version | Supported |
| --- | --- |
| `0.5.x-beta` / `main` | Yes |
| `< 0.5.0` | No |

## Reporting a Vulnerability

**Please do not open a public GitHub issue for security vulnerabilities.**

Use [**GitHub Private Vulnerability Reporting**](https://github.com/CinarAksoy/Compute-Fabric/security/advisories/new) on this repository to submit a confidential report.

Include as much of the following as possible:
- Affected binary or package (`cmd/controller`, `cmd/worker`, `cmd/fabric-mcp`, `cmd/fabric-dashboard`, `cmd/fabric-tray`, `sdk/*`, etc.)
- Tested OS, architecture, and configuration
- Minimal reproduction steps or proof-of-concept
- Which trust boundary is crossed

We aim to acknowledge reports within **72 hours** and share a triage assessment and remediation plan within **7 days**.

## In-Scope Security Boundaries

We treat bypasses of any of the following guarantees as high-priority security bugs:

1. **Local owner priority & offline stop:** Failing to block job admission, release processes, or honor local `worker pause` / `worker stop` / `policy.json` (fail-closed) when the owner is active or the Controller is unreachable.
2. **Privacy boundary:** Any capture or exfiltration of keystrokes, window titles, clipboard data, screenshots, local file paths outside authorized snapshots, or local foreground executable lists.
3. **Delegated coding-agent isolation (`fabric-mcp`):** Arbitrary command execution, escaping configured project roots, pre-read secret exclusion bypasses (`.git`, `.env*`, private keys), or a delegated identity granting/consuming owner-only scopes (`approvals:decide`, `jobs:admin`, `services:manage`, `audit:read`, `sessions:admin`, `monitoring:read`).
4. **Transport, enrollment & revocation:** mTLS client-certificate spoofing, per-RPC device revocation bypass, or token leakage into logs, exceptions, checkpoints, or browser storage.
5. **Container & loopback BFF isolation:** Escaping `--network=none --read-only` `go-test` container flags, bypassing the PID-1 lease watchdog, exposing `127.0.0.1` private services externally, or bypassing `fabric-dashboard` launch-token / CSRF / `Host` / `Origin` checks.

## Explicit Non-Goals (Out of Scope for v1)

As documented in [docs/security-and-privacy.md](docs/security-and-privacy.md#trust-scope--explicit-non-goals-v1):
- Running hostile, untrusted third-party tenants without microVM/gVisor-class kernel isolation.
- Attacks that already assume full local execution privileges under the same OS user account as the owner on the workstation.
