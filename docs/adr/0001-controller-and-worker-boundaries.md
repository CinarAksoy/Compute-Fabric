# ADR-001 · Controller, Worker, and deployment boundaries

**Status:** Specified for Step 1, pending maintainer review and runtime verification.

## Decision

Run one Go Controller process with PostgreSQL as its durable store. Keep the HTTP API, enrollment, scheduler, and recovery loop in that process. The CLI and Worker are separate executables. First run all three locally, then run the same authenticated workflow with the Controller on Oracle and a Worker on a separate machine.

| Component | Authority |
| --- | --- |
| Controller | Authorizes callers, stores jobs and attempts, assigns work, accepts results, and reconciles expired leases. |
| Worker | Reports capabilities and availability, rechecks local policy when assigned work, runs and stops processes, and reports outcomes. Local emergency stop remains available during disconnection. |
| CLI | Submits work and queries jobs using the caller's credentials. |
| PostgreSQL | Holds the durable queue, device registrations, assignments, and results. Keep it reachable only by the Controller and authorized administrators. |

## Version 1 interfaces

| Caller | Transport and identity | Operations for the first demo |
| --- | --- | --- |
| CLI | HTTPS JSON under `/v1`, with a scoped bearer token carrying a stable subject and owner | `GET /v1/devices` requires `devices:read` and lists the owner's devices. `POST /v1/jobs` requires `jobs:submit`. `GET /v1/jobs/{id}` requires `jobs:read` and returns only jobs submitted by that subject within its owner. |
| New Worker | `POST /v1/enrollments` over server-authenticated TLS using a short-lived, single-use bearer token | Register a locally generated Ed25519 key through a signed PKCS#10 CSR and receive a device certificate and identity. The token has enrollment authority only and binds the new registration to its owner. |
| Enrolled Worker | Outbound unary gRPC calls using mutual TLS, with versioned worker contracts in `proto/` | `Heartbeat`, `ClaimWork`, `AcceptAttempt`, `RejectAttempt`, `RenewLease`, `ReportResult`. The Controller derives the Worker identity from its certificate and checks the device registration on each request. |

Use separate CLI/enrollment and Worker listeners so the Worker listener can require client certificates on every connection. The Worker verifies the Controller's server identity. Use distinct authorization scopes for enrollment, job submission, and reads. Only the assigned Worker may acknowledge or update its attempt. Keep private keys and tokens out of logs and job payloads. Provide a way to revoke a device registration before the remote demo. The Controller refuses new operations for that device and stops renewing its leases.

## Enrollment and revocation

An authorized Controller administrator provisions a random 32-byte enrollment token (unpadded base64url), scoped to one owner, with a ten-minute lifetime. Store only its SHA-256 digest and issuance, expiry, consumption and revocation metadata. Reject an expired, consumed, revoked or unknown credential with the same authentication error. Token issuance and device revocation use an authenticated administrative mechanism in Step 2; there is no public administrative API in this contract.

The Worker generates its own Ed25519 key pair and signs a PKCS#10 CSR. Verify its signature and key type, ignore requested certificate identities/extensions, and assign a new `W`-prefixed device ID. Issue a client-authentication certificate with URI SAN `urn:fabric:worker:<device_id>`, a 30-day validity, and the registered certificate fingerprint. Commit the registration and token consumption together, before returning the certificate and issuer chain. The Worker keeps its private key locally and verifies the returned identity, key, chain and validity before connecting. A gRPC call requires a trusted certificate, the registered fingerprint, a matching device identity, and an active device registration. Check certificate expiry and registration inside each operation, even on an existing TLS connection.

If enrollment commits but its response is lost, an administrator revokes the orphaned registration associated with that token and supplies a new token. Re-enrollment creates a new device ID and uses a new key. The same process replaces expired or compromised certificates. Revocation, expiry and attempt updates serialize on the registration. A revoked or expired registration receives no further grants or result acknowledgments; its existing reservation remains until expiry under ADR-002. The Worker stops on an authorization failure or at its local deadline, whichever occurs first.

The [HTTP schema](../../api/v1/openapi.yaml) and [Worker schema](../../proto/fabric/worker/v1/worker.proto) define the wire fields. The [Controller v1 contract](../contracts/controller-v1.md) defines identifiers, normalization, authorization checks, and the full exchange.

Workers poll for assignments when ready. A heartbeat reports availability. A separate renewal confirms that a particular assignment is still valid. These roles let the Controller observe an idle Worker and track an active attempt independently. An unavailable Controller blocks new work. The Worker maintains a local deadline for existing work as described in [ADR-002](0002-job-attempt-and-lease-protocol.md).

## First deployment

- Start locally with a single Controller, PostgreSQL, and one Worker under a dedicated non-admin account. Use the same protocol and authentication boundaries for the remote demo. Once the local workflow passes, move the Controller and database to the Oracle environment and test with the actual remote Worker.
- Use the preinstalled, allowlisted `sum` CPU command with an explicit argument list and the local `demo` workspace. The Controller and Worker validate the argument range. The Worker maps the command and workspace IDs to locally configured paths, starts the process directly, and applies owner policy and resource admission. Limit runtime and captured output. Persist the bounded output with the result so the CLI can retrieve it after restart.
- The Controller persists coordination metadata and the demo result. Workspace transfer, the artifact service, GPU scheduling, checkpoint transport, and other public operations in the [interface sketches](../interfaces.md) are later work.

## Consequences

There is one source of truth for job state and one Controller endpoint for Workers to reach. A Controller restart leaves stored jobs intact, while an extended outage can interrupt running jobs when their leases expire. A contained first deployment lets us test that behavior before introducing more scheduling policies or deployment components.
