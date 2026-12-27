# Controller Step 2 · Build the Controller core

**Status — Controller implementation and local PostgreSQL acceptance complete (2026-12-27).** This is the Controller portion of roadmap Phase 1. The [Step 1 plan](controller-step-1.md) defines the handoff. Use the [v1 contract](../contracts/controller-v1.md), [HTTP schema](../../api/v1/openapi.yaml), and [Worker schema](../../proto/fabric/worker/v1/worker.proto) as the acceptance criteria.

**First milestone.** A client submits the sum job. PostgreSQL commits it, but the response disappears. After a Controller restart, the client repeats the submission and receives the original job ID. Exactly one queued job exists. Prove this before assigning work.

**End of Step 2.** A test client can enroll, claim that job, accept, renew, and report a supplied result through the actual Controller listeners. A separate HTTP client can read the saved result after restart. Step 3 connects the real CLI and Worker. Process execution, local stop enforcement, and the two-machine demonstration need their own runtime evidence.

## 2.1 Start the Controller with PostgreSQL

The first executable change replaces the scaffold print in `cmd/controller/main.go`. Keep startup and shutdown there and move database access into `internal/store/`.

- [x] Start `TestSubmitReplayAfterRestart` in `tests/integration/` as the first acceptance scenario. Build a harness that starts a Controller on temporary loopback ports, stops it, and starts a fresh process against the same isolated PostgreSQL database. Complete the assertions in 2.3.
- [x] Document a local PostgreSQL setup, a separate disposable test database, required configuration, and the exact commands to start and stop the Controller. Record the chosen Go database driver and migration approach.
- [x] Validate configuration, open a bounded connection pool, and check connectivity with a timeout. Log startup failures without credentials, tokens, private keys, or request bodies.
- [x] Define the startup sequence for schema checks, recovery, and listener readiness. Handle termination by stopping admission, draining requests within a deadline, and closing the pool. Clean up partial startup on failure.

**Exit check.** Start and stop twice against the same database. Verify missing configuration and an unreachable database cause a clear failure before accepting requests. The submission test remains pending through 2.2.

## 2.2 Make PostgreSQL enforce the invariants

A database constraint keeps two concurrent requests from making conflicting reservations even if both initially see the same free slot.

- [x] Add versioned migrations under `internal/store/`. Preserve stable owner and subject identity, submission keys, canonical job inputs and fingerprints, job state, retry budget, and the latest attempt reference.
- [x] Model enrollment token digests, registrations, certificate fingerprints, heartbeat snapshots, and attempts. Persist fencing tokens, renewal sequences, UTC deadlines, decline details, result bytes, truncation flags, and the original acknowledgment states needed for replays.
- [x] Enforce unique `(owner, subject, idempotency_key)`, unique job/assignment numbers, and at most one live attempt per job and per device. Use durable numeric ID allocation within v1 limits. Keep a closed latest attempt visible when a job requeues.
- [x] Document one lock order for every transaction. For example, lock registration and slot before job and attempt. Acquisition paths that discover a device through a job must recheck the association under lock. Serialize enrollment and administrative recovery on the token row.
- [x] Use PostgreSQL `clock_timestamp()` after acquiring locks for time decisions. Commit related mutations together. Acknowledge success only after commit. Test rollback and ambiguous commit recovery.

**Exit check.** Apply migrations to an empty database, run them again safely, then reconnect with data present. Exercise conflicting inserts from separate connections and verify failed transactions leave consistent state. Refuse to serve an incompatible schema.

## 2.3 Submit and retrieve jobs over HTTPS

Use `internal/transport/` for HTTP decoding and responses, `internal/identity/` for caller identity, and `internal/store/` for atomic persistence. Call these endpoints directly from integration tests until the CLI is ready.

- [x] Configure server TLS and scoped bearer credentials. Preserve owner and subject across token rotation. Enforce `jobs:submit` and `jobs:read` independently.
- [x] Implement `POST /v1/jobs`. Apply the contract's JSON, header, command, workspace, resource, and retry validation before writing. Normalize defaults and equivalent representations, preserve argument order, and store canonical bytes and their SHA-256 fingerprint.
- [x] Insert the job and submission identity atomically. Resolve concurrent submissions under the unique constraint. Return 201 for creation, 200 for a matching replay, and 409 for changed valid inputs. Include the original location on success.
- [x] Implement `GET /v1/jobs/{id}` for the submitting subject within the owner. Return the same 404 for foreign and unknown IDs. Test invalid requests, scope errors, and temporary database unavailability against the HTTP schema.

**First milestone test**

1. Send the contract's `sum` request for 1 through 100 with key `sum-01`. Arrange for the response to be lost after commit. Observe the stored ID independently.
2. Restart only the Controller. Repeat the request using the same identity and key. Expect 200, `replayed: true`, the same ID, and the same location.
3. Read the job and query PostgreSQL. Verify one `QUEUED` job, zero attempts, and zero execution charges.
4. Change the upper bound to 101 with the same key. Expect 409 and verify the original record is intact. Also race identical submissions and verify one creation.

**Exit check.** Pass `SubmitReplayAfterRestart` and `SubmitKeyConflict` on real PostgreSQL before proceeding to assignment.

## 2.4 Enroll Workers and track availability

- [x] Provide local administrator operations to issue, inspect, and revoke single-use enrollment credentials and revoke registrations. Document the lost-response recovery procedure.
- [x] Implement `POST /v1/enrollments`. Verify the signed Ed25519 certificate request, assign the device identity, and issue the v1 client certificate. Consume the token and register the certificate in one transaction. Test expiry, invalid requests, concurrent token use, rollback, and replacement.
- [x] Generate Go bindings from the versioned Worker schema with a reproducible command. Start a separate mutual TLS gRPC listener. Check certificate identity, registration, expiry, and revocation on every RPC, including reused connections. Apply v1 message limits and error mappings.
- [x] Implement `Heartbeat` and owner-scoped `GET /v1/devices`. Model the initial unknown state, the 15-second freshness boundary, and reserved slots independently. Heartbeats never renew leases.

**Exit check.** An enrolled test client can report capabilities. Verify discovery before and after heartbeat, cross-owner isolation, and rejection of a revoked certificate on an existing connection.

## 2.5 Assign jobs and commit results

Keep eligibility and transition rules in `internal/scheduler/`. Evaluate them against locked state in `internal/store/`. Exercise each operation through the generated gRPC client.

- [x] **ClaimWork.** Apply the contract's registration, freshness, readiness, replay, and busy checks in order. Select the oldest eligible job by numeric ID. Check ownership, platform, CPU, memory, command, and workspace. Atomically reserve the job and slot with a fresh fencing token and a 10-second offer.
- [x] **AcceptAttempt and RejectAttempt.** Verify the device, current attempt, token, state, and expiry. Charge once on acceptance and grant 30 seconds. A confirmed pre-launch decline releases the slot, requeues the job, and refunds any charge. Replays preserve deadlines and budget.
- [x] **RenewLease.** Extend only for the next sequence. Return remaining time for a duplicate last sequence. Reject old, skipped, and expired renewals.
- [x] **ReportResult.** Validate outcome, exit-code presence, and both bounded byte streams. Atomically record output, close the attempt, release the slot, and finish or requeue according to retry policy. Preserve matching latest acknowledgments. Reject conflicting or superseded reports.
- [x] Add effective expiry checks to updates, claims, job reads, and device discovery. An expired offer requeues without a charge. An expired accepted attempt consumes its charge and defaults to `LOST`. Share these rules with startup and periodic recovery.

**Exit check.** Race two clients for one job. Verify one reservation. Submit a test result containing `5050`, disconnect the client, and verify the HTTP representation decodes to the same bytes. Exercise retry exhaustion and stale tokens.

## 2.6 Recover after interruption and verify the complete Controller

- [x] Reconcile expired assignments before serving state-dependent requests at startup and every second while running. Preserve valid leases with their original deadlines. Test startup recovery failure and concurrent renewal, revocation, result, and expiry transactions.
- [x] Cover equality at expiry deterministically. Use a controlled evaluation instant in the database test harness and exercise the production clock path separately. Verify a request blocked on a lock uses the time after acquiring it.
- [x] Run the local exchange through HTTPS and mutual TLS with real PostgreSQL. Restart after the result commits, then repeat lookup while the test Worker is disconnected. Check that a late matching acknowledgment replay is safe and a superseded one fails.
- [x] Record setup, versions, commands, pass/fail/skip counts, and pending runtime checks. Run `go build ./...`, `go test ./...`, `go vet ./...`, the documented PostgreSQL integration suite, and `git diff --check`. Verify the database suite actually ran.

### Contract coverage and handoff

Use the [named scenarios](../contracts/controller-v1.md) below as test names. For rows requiring a Worker, implement the Controller assertions with a test client in Step 2 and leave the process and network assertions open until their prerequisites exist.

| Stage | Real PostgreSQL scenarios | Additional evidence required |
| --- | --- | --- |
| 2.3 | `SubmitReplayAfterRestart`, `SubmitKeyConflict` | Controller and database suffice |
| 2.4 | `EnrollmentRecoveryAndScopes` | Real Worker enrollment and credential replacement |
| 2.5 | `ConcurrentClaims`, `RetryFailureAndExhaustion`, `LostCompletionReply`, `ConflictingResultReplay` | Controller and database suffice |
| 2.5 | `SameWorkerClaimReplay`, `LostAcceptReply`, `DeclineRefund`, `RenewReplayAndDelay`, `RetryLossStaleResult` | Real Worker launch, decline, and deadline behavior |
| 2.6 | `OfferExpiry`, `ResultAtExactExpiry` | Controller and database suffice |
| 2.6 | `RestartBeforeExpiry`, `RestartAfterExpiry` | Real Worker renewal and cleanup |
| 2.6 | `LostWorkerDefault`, `RevokeDeviceDuringLease`, `OwnerLocalStopOffline`, `LocalAndRemoteSum` | Real Worker and two machines |

**Step 2 is complete when** all Controller assertions pass against PostgreSQL, the saved result survives a restart, and the verification record identifies every outstanding Worker and two-machine check. Step 3 can then replace the protocol test clients with the CLI and Worker executables.

## Implementation and verification record

The [local Controller guide](../controller-local.md) provides configuration, PostgreSQL and TLS setup, administrator operations, binding generation and exact verification commands.

### Transaction implementation

Every Controller process and local administrator command takes the same PostgreSQL transaction-scoped advisory lock before reading or writing the v1 state. Enrollment then also locks its token row. This single acquisition order serializes submission, slot allocation, attempt updates, expiry, and administrative recovery. The unique submission constraint and two partial unique indexes independently prevent duplicate identities and live reservations. PostgreSQL sequences cap each identifier at 18 digits and preserve allocation across restarts. Each operation samples `clock_timestamp()` after the lock and commits before its success acknowledgment. The initial scheduler scans queued jobs in numeric order for the first compatible job; this deliberate global serialization favors consistency and a simple lock order for v1.

Each test creates an isolated schema in a disposable PostgreSQL database. The listener tests build and launch the actual Controller executable. Their HTTPS clients trust a generated test authority; their gRPC clients present actual enrolled certificates. The submission test sends the request over TLS, observes the committed row independently, closes without reading the response, and restarts the process. The completion test supplies the four bytes `5050`, closes that Worker connection, restarts the Controller and retrieves the output over HTTPS.

### Verification on 2026-12-27

Windows/amd64, Go 1.27.5, PostgreSQL 17.5 in a temporary loopback cluster. Dependencies are pgx 5.7.6, gRPC Go 1.78.0 and protobuf Go 1.36.11. Bindings generated using libprotoc 31.1, protoc-gen-go 1.36.11 and protoc-gen-go-grpc 1.6.0.

| Check | Observed result |
| --- | --- |
| First milestone, `go test ./tests/integration -run 'TestSubmitReplayAfterRestart\|TestSubmitKeyConflict' -v -count=1` | PASS, 2 tests against PostgreSQL |
| `go build ./...` | PASS |
| `go test ./...` | PASS, DB-dependent cases skip without the test URL |
| `go vet ./...` | PASS |
| `go test ./tests/integration ./internal/store ./cmd/controller -count=1 -v` with the disposable database URL | PASS, 30 tests, 0 failures, 0 skips |
| `git diff --check` | PASS |
| Step 1 contract validator | PASS, 20 HTTP examples, 13 gRPC examples, all six RPCs, 61 Markdown links |

Twenty named contract scenarios passed their Controller assertions. Additional tests verified schema incompatibility and startup recovery failure, repeat startup and graceful draining, unique reservations and rollback, concurrent enrollment and expiry, submission rollback and temporary database-operation failure, eligibility and freshness, concurrency among renewal/result/revocation, wire validation and message limits, periodic reconciliation, and database-clock sampling after lock acquisition. The exact-expiry scenario uses a controlled evaluation instant on PostgreSQL. Other expiry scenarios advance stored deadlines in the isolated database to exercise recovery without long waits.

### Pending Step 3 and remote acceptance

| Evidence still required | Scenarios |
| --- | --- |
| Actual Worker credential persistence, replacement, and reconnect | EnrollmentRecoveryAndScopes |
| Actual process launch exactly once, pre-launch decline, renewal delays, local stop deadline, cleanup and stale report handling | SameWorkerClaimReplay, LostAcceptReply, DeclineRefund, RenewReplayAndDelay, RetryLossStaleResult, RestartBeforeExpiry, RestartAfterExpiry |
| Owner-priority process termination during a real partition and device revocation | LostWorkerDefault, RevokeDeviceDuringLease, OwnerLocalStopOffline |
| Real CLI and Worker calculating the sum across two machines, including the Oracle deployment | LocalAndRemoteSum |

These Worker/runtime scenarios exercised only the Controller side in Step 2. No GPU runtime, subprocess watchdog, offline owner-stop enforcement or Oracle deployment has been verified.
