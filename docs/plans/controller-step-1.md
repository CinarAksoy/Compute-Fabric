# Controller Step 1 · Define the first CPU job contract

**Status** — Contract deliverables complete and validated on 2026-12-27. Both architecture decision records are specified for Step 1 and pending maintainer review. The running Controller and PostgreSQL implementation begins in Step 2.

**Goal** — A CLI developer, a Controller developer, and a Worker developer should be able to implement the same job flow independently. Each should know which message comes next, what it means, and what to do if the reply never arrives.

Step 1 produces versioned interface definitions, examples, and rules for changing state. Step 2 implements the Controller and PostgreSQL transactions. The running two-machine demo comes later in roadmap Phase 1.

## The example every contract must support

Imagine the laptop submits an allowlisted CPU task that sums the integers from 1 through 100. The home Worker already has the program. The expected output is `5050`. Use these illustrative IDs throughout the examples.

| Exchange | What the Controller remembers |
| --- | --- |
| The CLI submits with key `sum-01`. Its connection drops before the response arrives. | Job `J1` is queued. A repeat with the same key, caller, and inputs returns `J1`. |
| Worker `W1` reports availability and claims the job. | Job `J1` is leased. Attempt `A1` is offered to `W1` with token 1 and an expiry. |
| The Worker accepts and receives a valid grant. | The Controller records `RUNNING`. The Worker checks local policy again before launch. |
| The Worker reports exit code 0 and output `5050`. | The Controller commits success and output together and releases the slot. |
| The CLI looks up `J1` after a Controller restart. | The same job ID returns the saved outcome, even if the Worker is offline. |

A **job** is the user's request. An **attempt** is one assignment to a Worker. A **lease** limits how long that assignment is valid. A **fencing token** increases with each new assignment so the Controller can reject messages from an older one.

## Implementation order

### 1.1 Agree on responsibilities and failure rules

Start with [ADR-001](../adr/0001-controller-and-worker-boundaries.md) and [ADR-002](../adr/0002-job-attempt-and-lease-protocol.md). Record each decision in the relevant ADR and keep its review status accurate.

- [x] Confirm the Controller owns durable state, the Worker owns local execution and emergency stop, and the CLI can disconnect after submission. Map caller identity and permissions to every operation.
- [x] Define the single Worker slot, CPU eligibility, heartbeat freshness, offer duration, running lease duration, renewal interval, and local stop margin. Document units, valid ranges, clock source, and how the Worker treats a delayed response.
- [x] Resolve how an explicit retry on failure affects the job state. The settled contract closes the failed attempt and atomically requeues the job only if retry policy and budget allow. Otherwise the job finishes as failed.
- [x] Define the retry budget for confirmed pre-launch declines versus ambiguous launches. Preserve the single-execution default and record how to handle an expired accepted attempt.

**Done when** the state table gives one outcome for every event, including a lease expiring exactly as a result arrives. Record any unresolved choice that would change a message or state transition before proceeding.

### 1.2 Specify the CLI and enrollment API

Delivered [`api/v1/openapi.yaml`](../../api/v1/openapi.yaml). OpenAPI describes what each HTTP request must contain and what a client can receive back.

- [x] Specify `GET /v1/devices`, `POST /v1/jobs`, and `GET /v1/jobs/{id}`. Define required fields, identifier formats, permissions, CPU requirements, command arguments, result limits, truncation indicators, and errors.
- [x] Specify how submission keys are scoped, how requests are normalized, and how the CLI distinguishes a replay from conflicting reuse. Include example requests and responses for the sum job.
- [x] Choose the enrollment route and define the one-time credential, proof of key ownership, device identity, certificate response, and recovery if the response is lost. Document expiration, reuse, and revocation behavior.

**Done when** an OpenAPI validator accepts the file, examples match their schemas, and a reader can follow submission through lookup using only the documented fields.

### 1.3 Specify the Worker protocol

Delivered [`proto/fabric/worker/v1/worker.proto`](../../proto/fabric/worker/v1/worker.proto). This file defines the messages the Worker exchanges with the Controller over gRPC. After 1.1, this work can proceed alongside 1.2.

| Operation | Contract to settle |
| --- | --- |
| `Heartbeat` | Report capabilities and availability. Keep device freshness separate from lease renewal. |
| `ClaimWork` | Return an offer or an explicit no-work response. Define polling delay and recovery from a lost offer response. |
| `AcceptAttempt` | Return the remaining grant. Repeated acceptance must preserve the deadline and prevent duplicate launch. |
| `RejectAttempt` | Distinguish confirmed pre-launch rejection from a possibly running process. |
| `RenewLease` | Define renewal timing, stale request handling, and the local deadline when renewal fails. |
| `ReportResult` | Include exit details and bounded output. Distinguish a matching replay from a conflicting or superseded report. |

- [x] Define field numbers, presence, units, enum defaults, and error codes. Derive Worker identity from its certificate. Specify checks for job ID, attempt ID, and fencing token on every attempt update.
- [x] Compile the schema with a Protocol Buffers compiler. Record the command and tool version. Check that common fields and states have consistent meanings across HTTP and gRPC.

**Done when** the schema compiles and every response tells the Worker whether it may launch, continue, stop, wait, or retry a request.

### 1.4 Walk through failures and hand off to Step 2

Delivered [`docs/contracts/controller-v1.md`](../contracts/controller-v1.md) with a transition table, message examples and named future test cases. For each case below, record the starting state, input, response, committed job and attempt states, and next permitted Worker action. Link to the schemas for field definitions.

| Case | Expected outcome to verify in the design |
| --- | --- |
| Same submission key, changed arguments | Conflict. The original job stays intact. |
| Two Workers claim one job, or one Worker claims twice | At most one live assignment per job and per Worker slot. |
| Offer expires without acceptance | Release the slot and return the job to the queue. |
| Acceptance reply is lost | No launch without a valid grant. A repeated acceptance cannot extend the lease. |
| Worker disappears after acceptance | With default policy the attempt and job become `LOST` at expiry. The Worker enforces its own stop deadline. |
| Explicit retry creates `A2` and `A1` reports late | Reject the old token. Preserve `A2` and its result. |
| Controller restarts before or after expiry | Preserve a valid lease. Reconcile expired assignments before accepting stale updates. |
| Device revoked or owner triggers local stop | Refuse further grants to a revoked device. A local stop works even while disconnected. |
| Completion reply is lost | A matching replay returns acknowledgment. Conflicting output cannot replace a committed result. |

## Step 1 completion checklist

- [x] ADRs, both schemas, and the worked example agree on identifiers, permissions, transitions, deadlines, and retry behavior.
- [x] Record reproducible schema validation commands and results. Check local document links and run `git diff --check`.
- [x] Turn each walkthrough into a named future test case and identify which require a real database, a running Worker, or two machines. Track runtime results separately from contract review.

The [validation record](../contracts/controller-v1.md#8-contract-verification) contains reproducible commands and observed results. All schema and example checks passed. The runtime cases remain future tests; see the contract walkthroughs for their prerequisites.

## First test in Step 2

Submit the example job, restart the Controller, repeat the submission with the same key, and verify one queued job with the original ID. Add assignment and execution after that passes.
