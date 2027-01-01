# Controller v1 · CPU and GPU job contract

The versioned [HTTP API](../../api/v1/openapi.yaml) and [Worker protocol](../../proto/fabric/worker/v1/worker.proto) are the interface definitions for [Controller Step 1](../plans/controller-step-1.md). This document supplies their state and failure semantics. Decisions are recorded in [ADR-001](../adr/0001-controller-and-worker-boundaries.md) and [ADR-002](../adr/0002-job-attempt-and-lease-protocol.md). The contract is ready for maintainer review and Step 2 implementation.

## 1. Participants and identity

| Participant | Responsibility | Identity and authorization |
| --- | --- | --- |
| CLI | Submit and look up jobs, discover devices | Server-authenticated HTTPS. Bearer credential maps to a stable subject and owner. Rotating a token preserves that subject. |
| Controller | Serialize state changes, schedule, enroll, recover and serve durable results | Owns the database credentials, signing authority, and server TLS keys. |
| Worker | Advertise resources, poll, enforce local policy, execute and stop the process tree, return results | Outbound mTLS to a separate Worker listener. Identity is the registered certificate URI SAN and fingerprint. |
| PostgreSQL | Store the authoritative state | Controller and authorized database administrators have access. |

Each CLI operation has a separate scope. `GET /v1/devices` requires `devices:read` and returns registrations belonging to the owner, including revoked and expired devices. `POST /v1/jobs` requires `jobs:submit`. `GET /v1/jobs/{id}` requires `jobs:read` and returns only the submitting subject's jobs within that owner. An authenticated caller with a missing scope receives 403. Unknown and inaccessible job IDs receive the same 404. A Worker can operate only on its own registration and assigned attempts, and can claim only jobs belonging to its owner. All six Worker RPCs require a current registered certificate. Enrollment tokens authorize only `POST /v1/enrollments`.

Job, attempt and device IDs are opaque, type-prefixed positive decimal identifiers, with up to 18 digits and no leading zeros. Allocate them uniquely within their type and never reuse them, including after restart. The examples use `J1`, `A1`, and `W1`. The fencing token is a positive per-job assignment number, initially 1 and increasing by 1 on every new offer, including after decline or offer expiry. Represent the token as `uint64` in gRPC and a decimal string in JSON. Its maximum is 999999999999999999. Preserve uniqueness and fail allocation without committing changes if the ID or token space is exhausted.

## 2. HTTP requests and enrollment

### Submission, normalization and discovery

Requests with bodies use `application/json` encoded as UTF-8 and a maximum of 16,384 raw bytes. Reject malformed JSON, duplicate property names, unknown fields, invalid types or out-of-range values. The idempotency header is case-insensitive by name and its 1–128 character value is case-sensitive. Reject absent or repeated header values. Validate before persisting. The CPU command `sum` in workspace `demo` takes two inclusive endpoints between 1 and 1,000,000 represented as canonical decimal strings, with the first no greater than the second. The Step 5 additive GPU extension defines `gpu_demo` and its required GPU capability below. Map these identifiers to locally configured preinstalled executables and a directory. Pass the arguments directly as an argument vector. Use integer arithmetic capable of representing the full sum of the supported range.

Normalize valid submission bodies before checking the key. Fill omitted `requirements.os` and `requirements.architecture` with `ANY`, and omitted `retry_policy` with `{max_execution_attempts: 1, retry_on_failure: false, retry_on_loss: false}`. Preserve argument strings and their order exactly. JSON member order, insignificant whitespace, equivalent string escapes, and equivalent integer number spellings have no effect. Explicit nulls and partial retry-policy objects are invalid. Compare the normalized typed fields, storing their canonical representation and a SHA-256 fingerprint. For byte-level reproducibility, the canonical representation is the following object serialized as compact UTF-8 JSON with members in the displayed order, canonical decimal integer numbers and no extra whitespace or trailing newline. All v1 strings are constrained ASCII.

```json
{"command_id":"sum","arguments":["1","100"],"workspace_id":"demo","requirements":{"logical_cpu_cores":1,"memory_mib":64,"os":"ANY","architecture":"ANY"},"timeout_seconds":60,"retry_policy":{"max_execution_attempts":1,"retry_on_failure":false,"retry_on_loss":false}}
```

The unique submission identity is `(owner, subject, idempotency_key)`. Insert the job and identity atomically. Same normalized input returns 200 with `replayed: true` and the original ID, regardless of current job state. A new job returns 201 with `replayed: false`. Both return `Location: /v1/jobs/J1` for this example. Different valid input with the same identity returns 409 `IDEMPOTENCY_CONFLICT`. Retain the submission mapping for the life of the v1 database. The CLI must keep its key and inputs until it knows the outcome. On transport failure or 503, retry with them unchanged.

Device discovery returns the last committed capability and availability snapshot. Before the first heartbeat, both `capabilities` and `last_heartbeat_at` are null, `availability` is `UNKNOWN`, and `fresh` is false. A device is fresh only when its registration is active and the database time is strictly before `last_heartbeat_at + 15 seconds`. `slot_reserved` is true only for a live OFFERED or RUNNING attempt (including on a revoked registration until its expiry). Reconcile expired reservations before returning discovery or job status. Heartbeat availability is advisory and does not free a reserved slot. A device may be BLOCKED or stale and still have a live reservation. Job lookup includes the normalized spec and latest assigned attempt, even if the attempt is closed. The latest attempt's result is present exactly for SUCCEEDED/FAILED attempts. A QUEUED job may therefore display a failed previous attempt. The job state determines whether execution as a whole is finished.

| HTTP status | Error code or result | CLI action |
| --- | --- | --- |
| 200 / 201 | Successful read, replay, or committed submission/enrollment | Save the returned ID or certificate. |
| 400 | `INVALID_ARGUMENT` | Correct the input. |
| 401 | `UNAUTHENTICATED` | Obtain valid credentials. For enrollment, reconcile the token via the administrator. |
| 403 | `FORBIDDEN` | Obtain the required scope. |
| 404 | `NOT_FOUND` | Check job ID and caller identity. |
| 409 | `IDEMPOTENCY_CONFLICT` | Keep the original submission; use a new key for another job. |
| 413 / 415 | `PAYLOAD_TOO_LARGE` / `UNSUPPORTED_MEDIA_TYPE` | Correct the request. |
| 503 | `UNAVAILABLE` | Retry reads or the same submission key. For enrollment, reconcile the token before enrolling again. |

### Enroll W1

1. An authorized Controller administrator creates a single-use enrollment credential for the owner. The credential is 32 random bytes encoded as 43 unpadded base64url characters. It expires ten minutes after issuance, at equality with database time. The token can be revoked until consumed. The Controller stores its SHA-256 digest and token state, including the registration ID if consumed.
2. The Worker verifies the Controller's HTTPS identity against configured trust, generates an Ed25519 key locally, and sends `POST /v1/enrollments` with the token in `Authorization: Bearer ...`, a display name `home-worker`, and `csr_pem` containing a signed PKCS#10 CSR. The signature proves key possession; the token proves enrollment authority. The private key stays on the Worker.
3. The Controller verifies the signature and key, assigns `W1`, generates a 30-day client-auth certificate with URI SAN `urn:fabric:worker:W1`, records its fingerprint and expiry and links the token to the registration. The certificate's `notBefore` is the issuance time and `notAfter` is issuance plus 30 days. Ignore CSR identity and extension requests. Lock the token and check its validity when committing registration and consumption. Failed validation or transaction rollback leaves the token unconsumed.
4. The 201 response carries `device_id`, `certificate_pem`, `issuer_chain_pem` (issuer first, root last) and `expires_at`. The Worker verifies the key match, identity, certificate usage, validity and chain against preconfigured trust and saves the credentials. It uses those credentials on the separate mTLS listener. Enrollment tokens and CLI bearer credentials provide no Worker RPC authority.
5. If the reply is lost, the administrator checks the token record. If it committed, revoke `W1` and issue a new token; if it did not commit, revoke the outstanding token and issue a new one. Revoke/check and enrollment must serialize on the token record. The Worker generates a new key and enrolls under a new device ID. The old credential must never be reactivated. Certificate replacement uses the same administrative flow, and revocation/expiry is checked on every RPC, including on already established connections.

## 3. Scheduling and time

| Rule | Value and meaning |
| --- | --- |
| Heartbeat | Send every 5,000 ms, including during execution. Freshness is strictly less than 15,000 ms since the Controller committed the heartbeat. |
| Single slot | One live OFFERED or RUNNING attempt per device and per job. The Controller reservation and the local process slot are separate checks. |
| Capability match | `READY`, fresh, active registration, same owner, free Controller slot, required OS/architecture or `ANY`, sufficient allocatable logical cores and memory, and a supported command/workspace pair. CPU cores are 1–64 requested, 0–64 advertised; MiB is 1–1,048,576 requested, 0–1,048,576 advertised. |
| Selection | Choose the oldest eligible queued job by original submission ID (numeric order). Ineligible jobs do not prevent later eligible jobs from being claimed. |
| Claim polling | Wait 2,000 ms after no work, a claim transport failure or closing a local assignment before polling again. Send a fresh heartbeat when readiness changes or freshness is stale. |
| Offer | 10,000 ms from allocation. Offers authorize acceptance only. |
| Running lease | 30,000 ms from acceptance or a newly committed renewal. |
| Renewal | Send every 10,000 ms from the previous successful grant request's start. Retry transport failures using the same renewal sequence after 1,000 ms, only while safe time remains. |
| RPC timeout | At most 3,000 ms per call. Bound acceptance and renewal calls by the applicable local deadline. |
| Stop margin | 5,000 ms. The Worker must have stopped the process tree by the derived local deadline. |
| Runtime | 1–300 seconds of elapsed time from launch. Stop on timeout independently of the lease. |
| Reconciliation | Before serving mutable or state-dependent operations and at Controller startup; periodic scan every 1,000 ms. |

All constants above are fixed for v1. Persist expiry in UTC using PostgreSQL `clock_timestamp()` sampled after acquiring locks. A lease is valid only while `now < expires_at`. At equality, expiry is effective even before the reconciliation loop writes it. The database clock must be synchronized without backward steps during live leases. The Worker needs no shared wall clock for deadlines: for a grant sampled at the Controller, compute `local_deadline = monotonic_request_start + remaining_ms - 5000 ms` using the monotonic start time of the particular successful call (including a retry). Remaining time is rounded down, bounded by the configured lease duration, and sampled at the authoritative evaluation time. An offer is usable for acceptance only until `claim_request_start + offer.remaining_ms`; bound the acceptance call accordingly. Zero remaining time provides no safe authorization.

For example, an acceptance sent at local monotonic time 2,000 ms returning 30,000 ms gives a local stop deadline of 27,000 ms. A reply arriving at 27,000 ms is unusable. If the old local deadline has already passed, a later renewal cannot revive that execution. Begin termination early enough for the entire process tree to exit by the local deadline. Use a watchdog that can enforce elapsed time across suspension or finish cleanup before the Worker advertises readiness on resume. If the platform cannot enforce this, do not advertise CPU availability on it until that capability is established. A Controller restart is transparent until the lease expires; a Worker restart must clean up its prior process tree and must never relaunch an old attempt. Track local launch state and never launch an attempt twice, including after repeated acceptance responses.

## 4. Worker RPC semantics

Message names and field numbers are defined in the [proto](../../proto/fabric/worker/v1/worker.proto). All RPCs are unary. All message fields referenced as mandatory in this document must be present. Proto3 message fields have presence; scalar zero/empty and enum `UNSPECIFIED` are invalid for mandatory IDs, positive quantities and enum fields. Capability counts can be zero; retry flags default to false, and repeated fields may be empty where allowed. `exit_code` and `confirmed_never_launched` and `truncated` have explicit scalar presence. Reject unknown enum values and invalid field combinations. Require all nested messages in a request, except absent exit code where permitted. Enforce a maximum serialized gRPC message of 65,536 bytes and validate logical field limits after decoding. Use the generated protobuf types; examples use textproto notation, where integer fields are numeric and bytes are escaped raw data.

On every attempt update, authenticate the Worker, find the job/attempt pair, verify assignment to that Worker, current attempt ID and fencing token, then reconcile any effective expiry. All checks and changes serialize with updates to registration, job and slot. A terminal replay is allowed only if the referenced attempt is still the latest and the committed decline or report payload matches. An old assignment is stale even if its payload matches a previously committed result.

| RPC | Request and successful response | Worker action |
| --- | --- | --- |
| `Heartbeat` | Latest capabilities, availability. Response returns `recorded_at` and `next_heartbeat_ms: 5000`. | Keep reporting. No grant is implied. During a live process advertise BUSY or BLOCKED. |
| `ClaimWork` | Empty request. Reconcile slot/job; if fresh and READY with an existing live OFFERED attempt, return that same offer and remaining time. Otherwise allocate the oldest eligible job atomically, or return `no_work` with delay and reason. | Validate offer and local policy; accept or decline. For no work, wait; refresh heartbeat if stale. A RUNNING slot cannot produce another offer. |
| `AcceptAttempt` | Attempt reference. Valid OFFERED becomes RUNNING, sets new expiry and charges budget. A repeat on a valid RUNNING attempt returns the remaining current grant with `replayed: true`. | Launch only once after a usable grant and a final local check. If certain launch was never attempted and now blocked, send a decline. |
| `RejectAttempt` | Reference, explicit `confirmed_never_launched: true`, and reason. On a valid OFFERED/RUNNING attempt, close as DECLINED, requeue and release. Refund the charge if RUNNING. | Never launch this attempt. If launch was attempted or its absence is uncertain, stop/confirm exit and report a result if known, or let the lease expire. |
| `RenewLease` | Reference and sequence starting at 1. Next sequence advances expiry, a repeat of the last sequence returns the existing remaining grant. Older or skipped sequences fail. | Continue only with valid local authorization; use the returned sequence to correlate the response. Stop by the prior deadline if a new usable grant never arrives. |
| `ReportResult` | Reference, outcome, exit details, stdout, stderr. Requires a valid RUNNING attempt and confirmation of process exit or start failure. Commit the result, close the attempt, update the job and free the slot in one transaction. | Stay stopped. On uncertain commit, resend the identical payload. Successful acknowledgment includes the committed job and attempt states and `replayed`. |

Claim evaluates the registration first, then stale heartbeat (`HEARTBEAT_STALE`), availability other than READY (`NOT_READY`), existing valid offer replay, running reservation (`SLOT_BUSY`), then eligibility (`NO_ELIGIBLE_JOB` if none). An offer replay retains the original expiry. A lost claim response can therefore be recovered by polling; after expiry a new claim may allocate a new attempt. Claims from different Workers must serialize even if both have seen the same queued job. Workers serialize local assignment-changing operations and maintain an irreversible local launch/stop state. A timed-out RPC may have committed; ignore responses for abandoned local operations or closed assignments. Heartbeat snapshots may arrive late, so readiness is rechecked locally regardless of Controller admission.

The Worker retries ambiguous acceptance with the same reference, bounded by its safe timing and original offer window. If acceptance already committed, a repeat cannot extend the lease. If there is no usable reply before the offer window closes, do not launch. A Worker that knows it never attempted launch may send a confirmed decline; otherwise expiry reconciles the assignment. Renewals are sequential. Assign sequence 1 to the first renewal; after a successful reply increment by one. A fresh renewal is valid solely for a live RUNNING attempt, and sets expiry to database time plus 30 seconds. An acknowledgment of the last renewal sequence returned after its deadline is stale. A duplicate `AcceptAttempt` can return the current running grant but cannot cause another process launch. After a local stop or timeout the Worker never resumes that attempt, even if the Controller still considers the lease valid.

### gRPC failures

| gRPC status | Condition | Worker action |
| --- | --- | --- |
| `UNAUTHENTICATED` | Missing/untrusted/expired certificate (TLS may fail before an RPC) | Block new work and stop an active process immediately. |
| `PERMISSION_DENIED` | Revoked or mismatched registration, or attempt assigned to a different Worker | Block the affected assignment and stop it if active. |
| `INVALID_ARGUMENT` | Missing/invalid fields, unknown enums, invalid result or false/missing pre-launch confirmation | Correct the request if safe; never infer a grant from an error. |
| `NOT_FOUND` | Unknown job/attempt pair | Discard the affected assignment; stop its process if active. |
| `FAILED_PRECONDITION` | Superseded reference/token, expired lease, disallowed state or wrong renewal sequence | Discard the offer or stop the affected process. A stale result cannot be committed. |
| `ALREADY_EXISTS` | Latest closed decline/result has a different payload on replay | Retain the original outcome, discard local pending report and surface conflict. |
| `RESOURCE_EXHAUSTED` | Serialized message too large | Correct size within limits; no grant. |
| `UNAVAILABLE`, `DEADLINE_EXCEEDED`, `CANCELLED`, `UNKNOWN`, `INTERNAL` or lost transport response | Outcome may be unknown | Retry a safe request with identical operation identity and payload. Never extend a local deadline because of failure. Stop by the previous deadline. |

An error response carries the standard gRPC status and a bounded human-readable message. Status drives behavior; the Worker does not parse error text. An invalid message or unmatched authorization must not commit that requested update. Independent lease reconciliation can still close an already expired record. For ambiguous or terminal errors while reporting completion, keep the process stopped. Retry transport failures with the exact result until the Controller acknowledges or returns a definitive error. A Worker may report a known outcome after its local stop deadline if the Controller's lease remains valid. No successful decline or result response grants execution authority.

### Output and retries

Capture the first 16,384 bytes of stdout and the first 16,384 bytes of stderr separately, draining/discarding additional bytes so a process cannot hang on a full pipe. Set each `truncated` flag explicitly to true if and only if bytes were discarded due to the limit. Both streams may contain arbitrary bytes, including empty data. The result uses bytes over protobuf and canonical padded RFC 4648 base64 over HTTP. The Controller checks decoded lengths and that truncated streams are full. The API's encoded-length limit alone cannot enforce decoded size or canonical padding bits. `EXITED` requires the observed signed 32-bit exit code (map Windows 32-bit exit values to signed two's-complement); zero means success. `START_FAILED` means launch was attempted but failed, and has no exit code. `TIMED_OUT` and `LOCAL_STOP` are failures even if an observed final exit code is zero; include the exit code only when known. If the process outcome or exit is uncertain, do not fabricate a result. Keep local admission blocked until cleanup and let the lease expire.

Initial retry policy allows one execution attempt, with failure and loss retry disabled. Explicit retry policy allows 1–3 execution attempts. Offers never consume that budget. Acceptance charges one; a valid confirmed never-launched decline refunds it. Offers can expire or be declined indefinitely without consuming execution budget. A failure or loss consumes the accepted charge, with one owner-priority exception: when a running attempt reports `LOCAL_STOP` with `local_stop_reason: OWNER_ACTIVITY` and cancellation was not requested, the Controller closes the attempt as `FAILED`, requeues the job as `QUEUED` regardless of `retry_policy`, and refunds the execution attempt charge (`execution_attempts_used = max(0, used - 1)`) so owner-activity preemption never consumes a retry attempt. Manual `LOCAL_STOP` without `OWNER_ACTIVITY` (such as emergency `worker stop`) follows `retry_policy`. Otherwise, if `retry_on_failure` or `retry_on_loss` respectively is true and `execution_attempts_used < max_execution_attempts`, close the old attempt and requeue atomically. Otherwise close the job as FAILED or LOST. Every new assignment has a new attempt ID and token. Retries are intended for work whose side effects are safe to repeat.

Compare result replays by outcome, exit-code presence/value, raw stdout/stderr bytes and both truncation flags. Compare declines by confirmation and reason. Store the committed acknowledgment states with the attempt or derive them from the committed transition, so a matching latest replay produces the same job/attempt states and `replayed: true`. No replay changes the budget, output, deadline or slot.

## 5. State transitions

`—` indicates no record. The retry conditions require usage to be less than the configured maximum after charging. All durable mutations below are atomic.

| Before job / latest attempt | Event and condition | After job / latest attempt | Response / next Worker action |
| --- | --- | --- | --- |
| — / — | New valid submission | QUEUED / — | 201; await claim. |
| Any | Same submission identity and normalized body | Same | 200 replay; no Worker action. |
| Any | Same identity, changed valid body | Same | 409; original preserved. |
| QUEUED / — or closed | Eligible claim | LEASED / OFFERED | New reference and 10 s offer. Slot reserved; check policy. |
| LEASED / OFFERED | Same Worker claim, fresh and READY, before expiry | LEASED / OFFERED | Same reference and remaining offer; no new token. |
| Any | Claim has no eligible assignment | Same | No-work reason; wait. |
| LEASED / OFFERED | Valid accept before expiry | RUNNING / RUNNING | 30 s grant, budget charge; launch only once if safe. |
| RUNNING / RUNNING | Duplicate valid accept | RUNNING / RUNNING | Remaining grant, no extension; no duplicate launch. |
| LEASED / OFFERED | Confirmed pre-launch decline before expiry | QUEUED / DECLINED | Acknowledge and release; no execution charge. |
| RUNNING / RUNNING | Confirmed pre-launch decline before expiry | QUEUED / DECLINED | Acknowledge, release and refund; never launch. |
| RUNNING / RUNNING | Valid next renewal sequence | RUNNING / RUNNING | New 30 s grant. |
| RUNNING / RUNNING | Valid duplicate last renewal sequence | RUNNING / RUNNING | Remaining grant, no extension. |
| RUNNING / RUNNING | Old/skipped renewal sequence | RUNNING / RUNNING | `FAILED_PRECONDITION`; stop. |
| RUNNING / RUNNING | Valid result, EXITED with code 0 | SUCCEEDED / SUCCEEDED | Commit result, release slot; acknowledge. |
| RUNNING / RUNNING | Valid result, `LOCAL_STOP` with `local_stop_reason: OWNER_ACTIVITY` (not cancelled) | QUEUED / FAILED | Commit result, refund execution charge, release slot; acknowledge. |
| RUNNING / RUNNING | Valid failing result (including manual `LOCAL_STOP` without `OWNER_ACTIVITY`), failure retry and budget | QUEUED / FAILED | Commit result, release slot; acknowledge. |
| RUNNING / RUNNING | Valid failing result, otherwise | FAILED / FAILED | Commit result, release slot; acknowledge. |
| LEASED / OFFERED | Time >= offer expiry | QUEUED / EXPIRED | Release, no execution charge; late update fails. |
| RUNNING / RUNNING | Time >= lease expiry, loss retry and budget | QUEUED / LOST | Release; late update fails. |
| RUNNING / RUNNING | Time >= lease expiry, otherwise | LOST / LOST | Release; late update fails. |
| QUEUED / DECLINED | Matching decline replay, still latest | Same | Acknowledge with replay flag; no further action. |
| QUEUED or FAILED or SUCCEEDED / FAILED or SUCCEEDED | Matching result replay, still latest | Same | Acknowledge with replay flag and original states. |
| Latest closed decline/result | Conflicting same-type replay | Same | `ALREADY_EXISTS`; discard pending update. |
| Any | Wrong reference/token, invalid state, superseded update | Same (after any expiry reconciliation) | Error according to section 4; stop/discard. |
| Any | Heartbeat, authorization failure or revocation | Same (after any expiry reconciliation) | Update device snapshot or credential status only. Stop on authorization failure. |

Closed attempts have no outgoing state transitions. Terminal jobs (SUCCEEDED, FAILED, LOST) have no outgoing state transitions. A queued job's latest closed attempt remains visible until a new attempt replaces it as latest. At a deadline, the expiry rows win over accept, renew, reject and result rows. A committed result replay is applicable only to an already closed latest attempt, so its old lease deadline is irrelevant. For example, if a valid result commits before expiry but the acknowledgment disappears, replay after expiry still acknowledges that result. If the first result arrives at equality, expiry wins and the report is rejected.

The Controller must serialize concurrent changes to the registration/slot and job/attempt (including expiration and revocation). Step 2 must establish a consistent lock order, unique constraints for idempotency and live reservations, and transactional checks for current attempt and token. Sample the database clock under those locks at the decision point. On transaction failure, roll back all requested changes. Return success only after the transaction commits; a retry after unknown commit must observe the durable state. On startup, reconcile expired attempts before serving work, lookup or updates; preserve live leases and their original deadlines.

## 6. Worked sum job

Enrollment creates `W1`. From this point, the CLI and Worker can act independently. Concrete HTTP examples for discovery, submission, replay, conflict and lookup are in the [OpenAPI document](../../api/v1/openapi.yaml).

1. At `10:00:00Z`, W1 sends a heartbeat. The Controller commits READY and an allocatable capability snapshot.

   ```textproto HeartbeatRequest
   capabilities {
     os: OPERATING_SYSTEM_WINDOWS
     architecture: ARCHITECTURE_AMD64
     logical_cpu_cores: 4
     memory_mib: 4096
     supported_commands { command_id: "sum" workspace_id: "demo" }
   }
   availability: AVAILABILITY_READY
   ```

   ```textproto HeartbeatResponse
   recorded_at { seconds: 1798365600 }
   next_heartbeat_ms: 5000
   ```

2. The CLI sends `POST /v1/jobs` with `Idempotency-Key: sum-01`, command `sum`, arguments `["1","100"]`, workspace `demo`, one logical CPU, 64 MiB memory and 60 s timeout. The response is lost after commit. It resubmits the same request and receives `200 {"job_id":"J1","replayed":true}`. J1 is QUEUED with zero charged executions. The CLI can disconnect.
3. At `10:00:01Z`, W1 calls `ClaimWork` with an empty request. The Controller reserves both the job and the slot. J1 becomes LEASED and A1 OFFERED with token 1 and expiry `10:00:11Z`.

   ```textproto ClaimWorkRequest
   ```

   ```textproto ClaimWorkResponse
   offer {
     attempt { job_id: "J1" attempt_id: "A1" fencing_token: 1 }
     job {
       command_id: "sum"
       arguments: "1"
       arguments: "100"
       workspace_id: "demo"
       requirements {
         logical_cpu_cores: 1
         memory_mib: 64
         os: OPERATING_SYSTEM_ANY
         architecture: ARCHITECTURE_ANY
       }
       timeout_seconds: 60
       retry_policy { max_execution_attempts: 1 retry_on_failure: false retry_on_loss: false }
     }
     offer { expires_at { seconds: 1798365611 } remaining_ms: 10000 }
   }
   ```

4. W1 checks local policy, sends `AcceptAttempt` at `10:00:02Z`, receives the grant expiring `10:00:32Z`, and checks policy again. J1 and A1 are RUNNING. W1 launches the local sum command once, with its runtime watchdog and lease stop deadline active.

   ```textproto AcceptAttemptRequest
   attempt { job_id: "J1" attempt_id: "A1" fencing_token: 1 }
   ```

   ```textproto AcceptAttemptResponse
   grant { expires_at { seconds: 1798365632 } remaining_ms: 30000 }
   replayed: false
   ```

5. At `10:00:03Z`, the process exits with code 0 and four stdout bytes, `5050`. W1 reports the completed process outcome. The Controller commits A1 and J1 as SUCCEEDED, both streams and the released slot together.

   ```textproto ReportResultRequest
   attempt { job_id: "J1" attempt_id: "A1" fencing_token: 1 }
   result {
     outcome: RESULT_OUTCOME_EXITED
     exit_code: 0
     stdout { data: "5050" truncated: false }
     stderr { data: "" truncated: false }
   }
   ```

   ```textproto ReportResultResponse
   replayed: false
   job_state: JOB_STATE_SUCCEEDED
   attempt_state: ATTEMPT_STATE_SUCCEEDED
   ```

6. After a Controller restart the CLI sends `GET /v1/jobs/J1`. It receives SUCCEEDED and A1's committed output, JSON base64 `NTA1MA==`. Decoding that string gives `5050`. The lookup requires no live Worker.

### Alternate exchanges

If W1 is still running, at `10:00:12Z` it sends its first renewal. The committed expiry becomes `10:00:42Z`.

```textproto RenewLeaseRequest
attempt { job_id: "J1" attempt_id: "A1" fencing_token: 1 }
renewal_sequence: 1
```

```textproto RenewLeaseResponse
grant { expires_at { seconds: 1798365642 } remaining_ms: 30000 }
renewal_sequence: 1
replayed: false
```

Alternatively, if owner activity prevents launch after a grant, W1 confirms it never attempted launch and declines. The slot releases and the prior execution charge is refunded.

```textproto RejectAttemptRequest
attempt { job_id: "J1" attempt_id: "A1" fencing_token: 1 }
confirmed_never_launched: true
reason: DECLINE_REASON_LOCAL_POLICY
```

```textproto RejectAttemptResponse
job_state: JOB_STATE_QUEUED
attempt_state: ATTEMPT_STATE_DECLINED
replayed: false
```

If W1 subsequently polls with no eligible queued job, it receives an explicit wait response.

```textproto ClaimWorkResponse
no_work { reason: NO_WORK_REASON_NO_ELIGIBLE_JOB retry_after_ms: 2000 }
```

## 7. Failure walkthroughs and future tests

Each row is an independent scenario using the sample IDs and default retry policy unless specified. These named test cases are inputs to Step 2 and the later runtime acceptance, with expected results only. DB means a real PostgreSQL integration test, Worker means a running process and watchdog, and two machines means the remote deployment test.

| Future test | Start / input | Response and committed state | Next Worker action | Runtime prerequisite |
| --- | --- | --- | --- | --- |
| `SubmitReplayAfterRestart` | No J1. Submit sum, lose response, restart, repeat key and body. | 200 replay, J1 QUEUED, no attempt; one durable job. | Await offer. | DB |
| `SubmitKeyConflict` | J1 QUEUED with `sum-01`; same caller changes last argument to `101`. | 409; J1 QUEUED unchanged, no attempt. | No action. | DB |
| `ConcurrentClaims` | J1 QUEUED; fresh W1 and W2 claim simultaneously. | Assuming W1 wins, J1 LEASED/A1 OFFERED token 1, W1 reserved; W2 receives no eligible work. | W1 may accept; W2 waits. | DB |
| `SameWorkerClaimReplay` | J1 LEASED/A1 OFFERED; claim response lost, W1 claims twice before expiry, also while another job is queued. | Both return A1 with unchanged expiry; no second reservation. Once A1 RUNNING, a claim with a fresh READY snapshot gives SLOT_BUSY. | Accept once and launch only on valid grant. | DB + Worker |
| `OfferExpiry` | J1 LEASED/A1 OFFERED; no accept by `10:00:11Z`. | Reconcile J1 QUEUED/A1 EXPIRED, slot free, no execution charge. Late accept gets FAILED_PRECONDITION. | Discard A1, poll after cooldown. | DB |
| `LostAcceptReply` | J1 LEASED/A1 OFFERED; acceptance commits at `10:00:02Z`, response lost. | J1 RUNNING/A1 RUNNING, charge 1, expiry `10:00:32Z`. Repeat receives remaining grant, replay true, same expiry. | Launch once if usable and never launched; if no safe response, confirm no launch and decline or await expiry. | DB + Worker |
| `DeclineRefund` | J1 RUNNING/A1 RUNNING; W1 has never attempted launch and declines. | OK, J1 QUEUED/A1 DECLINED, charge returns to 0, slot free. Identical replay returns same acknowledgment. | Never launch A1; report current availability. | DB + Worker |
| `RenewReplayAndDelay` | J1 RUNNING/A1 RUNNING; sequence 1 commits, reply lost, repeated sequence returned late. | Remaining grant, same expiry; sequence 0 or skipped 3 refused. No mutation from a repeat. | Continue only if grant arrives before prior stop deadline, otherwise stop. | DB + Worker |
| `LostWorkerDefault` | J1 RUNNING/A1 RUNNING, no further renewals; DB reaches `10:00:32Z`. | J1 LOST/A1 LOST; one execution charged and slot released, late report fails. | Enforce local deadline during disconnection, confirm cleanup before later readiness. | DB + Worker + two machines |
| `RetryFailureAndExhaustion` | J1 RUNNING/A1 RUNNING, explicit failure retry and max 2; exit code 1. | OK J1 QUEUED/A1 FAILED with saved output, charge 1; claim A2 token 2, accept, failure closes J1 FAILED/A2 FAILED, charge 2. | Stay stopped after each report. | DB |
| `RetryLossStaleResult` | J1 RUNNING/A1 RUNNING, explicit loss retry and max 2; A1 expires; W2 accepts A2 token 2. | A1 LOST, J1 RUNNING/A2 RUNNING. A1 reports late; FAILED_PRECONDITION. A2 can commit SUCCEEDED with its own result. | A1 stays stopped; A2 continues under its own grant. | DB + Worker |
| `RestartBeforeExpiry` | J1 RUNNING/A1 RUNNING; Controller restarts at `10:00:10Z`. | Same J1/A1 RUNNING, token and expiry preserved; W1 valid sequence 1 renewal succeeds. | Continue if usable renewal received before local deadline. | DB + Worker |
| `RestartAfterExpiry` | J1 RUNNING/A1 RUNNING; Controller unavailable until `10:00:33Z`. | Startup reconciliation J1 LOST/A1 LOST; late renewal FAILED_PRECONDITION. | Stay stopped. | DB + Worker |
| `ResultAtExactExpiry` | J1 RUNNING/A1 RUNNING; result evaluated by DB at `10:00:32Z`. | FAILED_PRECONDITION; J1 LOST/A1 LOST, no committed output, slot released. | Stay stopped. | DB |
| `RevokeDeviceDuringLease` | J1 RUNNING/A1 RUNNING; administrator revokes W1 at `10:00:12Z`. | Renew and report fail PERMISSION_DENIED; live reservation preserved until expiry, then J1 LOST/A1 LOST. | Stop immediately on denial; otherwise stop at local deadline. | DB + Worker + two machines |
| `OwnerLocalStopOffline` | J1 RUNNING/A1 RUNNING; owner stop during partition. | No immediate Controller update. If contact returns before expiry, LOCAL_STOP result closes J1 FAILED/A1 FAILED; otherwise J1 LOST/A1 LOST at expiry. | Block admission immediately and terminate locally; only report after confirmed exit. | DB + Worker + two machines |
| `LostCompletionReply` | Result committed before expiry, acknowledgment lost; resend same payload after expiry. | OK replay, J1 SUCCEEDED/A1 SUCCEEDED, same stored result and released slot. | Stay stopped. | DB |
| `ConflictingResultReplay` | J1 SUCCEEDED/A1 SUCCEEDED, replay with `5051` instead. | ALREADY_EXISTS; original output and states unchanged. | Stay stopped; surface conflict. | DB |
| `EnrollmentRecoveryAndScopes` | Single-use token consumed but response lost, then administrator replaces registration. Other caller attempts to read J1. | Old token returns 401; W1 revoked, new registration W2 active. Foreign read returns 404, missing scope 403. | Old identity blocked; W2 may heartbeat and claim only owner jobs. | DB + Worker |
| `LocalAndRemoteSum` | Enroll W1; complete the sum exchange; restart Controller; read J1 while W1 is offline. | 200, SUCCEEDED/A1 SUCCEEDED, output 5050. | No active process. | DB + Worker + two machines |

Step 2 starts with `SubmitReplayAfterRestart`. The following implementation must prove each transaction and recovery case using PostgreSQL; Worker-specific cases then require the process runner and real watchdog, and the remote cases require a Controller and Worker on separate machines. Validation of schemas and examples is separately recorded below.

## 8. Contract verification

Run the reproducible validation from the repository root (PowerShell, Python 3.10+). The tools install into a temporary virtual environment and leave Go dependencies untouched.

```powershell
$validationEnv = Join-Path $env:TEMP 'fabric-step1-validation'
python -m venv $validationEnv
& "$validationEnv\Scripts\python.exe" -m pip install openapi-spec-validator==0.7.2 grpcio-tools==1.78.0 cryptography==46.0.5
& "$validationEnv\Scripts\python.exe" -m openapi_spec_validator api/v1/openapi.yaml
& "$validationEnv\Scripts\python.exe" -m grpc_tools.protoc --version
& "$validationEnv\Scripts\python.exe" -m grpc_tools.protoc -I proto --include_imports --descriptor_set_out="$validationEnv\worker.pb" proto/fabric/worker/v1/worker.proto
& "$validationEnv\Scripts\python.exe" tests/contracts/validate_step1.py
go build ./...
go test ./...
go vet ./...
git diff --check
```

The [validation script](../../tests/contracts/validate_step1.py) compiles descriptors in a temporary directory, validates HTTP examples using their schemas, verifies the illustrative certificate/CSR, parses each gRPC example using the compiled types, compares the shared states and sum job, and checks local Markdown links. The certificate example is a disposable fixture created only to demonstrate the wire format.

| Check, Windows/amd64, 2026-12-27 | Observed result |
| --- | --- |
| OpenAPI 3.1, openapi-spec-validator 0.7.2 | PASS; schema valid and 20 HTTP examples match schema. |
| Protobuf, grpcio-tools 1.78.0 (`libprotoc 31.1`) | PASS; compiled, 13 textproto examples parsed, all six RPCs covered. |
| Enrollment example, cryptography 46.0.5 | PASS; CSR signature, key match, issuer signature, identity, usage and 30-day expiry verified. |
| Cross-contract example and local Markdown links | PASS; shared states, outcomes, identities, normalized job spec and output agree; 48 local links resolve. |
| Go 1.27.5 build, test, vet | PASS; scaffold compiles and has no Go test files yet. |
| Git diff check | PASS; no whitespace errors. |
| PostgreSQL transactions, running Worker, two-machine demo | Pending in Step 2 and roadmap Phase 1. Runtime test cases above are design expectations. |

## 8. Step 5 additive GPU contract

The [owner idle and placement decision](../adr/0003-owner-idle-and-gpu-placement.md) defines the opt-in local policy and resource reserves. The wire service and HTTP paths stay at v1. The OpenAPI document version is 1.1.0. GPU jobs use the same owner, workspace, single slot, lease, fencing, retry, authorization and output semantics.

- Optional `requirements.gpu` is a versioned object with `version: 1`, `runtime: CUDA_PTX_60`, and `min_vram_mib` from 256 to 1,048,576 (allocatable memory, MiB). A GPU demo requires it. A CPU sum forbids it. Unknown versions/runtimes, partial objects, nulls and out-of-bounds values produce HTTP 400. The normalized GPU object follows `architecture` in canonical JSON and contains these three members in the order listed. Absent GPU requirements produce the original byte-for-byte CPU canonical representation. Migration 002 adds a nullable stable GPU ID to attempts; existing CPU attempts retain null and unchanged result bytes.
- `gpu_demo` takes exactly two canonical decimal strings, count 1–1,000,000 and rounds 1–1,000. One trusted NVIDIA device executes the bounded PTX 6.0 kernel. The Worker appends the immutable selected UUID and minimum VRAM to the local invocation, independently of user-supplied arguments. The program checks the CUDA driver, exact UUID and available memory including reserves before allocating or executing. It returns a JSON result on stdout with GPU ID, element count, rounds and checksum. The checksum sums the unsigned 32-bit values `i*i+17` modulo 2^32 for `i=0..count-1`. For count 3, the independently computed expected checksum is 56. A failure or unavailable runtime produces a nonzero exit or prelaunch decline, according to whether launch was attempted.
- Optional `capabilities.gpu` contains version 1 and 0–16 unique GPU UUIDs. Every listed device is a CUDA-accessible Windows/amd64 NVIDIA GPU with compatible compute capability, driver API version 9000 or higher, and PTX runtime `CUDA_PTX_60`. UUIDs use canonical `GPU-` plus lowercase hexadecimal UUID. All memory fields are integer MiB, `0 <= available_vram_mib <= free_vram_mib <= total_vram_mib <= 1048576`, with positive total. Available memory accounts for the owner's reserve. `sample_age_ms` is milliseconds since the query began. At heartbeat it cannot exceed 10,000; in HTTP discovery it also includes elapsed database time since heartbeat and can exceed that bound when stale. Unknown driver/sample/device data is represented by omission from the device array. A query for per-process memory is marked available only when NVML reports a nonempty readable measurement; false indicates unverified or unavailable measurement. Two distinct command/workspace pairs (`sum`, `gpu_demo`) are supported. `gpu_demo` requires GPU v1 capabilities.
- GPU scheduling requires `ClaimWorkRequest.gpu_version=1` in addition to heartbeat capability version 1, the required compatible runtime and resources, and sample age plus database time since heartbeat strictly below 10 seconds. The same oldest-eligible rule applies. Among eligible devices on a Worker, choose the lexicographically smallest stable UUID. The Controller records that UUID with the attempt and returns `selected_gpu_id` in the offer and job lookup. An offer replay has the same UUID even if a new heartbeat reports different capacity. A legacy claim (zero/absent version) cannot receive a GPU offer, including replay. `AcceptAttemptRequest.selected_gpu_id` must match the recorded UUID exactly, including replay; mismatch or omission for GPU work returns `FAILED_PRECONDITION`. CPU attempts require absence of the field. Unknown claim versions or malformed capabilities produce `INVALID_ARGUMENT`.
- The Worker refreshes GPU capacity and rechecks local admission before acceptance, before process creation and before execution resumes. It cannot substitute a different device. A stale requirement or depleted VRAM before creation produces a confirmed decline and no execution charge. After creation, process exit is confirmed before reporting a result. Idle-policy preemption uses `LOCAL_STOP`; the optional result field `local_stop_reason: OWNER_ACTIVITY` identifies owner activity or an unavailable required activity signal. When `LOCAL_STOP` carries `local_stop_reason: OWNER_ACTIVITY` (and cancellation is not requested), the Controller automatically requeues the job without consuming an execution attempt regardless of `retry_policy`; manual `LOCAL_STOP` without `OWNER_ACTIVITY` follows `retry_policy`. Legacy results omit `local_stop_reason`. Lost work remains governed by the original lease/retry rules.

The following illustrative GPU heartbeat and offer correspond to the HTTP GPU examples. Their identifiers and capabilities are examples only.

```textproto HeartbeatRequest
capabilities {
  os: OPERATING_SYSTEM_WINDOWS
  architecture: ARCHITECTURE_AMD64
  logical_cpu_cores: 4
  memory_mib: 4096
  supported_commands { command_id: "sum" workspace_id: "demo" }
  supported_commands { command_id: "gpu_demo" workspace_id: "demo" }
  gpu {
    version: 1
    devices {
      id: "GPU-00000000-0000-0000-0000-000000000001"
      runtime: "CUDA_PTX_60"
      total_vram_mib: 8192
      free_vram_mib: 4096
      available_vram_mib: 3840
      sample_age_ms: 200
      process_memory_query_available: false
      cuda_driver_version: 12080
    }
  }
}
availability: AVAILABILITY_READY
```

```textproto ClaimWorkRequest
gpu_version: 1
```

```textproto ClaimWorkResponse
offer {
  attempt { job_id: "J2" attempt_id: "A2" fencing_token: 1 }
  job {
    command_id: "gpu_demo"
    arguments: "3"
    arguments: "1"
    workspace_id: "demo"
    requirements {
      logical_cpu_cores: 1
      memory_mib: 256
      os: OPERATING_SYSTEM_WINDOWS
      architecture: ARCHITECTURE_AMD64
      gpu { version: 1 runtime: "CUDA_PTX_60" min_vram_mib: 256 }
    }
    timeout_seconds: 60
    retry_policy { max_execution_attempts: 1 }
  }
  offer { expires_at { seconds: 1798365610 } remaining_ms: 10000 }
  selected_gpu_id: "GPU-00000000-0000-0000-0000-000000000001"
}
```

```textproto AcceptAttemptRequest
attempt { job_id: "J2" attempt_id: "A2" fencing_token: 1 }
selected_gpu_id: "GPU-00000000-0000-0000-0000-000000000001"
```

```textproto ReportResultRequest
attempt { job_id: "J2" attempt_id: "A2" fencing_token: 1 }
result {
  outcome: RESULT_OUTCOME_EXITED
  exit_code: 0
  stdout { data: "{\"checksum\":56,\"elements\":3,\"gpu_id\":\"GPU-00000000-0000-0000-0000-000000000001\",\"rounds\":1}\n" truncated: false }
  stderr { data: "" truncated: false }
}
```

## 9. Step 6 additive cooperative checkpoint and resume contract

The [cooperative checkpoint and resume decision](../adr/0004-cooperative-checkpoint-and-resume.md) extends v1 additively for the opt-in CPU `batch` command in workspace `demo`. The OpenAPI document version is 1.2.0. Existing `sum` and `gpu_demo` canonical JSON representations, SHA-256 fingerprints, results, and stop behavior are unchanged.

- **Submission and capability gating.** `batch` accepts one canonical decimal string (`1..1000000`, record count) and requires `checkpoint_policy: {version: 1, format_version: 1, runtime_version: 1}` while forbidding `requirements.gpu`. `sum` and `gpu_demo` forbid `checkpoint_policy`. Workers advertise `capabilities.checkpoint: {version: 1, format_version: 1, runtime_version: 1}` and `{command_id: "batch", workspace_id: "demo"}` only when the trusted batch executable is installed. Scheduling requires `ClaimWorkRequest.checkpoint_version = 1` and matching checkpoint capabilities; legacy Workers (`checkpoint_version = 0`) never receive `batch` offers or resume replays.
- **State transitions and fencing.** `JobState` adds `CHECKPOINTING` and `PAUSED`; `AttemptState` adds `CHECKPOINTING` and `CHECKPOINTED`. `CHECKPOINTING` holds the live job and device slot reservations, allows `RenewLease`, appears as `slot_reserved: true` in device discovery, and reconciles on expiry under the usual loss policy without promoting uncommitted files.

| Before job / latest attempt | Event and condition | After job / latest attempt | Response / next Worker action |
| --- | --- | --- | --- |
| `RUNNING` / `RUNNING` | `BeginCheckpoint` before expiry (`pause_count < 20`) | `CHECKPOINTING` / `CHECKPOINTING` | Remaining grant (no extension); save and exit within bounded deadline. |
| `CHECKPOINTING` / `CHECKPOINTING` | Duplicate `BeginCheckpoint` | `CHECKPOINTING` / `CHECKPOINTING` | Remaining grant with `replayed: true`. |
| `CHECKPOINTING` / `CHECKPOINTING` | Valid `RenewLease` (when permitted) | `CHECKPOINTING` / `CHECKPOINTING` | New 30 s grant; manual pause flag echoed. |
| `RUNNING` or `CHECKPOINTING` / same | Valid `CommitCheckpoint` before expiry (`confirmed_process_exited: true`, `confirmed_files_verified: true`, monotonic progress, bounds respected) | `PAUSED` / `CHECKPOINTED` | Commit metadata, refund execution charge once (`used - 1`), release slot; acknowledge. |
| `PAUSED` / `CHECKPOINTED` | Identical `CommitCheckpoint` replay, still latest | Same | Acknowledge with `replayed: true`; no budget or pointer change. |
| `PAUSED` / `CHECKPOINTED` | Conflicting `CommitCheckpoint` replay, still latest | Same | `ALREADY_EXISTS`; retain original checkpoint. |
| `CHECKPOINTING` / `CHECKPOINTING` | Valid `ReportResult` (completion or failure won before commit) | `SUCCEEDED`, `FAILED`, or `QUEUED` / `SUCCEEDED` or `FAILED` | Commit result, release slot; subsequent `CommitCheckpoint` fails `FAILED_PRECONDITION`. |
| `CHECKPOINTING` / `CHECKPOINTING` | Time >= lease expiry | `LOST` (or `QUEUED` if `retry_on_loss` and budget) / `LOST` | Release slot; retain prior committed checkpoint; late commit fails `FAILED_PRECONDITION`. |
| `PAUSED` (`OWNER_ACTIVITY`, available) / `CHECKPOINTED` | Bound device sends fresh `READY` heartbeat (checkpoint v1) or eligible claim | `QUEUED` then `LEASED` / new `OFFERED` (higher fence, `resume_checkpoint`) | Revalidate local bytes and policy; accept with matching `resume_checkpoint_id`. |
| `PAUSED` (`MANUAL`, available) / any | Explicit `POST /v1/jobs/{id}/resume` (`jobs:control`, owner+subject, idempotent) | `QUEUED` / same latest | Ready for bound device claim carrying exact `resume_checkpoint`. |
| `LEASED` or `RUNNING` / resume attempt | Pre-launch `RejectAttempt` with `DECLINE_REASON_CHECKPOINT_UNAVAILABLE` | `PAUSED` (`unavailable_reason` set) / `DECLINED` | Refund if `RUNNING`; leave paused with visible reason; never silently restart at record 1. |
| `QUEUED`, `LEASED`, `RUNNING`, or `CHECKPOINTING` | Explicit `POST /v1/jobs/{id}/pause` (`mode: CHECKPOINT`, `jobs:control`, idempotent) | `PAUSED` (if `QUEUED`) or `pause_pending: true` (if live) | Delivered via `HeartbeatResponse` (5 s bound), `RenewLeaseResponse`, and `AcceptAttemptResponse`. |

- **Accounting and loop bounds.** A committed cooperative pause refunds the accepted execution attempt charge once, so a default `max_execution_attempts: 1` job can pause and finish. Attempt IDs and fencing tokens always increase. At most 20 committed pauses per job and at most 2 consecutive zero-progress pauses are permitted.
- **Control idempotency and authorization.** `POST /v1/jobs/{id}/pause` and `POST /v1/jobs/{id}/resume` require caller scope `jobs:control`, matching owner and subject (404 for foreign callers, 403 for missing scope), and an `Idempotency-Key` header persisted per `(owner, subject, job_id, operation, idempotency_key)` so replays across lost responses or later attempts never re-pause or double-resume.

The following illustrative batch checkpoint messages correspond to the OpenAPI `batch` and `batchPaused` examples.

```textproto HeartbeatRequest
capabilities {
  os: OPERATING_SYSTEM_WINDOWS
  architecture: ARCHITECTURE_AMD64
  logical_cpu_cores: 4
  memory_mib: 4096
  supported_commands { command_id: "sum" workspace_id: "demo" }
  supported_commands { command_id: "batch" workspace_id: "demo" }
  checkpoint { version: 1 format_version: 1 runtime_version: 1 }
}
availability: AVAILABILITY_READY
```

```textproto ClaimWorkRequest
checkpoint_version: 1
```

```textproto ClaimWorkResponse
offer {
  attempt { job_id: "J3" attempt_id: "A3" fencing_token: 1 }
  job {
    command_id: "batch"
    arguments: "10000"
    workspace_id: "demo"
    requirements {
      logical_cpu_cores: 1
      memory_mib: 64
      os: OPERATING_SYSTEM_ANY
      architecture: ARCHITECTURE_ANY
    }
    timeout_seconds: 300
    retry_policy { max_execution_attempts: 1 }
    checkpoint_policy { version: 1 format_version: 1 runtime_version: 1 }
  }
  offer { expires_at { seconds: 1798452010 } remaining_ms: 10000 }
}
```

```textproto BeginCheckpointRequest
attempt { job_id: "J3" attempt_id: "A3" fencing_token: 1 }
reason: PAUSE_REASON_OWNER_ACTIVITY
```

```textproto BeginCheckpointResponse
grant { expires_at { seconds: 1798452032 } remaining_ms: 22000 }
job_state: JOB_STATE_CHECKPOINTING
attempt_state: ATTEMPT_STATE_CHECKPOINTING
replayed: false
```

```textproto CommitCheckpointRequest
attempt { job_id: "J3" attempt_id: "A3" fencing_token: 1 }
reason: PAUSE_REASON_OWNER_ACTIVITY
confirmed_process_exited: true
confirmed_files_verified: true
manifest {
  format_version: 1
  runtime_version: 1
  processed_records: 4500
  total_records: 10000
  input_digest: "3ac8d6f9ee8b4c9896592f8bc40eb0574cd9d70d1ee652822ca99d3d3ab08c8f"
  manifest_digest: "1111111111111111111111111111111111111111111111111111111111111111"
  segment_count: 1
  total_bytes: 103500
}
```

```textproto CommitCheckpointResponse
replayed: false
job_state: JOB_STATE_PAUSED
attempt_state: ATTEMPT_STATE_CHECKPOINTED
checkpoint {
  checkpoint_id: "C1"
  job_id: "J3"
  source_attempt_id: "A3"
  device_id: "W1"
  format_version: 1
  runtime_version: 1
  processed_records: 4500
  total_records: 10000
  input_digest: "3ac8d6f9ee8b4c9896592f8bc40eb0574cd9d70d1ee652822ca99d3d3ab08c8f"
  manifest_digest: "1111111111111111111111111111111111111111111111111111111111111111"
  generation: 1
}
```

## 10. Step 7 additive workspace snapshots and artifacts contract

The [workspace snapshots and artifacts decision](../adr/0005-workspace-snapshots-and-artifacts.md) extends v1 additively for immutable project snapshots and verifiable output artifacts. The OpenAPI document version is 1.3.0. Existing `sum`, `gpu_demo`, and `batch` canonical JSON representations, SHA-256 fingerprints, results, and stop behavior are unchanged.

- **Permissions and isolation.** Workspace and artifact permissions are separated from job submission: `workspaces:write` governs upload session creation, inspection, chunk writes, cancellation, and commit; `workspaces:read` governs snapshot inspection; `artifacts:read` governs artifact listing, inspection, and range retrieval. Every session, blob, snapshot, job, and artifact is scoped to `(owner, subject)`. Deduplication uses per-`(owner, subject)` keys and opaque on-disk storage keys so a second subject can never enumerate, fetch, attach, or infer the existence of another subject's blobs.
- **Submission and capability gating.** `inventory` in workspace `demo` accepts empty `arguments: []` and requires `snapshot: {snapshot_id, manifest_digest}` while forbidding `requirements.gpu` and `checkpoint_policy`. `sum`, `gpu_demo`, and `batch` forbid `snapshot`. Workers advertise `capabilities.workspace: {version: 1, max_snapshot_bytes, max_artifact_bytes}` and `{command_id: "inventory", workspace_id: "demo"}` only when the trusted inventory binary is configured. Scheduling requires `ClaimWorkRequest.workspace_version = 1` and matching workspace capabilities; legacy Workers (`workspace_version = 0`) never receive `inventory` offers or replays.
- **Staging and fenced publication.** The Worker accepts the lease (`AcceptAttemptRequest.snapshot_id` matching the offer's snapshot) before calling `GetSnapshotManifest` and `ReadSnapshotBlobChunk` (bounded 32 KiB chunks, preserving the 65,536-byte gRPC message limit). Owner activity, lease authority, and SHA-256 digests are verified throughout staging and before launch. Pre-launch staging failures confirm non-launch and decline with `DECLINE_REASON_STAGING_FAILED` (bounded to 3 per job). After exit, the Worker uploads declared outputs via `BeginArtifactUpload`, `WriteArtifactChunk`, and `CommitArtifact`, and commits their references atomically with `ReportResult`. Required outputs (`inventory.json` for `inventory` exit 0) must be present for `SUCCEEDED`; transfer failures report `RESULT_OUTCOME_TRANSFER_FAILED`.

The following illustrative workspace snapshot and artifact messages correspond to the OpenAPI `inventory` and `inventoryCompleted` examples.

```textproto HeartbeatRequest
capabilities {
  os: OPERATING_SYSTEM_WINDOWS
  architecture: ARCHITECTURE_AMD64
  logical_cpu_cores: 4
  memory_mib: 4096
  supported_commands { command_id: "sum" workspace_id: "demo" }
  supported_commands { command_id: "inventory" workspace_id: "demo" }
  workspace { version: 1 max_snapshot_bytes: 67108864 max_artifact_bytes: 16777216 }
}
availability: AVAILABILITY_READY
```

```textproto ClaimWorkRequest
workspace_version: 1
```

```textproto ClaimWorkResponse
offer {
  attempt { job_id: "J4" attempt_id: "A4" fencing_token: 1 }
  job {
    command_id: "inventory"
    workspace_id: "demo"
    requirements {
      logical_cpu_cores: 1
      memory_mib: 64
      os: OPERATING_SYSTEM_ANY
      architecture: ARCHITECTURE_ANY
    }
    timeout_seconds: 60
    retry_policy { max_execution_attempts: 1 }
    snapshot {
      snapshot_id: "S1"
      manifest_digest: "4f97137437c0f0bc4dab6cd85fdce08c4f8ed248cd1f8824720488f5f4dcdfb7"
    }
  }
  offer { expires_at { seconds: 1798452010 } remaining_ms: 10000 }
}
```

```textproto AcceptAttemptRequest
attempt { job_id: "J4" attempt_id: "A4" fencing_token: 1 }
snapshot_id: "S1"
```

```textproto GetSnapshotManifestRequest
attempt { job_id: "J4" attempt_id: "A4" fencing_token: 1 }
snapshot_id: "S1"
offset: 0
limit: 100
```

```textproto GetSnapshotManifestResponse
snapshot_id: "S1"
manifest_version: 1
manifest_digest: "4f97137437c0f0bc4dab6cd85fdce08c4f8ed248cd1f8824720488f5f4dcdfb7"
total_files: 1
total_bytes: 13
files {
  path: "main.go"
  size: 13
  sha256: "df1d036cbbf3df46e2045071e082245ece204c7f53ecf0a4e022bff9bb228f47"
}
next_offset: 1
done: true
```

```textproto ReadSnapshotBlobChunkRequest
attempt { job_id: "J4" attempt_id: "A4" fencing_token: 1 }
snapshot_id: "S1"
sha256: "df1d036cbbf3df46e2045071e082245ece204c7f53ecf0a4e022bff9bb228f47"
offset: 0
max_bytes: 32768
```

```textproto ReadSnapshotBlobChunkResponse
data: "package main\n"
offset: 0
next_offset: 13
total_size: 13
eof: true
```

```textproto BeginArtifactUploadRequest
attempt { job_id: "J4" attempt_id: "A4" fencing_token: 1 }
name: "inventory.json"
media_type: "application/json"
size: 358
sha256: "97a25f21301795e6fa42dcf173b1afa418ad572c984843a99e0babba0ca8da38"
```

```textproto BeginArtifactUploadResponse
upload_id: "T1"
confirmed_offset: 0
expires_at { seconds: 1798455600 }
replayed: false
chunk_size_bytes: 32768
```

```textproto WriteArtifactChunkRequest
attempt { job_id: "J4" attempt_id: "A4" fencing_token: 1 }
upload_id: "T1"
offset: 0
data: "{\"version\":1,\"snapshot_id\":\"S1\",\"manifest_digest\":\"4f97137437c0f0bc4dab6cd85fdce08c4f8ed248cd1f8824720488f5f4dcdfb7\",\"computed_manifest_digest\":\"4f97137437c0f0bc4dab6cd85fdce08c4f8ed248cd1f8824720488f5f4dcdfb7\",\"file_count\":1,\"total_bytes\":13,\"files\":[{\"path\":\"main.go\",\"size\":13,\"sha256\":\"df1d036cbbf3df46e2045071e082245ece204c7f53ecf0a4e022bff9bb228f47\"}]}"
```

```textproto WriteArtifactChunkResponse
upload_id: "T1"
confirmed_offset: 358
complete: true
```

```textproto CommitArtifactRequest
attempt { job_id: "J4" attempt_id: "A4" fencing_token: 1 }
upload_id: "T1"
sha256: "97a25f21301795e6fa42dcf173b1afa418ad572c984843a99e0babba0ca8da38"
size: 358
```

```textproto CommitArtifactResponse
artifact {
  artifact_id: "R1"
  name: "inventory.json"
  media_type: "application/json"
  size: 358
  sha256: "97a25f21301795e6fa42dcf173b1afa418ad572c984843a99e0babba0ca8da38"
}
replayed: false
```

```textproto ReportResultRequest
attempt { job_id: "J4" attempt_id: "A4" fencing_token: 1 }
result {
  outcome: RESULT_OUTCOME_EXITED
  exit_code: 0
  stdout { data: "{\"file_count\":1,\"total_bytes\":13}\n" truncated: false }
  stderr { data: "" truncated: false }
  artifacts {
    artifact_id: "R1"
    name: "inventory.json"
    media_type: "application/json"
    size: 358
    sha256: "97a25f21301795e6fa42dcf173b1afa418ad572c984843a99e0babba0ca8da38"
  }
}
```

## 11. Step 8 additive isolated container execution profile contract

The [isolated container execution decision](../adr/0006-isolated-container-execution.md) extends v1 additively for owner-approved container execution profiles (`go-test` version 1). The OpenAPI document version is 1.4.0. Existing `sum`, `gpu_demo`, `batch`, and `inventory` canonical JSON representations, SHA-256 fingerprints, results, and stop behavior remain unchanged.

- **Profile advertisement separate from host OS.** A Windows/amd64 Worker running a verified local Linux Docker Engine with WSL2 advertises `capabilities.os = WINDOWS`, `capabilities.architecture = AMD64`, and `capabilities.container = {version: 1, runtime: "DOCKER_WSL2", profiles: [...]}` where each profile specifies its own `target_os: LINUX`, `target_arch: AMD64`, immutable `revision` (SHA-256 of canonical profile configuration), pinned `image_digest`, and resource bounds. Profiles are advertised only when all required runtime controls (cgroup v2 memory/PIDs limits, seccomp, non-root, read-only rootfs, pinned image present locally, static PID-1 watchdog present) pass verification.
- **Submission authorization and strict boundaries.** `go-test` requires `arguments: []`, an owned unexpired `snapshot`, and `execution_profile: {profile_id: "go-test", version: 1, revision, target_os, target_arch}`. Arbitrary image overrides, shell strings, entrypoint overrides, host mounts, elevated permissions, and environment injection are rejected with `400 INVALID_ARGUMENT`. Callers must hold `profiles:run` (and profile approval when `allowed_profiles` is set); otherwise submission returns `403 APPROVAL_REQUIRED` with `guidance: "request_approval"`.
- **Scheduling compatibility and attempt provenance.** Scheduling requires `ClaimWorkRequest.workspace_version = 1` and `ClaimWorkRequest.container_version = 1`, matching profile ID, version, revision, target OS/arch, and resource/timeout limits. Legacy Workers (`container_version = 0`) never receive `go-test` offers or offer replays. The Controller records `profile_revision` and `image_digest` on the attempt and verifies them on `AcceptAttempt`. Pre-launch runtime/profile checks on the Worker confirm non-launch and decline with `DECLINE_REASON_RUNTIME_UNAVAILABLE` or `DECLINE_REASON_PROFILE_UNAVAILABLE` (bounded to 3 per job).
- **Actionable results and structured status.** `GET /v1/jobs/{id}` includes `scheduling_status` for queued container jobs (`ELIGIBLE`, `RUNTIME_UNAVAILABLE`, `INSUFFICIENT_CAPACITY`, `INCOMPATIBLE_TARGET`, `PROFILE_REVISION_MISMATCH`) with client action guidance (`wait`, `refresh_discovery`, `request_approval`, `repair_inputs`). The Worker publishes `test-report.json` (required for exit 0 `SUCCEEDED`, and also published on failing tests), `test-events.jsonl`, and `diagnostic.txt` via the Step 7 fenced artifact protocol.

The following illustrative container profile messages correspond to the OpenAPI `goTest` and `goTestCompleted` examples.

```textproto HeartbeatRequest
capabilities {
  os: OPERATING_SYSTEM_WINDOWS
  architecture: ARCHITECTURE_AMD64
  logical_cpu_cores: 4
  memory_mib: 4096
  supported_commands { command_id: "sum" workspace_id: "demo" }
  supported_commands { command_id: "inventory" workspace_id: "demo" }
  supported_commands { command_id: "go-test" workspace_id: "demo" }
  workspace { version: 1 max_snapshot_bytes: 67108864 max_artifact_bytes: 16777216 }
  container {
    version: 1
    runtime: "DOCKER_WSL2"
    profiles {
      profile_id: "go-test"
      version: 1
      revision: "c611e2cdc8de53527c524b96d4bce2b873df092b12748d591a707ed491488c1d"
      target_os: OPERATING_SYSTEM_LINUX
      target_arch: ARCHITECTURE_AMD64
      image_digest: "sha256:8bee1901f1e530bfb4a7850aa7a479d17ae3a18beb6e09064ed54cfd245b7191"
      max_cpu_cores: 2
      max_memory_mib: 1024
      max_timeout_seconds: 120
      max_pids: 128
      max_tmp_mib: 128
    }
  }
}
availability: AVAILABILITY_READY
```

```textproto ClaimWorkRequest
workspace_version: 1
container_version: 1
```

```textproto ClaimWorkResponse
offer {
  attempt { job_id: "J5" attempt_id: "A5" fencing_token: 1 }
  job {
    command_id: "go-test"
    workspace_id: "demo"
    requirements {
      logical_cpu_cores: 2
      memory_mib: 1024
      os: OPERATING_SYSTEM_ANY
      architecture: ARCHITECTURE_ANY
    }
    timeout_seconds: 90
    retry_policy { max_execution_attempts: 1 }
    snapshot {
      snapshot_id: "S1"
      manifest_digest: "4f97137437c0f0bc4dab6cd85fdce08c4f8ed248cd1f8824720488f5f4dcdfb7"
    }
    execution_profile {
      profile_id: "go-test"
      version: 1
      revision: "c611e2cdc8de53527c524b96d4bce2b873df092b12748d591a707ed491488c1d"
      target_os: OPERATING_SYSTEM_LINUX
      target_arch: ARCHITECTURE_AMD64
    }
  }
  offer { expires_at { seconds: 1798452010 } remaining_ms: 10000 }
  selected_image_digest: "sha256:8bee1901f1e530bfb4a7850aa7a479d17ae3a18beb6e09064ed54cfd245b7191"
}
```

```textproto AcceptAttemptRequest
attempt { job_id: "J5" attempt_id: "A5" fencing_token: 1 }
snapshot_id: "S1"
profile_revision: "c611e2cdc8de53527c524b96d4bce2b873df092b12748d591a707ed491488c1d"
image_digest: "sha256:8bee1901f1e530bfb4a7850aa7a479d17ae3a18beb6e09064ed54cfd245b7191"
```

```textproto ReportResultRequest
attempt { job_id: "J5" attempt_id: "A5" fencing_token: 1 }
result {
  outcome: RESULT_OUTCOME_EXITED
  exit_code: 0
  stdout { data: "{\"classification\":\"PASSED\",\"tests_passed\":1}\n" truncated: false }
  stderr { data: "" truncated: false }
  artifacts {
    artifact_id: "R2"
    name: "test-report.json"
    media_type: "application/json"
    size: 512
    sha256: "2222222222222222222222222222222222222222222222222222222222222222"
  }
}
```

## 12. Step 9 additive delegated permissions, explicit cancellation, human approval, and audit contract

Step 9 extends the HTTP API (`1.5.0`) and Worker protocol additively while preserving all Step 1–8 canonical `JobSpec` fingerprints, snapshots, artifacts, and static caller behavior:

- **Delegated identity & project authorization:** Callers configured with `"type": "delegated"` carry an explicit `delegation` block (`allowed_projects`, `preapproved_profiles`, `requestable_profiles`, `prohibited_profiles`, and resource ceilings). Empty `preapproved_profiles` grants zero profiles. Delegated callers cannot hold `approvals:decide` or `audit:read`. Every upload session and snapshot carries `project_alias`, verified independently by the Controller at upload, approval request, approval decision, and job submission time.
- **Explicit idempotent cancellation (`POST /v1/jobs/{id}/cancel`):** Requires `jobs:control`. Queued, paused, and offered jobs transition atomically to `CANCELLED` (`CANCELLED_BEFORE_LAUNCH`), preventing new launch grants (`AcceptAttempt` returns `FAILED_PRECONDITION`). Running jobs set `cancel_requested = true` while preserving the live Worker slot reservation until either the Worker reports `RESULT_OUTCOME_CANCELLED` (`TERMINATION_CONFIRMED`) or the lease expires (`WORKER_UNREACHABLE`, attempt `LOST`, job `CANCELLED`). Cancelled jobs are never retried automatically. Delegated project-scoped jobs require `ClaimWorkRequest.cancel_version = 1`.
- **Human approvals (`POST /v1/approvals`, `GET /v1/approvals`, `GET /v1/approvals/{id}`, `POST /v1/approvals/{id}/decision`, `POST /v1/approvals/{id}/revoke`):** Agents with `approvals:request` request single-use grants bound to `(owner, requester_subject, project_alias, snapshot_id, manifest_digest, profile_*, limits, submission_key, spec_fingerprint, expires_at)`. Human owners with `approvals:decide` approve, deny, or revoke out of band; self-approval is rejected. Submission via `POST /v1/jobs` with `X-Fabric-Approval-Id` consumes the `APPROVED` grant atomically with `INSERT INTO jobs`; identical replays return the existing job, and concurrent or modified submissions cannot create a second job.
- **Audit query (`GET /v1/audit-events`):** Requires non-delegated owner scope `audit:read`. Returns bounded owner-scoped events without raw credentials, source files, or unrestricted logs.

```textproto ClaimWorkRequest
workspace_version: 1
container_version: 1
cancel_version: 1
```

```textproto ClaimWorkResponse
offer {
  attempt { job_id: "J6" attempt_id: "A6" fencing_token: 1 }
  job {
    command_id: "go-test"
    workspace_id: "demo"
    requirements { logical_cpu_cores: 2 memory_mib: 1024 os: OPERATING_SYSTEM_ANY architecture: ARCHITECTURE_ANY }
    timeout_seconds: 90
    retry_policy { max_execution_attempts: 1 retry_on_failure: false retry_on_loss: false }
    snapshot { snapshot_id: "S1" manifest_digest: "4f97137437c0f0bc4dab6cd85fdce08c4f8ed248cd1f8824720488f5f4dcdfb7" }
    execution_profile { profile_id: "go-test" version: 1 revision: "c611e2cdc8de53527c524b96d4bce2b873df092b12748d591a707ed491488c1d" target_os: OPERATING_SYSTEM_LINUX target_arch: ARCHITECTURE_AMD64 }
  }
  offer { expires_at { seconds: 1798452010 } remaining_ms: 10000 }
  selected_image_digest: "sha256:8bee1901f1e530bfb4a7850aa7a479d17ae3a18beb6e09064ed54cfd245b7191"
}
```

```textproto HeartbeatResponse
recorded_at { seconds: 1798452015 }
next_heartbeat_ms: 5000
cancel_requested_attempt { job_id: "J6" attempt_id: "A6" fencing_token: 1 }
```

```textproto RenewLeaseResponse
grant { expires_at { seconds: 1798452032 } remaining_ms: 17000 }
renewal_sequence: 1
replayed: false
cancel_requested: true
```

```textproto ReportResultRequest
attempt { job_id: "J6" attempt_id: "A6" fencing_token: 1 }
result {
  outcome: RESULT_OUTCOME_CANCELLED
  stdout { data: "" truncated: false }
  stderr { data: "" truncated: false }
}
```

## 13. Step 12 additive agent sessions, monitoring, and multi-workload dispatch contract

Step 12 ([ADR-009](../adr/0009-agent-sessions-monitoring-and-dispatch.md)) extends the HTTP API (`1.6.0`) and Worker protocol additively while preserving all Step 1–11 canonical `JobSpec` fingerprints, snapshots, artifacts, and legacy Worker compatibility:

- **Durable agent sessions (`POST/GET /v1/agent-sessions`, `GET/PATCH /v1/agent-sessions/{id}`, `POST /v1/agent-sessions/{id}/close`, `POST /v1/agent-sessions/{id}/usage`):** Scoped to `(owner, subject)` with monotonic IDs `AS<n>` and states `ACTIVE`, `IDLE`, `CLOSED`, `EXPIRED`. Creation is idempotent via `X-Fabric-Idempotency-Key` (with `Idempotency-Key` fallback). Updates require `expected_version` (`409 STATE_CONFLICT` on stale writers), bound `state_json` to `16 KiB`, and reject secret-bearing fields (`400 INVALID_ARGUMENT`). Delegated agents require `sessions:write` / `sessions:read` and receive `404` for foreign subjects. Non-delegated owners with `sessions:admin` or `audit:read` may list and inspect any session under their owner namespace; only `sessions:admin` may close another subject's session (`audit:read` alone gets `403 FORBIDDEN`). Listing without `subject` returns the caller's own sessions; inspectors pass `subject=all`. Each subject may hold at most 20 `ACTIVE`/`IDLE` sessions (`409 STATE_CONFLICT` beyond that); old `CLOSED`/`EXPIRED` sessions lose `state_json` and, when unreferenced, are deleted after the audit retention window.
- **End-to-end correlation (`X-Fabric-Trace-Id`, `X-Fabric-Session-Id`) and lifecycle telemetry:** `trace_id` (`^tr_[0-9a-f]{16,32}$`) propagates across HTTP, PostgreSQL (`agent_sessions`, `jobs`, `approvals`, `job_telemetry`, `audit_events`), `WorkOffer.trace_id`, and one structured JSON Controller log line per HTTP request (route template, status, duration, request and trace IDs, owner/subject; never credentials or bodies). Every job state transition stamps `jobs.updated_at`, and terminal states stamp `completed_at` and the telemetry `terminal_state`/`error_code`. Worker-reported timings are clamped to 24 hours. Workers additively report `AttemptTimings` (`staging_ms`, `runtime_ms`, `checkpoint_ms`) on `ReportResultRequest` and `CommitCheckpointRequest`; legacy Workers omitting `timings` remain fully compatible.
- **Owner-scoped monitoring (`GET /v1/monitoring/summary`, `GET /v1/monitoring/jobs/{id}/timeline`):** Restricted to non-delegated owners holding `monitoring:read` or `audit:read`. Aggregates active devices, queue depth, completion/failure/interruption counts, p50/p95 durations (over jobs in which each phase happened, including `0 ms` samples), preserved checkpoint progress (each job's highest committed checkpoint), and optional caller-reported usage (`caller_reported: true`). A timeline returns the newest 100 audit events linked to the job, its attempts, approval, and snapshot in chronological order; other jobs sharing a trace or session never appear.
- **Controlled multi-workload agent dispatch:** Delegated callers may submit bounded `batch` and `gpu_demo` jobs when explicitly allowed by `delegation.preapproved_profiles` (or fail closed with `403 APPROVAL_REQUIRED` when in `requestable_profiles` and `403 FORBIDDEN` when prohibited) within delegation CPU/memory/timeout ceilings.

```textproto ClaimWorkResponse
offer {
  attempt { job_id: "J7" attempt_id: "A7" fencing_token: 1 }
  job {
    command_id: "batch"
    arguments: "10000"
    workspace_id: "demo"
    requirements { logical_cpu_cores: 1 memory_mib: 64 os: OPERATING_SYSTEM_ANY architecture: ARCHITECTURE_ANY }
    timeout_seconds: 300
    retry_policy { max_execution_attempts: 1 retry_on_failure: false retry_on_loss: false }
    checkpoint_policy { version: 1 format_version: 1 runtime_version: 1 }
  }
  offer { expires_at { seconds: 1798624810 } remaining_ms: 10000 }
  trace_id: "tr_0123456789abcdef"
}
```

```textproto ReportResultRequest
attempt { job_id: "J7" attempt_id: "A7" fencing_token: 1 }
result {
  outcome: RESULT_OUTCOME_EXITED
  exit_code: 0
  stdout { data: "{\"processed_records\":10000}" truncated: false }
  stderr { data: "" truncated: false }
}
timings {
  staging_ms: 0
  runtime_ms: 2500
  checkpoint_ms: 0
}
```

## 14. Step 13 additive private service registry, health checks, and lifecycle contract

Step 13 ([ADR-010](../adr/0010-private-service-registry-and-health.md)) extends the HTTP API (`1.7.0`) and Worker protocol (`service_version = 1`, `SyncServices`, `ReportServiceStatus`, `Capabilities.service`) additively while preserving all Step 1–12 job, checkpoint, workspace, container, session, monitoring, and legacy Worker contracts:

- **Owner service management (`POST /v1/services`, `POST /v1/services/{id}/stop`, `POST /v1/services/{id}/start`):** Requires non-delegated owner scope `services:manage` and idempotency key (`X-Fabric-Idempotency-Key` or `Idempotency-Key`). Places owner-approved digest-pinned profiles onto eligible `ALWAYS_ON` or `ON_DEMAND` Workers advertising `Capabilities.service` (`version = 1`). `idle-only` Workers reject always-on services locally and at the scheduler.
- **Scoped read & discovery (`GET /v1/services`, `GET /v1/services/{id}`, `GET /v1/services/{id}/events`):** Requires `services:read`. Delegated agents see only aliases explicitly listed in `delegation.allowed_services` (`404 NOT_FOUND` otherwise) and can never mutate services (`403 FORBIDDEN`, `do_not_retry`).
- **Capacity accounting & isolation:** Active service reservations (`reserved_cpu_cores`, `reserved_memory_mib`) are subtracted from Worker allocatable CPU/RAM before offering preemptible jobs (`sum`, `batch`, `inventory`, `go-test`, `gpu_demo`). Service containers bind strictly to `127.0.0.1:<port>`, run hardened (`--read-only`, `--cap-drop=ALL`, `--security-opt=no-new-privileges:true`, `--restart=no`, non-root), and carry `com.computefabric.kind=service` so job recovery and unrelated containers remain untouched.
- **Stale reconciliation & emergency stop:** Missing Worker heartbeats past `Freshness` (15 s) mark live instances `LOST` without claiming confirmed container stop. `worker stop` or device revocation immediately terminates local managed service containers even while disconnected and queues confirmed `STOPPED` reports for reconnect.

```textproto HeartbeatRequest
capabilities {
  os: OPERATING_SYSTEM_LINUX
  architecture: ARCHITECTURE_ARM64
  logical_cpu_cores: 4
  memory_mib: 4096
  supported_commands { command_id: "sum" workspace_id: "demo" }
  service {
    version: 1
    runtime: "DOCKER_LINUX"
    policy: SERVICE_POLICY_MODE_ALWAYS_ON
    max_service_cpu: 2
    max_service_memory_mib: 512
    port_range_start: 19100
    port_range_end: 19199
    profiles {
      profile_id: "service-demo"
      version: 1
      revision: "1111111111111111111111111111111111111111111111111111111111111111"
      target_os: OPERATING_SYSTEM_LINUX
      target_arch: ARCHITECTURE_ARM64
      image_digest: "sha256:3333333333333333333333333333333333333333333333333333333333333333"
      default_cpu_cores: 1
      default_memory_mib: 64
      max_cpu_cores: 2
      max_memory_mib: 512
      max_pids: 64
      tmp_mib: 16
      health_path: "/healthz"
      health_interval_s: 2
      health_timeout_s: 2
      unhealthy_threshold: 2
      startup_grace_s: 15
      default_restart_policy: SERVICE_RESTART_POLICY_ON_FAILURE
      max_restarts_in_window: 3
      restart_window_s: 60
      auth_required: false
    }
  }
}
availability: AVAILABILITY_READY
```

```textproto SyncServicesRequest
service_version: 1
```

```textproto SyncServicesResponse
server_time { seconds: 1798624800 }
services {
  service_id: "SV1"
  alias: "demo-api"
  instance_id: "SI1"
  generation: 1
  desired_state: SERVICE_DESIRED_STATE_RUNNING
  profile_id: "service-demo"
  profile_version: 1
  profile_revision: "1111111111111111111111111111111111111111111111111111111111111111"
  image_digest: "sha256:3333333333333333333333333333333333333333333333333333333333333333"
  cpu_cores: 1
  memory_mib: 64
  host_port: 19100
  health_path: "/healthz"
  restart_policy: SERVICE_RESTART_POLICY_ALWAYS
  trace_id: "tr_abcdef0123456789"
}
```

```textproto ReportServiceStatusRequest
service_id: "SV1"
instance_id: "SI1"
generation: 1
state: SERVICE_STATE_HEALTHY
restart_count: 0
consecutive_failures: 0
last_probe_status: 200
last_probe_ms: 4
diagnostic: "health probe passed"
```

```textproto ReportServiceStatusResponse
accepted: true
desired_state: SERVICE_DESIRED_STATE_RUNNING
replayed: false
```

## 15. Step 14 additive owner job listing, `jobs:admin`, and compute duration contract

Step 14 ([ADR-011](../adr/0011-owner-web-dashboard-and-bff.md)) extends the HTTP API (`1.8.0`) additively over PostgreSQL schema `8` (zero migration and zero Worker protobuf changes):

- **`GET /v1/jobs` (keyset-paginated job listing):** Query parameters `state`, `command_id`, `subject`, `limit` (`1..100`, default `25`), and numeric `cursor` (exclusive upper-bound job ID ordered newest-first). Returns `JobSummary` rows (`job_id`, `subject`, `command_id`, `state`, optional `project_alias`/`session_id`/`trace_id`/`pause_reason`/`pause_pending`/`cancel_pending`/`current_checkpoint`/`completed_at`, `execution_attempts_used`, `latest_attempt` summary, `created_at`, `updated_at`) without raw `stdout`/`stderr` blobs.
  - Callers holding `jobs:read` without an owner inspector scope see only their own `(owner, subject)` jobs; passing a foreign `subject` or `subject=all` returns `403 FORBIDDEN`.
  - Non-delegated owner tokens holding `jobs:admin`, `monitoring:read`, or `audit:read` may pass `subject=all` or a specific subject under their owner namespace.
- **Non-delegated owner scope `jobs:admin`:** Rejected on `delegated` callers by `ParseCallers` and runtime checks (`CanAdminJobs`, `CanInspectAnyJob`).
  - `jobs:admin`, `monitoring:read`, or `audit:read` permits owner-wide read on `GET /v1/jobs` and `GET /v1/jobs/{id}`.
  - `GET /v1/jobs/{id}` returns `latest_attempt.result.stdout`/`stderr` only to `jobs:admin` or to the job's own subject holding `jobs:read`. Other inspectors receive `output_withheld: true` and no `stdout`/`stderr`; the `Result` schema requires exactly one of the two forms.
  - `jobs:admin` permits owner-wide read on `GET /v1/jobs/{id}/artifacts*` and owner intervention (`POST /v1/jobs/{id}/pause`, `/resume`, `/cancel`) across delegated agents' jobs under the same owner, recording `audit_events` with the owner's `subject` and `job_subject` metadata.
  - After a `jobs:admin` caller pauses another subject's job, `POST /v1/jobs/{id}/resume` requires `jobs:admin` until a resume clears the hold; the job's own subject receives `403 FORBIDDEN` (audited as `job.resume` with outcome `FORBIDDEN`), including after re-pausing. The hold is derived from `job_controls` and the transactional `job.pause`/`job.resume` audit rows, and fails closed if retention purged them.
  - Read-only `audit:read` / `monitoring:read` tokens remain strictly unable to mutate foreign-subject jobs or read foreign artifact contents (`403 FORBIDDEN`).
- **Additive `compute_ms` on `GET /v1/monitoring/summary`:** Optional object carrying `total_runtime_ms`, `cpu_runtime_ms`, `gpu_runtime_ms`, and `window_ms` aggregated from schema `8` `job_telemetry`, `jobs`, and `attempts` rows. GPU runtime includes jobs with `requirements.gpu` or attempts recording `selected_gpu_id`.
- **Loopback BFF (`cmd/fabric-dashboard`):** Binds strictly to `127.0.0.1:<port>` (or `[::1]:<port>`), holds Controller CA and bearer token server-side (re-reading `FABRIC_CALLER_TOKEN_FILE` per request), issues its session cookie only through a one-time launch-token exchange (`POST /api/auth/exchange`), answers every other `/api/*` route except `GET /api/health` with `401` until that session exists, enforces `Host`/`Origin`/`Sec-Fetch-Site`/CSRF cookie+header checks, serves the embedded React SPA under strict CSP, and never exposes raw Controller credentials to the browser.

## 16. Step 19 additive cross-device checkpoint migration and deterministic replay/evaluation contract

Step 19 ([ADR-015](../adr/0015-checkpoint-migration-and-replay-eval.md)) extends the HTTP API (`1.9.0`), Worker protocol (`checkpoint_version = 2`, 19 total RPCs), and PostgreSQL schema (`8 -> 9`, `009.sql`) additively while preserving 100% compatibility with Step 1–18 jobs, `LOCAL_ONLY` checkpoints, and `checkpoint_version = 1` Workers:

- **Opt-in migratable checkpoints (`CheckpointPolicy.migratable: true`):** When a `batch` job sets `migratable: true`, only Workers advertising `Capabilities.checkpoint.version = 2` and claiming with `ClaimWorkRequest.checkpoint_version = 2` may claim it. Legacy `checkpoint_version = 1` Workers continue executing non-migratable `batch` jobs and never receive migratable or remote-migration offers.
- **Fenced incremental checkpoint upload (`BeginCheckpointUpload`, `WriteCheckpointBlobChunk`, `CommitCheckpoint`):** After cooperative exit `75` and local verification, the Worker declares the canonical manifest digest/size and segment descriptors (`CheckpointBlobDescriptor`). The Controller validates the active `CHECKPOINTING` attempt's fencing token, enforces subject/global storage quotas, deduplicates blobs already stored in `blobs(owner, subject, sha256)`, and returns `upload_id` (`CU<n>`), `missing_blobs`, and `chunk_size_bytes = 32768`. Missing blobs stream via `WriteCheckpointBlobChunk`, verify SHA-256 on completion, and promote into `blobs`. Supplying `checkpoint_upload_id` and `portable: true` on `CommitCheckpoint` atomically verifies all blobs and commits `storage_mode = DURABLE_CONTROLLER`, `portable = true`, `source_os`, `source_arch`, `durable_blob_count`, and `durable_bytes`. If durable upload fails within the pause grace window, the Worker degrades safely by committing `LOCAL_ONLY`.
- **Cross-device restore & locality-first scheduling (`ReadCheckpointManifest`, `ReadCheckpointBlobChunk`):** A `PAUSED` checkpoint is eligible for remote claim only when `storage_mode == DURABLE_CONTROLLER`, `portable == true`, `checkpoint_version >= 2`, `(format_version, runtime_version)` match, and `JobSpec.Requirements` fit the target Worker. Locality is preferred when the origin Worker is fresh and `READY`. Before `AcceptAttempt`, the resuming Worker calls `ReadCheckpointManifest` and `ReadCheckpointBlobChunk` (fenced strictly to `attempt.resume_checkpoint`), stages files atomically, and runs full SHA-256 and record-continuity verification against `resume_checkpoint.device_id` (`source_device_id`). Any transfer or integrity failure declines cleanly with `DECLINE_REASON_CHECKPOINT_UNAVAILABLE` (`0` execution attempts consumed). On remote resume, the Controller records `migrated_from_device_id` and audits `checkpoint.migrate`.
- **Deterministic Replay and Evaluation (`POST /v1/replays`, `GET /v1/replays`, `GET /v1/replays/{id}`):** Evaluates immutable recorded `job` (`J<n>`), `session` (`AS<n>`), or `trace` (`tr_<hex>`) histories against an optional candidate `ReplayPolicy` (delegation/profile/resource/checkpoint/routing checks) and returns a redacted, bounded (`<= 128 KiB`) `EvalReport` (`EV<n>`). Enforces `side_effects: "disabled"` across OpenAPI, Go validation, PostgreSQL `CHECK`, and CLI `fabric eval`, producing zero new jobs, attempts, approvals, or services.

```textproto HeartbeatRequest
capabilities {
  os: OPERATING_SYSTEM_LINUX
  architecture: ARCHITECTURE_ARM64
  logical_cpu_cores: 4
  memory_mib: 4096
  supported_commands { command_id: "sum" workspace_id: "demo" }
  supported_commands { command_id: "batch" workspace_id: "demo" }
  checkpoint {
    version: 2
    format_version: 1
    runtime_version: 1
  }
}
availability: AVAILABILITY_READY
```

```textproto ClaimWorkRequest
checkpoint_version: 2
```

```textproto BeginCheckpointUploadRequest
attempt { job_id: "J8" attempt_id: "A8" fencing_token: 1 }
manifest_digest: "4444444444444444444444444444444444444444444444444444444444444444"
manifest_size: 412
segments {
  name: "seg-A8-g1-1-4500.dat"
  sha256: "5555555555555555555555555555555555555555555555555555555555555555"
  size: 93796
}
```

```textproto BeginCheckpointUploadResponse
upload_id: "CU1"
missing_blobs {
  sha256: "4444444444444444444444444444444444444444444444444444444444444444"
  size: 412
  confirmed_offset: 0
}
missing_blobs {
  sha256: "5555555555555555555555555555555555555555555555555555555555555555"
  size: 93796
  confirmed_offset: 0
}
reused_blob_count: 0
reused_bytes: 0
chunk_size_bytes: 32768
expires_at { seconds: 1798714800 }
replayed: false
```

```textproto WriteCheckpointBlobChunkRequest
attempt { job_id: "J8" attempt_id: "A8" fencing_token: 1 }
upload_id: "CU1"
sha256: "4444444444444444444444444444444444444444444444444444444444444444"
offset: 0
data: "{\"format_version\":1}"
```

```textproto WriteCheckpointBlobChunkResponse
upload_id: "CU1"
sha256: "4444444444444444444444444444444444444444444444444444444444444444"
confirmed_offset: 412
complete: true
```

```textproto CommitCheckpointRequest
attempt { job_id: "J8" attempt_id: "A8" fencing_token: 1 }
reason: PAUSE_REASON_MANUAL
confirmed_process_exited: true
confirmed_files_verified: true
manifest {
  format_version: 1
  runtime_version: 1
  processed_records: 4500
  total_records: 10000
  input_digest: "3ac8d6f9ee8b4c9896592f8bc40eb0574cd9d70d1ee652822ca99d3d3ab08c8f"
  manifest_digest: "4444444444444444444444444444444444444444444444444444444444444444"
  segment_count: 1
  total_bytes: 93796
}
checkpoint_upload_id: "CU1"
portable: true
```

```textproto CommitCheckpointResponse
replayed: false
job_state: JOB_STATE_PAUSED
attempt_state: ATTEMPT_STATE_CHECKPOINTED
checkpoint {
  checkpoint_id: "C2"
  job_id: "J8"
  source_attempt_id: "A8"
  device_id: "W1"
  format_version: 1
  runtime_version: 1
  processed_records: 4500
  total_records: 10000
  input_digest: "3ac8d6f9ee8b4c9896592f8bc40eb0574cd9d70d1ee652822ca99d3d3ab08c8f"
  manifest_digest: "4444444444444444444444444444444444444444444444444444444444444444"
  generation: 1
  storage_mode: CHECKPOINT_STORAGE_MODE_DURABLE_CONTROLLER
  portable: true
  source_os: OPERATING_SYSTEM_WINDOWS
  source_arch: ARCHITECTURE_AMD64
  durable_blob_count: 2
  durable_bytes: 94208
}
```

```textproto ClaimWorkResponse
offer {
  attempt { job_id: "J8" attempt_id: "A9" fencing_token: 2 }
  job {
    command_id: "batch"
    arguments: "10000"
    workspace_id: "demo"
    requirements { logical_cpu_cores: 1 memory_mib: 64 os: OPERATING_SYSTEM_ANY architecture: ARCHITECTURE_ANY }
    timeout_seconds: 300
    retry_policy { max_execution_attempts: 1 retry_on_failure: false retry_on_loss: false }
    checkpoint_policy { version: 1 format_version: 1 runtime_version: 1 migratable: true }
  }
  offer { expires_at { seconds: 1798711210 } remaining_ms: 10000 }
  resume_checkpoint {
    checkpoint_id: "C2"
    job_id: "J8"
    source_attempt_id: "A8"
    device_id: "W1"
    format_version: 1
    runtime_version: 1
    processed_records: 4500
    total_records: 10000
    input_digest: "3ac8d6f9ee8b4c9896592f8bc40eb0574cd9d70d1ee652822ca99d3d3ab08c8f"
    manifest_digest: "4444444444444444444444444444444444444444444444444444444444444444"
    generation: 1
    storage_mode: CHECKPOINT_STORAGE_MODE_DURABLE_CONTROLLER
    portable: true
    source_os: OPERATING_SYSTEM_WINDOWS
    source_arch: ARCHITECTURE_AMD64
    durable_blob_count: 2
    durable_bytes: 94208
  }
  trace_id: "tr_1919191919191919"
}
```

```textproto ReadCheckpointManifestRequest
attempt { job_id: "J8" attempt_id: "A9" fencing_token: 2 }
checkpoint_id: "C2"
```

```textproto ReadCheckpointManifestResponse
checkpoint_id: "C2"
manifest_digest: "4444444444444444444444444444444444444444444444444444444444444444"
manifest_size: 412
manifest_json: "{\"format_version\":1}"
segments {
  name: "seg-A8-g1-1-4500.dat"
  sha256: "5555555555555555555555555555555555555555555555555555555555555555"
  size: 93796
}
```

```textproto ReadCheckpointBlobChunkRequest
attempt { job_id: "J8" attempt_id: "A9" fencing_token: 2 }
checkpoint_id: "C2"
sha256: "5555555555555555555555555555555555555555555555555555555555555555"
offset: 0
max_bytes: 32768
```

```textproto ReadCheckpointBlobChunkResponse
data: "1,0123456789abcdef\n"
offset: 0
next_offset: 19
total_size: 93796
eof: false
```

## 17. Owner-Only Custom Command Execution (`command_id = "exec"`, `OpenAPI v1.10.0`)

- **Authorization boundary:** Submitting `command_id = "exec"` requires both `jobs:submit` and the non-delegated owner scope `jobs:exec`. Delegated coding-agent callers (`"type": "delegated"`) cannot hold `jobs:exec` (`ParseCallers` refuses to load it) and cannot request human approvals for `exec`; delegated `exec` submissions always fail with `403 FORBIDDEN`.
- **Direct-`argv` specification:** `arguments` holds `1..64` literal UTF-8 strings (`<= 1024` bytes each, no NUL bytes). `arguments[0]` must be a bare executable name resolved via `PATH` or a safe relative path inside the staged workspace (`..` and absolute host paths are rejected). `timeout_seconds` accepts `1..86400`. `snapshot` and `checkpoint_policy` are optional; `execution_profile` is forbidden.
- **Worker opt-in:** Workers advertise `{command_id: "exec", workspace_id: "demo"}` (requiring `WorkspaceCapabilities` v1) only when `FABRIC_ALLOW_OWNER_EXEC=true` and locally decline `exec` offers otherwise (`DECLINE_REASON_LOCAL_POLICY`).

```textproto HeartbeatRequest
capabilities {
  os: OPERATING_SYSTEM_WINDOWS
  architecture: ARCHITECTURE_AMD64
  logical_cpu_cores: 8
  memory_mib: 16384
  supported_commands { command_id: "sum" workspace_id: "demo" }
  supported_commands { command_id: "batch" workspace_id: "demo" }
  supported_commands { command_id: "inventory" workspace_id: "demo" }
  supported_commands { command_id: "exec" workspace_id: "demo" }
  checkpoint { version: 2 format_version: 1 runtime_version: 1 }
  workspace { version: 1 max_snapshot_bytes: 67108864 max_artifact_bytes: 16777216 }
}
availability: AVAILABILITY_READY
```

```textproto ClaimWorkResponse
offer {
  attempt { job_id: "J9" attempt_id: "A10" fencing_token: 1 }
  job {
    command_id: "exec"
    arguments: "python"
    arguments: "train.py"
    arguments: "--epochs"
    arguments: "5"
    workspace_id: "demo"
    requirements { logical_cpu_cores: 2 memory_mib: 1024 os: OPERATING_SYSTEM_ANY architecture: ARCHITECTURE_ANY }
    timeout_seconds: 3600
    retry_policy { max_execution_attempts: 1 retry_on_failure: false retry_on_loss: false }
    snapshot {
      snapshot_id: "S1"
      manifest_digest: "4f97137437c0f0bc4dab6cd85fdce08c4f8ed248cd1f8824720488f5f4dcdfb7"
    }
  }
  offer { expires_at { seconds: 1798718410 } remaining_ms: 10000 }
  trace_id: "tr_2020202020202020"
}
```

```textproto AcceptAttemptRequest
attempt { job_id: "J9" attempt_id: "A10" fencing_token: 1 }
snapshot_id: "S1"
```

```textproto ReportResultRequest
attempt { job_id: "J9" attempt_id: "A10" fencing_token: 1 }
result {
  outcome: RESULT_OUTCOME_EXITED
  exit_code: 0
  stdout { data: "epoch=5 loss=0.042\n" truncated: false }
  stderr { data: "" truncated: false }
  artifacts {
    artifact_id: "R3"
    name: "model.json"
    media_type: "application/json"
    size: 128
    sha256: "3333333333333333333333333333333333333333333333333333333333333333"
  }
}
timings { staging_ms: 35 runtime_ms: 1420 checkpoint_ms: 0 }
```
