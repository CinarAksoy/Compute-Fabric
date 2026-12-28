# Step 3 · Connect the Worker and CLI

**Status — Local CPU workflow implemented and exercised (2026-12-27). Physical Windows sleep/resume verification remains open.** Build on the [Step 2 Controller](controller-step-2.md) and its [local setup](../controller-local.md). Use the [v1 contract](../contracts/controller-v1.md), [HTTP API](../../api/v1/openapi.yaml), and [generated Worker protocol](../../proto/fabric/worker/v1/worker.proto) for all wire behavior.

**Goal.** On one Windows machine, submit a CPU job through the CLI, let an enrolled Worker launch a real process, then retrieve its output after the Worker goes offline and the Controller restarts. The example program sums 1 through 100 and prints `5050`.

**First milestone.** Enroll the Worker once, restart it, and see a fresh heartbeat for the same device ID. Keep admission blocked until the process runner and watchdog pass their checks. This lets us debug connectivity independently of process execution.

## 3.1 Start and stop the Worker

- [x] Replace the scaffold in `cmd/worker/` with configuration loading, structured logging, cancellation, and orderly shutdown. Use a private state directory outside the repository. Prevent two processes from operating the same Worker identity concurrently.
- [x] Define settings for the Controller HTTPS URL, gRPC address, trusted CA, device name, local workspace, and executable path. Document the proposed `worker enroll`, `worker start`, and local stop controls. Keep Controller database and signing credentials on the Controller side.
- [x] Start blocked. Check for unfinished local work and establish cleanup before allowing admission. A shutdown request must immediately prevent new claims and signal active work to stop.

**Exit check.** Exercise clean startup and shutdown in a temporary state directory. Reject invalid configuration and concurrent use of the same directory. Verify logs omit credentials.

## 3.2 Enroll once and reconnect

- [x] Use the existing Controller administrator flow to issue a single-use token. Read it through standard input. Generate the Ed25519 key locally, sign the certificate request, and call `POST /v1/enrollments` over verified HTTPS.
- [x] Verify the returned device URI, public key, client usage, validity, and certificate chain against configured trust. Persist the complete identity atomically with restricted access. Refuse partial or mismatched credentials.
- [x] Connect to the separate mutual TLS listener with the generated `WorkerService` client. Reload the same identity on restart. Recover transient disconnects with bounded retries. Block on expired or revoked credentials.
- [x] Rehearse a lost enrollment response. Use the existing inspect/revoke commands, issue a fresh token, and replace the registration with a new key and device ID.

**Exit check.** Verify reconnection without a second enrollment, rejection of the old credentials after replacement, and rejection of an untrusted Controller. Confirm the saved identity with a heartbeat in 3.3.

## 3.3 Report capabilities and availability

- [x] Implement a Windows adapter under `internal/telemetry/` for OS, architecture, allocatable logical CPUs and memory. Advertise only configured command/workspace pairs. Keep unsupported platforms blocked until they have verified cleanup and deadline handling.
- [x] Put the admission decision in `internal/policy/`. Combine connection state, owner stop, available resources, runner readiness, and local slot occupancy. A stale Controller snapshot cannot override a local block.
- [x] Send `Heartbeat` immediately, every five seconds including during execution, and on availability changes. Use `BLOCKED`, `BUSY`, and `READY` consistently. A heartbeat never extends a lease.

**Exit check.** Inspect `GET /v1/devices` with the existing HTTPS setup. Observe the same device across restart, freshness becoming false after 15 seconds of silence, and recovery after reconnect. Verify blocked admission while the watchdog is unavailable.

## 3.4 Build the CPU runner and assignment flow

Develop this stage with a controlled test harness. Enable live admission only after 3.5.

- [x] Add a small standalone Go demo program for `sum`. Parse two canonical integer arguments in the v1 range, validate ordering, use 64-bit arithmetic, and print the inclusive sum. Test the upper bound. Configure its absolute path and the `demo` workspace locally.
- [x] In `internal/execution/`, launch only this allowlisted program under a limited account using an argument vector and a dedicated working directory. Exclude credentials from the child environment. Attach process-tree supervision before the child can start work.
- [x] Drain stdout and stderr concurrently. Retain the first 16,384 bytes of each stream and track truncation independently. Distinguish exit, start failure, timeout, and local stop. Keep admission blocked if process exit is uncertain.
- [x] Serialize assignment changes. Claim one offer, recheck policy, accept it, and recheck before launch. Track job ID, attempt ID, and fencing token together. A repeated claim or acceptance must never launch a second process. Send a confirmed decline only when launch was never attempted.
- [x] Report the actual outcome after cleanup. Retry an ambiguous acknowledgment with identical bytes and fields. Discard stale assignments and surface conflicting reports. Observe the two-second claim cooldown from the contract.

**Exit check.** Count real launches during duplicate replies. Verify one launch for a valid attempt and zero for a pre-launch decline. Exercise missing executable, binary output, overflowing streams, and a child that spawns a descendant.

## 3.5 Enforce leases and local stop

The watchdog is the local mechanism that stops the entire process tree when execution authority ends. It must operate even while a network request is stalled.

- [x] Bound acceptance by the original offer window. Use the monotonic request start plus remaining grant time minus the five-second stop margin. A full 30-second grant received two seconds after sending leaves at most 23 seconds before the local stop deadline.
- [x] Renew every ten seconds from the previous successful grant request's start. Limit RPCs to three seconds and the applicable deadline. Retry transport failures after one second with the same sequence while safe. Ignore stale replies and never revive a stopped attempt.
- [x] Enforce the job timeout independently. On owner stop, immediately block admission and terminate locally. On authorization denial stop immediately. During transport loss enforce the last valid local deadline. Confirm the entire tree exits before accepting new work.
- [x] Use Windows Job Objects to contain descendants and handle abrupt Worker exit and restart. Confirm cleanup before returning to readiness and never relaunch an old attempt on restart.
- [x] Use an elapsed-time clock that includes suspension and verify cleanup after a simulated elapsed-time jump.
- [ ] Exercise physical machine sleep/resume with an active test process. The Windows adapter uses the documented sleep-inclusive timer, and simulated elapsed-time and actual process-exit checks passed. Physical suspension of the host remains to be tested.

**Exit check.** Use a long-lived test helper to cross renewal boundaries. Drop and delay replies, interrupt connectivity, and trigger local stop. Record process IDs, deadlines, and observed exit times. Check that no descendants survive. Enable live claims only on a verified adapter.

## 3.6 Build the CLI

The proposed command names below are local UX choices. This stage can proceed alongside Worker development using the running Controller.

| Command | Expected behavior |
| --- | --- |
| `fabric devices` | Show device ID, capabilities, freshness, availability, and reservation separately. |
| `fabric run sum 1 100` | Submit the v1 demo spec and print the job ID promptly. |
| `fabric job <id>` | Show job state, latest attempt, and available result. Decode base64 output, distinguish streams, and display truncation. |

- [x] Replace `cmd/fabric/` scaffolding. Configure the HTTPS endpoint, trusted CA, and scoped caller token. Document the sample defaults of one CPU, 64 MiB, 60 seconds, and one execution attempt.
- [x] Persist the submission key and exact request before sending. Provide a way to retry a pending submission across CLI restarts. Reuse the same key and inputs on a lost reply or 503. Use a new key for a deliberate new run.
- [x] Provide clear errors and exit codes for validation, authorization, conflicts, missing jobs, and unavailable services. Preserve the latest closed attempt when a job requeues.

**Exit check.** Run the CLI against the Controller. Lose the first response, restart the CLI, recover the same job ID, and verify exactly one stored job. Confirm changed inputs with the same key return a conflict.

## 3.7 Prove the local workflow

1. Build the Controller, Worker, CLI, and demo executable. Use an isolated PostgreSQL database and temporary identities. Record OS, architecture, Go and PostgreSQL versions, and exact commands.
2. Enroll the Worker, restart it, and confirm the CLI sees the same fresh, ready device.
3. Submit `fabric run sum 1 100`. Capture the returned ID. Verify one actual launch, exit code zero, `SUCCEEDED`, and decoded output `5050`.
4. Stop the Worker, restart the Controller against the same database, and look up that ID again. Verify the saved result is identical.
5. Run the fault cases below. Use separate test helpers for long-running processes and fault injection. Keep the public v1 command allowlist limited to `sum`.

### Coverage carried forward from Step 2

| Contract scenarios | Evidence to collect |
| --- | --- |
| `EnrollmentRecoveryAndScopes` | Saved identity, reconnect, replacement, and denial of the old identity |
| `SameWorkerClaimReplay`, `LostAcceptReply`, `DeclineRefund` | Actual launch counts, unchanged replay deadline, and refunded charge for confirmed non-launch |
| `RenewReplayAndDelay`, `RetryLossStaleResult` | Process exit by the local deadline, stale reply rejection, and preservation of the newer attempt |
| `RestartBeforeExpiry`, `RestartAfterExpiry` | Live renewal after a short Controller restart and confirmed cleanup after a prolonged outage |
| `LostWorkerDefault`, `RevokeDeviceDuringLease`, `OwnerLocalStopOffline` | Local fault injection now. Repeat on two machines with a real partition and revocation in Step 4 |
| `LocalAndRemoteSum` | Local binary-to-binary exchange now. Repeat through Oracle in Step 4 |

**Completion checklist**

- [x] Add repeatable binary-level tests under `tests/e2e/` and failure tests under `tests/faults/`. Keep unit tests beside the packages. Document local setup and the owner stop procedure.
- [x] Run `go build ./...`, `go test ./...`, `go vet ./...`, `git diff --check`, the [PostgreSQL suite](../controller-local.md), and the new runtime tests. Record pass, failure, and skip counts with the exact environment and commands.
- [x] Update the README and this plan with observed behavior. Separate simulated time and network failures from measured process exits. Carry the four two-machine scenarios into Step 4 with their local results and remaining prerequisites.

## Implementation record

The [Worker and CLI guide](../worker-local.md) describes the runtime commands and environment settings. The Controller v1 wire contracts remain unchanged. The CLI produces the normalized CPU job spec, journals the key and exact request, and exposes device discovery and job lookup. The Worker enrolls using Ed25519 and verified HTTPS, persists a restricted identity record, and uses mutual TLS on the Worker listener.

`internal/worker` serializes assignments, rechecks policy and tracks the job, attempt and fencing token together. It saves a local attempt watermark before trying to launch, and saves any completed result that needs acknowledgment. Heartbeats run independently from the claim and execution loop. A disconnected Worker blocks new work. An active process keeps its last valid local grant while the Worker tries to renew. A terminal result replay uses the same reference, outcome and captured bytes.

`internal/execution` provides the Windows/amd64 process adapter. It creates a suspended process with the Job Object in the process-creation attribute list, so the containment is established at creation. The Job Object kills descendants when its last handle closes. A persisted named-job journal allows restart to verify and complete cleanup before admission. The child receives the configured executable, argument vector, working directory and a minimal environment. A non-elevated Worker account is required. The adapter polls the sleep-inclusive `GetTickCount64` elapsed-time clock, begins termination one second before the derived local stop deadline, and confirms the entire Job Object is empty before returning. See [Windows time](https://learn.microsoft.com/en-us/windows/win32/sysinfo/windows-time) for the clock semantics. Unsupported runtime adapters advertise blocked admission.

### Verification on 2026-12-27

Windows 11 Pro build 26300, amd64, AMD Ryzen 7 5800H (16 logical processors), 16,487,866,368 bytes of physical memory. Go 1.27.5, PostgreSQL 17.5, pgx 5.7.6, gRPC Go 1.78.0 and protobuf Go 1.36.11. Tests used a temporary loopback PostgreSQL cluster on port 55483 with database `fabric_test`, unique schemas, ephemeral TLS authorities and temporary executable and state directories. No Oracle or remote home PC was used.

```powershell
$env:FABRIC_TEST_DATABASE_URL = 'postgres://fabric@127.0.0.1:55483/fabric_test?sslmode=disable'
go test ./tests/integration ./internal/store ./cmd/controller -count=1 -v
go test ./tests/e2e -count=1 -v
go test ./... -count=1 -v
go build ./...
go vet ./...
git diff --check
```

Without the test database variable, `go test ./... -count=1 -v` passed 12 tests and nested subtests and skipped 34 DB-dependent cases. With the database variable, the Step 2 regression suite passed 30 tests with zero failures and skips. The binary-level runtime suite passed all four scenarios with zero failures and skips. The final full command with PostgreSQL passed **46 tests and nested subtests, zero failures, zero skips**, including four binary-level scenarios in 231.660 seconds. `go build ./...`, `go vet ./...`, and `git diff --check` passed. Cross-compilation with `GOOS=linux`, `GOARCH=amd64` and `go build ./...` also passed. The Step 1 validator, run through the existing `fabric-step1-validation` Python environment, passed 20 HTTP examples, 13 gRPC examples, all six RPCs and 78 local Markdown links.

The initial combined runtime run exposed a long default gRPC connection backoff after an outage. The Worker now caps reconnect backoff at two seconds, and the repeated outage and final full checks passed.

### Local contract evidence

| Scenario | Observed behavior |
| --- | --- |
| Enrollment recovery and reconnect | The HTTPS test relay lost a committed enrollment reply. Administrator inspection found the registration, revocation invalidated it, and a fresh token enrolled a replacement. A saved identity reconnected after restart. Duplicate processes, a copied identity in another local state directory, and an untrusted CA were rejected. Discovery became stale after 15 seconds of silence. Missing executable configuration produced a fresh `BLOCKED` heartbeat. |
| Submission replay and local sum | A committed HTTPS submission reply was lost. A fresh CLI process retried its persisted key and returned `J1`. PostgreSQL contained one job. Changing the upper bound under that key returned 409. One observed process launch produced `5050` with exit code zero. The complete job view survived Worker stop and Controller restart unchanged. |
| Claim, acceptance, completion replay and decline | A loopback mTLS relay dropped each of the first committed claim, acceptance and result replies while forwarding to the real Controller and PostgreSQL. Replayed claim and acceptance preserved the reference and expiry. The Worker launched once and reported identical bytes again. A second job was accepted, then owner stop arrived before its delayed acknowledgment. The confirmed pre-launch decline left the job queued with its closed `DECLINED` attempt and zero used execution attempts. Restart allowed a new attempt. |
| Renewal replay and delay | An injected RPC stub returned a transport failure and delayed a renewal beyond the prior local deadline. The retry reused sequence 1. The running Windows process tree was confirmed stopped before 15 seconds (about 14.03 seconds from request start), while the fake reply was outstanding. The late reply could never restart execution. |
| Short and prolonged Controller outage | Actual Controller process restart before expiry allowed a second live renewal. Subsequent outages stopped the process tree locally. Recovery within the grant accepted the local-stop result as `FAILED`; recovery after expiry gave the default `LOST`. The Worker discarded the expired pending report. |
| Owner stop and revocation | Owner stop with the Controller process offline terminated the parent and descendant. Restart replayed the saved result. Actual device revocation caused the running Worker to stop upon authorization denial; the reservation reconciled to `LOST` at expiry. |
| Crash and stale result | Abrupt termination of the actual Worker killed its process tree. Restarted Worker recovered the same identity. A job with explicit retry-on-loss acquired a newer attempt after the old lease elapsed. An authenticated result addressed to the old attempt was rejected with `FAILED_PRECONDITION`; the newer running attempt was preserved. |
| Output and timeout | Real helpers wrote binary bytes and overflowing stdout and stderr. Each stream retained 16,384 bytes and set its own truncation flag. Missing executable returned start failure. The independently timed process and its descendant exited after the 700 ms limit. The upper-bound sum was 500,000,500,000. |

### Measured process exits

| Test | Process IDs observed | Elapsed time |
| --- | --- | --- |
| Runner owner stop | 19024, 1012 | 23.0099 ms from cancellation to confirmed exit |
| Runner timeout | 23276, 28312 | 739.5899 ms total observed for a 700 ms timeout, including startup/cleanup |
| Abrupt supervisor termination | 19500, 24324 | 17.3023 ms to confirmed exit and recovery |
| Simulated elapsed-time jump | 22860, 5224 | 11.9462 ms to confirmed exit after injecting a one-minute jump |
| Controller outage after renewal | 31708, 28740 | 24.007648 s from taking the Controller offline to confirmed tree cleanup |
| Prolonged Controller outage | 29408, 30136 | 23.906261 s to cleanup, followed by `LOST` after lease expiry |
| Offline owner stop | 27116, 16360 | 161.3184 ms from the stop command to observed cleanup |
| Device revocation | 32500, 28196 | 4.8393582 s from admin revocation to observed cleanup |
| Actual Worker crash | 29728, 32116 | 10.2225 ms from termination to confirmed process-tree exit |

These are local measurements on the stated machine. The renewal-delay response and elapsed-time jump were injected. The process exit checks used actual Windows process IDs and Job Object accounting. Physical machine sleep/resume is still an open platform measurement.

### Step 4 handoff

| Scenario | Local result | Remaining two-machine verification |
| --- | --- | --- |
| `LostWorkerDefault` | Default job became `LOST` after prolonged Controller outage; explicit loss retry created a new fenced attempt after an actual Worker crash. | Interrupt connectivity between the home Worker and Oracle Controller while running a real process. Record actual exit and authoritative expiry. |
| `RevokeDeviceDuringLease` | Revocation stopped the local process tree and the outstanding lease expired. | Revoke the home Worker through the Oracle Controller during active execution and measure process exit and reservation recovery. |
| `OwnerLocalStopOffline` | A local stop command terminated the tree with the Controller process offline and saved the result for recovery. | Partition the actual network, request owner stop on the home machine, verify no descendants and reconcile after reconnection. |
| `LocalAndRemoteSum` | Real local CLI and Worker produced `5050`, and the result survived Controller restart. | Run the same commands over the deployed HTTPS and mutual-TLS endpoints, with separate caller/Worker machines and durable Oracle-side PostgreSQL. |

The remote checks require the Step 4 deployment, configured TLS trust and two actual devices. The physical suspension check requires a scheduled test on the Windows Worker host that permits sleeping and waking the machine with a disposable running job.
