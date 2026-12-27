# ADR-002 · Jobs, attempts, leases, and recovery

**Status:** Specified for Step 1, pending maintainer review and runtime verification.

## Records and ownership

| Record | Data needed for the first demo |
| --- | --- |
| Job | ID, owner, submitter, idempotency key and normalized request fingerprint, command and workspace IDs, arguments, CPU eligibility requirements, timeout, retry policy, execution-attempt usage, state, latest attempt ID |
| Attempt | ID, job ID, Worker ID, fencing token (also the per-job assignment number), state, lease expiry, last renewal sequence, outcome and bounded output or decline reason |
| Device | ID, owner, registration status, capabilities, last heartbeat, reported availability, single slot reservation |

The Controller is the only writer of authoritative job and attempt state. Persist the related changes in one PostgreSQL transaction and serialize competing updates to each job and Worker slot. Reusing a submission key with the same normalized request returns the original job ID within the owner and stable submitter scope. Reusing it with different inputs returns a conflict. Reconciliation may update the state before a lookup or claim. The latest attempt ID persists until the next assignment.

## Core flow

| Event | Job state after commit | Attempt state and conditions |
| --- | --- | --- |
| CLI submits valid work | `QUEUED` | No attempt yet. |
| Eligible Worker claims work | `LEASED` | Create an `OFFERED` attempt with an expiry and a new per-job fencing token. Reserve the job and the single Worker slot atomically. |
| Assigned Worker accepts | `RUNNING` | Transition to `RUNNING` after a local policy recheck. The Worker starts the process only after receiving a successful acceptance response and checking its local admission rules again. |
| Worker declines before launch | `QUEUED` | `DECLINED`. An offered attempt may be declined, or an accepted attempt may be declined if the Worker confirms it never launched the process. Release the slot. |
| Worker reports completion under a valid lease | `SUCCEEDED`, `FAILED`, or `QUEUED` | Exit code zero with outcome `EXITED` succeeds. Other outcomes close the attempt as `FAILED`; atomically requeue only if the failure retry policy and execution budget allow. Commit output and release the slot with the job update. |
| Offer expires before acceptance | `QUEUED` | `EXPIRED`. No process was authorized to start. |
| Accepted attempt expires | `LOST` by default, or `QUEUED` if retry is allowed | `LOST`. The execution outcome is unknown. Release the Controller's reservation. |

An accepted attempt can be marked `RUNNING` before its process actually starts. If the Worker disappears in that window, treat it as potentially executed. The Worker must track assignments within its process so a retried acknowledgment cannot launch the same attempt twice. After a Worker restart, it must finish local process cleanup before advertising a free slot. It never relaunches an old assignment from a prior process.

## Lease expiry and fencing

Every attempt update carries the job ID, attempt ID, and fencing token. Within the transaction, check the authenticated Worker, current attempt, token, state, and expiry against the Controller's database clock after acquiring the relevant locks. Expiry is effective at the deadline, including when the reconciliation loop has yet to record it. At equality, expiry wins over a live update. Reconcile expired assignments at startup, every second, and before operations that depend on their state. A restart preserves unexpired leases.

A duplicate acceptance for a still-valid attempt returns its current grant without extending the lease. A duplicate decline or terminal report for the latest attempt that matches the committed payload can be acknowledged without changing state, even after its former deadline. A superseded attempt is always stale. Conflicting reports or stale attempts cannot overwrite the current or committed outcome. Renewal uses a per-attempt sequence beginning at 1. A repeat of the last committed renewal returns the remaining grant without extending it, and an older or skipped sequence is refused.

The Worker renews before expiry. Derive its stop deadline from the remaining lease time returned by the Controller and the Worker’s monotonic request start time, with a safety margin for stopping the process. If a response arrives too late, the Worker cannot use it to start or continue the job. A Worker that cannot renew stops the process by its local deadline and confirms the process has exited before taking more work. Local emergency stop can end execution earlier.

### Version 1 timing and eligibility

| Setting | Fixed v1 value |
| --- | --- |
| Worker slots | One per registered device. |
| Heartbeat interval / freshness | 5 seconds / strictly less than 15 seconds since the last committed heartbeat. |
| Claim polling / RPC timeout | 2 seconds / 3 seconds per call. |
| Offer lifetime | 10 seconds from allocation. |
| Running lease | 30 seconds from acceptance or a new successful renewal. |
| Renewal interval / retry delay | 10 seconds from the last successful grant request's start / 1 second, bounded by the local stop deadline. |
| Local stop margin | 5 seconds. |
| Job runtime | 1–300 seconds from launch, measured on the Worker independently of the lease. |

The Controller requires an active registration, fresh heartbeat, reported `READY`, an unreserved slot, matching OS/architecture (or `ANY`), sufficient allocatable logical CPU cores and memory in MiB, and support for the command and workspace pair. The Worker checks current availability, policy, resources and the allowlisted command locally before accepting and again before launch. Heartbeat freshness influences assignment only. A running attempt is governed by its own authorization and lease.

Use PostgreSQL `clock_timestamp()` after locks for the authoritative time and persist a UTC deadline. Operationally the database clock must remain synchronized without backward steps during leases. The Worker uses elapsed monotonic time and must stop/clean up across suspend or restart before accepting work. Grants return the nonnegative, rounded-down remaining milliseconds at evaluation and the absolute deadline for diagnostics. A Worker computes `request_start + remaining_ms - 5000 ms`, rejects a grant with no safe time left, and must ensure the process tree exits by that deadline. Delayed responses cannot reset the deadline using receipt time. Once stopping begins, no response can authorize another launch or continuation of that process.

## Retry and checkpoint policy

The CPU demo defaults to one execution attempt with both failure and loss retry disabled. The caller may explicitly request 1–3 execution attempts and independently enable retry on failure and on loss. An offer consumes no execution budget. Acceptance charges one execution attempt immediately; a confirmed never-launched decline under a valid lease refunds that charge. Pre-launch declines and expired offers have no execution-budget limit and return to the queue. Each assignment still increments the fencing token. An accepted attempt that expires consumes its charge even if no process actually started. An expired accepted attempt becomes `LOST` and only queues a retry when `retry_on_loss` is true and budget remains. `FAILED` includes nonzero exit, start failure, timeout and local stop after launch or an attempted launch. Retry only when `retry_on_failure` is true and budget remains. Every retry uses a fresh attempt and fencing token. Fencing protects recorded state. A process may already have produced external effects, so workloads with side effects need application-level idempotency and explicit retry permission.

The complete transition and failure tables, response semantics, and examples are in the [Controller v1 contract](../contracts/controller-v1.md).

Reserve cooperative checkpointing for the later GPU milestone. A running Worker requests a save and moves through `CHECKPOINTING`. A checkpoint manifest identifies the job, source attempt, format version, progress, runtime compatibility, and output digests. The Controller may record `PAUSED` after a valid attempt commits a verified, accessible checkpoint and confirms it has released the process. Resume places the same job back in `QUEUED` and creates a new attempt on a compatible Worker that can access the checkpoint. If the grace period ends before commit, stop the process and retain the last verified checkpoint. Apply the interruption policy to decide whether to recover, restart, or leave the job stopped.

## Walkthroughs for implementation

| Scenario | Expected result |
| --- | --- |
| Normal completion | Submit, claim, accept, and report success. Restart the Controller and retrieve the saved result using the original job ID. |
| Lost Worker | Stop heartbeats and lease renewals after acceptance. The Worker stops locally at its deadline. The Controller records the attempt as lost and the job as `LOST` under the default policy. |
| Late result | Enable retry for loss, expire attempt 1, and assign attempt 2. Submit a completion from attempt 1. The Controller rejects it and leaves attempt 2 intact. |
| Restart during a lease | Restart the Controller before expiry. The same Worker can renew the existing lease. If the restart lasts past expiry, reconcile it as lost. |
| Competing claims or repeated messages | Only one Worker obtains an attempt for a particular queued job. Replayed submissions and completion reports preserve the original committed state. |
