# Step 6 · Cooperative checkpoints and resume

**Status — Implemented; software, PostgreSQL 17, Windows CPU runtime, and Oracle remote CPU batch workflow verified on 2026-12-28.** Start with a trusted CPU batch program on the Windows Worker. The [Step 5 hardware checks](controller-step-5.md) remain open. This step belongs to the intelligent compute phase of the [roadmap](../roadmap.md).

**Goal.** Process 10,000 records, interrupt the running application, release its resources, and finish the same job from verified progress. Compare the completed output with an uninterrupted run. Every input ID must appear exactly once with the expected value.

**First milestone.** Run the batch program locally, request a checkpoint after record 4,500, exit the process, then start a fresh process from the saved state. Verify that its first input is 4,501. Use a deterministic test barrier at the record boundary so the test can reproduce the interruption.

## How the job should behave

| Event | Controller state | Worker behavior |
| --- | --- | --- |
| J1 starts on W1 | J1 and A1 are `RUNNING` | Process records in order under the current lease. |
| Owner returns | J1 and A1 enter `CHECKPOINTING` when the request is acknowledged | Block admission locally at once. Signal the program to finish its current record, save, and exit within the safe deadline. |
| W1 confirms exit and supplies a verified manifest | J1 becomes `PAUSED`, A1 closes as `CHECKPOINTED`, and the slot is released in one transaction | Retain the committed files. Keep admission blocked while the owner is active. |
| W1 becomes eligible again | J1 returns to `QUEUED` and receives a new offer A2 with a higher fencing token | Recheck the saved files and policy before launch. Begin with the next unprocessed record. |
| A2 completes | J1 and A2 become `SUCCEEDED` | Report final count and output digest. Preserve output for independent verification. |

The example uses a checkpoint after 4,500 records. In normal operation the application decides which record boundary it can safely commit. Work after the last committed boundary may repeat. The output guarantee applies to this demo's records. External side effects still require application-level idempotency.

## 6.1 Define the protocol and failure rules

- [x] Draft [ADR-004](../adr/0004-cooperative-checkpoint-and-resume.md) and extend the [Controller contract](../contracts/controller-v1.md), [OpenAPI definition](../../api/v1/openapi.yaml), and [Worker protocol](../../proto/fabric/worker/v1/worker.proto). Regenerate Go bindings and update the contract validator. Document the state table above, including renewal, expiry, rejection, completion races, and acknowledgment replay.
- [x] Make checkpointing opt-in for the new batch command. Require a compatible Worker capability and claim version. Preserve existing CPU and GPU job fingerprints, results, and stop behavior. Legacy Workers must never receive a checkpoint assignment.
- [x] Start with Worker-local durable files and Controller-owned metadata. Bind resume to the same owner, device registration, job, input digest, runtime, and format. An incompatible or missing copy leaves the job paused with a visible reason. Automatic cross-device migration requires a later storage design.
- [x] Proposed accounting rule: a committed cooperative pause refunds the current execution charge once. Keep attempt IDs and fencing tokens increasing. Failed and lost attempts follow the existing retry policy. Bound automatic pause cycles and prevent repeated zero-progress interruptions from looping.
- [x] Distinguish manual pauses from owner-activity pauses. Manual pauses require explicit resume. Owner-activity pauses may resume after the full idle interval and cooldown. A manual stop always blocks local admission.

**Exit check.** Trace normal completion, repeated pause, pause versus completion, loss during save, and stale commit through the state table. Confirm that a default single-execution job can pause and finish.

## 6.2 Build the CPU reference program and checkpoint format

- [x] Add a standalone `cmd/batch/` program and a small cooperative Go helper in `internal/checkpoint/`. Use deterministic input IDs 1–10,000 and independently reproducible output values. Keep the full output on disk within an isolated per-job workspace. Return a bounded summary through the existing result channel.
- [x] Define a local request mechanism and pass only attempt-specific paths to the child. Keep Worker keys, its state directory, and Controller credentials outside the application workspace. Resolve files under the assigned root and reject traversal, links, and unexpected files.
- [x] Write immutable output segments. Publish the manifest last using a temporary file, flush, and atomic replacement. Reuse the publication pattern in `internal/localstate/`. Include format and runtime versions, job and source attempt IDs, progress, input fingerprint, ordered segment ranges, byte counts, and checksums.
- [x] Verify contiguous ranges, bounds, digests, and compatibility before each restore. Build the next generation without modifying committed segments. Retain the previous generation until the Controller acknowledges its replacement. Define size limits, cleanup, and retention for shared segments.

**Exit check.** Pass the 4,500-record milestone and compare every output record with the uninterrupted reference. Test partial writes, disk exhaustion, malformed ranges, and corrupted data. A failed save must leave the previous generation readable.

## 6.3 Persist checkpoints and fence old attempts

- [x] Add migration `003.sql` under `internal/store/` for checkpoint metadata, pause cause, resume source, and state constraints. Include `CHECKPOINTING` in both live reservation indexes, lease renewal, startup reconciliation, and discovery. Exercise migration on a populated schema-2 copy.
- [x] Implement begin and commit operations using the existing transaction lock and database clock. Check registration, assignment, latest attempt, fence, and unexpired lease. Accept commit only after the Worker verifies the files and confirms the process tree exited. The Controller stores the manifest identity and digest, while the Worker verifies local bytes.
- [x] Persist checkpoint selection, attempt closure, budget adjustment, and slot release atomically. Return the original acknowledgment for an identical latest replay. Reject conflicting payloads and superseded attempts. Serialize final results against checkpoint commits so only one outcome wins.
- [x] On expiry, reconcile the attempt under the usual loss policy. Keep previously committed progress available to permitted retries. Never promote orphan files from an expired attempt. On resume, carry the exact checkpoint identity into the new offer and preserve it through declined or expired offers.

**Exit check.** Real PostgreSQL tests cover restart before and after commit, duplicate commit, stale token, exact expiry, racing completion, and two simultaneous resume requests. Verify one current checkpoint, one live slot at most, and correct budget accounting.

## 6.4 Integrate the Worker and watchdog

- [x] Extend `internal/worker/` and `internal/execution/` so owner activity immediately blocks admission and requests a bounded save for opted-in jobs. The Worker must act locally even during disconnection. Keep lease renewal alive while permitted and avoid blocking the watchdog on disk or network I/O.
- [x] Bound saving by the earliest of the owner grace deadline, runtime timeout, and local lease deadline, reserving time for process-tree termination. On emergency stop or authorization denial, terminate immediately. If cleanup is uncertain, block admission until recovery confirms exit.
- [x] Journal the pending commit before transmission and retry the identical payload after an ambiguous response. On restart reconcile with the Controller before deleting files or accepting another assignment. If the lease expires first, discard the stale commit and retain the last acknowledged generation.
- [x] Revalidate checkpoint bytes and local readiness immediately before resume. Report unavailable data without silently restarting at record one. Keep the existing `sum` and GPU paths covered by regression tests.

**Exit check.** Interrupt a real Windows process tree. Verify admission blocks within two seconds of activity, record save and exit times separately, and show that a hung writer cannot extend the lease or prevent local stop.

## 6.5 Expose progress and controls

- [x] Add proposed CLI operations `fabric run batch 10000`, `fabric pause <id> --checkpoint`, and `fabric resume <id>`. Apply scoped authorization and caller ownership. Make repeated control requests safe across lost responses and later attempts.
- [x] Deliver a manual pause request through the Worker control protocol with a defined polling bound. Show pending status until the Worker commits. Keep offline owner protection independent of this path.
- [x] Extend `fabric job <id>` to show committed progress, checkpoint identity, pause reason, resume eligibility, current attempt, and final output summary. Hide private filesystem paths and credentials.

**Exit check.** Pause from the CLI, restart the Controller and Worker, verify the same paused job, resume it twice with the same request identity, and observe one new assignment. Verify a foreign caller cannot inspect or resume it.

## 6.6 Verify the complete workflow

| Test | Passing evidence |
| --- | --- |
| `BatchResume10000` | One job, new attempt and fence, 10,000 unique IDs, zero missing or unexpected records, correct values and matching reference digest |
| `RepeatedOwnerPause` | Several pauses with forward progress, full idle interval before each automatic resume, preserved failure budget |
| `CheckpointWriteInterrupted` | Kill during segment and manifest writes. Only a previously committed generation is eligible for restore |
| `CheckpointCommitReplyLost` | Restart after database commit and before acknowledgment. Replay changes neither the pointer nor the execution charge |
| `CheckpointLeaseExpired` | Partition during save. Verify timely process exit, stale commit rejection and the configured loss outcome |
| `CheckpointUnavailable` | Missing, corrupt, incompatible, or wrong-device state cannot launch a replacement process or advance progress |
| `CheckpointUpgrade` | Existing schema-2 CPU and GPU history, submission replay, and legacy Worker eligibility remain correct |

- [x] Run formatting, build, vet, Go tests, the contract validator, and the disposable PostgreSQL and Windows runtime suites. Record commands, revisions, test counts, skipped cases, and actual timings.
- [x] Repeat the full CPU batch with the Oracle Controller after testing migration and rollback on an isolated database. Capture job and attempt IDs, saved progress, process exits, and an independent record-by-record comparison on the Worker.
- [x] Document the platform matrix in the verification record. Distinguish injected activity from physical input and local faults from remote partitions. Track actual NVIDIA checkpoint and VRAM release separately from CPU acceptance.

**Completion.** The real CLI, Controller, PostgreSQL, and Windows Worker demonstrate interruption and recovery locally and remotely. The 10,000-record comparison passes, the owner retains control during faults, and the verification record names outstanding hardware trials.

## Verification record — 2026-12-28

### 6.1–6.2: protocol, contract validator, and 4,500-record milestone

- Authored [ADR-004](../adr/0004-cooperative-checkpoint-and-resume.md), extended [controller-v1.md](../contracts/controller-v1.md#9-step-6-additive-cooperative-checkpoint-and-resume-contract), bumped [openapi.yaml](../../api/v1/openapi.yaml) to `1.2.0`, added `BeginCheckpoint` and `CommitCheckpoint` to [worker.proto](../../proto/fabric/worker/v1/worker.proto), and regenerated Go bindings with `libprotoc 31.1` (`grpcio-tools 1.78.0`, `protoc-gen-go`, `protoc-gen-go-grpc`).
- `python tests/contracts/validate_step1.py`: PASS — OpenAPI 3.1 valid with 38 HTTP examples valid; enrollment CSR/cert valid; protobuf compiled with 25 textproto examples parsed across all 8 RPCs; shared states/outcomes/specs/GPU/batch checkpoint examples agree; 104 local Markdown links valid.
- Standalone milestone (`cmd/batch` + `internal/checkpoint`):
  - `TestMilestone4500AndFullComparison` (4.00 s) and `TestCorruptedMalformedTraversalAndRetention` (0.43 s) in `internal/checkpoint`: PASS.
  - `TestBatchProgramMilestone4500ProcessResume` (8.02 s) in `cmd/batch`: spawned a real Windows `batch.exe` process with a deterministic record barrier at 4,500, signaled `checkpoint.request`, confirmed exit code `75` (`CHECKPOINTED`, gen 1, 4,500 records), started a fresh `batch.exe` process from `gen-1.json`, verified segment 2 started at `4501..10000`, and verified all 10,000 records matched the uninterrupted reference digest `212d800df4aa99af9f2399a6817d080fd2fec920f8d6d83e804626926a9aba60`.

### 6.3–6.5: PostgreSQL, Worker watchdog, and local Windows runtime suite

- Base revision `dd09be263b3a25a00337d646fbc4fcfbbbf241ce` plus Step 6 changes, Go `go1.27.5 windows/amd64`. Formatting (`gofmt -l .`), `go build ./...`, `go vet ./...`, and `git diff --check` clean.
- Disposable PostgreSQL 17.5 instance on `127.0.0.1:55492` (`FABRIC_TEST_DATABASE_URL`), with actual Step 4 (`%LOCALAPPDATA%\ComputeFabric\step4`) and Step 5 (`%LOCALAPPDATA%\ComputeFabric\step5`) legacy releases enabled:
  - `internal/store` (1.53 s): `TestResultAtExactExpiry` and `TestCheckpointCommitAtExactExpiry` PASS (exact expiry fails `CommitCheckpoint` with `FAILED_PRECONDITION`, never promotes orphan files).
  - `tests/integration` (35.68 s): 34 PASS (including `TestCheckpointLifecycleRestartReplayAndRace`, `TestCheckpointManualControlsScopesAndConcurrentResume`, `TestCheckpointUnavailableAndZeroProgressBounds`, `TestCheckpointUpgradeFromSchema2`, `TestGPUStorageUpgradePreservesCPUHistory`, `TestStartupAndIncompatibleSchema`, and all prior Step 2/5 tests).
  - `internal/worker` (62.60 s): 10 PASS (including `TestBatchOwnerActivityOfflineSaveAndCommitReplay`: simulated owner input to local block `62 ms`, save+exit+verify+journal `156 ms`, identical replay on reconnect; `TestBatchHungWriterCannotExtendLeaseOrPreventStop`: hung writer forcibly terminated in `860 ms` against `750 ms` grace with `0` lease renewals after input; `TestBatchUnavailableCheckpointDeclinesWithoutLaunch`: pre-accept `CHECKPOINT_UNAVAILABLE` decline with zero launches; plus all Step 3/5 regression tests).
  - `tests/faults` (17.19 s): PASS.
  - `tests/e2e` (481.57 s): 12 PASS, 4 expected opt-in Oracle SKIPs (`TestOracleStep4`, `TestOracleStep5CPURegression`, `TestOracleStep5IdleCPU`, `TestOracleStep6BatchResume10000`). All 7 Step 6 scenarios verified against real PostgreSQL 17 and Windows binaries:
    - `TestBatchResume10000` (30.04 s): CLI `run batch 10000` -> `pause --checkpoint` at record 4,500 -> Controller + Worker restart -> foreign caller `404` on inspect and resume -> duplicate `resume --key` (`replayed=false` then `replayed=true`) -> single new attempt `A2` (fence 2) -> 10,000 unique records verified on disk (`212d800d...`).
    - `TestRepeatedOwnerPause` (38.01 s): two simulated owner pauses at 3,000 and 7,000 records, `2.922 s` cooldown before automatic resume, `A1 -> A2 -> A3` (fences 1–3), final `execution_attempts_used = 1`, verified 10,000-record digest.
    - `TestCheckpointWriteInterrupted` (29.26 s): killed attempt `A2` with partial gen-2 segment and truncated manifest; `A3` restored intact gen-1 and completed all 10,000 records.
    - `TestCheckpointCommitReplyLost` (34.76 s): dropped `CommitCheckpoint` reply after PostgreSQL commit, restarted Worker, startup journal replayed identical commit preserving `C1` and `used = 0`, resumed and completed all 10,000 records.
    - `TestCheckpointLeaseExpired` (33.08 s): partitioned Worker during save past lease expiry; local process exited cleanly, Controller reconciled `LOST`, stale commit rejected (`FAILED_PRECONDITION`) and uncommitted files discarded.
    - `TestCheckpointUnavailable` (25.46 s): corrupted committed segment on disk blocked launch (`process launched` count remained 1), job stayed `PAUSED` with `Resume eligible: false (segment seg-A1-g1-1-4500.dat corrupt: record 1 mismatch)`.
    - `TestCheckpointUpgrade` (20.90 s): actual Step 5 legacy `fabric.exe` and `worker.exe` replayed `J1` (`sum`), completed `J3` (`sum`), and never claimed `J2` (`batch`).
  - Full suite log saved outside Git at `%LOCALAPPDATA%\ComputeFabric\step6-go-test.log`.

### 6.6: Oracle Controller migration, rollback check, and remote CPU batch

- Release built with `-trimpath -buildvcs=true` (Linux `arm64` `CGO_ENABLED=0`; Windows `amd64`) into `%LOCALAPPDATA%\ComputeFabric\step6` with manifest recorded outside Git:
  - `controller`: `5b7666c21a7b8e35facee4f1faefd091230af6e84036c9d128928a914026cbcd` (verified on Oracle via `sha256sum`)
  - `worker.exe`: `c51a977829d7e77279aa953f68de0133d0edda2a820c1f8cc2a18f0ff85081e9`
  - `fabric.exe`: `1463e1be199e461d507f336dbce9e033c49dbad40126d952dbe18319a7868953`
  - `batch.exe`: `f662ad5d81b313998b22463425bc1398c7c14ceeca8ed90be04b56a4825f11d2`
  - `sum.exe`: `4c3d62e92069727c8fdc9f790ecc18161455a0b3174902f8e781366414807295`
  - `gpu_demo.exe`: `ec1b4b15b0dcaac92f2d8907ee45374729c3712eafe77d297a4c00a5f60aec7c`
- Oracle pre-upgrade & rollback verification on `ubuntu@<oracle-host>` (`~/compute-fabric-step4`):
  - Verified `0` live attempts, snapshotted all 9 existing jobs, dumped `backups/pre-step6.dump`, backed up `backups/controller.pre-step6`, built `compute-fabric-step4-controller:step6` (manifest `sha256:eaab255b27bb31ce0f3574cc28aee7441878610d396368de7b803353368437b2`).
  - Isolated migration check (`fabric_step6_precheck`): restored dump, ran `:step6` migration -> `PRECHECK_SCHEMA=3`, `PRECHECK_DIFF=IDENTICAL`, dropped temp DB.
  - Isolated rollback check (`fabric_step6_rollback`): restored dump, ran `:step5` image -> `ROLLBACK_SCHEMA=2`, `ROLLBACK_DIFF=IDENTICAL`, dropped temp DB.
  - Provisioned scoped `step6-batch` caller (`jobs:submit`, `jobs:read`, `jobs:control`, `devices:read`), switched only `controller` to `:step6` (also tagged `:local`) -> `LIVE_SCHEMA=3`, `LIVE_DIFF=IDENTICAL`.
- Live remote trials (`go test ./tests/e2e -run '^(TestOracleStep6BatchResume10000|TestOracleStep5CPURegression)$' -count=1 -v`, log at `%LOCALAPPDATA%\ComputeFabric\step6\oracle-test.log`):
  - `TestOracleStep5CPURegression` (14.93 s): PASS — `J10`/`A10`/`W11` `SUCCEEDED`, exit 0, stdout `5050`, completion `3.019 s`; Controller restart and submission replay preserved result.
  - `TestOracleStep6BatchResume10000` (24.36 s): PASS — `J11` on `W12`: `A11` paused via `fabric pause J11 --checkpoint --key oracle-pause-1`, committed `C1` at `4500/10000` records; stopped Worker and restarted Oracle Controller; restarted Worker; `fabric resume J11 --key oracle-resume-1` twice (`replayed=false` then `replayed=true`); single resumed attempt `A12` completed all 10,000 records in `15.178 s` with independent record-by-record Worker digest `212d800df4aa99af9f2399a6817d080fd2fec920f8d6d83e804626926a9aba60`.
- Post-test check: `LIVE_ATTEMPTS=0`, `W11`/`W12` revoked by test cleanup, `compute-fabric-step4-controller-1` and `compute-fabric-step4-database-1` healthy, unrelated `project-infinity` (`7d33caa9d5f3`) untouched (`status=healthy`, `restarts=0`).

### Platform matrix and remaining hardware trials

| Target / trial | Verified evidence | Outstanding trials |
| --- | --- | --- |
| Windows 11 `amd64`, AMD Radeon (CPU batch) | Real Windows Job Object supervision, deterministic 4,500-record barrier and full 10,000-record verification, simulated owner-activity interruption (`62 ms` local block, `156 ms` save+exit+verify+journal), hung-writer termination (`860 ms` against `750 ms` grace, `0` renewals), local partition/crash/reply-loss/corruption faults, Step 4/5 legacy binary compatibility | Deliberate physical keyboard/mouse input during a running checkpointable job and physical network partition; physical sleep/resume |
| Oracle Linux `arm64` Controller + PostgreSQL 17 | Backup, isolated schema 2->3 migration, isolated schema 2 rollback check, live upgrade preserving all 9 prior jobs, remote CPU `sum` regression (`J10`), remote 10,000-record cooperative checkpoint/restart/resume (`J11`, `A11 -> A12`, `C1` at 4,500, verified digest) | Separate third physical CLI device; remote WAN partition during active checkpoint commit |
| Windows `amd64`, NVIDIA GPU | Not part of Step 6 CPU acceptance; Step 5 software placement/checksum tests still pass | Actual NVIDIA CUDA checkpointing, VRAM release measurement, and physical GPU resume on an RTX host |
