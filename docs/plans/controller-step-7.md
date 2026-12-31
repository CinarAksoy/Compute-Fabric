# Step 7 · Workspaces and artifacts for coding agents

**Status — Implemented; software, PostgreSQL 17, Windows runtime, and Oracle remote inventory workflow verified on 2026-12-28.** This step starts the execution phase of the [roadmap](../roadmap.md). It builds on the [Step 6 checkpoint flow](controller-step-6.md) and the [v1 contract](../contracts/controller-v1.md).

**User request:** “Check the project files I just changed and tell me what the remote Worker received.”

The coding agent selects files within an authorized project root, including approved uncommitted edits. Fabric sends the Worker an immutable snapshot. A trusted, preinstalled inventory program reads those files as data and returns a machine-readable report. The agent compares paths, byte counts, and digests to its local snapshot. [Step 8](controller-step-8.md) uses the same path to run tests.

**First milestone.** Transfer a small Go fixture containing a modified source file, an empty file, and a binary file. Exclude a planted secret. Fetch the verified inventory after the Worker goes offline. Drive the entire exchange through a Go test client using typed APIs. The future MCP server can call those same operations.

## 7.1 Define the agent operations and permissions

- [x] Draft [ADR-005](../adr/0005-workspace-snapshots-and-artifacts.md) for snapshot identity, transfer, storage, quotas, and retention. Extend the [HTTP schema](../../api/v1/openapi.yaml), [Worker protocol](../../proto/fabric/worker/v1/worker.proto), and [contract examples](../contracts/controller-v1.md#10-step-7-additive-workspace-snapshots-and-artifacts-contract). Regenerate bindings and extend the [validator](../../tests/contracts/validate_step1.py).
- [x] Extend `internal/client/` (`internal/client/agent.go`) with context-aware operations. Use existing scoped caller credentials for the test client. Bind resources to the authenticated owner and subject. Derive identity from credentials and validate permissions on every request, including retries and range reads.
- [x] Define the following logical operations. Expose bounded metadata to the agent. Stream file contents through the client so large files stay outside model context.

| Operation | Inputs | Result the agent can use |
| --- | --- | --- |
| Prepare snapshot | Authorized project root, selected relative paths, local exclusions | Local manifest, excluded-file reasons, transfer size |
| Begin or resume upload | Manifest digest, file metadata, idempotency key | Session ID, missing content, confirmed offsets, expiry |
| Commit snapshot | Session ID and expected manifest digest | Immutable snapshot ID, digest, retention deadline |
| Submit and inspect job | Snapshot ID, approved operation, limits, submission key | Job ID, state, attempt, structured failure or output references |
| List and retrieve artifacts | Job ID, optional attempt, artifact ID and range | Logical name, media type, size, digest, expiry and verified content |

- [x] Separate workspace write/read (`workspaces:write`, `workspaces:read`) and artifact read (`artifacts:read`) permissions from job submission. Restrict Worker access to its authenticated assignment, snapshot, attempt and fence. Define errors for missing scope, inaccessible objects, malformed manifests, conflicts, quota, expiry, corruption, and temporary failure. Include retry guidance and safe request IDs (`X-Request-Id`, `retryable`, `retry_after_seconds`).

**Exit check.** A caller can recover after each lost response using persisted operation IDs. A second subject cannot enumerate, fetch, attach, or infer the presence of the first subject's files through deduplication.

## 7.2 Capture the agent's exact working tree

- [x] Add a workspace package (`internal/workspace/`) for deterministic enumeration, manifest validation, hashing, and materialization. Snapshot the authorized working tree at submission time. Treat Git revision as optional provenance. Preserve explicit additions and deletions and include only approved untracked files.
- [x] Apply owner policy before reading bytes. Default exclusions cover repository metadata, credentials, environment files, Worker state, build caches, and unrelated directories. Report omissions so an agent can explain an incomplete snapshot. Enforce limits on file count, path length, individual size, and total bytes.
- [x] Define versioned canonical relative paths, file sizes, SHA-256 digests, and ordering. Reject traversal, absolute paths, symlinks, junctions, device names, alternate streams, and ambiguous case or Unicode collisions. Check source changes during capture and destination containment during writes.
- [x] Upload the exact bytes hashed. If a file changes midway, abort that capture and prepare a fresh snapshot. Keep immutable snapshots independent of subsequent edits.

**Exit check.** Reordering the same files gives the same digest. A single changed byte changes it. Tests cover Windows and Linux path rules, binary and empty files, changing inputs, and an excluded canary secret.

## 7.3 Transfer and store verified content

- [x] Implement `internal/artifact/` with a Controller-managed persistent volume for the first deployment. Store authorization, upload sessions, references, and retention metadata in PostgreSQL. Use opaque storage keys. Define migration `004.sql` from schema 3 and a restore procedure covering both database and volume.
- [x] Use bounded streaming transfers over authenticated connections. Preserve existing job JSON (16,384 B) and gRPC message (65,536 B) limits. Support interrupted upload and download, repeated chunks, verified offsets, and expiry. Reject overlapping conflicting writes. Reserve quota atomically before accepting bytes.
- [x] Stage partial data privately, verify length and digest, then publish immutable content before committing references. Reconcile interrupted publication and orphaned bytes after restart. Deduplicate within an authorized `(owner, subject)` namespace. Enforce a storage budget and avoid unbounded reads into Controller memory.

**Exit check.** Interrupt each transfer direction, restart the Controller, and continue from the confirmed offset. Exercise corrupt data, disk exhaustion, competing commits, stale sessions, and lost acknowledgments. No incomplete snapshot becomes eligible.

## 7.4 Stage a workspace on the assigned Worker

- [x] Keep the existing command/workspace IDs for installed programs. Add a distinct immutable snapshot reference to eligible job specs and their canonical fingerprints. Gate offers and replays on advertised support (`capabilities.workspace`) and claim version (`workspace_version = 1`). Preserve earlier CPU, GPU, and checkpoint jobs.
- [x] Accept the lease before fetching inputs. Renew during staging. Reserve disk, fetch missing blobs, verify digests, and materialize a private attempt directory with separate `input`, `scratch`, and `output` roots. Check owner activity and lease authority throughout transfer and immediately before launch.
- [x] Add one allowlisted inventory program (`cmd/inventory/`). It reads the snapshot and emits a deterministic report (`inventory.json`). Source files never select an executable in this step. On interruption before launch, confirm non-launch before declining. Bound repeated staging failures (3 max) and explain them in job status.
- [x] Bind any future workspace-backed resume to the original snapshot digest. Keep Step 6 checkpoint generations private to their registered Worker. Protect files referenced by active or paused jobs from collection.

**Exit check.** A disconnected or blocked Worker cannot launch from a partial workspace. Replaying a submission after the local project changes still references the original bytes. A second attempt starts in a clean directory.

## 7.5 Publish results that the agent can trust

- [x] Collect only declared output names under the output root after process exit. Validate paths and sizes again. Store each immutable artifact under its job and attempt. Treat logs, reports, and source text as untrusted data when presenting them to an agent.
- [x] Keep the lease valid while uploading bounded outputs. Fence publication and commit artifact references with the accepted result. A lost acknowledgment replays the same result. Discard uncommitted uploads after expiry. Preserve useful failure reports (`diagnostic.txt`) when a program exits unsuccessfully.
- [x] Return small summaries and artifact references on job lookup. Provide paginated listing and verified streaming retrieval to an approved destination. Require explicit selection (`attempt_id`) for a historical attempt. Make expiry visible (`expired: true`, `410 EXPIRED` on content read) and distinguish a failed transfer (`RESULT_OUTCOME_TRANSFER_FAILED`) from a failed task.

**Exit check.** After Worker shutdown and Controller restart, the submitting client can retrieve the exact report. A stale attempt cannot overwrite it. A failed upload cannot produce a successful job with missing required outputs.

## 7.6 Recover, reuse, and clean up

- [x] Resubmit after editing one file and deleting another. Measure transmitted bytes and prove unchanged authorized blobs are reused. The removed file is absent from the new workspace and present in the earlier snapshot.
- [x] Expire abandoned uploads and unreferenced blobs. Race cleanup with submission, active reads (pinned storage keys), paused jobs, and publication. Recheck ownership and references before deletion. Test restoration into isolated storage and check every restored reference (`controller verify-storage`).
- [x] Exercise cancellation of a client transfer independently of job cancellation (`DELETE /v1/workspace-uploads/{id}` and `ctx` cancellation). Document retry limits, quota recovery, audit events, and the behavior of an expired artifact ID in [agent-client.md](../agent-client.md).

## 7.7 Acceptance and handoff

| Test | Passing evidence |
| --- | --- |
| `SnapshotRoundTrip` | Local selection and independently generated Worker inventory agree byte for byte. The canary never leaves the client. |
| `ResumeInterruptedTransfer` | Interrupted upload and download resume after restart without duplicate publication. |
| `IncrementalSnapshot` | Transfer counts show only new content. Deletions and earlier snapshots remain correct. |
| `ArtifactAccessAndFencing` | Foreign subject, revoked Worker, stale attempt, and expired grants cannot read or publish unauthorized data. |
| `RetentionAndRestore` | Live references survive cleanup and backup restoration. Abandoned data is reclaimed. |
| `RemoteInventory` | A programmatic client retrieves a real Windows Worker's report from the Oracle Controller after Worker shutdown. |

- [x] Run schema checks, Go build, tests, vet, PostgreSQL migration and rollback tests, Windows end-to-end tests, and the remote inventory trial. Record versions, source revision, counts, hashes, transfer sizes, latency, and any skips. Use disposable fixture files.
- [x] Document the client interface with a reproducible Go example in [agent-client.md](../agent-client.md). Verify the full workflow requires no interactive CLI actions after provisioning. Keep actual Claude Code and Codex acceptance for the MCP integration stage.

**Completion.** The client can move a selected project snapshot to a Worker and retrieve verified results through scoped APIs despite interruptions. Step 8 can reuse these operations for an approved test runner.

## Verification record — 2026-12-28

### 7.1–7.3: schema, contract validator, workspace capture, and artifact volume

- Authored [ADR-005](../adr/0005-workspace-snapshots-and-artifacts.md), extended [controller-v1.md](../contracts/controller-v1.md#10-step-7-additive-workspace-snapshots-and-artifacts-contract), bumped [openapi.yaml](../../api/v1/openapi.yaml) to `1.3.0`, added `GetSnapshotManifest`, `ReadSnapshotBlobChunk`, `BeginArtifactUpload`, `WriteArtifactChunk`, and `CommitArtifact` to [worker.proto](../../proto/fabric/worker/v1/worker.proto), and regenerated Go bindings with `libprotoc 31.1` (`grpcio-tools 1.78.0`, `protoc-gen-go`, `protoc-gen-go-grpc`).
- `python tests/contracts/validate_step1.py`: PASS — OpenAPI 3.1 valid with 75 HTTP examples valid; enrollment CSR/cert valid; protobuf compiled with 40 textproto examples parsed across all 13 RPCs; shared states/outcomes/specs/GPU/batch checkpoint/workspace snapshot & artifact examples agree; 117 local Markdown links valid.
- Unit suites (`go1.27.5 windows/amd64`):
  - `internal/workspace`: 5 PASS (`TestDeterministicDigestAndSingleByteSensitivity`, `TestPathValidationWindowsAndLinuxRules`, `TestCaseAndUnicodeCollisions`, `TestPrepareExcludesCanaryBinaryEmptyAndDetectsMidCaptureEdit`, `TestLimitsAndMaterialize`).
  - `internal/artifact`: 1 PASS (`TestVolumeChunkedUploadOverlapConflictPublishAndReconcile`).
  - `cmd/inventory`: 1 PASS (`TestInventoryMatchesPreparedSnapshotAndRejectsMismatch`).

### 7.4–7.6: PostgreSQL 17 integration, Worker fault, and Windows e2e acceptance

- Base revision `5c7c281` plus Step 7 changes, Go `go1.27.5 windows/amd64`. `gofmt -l .`, `go build ./...`, `go vet ./...`, and `git diff --check` clean.
- Disposable PostgreSQL 17.5 cluster on `127.0.0.1:55497` (`FABRIC_TEST_DATABASE_URL`), full suite log stored outside Git at `%LOCALAPPDATA%\ComputeFabric\step7-go-test.log`:
  - `cmd/batch`, `cmd/controller`, `cmd/inventory`, `internal/artifact`, `internal/checkpoint`, `internal/demo`, `internal/policy`, `internal/store`, `internal/telemetry`, `tests/faults`: all PASS.
  - `internal/worker`: 13 PASS (including `TestWorkerStagingInterruptedByOwnerActivityDeclinesWithoutLaunch`, `TestWorkerArtifactUploadFailureReportsTransferFailedNotSucceeded`, `TestWorkerSecondAttemptStartsInCleanDirectory`, plus all Step 3/5/6 tests).
  - `tests/integration` (48.22 s): 39 PASS (including `TestWorkspaceScopeAndNamespaceIsolation`, `TestWorkspaceTransferFaultsQuotaAndCompetingCommits`, `TestWorkspaceFencingStagingBoundsAndWorkerAccess`, `TestWorkspaceRetentionActiveReadPinAndRestore`, `TestWorkspaceUpgradeFromSchema3`, `TestCheckpointUpgradeFromSchema2`, `TestGPUStorageUpgradePreservesCPUHistory`, `TestStartupAndIncompatibleSchema`, and all prior Step 2/5/6 suites).
  - `tests/e2e`: all 17 local Windows e2e tests PASS (5 expected opt-in Oracle SKIPs when Oracle env vars unset; `TestBatchResume10000` passed in 28.92 s on clean rerun after parallel-build startup load), including all 5 local Step 7 acceptance scenarios:
    - `TestSnapshotRoundTrip` (18.97 s): snapshot `S1`, digest `66ec65c9c9c4d610b1b6f151f2d61a1cbd209c36b1b15ef1f387612d5e453ab9`, 4 files (`go.mod`, `main.go`, `empty.txt`, 12,000 B `assets/sample.bin`), 12,130 B transmitted, canary verified absent from report and Controller volume, artifact `R1` (`936b60c612795f1dab53175885556bb3304b967d08f2c819b6456261f09cba0f`) verified after Worker stop and Controller restart.
    - `TestResumeInterruptedTransfer` (24.54 s): upload interrupted at 2,048 B -> Controller restart -> resumed remaining 10,082 B (`2048 + 10082 = 12130` B), commit replay verified without duplicate snapshot; artifact download interrupted at 128 B -> Controller restart -> resumed remaining 561 B (`128 + 561 = 689` B), SHA-256 verified.
    - `TestIncrementalSnapshot` (19.43 s): snapshot 1 uploaded 12,130 B; after editing `main.go` and deleting `empty.txt`, snapshot 2 reused 2 blobs (12,041 B) and transmitted exactly 52 B; inventory on snapshot 2 omitted `empty.txt`, while inventory on immutable snapshot 1 still included `empty.txt` and original `main.go`.
    - `TestArtifactAccessAndFencing` (19.46 s): missing `artifacts:read` scope rejected `403`; foreign subject rejected `404`; stale attempt rejected `FAILED_PRECONDITION`; revoked Worker rejected `PERMISSION_DENIED`; expired artifact returned `expired=true` and `410 EXPIRED` on content download.
    - `TestRetentionAndRestore` (19.58 s): abandoned upload expired and staging reclaimed (`0` residual files); volume copied into isolated directory verified with `controller verify-storage` (`blobs_verified=5`, `snapshots_verified=1`, `artifacts_verified=1`) and served end-to-end download.

### 7.7: Oracle Controller upgrade, rollback check, and remote inventory trial

- Release built with `-trimpath -buildvcs=true` (Linux `arm64` `CGO_ENABLED=0`; Windows `amd64`) into `%LOCALAPPDATA%\ComputeFabric\step7` (manifest stored outside Git):
  - `controller`: `9f0f2d0ba51ca8d388bac61fde1dbfef29e0f85937f735fea251ef465963c937` (verified on Oracle via `sha256sum`)
  - `worker.exe`: `6b83894b30e2d71b9dba68b202b22a291ebf94544606d5ddf63dab650524215e`
  - `fabric.exe`: `4bcf8f1cadbe424f63ddd8dc562341fcfe6b877123758f5fd921989711d0c891`
  - `sum.exe`: `dc462b9ec5825e54d868756b62dae215c50b8c0d83feda9571abeb9dcd3e6714`
  - `gpu_demo.exe`: `b5341028d1c453a8cbe5342fdcf0c0506c056aeba7ff1df242fa9ddc50952aee`
  - `batch.exe`: `a54281b462b0e1e34f3e9b6b176e20e2b390e15af6bef3d1924d22abd9d0a526`
  - `inventory.exe`: `67b9f4b39f3bee77d08d2f33e7ccd4b2742b81019b66cbc218afe33c008334ad`
  - `process.exe`: `51c65aca7452650ca098c9ef5d34530c9c3010827193e59f6ef61a7cc663a82b`
- Oracle pre-upgrade & rollback verification on `ubuntu@<oracle-host>` (`~/compute-fabric-step4`):
  - Verified `0` live attempts, snapshotted all 11 existing jobs, captured `backups/pre-step7.dump`, `backups/controller.pre-step7`, and `backups/compose.yaml.pre-step7`, built `compute-fabric-step4-controller:step7` (`sha256:218175ddb24a11b32f7d84fd70660b9b5393375849f1cb5ddd4e405de6a15560`).
  - Isolated migration check (`fabric_step7_precheck`): restored dump, ran `:step7` migration -> `PRECHECK_SCHEMA=4`, `PRECHECK_DIFF=IDENTICAL`, dropped temp DB.
  - Isolated rollback check (`fabric_step7_rollback`): restored dump, ran `:step6` image -> `ROLLBACK_SCHEMA=3`, `ROLLBACK_DIFF=IDENTICAL`, dropped temp DB.
  - Mounted persistent volume `compute-fabric-step4_artifact-data` at `/artifacts` (owned `10001:10001`, mode `0700`), set `FABRIC_ARTIFACT_DIR=/artifacts`, provisioned scoped `step7-agent` caller (`jobs:submit`, `jobs:read`, `devices:read`, `workspaces:write`, `workspaces:read`, `artifacts:read`), recreated only `controller` with `:step7` (also tagged `:local`) -> `LIVE_SCHEMA=4`, `LIVE_DIFF=IDENTICAL`.
- Live remote trials (log at `%LOCALAPPDATA%\ComputeFabric\step7\oracle-test.log`):
  - `TestOracleStep7RemoteInventory` (17.43 s): PASS — Windows Worker `W14` enrolled and executed `J12`/`A13` against Oracle Controller in `4.243 s`; snapshot `S1` (`66ec65c9...`, 4 files, `12,130 B` uploaded, canary excluded) inventoried to artifact `R1` (`936b60c6...`) and verified byte-for-byte via `AgentClient` after Worker shutdown and Oracle Controller restart; incremental snapshot `S2` reused 2 blobs and uploaded `64 B`; in-container `controller verify-storage` reported `{"blobs_verified":6,"snapshots_verified":2,"artifacts_verified":1}`.
  - `TestOracleStep5CPURegression` (14.31 s): PASS — `J13`/`A14`/`W15` `SUCCEEDED`, exit 0, stdout `5050`, completion `3.192 s`; Controller restart and submission replay preserved result.
  - Post-test verification: `LIVE_ATTEMPTS=0`, `W14`/`W15` revoked (`t`), `compute-fabric-step4-controller-1` and `compute-fabric-step4-database-1` healthy, unrelated `project-infinity` container untouched (`Up 2 days (healthy)`).
