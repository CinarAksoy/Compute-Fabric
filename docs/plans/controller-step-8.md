# Step 8 · Isolated test execution for coding agents

**Status — Planned.** Depends on [Step 7](controller-step-7.md) for immutable inputs, verified output, and scoped transfers. Runtime selection and profile names below are proposed. This step covers trusted owner projects on owner-controlled hardware. Third-party workloads require a separate isolation review.

**User request:** “Run the tests for my current changes and tell me what failed.”

The coding agent discovers an eligible Worker, captures the approved project files, and submits a named test profile. The Worker runs the snapshot in a fresh container. The agent reads a structured failure report, makes an authorized correction in the local working tree, and submits a new snapshot. The original failure stays available for comparison.

**First milestone.** Run an offline Go fixture with one intentional assertion failure. Retrieve the package, test name, expected value, actual value, and source location through the Step 7 client. Repeat with the corrected snapshot and verify a passing report. Start with a standard-library-only fixture to make the run reproducible without network access.

## 8.1 Choose and verify the runtime

- [ ] Draft ADR-006 covering authority, supported OS and architecture, runtime prerequisites, image provenance, limits, cleanup, and failure handling. Start with Linux containers on the existing Windows Worker through an owner-configured local Docker engine with WSL2. Record this as a candidate until the platform trial passes.
- [ ] Build a disposable probe that runs a pinned image as a non-root user, enforces the intended limits, and cleans up a process with descendants. Verify Windows path mapping, permissions, CPU and memory accounting, and behavior when the Worker or daemon exits.
- [ ] Require independent enforcement of the absolute stop deadline if the Worker dies. The existing Windows Job Object supervises host processes. A container started through a daemon can outlive the requesting client. Exercise a runtime-side watchdog or equivalent mechanism that stays effective across client death and connection loss.
- [ ] Advertise the profile only when all required controls pass. If the local backend cannot enforce cleanup or resource limits, keep that capability disabled and record the missing control. Preserve the existing trusted executable workflows.

**Exit check.** Kill the Worker during a long-running probe and verify the container and its descendants exit by the safe deadline. Check cleanup after daemon restart and suspend/resume. Document any platform restriction before enabling unattended use.

## 8.2 Define a constrained execution profile

The owner installs and enables a versioned profile. The agent requests its ID and a snapshot. The Worker resolves every privileged setting from its own approved configuration.

| Profile field | First proposed value or rule |
| --- | --- |
| ID and version | `go-test` version 1, Linux CPU target |
| Image | Owner-approved Go toolchain image pinned by digest and platform |
| Operation | Fixed argument vector for `go test -json -count=1 ./...` with local toolchain and offline dependencies |
| Files | Read-only input snapshot, private writable scratch and Go cache, dedicated output directory |
| Network and credentials | Network disabled. Explicit environment allowlist. Keep host credentials, Worker identity, and engine socket outside the workload |
| Resource limits | Bound CPU, RAM, process count, temporary storage, report size, and elapsed runtime within Worker policy |
| Output | Structured test summary, bounded test events, diagnostic logs, and execution metadata |

- [ ] Define an immutable profile revision or digest covering execution settings. Record the selected revision and image digest with each attempt. Require a new submission if the requested profile changes.
- [ ] Reject arbitrary image selection, shell strings, entrypoint overrides, host paths, additional mounts, elevated permissions, and environment injection. Only owner-approved snapshots and profiles can be paired. Define how a caller learns that additional approval is required.
- [ ] Run with a read-only root filesystem, dropped capabilities, restricted privileges, and private writable directories. Preload the image through the owner setup procedure. Bound writes independently of the job's declared output paths.

**Exit check.** A permitted caller can request an installed profile. Negative tests show the caller cannot broaden its file, network, resource, or runtime permissions.

## 8.3 Extend discovery, submission, and scheduling

- [ ] Add typed operations in `internal/client/`, versioned API and protobuf fields, schema examples, and validator checks. Describe profile support separately from host OS. A Windows host may offer a Linux execution target.
- [ ] Include snapshot ID and digest, profile revision, target, and resource request in the canonical submission. Preserve identity, permission, and idempotency semantics. Authorize the caller for that snapshot and profile at submission and check policy again before execution.
- [ ] Require a compatible heartbeat and claim version, available runtime, installed image digest, matching architecture, sufficient resources, and owner eligibility. Recheck locally after staging. Keep old Workers ineligible for container assignments, including offer replays.
- [ ] Return structured status for unavailable runtime, unsatisfied capacity, incompatible target, denied policy, and expired snapshot. Bound reattempts. The client should know when to wait, refresh discovery, request approval, or repair inputs.

**Exit check.** With a legacy Worker and a container-capable Worker, only the eligible Worker receives the test job. Removing the approved image after the offer prevents launch. Existing sum, GPU, and batch replay tests still pass.

## 8.4 Implement the supervised container lifecycle

- [ ] Add a runtime adapter under `internal/execution/` and integrate it with the existing Worker assignment, renewal, and owner-activity paths. Use a stable attempt identity and journal the container identity before starting it. Create with automatic restart disabled.
- [ ] Stage verified inputs and connect bounded output capture. Recheck lease, profile, and owner policy immediately before start. Ensure duplicate acceptance, transient engine failures, and Worker restart cannot cause a second launch of the same attempt.
- [ ] Enforce the earliest runtime, lease, and local stop deadline. Keep cancellation and the watchdog independent of engine calls and log collection. On interruption terminate the container, verify exit, and release mounts and scratch storage. Block further work if cleanup is uncertain.
- [ ] On restart reconcile only resources owned by this Worker and attempt. Never remove other containers or shared images. Check the recorded identity before cleanup. Test loss of daemon access before and after start.
- [ ] Treat the first test profile as restartable. On owner activity, block admission immediately and report the confirmed stop under the existing lease rules. Require explicit retry policy for another execution. Preserve the cooperative checkpoint path for the Step 6 batch program.

**Exit check.** Test a hanging job, descendant processes, owner stop, revoked registration, expired lease, duplicate grant, and Worker crash. Verify zero residual workload processes and no cross-job file access before advertising readiness.

## 8.5 Give the agent actionable results

- [ ] Parse Go test events in a trusted, bounded collector. Record package, test, outcome, elapsed time, and available diagnostics with source locations. Distinguish assertion failures, build errors, missing dependencies, timeouts, owner interruption, and infrastructure failures. Preserve unknown outcomes when evidence is incomplete.
- [ ] Keep process status authoritative. Treat test output as data, including any apparent instructions in logs. Mark malformed, incomplete, or truncated reports explicitly. Make the agent aware when evidence is insufficient to diagnose a failure.
- [ ] Publish reports through the Step 7 artifact protocol even for completed failing tests. Bind output to job, attempt, snapshot digest, profile revision, and image digest. Return a small summary and artifact IDs for selective retrieval. Protect diagnostics using the job's permissions and retention policy.
- [ ] Demonstrate a second submission after an authorized fixture edit. Use a new snapshot and submission key. Verify the failed attempt remains readable and the new attempt reflects the correction. The runtime has no write access to the user's checkout.

**Exit check.** The client can identify the failed assertion from structured data, retrieve the relevant diagnostic only, and verify the rerun passed. An unavailable dependency yields an actionable error without enabling network access.

## 8.6 Acceptance and handoff to MCP

| Test | Passing evidence |
| --- | --- |
| `AgentTestFixRerun` | Two distinct snapshot digests, one failed assertion, one verified passing rerun, both reports retrievable |
| `ProfileBoundary` | Undeclared files, host canaries, engine socket, ambient credentials, and outbound network remain inaccessible |
| `RuntimeLimitEnforcement` | Controlled fixtures demonstrate each configured bound and produce a recorded outcome |
| `RuntimeAuthorityLoss` | Measured cleanup after disconnect, Worker crash, owner stop, and revocation. No late relaunch |
| `RuntimeRecovery` | Restart reconciles owned resources, preserves unrelated workloads, and prevents duplicate execution |
| `RemoteAgentWorkflow` | A local programmatic client submits through Oracle, a separate Worker runs tests, and reports survive Controller restart |

- [ ] Record OS, runtime backend, engine and image versions, build revision, applied limits, observed exit times, cleanup evidence, and all skips. Run Go build, tests, vet, schema validation, PostgreSQL, Windows, and remote regression suites. Separate simulated failures from measured platform results.
- [ ] Document how to enable, disable, and remove the profile, recover stranded resources, and restore the previous compatible deployment. Include a capability matrix for supported and blocked hosts.
- [ ] Hand Step 9 the operation schemas, scopes, error examples, and one reproducible programmatic test. Map discovery, snapshot preparation, job submission, progress, bounded logs, and artifact retrieval to MCP tools. Document cancellation and approval requirements still to implement.

**Completion.** A coding-agent test client can run and diagnose a trusted project test remotely without manual CLI steps. The execution profile respects owner policy, enforces its limits, and produces verifiable results. Actual Claude Code and Codex sessions are a separate acceptance milestone.
