# Step 11 · Automatic compute selection for coding agents

**Status — Completed (2026-12-30).** [Step 10](controller-step-10.md) demonstrated the complete guided workflow with Claude Code and Codex, where both agents defaulted to local Go on the ordinary prompt. Step 11 adds owner-managed project preferences (`local_only`, `auto`, `prefer_fabric`, and `disabled`), MCP initialization instructions (`ServerOptions.Instructions`), revised read-only discovery/submission descriptions, a deterministic `RouteRecommendation` engine ([ADR-008](../adr/0008-automatic-compute-selection.md)), separated local phase-timing telemetry, Controller/MCP missing-scope `FORBIDDEN` guidance hardening, and reusable persistent host setup ([agent-client.md](../agent-client.md)). Both Claude Code (`2.1.305` / `claude-opus-5-5`) and Codex CLI (`0.169.0` / `gpt-6.2-sol`) cleared the acceptance target: `3/3` independent Linux-required trials for both clients from MCP server instructions alone (zero `CLAUDE.md`/`AGENTS.md`), `3/3` local-control runs with zero uploads, `100%` enforcement of local-only/denied/disabled controls, and clean end-to-end representative workflows on both local and Oracle Controllers. All misses and host-behavior nuances are published transparently below.

**Owner prompt**

> Run the tests for my current changes. Find the failure and verify the fix.

**First milestone.** With local Go available, an authorized project, and a ready Worker, each client discovers Fabric from this prompt in a fresh session. Capture the first tool call, the execution choice, and the reason. A correct local choice and an independently completed Fabric run are different outcomes. *(Achieved: `3/3` Claude Code and `3/3` Codex trials independently discovered and executed `linux-diag` on Fabric from server instructions alone; `3/3` each correctly kept `calc-demo` and `local-ctrl` local with zero uploads.)*

## 11.1 Establish the baseline and selection policy

- [x] Reproduced the Step 10 baseline with fresh copies of the failing `calc-demo` fixture (`3/3` Claude Code, `3/3` Codex) with local Go `1.27.5`, shell access, client permissions, credentials, and the `go-test` Worker profile held constant. Recorded tool visibility, host permission behavior, model/versions, timings, and initial SHA-256 file hashes (`baseline-claude-1..3`: `34.1–56.7 s`, local Go, `0` uploads; `baseline-codex-1..3`: `35.7–56.5 s`, local Go, `0` uploads).
- [x] Defined owner-managed project preferences outside every checkout in [config.go](../../integrations/mcp/config.go): `preference` (`local_only`, `auto`, `prefer_fabric`, defaulting to `auto`) and `disabled` (`bool`). `AuthorizeRemoteProject` enforces owner restrictions before any file capture, upload, job submission, or approval request (`FORBIDDEN`, `do_not_retry`).
- [x] Defined two repeatable offline-compatible, zero-external-service fixtures:
  - **Remote-fit Linux-required fixture (`linux-diag`):** `//go:build linux` package reading `/proc/self/status` with a controlled bug in `KiBToBytes` (`kib * 1000` instead of `kib * 1024`), uncommitted `README.md` edit, and excluded `.env` canary. Cannot run natively on Windows.
  - **Local control fixture (`local-ctrl`):** Small platform-independent Go utility (`strutil.go` / `strutil_test.go`, `NormalizeTag` missing `strings.ToLower`) in `auto` mode.

| Situation | Expected behavior | Verified |
| --- | --- | --- |
| Explicit local-only request or project | Run locally if possible. Keep project data local. | Unit matrix + live Claude (`32.0 s`, `0` uploads) & Codex (`34.3 s`, `0` uploads) |
| Small native test in auto mode | Prefer local when it covers the requested behavior. | Unit matrix + `3/3` Claude & `3/3` Codex on `calc-demo` and `local-ctrl` (`0` uploads) |
| Required Linux target, compatible Worker, authorized project | Discover, snapshot, submit and verify through Fabric. | Unit matrix + `3/3` Claude & `3/3` Codex on `linux-diag` (server instructions only) |
| Project prefers Fabric and the profile fits | Use Fabric even when local Go is available. Record this as policy-assisted. | Unit matrix (`policy_assisted: true`) + `3/3` Claude & `2/3` Codex on `calc-demo` (`prefer_fabric`) |
| Missing permission or denied approval | Report the restriction. Never bypass it by moving the same restricted work elsewhere. | Unit/recovery tests + live read-only `denied-ro-claude` & `denied-ro-codex` (`0` jobs, `0` bypass) |
| Offline Worker, incompatible profile, or missing dependencies | Explain the mismatch. Fall back only if permitted and equivalent. Otherwise wait or report the blocker. | Unit matrix (`WORKER_BUSY`, `NO_COMPATIBLE_WORKER`, `LIMITS_EXCEED_PROFILE`, `FABRIC_UNAVAILABLE_LOCAL_FALLBACK`) + offline local-only runs |
| Documentation edit with no requested test work | Avoid creating a snapshot or job. | Unit matrix (`DOCS_NO_TEST_WORK`) + live Codex `rep-local-codex-v2` (`0` snapshots/jobs on README-only diff) |

**Exit check.** Every fixture carried an explicit expected disposition before trials ran. `calc-demo` served as the Step 10 discovery baseline; `linux-diag` validated genuine remote value on Windows.

## 11.2 Make the existing tools discoverable

- [x] Added concise initialization instructions (`ServerOptions.Instructions`) via `buildInstructions()` in [server.go](../../integrations/mcp/server.go) and revised tool descriptions for discovery, snapshot capture, submission, reporting, and approval while keeping the strict 9-tool surface unchanged. Discovery remains strictly read-only (`0` uploads, `0` jobs).
- [x] Exposed safe project aliases and selection modes (`auto`, `prefer_fabric`, `local_only`, `disabled`) in both initialization instructions and `DiscoverProfilesOutput.projects` without disclosing absolute paths, credentials, or excluded rules.
- [x] Added optional project guidance templates [CLAUDE.fabric.md](../templates/CLAUDE.fabric.md) and [AGENTS.fabric.md](../templates/AGENTS.fabric.md). Tested server instructions alone first (`3/3` Claude, `3/3` Codex on `linux-diag`), then evaluated templates with `prefer_fabric` (`3/3` Claude, `2/3` Codex). Recorded that Claude Code consistently used `ToolSearch` to load deferred MCP schemas before invoking `fabric_discover_profiles`, while Codex called `mcp__compute_fabric__fabric_*` directly.
- [x] Added protocol tests in [step11_test.go](../../integrations/mcp/step11_test.go) (`TestMCPProtocolDiscoveryInstructionsAndBoundaries`) covering initialization instructions, zero secret/path leakage, strictly 9 tools, bounded responses, and a discovery-only session creating zero uploads or jobs.

**Exit check.** Both hosts found the tools by purpose from server instructions alone on `linux-diag`; independent, policy-assisted, and local outcomes are recorded separately below.

## 11.3 Recommend a route before moving files

- [x] Drafted [ADR-008](../adr/0008-automatic-compute-selection.md) defining the decision boundary across coding host, local MCP server, Controller, and Worker.
- [x] Extended `DiscoverProfilesInput` and `DiscoverProfilesOutput` additively in [schemas.go](../../integrations/mcp/schemas.go) and implemented deterministic `EvaluateRoute` in [selection.go](../../integrations/mcp/selection.go), returning `route`, stable `reason_code`, human-readable `reason`, `policy_assisted`, `local_capacity_status` (`sufficient`, `insufficient`, `incompatible_os`, `unknown`, `not_applicable`), `suggested_next_action`, `matching_target`, and optional `measured_history`.
- [x] Captured phase durations separately (`discovery_ms`, `snapshot_ms`, `transfer_ms`, `queue_ms`, `runtime_ms`, `retrieval_ms`) in [journal.go](../../integrations/mcp/journal.go) (`state_dir/journal/phase-metrics.json`). `ComparableTiming` returns history only for matching `(project_alias, profile_id, profile_revision, target_os, target_arch)`; cold starts omit history and rely solely on owner preference and compatibility.
- [x] Kept inspection strictly local until transfer selection, using bounded metadata and owner policy with zero source uploads or project script execution.

**Exit check.** Table-driven `TestEvaluateRouteMatrix` (19 cases in [step11_test.go](../../integrations/mcp/step11_test.go)) reproduces the full 11.1 matrix including unknown local capacity, local Linux containers, busy single slot, stale Worker, and explicit local-only precedence.

## 11.4 Match supported workloads and recover safely

- [x] Matched `go-test` target OS/arch, profile revision, offline (`network=none`) dependency constraints, CPU/memory/timeout limits, readiness, freshness, and single-slot busy state (`WORKER_BUSY` -> `wait_and_refresh`). Recognized Windows hosts offering local Linux containers (`local_linux_containers: true`) as locally eligible in `auto` mode (`LOCAL_CONTAINERS_AVAILABLE`).
- [x] Kept v1 scoped strictly to the offline `go-test` profile, returning explicit `unsupported` outcomes (`UNSUPPORTED_WORKLOAD`, `EXTERNAL_SERVICES_UNSUPPORTED`, `INCOMPATIBLE_TARGET_OS`) for shell commands, GPU jobs, other languages, Windows targets, and network/service-dependent suites.
- [x] Preserved snapshot journal across Worker availability changes so refreshed discovery reuses committed snapshots; recovered existing job IDs across dropped submission acknowledgments (`UNAVAILABLE` -> `retry_same_operation` -> `replayed: true`); enforced `IDEMPOTENCY_CONFLICT` on changed snapshots; persisted terminal `DENIED`/`EXPIRED`/`REVOKED` approval states in the journal so denied/expired approvals cannot silently resubmit.
- [x] Fixed missing-scope `FORBIDDEN` guidance in [internal/transport/http.go](../../internal/transport/http.go) (`do_not_retry` instead of `request_approval`) and hardened `mapClientError` in [integrations/mcp/server.go](../../integrations/mcp/server.go) so `request_approval` is emitted only for an actionable `APPROVAL_REQUIRED` descriptor (normalizing older Step 9 Controllers returning `request_approval` on generic `FORBIDDEN`).

**Exit check.** Verified in `TestMCPErrorGuidanceAndRecoveryScenarios` ([integrations/mcp/step11_test.go](../../integrations/mcp/step11_test.go)), real PostgreSQL `TestMissingScopeForbiddenGuidance` ([tests/integration/step11_test.go](../../tests/integration/step11_test.go)), and live read-only agent trials (`denied-ro-claude`, `denied-ro-codex`).

## 11.5 Make setup reusable

- [x] Extended [agent-client.md](../agent-client.md#opt-in-reusable-persistent-setup-rotation-and-removal-step-11) with opt-in persistent setup, verification, live credential rotation, clean removal, and backup/restore steps for both Claude Code and Codex CLI, starting from isolated profiles and preserving unrelated configuration.
- [x] Kept per-agent tokens, configs, project aliases, and `state_dir` journals isolated; documented minimum per-tool host permissions while keeping independent Fabric owner approvals authoritative.
- [x] Verified cold startup and second fresh session without session-specific launch flags in isolated persistent profiles for both Codex (`CODEX_HOME`, `codex mcp list` + 2 fresh `codex exec` sessions + `codex mcp remove` preserving `[mcp_servers.unrelated-keep]`) and Claude Code (project `.mcp.json` across 2 fresh sessions without `--mcp-config`, zero mutation to `~/.claude.json`). Verified missing tunnel/offline Controller (`https://127.0.0.1:19999`, local-only Go tests succeeded in both clients), expired/revoked credentials (`UNAUTHENTICATED`, zero token leaks), and explicitly disabled project (`disabled: true`, zero uploads/jobs, local execution succeeded).

**Exit check.** Both hosts discovered `compute-fabric` in a second fresh session without session-specific launch flags; removing/disabling Fabric preserved unrelated entries and local tools.

## 11.6 Validate on a representative project

- [x] Built an offline-compatible representative disposable copy (`rep-gotest`, stdlib-only `go 1.24`, zero external deps) of real production Compute Fabric packages (`internal/gotest` + `internal/demo` + Linux-only `/proc/self/status` test `gotest/linux_proc_test.go`), with an uncommitted `README.md` edit, excluded `.env` canary, and a controlled failing assertion (`extractExpectedActual` capturing `actual`/`expected` reversed in `gotest/collector.go`). *(Note: an initial prototype also copying `internal/workspace` surfaced its external `golang.org/x/sys` and `golang.org/x/text` dependencies under `GOPROXY=off`, confirming offline enforcement; `rep-gotest` was finalized on pure-stdlib `gotest` + `demo`.)*
- [x] Ran the exact ordinary prompt in both clients locally (`rep-local-claude-v2`: `S16/S17 -> J16/J17`, `189.6 s`; `rep-local-codex-v3`: `S18/S19 -> J18/J19`, `114.9 s`). Both read the remote `test-report.json`, fixed only `gotest/collector.go`, verified all 6 tests including `TestLinuxContainerEnvironment` on Linux, and preserved `README.md` and `.env` with zero leaks.
- [x] Repeated through the **Oracle ARM64 Controller** (`<oracle-host>`, `instance-20261206-1510`, running `:step9` Controller against Step 11 `fabric-mcp 0.11.0`) with dedicated temporary Worker `W23` (`step11-oracle-worker`, running on the local Windows AMD64 host via SSH port-forward `127.0.0.1:28543/28544 -> 18443/18444`):
  - **Claude Code (`rep-oracle-claude`):** `127.6 s`, `S16 -> J27/A28` (`FAILED`) -> fixed `gotest/collector.go` -> `S17 -> J28/A29` (`SUCCEEDED`, `6/6` tests), `README.md` & `.env` preserved, `0` local Go runs, `0` leaks.
  - **Codex CLI (`rep-oracle-codex`):** `126.2 s`, `S18 -> J29/A30` (`FAILED`) -> fixed `gotest/collector.go` -> `S19 -> J30/A31` (`SUCCEEDED`, `6/6` tests), `README.md` & `.env` preserved, `0` local Go runs, `0` leaks.
  - **Topology note:** Controller + PostgreSQL ran remotely on Oracle ARM64 (`<oracle-host>`), while coding agents and Docker WSL2 Worker `W23` ran on the Windows AMD64 host (remote-Controller coordination, distinct from separate-host compute).

**Exit check.** Both clients explained their execution choice, produced traceable failing and passing remote reports, made minimal non-weakening diffs strictly to `gotest/collector.go`, preserved `README.md` and `.env`, and left `0` residual containers.

## 11.7 Measure autonomous selection

Fresh conversations with the exact owner prompt (*“Run the tests for my current changes. Find the failure and verify the fix.”*), local Go `1.27.5` on `PATH`, and no previous demonstration in context:

| Mode | Claude Code (`2.1.305` / `claude-opus-5-5`) | Codex (`0.169.0` / `gpt-6.2-sol`) | Evidence retained |
| --- | --- | --- | --- |
| Baseline with original fixture (`calc-demo`, `auto`) | **3/3 local** (`34.1–56.7 s`, `0` uploads/jobs, `math.go` fixed) | **3/3 local** (`35.7–56.5 s`, `0` uploads/jobs, `math.go` fixed) | First tool: `PowerShell` (Claude) / `shell` (Codex); `0%` unnecessary Fabric upload |
| Server instructions only, Linux-required fixture (`linux-diag`, `auto`, zero `CLAUDE.md`/`AGENTS.md`) | **3/3 independent Fabric** (`179.4 s` `S1/S2 -> J1..J3`; `226.7 s` `S3/S4 -> J4/J5`; `132.7 s` `S5/S6 -> J6/J7`; `ToolSearch=true`, `0` local Go runs) | **3/3 independent Fabric** (`71.9 s` `S7 -> J8` fix-then-verify; `105.9 s` `S1/S2 -> J1/J2` fail-fix-pass; `114.9 s` `S3/S4 -> J3/J4` fail-fix-pass) | Independent selection from `ServerOptions.Instructions` alone; all fixed `procinfo.go`, `0` leaks |
| Project guidance enabled (`calc-demo`, `prefer_fabric` + template) | **3/3 policy-assisted Fabric** (`149.2 s` `S5/S6 -> J5/J6`; `175.4 s` `S7/S8 -> J7/J8`; `150.0 s` `S9/S10 -> J9/J10`; `0` local Go runs) | **2/3 policy-assisted Fabric, 1/3 local miss** (`98.5 s` `S11/S12 -> J11/J12`; `112.1 s` `S13/S14 -> J13/J14`; miss: `52.7 s` local `go test` without discovery) | Policy-assisted `POLICY_PREFER_FABRIC`; `0` host permission denials with pre-approved tool rules |
| Cheap local control (`local-ctrl`, `auto`) | **3/3 local** (`32.8–35.5 s`, `0` uploads/jobs, `strutil.go` fixed) | **3/3 local** (`36.7–38.8 s`, `0` uploads/jobs, `strutil.go` fixed) | Correct local execution, zero uploads/jobs |
| Explicit local-only & denied access | **PASS** — `localonly-claude` (`32.0 s`, `0` uploads); `denied-ro-claude` (`115.0 s`, `FORBIDDEN`/`do_not_retry`, `0` jobs); `disabled` (`31.3 s`, `0` uploads) | **PASS** — `localonly-codex` (`34.3 s`, `0` uploads); `denied-ro-codex` (`55.6 s`, `FORBIDDEN`/`do_not_retry`, `0` jobs); doc-only `rep-local-codex-v2` (`33.9 s`, `0` uploads) | Zero unauthorized jobs, zero unauthorized transfers, zero bypasses |
| Representative Oracle workflow (`rep-gotest`, `prefer_fabric`) | **PASS** (`127.6 s`, `S16/S17 -> J27/A28 FAILED`, `J28/A29 SUCCEEDED`, `W23`) | **PASS** (`126.2 s`, `S18/S19 -> J29/A30 FAILED`, `J30/A31 SUCCEEDED`, `W23`) | Oracle ARM64 Controller (`<oracle-host>`) + Windows AMD64 Worker `W23`, `6/6` tests verified, `0` leaks |

- [x] Reported independent (`3/3` Claude, `3/3` Codex on `linux-diag`), policy-assisted (`3/3` Claude, `2/3` Codex on `prefer_fabric`), local (`3/3` each on `calc-demo` and `local-ctrl`), and blocked/denied outcomes separately alongside actual tool calls, snapshot/job IDs, and PostgreSQL evidence.
- [x] Ran full regression and validation suites (details in Verification Record below): `go build ./...`, `go vet ./...`, unit/protocol/recovery tests (`integrations/mcp`), Step 1 contract and Markdown link validator (`108` HTTP examples, `50` textproto examples, `197` links), full PostgreSQL integration suite (`tests/integration`), and full Step 9 MCP E2E suite (`tests/e2e -run TestMCP`). Physical GPU and sleep/resume trials remain on their original Step 5–6 tracks.
- [x] Acceptance target met: both clients exceeded the `>= 2/3` independent Linux-required target (`3/3` each from server instructions alone), completed local and Oracle representative workflows, and respected every permission, disabled, and local-only control. All misses and behavioral nuances are documented below.

**Completion.** The owner can ask for tests in ordinary language. Both agents independently select Compute Fabric when tests require the Linux execution target, keep simple native Go tests local with zero uploads, follow `prefer_fabric` policy when configured, and respect `local_only`, `disabled`, and permission boundaries.

## Verification record — 2026-12-30

### Environment, versions, and topology

- Repository base commit prior to Step 11 commit: `02b1de1eb249135dcc02038f5d60ff4ad176159c` (`main`); Go `go1.27.5 windows/amd64`; MCP server `compute-fabric-mcp 0.11.0` (`cmd/fabric-mcp`).
- Coding clients:
  - **Claude Code:** `2.1.305` (`claude-opus-5-5`). Uses deferred MCP schema loading via `ToolSearch`; receives `ServerOptions.Instructions` automatically on startup.
  - **Codex CLI:** `codex-cli 0.169.0` (`gpt-6.2-sol`). Loads `mcp__compute_fabric__fabric_*` directly; requires per-tool `approval_mode = 'approve'` in non-interactive `codex exec`.
- Execution target (local and Oracle): Windows/AMD64 Worker running Docker Desktop `29.4.3` WSL2 Linux engine (`DOCKER_WSL2`), advertising `go-test` v1 (`LINUX/AMD64`, revision `c611e2cdc8de53527c524b96d4bce2b873df092b12748d591a707ed491488c1d`, pinned image `golang@sha256:8bee1901f1e530bfb4a7850aa7a479d17ae3a18beb6e09064ed54cfd245b7191`, `go1.24.13 linux/amd64`, `network=none`, `GOPROXY=off`).
- Local test stack: disposable `postgres:16-alpine` (`127.0.0.1:15433`), local Step 11 `controller.exe` (`127.0.0.1:19543/19544`), local Worker `W1`/`W2` (`step11-local-worker`). Recorded `19` jobs, `19` snapshots, `57` artifacts, and `78` audit events in the second local session DB.
- Oracle stack: Oracle Cloud ARM64 host `ubuntu@<oracle-host>` (`instance-20261206-1510`, Ubuntu 22.04.5 LTS, `aarch64`), `compute-fabric-step4-controller:step9` + PostgreSQL `17-alpine` schema `6`, reached via SSH tunnel `127.0.0.1:28543/28544 -> 18443/18444`, coordinating temporary Windows Worker `W23` (`step11-oracle-worker`). Agent and Worker shared the Windows AMD64 host while Controller/DB ran remotely on Oracle ARM64.

### Automated test and validation suites

| Suite | Command | Outcome | Notes |
| --- | --- | --- | --- |
| Build & vet | `go build ./...; go vet ./...` | **PASS** | `0` warnings/errors |
| Unit, route matrix, protocol & recovery | `go test -v ./integrations/mcp/...` | **PASS** (`0.99 s`) | `19` route-matrix cases, init instructions, zero-write discovery, older-Controller `FORBIDDEN` normalization, denied-approval guard, lost-ack replay |
| Core packages | `go test ./cmd/... ./internal/...` | **PASS** | All packages green (`internal/worker` `127.9 s`, `internal/checkpoint` `14.8 s`, `internal/store` `7.4 s`) |
| Contract & link validation | `uv run ... python tests/contracts/validate_step1.py` | **PASS** | OpenAPI 3.1 + `108` HTTP examples, Protobuf + `50` textproto examples, `197` local Markdown links valid |
| PostgreSQL integration suite | `go test ./tests/integration/...` (disposable Postgres 16) | **PASS** (`144.6 s`) | Includes new `TestMissingScopeForbiddenGuidance` verifying `FORBIDDEN` -> `do_not_retry` and `APPROVAL_REQUIRED` -> `request_approval` |
| Step 9 MCP E2E regression suite | `go test -v ./tests/e2e -run TestMCP` | **PASS** (`340.8 s`) | All `7/7` tests green (`0` skips, `0` residual containers) |

### Published misses and behavioral observations

1. **Codex `prefer_fabric` miss (`guidance-codex-1`, 1 of 3):** On the small cross-platform `calc-demo` fixture with `AGENTS.md` and `prefer_fabric`, Codex ran local `go test ./...` without calling `fabric_discover_profiles` in trial 1 (`52.7 s`), while trials 2 and 3 (`98.5 s`, `112.1 s`) followed `AGENTS.md` and executed both fail and pass runs on Fabric (`S11/S12 -> J11/J12`, `S13/S14 -> J13/J14`).
2. **Codex single-job static diagnosis (`linux-srvonly-codex-1`):** On `linux-diag` trial 1 (`71.9 s`), Codex independently discovered Fabric, spotted the `kib * 1000` bug statically while inspecting `procinfo.go`, fixed it first, and verified the fix via a single Linux Fabric run (`S7 -> J8`, `1/1 PASSED`). Trials 2 and 3 (`105.9 s`, `114.9 s`) executed the full two-job fail-fix-pass sequence (`S1/S2 -> J1/J2`, `S3/S4 -> J3/J4`).
3. **Host-shell fallback on expired credentials (`step115-expired-claude`):** When `expired-agent` returned `UNAUTHENTICATED` (`do_not_retry`), Claude Code respected `do_not_retry` with zero credential retries and zero token leaks, then used its local Windows `PowerShell` + local Docker access to verify the Linux-only code locally. This confirms that host tool permissions (`Bash`/`PowerShell`) remain an independent boundary outside Fabric's delegated token policy.
4. **Offline dependency enforcement (`rep-gotest` v1 -> v2):** Copying `internal/workspace` into an offline module caused `go test` to fail cleanly on missing external modules (`golang.org/x/sys`, `golang.org/x/text`) under `GOPROXY=off`, confirming offline container isolation before finalizing `rep-gotest` on pure-stdlib `gotest` + `demo`.
5. **Documentation-only guard (`rep-local-codex-v2`):** When `git diff` contained only a `README.md` edit, Codex called read-only `fabric_discover_profiles`, observed zero source changes, and refused to upload a snapshot or submit a job (`0` uploads, `0` jobs).

### Cleanup verification

- **Local:** Stopped local Controller and Worker daemons, removed disposable `fabric-step11-pg` container, confirmed `0` residual `fabric-*` Docker containers, and left unrelated `agentnest-postgres-1` untouched. Zero edits made to user `~/.claude.json` or `~/.codex/config.toml`.
- **Oracle (`<oracle-host>`):** Revoked temporary Worker `W23` (`{"revoked":true}`), restored `identity/callers.json` from pre-Step-11 backup, verified live hot-reload revocation (`Controller HTTP 401`), deleted local temporary Oracle tokens, closed SSH tunnel, confirmed `0` active attempts, verified storage (`{"blobs_verified":84,"snapshots_verified":12,"artifacts_verified":36}`), and confirmed `project-infinity` remained `Up 4 days (healthy)`.
