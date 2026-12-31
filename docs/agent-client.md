# Programmatic Agent Client & Local MCP Guide (Steps 7–13)

The `internal/client.AgentClient` package exposes typed, context-aware operations for discovering container execution profiles, preparing immutable project snapshots, uploading only missing authorized blobs with resumption across restarts, submitting snapshot-backed `inventory` and isolated `go-test` jobs, cancelling jobs, requesting and reviewing human approvals, querying audit logs, and streaming verified output artifacts and structured Go test reports. The local stdio MCP server (`cmd/fabric-mcp` and `integrations/mcp`) wraps these exact operations behind an owner-configured trust boundary (see [ADR-007](adr/0007-mcp-server-and-delegated-permissions.md)).

## Required Scopes

Permissions are separated from job submission and checked on every request, including retries and byte-range reads:

| Scope | Operations |
| --- | --- |
| `workspaces:write` | `BeginOrResumeUpload`, `BeginOrResumeUploadWithProject`, `GetUploadSession`, `UploadBlobChunk`, `UploadSnapshotBlobs`, `CancelUploadSession`, `CommitSnapshot` |
| `workspaces:read` | `GetSnapshot` |
| `jobs:submit` | `SubmitJob`, `SubmitJobWithApproval` (snapshot must belong to the same `(owner, subject)`, be unexpired, and for delegated callers carry an authorized `project_alias`) |
| `profiles:run` | `SubmitGoTest` / `SubmitJob` with `execution_profile` (for legacy static callers, optional `allowed_profiles`; for delegated callers, `preapproved_profiles` must explicitly include the profile — empty grants zero profiles) |
| `jobs:read` | `GetJob` (includes `scheduling_status`, `project_alias`, `approval_id`, `cancel_pending`, `cancellation_outcome`, and attempt `profile_revision` / `image_digest`) |
| `jobs:control` | `PauseJob`, `ResumeJob`, `CancelJob` (`POST /v1/jobs/{id}/cancel`) |
| `devices:read` | `ListDevices`, `ListDeviceInfos`, `DiscoverProfile` |
| `artifacts:read` | `ListArtifacts`, `GetArtifact`, `ReadArtifactRange`, `DownloadArtifact`, `FetchTestReport` |
| `approvals:request` | `RequestApproval`, `GetApproval` (caller-scoped to `(owner, requester_subject)`) |
| `approvals:decide` | **Human owner only (non-delegated):** `ListApprovals`, `GetApproval` (owner-scoped), `DecideApproval`, `RevokeApproval` (`fabric approvals ...`) |
| `audit:read` | **Human owner only (non-delegated):** `ListAuditEvents` (`fabric audit ...`) |
| `sessions:write` | `CreateAgentSession`, `UpdateAgentSession`, `CloseAgentSession`, `RecordSessionUsage` (own `(owner, subject)` sessions; rejects secrets and >16 KiB state) |
| `sessions:read` | `ListAgentSessions`, `GetAgentSession`, `RecoverActiveSession` (own `(owner, subject)` sessions; foreign subjects receive `404`) |
| `sessions:admin` | **Human owner only (non-delegated):** `fabric sessions list` (defaults to `--subject all`), `inspect`, and `close` for any agent session under the owner. `audit:read` grants the read-only part (`list`, `inspect`) but never `close` |
| `monitoring:read` | **Human owner only (non-delegated; also granted via `audit:read`):** `GetMonitoringSummary`, `GetJobTimeline` (`fabric monitor ...`) |

Foreign subjects receive `404 NOT_FOUND` on unknown or inaccessible sessions, snapshots, jobs, and artifacts. Blob deduplication is strictly partitioned by `(owner, subject)` using random opaque on-disk storage keys, so one subject can never infer whether another subject uploaded a file.

## Reproducible Go Example

```go
package example

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	"github.com/CinarAksoy/Compute-Fabric/internal/workspace"
)

func RunRemoteInventory(ctx context.Context, endpoint, caPath, callerToken, projectRoot, outDir string) error {
	httpClient, err := client.NewHTTP(endpoint, caPath)
	if err != nil {
		return err
	}
	ac := client.NewAgentClient(httpClient, callerToken)

	// 1. Prepare deterministic local snapshot (excludes .git, .env, *.secret, secrets/, caches).
	prepared, err := ac.PrepareSnapshot(ctx, workspace.PrepareOptions{
		Root: projectRoot,
	})
	if err != nil {
		return fmt.Errorf("prepare snapshot: %w", err)
	}
	fmt.Printf("Prepared %d files (%d bytes), excluded %d paths, digest=%s\n",
		len(prepared.Manifest.Files), prepared.TotalBytes, len(prepared.Excluded), prepared.ManifestDigest)

	// 2. Begin or resume upload session (idempotent via persisted operation key).
	uploadKey := "inventory-upload-" + prepared.ManifestDigest[:16]
	session, err := ac.BeginOrResumeUpload(ctx, uploadKey, prepared)
	if err != nil {
		return fmt.Errorf("begin upload: %w", err)
	}

	// 3. Stream only missing blobs from their confirmed offsets.
	stats, err := ac.UploadSnapshotBlobs(ctx, session, prepared, client.UploadOptions{})
	if err != nil {
		return fmt.Errorf("upload blobs: %w", err)
	}
	fmt.Printf("Uploaded %d bytes (reused %d blobs / %d bytes)\n",
		stats.BytesTransmitted, stats.BlobsReused, stats.BytesReused)

	// 4. Commit immutable snapshot (idempotent on lost ack).
	snap, err := ac.CommitSnapshot(ctx, session.SessionID, prepared.ManifestDigest)
	if err != nil {
		return fmt.Errorf("commit snapshot: %w", err)
	}

	// 5. Submit inventory job referencing immutable snapshot ID and manifest digest.
	jobKey := "inventory-job-" + snap.SnapshotID
	sub, err := ac.SubmitJob(ctx, jobKey, scheduler.Spec{
		Command:      "inventory",
		Arguments:    []string{},
		Workspace:    "demo",
		Requirements: scheduler.Requirements{CPU: 1, Memory: 64, OS: "ANY", Arch: "ANY"},
		Timeout:      60,
		Retry:        scheduler.Retry{Max: 1},
		Snapshot: &scheduler.SnapshotRef{
			SnapshotID:     snap.SnapshotID,
			ManifestDigest: snap.ManifestDigest,
		},
	})
	if err != nil {
		return fmt.Errorf("submit job: %w", err)
	}

	// 6. Poll job completion (resilient across Worker disconnect & Controller restart).
	for {
		job, err := ac.GetJob(ctx, sub.JobID)
		if err != nil {
			return err
		}
		if job.State == "SUCCEEDED" {
			break
		}
		if job.State == "FAILED" || job.State == "LOST" {
			return fmt.Errorf("job %s ended in %s (%s)", job.JobID, job.State, job.FailureDetail)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}

	// 7. List and download verified inventory.json via resumable HTTP Range streaming.
	arts, err := ac.ListArtifacts(ctx, sub.JobID, client.ListArtifactsOptions{})
	if err != nil {
		return err
	}
	dest := filepath.Join(outDir, "inventory.json")
	dl, err := ac.DownloadArtifact(ctx, sub.JobID, arts.Artifacts[0].ArtifactID, dest, client.DownloadOptions{})
	if err != nil {
		return err
	}

	raw, err := os.ReadFile(dest)
	if err != nil {
		return err
	}
	var report struct {
		ComputedManifestDigest string                `json:"computed_manifest_digest"`
		Files                  []workspace.FileEntry `json:"files"`
	}
	if err := json.Unmarshal(raw, &report); err != nil {
		return err
	}
	if report.ComputedManifestDigest != prepared.ManifestDigest {
		return fmt.Errorf("remote inventory digest mismatch: %s != %s", report.ComputedManifestDigest, prepared.ManifestDigest)
	}
	fmt.Printf("Verified remote inventory %s (sha256=%s, %d files)\n", dest, dl.VerifiedSHA256, len(report.Files))
	return nil
}
```

## Error Handling, Retry Limits, Quota Recovery, and Expiry

- **Structured errors (`*client.APIError`):** Every HTTP response carries `X-Request-Id`. Error responses include `code`, `message`, `request_id`, `retryable`, and optional `retry_after_seconds`.
  - Retry only `503 UNAVAILABLE` and transport errors (`client.ErrUnavailable`) using the same persisted `Idempotency-Key`, session ID, or `Upload-Offset` / `Range` offset.
  - Do not blindly retry `400 INVALID_ARGUMENT`, `403 FORBIDDEN`, `404 NOT_FOUND`, `409 IDEMPOTENCY_CONFLICT`, `409 OFFSET_CONFLICT`, `409 STATE_CONFLICT`, `410 EXPIRED`, `416 RANGE_NOT_SATISFIABLE`, `422 INTEGRITY_ERROR`, or `507 QUOTA_EXCEEDED`.
  - If a local file changes during capture or upload, `PrepareSnapshot` or `UploadSnapshotBlobs` aborts with `workspace.ErrSourceChanged`; prepare a fresh snapshot with a new idempotency key rather than uploading mismatched bytes.
- **Retry and staging limits:**
  - Job execution retries remain bounded by `retry_policy.max_execution_attempts` (`1..3`).
  - Pre-launch Worker staging failures (`DECLINE_REASON_STAGING_FAILED`) do not consume execution budget, but are bounded to **3 consecutive staging failures per job** before the Controller closes the job as `FAILED` with `failure_detail`.
  - Artifact upload failures on a completed task report `RESULT_OUTCOME_TRANSFER_FAILED` (never `SUCCEEDED` with missing required outputs).
- **Client transfer cancellation and quota recovery:**
  - Cancelling `ctx` stops client chunk transfers independently of any submitted job.
  - Calling `CancelUploadSession` (`DELETE /v1/workspace-uploads/{id}`) immediately sets `state=CANCELLED`, releases the session's `reserved_bytes` quota, and deletes staged files without affecting jobs.
  - Abandoned `OPEN` upload sessions expire after `FABRIC_UPLOAD_SESSION_TTL` (default 1 hour); periodic reconciliation and Controller startup reclaim their reserved quota and staging files automatically.
- **Expired artifact and snapshot behavior:**
  - `GET /v1/jobs/{id}/artifacts` and `GET /v1/jobs/{id}/artifacts/{artifact_id}` keep committed metadata visible until cleanup removes the record and explicitly return `"expired": true` once `now >= expires_at`.
  - Attempting to stream content for an expired artifact (`GET /v1/jobs/{id}/artifacts/{artifact_id}/content`) returns `410 EXPIRED`.
  - Active HTTP/gRPC readers pin the underlying storage key so cleanup never deletes bytes mid-stream. Active or paused jobs (`QUEUED`, `LEASED`, `RUNNING`, `CHECKPOINTING`, `PAUSED`) protect their referenced snapshots from collection even past `expires_at`.
- **Audit events:** PostgreSQL records scoped audit entries in `audit_events` for `upload.begin` (including quota denials), `upload.cancel`, `snapshot.commit`, `job.submit_snapshot`, and `artifacts.commit_with_result`.

## Backup and Restore Procedure (Database + Artifact Volume)

Both PostgreSQL and the Controller artifact volume (`FABRIC_ARTIFACT_DIR`) must be backed up and restored together:

1. Quiesce or pause new uploads, then dump PostgreSQL (`pg_dump -U postgres -Fc fabric > backups/fabric.dump`) and archive the artifact volume (`tar -czf backups/artifacts.tar.gz -C /artifacts .`).
2. Restore the PostgreSQL dump into an isolated database (`pg_restore --exit-on-error`) and extract `artifacts.tar.gz` into an isolated directory owned by container UID `10001:10001`.
3. Run `controller verify-storage` pointing `FABRIC_DATABASE_URL` and `FABRIC_ARTIFACT_DIR` at the isolated copies. The command verifies that every live row in `blobs` exists on disk with matching byte length and SHA-256 digest and reports verified blob, snapshot, and artifact counts.

## Isolated Go Test Workflow & Step 9 MCP Handoff (Step 8)

### Reproducible Go Test-Fix-Rerun Example

```go
func RunRemoteGoTests(ctx context.Context, ac *client.AgentClient, projectRoot, keySuffix string) (*gotest.Report, error) {
	// 1. Discover an active, fresh Worker advertising go-test (LINUX/AMD64) separately from host OS.
	_, prof, err := ac.DiscoverProfile(ctx, "go-test", "LINUX", "AMD64")
	if err != nil {
		return nil, err
	}
	if prof == nil {
		return nil, fmt.Errorf("no online Worker advertises go-test (refresh discovery or wait)")
	}

	// 2. Capture, upload missing blobs, and commit immutable snapshot.
	prep, err := ac.PrepareSnapshot(ctx, workspace.PrepareOptions{Root: projectRoot})
	if err != nil {
		return nil, err
	}
	sess, err := ac.BeginOrResumeUpload(ctx, "gotest-u-"+keySuffix, prep)
	if err != nil {
		return nil, err
	}
	if _, err := ac.UploadSnapshotBlobs(ctx, sess, prep, client.UploadOptions{}); err != nil {
		return nil, err
	}
	snap, err := ac.CommitSnapshot(ctx, sess.SessionID, prep.ManifestDigest)
	if err != nil {
		return nil, err
	}

	// 3. Submit go-test bound to (snapshot_id, manifest_digest, profile_revision, target).
	sub, err := ac.SubmitGoTest(ctx, "gotest-j-"+keySuffix, client.GoTestRequest{
		SnapshotID:     snap.SnapshotID,
		ManifestDigest: snap.ManifestDigest,
		Profile:        *prof,
	})
	if err != nil {
		return nil, err // Check *client.APIError: 403 APPROVAL_REQUIRED -> request_approval, 410 EXPIRED -> repair_inputs
	}

	// 4. Poll until terminal (inspecting job.SchedulingStatus while QUEUED).
	for {
		job, err := ac.GetJob(ctx, sub.JobID)
		if err != nil {
			return nil, err
		}
		if job.State == "SUCCEEDED" || job.State == "FAILED" || job.State == "LOST" {
			break
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}

	// 5. Retrieve structured test-report.json (published for both passing and failing runs).
	report, _, err := ac.FetchTestReport(ctx, sub.JobID, "")
	return report, err
}
```

Reproducible programmatic acceptance tests are in [tests/e2e/step8_windows_test.go](../tests/e2e/step8_windows_test.go) (`TestAgentTestFixRerun` and `TestOracleStep8RemoteAgentWorkflow`).

### Error and Scheduling Guidance Contract

| Condition | HTTP / Field | Code | `guidance` / `action` | Client / MCP behavior |
| --- | --- | --- | --- | --- |
| Missing `profiles:run` or disallowed profile | `403` error | `APPROVAL_REQUIRED` | `request_approval` | Pause and ask the owner to approve the profile for this agent identity. |
| Expired snapshot or artifact | `410` error | `EXPIRED` | `repair_inputs` | Prepare and commit a fresh snapshot with a new idempotency key. |
| Invalid override (image, shell, mount, env) | `400` error | `INVALID_ARGUMENT` | `repair_inputs` | Drop disallowed fields; use only discovered `execution_profile` settings. |
| No container-capable Worker online | `Job.scheduling_status` | `RUNTIME_UNAVAILABLE` | `wait` or `refresh_discovery` | Wait for Worker availability or refresh `ListDeviceInfos`. |
| Target OS/arch not offered | `Job.scheduling_status` | `INCOMPATIBLE_TARGET` | `repair_inputs` | Select a supported target from `ListDeviceInfos`. |
| Installed profile revision changed | `Job.scheduling_status` | `PROFILE_REVISION_MISMATCH` | `refresh_discovery` | Re-run `DiscoverProfile` and submit with a new submission key. |
| Requested CPU/memory/timeout too high | `Job.scheduling_status` | `INSUFFICIENT_CAPACITY` | `repair_inputs` | Lower requested limits within the advertised profile maximums. |

### Step 9 MCP Tool Mapping (Implemented in `cmd/fabric-mcp` & `integrations/mcp`)

Every MCP tool maps 1-to-1 onto typed `AgentClient` operations and HTTP v1.5.0 schemas in [api/v1/openapi.yaml](../api/v1/openapi.yaml). Full schemas, valid/denial examples, size caps, and lost-response semantics are defined in [ADR-007](adr/0007-mcp-server-and-delegated-permissions.md):

| MCP tool | Backing `AgentClient` method(s) | Required scope(s) | Output bound / safety rule |
| --- | --- | --- | --- |
| `fabric_discover_profiles` | `ListDeviceInfos` | `devices:read` | Reports host OS/arch separately from container target OS/arch; renders `READY`/`BUSY`/`STALE`/`OFFLINE`/`INCOMPATIBLE`/`REVOKED`; clamps limits to owner config. |
| `fabric_prepare_snapshot` | `PrepareSnapshot`, `BeginOrResumeUploadWithProject`, `UploadSnapshotBlobs`, `CommitSnapshot` | `workspaces:write` | Enforces canonical owner project roots and Step 7 exclusions locally; journals `operation_id`; never returns raw source bytes; rejects mid-op edits with `RECAPTURE_REQUIRED`. |
| `fabric_submit_tests` | `SubmitGoTest` (`SubmitJobWithApproval`) | `jobs:submit` + (`profiles:run` or approved `approval_id`) | Journals one stable `submission_key` per `operation_id` across disconnects and restarts; returns `APPROVAL_REQUIRED` with exact `approval_descriptor` when requestable. |
| `fabric_get_job` | `GetJob` | `jobs:read` | Returns state, attempt, scheduling guidance, `suggested_poll_delay_ms`, `cancel_pending`, `cancellation_outcome`, bounded compact summary, and artifact refs (`untrusted_data: true`). |
| `fabric_get_test_report` | `FetchTestReport` | `artifacts:read` | Returns structured `gotest.Report` with paginated bounded `failures[]`, evidence quality flags, `log_source: "persisted_artifact"`, and `untrusted_data: true`. |
| `fabric_read_artifact_slice` | `ListArtifacts`, `GetArtifact`, `ReadArtifactRange` | `artifacts:read` | Bounded byte-range slice (clamped to `max_slice_bytes`, hard cap `16 KiB`) with `attempt_id`, `offset`, `length`, `has_more`, `next_offset`, `log_source: "persisted_artifact"`, `untrusted_data: true`. |
| `fabric_cancel_job` | `CancelJob` | `jobs:control` | Idempotent `POST /v1/jobs/{id}/cancel` returning `CANCELLED`, `CANCEL_REQUESTED`, `ALREADY_CANCELLED`, or `ALREADY_TERMINAL`; distinct from MCP request cancellation. |
| `fabric_request_approval` | `RequestApproval` | `approvals:request` | Journals `operation_id` and creates a bounded single-use `PENDING` request within delegation ceilings. |
| `fabric_get_approval` | `GetApproval` | `approvals:request` | Caller-scoped lookup returning `PENDING`, `APPROVED`, `DENIED`, `EXPIRED`, `CONSUMED`, or `REVOKED`. |
| `fabric_session` | `CreateAgentSession`, `GetAgentSession`, `UpdateAgentSession`, `CloseAgentSession`, `RecoverActiveSession`, `RecordSessionUsage` | `sessions:write` / `sessions:read` | Durable Controller-backed sessions (`AS<n>`) with optimistic locking (`409 STATE_CONFLICT`), secret rejection, restart recovery from Controller even when local state is wiped, and caller-reported usage (`caller_reported: true`). |
| `fabric_submit_job` | `SubmitBatch`, `SubmitGPUDemo` | `jobs:submit` + `profiles:run` (`batch`/`gpu_demo` in `preapproved_profiles`) | Bounded non-`go-test` workloads (`batch` 1..1,000,000 records, `gpu_demo` CUDA capability-matched); prohibited/requestable workloads fail closed (`FORBIDDEN`/`APPROVAL_REQUIRED`); never assigns GPU work to CPU-only Workers. |
| `fabric_discover_services` | `ListServices` | `services:read` + `delegation.allowed_services` | Strictly read-only allowlisted private service discovery (health state, target Worker availability, reserved CPU/RAM, loopback port hint); never exposes tokens, container IDs, raw diagnostics, or mutation controls. |

### Step 10 Handoff · Local Launch Configuration and Known Limitations

#### Redacted local MCP launch configuration (stored outside every project repository)

Save the owner configuration privately outside any repository (for example, `%LOCALAPPDATA%\ComputeFabric\mcp\config.json` on Windows or `~/.config/compute-fabric/mcp.json` mode `0600` on Linux/macOS):

```json
{
  "controller_url": "https://127.0.0.1:18443",
  "trusted_ca_file": "C:\\Users\\<owner>\\AppData\\Local\\ComputeFabric\\step9\\ca.pem",
  "token_file": "C:\\Users\\<owner>\\AppData\\Local\\ComputeFabric\\mcp\\delegated-agent.token",
  "state_dir": "C:\\Users\\<owner>\\AppData\\Local\\ComputeFabric\\mcp\\state",
  "projects": {
    "calc-demo": {
      "root": "C:\\Users\\<owner>\\projects\\calc-demo"
    }
  },
  "limits": {
    "max_cpu_cores": 2,
    "max_memory_mib": 1024,
    "max_timeout_seconds": 120,
    "max_concurrent_requests": 4,
    "max_response_bytes": 32768,
    "max_slice_bytes": 8192,
    "max_failures_per_page": 10,
    "default_request_timeout_seconds": 30
  }
}
```

MCP client host entry (Claude Code / Codex stdio server config):

```json
{
  "mcpServers": {
    "compute-fabric": {
      "command": "C:\\Users\\<owner>\\AppData\\Local\\ComputeFabric\\step9\\fabric-mcp.exe",
      "args": ["--config", "C:\\Users\\<owner>\\AppData\\Local\\ComputeFabric\\mcp\\config.json"]
    }
  }
}
```

#### Exact Step 10 owner prompt

> “Run the tests for my current changes. Find the failure and verify the fix.”

#### Required delegated permissions

- **Preapproved test-and-fix agent:** `devices:read`, `workspaces:write`, `workspaces:read`, `jobs:submit`, `jobs:read`, `jobs:control`, `artifacts:read`, `profiles:run` with `type: "delegated"`, `delegation.allowed_projects: ["calc-demo"]`, `delegation.preapproved_profiles: ["go-test"]`, and explicit CPU/memory/timeout ceilings.
- **Approval-gated test-and-fix agent:** Omit `profiles:run` and move `"go-test"` to `delegation.requestable_profiles` with `approvals:request`. The owner runs `fabric approvals inspect <P-id>` and `fabric approvals approve <P-id>` using a separate non-delegated owner token holding `approvals:decide` and `audit:read`.

#### Known limitations carried into Step 10

- **Log source is persisted output:** `fabric_read_artifact_slice` and `fabric_get_test_report` read persisted artifacts (`test-report.json`, `diagnostic.txt`, `test-events.jsonl`) committed when the attempt finishes; live streaming of stdout while a container is still running is not yet implemented.
- **Single-tenant host boundary:** Per [ADR-006](adr/0006-isolated-container-execution.md), Docker Desktop WSL2 containers run owner-trusted project tests in an interactive Windows session; multi-tenant third-party code requires microVM-level isolation.

### Tested Client Launch Configurations (Step 10)

Both real coding hosts were verified in Step 10 ([controller-step-10.md](plans/controller-step-10.md)) with isolated session-scoped registrations that preserve unrelated user MCP servers:

#### Claude Code (`2.1.305`, model `claude-opus-5-5`)

Save a host MCP JSON file outside the repository (for example, `C:\Users\<owner>\AppData\Local\ComputeFabric\mcp\claude-mcp.json`):

```json
{
  "mcpServers": {
    "compute-fabric": {
      "command": "C:\\Users\\<owner>\\AppData\\Local\\ComputeFabric\\step9\\fabric-mcp.exe",
      "args": ["--config", "C:\\Users\\<owner>\\AppData\\Local\\ComputeFabric\\mcp\\config.json"]
    }
  }
}
```

Launch an isolated session without mutating `~/.claude.json`:

```powershell
claude -p "<prompt>" `
  --mcp-config "C:\Users\<owner>\AppData\Local\ComputeFabric\mcp\claude-mcp.json" `
  --strict-mcp-config `
  --allowedTools "mcp__compute-fabric__*,Read,Edit,Bash"
```

- **Tool naming:** All 9 tools are exposed as `mcp__compute-fabric__fabric_*` and loaded on demand via `ToolSearch`.
- **Host permissions:** Without `--allowedTools` (or interactive approval), Claude Code blocks MCP tool calls at the host layer (`permission_denials`), separate from Fabric's Controller approval.

#### Codex CLI (`0.169.0`, model `gpt-6.2-sol`)

Equivalent native TOML configuration in `$CODEX_HOME/config.toml` (or passed per-session with `--ignore-user-config -c ...` so unrelated MCP entries are never touched):

```toml
[mcp_servers.compute-fabric]
command = 'C:\Users\<owner>\AppData\Local\ComputeFabric\step9\fabric-mcp.exe'
args = ['--config', 'C:\Users\<owner>\AppData\Local\ComputeFabric\mcp\config.json']

[mcp_servers.compute-fabric.tools.fabric_discover_profiles]
approval_mode = 'approve'
[mcp_servers.compute-fabric.tools.fabric_prepare_snapshot]
approval_mode = 'approve'
[mcp_servers.compute-fabric.tools.fabric_submit_tests]
approval_mode = 'approve'
[mcp_servers.compute-fabric.tools.fabric_get_job]
approval_mode = 'approve'
[mcp_servers.compute-fabric.tools.fabric_get_test_report]
approval_mode = 'approve'
[mcp_servers.compute-fabric.tools.fabric_read_artifact_slice]
approval_mode = 'approve'
[mcp_servers.compute-fabric.tools.fabric_cancel_job]
approval_mode = 'approve'
[mcp_servers.compute-fabric.tools.fabric_request_approval]
approval_mode = 'approve'
[mcp_servers.compute-fabric.tools.fabric_get_approval]
approval_mode = 'approve'
```

- **Tool naming:** Codex normalizes the hyphen in the server name to an underscore, exposing all 9 tools as `mcp__compute_fabric__fabric_*`.
- **Host permissions:** Non-interactive `codex exec` defaults to `approval_policy = "never"`, which rejects MCP calls unless per-tool `approval_mode = "approve"` is configured. Using `--approve-for-me` allows `fabric_discover_profiles` but heuristically blocks `fabric_prepare_snapshot` as potential egress. In non-TTY Windows shells, pipe the prompt to `codex exec ... -` so it does not block reading additional stdin.

#### Open discovery limitation (Step 10 -> addressed in Step 11)

Step 10 established that without MCP initialization instructions or project guidance, both Claude Code and Codex defaulted to local `go test ./...` when local `go` was installed. Step 11 ([ADR-008](adr/0008-automatic-compute-selection.md), [controller-step-11.md](plans/controller-step-11.md)) adds:

- Owner-managed project selection preferences (`preference`: `local_only`, `auto`, `prefer_fabric`; optional `disabled: true`) in `config.json` outside every repository.
- Concise `ServerOptions.Instructions` in `fabric-mcp` exposing only safe project aliases and modes (zero local paths, tokens, or exclusion rules).
- Deterministic, read-only route recommendations (`recommendation`) on `fabric_discover_profiles` before any file upload occurs.
- Optional project guidance templates in [docs/templates/CLAUDE.fabric.md](templates/CLAUDE.fabric.md) and [docs/templates/AGENTS.fabric.md](templates/AGENTS.fabric.md).

## Opt-In Reusable Persistent Setup, Rotation, and Removal (Step 11)

Always start with an isolated profile before opting into persistent host configuration. Keep each coding agent's delegated token, `config.json`, `state_dir` journal, and project alias map separate so audit logs and operation journals never collide across clients.

### 1. Separate per-agent owner configuration (outside every repository)

Create separate private directories per agent (for example `%LOCALAPPDATA%\ComputeFabric\agents\claude\` and `%LOCALAPPDATA%\ComputeFabric\agents\codex\`, with owner-only permissions):

```json
{
  "controller_url": "https://127.0.0.1:18443",
  "trusted_ca_file": "C:\\Users\\<owner>\\AppData\\Local\\ComputeFabric\\ca.pem",
  "token_file": "C:\\Users\\<owner>\\AppData\\Local\\ComputeFabric\\agents\\claude\\token.txt",
  "state_dir": "C:\\Users\\<owner>\\AppData\\Local\\ComputeFabric\\agents\\claude\\state",
  "projects": {
    "linux-diag": {
      "root": "C:\\Users\\<owner>\\projects\\linux-diag",
      "preference": "auto"
    },
    "service-api": {
      "root": "C:\\Users\\<owner>\\projects\\service-api",
      "preference": "prefer_fabric"
    },
    "local-scratch": {
      "root": "C:\\Users\\<owner>\\projects\\local-scratch",
      "preference": "local_only"
    },
    "paused-repo": {
      "root": "C:\\Users\\<owner>\\projects\\paused-repo",
      "preference": "auto",
      "disabled": true
    }
  },
  "limits": {
    "max_cpu_cores": 2,
    "max_memory_mib": 1024,
    "max_timeout_seconds": 120
  }
}
```

Keep the owner approval credential (`approvals:decide`, `audit:read`) strictly outside every agent directory and environment.

### 2. Claude Code persistent registration, verification, and removal

Back up existing user settings before modifying them:

```powershell
Copy-Item "$env:USERPROFILE\.claude.json" "$env:LOCALAPPDATA\ComputeFabric\backups\claude.json.bak" -ErrorAction SilentlyContinue
Copy-Item "$env:USERPROFILE\.claude\settings.json" "$env:LOCALAPPDATA\ComputeFabric\backups\claude-settings.json.bak" -ErrorAction SilentlyContinue
```

Register `compute-fabric` in user scope (preserving all unrelated MCP servers) or test first in an isolated `CLAUDE_CONFIG_DIR`:

```powershell
claude mcp add --scope user compute-fabric -- `
  "C:\Users\<owner>\AppData\Local\ComputeFabric\bin\fabric-mcp.exe" `
  --config "C:\Users\<owner>\AppData\Local\ComputeFabric\agents\claude\config.json"
```

Minimum host tool permissions (allows read-only discovery + standard test workflow without granting wildcard shell privileges; Fabric's own Controller approvals remain authoritative):

```json
{
  "permissions": {
    "allow": [
      "mcp__compute-fabric__fabric_discover_profiles",
      "mcp__compute-fabric__fabric_prepare_snapshot",
      "mcp__compute-fabric__fabric_submit_tests",
      "mcp__compute-fabric__fabric_get_job",
      "mcp__compute-fabric__fabric_get_test_report",
      "mcp__compute-fabric__fabric_read_artifact_slice",
      "mcp__compute-fabric__fabric_cancel_job",
      "mcp__compute-fabric__fabric_request_approval",
      "mcp__compute-fabric__fabric_get_approval"
    ]
  }
}
```

Verify cold startup and second fresh session without session-specific `--mcp-config` flags:

```powershell
claude mcp list
claude -p "List the Compute Fabric projects you can discover without uploading files."
```

Disable or remove cleanly (without affecting unrelated MCP servers or local tools):

```powershell
claude mcp remove --scope user compute-fabric
# Or restore prior backup:
Copy-Item "$env:LOCALAPPDATA\ComputeFabric\backups\claude.json.bak" "$env:USERPROFILE\.claude.json" -Force
```

### 3. Codex CLI persistent registration, verification, and removal

Back up existing Codex settings before editing (or test first with an isolated `$env:CODEX_HOME`):

```powershell
$codexHome = if ($env:CODEX_HOME) { $env:CODEX_HOME } else { "$env:USERPROFILE\.codex" }
Copy-Item "$codexHome\config.toml" "$env:LOCALAPPDATA\ComputeFabric\backups\codex-config.toml.bak" -ErrorAction SilentlyContinue
```

Append only the `[mcp_servers.compute-fabric]` section to `$codexHome\config.toml` (preserving all existing tables and unrelated MCP servers):

```toml
[mcp_servers.compute-fabric]
command = 'C:\Users\<owner>\AppData\Local\ComputeFabric\bin\fabric-mcp.exe'
args = ['--config', 'C:\Users\<owner>\AppData\Local\ComputeFabric\agents\codex\config.json']

[mcp_servers.compute-fabric.tools.fabric_discover_profiles]
approval_mode = 'approve'
[mcp_servers.compute-fabric.tools.fabric_prepare_snapshot]
approval_mode = 'approve'
[mcp_servers.compute-fabric.tools.fabric_submit_tests]
approval_mode = 'approve'
[mcp_servers.compute-fabric.tools.fabric_get_job]
approval_mode = 'approve'
[mcp_servers.compute-fabric.tools.fabric_get_test_report]
approval_mode = 'approve'
[mcp_servers.compute-fabric.tools.fabric_read_artifact_slice]
approval_mode = 'approve'
[mcp_servers.compute-fabric.tools.fabric_cancel_job]
approval_mode = 'approve'
[mcp_servers.compute-fabric.tools.fabric_request_approval]
approval_mode = 'approve'
[mcp_servers.compute-fabric.tools.fabric_get_approval]
approval_mode = 'approve'
```

Verify cold startup and a second fresh session without session-specific `-c` launch flags:

```powershell
codex mcp list
"Discover Compute Fabric targets without uploading files." | codex exec -C "<project>" -
```

Disable or remove cleanly (without affecting unrelated Codex config or local tools):

```powershell
codex mcp remove compute-fabric
# Or restore prior backup:
Copy-Item "$env:LOCALAPPDATA\ComputeFabric\backups\codex-config.toml.bak" "$codexHome\config.toml" -Force
```

### 4. Credential rotation, offline fallback, and project disablement

- **Live token rotation (zero restart):** Add the new token digest to the Controller's `callers.json` for the same `(owner, subject)`, atomically replace `token.txt` on the agent machine, verify `fabric_discover_profiles` succeeds, then mark the old token entry `"revoked": true` (or remove it) in `callers.json`. `fabric-mcp` re-reads `token_file` per request and never caches expired tokens across rotations.
- **Revoked or expired credentials:** Calls return `UNAUTHENTICATED` (`do_not_retry`) with zero token material leaked to stdout/stderr.
- **Missing SSH tunnel or unavailable Controller:** `fabric_discover_profiles` returns `UNAVAILABLE` cleanly; local-only test execution continues working with Fabric offline.
- **Explicitly disabled project:** Set `"disabled": true` (or `"preference": "local_only"`) in the project entry of `config.json`. Remote snapshot, submission, and approval tools immediately refuse that alias with `FORBIDDEN` (`do_not_retry`) while local tools and unrelated projects keep working.

## Durable Sessions, End-to-End Monitoring, and Multi-Workload Dispatch (Step 12)

Step 12 ([ADR-009](adr/0009-agent-sessions-monitoring-and-dispatch.md), [controller-step-12.md](plans/controller-step-12.md)) extends `AgentClient` and `fabric-mcp` (now 11 strictly bounded tools; zero shell, file-read, profile-edit, or approval-decision tools):

- **Restart recovery from Controller state:** Call `fabric_session({"action":"create",...})` (or `ac.CreateAgentSession`) to open an `AS<n>` session. Jobs submitted with `session_id` (via `X-Fabric-Session-Id`) remain linked in PostgreSQL. After an agent process restarts with empty in-memory state or cleared local journal, `fabric_session({"action":"recover"})` (or `ac.RecoverActiveSession`) recovers the caller's most recently updated `ACTIVE` or `IDLE` session, `state_json`, linked jobs, and paused checkpoint progress directly from the Controller. Each subject may hold at most 20 `ACTIVE`/`IDLE` sessions. To reset `state_json`, update it with an empty object (`{}`).
- **Saved session handling:** `fabric_submit_job` attaches the saved session automatically; `fabric_submit_tests` attaches one only when you pass `session_id`, so Step 11 `go-test` runs never depend on session state. If the owner closes the session or it expires, the next session-bound submit returns `STATE_CONFLICT`, `fabric-mcp` forgets the saved session, and retrying the same `operation_id` submits without it (`retry_same_operation`). `recover` with nothing to recover and `get` on a `CLOSED`/`EXPIRED` session also forget it.
- **Correlation:** Every tool call sends a fresh `X-Fabric-Trace-Id`, so each job has its own trace; use `session_id` to group a session's jobs. Controller request logs, job timelines, and audit events carry the same `trace_id`.
- **Checkpoint visibility:** `fabric_get_job` surfaces `CHECKPOINTING` and `PAUSED` states with `pause_reason` (`OWNER_ACTIVITY`, `MANUAL`), `committed_checkpoint` (`processed_records` / `total_records`), `resume_eligible`, and `next_step` (`wait_for_owner_idle`, `resume_job`, `check_alternate_worker`).
- **Owner monitoring & usage telemetry:** Owners inspect cluster health, queue depth, p50/p95 queue/staging/runtime/checkpoint durations, interruptions, preserved checkpoint progress, and optional caller-reported model usage via `fabric monitor [--window 24h] [--subject <sub|all>]` and `fabric monitor job <Jn>`, and manage agent sessions via `fabric sessions list|inspect|close`.

## Private Service Registry and Read-Only Discovery (Step 13)

Step 13 ([ADR-010](adr/0010-private-service-registry-and-health.md), [controller-step-13.md](plans/controller-step-13.md)) adds owner-managed private services and extends `fabric-mcp` with a 12th strictly read-only tool, `fabric_discover_services`:

- **Owner CLI controls (`services:manage`):** Owners deploy, inspect, stop, restart, and audit private services via `fabric services list [--state HEALTHY]`, `fabric services deploy --name <alias> --profile <id> [--device <WID>] [--cpu <n>] [--memory <mib>] [--restart <never|on-failure|always>] [--key <key>]`, `fabric services inspect <SVn>`, `fabric services stop <SVn> [--key <key>]`, `fabric services start <SVn> [--key <key>]`, and `fabric services events <SVn> [--limit 20]`.
- **Read-only MCP discovery (`services:read` + `delegation.allowed_services`):** `fabric_discover_services` returns only explicitly allowlisted service aliases, profile ID, health state (`HEALTHY`, `UNHEALTHY`, `CRASH_LOOP_BACKOFF`, `STOPPED`, `LOST`), target Worker availability, reserved CPU/RAM, restart count, and safe loopback access hints (`127.0.0.1:<port>` on the Worker host; remote access requires an owner-authorized SSH port-forward or local proxy). It never exposes bearer tokens, host paths, container IDs, raw diagnostics, or unpermitted services.
- **No agent mutation & redacted diagnostics:** Agents cannot deploy, modify, start, or stop services over MCP in v1. Direct HTTP attempts to mutate `/v1/services*` with a delegated token return `403 FORBIDDEN` (`guidance: "do_not_retry"`), `ParseCallers` rejects `services:manage` on delegated identities, and `GET /v1/services*` + `/events` strip operator diagnostics for delegated callers.
- **Private access only:** Access running services strictly over loopback (`127.0.0.1:<port>`) on the Worker host or via an owner-authorized SSH port-forward / local proxy—never public internet ingress.

## Cross-Device Checkpoint Migration and Deterministic Replay/Evaluation (Step 19)

Step 19 ([ADR-015](adr/0015-checkpoint-migration-and-replay-eval.md), [controller-step-19.md](plans/controller-step-19.md)) introduces `OpenAPI v1.9.0`, `checkpoint_version = 2` durable checkpoint migration across heterogeneous Workers, and deterministic zero-side-effect replay & evaluation (`EV<n>`):

- **Opt-in durable migratable checkpoints (`--migratable`):** Submit portable `batch` jobs with `checkpoint_policy.migratable = true` (`fabric run batch <records> --migratable` or `client.BatchRequest{Migratable: true}`). When paused, `checkpoint_version = 2` Workers upload only new content-addressed manifest/segment blobs via fenced `BeginCheckpointUpload` / `WriteCheckpointBlobChunk` RPCs (degrading safely to `LOCAL_ONLY` if upload fails). Non-portable (`portable = false`) or `LOCAL_ONLY` checkpoints stay strictly pinned to their originating device.
- **Pre-accept cross-device restore:** When the originating Worker stays paused/offline and another compatible `v2` Worker (even on a different OS/architecture, e.g., Windows AMD64 -> Oracle Linux ARM64) receives the offer, it downloads and SHA-256-verifies the manifest and every segment record **before** calling `AcceptAttempt` (so transfer/corruption faults decline cleanly without consuming execution attempts) and records `migrated_from_device_id` + `checkpoint.migrate` in the audit trail.
- **Deterministic zero-side-effect replay & evaluation (`POST /v1/replays`, `fabric eval`):** Evaluate immutable recorded `job` (`J<n>`), `session` (`AS<n>`), or `trace` (`tr_<hex>`) histories against candidate routing, delegation, approval, and checkpoint policies via `fabric eval replay (--job|--session|--trace) [--policy <file.json>] [--out eval-report.json]`, or run completely offline fixture regression suites via `fabric eval suite --fixtures <dir> [--policy <file.json>]` (exit `0` on pass, `1` on regression). `side_effects: "disabled"` is enforced at OpenAPI, Go, PostgreSQL `CHECK`, and CLI layers — zero Workers are dispatched, zero `jobs`/`attempts`/`approvals`/`services` rows are mutated, and every `eval-report.json` (`<= 128 KiB`, `redacted: true`) strips secrets, tokens, host credential paths, and raw stdout/stderr.
