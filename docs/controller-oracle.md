# Dedicated Oracle Controller test deployment

Use the files in `deploy/oracle-step4/` for the two-machine CPU test. The Compose project is named `compute-fabric-step4`. It owns its own containers, network, image and PostgreSQL volume. The existing Minecraft project requires no configuration changes.

## Release and startup

On the build machine, use the same source revision for all four programs. Record `git rev-parse HEAD`, `git status --short`, `go version`, and SHA-256 hashes of each program. For the verified Oracle ARM64 and Windows/amd64 hosts, build as follows in PowerShell.

```powershell
$release = Join-Path $env:LOCALAPPDATA 'ComputeFabric/step4'
New-Item -ItemType Directory -Force $release | Out-Null
$env:GOOS = 'linux'; $env:GOARCH = 'arm64'; $env:CGO_ENABLED = '0'
go build -trimpath -buildvcs=true -o "$release/controller" ./cmd/controller
Remove-Item Env:GOOS,Env:GOARCH,Env:CGO_ENABLED
foreach ($name in 'worker','fabric','sum') {
    go build -trimpath -buildvcs=true -o "$release/$name.exe" "./cmd/$name"
}
go build -trimpath -buildvcs=true -o "$release/process.exe" ./tests/helpers/process
Get-FileHash "$release/controller","$release/worker.exe","$release/fabric.exe","$release/sum.exe","$release/process.exe"
```

Create `~/compute-fabric-step4` on the remote host with mode 0700. Upload the Linux Controller and the deployment files, including `.dockerignore`, into that directory. Transfer shell scripts with LF line endings. Compare `sha256sum controller` against the build record. All commands below run in this exact directory as the SSH user.

```sh
cd ~/compute-fabric-step4
sh bootstrap.sh
docker compose pull database
docker compose build controller
docker compose up -d --wait database
docker compose up -d --wait controller
docker compose logs --tail 30 controller
docker compose ps
```

Run bootstrap once. The Controller runs as dedicated unprivileged container UID/GID 10001, with no Linux capabilities, a read-only filesystem and a read-only identity mount. Bootstrap needs `sudo -n chown` for the private files owned by that UID. PostgreSQL runs with its own service identity and stores data in `compute-fabric-step4_postgres-data`. The `fabric` database role is restricted to its own database and has no superuser, role-creation or database-creation privilege. Only the Compose network provides database access. CPU and memory limits bound the two services to 1.25 CPUs and 768 MiB combined. Restart on failure is limited to three attempts.

The TLS signing key, database passwords and caller credentials are generated on the VM. Keep `identity/`, `secrets/`, `controller.env`, and `backups/` outside source control. `.dockerignore` excludes these files from the image build context. The public `ca.pem` can be copied directly to client machines. Docker administrators can access container configuration and mounts, so restrict access to the Docker socket. The certificate covers `127.0.0.1` and `localhost`, the addresses used by clients through SSH.

## Connect a client

Copy the public CA to `$release/ca.pem` via authenticated SSH. Open a dedicated SSH terminal on each authorized client. The SSH account must be allowed local port forwarding. Use the supplied key path privately.

```powershell
ssh -i $key -o ExitOnForwardFailure=yes -N -L 127.0.0.1:18443:127.0.0.1:18443 -L 127.0.0.1:18444:127.0.0.1:18444 ubuntu@51.170.38.26
```

Set `FABRIC_CONTROLLER_URL=https://127.0.0.1:18443`, `FABRIC_GRPC_ADDRESS=127.0.0.1:18444` and `FABRIC_TRUSTED_CA` to the copied CA file. Follow [the Worker and CLI guide](worker-local.md) for isolated state and executable configuration. Use a scoped owner and caller token. The bootstrap creates tokens for `step4-sum`, `step4-fault` and `step5-owner` under `secrets/`. Obtain the relevant token over SSH and keep it private. Issue a one-use enrollment token from the server with `docker compose exec -T controller /controller issue-token OWNER` and pipe it to `worker enroll`. The Worker needs no inbound listener. The host publishes only loopback Controller ports, so callers reach it through SSH without opening new Oracle firewall ports.

The opt-in Windows remote tests use the release binaries and public CA, a private SSH key path and an already-running dedicated deployment. They create fresh Worker identities and temporary state. The fault scenarios close a separate local Worker gRPC tunnel while maintaining an independent administrative SSH path and CLI tunnel. No firewall changes are required.

After the initial Step 4 acceptance, the two temporary test caller credentials were revoked. To repeat the suite, provision fresh scoped credentials for `step4-sum` and `step4-fault`, store their raw tokens in the corresponding private `secrets/` files, add their SHA-256 digests to `identity/callers.json` as described in the local guide, and restart the Controller.

```powershell
$env:FABRIC_STEP4_SSH_KEY = $key
$env:FABRIC_STEP4_RELEASE = $release
go test ./tests/e2e -run '^TestOracleStep4$' -count=1 -v -timeout 8m
```

## Maintenance and recovery

Inspect `docker compose ps` and `docker compose logs --tail 50 controller database` in the dedicated directory. Before any upgrade, stop admission using each Worker’s local stop command, wait for work to finish or expire, and verify saved job state. Save the current Compose file, binary, checksum and immutable Controller image ID/tag. Take a PostgreSQL backup while using the service account's isolated database. For example, from the remote directory:

```sh
umask 077
mkdir -p backups
docker compose exec -T database pg_dump -U postgres -Fc fabric > backups/fabric.dump
docker compose exec -T database createdb -U postgres fabric_restore_check
docker compose exec -T database pg_restore -U postgres --exit-on-error -d fabric_restore_check < backups/fabric.dump
docker compose exec -T database psql -U postgres -d fabric_restore_check -c 'SELECT id, state FROM jobs ORDER BY id;'
docker compose exec -T database dropdb -U postgres fabric_restore_check
```

The isolated restore database has no Controller connected to it. Keep backup access restricted. Once the backup is verified, build the replacement binary from a recorded source revision, give the replacement image a new tag, and recreate only `controller` using `FABRIC_CONTROLLER_IMAGE` and `docker compose up -d --no-deps controller`. Check `docker compose logs controller` and retrieve a known completed job. To roll back, stop admission, restore the previous compatible binary/configuration/image tag, recreate only the Controller and verify lookup. A schema-changing release needs a compatible migration/restore plan before activation. Keep the live database volume and any isolated restored copy separate to avoid duplicate grants.

For a planned shutdown run `docker compose stop controller database` in this directory. Preserve the persistent volume. Remove test Worker registrations with `docker compose exec -T controller /controller revoke-device WID` and revoke test caller access by removing their digest entries from `identity/callers.json` using the host administrator account and restarting the Controller. Keep the `step5-owner` credential for Step 5. Avoid global Docker cleanup or operations on the unrelated project.

## Step 5 upgrade

The GPU-aware Controller uses the same single-purpose Compose project and loopback listeners. Migration 002 adds a nullable GPU UUID to attempt records. A Step 4 Controller cannot open schema version 2. Before deployment, create a private pre-upgrade `pg_dump`, restore it into an isolated database and exercise the migration there. With no live attempts, recreate only the Controller using the new image. The tested backup is `backups/pre-step5.dump` and the previous image is `compute-fabric-step4-controller:step4-baseline`; `backups/controller.pre-step5` contains the old binary. Reverting to the baseline requires restoring the compatible pre-upgrade database after stopping admission and accounting for all later data. Avoid replacing the live database over active or newly submitted work. Preserve the newer database and its history before any authorized rollback. The installed image is `compute-fabric-step4-controller:step5`, also tagged `:local` for consistent Compose recreation. The new [Worker guide](worker-local.md#6-owner-idle-mode-and-gpu-demonstration) describes GPU opt-in and the existing CPU regression command.

## Step 6 upgrade

The cooperative-checkpoint Controller uses the same single-purpose Compose project and loopback listeners. Migration 003 adds `CHECKPOINTING` and `PAUSED` job states, `CHECKPOINTING` and `CHECKPOINTED` attempt states, the `checkpoints` and `job_controls` tables, and checkpoint tracking columns on `jobs` and `attempts`. A Step 5 Controller cannot open schema version 3. Before activation, `backups/pre-step6.dump` and `backups/controller.pre-step6` were captured, migration 2->3 was exercised on an isolated database (`fabric_step6_precheck`), and rollback to schema 2 with `compute-fabric-step4-controller:step5` was exercised on a separate isolated database (`fabric_step6_rollback`). The active image is `compute-fabric-step4-controller:step6`, also tagged `:local`. A scoped `step6-batch` caller (`jobs:submit`, `jobs:read`, `jobs:control`, `devices:read`) is stored privately under `secrets/step6-batch-token` and `identity/callers.json`.

## Step 7 upgrade

The workspace-snapshot and artifact Controller uses the same Compose project (`compute-fabric-step4`) and adds a persistent named Docker volume `artifact-data` mounted at `/artifacts` (owned by container UID/GID `10001:10001`, mode `0700`) with `FABRIC_ARTIFACT_DIR=/artifacts` in `controller.env`. Migration 004 (schema 3->4) adds `blobs`, `snapshots`, `snapshot_blobs`, `upload_sessions`, `upload_session_blobs`, `artifacts`, `artifact_uploads`, `audit_events`, and snapshot/staging tracking columns on `jobs`. A Step 6 Controller cannot open schema version 4. Before activation, `backups/pre-step7.dump`, `backups/controller.pre-step7`, and `backups/compose.yaml.pre-step7` were captured, migration 3->4 was verified on `fabric_step7_precheck`, and rollback to schema 3 with `compute-fabric-step4-controller:step6` was verified on `fabric_step7_rollback`. The active image is `compute-fabric-step4-controller:step7`, also tagged `:local`. A scoped `step7-agent` caller (`jobs:submit`, `jobs:read`, `devices:read`, `workspaces:write`, `workspaces:read`, `artifacts:read`) is provisioned privately under `secrets/step7-agent-token` and `identity/callers.json`. Backups and restores must pair `pg_dump -Fc` with an archive of the `artifact-data` volume and verify consistency using `docker compose exec -T controller /controller verify-storage` (see [agent-client.md](agent-client.md#backup-and-restore-procedure-database--artifact-volume)).

## Step 8 upgrade

The isolated container execution profile Controller uses the exact same Compose project (`compute-fabric-step4`), volumes (`postgres-data`, `artifact-data`), and loopback listeners (`127.0.0.1:18443`, `127.0.0.1:18444`). Migration 005 (schema 4->5) adds nullable `profile_revision` and `image_digest` provenance columns to `attempts`. A Step 7 Controller cannot open schema version 5. Before activation, `backups/pre-step8.dump`, `backups/controller.pre-step8`, and `backups/compose.yaml.pre-step8` were captured with `0` live attempts, migration 4->5 was verified on an isolated restored database (`fabric_step8_precheck`), and rollback to schema 4 with `compute-fabric-step4-controller:step7` was verified on a separate isolated database (`fabric_step8_rollback`), both with `verify-storage` passing and identical job history. The active image is `compute-fabric-step4-controller:step8`, also tagged `:local`. A scoped `step8-agent` caller (`jobs:submit`, `jobs:read`, `devices:read`, `workspaces:write`, `workspaces:read`, `artifacts:read`, `profiles:run`, `allowed_profiles: ["go-test"]`) is stored privately under `secrets/step8-agent-token` and `identity/callers.json`. To restore the previous compatible Step 7 deployment: stop admission on all Workers, stop the Controller, restore `backups/pre-step8.dump` (accounting for any post-upgrade data) and paired artifact volume if needed, restore `backups/controller.pre-step8`, tag `compute-fabric-step4-controller:step7` as `:local`, and recreate only `controller`.

## Step 9 upgrade

The MCP, delegated-identity, cancellation, approval, and audit Controller reuses the same Compose project (`compute-fabric-step4`), volumes (`postgres-data`, `artifact-data`), and loopback listeners. Migration 006 (schema 5->6) adds `CANCELLED` job/attempt states, `CANCEL` control idempotency, `project_alias` on `upload_sessions`/`snapshots`/`jobs`, the `approvals` table and `approval_ids` sequence, cancellation outcome columns on `jobs`, and structured audit correlation columns on `audit_events`. A Step 8 Controller cannot open schema version 6. The Controller now reloads `identity/callers.json` automatically on file updates so credential rotation and revocation apply immediately without restarting the container.

**Verified live upgrade (2026-12-29):** With `0` active attempts and `18` terminal jobs, `backups/pre-step9.dump`, `backups/artifacts-pre-step9.tar.gz`, `backups/controller.pre-step9`, `backups/compose.yaml.pre-step9`, and `backups/callers.json.pre-step9` were captured. Migration `5 -> 6` was verified on an isolated restored database (`fabric_step9_precheck`) and rollback to schema `5` with `compute-fabric-step4-controller:step8` was verified on `fabric_step9_rollback`, both with identical job history and passing `verify-storage` (`19` blobs, `7` snapshots, `9` artifacts). The verified Linux/ARM64 binary (`7995f591…674b5bb`) was built into `compute-fabric-step4-controller:step9` (also tagged `:local`) and activated on schema `6`. Scoped `step9-owner` and `step9-mcp-agent` callers were provisioned under `secrets/` and `identity/callers.json`, and `TestOracleStep9MCPRemoteWorkflow` passed (`65.94 s`, `device=W20`, `J19` -> `J20`). Step 10 subsequently verified real Claude Code (`W21`, `J21`–`J23`, `P3`) and Codex (`W22`, `J24`–`J26`, `P4`) remote workflows and approvals, revoked temporary Workers (`W20`–`W22`) and temporary `step10-*` callers (verified live `HTTP 401` hot-reload revocation), confirmed `verify-storage` (`65` blobs, `15` snapshots, `33` artifacts), and left unrelated services (`project-infinity`) healthy and untouched.

```powershell
$env:FABRIC_STEP4_SSH_KEY = $key
$env:FABRIC_STEP9_RELEASE = "$env:LOCALAPPDATA\ComputeFabric\step9"
go test ./tests/e2e -run '^TestOracleStep9MCPRemoteWorkflow$' -count=1 -v -timeout 8m
```

## Step 12 upgrade

The durable agent sessions, end-to-end monitoring/telemetry, and multi-workload dispatch Controller reuses the same Compose project (`compute-fabric-step4`), volumes (`postgres-data`, `artifact-data`), and loopback listeners (`127.0.0.1:18443`, `127.0.0.1:18444`). Migration `007.sql` (schema `6 -> 7`) adds `agent_sessions`, `agent_session_ids`, `job_telemetry`, `agent_session_usage`, nullable `session_id` / `trace_id` correlation columns on `jobs`, `approvals`, and `audit_events`, and per-attempt timing columns on `attempts`. A Step 9 Controller cannot open schema version `7`.

**Verified live upgrade & separate-host Phase 4 trial (2026-12-30):**
- **Pre-upgrade safety & backups:** Confirmed `0` live attempts and `30` historical terminal jobs (`18 SUCCEEDED`, `9 FAILED`, `3 LOST`). Captured `backups/pre-step12.dump` (`92K`), `backups/artifacts-pre-step12.tar.gz` (`31K`), `backups/controller.pre-step12`, and `backups/callers.json.pre-step12`.
- **Isolated migration & rollback rehearsal:** Restored `backups/pre-step12.dump` into `fabric_step12_precheck` (schema `6 -> 7` via `compute-fabric-step4-controller:step12`, `verify-storage` passed with `84` blobs / `12` snapshots / `36` artifacts, job history diff `IDENTICAL`) and into `fabric_step12_rollback` (schema `6` via `compute-fabric-step4-controller:step9`, `verify-storage` passed, job history diff `IDENTICAL`). Dropped both isolated databases cleanly. **Caveat:** this rehearsal used the `:step12` image built *before* the `CleanupStorage` fix described below. The rebuilt image went live without repeating the rehearsal. Repeat it with the release image built from the recorded Step 12 revision.
- **Activation & FK cleanup fix:** During live startup reconciliation of expired Step 10 snapshots, identified and fixed a latent foreign-key check in `CleanupStorage` so snapshots referenced by historical `approvals` rows (and `CANCELLED` jobs) are handled safely. Rebuilt `controller.step12` (`linux/arm64`, SHA-256 `3f7648ad…bb0be6a`) into `compute-fabric-step4-controller:step12` (also tagged `:local`) and activated on schema `7` (`Controller ready: HTTPS [::]:8443, gRPC [::]:8444`, `verify-storage`: `50` blobs / `8` snapshots / `12` artifacts). This binary came from an uncommitted working tree, so no Git revision is recorded for it.
- **Live Step 11 missing-scope `FORBIDDEN` check:** Confirmed a read-only delegated caller receives `HTTP 403` `{"code":"FORBIDDEN","guidance":"do_not_retry",...}` on `POST /v1/jobs` without container restart.
- **Two-host Oracle ARM64 agent -> Home Windows AMD64 Worker trial:** Ran an agent process on the Oracle ARM64 VM (`instance-20261206-1510`, Ubuntu 22.04.5 LTS ARM64) driving `fabric-mcp-linux-arm64` against `https://127.0.0.1:18443`, while the home Windows AMD64 PC (AMD Radeon Graphics; no NVIDIA CUDA GPU attached) ran temporary Worker `W24` over an outbound SSH tunnel:
  - Phase 1 (Oracle PID `1554834`): Opened `AS1` (`trace_id=tr_d52105d175a8425d`), discovered `W24` (`BATCH_WORKER_READY`) and accurately reported GPU discovery `blocked` (`NO_COMPATIBLE_WORKER`), submitted 10,000-record `batch` job `J31` under `AS1`, verified optimistic locking (`v1 -> v2`, stale `v1` -> `409 STATE_CONFLICT`), triggered a mid-run **manual** pause through the Controller (not owner activity on the home PC), with cooperative checkpoint `A32` -> `PAUSED`, `C2` `3600/10000` records, `checkpoint=109ms`, then exited and wiped `/tmp/s12-agent/state`.
  - Phase 2 (Restarted Oracle PID `1554894`, empty local state): Recovered `AS1` (`v2`) and `J31` (`PAUSED`, `C2 3600/10000`) directly from the Controller, **manually** resumed `J31` with a resume request (not an automatic owner-idle resume), and `W24` ran it as `A33`, verified 10,000-record completion (`output_digest=212d800d…9aba60`, `runtime=17171ms`, `queue=588ms`, `checkpoint=109ms`), recorded caller-reported usage (`caller_reported=true`), closed `AS1`, and verified all 9 correlated audit events sharing `tr_d52105d175a8425d` via `fabric monitor` and `fabric monitor job J31`. That Controller build still shared one session trace across MCP calls. Since the review fixes, `fabric-mcp` uses a fresh trace per tool call, and job timelines select events by job linkage. The owner-activity pause followed by automatic re-claim is covered only by the local PostgreSQL integration test, where gRPC calls simulate the Worker; it was not exercised on Oracle.
- **Final release redeploy & verified rehearsal (commit `55c3b5fc6dc46f5e6b95c13d4a573faead0f51cf`):** After applying all Step 12 review fixes (session least privilege, 20-session active cap & retention purge, transition telemetry, per-job timeline linkage, Controller JSON request logs on stderr, and startup index repair), rebuilt the full release from `55c3b5f` (`controller` `linux/arm64` SHA-256 `2f2509dc3f6df7f3a7760a6e348971da3a26b6b2ccdea4b23653125b5a0111f3`, Docker image `compute-fabric-step4-controller:step12` / `:local` `sha256:cec0af1b5cc0f48b24d7836f2b7231b417d6d284b4b9cff996e2b09f1d3635a7`). Repeated both isolated rehearsals (`fabric_step12_recheck` `6 -> 7` and `fabric_step12_rollback_recheck` `:step9` schema `6`) against an isolated restore of paired `backups/pre-step12.dump` + `backups/artifacts-pre-step12.tar.gz` (`30` jobs `IDENTICAL`, `verify-storage` `{"blobs_verified":84,"snapshots_verified":12,"artifacts_verified":36}`), then activated live `:step12` on schema `7`, verified auto-creation of `idx_agent_sessions_active_expiry` and `idx_audit_events_owner_resource`, confirmed `0` active attempts, `verify-storage` (`{"blobs_verified":50,"snapshots_verified":8,"artifacts_verified":12}`), and `project-infinity` healthy.
- **Post-trial cleanup:** Stopped `W24` via local `worker stop`, revoked `W24` on Controller, removed temporary `step12-*` callers via live hot-reload with verified `HTTP 401` (zero restart), confirmed `0` active attempts and passing `verify-storage`, and verified unrelated container `project-infinity` remained `Up 4 days (healthy)` and untouched. Physical NVIDIA CUDA execution and VRAM-release timing remain tracked on [Step 5](plans/controller-step-5.md).

## Step 13 upgrade

The private service registry, health checks, and lifecycle isolation Controller reuses the same Compose project (`compute-fabric-step4`), volumes (`postgres-data`, `artifact-data`), and loopback listeners (`127.0.0.1:18443`, `127.0.0.1:18444`). Migration `008.sql` (schema `7 -> 8`) adds `service_ids`, `service_instance_ids`, `services`, `service_instances`, `service_health_events`, and `service_controls`, plus partial unique indexes preventing duplicate live placements or port collisions on the same Worker. A Step 12 Controller cannot open schema version `8`.

**Verified live upgrade & remote private-service verification (2026-12-30):**
- **Pre-upgrade safety & paired backups:** Confirmed `0` live attempts and `31` historical terminal jobs (`19 SUCCEEDED`, `9 FAILED`, `3 LOST`) on schema `7`. Captured `backups/pre-step13.dump` (`107K`), `backups/artifacts-pre-step13.tar.gz` (`27K`), `backups/controller.pre-step13`, `backups/callers.json.pre-step13` (`2128` bytes), and `backups/compose.yaml.pre-step13` (previous `:step12` image `sha256:cec0af1b5cc0f48b24d7836f2b7231b417d6d284b4b9cff996e2b09f1d3635a7`).
- **Release builds (clean commits):**
  - Initial Step 13 release built from `6c4746da6990ddba956997e4ebb1c58db42f0f75` (`go1.27.5 windows/amd64`): `controller` (`linux/arm64`) `b3f29ce8…a51546`, `worker` (`linux/arm64`) `dcf6f4c3…18caaa`, `fabric` (`linux/arm64`) `cd0825ce…6bf62`, `fabric-mcp` (`linux/arm64`) `d088d3c5…8ba74c`, `service_demo` (`linux/arm64`) `b2b27420…07c9d`, `sum` (`linux/arm64`) `9f941d56…eceb09`.
  - Follow-up dedicated service-only Worker fix (`selectServicePlacement` using configured `MaxServiceCpu`/`MaxServiceMemoryMib` when `runner_other.go` reports `0` job-runner resources) committed as `1deca31318e9f6ba60f7bba4f71a3f13a6ce352f`; live Controller rebuilt from `1deca31`: `controller` (`linux/arm64`) SHA-256 `65615f1ec8d6ae0e2329c35d0a46674b0e95b03924f7cc3180a88e77252a50cc`, Docker image `compute-fabric-step4-controller:step13` / `:local` `sha256:c2abc5cc906882ca3c3cf0326ce6ebc15b51b10b50ef91d8c4460c16b4526e0a`.
- **Isolated paired-artifact migration & rollback rehearsal:** Restored `backups/pre-step13.dump` + `backups/artifacts-pre-step13.tar.gz` into `fabric_step13_precheck` (schema `7 -> 8` via `:step13` `6c4746d`, `verify-storage` `{"blobs_verified":50,"snapshots_verified":8,"artifacts_verified":12}`, `31` jobs `IDENTICAL`) and into `fabric_step13_rollback` (schema `7` via `:step12`, `verify-storage` `{"blobs_verified":50,"snapshots_verified":8,"artifacts_verified":12}`, `31` jobs `IDENTICAL`). Dropped both isolated databases and temporary artifact directories cleanly.
- **Live `:step13` activation & hardened ARM64 Docker private-service acceptance (`W27`, `SV1`/`SI1`):**
  - Activated `:step13` (`1deca31`) on schema `8` (`Controller ready: HTTPS [::]:8443, gRPC [::]:8444`, `verify-storage`: `50` blobs / `8` snapshots / `12` artifacts).
  - Provisioned temporary `step13-owner` (`services:manage`, `services:read`) and delegated `step13-agent` (`services:read`, `allowed_services: ["oracle-demo-api"]`) via hot-reloaded `identity/callers.json` (zero restart).
  - Enrolled temporary `linux/arm64` Worker `W27` (`FABRIC_SERVICE_POLICY=ALWAYS_ON`, `FABRIC_SERVICE_DEMO_IMAGE=sha256:fef92993…dca742`, local bearer token file), deployed `SV1` (`oracle-demo-api`, `service-demo v1`, `1 CPU`, `64 MiB RAM`, `restart=always`), observed `PENDING -> STARTING -> HEALTHY` (`HTTP 200`, `1 ms`).
  - Verified live hardening (`USER=65532:65532`, `READONLY=true`, `CAPDROP=[ALL]`, `SECOPT=[no-new-privileges:true]`, `RESTART=no`), strict loopback-only bind (`127.0.0.1:19100`), unauthenticated `/status` -> `401`, bearer-authenticated `/status` & `/echo` -> `200`, and `/v1/devices` reporting `reserved_service_cpu_cores=1`, `reserved_service_memory_mib=64`.
  - Forcibly ran `docker kill` on container `0e814334cf0c` (`exit=137`) and observed bounded 1 s backoff restart back to `HEALTHY` (`restarts=1`) in 4 s (`15:54:04Z -> 15:54:08Z`) with full `service_health_events` trail.
  - Verified `fabric-mcp` over stdio exposes `12` tools including read-only `fabric_discover_services` (safe allowlisted output only; zero secrets/container IDs) and confirmed direct delegated HTTP mutation `POST /v1/services` returns `403 FORBIDDEN` (`guidance: "do_not_retry"`).
  - Executed local `worker stop`: verified `0` residual service containers immediately and Controller recorded `STOPPED` (`emergency stop terminated local service`).
- **Final review-fix release redeploy & verified rehearsal (commit `9bcd614bf17a2f1ad908a28085e876636430e813`):** After applying all Step 13 review fixes (`C1–C2`, `M1–M8`, and minor hardening: `worker stop` direct service container sweep, non-blocking stop-watcher goroutine, revocation teardown without deadlock, truthful `confirmed_stopped`, `dispatched_at` stop guard, dedicated ICC-disabled service bridge, fail-closed service auth, delegated diagnostic redaction, and `LOST -> STOPPED` resolution), rebuilt the `linux/arm64` release from `9bcd614` (`controller` SHA-256 `07f40365006c88b369a963f122227a03f6fa11403948727120c2964d4f45da55`, Docker image `compute-fabric-step4-controller:step13` / `:local` `sha256:73ed60356013deed45b12cead3435311d5be51420373ad4304f6e3a870aa2766`; `service_demo` `d307fc45…d878dbb`, image `sha256:4b7d78a8…5f6f98f3`). Repeated both isolated paired-artifact rehearsals (`fabric_step13_recheck` `7 -> 8` and `fabric_step13_rollback_recheck` `:step12` schema `7`, both `31` jobs `IDENTICAL` and `verify-storage` `{"blobs_verified":50,"snapshots_verified":8,"artifacts_verified":12}`), then activated live `:step13` on schema `8`, verified startup auto-repair of `service_instances.dispatched_at` (`t`), `0` live attempts, passing `verify-storage` (`50`/`8`/`12`), and unrelated `project-infinity` healthy (`Up 4 days (healthy)`).
- **Post-trial cleanup:** Revoked temporary Workers (`W25`–`W27`), restored `backups/callers.json.pre-step13` with live hot-reload verified (`HTTP 401` for both temporary tokens, zero restart), removed temporary `/tmp/s13-*` files, confirmed `0` residual `com.computefabric.kind=service` containers, `0` live attempts, passing `verify-storage` (`50`/`8`/`12`), and unrelated `project-infinity` healthy and untouched.
