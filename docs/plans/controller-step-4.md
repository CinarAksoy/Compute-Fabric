# Step 4 · Run the CPU workflow across two machines

**Status — Remote acceptance passed on 2026-12-28.** [Step 3](controller-step-3.md) recorded local execution and recovery on Windows. The two-machine CPU workflow and all remote failure scenarios passed using the [v1 contract](../contracts/controller-v1.md). A third physical client and physical sleep/resume remain outstanding. See the [Oracle deployment guide](../controller-oracle.md).

**First milestone.** Run the Controller and durable PostgreSQL on an Oracle Linux host. Enroll the home Windows Worker over an outbound connection. Submit `fabric run sum 1 100` and retrieve `5050` after the Worker stops and the Controller restarts.

The minimum topology uses two hosts. The CLI can share the Windows host for the first check. Repeat submission from the laptop for the intended three-device workflow and record which topology each run used.

## 4.1 Verify the target and prepare a release

- [x] Record host OS, CPU architecture, memory, disk, clock synchronization, existing services, occupied ports, and the private network route from each client. Check the actual host before choosing Linux arm64 or amd64. Reserve capacity for existing workloads.
- [x] Produce a Linux Controller binary and Windows CLI, Worker, and sum binaries from the same recorded source revision. Record Go version, build options, and checksums. Include any local source changes in the build record.
- [x] Prepare a deployment guide under `docs/` and versioned service configuration under `deploy/`. Include configuration paths, service user, log access, upgrade steps, and rollback. Keep live credentials outside Git.

**Exit check.** Verify checksums and start the Controller against a disposable Linux database. Confirm incompatible settings fail before either listener accepts traffic.

## 4.2 Deploy the Controller and establish trust

- [x] Provision a dedicated database and restricted database account on persistent storage. Limit PostgreSQL access to the Controller host. Exercise backup and restore in an isolated database before using real job history.
- [x] Adapt the [local setup](../controller-local.md) for the remote host. Issue a server certificate covering the actual DNS name or IP clients use. Keep the signing key on the Controller and distribute the public trust anchor separately.
- [x] Bind HTTPS and mutual-TLS gRPC to reachable private addresses. Restrict network access to the intended clients. Keep SSH and administrative recovery available during testing. Verify certificate names on both listeners.
- [x] Run the service under a dedicated account with bounded restart behavior. Verify restart, database connectivity, log redaction, and recovery before accepting work. Test missing credentials and an untrusted client certificate.

**Exit check.** An authorized CLI can list devices remotely. Invalid credentials fail. Verify the database stays private and the Worker needs no inbound port.

## 4.3 Prove the remote sum

- [x] Follow the [Worker guide](../worker-local.md) with the remote HTTPS URL, gRPC address, and trusted CA. Use fresh test state and a dedicated owner. Issue a one-use token, enroll, restart, and verify the same fresh, ready device ID.
- [x] Run `fabric devices`, submit `fabric run sum 1 100`, and query `fabric job <id>` with the returned ID. Correlate the attempt with a single Worker launch. Record exit code zero, `SUCCEEDED`, and stdout `5050`.
- [x] Stop the Worker and restart the Controller. Retrieve the saved result. Replay the original submission key with `fabric retry <key>` and verify the original job ID. Check that database restore in isolation preserves completed jobs.
- [x] Time enrollment and first remote completion from a documented prerequisites-ready starting point. Compare with the roadmap targets of under five and ten minutes respectively.

**Exit check.** Record the remote half of `LocalAndRemoteSum` with the topology, build identifiers, job and attempt IDs, result, and timings.

## 4.4 Test failure while a real process is running

Use a separate test Worker and owner with the existing [long-running fixture](../../tests/helpers/process/main.go) mapped only in its isolated test configuration. Confirm the parent and descendant are running and a renewal succeeded. Interrupt only the test Worker's path to the Controller, with a timed restore and independent administrative access. Keep the Controller running during partition tests.

| Scenario | Trigger | Required observations |
| --- | --- | --- |
| `LostWorkerDefault` | Block the Worker connection through lease expiry with default retries | The local process tree exits by its last safe deadline. PostgreSQL records `LOST`, releases the slot, and rejects a stale report. No replacement attempt starts. |
| `OwnerLocalStopOffline` | Partition the Worker and invoke local stop | Admission blocks immediately and both processes exit. Restore contact before expiry for a confirmed `LOCAL_STOP` result and `FAILED` job. Repeat through expiry for `LOST`. |
| `RevokeDeviceDuringLease` | Revoke the test device while connected and running | The Worker stops on authorization denial. The reservation lasts until expiry. The old identity cannot reconnect successfully. Replace it with a fresh enrollment. |

For each run capture the last grant, local monotonic deadline, observed process exits, authoritative database expiry, final state, and successful cleanup. Compare elapsed times on the same host. Record any missing evidence explicitly. Restore connectivity, remove the test mapping, and rerun the real sum.

## 4.5 Close the deployment test

- [ ] Repeat physical Windows sleep/resume with a disposable long job in an agreed test window. Confirm expired work is cleaned up before readiness. Track this platform check separately if physical access is unavailable.
- [x] Rehearse rollback by stopping admission, draining work, restoring the previous compatible service configuration and binary, and verifying lookup. Isolate restored database copies from live Workers to prevent duplicate grants.
- [x] Record the four remote scenarios, failures, timings, and cleanup in this plan. Revoke temporary credentials, check for residual processes and network rules, and document the final service state.

**Completion.** All four remote scenarios have observed results matching the contract. Carry unresolved platform checks into [Step 5](controller-step-5.md). A failed owner-stop or lease test blocks enabling unattended GPU work on that platform.

## Verification record — 2026-12-28

### Deployment and build

- Oracle `instance-20261206-1510`, Ubuntu 22.04.5 LTS, kernel 6.8.0-1071-oracle, ARM64, four CPUs, 23 GiB RAM (6.6 GiB available before deployment), 45 GiB filesystem (31 GiB available), synchronized NTP clock. SSH key authentication and known host verification succeeded. The VM private address was `10.0.0.167`; the Windows client `Cinar` (Windows 11 Pro build 26300, amd64, Wi-Fi `192.168.1.105`) reached the VM over authenticated SSH to `<oracle-host>`. The Worker and CLI both used local SSH-forwarded loopback endpoints. A second physical CLI client was unavailable.
- The existing Minecraft container `project-infinity` stayed healthy, ID `7d33caa9d5f3`, start time `2026-12-25T21:23:42.065063464Z`, restart count zero. Its port 25565 and Compose project were untouched. The dedicated Compose project owns its database volume and network. Controller and database limits are 256/512 MiB and 0.50/0.75 CPUs. Docker 29.10.1 and Compose v5.8.1 were recorded. PostgreSQL 17 Alpine image digest `sha256:84962f84a57fd2e6333de040999ad81cb6497e10bbf428579955fec06c5db325`.
- Source revision `5547ef1327a5d9d4e429ed876244910eecba6399`, Go 1.27.5, `-trimpath -buildvcs=true`, Linux arm64 with CGO disabled and Windows amd64. Application source was unchanged from that revision; the roadmap, Step 4/5 plans and deployment assets were local changes. SHA-256 of the uploaded Linux program matched the local build. Build manifest and full test output are under `%LOCALAPPDATA%\ComputeFabric\step4`.

| Program | SHA-256 |
| --- | --- |
| Controller | `dfe3419cda057e0186e48fb517492e2196b017cb39e94790952a3a4b9cd3b27e` |
| Worker | `0e89b5cb1722e57d6992c569090fd9cfdb0edbbe2a7ca0b8fdc4c464c3a39b33` |
| CLI | `72c98238bcaf198ac7fb4fa820e7dc8c6dba3dfa3d2e5ee1bf586dbe616086b5` |
| Sum | `66cadeb1732ef8cf8e4bae87cc9e59c39d0b56ef0217dc1b844b62d62cdbb642` |
| Long-process fixture | `9a3380ed01655efa20abd3098ccea6ab03a23dcd5811ab5635ca3dba60ef66be` |

The Controller runs under UID/GID 10001, with a persistent restricted database role. Missing TLS key configuration failed at startup. During initial configuration an incompatible file owner caused startup to fail closed; the dedicated container UID and private mount ownership corrected it. The server certificate covers `127.0.0.1` and `localhost`; HTTPS authorization, valid Worker mTLS, untrusted/missing client certificates, missing and invalid bearer credentials were exercised. Published ports are only host `127.0.0.1:18443` and `127.0.0.1:18444`. Direct public TCP connections to 18443, 18444 and 5432 timed out. No PostgreSQL port is published. Controller logs were checked against all generated credentials and private-key markers and contained none.

### Remote scenario results

`TestOracleStep4` in `tests/e2e/oracle_windows_test.go` passed all six subtests in 206.381 seconds. An initial test-harness assertion mishandled combined CLI stdout/stderr after a successful J1 replay; correcting the assertion and JSON log parsing allowed the complete rerun. The Worker and Controller binaries were unchanged during that correction.

| Trial | Job / attempt / Worker | Last safe duration after renewal | Observed process tree exit after trigger | Final database state |
| --- | --- | ---: | ---: | --- |
| Remote sum | J2 / A2 / W2 | — | — | SUCCEEDED, exit 0, stdout `5050` |
| Lost Worker | J3 / A3 / W3 | 24.781 s | 23.695 s | LOST, slot released; stale report rejected |
| Offline local stop, restore before expiry | J4 / A4 / W4 | 24.797 s | 0.150 s | FAILED, confirmed LOCAL_STOP |
| Offline local stop, restore after expiry | J5 / A5 / W5 | 24.797 s | 0.150 s | LOST, slot released; stale report rejected |
| Revoke during lease | J6 / A6 / W6 | 24.750 s | 1.757 s | LOST, slot released; old identity denied; replacement W7 ready |
| Real sum after faults | J7 / A7 / W8 | — | — | SUCCEEDED, exit 0, stdout `5050` |

All fault runs verified a live parent and descendant, a committed renewal, observed Windows process-handle exit and exactly one execution charge. The test's monotonic elapsed observations from renewal to exit were respectively 23.776 s, 0.235 s, 0.237 s and 1.843 s, within the logged local safe durations. Absolute monotonic timer values are internal to the Worker; the duration and same-host elapsed observations are recorded instead. Authoritative database expiry timestamps (UTC) were `14:03:29.674366`, `14:04:22.134165`, `14:04:43.474977`, and `14:05:33.175986`. The independent CLI and administrative paths remained connected; individual Worker SSH forwarding processes were interrupted and restored without firewall changes. The owner-stop marker triggered cleanup locally while the Worker path was down. No replacement attempt was created for the default retry jobs. Enrollment-to-ready from prepared binaries, certificate, tunnels and caller credentials took 2.319 s; first J2 completion from submission took 1.455 s. Both met roadmap targets. After Worker stop and Controller restart the saved J2 lookup and replay returned the same job and result.

### Recovery and final service state

- Restored the empty database before job execution and restored the completed database into a separate database after the tests. Compared all seven job states, attempt IDs, execution charges and raw result hashes; every row matched. The isolated restore was dropped after verification. The private dump is `~/compute-fabric-step4/backups/step4-completed.dump`.
- With no active attempts or Workers, tagged the baseline image `compute-fabric-step4-controller:step4-baseline` and saved the compatible binary/configuration. Rehearsed a distinct candidate image with the same application binary and changed restart configuration, restored the original image/configuration, and confirmed identical J2 lookup. This exercised deployment rollback without claiming a schema-changing version rollback.
- Revoked W1–W8, removed the two temporary Step 4 caller digests and token files, confirmed HTTP 401 against both revoked tokens and zero unused, live Step 4 enrollment tokens. Preserved the scoped Step 5 caller (HTTP 200). Checked for residual release processes and test SSH forwarding processes; none remained. The dedicated database and Controller remain running; there are zero live attempts. No new firewall rules were installed.
- Physical Windows sleep/resume and the separate laptop-to-home-PC-to-Oracle trial remain pending. On this Windows client, GPU discovery found AMD Radeon integrated graphics and no `nvidia-smi`; NVIDIA hardware acceptance will be tracked separately in Step 5 per the user's direction.
- `go build ./...`, `go vet ./...`, `go test ./...`, Step 1 contract validation (20 HTTP examples and 13 protobuf examples), and `git diff --check` passed. The local default test run had no configured PostgreSQL test URL; the dedicated Oracle suite exercised real PostgreSQL remotely. Step 5 will run the infrastructure-backed regression suite again.
