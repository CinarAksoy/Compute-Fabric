# Step 5 · Owner priority and GPU scheduling

**Status — Implemented; software, PostgreSQL, Windows CPU runtime and Oracle CPU workflow verified on 2026-12-28.** This begins the intelligent compute phase of the [roadmap](../roadmap.md). The available Windows host has AMD Radeon graphics and no NVIDIA CUDA driver. The owner directed implementation and available-machine testing to proceed, with actual NVIDIA execution and physical platform acceptance recorded separately. The [Step 4 Controller](controller-step-4.md) has been safely upgraded to schema 2. Physical GPU execution, measured VRAM release, physical input preemption and sleep/resume remain pending.

**First milestone.** With idle-only policy enabled, returning to the PC blocks new CPU work within two seconds even when the Controller is unreachable. Prove this locally before adding GPU scheduling. The final demo runs a bounded GPU job while idle and returns the GPU to its owner on activity.

## 5.1 Define local policy and resource rules

- [x] Write a [decision record](../adr/0003-owner-idle-and-gpu-placement.md) for opt-in idle-only mode. Preserve the existing CPU workflow on Workers with that mode disabled. Define idle threshold, cooldown, owner stop, resource reserves, and a bounded grace period. Use five minutes idle as a configurable example.
- [x] Specify how active sessions, locked screens, multiple users, disconnected sessions, missing signals, and resume from sleep affect admission. Default to blocked when required signals are uncertain. A manual stop takes precedence over automatic idle recovery.
- [x] Define preemption in terms of the current [job contract](../contracts/controller-v1.md). Before attempted launch, use a confirmed decline. After launch, stop and confirm exit before reporting `LOCAL_STOP` under a valid lease. An uncertain outcome follows lease expiry. Preserve the configured retry budget.

**Exit check.** A policy table covers active, idle, blocked, disconnected, and running states. Include what happens if the owner returns between offer acceptance and launch.

## 5.2 Enforce owner priority on CPU work

- [x] Add a Windows activity adapter in `internal/telemetry/` reporting elapsed idle time and signal validity. Exclude key contents, screenshots, and application text. Verify the signal comes from the owner's interactive session.
- [x] Extend `internal/policy/` and `internal/worker/` to check activity before claiming, accepting, and launching. Watch for activity throughout execution independently of heartbeat and network requests. Push availability changes promptly.
- [x] Reuse the Step 3 watchdog and process-tree cleanup. Block admission immediately on activity. Stop at the first applicable sampled authority, owner or runtime condition. Wait for confirmed cleanup and a fresh idle interval before returning to ready.
- [x] Use deterministic clock tests for threshold equality, flapping, missing signals, and an input event racing launch. Test simulated owner input during a real long-running Windows process tree, including simulated disconnection.
- [ ] Repeat timed physical input during a long-running job, including during a real Worker-only network partition.

**Exit check.** Record input-to-local-block latency for every trial and the maximum. Require at most two seconds. Record process exit separately. Confirm stale Controller readiness cannot override a local block.

## 5.3 Discover the GPU and extend the contract

- [x] Prototype local NVIDIA discovery using the platform adapter proposed in the [architecture](../architecture.md). Record stable device identity, runtime compatibility, total and available VRAM, sample age, and availability of per-process memory measurements. Exercise missing driver, stale samples, and a CPU-only host. The physical NVIDIA discovery path is awaiting hardware.
- [x] Specify versioned GPU capabilities, job requirements, device selection, and output in the HTTP and Worker schemas. Define units, bounds, unknown values, and error responses. Start with one GPU per job and the existing single Worker slot.
- [x] Plan compatibility before changing stored requests. A legacy Worker must never receive a GPU job whose constraints it cannot interpret. Preserve existing CPU request normalization, idempotency fingerprints, and stored results across upgrades.
- [x] Regenerate bindings, extend schema examples and validation, and add a migration only where storage changes require one. Test old CLI, old Worker, and new Controller combinations against a populated database.

**Exit check.** Existing CPU submissions replay with their original IDs. GPU work stays queued when all devices lack compatible, fresh capacity. A missing GPU can still permit eligible CPU work under local policy.

## 5.4 Schedule and run a bounded GPU job

- [x] Update `internal/scheduler/`, `internal/store/`, and local matching together. Check owner, policy, platform, supported command, runtime, available RAM, and VRAM after reserves. Preserve numeric oldest-eligible ordering, leases, fencing, and the single slot.
- [x] Recheck the selected GPU and memory locally immediately before launch. Reject a stale offer safely if another application has consumed the available VRAM. Exercise the race with two competing jobs using simulated GPU capacity.
- [x] Add a trusted, locally installed GPU demo command with bounded inputs and a deterministic result. Have it identify the selected device and produce a checksum independently verifiable on CPU. Keep the existing CPU `sum` command available. Actual CUDA kernel and VRAM behavior await NVIDIA hardware.
- [x] Extend CLI discovery, submission, and lookup to show requirements, selected GPU, result, and interruption reason. Preserve explicit submission replay and existing caller permissions.

**Exit check.** Verify the result and actual GPU use on the target hardware. Insufficient VRAM, missing support, and incompatible runtime cases must produce zero launches on the ineligible device.

## 5.5 Measure release and prove the remote workflow

| Trial | Evidence to record |
| --- | --- |
| Idle to GPU execution | Baseline VRAM, admission time, selected device, process ID, observed GPU workload and verified result |
| Owner returns while running | Physical input time, admission-block latency, process-tree exit, and time until the workload releases VRAM |
| Owner returns during a network partition | Local stop and memory release independent of Controller availability, then the reconciled attempt state |
| Sleep, wake, and rapid activity changes | Cleanup before readiness, cooldown behavior, and absence of duplicate launches |
| Oracle Controller and home Worker | Remote submission, result retrieval, and successful CPU regression after GPU release |

Measure the two-second admission target separately from the configured memory-release grace period. Define a baseline tolerance and sampling interval before the run. Use per-process evidence where available. If unrelated GPU usage obscures release, record an inconclusive measurement and repeat under controlled conditions.

- [x] Run the Step 1 contract validator, Go build, tests, vet, PostgreSQL integration suite, Windows runtime tests, and available remote CPU scenarios. Record hardware, driver, policy settings, test counts, and measured results.
- [x] Document the verified platform matrix, default behavior, owner controls, and recovery procedure. Keep simulated signal tests, real input measurements, and remote trials identifiable.
- [ ] Run physical NVIDIA workload and memory-release trials, including network partition and sleep/resume, on the intended device. The separate third-device submission from Step 4 also remains pending.

**Completion.** Prove owner-first admission, compatible GPU placement, and measured resource release. A subsequent idle interval allows eligible queued work. Step 6 adds cooperative checkpoints, verified progress, and resume under a new attempt. Its acceptance test processes 10,000 records and checks for missing and duplicate records after interruption.

## Verification record — 2026-12-28

### 5.1–5.2: owner policy and local enforcement

- Windows 11 Pro build 26300, amd64, active console session 2. The actual Windows activity probe returned valid samples with 63 ms and 187 ms elapsed since last input. No keyboard contents or screen content were collected. The full continuous idle interval is checked using the sleep-inclusive clock. Policy defaults to disabled, requires explicit opt-in, uses a 100 ms sampler, blocks on samples 500 ms old, has a two-second recovery cooldown and reserves 512 MiB RAM and one CPU when more than one CPU is available. The test thresholds were one and three seconds to make the trials bounded.
- `TestIdleGateThresholdGapAndFlapping` checked exact threshold equality, invalid signal, rapid activity, stale samples and a simulated sleep-like gap. `TestOwnerInputRacingAcceptanceDeclines` exercised a simulated input event at acceptance and confirmed no process launch; `TestActivityBetweenCreationAndResume` checked the real suspended Windows process guard and confirmed the fixture code did not execute. Existing Step 3 replay, lease, timeout and emergency stop tests passed.
- `TestOwnerInputStopsOfflineTree` used a simulated activity timestamp and simulated unavailable Controller RPC with real Windows parent/descendant processes. Three observed runs (including independent review) measured local-block / confirmed process-tree exit at 47/79 ms, 62/78 ms, and 94/109 ms respectively. The maximum local block was 94 ms, below two seconds; measured process exit was separate. The Worker reconciled `LOCAL_STOP` with `OWNER_ACTIVITY`, preserved the retry policy, and ignored stale announced readiness. These are simulated signal/transport measurements, not physical input latency or real GPU memory release.
- Actual passive remote idle admission later succeeded on the real Windows console (see J9 below). A deliberate timed physical keyboard/mouse trial while running and while the actual network is partitioned remains outstanding; no input was injected.

### 5.3–5.4: contract and GPU-placement evidence

- Actual hardware discovery on this client found AMD Radeon integrated graphics and no `nvidia-smi` or compatible NVIDIA device. `ProbeNVIDIA` reported zero devices. Running the built GPU demo directly with illustrative inputs failed safely with `NVIDIA driver function cuInit unavailable`, exit code 1. There was no GPU kernel or VRAM allocation. The Windows NVML adapter uses CUDA device UUID enumeration, memory and compute capability queries, and a conservative per-process measurement flag. Queries run independently so a slow or unavailable driver cannot delay the owner watchdog. Vendor API references were used for [NVML device queries](https://docs.nvidia.com/deploy/nvml-api/latest/api/group__nvmlDeviceQueries.html) and [CUDA device management](https://docs.nvidia.com/cuda/archive/12.1.1/cuda-driver-api/group__CUDA__DEVICE.html).
- Protobuf bindings regenerated with libprotoc 31.1, preserving CPU field numbers. The normalized CPU representation omits the GPU object. The additive version 1 capability/requirement, exact selected GPU UUID, claim version, optional owner-activity reason and migration 002 are documented in the [wire contract](../contracts/controller-v1.md#8-step-5-additive-gpu-contract). The GPU offer's UUID remains stable through offer replay and acceptance. Legacy claim requests cannot obtain GPU offers even if a previously advertised GPU heartbeat is fresh.
- `TestGPUPlacementReplayAndLegacyClaims` on real PostgreSQL exercised the oldest of two GPU jobs, a later eligible CPU job, missing/stale/insufficient GPU capacity, invalid runtime and requirement versions, legacy claims, exact UUID binding across heartbeat changes, wrong/absent selected GPU acceptance rejection, confirmed decline/refund, single slot, persisted selection, result and replay after restart. GPU result/capability data were test fixtures, rather than actual hardware. `TestGPUCapacityChangesAfterAccept` changed the simulated free VRAM before the runner launch guard and confirmed zero fixture launches. `TestGPUInventoryStaleAndMissing` checked expired and absent samples. `TestGPUChecksumAndBounds` checked the independent CPU reference and valid/invalid arguments. The bounded PTX command compiled on the available Windows machine; executing its PTX on NVIDIA hardware remains pending.
- `TestGPUStorageUpgradePreservesCPUHistory` migrated a populated v1-layout database and verified identical saved CPU job lookup and original ID replay. `TestStep5LegacyClientAndWorker` ran the actual recorded Step 4 Windows CLI and Worker binaries against the new Controller and populated database; legacy replay returned J1 and legacy execution produced J2 with `5050`. Real legacy binaries, not regenerated protocol mocks, were used.

### 5.5: build, tests and Oracle deployment

- Source revision `5547ef1327a5d9d4e429ed876244910eecba6399` plus the uncommitted Step 5 changes. Go 1.27.5, `-trimpath -buildvcs=true`; Linux arm64 CGO disabled, Windows amd64. Release files and build manifest were stored outside Git under `%LOCALAPPDATA%\ComputeFabric\step5`. Controller SHA-256 `4dc1ce0d3c02a0b734bfb93c2286742bbd2a7c0d67c90979f31cc391438fa4e1`; uploaded checksum matched. Worker SHA-256 `b86f4b12e0bbd5e1674d49a8d99f6294b387dbd3bf245ff6f9c28f6b9570693d`; CLI `993b15bbf477d12f1bc5bff072f4aa3d7ae7a16e933de9e67594b9665b44e2fe`; GPU demo `4ae5ad681ec5f5792ea3545503a3f2be78dfdcae1026e1c4c33e7ceff6b29928`.
- The Windows full suite used a separate PostgreSQL 17.5 test instance on loopback port 55489 and `go test ./... -count=1 -v`, including actual legacy release paths. 58 PASS entries (30 integration cases, 5 Windows e2e cases, other unit/fault tests and subtests) and one expected skip for the separately gated Step 4 remote test. The full e2e package took 264.226 s and integration 21.659 s. `go build ./...`, `go vet ./...`, and the contract validator passed. The validator parsed 23 HTTP examples and 18 protobuf examples, checked all six RPCs, and cross-checked the GPU capability, claim version, UUID, job spec, and CPU-verified checksum. Logs are outside Git in `%LOCALAPPDATA%\ComputeFabric\step5-go-test.log` and the release directory.
- Oracle: created `~/compute-fabric-step4/backups/pre-step5.dump`, restored it into the isolated `fabric_step5_precheck` database, used the exact upgraded image to run migration 002 on that restored database, and verified identical old job/attempt states, spec fingerprints and result hashes. Dropped only that explicitly isolated restore. Recreated only the dedicated Controller after confirming zero live attempts; the real schema advanced from 1 to 2 and all seven old records still matched the before-upgrade SQL snapshot. The prior image and binary remain backed up as `compute-fabric-step4-controller:step4-baseline` and `backups/controller.pre-step5`. New image `compute-fabric-step4-controller:step5`, manifest `sha256:48a091dbbbd16f5433ba776f21340e5a0ea6ea8707303d69b3c29b101f36d3c8`, also tagged `:local` for Compose. Database and network resources remained dedicated.
- `TestOracleStep5CPURegression`: actual new Windows CLI/Worker and upgraded ARM64 Controller, default CPU mode, J8/A8/W9 `SUCCEEDED`, exit 0, stdout `5050`, submission-to-result 4.172 s. Stopped Worker, restarted only Controller, retrieved identical result and replayed original submission ID. `TestOracleStep5IdleCPU`: actual passive console activity adapter with `FABRIC_IDLE_ONLY=true`, 1s threshold, GPU demo installed. W10 became READY in 22.396 s with zero compatible NVIDIA devices, then J9/A9 `SUCCEEDED`, exit 0, stdout `5050`. This confirms idle admission and CPU eligibility with missing GPU on a real remote workflow. No physical GPU hardware or deliberate input was involved.
- Both test registrations W9/W10 revoked, zero live attempts, temporary local processes and SSH tunnel processes cleared. The dedicated services stayed up with 256/512 MiB memory limits and 0.50/0.75 CPU limits; Controller ports remained `127.0.0.1:18443/18444`, PostgreSQL had no published port. The Minecraft `project-infinity` container remained healthy with the same ID `7d33caa9d5f3`, start time `2026-12-25T21:23:42.065063464Z`, and restart count zero. The Step 5 scoped credential remains on the VM for authorized future use.

### Platform and remaining physical acceptance

| Target / trial | Verified result | Remaining evidence |
| --- | --- | --- |
| Windows amd64, AMD Radeon | Real valid activity signal, real idle CPU execution over SSH, missing NVIDIA capability fails safely, simulated preemption in real Job Object | Deliberate physical input latency during a running job and network partition; physical sleep/resume |
| Windows amd64, NVIDIA | Software discovery, scheduler and CUDA demo built; simulated placement, checksum and stale-capacity cases passed | Actual compatible UUID, driver version, CUDA kernel workload, result, per-process VRAM and memory release |
| Oracle Linux arm64 | Migrated live dedicated Controller, retained all previous results, successful default and idle CPU remote workflows | GPU workflow from a separate NVIDIA home Worker and third physical CLI device |

For the eventual NVIDIA trials use a 250 ms sampling interval for free VRAM and per-process memory where readable. Take a baseline with the Worker idle, before the job. Record the input time, local admission-block time (target at most two seconds), process tree exit and return to baseline within 64 MiB, with no surviving job process. Use four seconds from local block as the initial memory-release grace target and record the measured result independently of the admission target. Repeat if unrelated application usage makes baseline comparison inconclusive. Keep physical GPU acceptance and the Step 4 physical sleep/resume and third-device topology checks open until actually observed.
