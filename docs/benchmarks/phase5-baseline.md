# Compute Fabric Phase 5 Benchmark Baseline

- **Generated:** `2026-12-30T20:32:34Z`
- **Version / Commit:** `0.5.0-beta.1` / `dc579a8de5b14b4aff89c7aafe26d4f0f61ad295` (`go1.27.5`)
- **Host:** `windows/amd64`, `16` logical CPUs, `15724 MiB` RAM (`4350 MiB` free at run start)
- **NVIDIA GPU detected:** `false` (count=`0`)

## Summary

| Metric | Mode | Result | Target / Reference |
| --- | --- | --- | --- |
| Clean-dir Worker enrollment | `measured_external` | `4.91 s` (`enroll_ok=true`) | `< 5 min` |
| First remote job end-to-end | `measured_external` | `6.53 s` (`first_job_ok=true`) | `< 10 min` |
| Local pause -> `status.json` `PAUSED_LOCAL` | `measured_live` | `174.26 ms` (`meets_2s=true`) | `< 2 s` |
| Simulated input event -> `IdleGate` `BLOCKED` | `simulated` | `0.000 ms` | `< 2 s` |
| CPU `sum 1 100` end-to-end (`N=10`) | `measured_live` | p50 `2072.21 ms`, p95 `2108.90 ms`, min `1249.67 ms`, max `2108.90 ms` (`verified=true`) | Baseline |
| CPU `sum` Controller queue / staging / runtime | `measured_live` | queue p50 `1979 ms` p95 `2002 ms`; staging p50 `0 ms`; runtime p50 `47 ms` | Baseline |
| `10000`-record `batch` (live Controller/Worker) | `measured_live` | job `J12`, pause_hit=`false`, cp=`` (`0` recs, `0.00 ms`), total `3424.29 ms`, missing=`0` dup=`0` corrupt=`0` digest_ok=`true` | `0` missing / `0` duplicate |
| `10000`-record `batch` deterministic barrier (`@5000`) | `measured_deterministic_barrier` | pause=`26.36 ms` (`5000` recs), resume=`567.88 ms`, missing=`0` dup=`0` corrupt=`0` digest_ok=`true` | `0` missing / `0` duplicate |
| Idle overhead: `fabric-tray` (pid `17524`, `60.0 s`) | `measured_live` | RSS avg `56.59 MiB` max `56.73 MiB`, private max `47.53 MiB`, CPU `15.63 ms` (`0.026%` core / `0.002%` host) | Low background footprint |
| Idle overhead: `worker` (pid `13628`, `60.0 s`) | `measured_live` | RSS avg `21.49 MiB` max `21.63 MiB`, private max `54.12 MiB`, CPU `93.75 ms` (`0.156%` core / `0.010%` host) | Low background footprint |
| Private service (`service-demo`) startup/restart | `SKIPPED_DOCKER_UNAVAILABLE` | Docker daemon inactive or service-demo benchmark not enabled for this run | Baseline (when Docker active) |
| GPU `gpu_demo` & VRAM-release latency | `HARDWARE_UNAVAILABLE` | `HARDWARE_UNAVAILABLE: no NVIDIA NVML device detected on this host` | Step 5 hardware trial |
