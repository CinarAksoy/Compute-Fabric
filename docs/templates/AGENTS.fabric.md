# Compute Fabric Test Execution (Codex Template)

This project can run isolated offline Linux Go tests through the `compute-fabric` MCP server (`mcp__compute_fabric__fabric_*`).

- Before running Go tests when tests require Linux (for example `//go:build linux`, `/proc`, or Linux syscalls on a Windows/macOS host), when local Go is unavailable, or when the project is configured with `mode=prefer_fabric`, call `fabric_discover_profiles` (read-only) first and follow its `recommendation`.
- Keep small platform-independent Go tests local in `mode=auto` when local Go covers the test target.
- Do not upload snapshots or submit jobs for documentation-only edits, explicit local-only requests, `mode=local_only`, or disabled projects.
- Remote workflow when Fabric is selected: `fabric_discover_profiles` -> `fabric_prepare_snapshot` (using the configured `project_alias`) -> `fabric_submit_tests` -> poll `fabric_get_job` until terminal -> inspect failures via `fabric_get_test_report` (and `fabric_read_artifact_slice` if needed).
- After fixing source files locally, capture a fresh snapshot and submit a new job with a new `operation_id` to verify the fix.
- If a Fabric permission or approval is denied or expired, report the restriction and stop—never bypass it by running the same restricted work elsewhere.
