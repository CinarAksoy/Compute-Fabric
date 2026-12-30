"""Example: submit a sum job using Step 16 client.json profile (or env vars)."""

from __future__ import annotations

import os
import sys

from compute_fabric import Client


def main() -> int:
    if os.environ.get("FABRIC_CONTROLLER_URL"):
        client = Client.from_env()
    else:
        client = Client.from_profile()

    with client:
        devices = client.list_devices()
        print(f"Discovered {len(devices)} device(s):")
        for d in devices:
            print(
                f"  - {d.device_id} ({d.display_name}): {d.availability} "
                f"fresh={d.fresh} os={d.capabilities.get('os')} arch={d.capabilities.get('architecture')}"
            )

        sub = client.submit_job(
            {
                "command_id": "sum",
                "arguments": ["1", "100"],
                "workspace_id": "demo",
                "requirements": {
                    "logical_cpu_cores": 1,
                    "memory_mib": 64,
                    "os": "ANY",
                    "architecture": "ANY",
                },
                "timeout_seconds": 60,
                "retry_policy": {
                    "max_execution_attempts": 1,
                    "retry_on_failure": False,
                    "retry_on_loss": False,
                },
            }
        )
        print(f"Submitted job {sub.job_id} (replayed={sub.replayed})")
        job = client.wait_job(sub.job_id, poll_interval=0.5, timeout=60.0)
        print(f"Job {job.job_id} finished: state={job.state} stdout={job.stdout_text.strip()!r}")
        return 0 if job.state == "SUCCEEDED" else 1


if __name__ == "__main__":
    sys.exit(main())
