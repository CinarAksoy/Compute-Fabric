# Proposed client interfaces

These examples describe the intended user experience. The CLI, SDK, REST paths, and MCP tool names are design sketches and may change during prototyping.

The first CPU milestone has a versioned [HTTP API](../api/v1/openapi.yaml), [Worker protocol](../proto/fabric/worker/v1/worker.proto), and [Controller contract](contracts/controller-v1.md) for implementation and review.

## CLI

```sh
fabric controller init
fabric join --controller https://fabric.example.net
fabric worker start --name oracle --policy always-on
fabric devices
fabric run --device oracle -- python analysis.py
fabric run --gpu --vram 6GB --policy idle-only -- python train.py
fabric jobs
fabric logs job_001 --follow
fabric pause job_001 --checkpoint
fabric resume job_001
fabric policy set home-pc --idle-after 5m
fabric deploy ./my-api --policy always-on
fabric mcp serve
```

The first demo needs device discovery and job execution. Service deployment and MCP belong to a later phase. Checkpoint requests require a cooperative application.

## Python SDK

```python
from fabric_compute import Client

client = Client.from_env()
job = client.submit(
    command=["python", "train.py"],
    workspace=".",
    resources={"gpu": 1, "vram_gb": 6},
    policy="idle-only",
    interruption="checkpoint",
)
result = job.wait()
```

Submission should return an asynchronous job ID. The contract calls for scoped tokens, limits, structured errors, and an idempotency key. The SDK sketch leaves key handling and error shapes open. A TypeScript SDK is planned later.

## REST and MCP

| Operation | Proposed REST path | Proposed MCP tool |
| --- | --- | --- |
| Discover resources | `GET /v1/devices` | `list_compute_resources` |
| Submit a job | `POST /v1/jobs` | `submit_job` |
| Read job status | `GET /v1/jobs/{id}` | `get_job` |
| Cancel a job | `POST /v1/jobs/{id}/cancel` | `cancel_job` |
| Retrieve logs or output | Unspecified | `get_logs`, `get_artifact` |
| Request approval | Unspecified | `request_approval` |

MCP exposes scoped operations and excludes general shell access by default. Verify the approving human's authority independently of the requesting agent. Consult the [system design](architecture.md) for worker admission, retry, and checkpoint semantics.

Source: [Turkish design v1.0](../Compute_Fabric_Urun_ve_Teknik_Tasarim_v1.0.pdf), pp. 8–10, 13.
