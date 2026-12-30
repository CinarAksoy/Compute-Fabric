"""Example: cooperative Python batch processor using compute_fabric.checkpoint."""

from __future__ import annotations

import argparse
import json
import sys

from compute_fabric.checkpoint import EXIT_CODE_CHECKPOINTED, CheckpointHelper


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Compute Fabric cooperative checkpoint batch example")
    parser.add_argument("--total", type=int, required=True)
    parser.add_argument("--job-id", required=True)
    parser.add_argument("--attempt-id", required=True)
    parser.add_argument("--device-id", required=True)
    parser.add_argument("--job-dir", required=True)
    parser.add_argument("--request-file", required=True)
    parser.add_argument("--stage-dir", required=True)
    parser.add_argument("--resume-manifest", default="")
    parser.add_argument("--resume-digest", default="")
    parser.add_argument("--resume-generation", type=int, default=0)
    args = parser.parse_args(argv)

    helper = CheckpointHelper.open(
        args.job_dir,
        args.job_id,
        args.attempt_id,
        args.device_id,
        args.total,
        args.request_file,
        args.stage_dir,
        resume_manifest=args.resume_manifest,
        resume_digest=args.resume_digest,
        resume_generation=args.resume_generation,
    )
    summary = helper.run()
    print(json.dumps(summary.to_dict(), separators=(",", ":")))
    return EXIT_CODE_CHECKPOINTED if summary.status == "CHECKPOINTED" else 0


if __name__ == "__main__":
    sys.exit(main())
