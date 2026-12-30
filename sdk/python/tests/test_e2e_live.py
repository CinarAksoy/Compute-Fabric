"""Live end-to-end test against a real Controller + PG17 + enrolled Worker (FABRIC_E2E_LIVE=1)."""

from __future__ import annotations

import json
import os
import secrets
import sys
import tempfile
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from compute_fabric import (
    Client,
    ClientConfig,
    ForbiddenError,
    IdempotencyConflictError,
)


@unittest.skipUnless(os.environ.get("FABRIC_E2E_LIVE") == "1", "set FABRIC_E2E_LIVE=1 to run live E2E")
class LiveControllerE2ETests(unittest.TestCase):
    def test_full_sdk_workflow(self) -> None:
        profile_dir = Path(os.environ["FABRIC_E2E_PROFILE_DIR"])
        with Client.from_profile(profile_dir) as client:
            # 1. Devices discovery
            devices = client.list_devices()
            ready = [d for d in devices if d.availability == "READY" and d.fresh]
            self.assertGreaterEqual(len(ready), 1, f"no READY device in {devices}")

            # 2. Submit sum + idempotency replay + 409 IdempotencyConflictError
            sum_key = "py-e2e-sum-" + secrets.token_hex(8)
            sum_spec = {
                "command_id": "sum",
                "arguments": ["1", "100"],
                "workspace_id": "demo",
                "requirements": {"logical_cpu_cores": 1, "memory_mib": 64, "os": "ANY", "architecture": "ANY"},
                "timeout_seconds": 60,
                "retry_policy": {"max_execution_attempts": 1, "retry_on_failure": False, "retry_on_loss": False},
            }
            sub1 = client.submit_job(sum_spec, idempotency_key=sum_key)
            self.assertFalse(sub1.replayed)
            sub2 = client.submit_job(sum_spec, idempotency_key=sum_key)
            self.assertTrue(sub2.replayed)
            self.assertEqual(sub1.job_id, sub2.job_id)

            bad_spec = dict(sum_spec, arguments=["1", "200"])
            with self.assertRaises(IdempotencyConflictError):
                client.submit_job(bad_spec, idempotency_key=sum_key)

            done_sum = client.wait_job(sub1.job_id, poll_interval=0.25, timeout=30.0)
            self.assertEqual(done_sum.state, "SUCCEEDED")
            self.assertEqual(done_sum.stdout_text.strip(), "5050")

            # 3. Workspace snapshot upload + inventory + SHA-256 verified artifact download
            with tempfile.TemporaryDirectory() as td:
                ws = Path(td) / "ws"
                ws.mkdir()
                (ws / ".env").write_text("SECRET=must-be-excluded\n", encoding="utf-8")
                (ws / "hello.txt").write_text("hello python sdk\n", encoding="utf-8")
                (ws / "nested").mkdir()
                (ws / "nested" / "info.json").write_text('{"sdk":"python"}\n', encoding="utf-8")

                up = client.upload_snapshot(ws)
                self.assertEqual(up.file_count, 2)
                self.assertGreaterEqual(up.excluded_count, 1)

                inv_sub = client.submit_job(
                    {
                        "command_id": "inventory",
                        "arguments": [],
                        "workspace_id": "demo",
                        "requirements": {"logical_cpu_cores": 1, "memory_mib": 64, "os": "ANY", "architecture": "ANY"},
                        "timeout_seconds": 60,
                        "retry_policy": {"max_execution_attempts": 1, "retry_on_failure": False, "retry_on_loss": False},
                        "snapshot": {"snapshot_id": up.snapshot_id, "manifest_digest": up.manifest_digest},
                    }
                )
                inv_done = client.wait_job(inv_sub.job_id, poll_interval=0.25, timeout=30.0)
                self.assertEqual(inv_done.state, "SUCCEEDED")

                arts = client.list_artifacts(inv_sub.job_id)
                inv_ref = next(a for a in arts.artifacts if a.name == "inventory.json")
                art_dest = Path(td) / "inventory.json"
                client.download_artifact(inv_sub.job_id, inv_ref.artifact_id, art_dest)
                inv_doc = json.loads(art_dest.read_text(encoding="utf-8"))
                self.assertEqual(inv_doc["file_count"], 2)
                self.assertEqual(inv_doc["computed_manifest_digest"], up.manifest_digest)

            # 4. Batch pause -> checkpoint -> resume -> SUCCEEDED
            batch_sub = client.submit_job(
                {
                    "command_id": "batch",
                    "arguments": ["500000"],
                    "workspace_id": "demo",
                    "requirements": {"logical_cpu_cores": 1, "memory_mib": 64, "os": "ANY", "architecture": "ANY"},
                    "timeout_seconds": 120,
                    "retry_policy": {"max_execution_attempts": 2, "retry_on_failure": False, "retry_on_loss": False},
                    "checkpoint_policy": {"version": 1, "format_version": 1, "runtime_version": 1},
                }
            )
            paused = False
            deadline = time.monotonic() + 30.0
            pause_sent = False
            while time.monotonic() < deadline:
                cur = client.get_job(batch_sub.job_id)
                if cur.state in ("ASSIGNED", "RUNNING") and not pause_sent:
                    client.pause_job(batch_sub.job_id)
                    pause_sent = True
                if cur.state == "PAUSED":
                    paused = True
                    self.assertIsNotNone(cur.current_checkpoint)
                    client.resume_job(batch_sub.job_id)
                    break
                if cur.state in ("SUCCEEDED", "FAILED", "LOST"):
                    break
                time.sleep(0.05)
            self.assertTrue(paused, "expected batch job to reach PAUSED state")
            batch_done = client.wait_job(batch_sub.job_id, poll_interval=0.25, timeout=60.0)
            self.assertEqual(batch_done.state, "SUCCEEDED")

            # 5. Agent session create -> update -> record usage -> close
            sess = client.create_session(state_json={"step": "init"})
            self.assertEqual(sess.state, "ACTIVE")
            upd = client.update_session(sess.session_id, expected_version=sess.version, state_json={"step": "done"})
            self.assertEqual(upd.version, sess.version + 1)
            usage = client.record_session_usage(
                sess.session_id, model="sdk-test", input_tokens=100, output_tokens=50, job_id=sub1.job_id
            )
            self.assertEqual(usage.input_tokens, 100)
            closed = client.close_session(sess.session_id, reason="e2e complete")
            self.assertEqual(closed.state, "CLOSED")

            # 6. Monitoring summary & list_jobs
            mon = client.monitoring_summary(window="24h")
            self.assertGreaterEqual(mon.jobs.get("succeeded", 0), 1)
            jlist = client.list_jobs(limit=10)
            self.assertTrue(any(j.job_id == sub1.job_id for j in jlist.jobs))

            # 7. ForbiddenError (403) on read-only caller attempting submit_job
            ro_tok_file = os.environ.get("FABRIC_E2E_READONLY_TOKEN_FILE")
            if ro_tok_file:
                ro_cfg = ClientConfig(
                    controller_url=client._config.controller_url,
                    trusted_ca=client._config.trusted_ca,
                    token_file=ro_tok_file,
                )
                with Client(ro_cfg) as ro_client:
                    self.assertGreaterEqual(len(ro_client.list_devices()), 1)
                    with self.assertRaises(ForbiddenError):
                        ro_client.submit_job(sum_spec)

            # 8. Live token-file rotation reload without recreating Client
            rot_tok = os.environ.get("FABRIC_E2E_ROTATED_TOKEN")
            if rot_tok and client._config.token_file:
                tok_path = Path(client._config.token_file)
                orig_tok = tok_path.read_text(encoding="utf-8")
                try:
                    tok_path.write_text(rot_tok.strip() + "\n", encoding="utf-8")
                    self.assertGreaterEqual(len(client.list_devices()), 1)
                finally:
                    tok_path.write_text(orig_tok, encoding="utf-8")


if __name__ == "__main__":
    unittest.main()
