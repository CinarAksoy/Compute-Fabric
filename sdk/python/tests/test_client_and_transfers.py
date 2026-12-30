"""Offline unit tests for Client endpoints, snapshot exclusions, and artifact integrity."""

from __future__ import annotations

import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any, Mapping, Optional

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from compute_fabric import Client, ClientConfig, IntegrityError, ValidationError
from compute_fabric.snapshots import prepare_snapshot, validate_relative_path

DUMMY_CA_PEM = (
    "-----BEGIN CERTIFICATE-----\n"
    "MIIBPDCB76ADAgECAgEBMAUGAytlcDAmMSQwIgYDVQQDExtDb21wdXRlIEZhYnJp\n"
    "YyBVbml0IFRlc3QgQ0EwHhcNMjUwMTAxMDAwMDAwWhcNNDAwMTAxMDAwMDAwWjAm\n"
    "MSQwIgYDVQQDExtDb21wdXRlIEZhYnJpYyBVbml0IFRlc3QgQ0EwKjAFBgMrZXAD\n"
    "IQB/ubhxrx/p/KuZ1bQXaRTQU5eFLmzlmEJdSxGbYJp7AKNCMEAwDgYDVR0PAQH/\n"
    "BAQDAgEGMA8GA1UdEwEB/wQFMAMBAf8wHQYDVR0OBBYEFFCHBTNHpK3zg90j1cvp\n"
    "uBL/kwvjMAUGAytlcANBAOe1oHh4W7bQvR54I18Orl4+/JAqsWx22V06Gd25w+U9\n"
    "pR9G+idXEmmH1fbbhcnx8biGz34nQrgavjNDqfRmwA0=\n"
    "-----END CERTIFICATE-----\n"
)


class FakeTransport:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str, Any, Optional[str]]] = []
        self.json_handlers: dict[tuple[str, str], Any] = {}
        self.raw_handlers: dict[tuple[str, str], Any] = {}
        self.uploaded_blobs: dict[str, bytes] = {}

    def close(self) -> None:
        pass

    def request_json(
        self,
        method: str,
        path: str,
        *,
        body: Any = None,
        idempotency_key: Optional[str] = None,
        trace_id: Optional[str] = None,
        headers: Optional[Mapping[str, str]] = None,
        timeout: Optional[float] = None,
    ) -> Any:
        self.calls.append((method, path, body, idempotency_key))
        fn = self.json_handlers[(method, path)]
        return fn(body, idempotency_key, headers) if callable(fn) else fn

    def request_raw(
        self,
        method: str,
        path: str,
        *,
        body: Optional[bytes] = None,
        content_type: Optional[str] = None,
        idempotency_key: Optional[str] = None,
        trace_id: Optional[str] = None,
        headers: Optional[Mapping[str, str]] = None,
        timeout: Optional[float] = None,
        max_response_bytes: int = 16 << 20,
    ) -> tuple[int, bytes, dict[str, str]]:
        self.calls.append((method, path, body, idempotency_key))
        if method == "PATCH" and "/blobs/" in path:
            sha = path.rsplit("/", 1)[-1]
            off = int((headers or {}).get("Upload-Offset", "0"))
            existing = self.uploaded_blobs.get(sha, b"")
            assert len(existing) == off
            self.uploaded_blobs[sha] = existing + (body or b"")
            return 200, b"{}", {}
        fn = self.raw_handlers[(method, path)]
        return fn(headers or {})


class SnapshotAndArtifactTests(unittest.TestCase):
    def setUp(self) -> None:
        self._td = tempfile.TemporaryDirectory()
        self.root = Path(self._td.name)
        self.ca_path = self.root / "ca.pem"
        self.ca_path.write_text(DUMMY_CA_PEM, encoding="utf-8")
        self.cfg = ClientConfig(
            controller_url="https://127.0.0.1:8443",
            trusted_ca=self.ca_path,
            token="unit-test-token-123456",
        )

    def tearDown(self) -> None:
        self._td.cleanup()

    def test_snapshot_excludes_secrets_and_matches_canonical_digest(self) -> None:
        ws = self.root / "proj"
        ws.mkdir()
        (ws / ".git").mkdir()
        (ws / ".git" / "config").write_text("secret-git", encoding="utf-8")
        (ws / ".env").write_text("API_KEY=leaked", encoding="utf-8")
        (ws / ".env.local").write_text("API_KEY=leaked2", encoding="utf-8")
        (ws / "priv.key").write_text("PRIVATE KEY", encoding="utf-8")
        (ws / "main.py").write_text("print('ok')\n", encoding="utf-8")
        (ws / "sub").mkdir()
        (ws / "sub" / "data.json").write_text('{"n":1}\n', encoding="utf-8")

        prep = prepare_snapshot(ws)
        paths = [f["path"] for f in prep.files]
        self.assertEqual(paths, ["main.py", "sub/data.json"])
        self.assertIn(".git", prep.excluded)
        self.assertIn(".env", prep.excluded)
        self.assertIn(".env.local", prep.excluded)
        self.assertIn("priv.key", prep.excluded)

        expected_json = json.dumps({"version": 1, "files": list(prep.files)}, separators=(",", ":")).encode("utf-8")
        self.assertEqual(prep.manifest_digest, hashlib.sha256(expected_json).hexdigest())

    def test_validate_relative_path_rejects_traversal_and_reserved(self) -> None:
        for bad in ["../escape", "/abs/path", "a\\b", "CON.txt", "a:b", "trailing ", "bad*char"]:
            with self.assertRaises(ValidationError, msg=bad):
                validate_relative_path(bad)

    def test_upload_snapshot_skips_reused_and_uploads_chunked_missing(self) -> None:
        ws = self.root / "up"
        ws.mkdir()
        big_bytes = b"A" * 70000
        (ws / "big.bin").write_bytes(big_bytes)
        (ws / "small.txt").write_bytes(b"hello")
        big_sha = hashlib.sha256(big_bytes).hexdigest()

        client = Client(self.cfg)
        ft = FakeTransport()
        client._transport = ft  # type: ignore[assignment]
        ft.json_handlers[("POST", "/v1/workspace-uploads")] = {
            "session_id": "US1",
            "chunk_size_bytes": 32768,
            "reused_blob_count": 1,
            "missing_blobs": [{"sha256": big_sha, "size": len(big_bytes), "confirmed_offset": 0}],
        }
        ft.json_handlers[("POST", "/v1/workspace-uploads/US1/commit")] = {"snapshot_id": "S9"}

        res = client.upload_snapshot(ws, project_alias="demo-proj", idempotency_key="k1")
        self.assertEqual(res.snapshot_id, "S9")
        self.assertEqual(res.blobs_reused, 1)
        self.assertEqual(res.blobs_uploaded, 1)
        self.assertEqual(ft.uploaded_blobs[big_sha], big_bytes)

    def test_download_artifact_verifies_sha256_and_deletes_corrupt_temp(self) -> None:
        payload = b"0123456789" * 500
        good_sha = hashlib.sha256(payload).hexdigest()
        client = Client(self.cfg)
        ft = FakeTransport()
        client._transport = ft  # type: ignore[assignment]
        ft.json_handlers[("GET", "/v1/jobs/J1/artifacts/R1")] = {
            "artifact_id": "R1",
            "job_id": "J1",
            "attempt_id": "A1",
            "name": "out.bin",
            "media_type": "application/octet-stream",
            "size": len(payload),
            "sha256": good_sha,
            "expired": False,
        }

        def serve_range(headers: Mapping[str, str]) -> tuple[int, bytes, dict[str, str]]:
            rng = headers["Range"].removeprefix("bytes=")
            start_s, end_s = rng.split("-")
            s, e = int(start_s), int(end_s)
            return 206, payload[s : e + 1], {"x-fabric-artifact-sha256": good_sha}

        ft.raw_handlers[("GET", "/v1/jobs/J1/artifacts/R1/content")] = serve_range
        dest = self.root / "downloaded.bin"
        meta = client.download_artifact("J1", "R1", dest, chunk_size=1024)
        self.assertEqual(meta.artifact_id, "R1")
        self.assertEqual(dest.read_bytes(), payload)

        # Corrupt chunk must raise IntegrityError and leave no destination or temp file behind.
        ft.raw_handlers[("GET", "/v1/jobs/J1/artifacts/R1/content")] = lambda h: (
            200,
            b"X" * len(payload),
            {},
        )
        bad_dest = self.root / "corrupt.bin"
        with self.assertRaises(IntegrityError):
            client.download_artifact("J1", "R1", bad_dest)
        self.assertFalse(bad_dest.exists())
        self.assertEqual(list(self.root.glob(".fabric-art-*")), [])

    def test_approvals_sessions_services_monitoring_routes(self) -> None:
        client = Client(self.cfg)
        ft = FakeTransport()
        client._transport = ft  # type: ignore[assignment]
        ft.json_handlers[("POST", "/v1/approvals/P1/decision")] = lambda body, k, h: {
            "approval_id": "P1", "owner": "o", "requester_subject": "a", "operation": "SUBMIT_GO_TEST",
            "state": body["decision"],
        }
        ft.json_handlers[("POST", "/v1/approvals/P1/revoke")] = {
            "approval_id": "P1", "owner": "o", "requester_subject": "a", "operation": "SUBMIT_GO_TEST",
            "state": "REVOKED",
        }
        ft.json_handlers[("POST", "/v1/services")] = {
            "service_id": "SV1", "owner": "o", "subject": "o", "alias": "api",
            "profile_id": "service-demo", "profile_version": 1, "profile_revision": "abc",
            "desired_state": "RUNNING", "state": "STARTING", "cpu_cores": 1, "memory_mib": 64,
            "restart_policy": "ALWAYS",
        }
        ft.json_handlers[("POST", "/v1/services/SV1/stop")] = {
            "service_id": "SV1", "alias": "api", "desired_state": "STOPPED", "state": "STOPPING",
        }
        ft.json_handlers[("GET", "/v1/monitoring/jobs/J1/timeline")] = {
            "job_id": "J1", "owner": "o", "subject": "o", "command_id": "sum", "state": "SUCCEEDED",
            "telemetry": {"runtime_ms": 12}, "attempts": [], "checkpoints": [], "usage": [], "audit_events": [],
        }
        self.assertEqual(client.approve_approval("P1", note="ok").state, "APPROVED")
        self.assertEqual(client.deny_approval("P1", note="no").state, "DENIED")
        self.assertEqual(client.revoke_approval("P1").state, "REVOKED")
        self.assertEqual(client.deploy_service({"alias": "api", "profile_id": "service-demo"}).service_id, "SV1")
        self.assertEqual(client.stop_service("SV1").desired_state, "STOPPED")
        self.assertEqual(client.job_timeline("J1").telemetry["runtime_ms"], 12)


if __name__ == "__main__":
    unittest.main()
