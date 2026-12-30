"""Unit tests for config, Step 16 client.json profile validation, and error taxonomy."""

from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from compute_fabric import (
    ApprovalRequiredError,
    AuthenticationError,
    Client,
    ClientConfig,
    ForbiddenError,
    IdempotencyConflictError,
    IntegrityError,
    NotFoundError,
    ServiceUnavailableError,
    StateConflictError,
    ValidationError,
    validate_controller_origin,
)
from compute_fabric.errors import error_from_response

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


class ConfigAndProfileTests(unittest.TestCase):
    def setUp(self) -> None:
        self._td = tempfile.TemporaryDirectory()
        self.dir = Path(self._td.name)
        self.ca_path = self.dir / "ca.pem"
        self.ca_path.write_text(DUMMY_CA_PEM, encoding="utf-8")
        self.tok_path = self.dir / "token"
        self.tok_path.write_text("secret-token-alpha-12345\n", encoding="utf-8")

    def tearDown(self) -> None:
        self._td.cleanup()

    def test_validate_controller_origin_rejects_insecure_and_invalid(self) -> None:
        self.assertEqual(validate_controller_origin("https://127.0.0.1:8443/"), "https://127.0.0.1:8443")
        self.assertEqual(validate_controller_origin("https://fabric.example"), "https://fabric.example")
        for bad in [
            "",
            "http://127.0.0.1:8443",
            "https://user:pass@127.0.0.1:8443",
            "https://127.0.0.1:8443/v1",
            "https://127.0.0.1:8443?x=1",
            "https://127.0.0.1:8443#frag",
            "ftp://127.0.0.1:8443",
        ]:
            with self.assertRaises(ValidationError, msg=f"expected rejection for {bad!r}"):
                validate_controller_origin(bad)

    def test_from_profile_valid_and_live_token_reload_and_redaction(self) -> None:
        profile = {
            "version": 1,
            "controller_url": "https://127.0.0.1:8443",
            "trusted_ca": str(self.ca_path),
            "token_file": str(self.tok_path),
            "updated_at": "2026-12-31T00:00:00Z",
        }
        (self.dir / "client.json").write_text(json.dumps(profile), encoding="utf-8")
        cfg = ClientConfig.from_profile(self.dir)
        self.assertEqual(cfg.controller_url, "https://127.0.0.1:8443")
        self.assertEqual(cfg.get_token(), "secret-token-alpha-12345")

        # Rotate token file on disk; live reload must return new token without recreating ClientConfig.
        self.tok_path.write_text("rotated-token-beta-67890\n", encoding="utf-8")
        self.assertEqual(cfg.get_token(), "rotated-token-beta-67890")

        # Zero secret leakage in repr/str.
        self.assertNotIn("rotated-token-beta-67890", repr(cfg))
        self.assertNotIn("rotated-token-beta-67890", str(cfg))
        client = Client(cfg)
        self.assertNotIn("rotated-token-beta-67890", repr(client))
        self.assertNotIn("rotated-token-beta-67890", str(client))

    def test_from_profile_rejects_unknown_fields_and_oversized_and_relative_paths(self) -> None:
        bad_profiles = [
            # Embedded token secret must be rejected!
            {
                "version": 1,
                "controller_url": "https://127.0.0.1:8443",
                "trusted_ca": str(self.ca_path),
                "token_file": str(self.tok_path),
                "token": "leaked-secret",
            },
            # Wrong version
            {
                "version": 2,
                "controller_url": "https://127.0.0.1:8443",
                "trusted_ca": str(self.ca_path),
                "token_file": str(self.tok_path),
            },
            # HTTP origin
            {
                "version": 1,
                "controller_url": "http://127.0.0.1:8443",
                "trusted_ca": str(self.ca_path),
                "token_file": str(self.tok_path),
            },
            # Relative trusted_ca
            {
                "version": 1,
                "controller_url": "https://127.0.0.1:8443",
                "trusted_ca": "ca.pem",
                "token_file": str(self.tok_path),
            },
            # Relative token_file
            {
                "version": 1,
                "controller_url": "https://127.0.0.1:8443",
                "trusted_ca": str(self.ca_path),
                "token_file": "token",
            },
        ]
        for idx, doc in enumerate(bad_profiles):
            (self.dir / "client.json").write_text(json.dumps(doc), encoding="utf-8")
            with self.assertRaises(ValidationError, msg=f"case {idx} should fail"):
                ClientConfig.from_profile(self.dir)

        # Oversized (> 8 KiB)
        (self.dir / "client.json").write_text(" " * 9000, encoding="utf-8")
        with self.assertRaises(ValidationError):
            ClientConfig.from_profile(self.dir)

    def test_from_env_validation(self) -> None:
        old = {k: os.environ.get(k) for k in ("FABRIC_CONTROLLER_URL", "FABRIC_TRUSTED_CA", "FABRIC_CALLER_TOKEN_FILE", "FABRIC_CALLER_TOKEN")}
        try:
            os.environ["FABRIC_CONTROLLER_URL"] = "https://127.0.0.1:8443"
            os.environ["FABRIC_TRUSTED_CA"] = str(self.ca_path)
            os.environ["FABRIC_CALLER_TOKEN_FILE"] = str(self.tok_path)
            os.environ.pop("FABRIC_CALLER_TOKEN", None)
            cfg = ClientConfig.from_env()
            self.assertEqual(cfg.get_token(), "secret-token-alpha-12345")
        finally:
            for k, v in old.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v


class ErrorTaxonomyTests(unittest.TestCase):
    def test_error_mapping_and_redaction(self) -> None:
        cases = [
            (401, {"code": "UNAUTHENTICATED", "message": "bad auth Bearer secret999"}, AuthenticationError, False),
            (403, {"code": "FORBIDDEN", "message": "missing scope"}, ForbiddenError, False),
            (403, {"code": "APPROVAL_REQUIRED", "message": "need human", "approval_descriptor": {"operation": "SUBMIT_GO_TEST"}}, ApprovalRequiredError, False),
            (404, {"code": "NOT_FOUND", "message": "missing"}, NotFoundError, False),
            (409, {"code": "STATE_CONFLICT", "message": "already closed"}, StateConflictError, False),
            (409, {"code": "IDEMPOTENCY_CONFLICT", "message": "key mismatch"}, IdempotencyConflictError, False),
            (400, {"code": "INVALID_ARGUMENT", "message": "bad input"}, ValidationError, False),
            (422, {"code": "INTEGRITY_ERROR", "message": "bad digest"}, IntegrityError, False),
            (503, {"code": "UNAVAILABLE", "message": "busy", "retryable": True, "retry_after_seconds": 1}, ServiceUnavailableError, True),
        ]
        for status, payload, want_cls, want_retryable in cases:
            err = error_from_response(
                status,
                json.dumps(payload).encode("utf-8"),
                {"X-Request-Id": "req-1", "X-Fabric-Trace-Id": "tr_0123456789abcdef"},
            )
            self.assertIsInstance(err, want_cls)
            self.assertEqual(err.status, status)
            self.assertEqual(err.request_id, "req-1")
            self.assertEqual(err.trace_id, "tr_0123456789abcdef")
            self.assertEqual(err.retryable, want_retryable)
            self.assertNotIn("secret999", str(err))
            self.assertNotIn("secret999", repr(err))


if __name__ == "__main__":
    unittest.main()
