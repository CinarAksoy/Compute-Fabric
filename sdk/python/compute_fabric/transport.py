"""Zero-dependency stdlib HTTPS transport with pinned CA TLS verification."""

from __future__ import annotations

import http.client
import json
import secrets
import socket
import ssl
from typing import Any, Mapping, Optional
from urllib.parse import urlsplit

from .config import ClientConfig
from .errors import FabricError, ServiceUnavailableError, error_from_response, redact_secrets

MAX_JSON_RESPONSE_BYTES = 16 << 20  # 16 MiB bounded JSON reply cap


def new_trace_id() -> str:
    return "tr_" + secrets.token_hex(8)


def new_idempotency_key(prefix: str = "py") -> str:
    return f"{prefix}-{secrets.token_hex(12)}"


class HTTPSTransport:
    """Strict pinned-CA HTTPS transport using Python stdlib http.client + ssl."""

    def __init__(self, config: ClientConfig) -> None:
        self._config = config
        parsed = urlsplit(config.controller_url)
        self._host = parsed.hostname or ""
        self._port = parsed.port or 443
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx.verify_mode = ssl.CERT_REQUIRED
        ctx.check_hostname = True
        if hasattr(ssl, "TLSVersion"):
            ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        ctx.load_verify_locations(cafile=config.trusted_ca)
        self._ssl_context = ctx

    def close(self) -> None:
        return None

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
        max_response_bytes: int = MAX_JSON_RESPONSE_BYTES,
    ) -> tuple[int, bytes, dict[str, str]]:
        token = self._config.get_token()
        tid = trace_id or new_trace_id()
        req_headers: dict[str, str] = {
            "Authorization": f"Bearer {token}",
            "X-Fabric-Trace-Id": tid,
            "Accept": "application/json",
            "User-Agent": "compute-fabric-python/0.6.0",
        }
        if idempotency_key:
            req_headers["Idempotency-Key"] = idempotency_key
        if body is not None:
            req_headers["Content-Type"] = content_type or "application/json"
            req_headers["Content-Length"] = str(len(body))
        if headers:
            for k, v in headers.items():
                if k.lower() == "authorization":
                    continue
                req_headers[k] = v

        conn = http.client.HTTPSConnection(
            self._host,
            self._port,
            timeout=timeout if timeout is not None else self._config.timeout,
            context=self._ssl_context,
        )
        try:
            conn.request(method, path, body=body, headers=req_headers)
            resp = conn.getresponse()
            resp_headers = {k.lower(): v for k, v in resp.getheaders()}
            raw = resp.read(max_response_bytes + 1)
            status = resp.status
        except ssl.SSLError as exc:
            raise ServiceUnavailableError(
                redact_secrets(f"TLS verification failed: {exc}", extra_secrets=(token,)),
                code="TLS_ERROR",
                trace_id=tid,
                retryable=False,
            ) from None
        except (OSError, http.client.HTTPException, socket.timeout) as exc:
            raise ServiceUnavailableError(
                redact_secrets(f"Controller connection failed: {exc}", extra_secrets=(token,)),
                code="UNAVAILABLE",
                trace_id=tid,
                retryable=True,
            ) from None
        finally:
            conn.close()

        if len(raw) > max_response_bytes:
            raise FabricError(
                f"Controller response exceeded {max_response_bytes} bytes",
                code="RESPONSE_TOO_LARGE",
                status=status,
                trace_id=resp_headers.get("x-fabric-trace-id", tid),
            )
        if status < 200 or status >= 300:
            raise error_from_response(status, raw, resp_headers, fallback_trace_id=tid)
        return status, raw, resp_headers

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
        payload: Optional[bytes] = None
        if body is not None:
            payload = json.dumps(body, separators=(",", ":")).encode("utf-8")
        status, raw, resp_headers = self.request_raw(
            method,
            path,
            body=payload,
            content_type="application/json" if payload is not None else None,
            idempotency_key=idempotency_key,
            trace_id=trace_id,
            headers=headers,
            timeout=timeout,
        )
        if not raw:
            return None
        try:
            return json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            raise FabricError(
                "Controller returned invalid JSON",
                code="INVALID_RESPONSE",
                status=status,
                request_id=resp_headers.get("x-request-id", ""),
                trace_id=resp_headers.get("x-fabric-trace-id", trace_id or ""),
            ) from exc

    def __repr__(self) -> str:
        return f"HTTPSTransport(controller_url={self._config.controller_url!r})"
