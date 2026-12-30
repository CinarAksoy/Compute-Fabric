"""Typed error taxonomy with strict credential redaction."""

from __future__ import annotations

import json
import re
from typing import Any, Mapping, Optional

_BEARER_RE = re.compile(r"(?i)bearer\s+[A-Za-z0-9._~+/=-]+")
_AUTH_RE = re.compile(r"(?i)authorization\s*:\s*[^\r\n,;]+")


def redact_secrets(text: str, *, extra_secrets: tuple[str, ...] = ()) -> str:
    """Scrub bearer tokens and Authorization headers from any error text."""
    if not text:
        return ""
    out = _BEARER_RE.sub("Bearer [REDACTED]", text)
    out = _AUTH_RE.sub("Authorization: [REDACTED]", out)
    for sec in extra_secrets:
        if sec and len(sec) >= 6:
            out = out.replace(sec, "[REDACTED]")
    return out


class FabricError(Exception):
    """Base exception for all Compute Fabric SDK and Controller errors."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "FABRIC_ERROR",
        status: Optional[int] = None,
        request_id: str = "",
        trace_id: str = "",
        retryable: bool = False,
        retry_after_seconds: Optional[int] = None,
        guidance: str = "",
        approval_descriptor: Optional[dict[str, Any]] = None,
    ) -> None:
        safe_msg = redact_secrets(str(message))
        super().__init__(safe_msg)
        self.message = safe_msg
        self.code = code
        self.status = status
        self.request_id = request_id
        self.trace_id = trace_id
        self.retryable = retryable
        self.retry_after_seconds = retry_after_seconds
        self.guidance = guidance
        self.approval_descriptor = approval_descriptor

    def __str__(self) -> str:
        parts: list[str] = []
        if self.status is not None:
            parts.append(f"HTTP {self.status}")
        if self.code:
            parts.append(self.code)
        prefix = " ".join(parts)
        corr: list[str] = []
        if self.request_id:
            corr.append(f"request_id={self.request_id}")
        if self.trace_id:
            corr.append(f"trace_id={self.trace_id}")
        suffix = f" ({', '.join(corr)})" if corr else ""
        if prefix:
            return f"{prefix}{suffix}: {self.message}"
        return f"{self.message}{suffix}"

    def __repr__(self) -> str:
        return (
            f"{type(self).__name__}("
            f"code={self.code!r}, status={self.status!r}, "
            f"request_id={self.request_id!r}, trace_id={self.trace_id!r}, "
            f"retryable={self.retryable!r}, message={self.message!r})"
        )


class AuthenticationError(FabricError):
    """401 UNAUTHENTICATED."""


class ForbiddenError(FabricError):
    """403 FORBIDDEN (missing required caller scope or disallowed action)."""


class ApprovalRequiredError(ForbiddenError):
    """403 APPROVAL_REQUIRED (carry approval_descriptor for out-of-band human approval)."""


class NotFoundError(FabricError):
    """404 NOT_FOUND or 410 EXPIRED."""


class StateConflictError(FabricError):
    """409 STATE_CONFLICT or OFFSET_CONFLICT."""


class IdempotencyConflictError(StateConflictError):
    """409 IDEMPOTENCY_CONFLICT (key reused with different payload)."""


class ValidationError(FabricError):
    """400 INVALID_ARGUMENT, 413 PAYLOAD_TOO_LARGE, 415 UNSUPPORTED_MEDIA_TYPE, or local config error."""


class ServiceUnavailableError(FabricError):
    """503 UNAVAILABLE or network/TLS transport unavailability."""


class IntegrityError(FabricError):
    """422 INTEGRITY_ERROR or local SHA-256 / size verification mismatch."""


def error_from_response(
    status: int,
    body: bytes,
    headers: Mapping[str, str],
    *,
    fallback_trace_id: str = "",
) -> FabricError:
    """Convert a non-2xx Controller HTTP response into a typed FabricError."""
    lower_headers = {k.lower(): v for k, v in headers.items()}
    req_id = lower_headers.get("x-request-id", "")
    trace_id = lower_headers.get("x-fabric-trace-id", fallback_trace_id)

    code = f"HTTP_{status}"
    message = ""
    retryable = status == 503
    retry_after: Optional[int] = None
    guidance = ""
    approval_descriptor: Optional[dict[str, Any]] = None

    if body:
        try:
            parsed = json.loads(body.decode("utf-8", errors="replace"))
        except ValueError:
            parsed = None
        if isinstance(parsed, dict):
            if isinstance(parsed.get("code"), str) and parsed["code"]:
                code = parsed["code"]
            if isinstance(parsed.get("message"), str):
                message = parsed["message"]
            if isinstance(parsed.get("request_id"), str) and parsed["request_id"]:
                req_id = parsed["request_id"]
            if isinstance(parsed.get("retryable"), bool):
                retryable = parsed["retryable"]
            if isinstance(parsed.get("retry_after_seconds"), int):
                retry_after = parsed["retry_after_seconds"]
            if isinstance(parsed.get("guidance"), str):
                guidance = parsed["guidance"]
            if isinstance(parsed.get("approval_descriptor"), dict):
                approval_descriptor = parsed["approval_descriptor"]
        if not message:
            message = body.decode("utf-8", errors="replace").strip()[:256]

    if not message:
        message = f"Controller returned HTTP {status}"

    # Never mark 400/401/403/404/409/410/422 as auto-retryable.
    if status in (400, 401, 403, 404, 409, 410, 413, 415, 422):
        retryable = False

    cls: type[FabricError]
    if status == 401 or code == "UNAUTHENTICATED":
        cls = AuthenticationError
    elif status == 403 and code == "APPROVAL_REQUIRED":
        cls = ApprovalRequiredError
    elif status == 403 or code == "FORBIDDEN":
        cls = ForbiddenError
    elif status in (404, 410) or code in ("NOT_FOUND", "EXPIRED"):
        cls = NotFoundError
    elif status == 409 and code == "IDEMPOTENCY_CONFLICT":
        cls = IdempotencyConflictError
    elif status == 409 or code in ("STATE_CONFLICT", "OFFSET_CONFLICT"):
        cls = StateConflictError
    elif status in (400, 413, 415) or code == "INVALID_ARGUMENT":
        cls = ValidationError
    elif status == 422 or code == "INTEGRITY_ERROR":
        cls = IntegrityError
    elif status == 503 or code == "UNAVAILABLE":
        cls = ServiceUnavailableError
    else:
        cls = FabricError

    return cls(
        message,
        code=code,
        status=status,
        request_id=req_id,
        trace_id=trace_id,
        retryable=retryable,
        retry_after_seconds=retry_after,
        guidance=guidance,
        approval_descriptor=approval_descriptor,
    )
