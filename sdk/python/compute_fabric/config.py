"""Fail-closed client configuration, Step 16 client.json loading, and live token reload."""

from __future__ import annotations

import json
import os
import ssl
import sys
from pathlib import Path
from typing import Callable, Optional
from urllib.parse import urlsplit

from .errors import ValidationError

PROFILE_VERSION = 1
PROFILE_FILE_NAME = "client.json"
MAX_PROFILE_BYTES = 8 * 1024
MAX_CA_PEM_BYTES = 1 << 20
MAX_TOKEN_FILE_BYTES = 4 * 1024
_ALLOWED_PROFILE_FIELDS = frozenset(
    {"version", "controller_url", "trusted_ca", "token_file", "updated_at"}
)


def validate_controller_origin(endpoint: str) -> str:
    """Validate an HTTPS Controller origin matching internal/client/profile.go."""
    raw = (endpoint or "").strip()
    if not raw:
        raise ValidationError("controller_url must be an HTTPS origin (e.g. https://host:8443)")
    u = urlsplit(raw)
    if (
        u.scheme != "https"
        or not u.hostname
        or u.username is not None
        or u.password is not None
        or u.path not in ("", "/")
        or u.query != ""
        or u.fragment != ""
    ):
        raise ValidationError("controller_url must be an HTTPS origin (e.g. https://host:8443)")
    try:
        _ = u.port
    except ValueError as exc:
        raise ValidationError("controller_url has an invalid port") from exc
    return f"https://{u.netloc}"


def validate_ca_bundle(ca_path: str | os.PathLike[str]) -> str:
    """Validate that ca_path is an absolute readable PEM certificate bundle <= 1 MiB."""
    p = Path(str(ca_path).strip())
    if not p.is_absolute():
        raise ValidationError("trusted_ca must be an absolute path")
    try:
        with p.open("rb") as f:
            data = f.read(MAX_CA_PEM_BYTES + 1)
    except OSError as exc:
        raise ValidationError("trusted_ca file is unreadable") from exc
    if len(data) > MAX_CA_PEM_BYTES:
        raise ValidationError("trusted_ca file exceeds 1 MiB")
    if b"-----BEGIN CERTIFICATE-----" not in data or b"-----END CERTIFICATE-----" not in data:
        raise ValidationError("trusted_ca file contains no PEM certificates")
    try:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx.load_verify_locations(cadata=data.decode("ascii"))
    except (UnicodeDecodeError, ssl.SSLError, ValueError) as exc:
        raise ValidationError("trusted_ca contains invalid PEM certificate data") from exc
    return os.path.normpath(str(p))


def read_token_file(token_path: str | os.PathLike[str]) -> str:
    """Read a bearer token from an ACL-protected file (reloaded live on each request)."""
    p = Path(str(token_path).strip())
    if not p.is_absolute():
        raise ValidationError("token_file must be an absolute path")
    try:
        with p.open("rb") as f:
            raw = f.read(MAX_TOKEN_FILE_BYTES + 1)
    except OSError as exc:
        raise ValidationError("token_file is unreadable") from exc
    if len(raw) > MAX_TOKEN_FILE_BYTES:
        raise ValidationError("token_file exceeds size limit")
    token = raw.decode("utf-8", errors="strict").strip()
    if not token or any(ch in token for ch in " \t\r\n"):
        raise ValidationError("bearer token in token_file is empty or contains whitespace")
    return token


def default_profile_dir() -> Path:
    """Resolve Step 16 default CLI profile directory across Windows, macOS, and Linux."""
    override = os.environ.get("FABRIC_CLI_STATE", "").strip()
    if override:
        return Path(override)
    if sys.platform == "win32":
        base = os.environ.get("LOCALAPPDATA") or str(Path.home() / "AppData" / "Local")
        return Path(base) / "ComputeFabric" / "cli"
    if sys.platform == "darwin":
        return Path.home() / "Library" / "Application Support" / "ComputeFabric" / "cli"
    xdg = os.environ.get("XDG_CONFIG_HOME", "").strip()
    base = xdg if xdg else str(Path.home() / ".config")
    return Path(base) / "ComputeFabric" / "cli"


class ClientConfig:
    """Validated, fail-closed client configuration with redacted repr/str."""

    __slots__ = (
        "controller_url",
        "trusted_ca",
        "token_file",
        "_token",
        "_token_provider",
        "timeout",
    )

    def __init__(
        self,
        *,
        controller_url: str,
        trusted_ca: str | os.PathLike[str],
        token: Optional[str] = None,
        token_file: Optional[str | os.PathLike[str]] = None,
        token_provider: Optional[Callable[[], str]] = None,
        timeout: float = 30.0,
    ) -> None:
        self.controller_url = validate_controller_origin(controller_url)
        self.trusted_ca = validate_ca_bundle(trusted_ca)
        if timeout <= 0:
            raise ValidationError("timeout must be positive")
        self.timeout = float(timeout)

        self.token_file: Optional[str] = None
        self._token: Optional[str] = None
        self._token_provider: Optional[Callable[[], str]] = None

        if token_provider is not None:
            self._token_provider = token_provider
        elif token_file is not None and str(token_file).strip() != "":
            tf = Path(str(token_file).strip())
            if not tf.is_absolute():
                raise ValidationError("token_file must be an absolute path")
            self.token_file = os.path.normpath(str(tf))
            # Validate initial readability eagerly (fail closed at construction).
            read_token_file(self.token_file)
        elif token is not None:
            tok = token.strip()
            if not tok or any(ch in tok for ch in " \t\r\n"):
                raise ValidationError("bearer token must be non-empty without whitespace")
            self._token = tok
        else:
            raise ValidationError("token_file, token, or token_provider is required")

    def get_token(self) -> str:
        """Return the current bearer token, reloading token_file live on each call."""
        if self._token_provider is not None:
            tok = self._token_provider().strip()
            if not tok or any(ch in tok for ch in " \t\r\n"):
                raise ValidationError("token_provider returned an invalid bearer token")
            return tok
        if self.token_file is not None:
            return read_token_file(self.token_file)
        assert self._token is not None
        return self._token

    @classmethod
    def from_profile(
        cls,
        profile_dir: Optional[str | os.PathLike[str]] = None,
        *,
        timeout: float = 30.0,
    ) -> "ClientConfig":
        """Load and strictly validate a Step 16 client.json profile."""
        pdir = Path(profile_dir) if profile_dir is not None else default_profile_dir()
        path = pdir / PROFILE_FILE_NAME
        try:
            with path.open("rb") as f:
                raw = f.read(MAX_PROFILE_BYTES + 1)
        except OSError as exc:
            raise ValidationError("client.json profile not found or unreadable") from exc
        if len(raw) > MAX_PROFILE_BYTES:
            raise ValidationError("client.json exceeds 8 KiB size limit")
        if raw.startswith(b"\xef\xbb\xbf"):
            raw = raw[3:]
        try:
            text = raw.decode("utf-8")
            doc = json.loads(text)
        except (UnicodeDecodeError, ValueError) as exc:
            raise ValidationError("client.json contains invalid JSON") from exc
        if not isinstance(doc, dict):
            raise ValidationError("client.json must be a JSON object")
        unknown = set(doc.keys()) - _ALLOWED_PROFILE_FIELDS
        if unknown:
            raise ValidationError(
                "client.json contains disallowed or unknown fields "
                "(only version, controller_url, trusted_ca, token_file, updated_at are permitted)"
            )
        if doc.get("version") != PROFILE_VERSION or isinstance(doc.get("version"), bool):
            raise ValidationError(f"unsupported client.json version (expected {PROFILE_VERSION})")
        controller_url = doc.get("controller_url")
        trusted_ca = doc.get("trusted_ca")
        token_file = doc.get("token_file")
        if not isinstance(controller_url, str) or not isinstance(trusted_ca, str) or not isinstance(token_file, str):
            raise ValidationError("client.json requires string controller_url, trusted_ca, and token_file")
        return cls(
            controller_url=controller_url,
            trusted_ca=trusted_ca,
            token_file=token_file,
            timeout=timeout,
        )

    @classmethod
    def from_env(cls, *, timeout: float = 30.0) -> "ClientConfig":
        """Load configuration from FABRIC_CONTROLLER_URL, FABRIC_TRUSTED_CA, and token env vars."""
        url = os.environ.get("FABRIC_CONTROLLER_URL", "").strip()
        ca = os.environ.get("FABRIC_TRUSTED_CA", "").strip()
        token_file = os.environ.get("FABRIC_CALLER_TOKEN_FILE", "").strip()
        token = os.environ.get("FABRIC_CALLER_TOKEN", "").strip()
        if not url:
            raise ValidationError("FABRIC_CONTROLLER_URL is required")
        if not ca:
            raise ValidationError("FABRIC_TRUSTED_CA is required")
        if token_file:
            return cls(controller_url=url, trusted_ca=ca, token_file=token_file, timeout=timeout)
        if token:
            return cls(controller_url=url, trusted_ca=ca, token=token, timeout=timeout)
        raise ValidationError("FABRIC_CALLER_TOKEN_FILE or FABRIC_CALLER_TOKEN is required")

    def __repr__(self) -> str:
        auth = "token_file" if self.token_file else ("token_provider" if self._token_provider else "static_token")
        return (
            f"ClientConfig(controller_url={self.controller_url!r}, "
            f"trusted_ca={self.trusted_ca!r}, auth={auth!r}, timeout={self.timeout!r})"
        )

    __str__ = __repr__
