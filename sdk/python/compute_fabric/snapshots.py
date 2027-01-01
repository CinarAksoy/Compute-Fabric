"""Canonical workspace snapshot preparation and resumable chunked upload."""

from __future__ import annotations

import fnmatch
import hashlib
import json
import os
import stat
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Optional, Sequence

from .errors import IntegrityError, ValidationError
from .models import SnapshotUploadResult
from .transport import HTTPSTransport, new_idempotency_key

MANIFEST_VERSION = 1
DEFAULT_MAX_FILES = 2000
MAX_PATH_BYTES = 240
MAX_SEGMENT_BYTES = 128
MAX_PATH_DEPTH = 16
DEFAULT_MAX_FILE_BYTES = 256 << 20
DEFAULT_MAX_TOTAL_BYTES = 1 << 30
DEFAULT_CHUNK_SIZE = 256 << 10
MIN_CHUNK_SIZE = 32 << 10

_WINDOWS_RESERVED = frozenset(
    {
        "CON", "PRN", "AUX", "NUL",
        "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9",
        "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
    }
)

DEFAULT_EXCLUSION_PATTERNS: tuple[str, ...] = (
    ".git", ".hg", ".svn",
    ".env", ".env.*",
    "*.pem", "*.key", "*.p12", "*.pfx", "*.jks", "*.secret",
    "secrets", ".aws", ".ssh", ".npmrc", ".netrc", ".pypirc",
    "id_rsa", "id_ed25519", "credentials.json",
    ".fabric", ".compute-fabric", "worker-state",
    "node_modules", "vendor", "target", "dist", "build",
    "__pycache__", ".venv", "venv", ".cache", ".idea", ".vscode",
)


def validate_relative_path(rel: str) -> None:
    """Validate canonical POSIX relative path matching internal/workspace/manifest.go."""
    if not rel or len(rel.encode("utf-8")) > MAX_PATH_BYTES:
        raise ValidationError(f"invalid workspace path length: {rel!r}")
    if rel.startswith("/") or rel.endswith("/") or "\\" in rel or ":" in rel:
        raise ValidationError(f"workspace path must be canonical relative POSIX: {rel!r}")
    for ch in rel:
        code = ord(ch)
        if code < 0x20 or code == 0x7F or ch in '<>|"?*':
            raise ValidationError(f"workspace path contains forbidden character: {rel!r}")
    segments = rel.split("/")
    if len(segments) > MAX_PATH_DEPTH:
        raise ValidationError(f"workspace path depth exceeds limit: {rel!r}")
    for seg in segments:
        if not seg or seg in (".", "..") or len(seg.encode("utf-8")) > MAX_SEGMENT_BYTES:
            raise ValidationError(f"invalid workspace path segment: {seg!r}")
        if seg.endswith(".") or seg.endswith(" "):
            raise ValidationError(f"workspace path segment has trailing dot/space: {seg!r}")
        base = seg.split(".", 1)[0].upper()
        if base in _WINDOWS_RESERVED:
            raise ValidationError(f"workspace path uses reserved Windows name: {seg!r}")


def _matches_exclusion(rel: str, patterns: Sequence[str]) -> bool:
    segments = rel.split("/")
    base = segments[-1].lower()
    lower_segments = [s.lower() for s in segments]
    for raw_pat in patterns:
        pat = raw_pat.strip()
        if not pat:
            continue
        if "/" in pat:
            norm = pat.rstrip("/")
            if fnmatch.fnmatchcase(rel, pat) or rel == norm or rel.startswith(norm + "/"):
                return True
            continue
        lpat = pat.lower()
        if fnmatch.fnmatchcase(base, lpat):
            return True
        for seg in lower_segments:
            if fnmatch.fnmatchcase(seg, lpat):
                return True
    return False


@dataclass(frozen=True)
class PreparedSnapshot:
    manifest_digest: str
    files: tuple[dict[str, object], ...]
    blob_paths: dict[str, Path]
    total_bytes: int
    excluded: tuple[str, ...]


def prepare_snapshot(
    root: str | os.PathLike[str],
    *,
    selected_paths: Optional[Sequence[str]] = None,
    exclude_patterns: Optional[Iterable[str]] = None,
    disable_default_exclusions: bool = False,
    max_files: int = DEFAULT_MAX_FILES,
    max_file_bytes: int = DEFAULT_MAX_FILE_BYTES,
    max_total_bytes: int = DEFAULT_MAX_TOTAL_BYTES,
) -> PreparedSnapshot:
    """Walk root safely, enforce exclusions before reading files, and hash content."""
    root_path = Path(root).resolve()
    try:
        st = os.lstat(root_path)
    except OSError as exc:
        raise ValidationError("workspace root is inaccessible") from exc
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        raise ValidationError("workspace root must be a real directory (no symlinks)")

    patterns: list[str] = []
    if not disable_default_exclusions:
        patterns.extend(DEFAULT_EXCLUSION_PATTERNS)
    if exclude_patterns:
        patterns.extend(exclude_patterns)

    entries: list[dict[str, object]] = []
    blob_paths: dict[str, Path] = {}
    excluded: list[str] = []
    total_bytes = 0
    seen_folded: set[str] = set()

    def process_file(rel: str, full: Path) -> None:
        nonlocal total_bytes
        validate_relative_path(rel)
        if _matches_exclusion(rel, patterns):
            excluded.append(rel)
            return
        lst = os.lstat(full)
        if stat.S_ISLNK(lst.st_mode):
            raise ValidationError(f"symlinks are not permitted in workspace snapshots: {rel}")
        if not stat.S_ISREG(lst.st_mode):
            raise ValidationError(f"non-regular file is not permitted in workspace snapshots: {rel}")
        if lst.st_size > max_file_bytes:
            raise ValidationError(f"file exceeds max_file_bytes ({max_file_bytes}): {rel}")
        folded = rel.lower()
        if folded in seen_folded:
            raise ValidationError(f"case-colliding path in workspace: {rel}")
        seen_folded.add(folded)

        h = hashlib.sha256()
        read_bytes = 0
        with full.open("rb") as f:
            while True:
                chunk = f.read(65536)
                if not chunk:
                    break
                h.update(chunk)
                read_bytes += len(chunk)
        if read_bytes > max_file_bytes:
            raise ValidationError(f"file grew beyond max_file_bytes during capture: {rel}")
        total_bytes += read_bytes
        if total_bytes > max_total_bytes:
            raise ValidationError(f"workspace exceeds max_total_bytes ({max_total_bytes})")
        digest = h.hexdigest()
        entries.append({"path": rel, "size": read_bytes, "sha256": digest})
        blob_paths.setdefault(digest, full)
        if len(entries) > max_files:
            raise ValidationError(f"workspace exceeds max_files ({max_files})")

    if selected_paths is not None:
        for raw_rel in sorted(set(selected_paths)):
            rel = raw_rel.replace("\\", "/")
            validate_relative_path(rel)
            full = root_path.joinpath(*rel.split("/"))
            # Ensure resolved parent stays inside root_path.
            try:
                full.relative_to(root_path)
            except ValueError as exc:
                raise ValidationError(f"selected path escapes root: {rel}") from exc
            process_file(rel, full)
    else:
        def walk_dir(cur: Path, prefix: str) -> None:
            for entry in sorted(os.scandir(cur), key=lambda e: e.name):
                rel = f"{prefix}/{entry.name}" if prefix else entry.name
                lst = os.lstat(entry.path)
                if stat.S_ISLNK(lst.st_mode):
                    if _matches_exclusion(rel, patterns):
                        excluded.append(rel)
                        continue
                    raise ValidationError(f"symlinks are not permitted in workspace snapshots: {rel}")
                if stat.S_ISDIR(lst.st_mode):
                    if _matches_exclusion(rel, patterns):
                        excluded.append(rel)
                        continue
                    validate_relative_path(rel)
                    walk_dir(Path(entry.path), rel)
                elif stat.S_ISREG(lst.st_mode):
                    process_file(rel, Path(entry.path))
                else:
                    raise ValidationError(f"non-regular file is not permitted: {rel}")

        walk_dir(root_path, "")

    entries.sort(key=lambda e: str(e["path"]))
    canonical = json.dumps({"version": MANIFEST_VERSION, "files": entries}, separators=(",", ":")).encode("utf-8")
    manifest_digest = hashlib.sha256(canonical).hexdigest()
    return PreparedSnapshot(
        manifest_digest=manifest_digest,
        files=tuple(entries),
        blob_paths=blob_paths,
        total_bytes=total_bytes,
        excluded=tuple(sorted(excluded)),
    )


def upload_snapshot(
    transport: HTTPSTransport,
    root: str | os.PathLike[str],
    *,
    selected_paths: Optional[Sequence[str]] = None,
    exclude_patterns: Optional[Iterable[str]] = None,
    project_alias: Optional[str] = None,
    idempotency_key: Optional[str] = None,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    trace_id: Optional[str] = None,
) -> SnapshotUploadResult:
    """Prepare and upload a workspace snapshot via /v1/workspace-uploads."""
    if chunk_size < MIN_CHUNK_SIZE:
        chunk_size = MIN_CHUNK_SIZE
    prep = prepare_snapshot(
        root,
        selected_paths=selected_paths,
        exclude_patterns=exclude_patterns,
    )
    key = idempotency_key or new_idempotency_key("snap")
    req_body: dict[str, object] = {
        "manifest_version": MANIFEST_VERSION,
        "manifest_digest": prep.manifest_digest,
        "files": list(prep.files),
    }
    if project_alias:
        req_body["project_alias"] = project_alias

    sess = transport.request_json(
        "POST",
        "/v1/workspace-uploads",
        body=req_body,
        idempotency_key=key,
        trace_id=trace_id,
    )
    session_id = str(sess["session_id"])
    server_chunk = int(sess.get("chunk_size_bytes") or chunk_size)
    eff_chunk = min(chunk_size, server_chunk) if server_chunk > 0 else chunk_size
    missing = sess.get("missing_blobs") or []
    reused_count = int(sess.get("reused_blob_count") or 0)

    blobs_uploaded = 0
    bytes_transmitted = 0
    for item in missing:
        sha = str(item["sha256"])
        offset = int(item.get("confirmed_offset") or 0)
        expected_size = int(item.get("size") or 0)
        local_path = prep.blob_paths.get(sha)
        if local_path is None:
            raise IntegrityError(f"server requested unknown blob digest {sha}")
        with local_path.open("rb") as f:
            if expected_size == 0:
                transport.request_raw(
                    "PATCH",
                    f"/v1/workspace-uploads/{session_id}/blobs/{sha}",
                    body=b"",
                    content_type="application/octet-stream",
                    headers={"Upload-Offset": "0"},
                    trace_id=trace_id,
                )
            else:
                f.seek(offset)
                while offset < expected_size:
                    buf = f.read(eff_chunk)
                    if not buf:
                        raise IntegrityError(f"file truncated while uploading blob {sha}")
                    transport.request_raw(
                        "PATCH",
                        f"/v1/workspace-uploads/{session_id}/blobs/{sha}",
                        body=buf,
                        content_type="application/octet-stream",
                        headers={"Upload-Offset": str(offset)},
                        trace_id=trace_id,
                    )
                    offset += len(buf)
                    bytes_transmitted += len(buf)
        blobs_uploaded += 1

    committed = transport.request_json(
        "POST",
        f"/v1/workspace-uploads/{session_id}/commit",
        body={"manifest_digest": prep.manifest_digest},
        trace_id=trace_id,
    )
    return SnapshotUploadResult(
        snapshot_id=str(committed["snapshot_id"]),
        manifest_digest=prep.manifest_digest,
        file_count=len(prep.files),
        total_bytes=prep.total_bytes,
        blobs_uploaded=blobs_uploaded,
        blobs_reused=reused_count,
        bytes_transmitted=bytes_transmitted,
        excluded_count=len(prep.excluded),
        raw=dict(committed),
    )
