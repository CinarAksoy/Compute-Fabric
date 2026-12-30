"""Range-resumable, SHA-256-verified atomic artifact downloads."""

from __future__ import annotations

import hashlib
import os
import tempfile
from pathlib import Path
from typing import Optional
from urllib.parse import quote

from .errors import IntegrityError, NotFoundError
from .models import ArtifactRef
from .transport import HTTPSTransport

DEFAULT_DOWNLOAD_CHUNK = 256 << 10


def download_artifact(
    transport: HTTPSTransport,
    job_id: str,
    artifact: str | ArtifactRef,
    dest_path: str | os.PathLike[str],
    *,
    chunk_size: int = DEFAULT_DOWNLOAD_CHUNK,
    trace_id: Optional[str] = None,
) -> ArtifactRef:
    """Download an artifact in Range chunks, verify size + SHA-256, and replace atomically."""
    if isinstance(artifact, ArtifactRef):
        meta = artifact
    else:
        raw = transport.request_json(
            "GET",
            f"/v1/jobs/{quote(job_id, safe='')}/artifacts/{quote(artifact, safe='')}",
            trace_id=trace_id,
        )
        meta = ArtifactRef.from_dict(raw)

    if meta.expired:
        raise NotFoundError(
            f"artifact {meta.artifact_id} has expired",
            code="EXPIRED",
            status=410,
        )

    dest = Path(dest_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    if chunk_size <= 0:
        chunk_size = DEFAULT_DOWNLOAD_CHUNK

    fd, tmp_name = tempfile.mkstemp(prefix=".fabric-art-", dir=str(dest.parent))
    tmp_path = Path(tmp_name)
    hasher = hashlib.sha256()
    written = 0
    try:
        with os.fdopen(fd, "wb") as f:
            if meta.size > 0:
                offset = 0
                content_path = (
                    f"/v1/jobs/{quote(job_id, safe='')}/artifacts/"
                    f"{quote(meta.artifact_id, safe='')}/content"
                )
                while offset < meta.size:
                    end = min(offset + chunk_size - 1, meta.size - 1)
                    status, chunk, headers = transport.request_raw(
                        "GET",
                        content_path,
                        headers={"Range": f"bytes={offset}-{end}", "Accept": "*/*"},
                        trace_id=trace_id,
                        max_response_bytes=max(chunk_size, meta.size) + 1024,
                    )
                    hdr_sha = headers.get("x-fabric-artifact-sha256", "").strip().lower()
                    if hdr_sha and hdr_sha != meta.sha256.lower():
                        raise IntegrityError("server artifact SHA-256 header disagrees with ArtifactRef")
                    if status == 200 and offset == 0:
                        f.write(chunk)
                        hasher.update(chunk)
                        written += len(chunk)
                        break
                    want_len = end - offset + 1
                    if len(chunk) != want_len:
                        raise IntegrityError(
                            f"artifact range chunk length mismatch: got {len(chunk)} want {want_len}"
                        )
                    f.write(chunk)
                    hasher.update(chunk)
                    written += len(chunk)
                    offset += len(chunk)
            f.flush()
            os.fsync(f.fileno())

        got_sha = hasher.hexdigest()
        if written != meta.size or got_sha != meta.sha256.lower():
            raise IntegrityError(
                f"artifact integrity mismatch: size={written}/{meta.size} sha256={got_sha}/{meta.sha256}"
            )
        os.replace(tmp_path, dest)
        return meta
    except Exception:
        try:
            if tmp_path.exists():
                tmp_path.unlink()
        except OSError:
            pass
        raise
