"""Go-compatible cooperative checkpoint helper (mirrors internal/checkpoint)."""

from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Optional, Sequence

from .errors import IntegrityError, ValidationError

FORMAT_VERSION = 1
RUNTIME_VERSION = 1
EXIT_CODE_CHECKPOINTED = 75
MAX_BATCH_RECORDS = 1_000_000
MAX_MANIFEST_BYTES = 1 << 20
MAX_SEGMENT_BYTES = 64 << 20
MAX_TOTAL_BYTES = 256 << 20
MAX_SEGMENTS = 1000
MAX_GENERATIONS = 20

_SEGMENT_NAME_RE = re.compile(r"^seg-A[1-9][0-9]{0,17}-g[1-9][0-9]*-[1-9][0-9]*-[1-9][0-9]*\.dat$")
_MANIFEST_NAME_RE = re.compile(r"^gen-[1-9][0-9]*\.json$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_JOB_ID_RE = re.compile(r"^J[1-9][0-9]{0,17}$")
_ATTEMPT_ID_RE = re.compile(r"^A[1-9][0-9]{0,17}$")
_DEVICE_ID_RE = re.compile(r"^W[1-9][0-9]{0,17}$")

_MANIFEST_ALLOWED_KEYS = frozenset(
    {
        "format_version",
        "runtime_version",
        "job_id",
        "source_attempt_id",
        "device_id",
        "generation",
        "total_records",
        "processed_records",
        "input_digest",
        "segments",
    }
)
_SEGMENT_ALLOWED_KEYS = frozenset({"file", "start_id", "end_id", "bytes", "sha256"})


def batch_input_digest(total_records: int) -> str:
    return hashlib.sha256(f"fabric-batch-v1:{total_records}".encode("utf-8")).hexdigest()


def batch_record_value(record_id: int) -> str:
    return hashlib.sha256(f"fabric-record-v1:{record_id}".encode("utf-8")).digest()[:8].hex()


def batch_record_line(record_id: int) -> str:
    return f"{record_id},{batch_record_value(record_id)}\n"


def batch_reference_digest(total_records: int) -> str:
    h = hashlib.sha256()
    for rid in range(1, total_records + 1):
        h.update(batch_record_line(rid).encode("utf-8"))
    return h.hexdigest()


def manifest_filename(generation: int) -> str:
    return f"gen-{generation}.json"


def segment_filename(attempt_id: str, generation: int, start_id: int, end_id: int) -> str:
    return f"seg-{attempt_id}-g{generation}-{start_id}-{end_id}.dat"


def _same_path(a: str, b: str) -> bool:
    na = os.path.normpath(a)
    nb = os.path.normpath(b)
    if sys.platform == "win32":
        return na.lower() == nb.lower()
    return na == nb


def validate_root(root: str | os.PathLike[str]) -> str:
    raw = str(root)
    if not os.path.isabs(raw):
        raise ValidationError("checkpoint root must be absolute")
    clean = os.path.normpath(raw)
    try:
        st = os.lstat(clean)
    except OSError as exc:
        raise ValidationError(f"checkpoint root inaccessible: {exc}") from exc
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        raise ValidationError("checkpoint root must be a real directory")
    resolved = os.path.realpath(clean)
    if not _same_path(clean, resolved):
        raise ValidationError("checkpoint root must not traverse links")
    return clean


def safe_path(parent_dir: str | os.PathLike[str], name: str, *, must_exist: bool = False) -> str:
    if (
        not name
        or name in (".", "..")
        or any(ch in name for ch in ("/", "\\", ":", "\x00"))
        or os.path.basename(name) != name
    ):
        raise ValidationError("invalid checkpoint filename")
    valid_dir = validate_root(parent_dir)
    full = os.path.join(valid_dir, name)
    if not _same_path(os.path.dirname(full), valid_dir):
        raise ValidationError("path escaped root")
    try:
        st = os.lstat(full)
    except FileNotFoundError:
        if not must_exist:
            return full
        raise ValidationError(f"checkpoint entry missing: {name}")
    except OSError as exc:
        raise ValidationError(f"checkpoint entry unreadable: {exc}") from exc
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
        raise ValidationError("checkpoint entry must be a regular file")
    if not _same_path(full, os.path.realpath(full)):
        raise ValidationError("checkpoint entry must not traverse links")
    return full


def atomic_write(path: str, data: bytes) -> None:
    parent = os.path.dirname(path)
    fd, tmp = tempfile.mkstemp(prefix=".pending-", dir=parent)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def requested(request_file: str) -> bool:
    if not request_file:
        return False
    try:
        st = os.lstat(request_file)
    except OSError:
        return False
    return stat.S_ISREG(st.st_mode) and not stat.S_ISLNK(st.st_mode)


@dataclass(frozen=True)
class Segment:
    file: str
    start_id: int
    end_id: int
    bytes: int
    sha256: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "file": self.file,
            "start_id": self.start_id,
            "end_id": self.end_id,
            "bytes": self.bytes,
            "sha256": self.sha256,
        }


@dataclass(frozen=True)
class Manifest:
    format_version: int
    runtime_version: int
    job_id: str
    source_attempt_id: str
    device_id: str
    generation: int
    total_records: int
    processed_records: int
    input_digest: str
    segments: tuple[Segment, ...]

    def to_canonical_json(self) -> bytes:
        # Preserve exact Go struct field order for deterministic SHA-256 parity.
        doc = {
            "format_version": self.format_version,
            "runtime_version": self.runtime_version,
            "job_id": self.job_id,
            "source_attempt_id": self.source_attempt_id,
            "device_id": self.device_id,
            "generation": self.generation,
            "total_records": self.total_records,
            "processed_records": self.processed_records,
            "input_digest": self.input_digest,
            "segments": [s.to_dict() for s in self.segments],
        }
        return json.dumps(doc, separators=(",", ":")).encode("utf-8")


@dataclass(frozen=True)
class Summary:
    status: str
    job_id: str
    attempt_id: str
    processed_records: int
    total_records: int
    segment_count: int
    total_bytes: int
    generation: int = 0
    manifest_file: str = ""
    manifest_digest: str = ""
    output_digest: str = ""

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "status": self.status,
            "job_id": self.job_id,
            "attempt_id": self.attempt_id,
        }
        if self.generation:
            out["generation"] = self.generation
        out["processed_records"] = self.processed_records
        out["total_records"] = self.total_records
        if self.manifest_file:
            out["manifest_file"] = self.manifest_file
        if self.manifest_digest:
            out["manifest_digest"] = self.manifest_digest
        if self.output_digest:
            out["output_digest"] = self.output_digest
        out["segment_count"] = self.segment_count
        out["total_bytes"] = self.total_bytes
        return out


@dataclass(frozen=True)
class Layout:
    job_dir: str
    segments_dir: str
    manifests_dir: str
    output_dir: str
    attempt_dir: str
    stage_dir: str
    request_file: str


def prepare_layout(workspace: str | os.PathLike[str], job_id: str, attempt_id: str) -> Layout:
    if not _JOB_ID_RE.match(job_id) or not _ATTEMPT_ID_RE.match(attempt_id):
        raise ValidationError("invalid job or attempt identifier")
    ws = validate_root(workspace)
    jobs_dir = os.path.join(ws, "jobs")
    job_dir = os.path.join(jobs_dir, job_id)
    segments_dir = os.path.join(job_dir, "segments")
    manifests_dir = os.path.join(job_dir, "manifests")
    output_dir = os.path.join(job_dir, "output")
    attempts_dir = os.path.join(job_dir, "attempts")
    attempt_dir = os.path.join(attempts_dir, attempt_id)
    stage_dir = os.path.join(attempt_dir, "staging")
    for d in (jobs_dir, job_dir, segments_dir, manifests_dir, output_dir, attempts_dir, attempt_dir, stage_dir):
        os.makedirs(d, mode=0o700, exist_ok=True)
        validate_root(d)
    return Layout(
        job_dir=job_dir,
        segments_dir=segments_dir,
        manifests_dir=manifests_dir,
        output_dir=output_dir,
        attempt_dir=attempt_dir,
        stage_dir=stage_dir,
        request_file=os.path.join(attempt_dir, "checkpoint.request"),
    )


def _validate_manifest_fields(m: Manifest) -> None:
    if m.format_version != FORMAT_VERSION or m.runtime_version != RUNTIME_VERSION:
        raise IntegrityError("unsupported checkpoint format or runtime version")
    if (
        not _JOB_ID_RE.match(m.job_id)
        or not _ATTEMPT_ID_RE.match(m.source_attempt_id)
        or not _DEVICE_ID_RE.match(m.device_id)
    ):
        raise IntegrityError("invalid manifest identity fields")
    if m.generation < 1 or m.generation > MAX_GENERATIONS + 1:
        raise IntegrityError("invalid manifest generation")
    if m.total_records < 1 or m.total_records > MAX_BATCH_RECORDS or m.processed_records > m.total_records:
        raise IntegrityError("invalid manifest record bounds")
    if not _SHA256_RE.match(m.input_digest) or m.input_digest != batch_input_digest(m.total_records):
        raise IntegrityError("manifest input digest mismatch")
    if len(m.segments) > MAX_SEGMENTS:
        raise IntegrityError("manifest exceeds segment limit")
    if m.processed_records == 0:
        if len(m.segments) != 0:
            raise IntegrityError("zero progress manifest must have no segments")
        return
    if len(m.segments) == 0:
        raise IntegrityError("non-zero progress manifest missing segments")
    expected_start = 1
    total_bytes = 0
    seen: set[str] = set()
    for seg in m.segments:
        if not _SEGMENT_NAME_RE.match(seg.file) or seg.file in seen:
            raise IntegrityError("invalid or duplicate segment filename")
        seen.add(seg.file)
        if seg.start_id != expected_start or seg.end_id < seg.start_id or seg.end_id > m.total_records:
            raise IntegrityError("non-contiguous or out-of-bounds segment range")
        if seg.bytes <= 0 or seg.bytes > MAX_SEGMENT_BYTES:
            raise IntegrityError("invalid segment byte count")
        total_bytes += seg.bytes
        if total_bytes > MAX_TOTAL_BYTES:
            raise IntegrityError("cumulative segment bytes exceed limit")
        if not _SHA256_RE.match(seg.sha256):
            raise IntegrityError("invalid segment checksum format")
        expected_start = seg.end_id + 1
    if expected_start - 1 != m.processed_records:
        raise IntegrityError("segment coverage does not match processed records")


def _verify_segment_file(path: str, seg: Segment) -> None:
    st = os.lstat(path)
    if st.st_size != seg.bytes:
        raise IntegrityError("segment byte length mismatch")
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for rid in range(seg.start_id, seg.end_id + 1):
            raw_line = f.readline()
            if not raw_line or not raw_line.endswith(b"\n"):
                raise IntegrityError("unexpected EOF in segment")
            h.update(raw_line)
            expected = batch_record_line(rid).encode("utf-8")
            if raw_line != expected:
                raise IntegrityError(f"record {rid} mismatch")
        if f.read(1):
            raise IntegrityError("unexpected trailing records in segment")
    if h.hexdigest() != seg.sha256:
        raise IntegrityError("segment SHA-256 digest mismatch")


def verify_manifest(
    job_dir: str | os.PathLike[str],
    manifest_rel_dir: str,
    manifest_name: str,
    *,
    format_version: int = FORMAT_VERSION,
    runtime_version: int = RUNTIME_VERSION,
    job_id: str = "",
    source_attempt_id: str = "",
    device_id: str = "",
    total_records: int = 0,
    input_digest: str = "",
    manifest_digest: str = "",
    generation: int = 0,
    processed_records: Optional[int] = None,
) -> tuple[Manifest, str, int]:
    """Strictly verify a manifest and every referenced segment file."""
    valid_job = validate_root(job_dir)
    if manifest_rel_dir not in ("manifests", "output"):
        raise ValidationError("invalid manifest directory")
    if manifest_rel_dir == "manifests" and not _MANIFEST_NAME_RE.match(manifest_name):
        raise ValidationError("unexpected manifest filename")
    if manifest_rel_dir == "output" and manifest_name != "final-manifest.json":
        raise ValidationError("unexpected output manifest filename")
    mdir = validate_root(os.path.join(valid_job, manifest_rel_dir))
    mpath = safe_path(mdir, manifest_name, must_exist=True)
    st = os.lstat(mpath)
    if st.st_size <= 0 or st.st_size > MAX_MANIFEST_BYTES:
        raise IntegrityError("manifest size out of bounds")
    with open(mpath, "rb") as f:
        raw = f.read()
    digest = hashlib.sha256(raw).hexdigest()
    if manifest_digest and digest != manifest_digest:
        raise IntegrityError("manifest digest mismatch")
    try:
        doc = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise IntegrityError("malformed manifest JSON") from exc
    if not isinstance(doc, dict) or not set(doc.keys()).issubset(_MANIFEST_ALLOWED_KEYS):
        raise IntegrityError("manifest contains unknown fields")
    raw_segs = doc.get("segments")
    if not isinstance(raw_segs, list):
        raise IntegrityError("manifest segments must be a list")
    segs: list[Segment] = []
    for item in raw_segs:
        if not isinstance(item, dict) or not set(item.keys()).issubset(_SEGMENT_ALLOWED_KEYS):
            raise IntegrityError("manifest segment contains unknown fields")
        segs.append(
            Segment(
                file=str(item["file"]),
                start_id=int(item["start_id"]),
                end_id=int(item["end_id"]),
                bytes=int(item["bytes"]),
                sha256=str(item["sha256"]),
            )
        )
    m = Manifest(
        format_version=int(doc["format_version"]),
        runtime_version=int(doc["runtime_version"]),
        job_id=str(doc["job_id"]),
        source_attempt_id=str(doc["source_attempt_id"]),
        device_id=str(doc["device_id"]),
        generation=int(doc["generation"]),
        total_records=int(doc["total_records"]),
        processed_records=int(doc["processed_records"]),
        input_digest=str(doc["input_digest"]),
        segments=tuple(segs),
    )
    _validate_manifest_fields(m)
    if format_version and m.format_version != format_version:
        raise IntegrityError("manifest format version mismatch")
    if runtime_version and m.runtime_version != runtime_version:
        raise IntegrityError("manifest runtime version mismatch")
    if job_id and m.job_id != job_id:
        raise IntegrityError("manifest job ID mismatch")
    if source_attempt_id and m.source_attempt_id != source_attempt_id:
        raise IntegrityError("manifest source attempt mismatch")
    if device_id and m.device_id != device_id:
        raise IntegrityError("manifest device ID mismatch")
    if total_records and m.total_records != total_records:
        raise IntegrityError("manifest total records mismatch")
    if input_digest and m.input_digest != input_digest:
        raise IntegrityError("manifest input digest mismatch")
    if generation and m.generation != generation:
        raise IntegrityError("manifest generation mismatch")
    if processed_records is not None and m.processed_records != processed_records:
        raise IntegrityError("manifest processed records mismatch")

    segments_dir = validate_root(os.path.join(valid_job, "segments"))
    total_bytes = 0
    for seg in m.segments:
        spath = safe_path(segments_dir, seg.file, must_exist=True)
        _verify_segment_file(spath, seg)
        total_bytes += seg.bytes
    return m, digest, total_bytes


def verify_final_output(
    job_dir: str | os.PathLike[str],
    *,
    job_id: str = "",
    device_id: str = "",
    total_records: int = 0,
    input_digest: str = "",
    manifest_digest: str = "",
) -> tuple[Manifest, str]:
    m, _, _ = verify_manifest(
        job_dir,
        "output",
        "final-manifest.json",
        job_id=job_id,
        device_id=device_id,
        total_records=total_records,
        input_digest=input_digest,
        manifest_digest=manifest_digest,
    )
    if m.processed_records != m.total_records:
        raise IntegrityError("final output is incomplete")
    segments_dir = validate_root(os.path.join(validate_root(job_dir), "segments"))
    h = hashlib.sha256()
    for seg in m.segments:
        spath = safe_path(segments_dir, seg.file, must_exist=True)
        with open(spath, "rb") as f:
            while True:
                buf = f.read(65536)
                if not buf:
                    break
                h.update(buf)
    digest = h.hexdigest()
    if digest != batch_reference_digest(m.total_records):
        raise IntegrityError("final output digest disagrees with reference")
    return m, digest


class CheckpointHelper:
    """Cooperative checkpoint helper wire-compatible with Go internal/checkpoint."""

    def __init__(
        self,
        *,
        job_dir: str,
        job_id: str,
        attempt_id: str,
        device_id: str,
        total_records: int,
        request_file: str,
        stage_dir: str,
        next_generation: int = 1,
        prev_segments: Sequence[Segment] = (),
        start_record: int = 1,
        source_device_id: Optional[str] = None,
    ) -> None:
        self.job_dir = job_dir
        self.job_id = job_id
        self.attempt_id = attempt_id
        self.device_id = device_id
        self.source_device_id = source_device_id or device_id
        self.total_records = total_records
        self.request_file = request_file
        self.stage_dir = stage_dir
        self.next_generation = next_generation
        self.prev_segments: list[Segment] = list(prev_segments)
        self.start_record = start_record
        self._recorded_segments: list[Segment] = list(prev_segments)
        self._last_processed = start_record - 1

    @classmethod
    def open(
        cls,
        job_dir: str | os.PathLike[str],
        job_id: str,
        attempt_id: str,
        device_id: str,
        total_records: int,
        request_file: str | os.PathLike[str],
        stage_dir: str | os.PathLike[str],
        *,
        resume_manifest: str = "",
        resume_digest: str = "",
        resume_generation: int = 0,
        source_device_id: Optional[str] = None,
    ) -> "CheckpointHelper":
        valid_job = validate_root(job_dir)
        valid_stage = validate_root(stage_dir)
        effective_source_device = source_device_id or device_id
        if (
            not _JOB_ID_RE.match(job_id)
            or not _ATTEMPT_ID_RE.match(attempt_id)
            or not _DEVICE_ID_RE.match(device_id)
            or not _DEVICE_ID_RE.match(effective_source_device)
        ):
            raise ValidationError("invalid job, attempt, or device ID")
        if total_records < 1 or total_records > MAX_BATCH_RECORDS:
            raise ValidationError("total_records out of bounds")
        prev_segments: tuple[Segment, ...] = ()
        next_gen = 1
        start_rec = 1
        if resume_manifest:
            m, _, _ = verify_manifest(
                valid_job,
                "manifests",
                resume_manifest,
                job_id=job_id,
                device_id=effective_source_device,
                total_records=total_records,
                input_digest=batch_input_digest(total_records),
                manifest_digest=resume_digest,
                generation=resume_generation,
            )
            prev_segments = m.segments
            next_gen = m.generation + 1
            start_rec = m.processed_records + 1
        return cls(
            job_dir=valid_job,
            job_id=job_id,
            attempt_id=attempt_id,
            device_id=device_id,
            total_records=total_records,
            request_file=str(request_file),
            stage_dir=valid_stage,
            next_generation=next_gen,
            prev_segments=prev_segments,
            start_record=start_rec,
            source_device_id=effective_source_device,
        )

    def should_checkpoint(self) -> bool:
        return requested(self.request_file)

    def record_segment(self, start_id: int, end_id: int, payload: bytes) -> Segment:
        """Atomically stage and publish one immutable contiguous segment."""
        if end_id < start_id:
            raise ValidationError("segment end_id must be >= start_id")
        if start_id != self._last_processed + 1 or end_id > self.total_records:
            raise ValidationError("segment range is not contiguous with prior progress")
        prev_bytes = sum(s.bytes for s in self._recorded_segments)
        if len(payload) <= 0 or len(payload) > MAX_SEGMENT_BYTES or prev_bytes + len(payload) > MAX_TOTAL_BYTES:
            raise ValidationError("checkpoint output size limit exceeded")
        segments_dir = validate_root(os.path.join(self.job_dir, "segments"))
        seg_name = segment_filename(self.attempt_id, self.next_generation, start_id, end_id)
        target = safe_path(segments_dir, seg_name, must_exist=False)
        if os.path.exists(target):
            raise IntegrityError("immutable segment file already exists")
        fd, stage_path = tempfile.mkstemp(prefix=".seg-", dir=self.stage_dir)
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(payload)
                f.flush()
                os.fsync(f.fileno())
            try:
                os.replace(stage_path, target)
            except OSError:
                atomic_write(target, payload)
                os.unlink(stage_path)
        except Exception:
            try:
                if os.path.exists(stage_path):
                    os.unlink(stage_path)
            except OSError:
                pass
            raise
        seg = Segment(
            file=seg_name,
            start_id=start_id,
            end_id=end_id,
            bytes=len(payload),
            sha256=hashlib.sha256(payload).hexdigest(),
        )
        self._recorded_segments.append(seg)
        self._last_processed = end_id
        return seg

    def _build_manifest(self) -> Manifest:
        m = Manifest(
            format_version=FORMAT_VERSION,
            runtime_version=RUNTIME_VERSION,
            job_id=self.job_id,
            source_attempt_id=self.attempt_id,
            device_id=self.device_id,
            generation=self.next_generation,
            total_records=self.total_records,
            processed_records=self._last_processed,
            input_digest=batch_input_digest(self.total_records),
            segments=tuple(self._recorded_segments),
        )
        _validate_manifest_fields(m)
        return m

    def save_checkpoint(self) -> Summary:
        """Atomically publish manifests/gen-<N>.json and return CHECKPOINTED Summary."""
        manifests_dir = validate_root(os.path.join(self.job_dir, "manifests"))
        m = self._build_manifest()
        raw = m.to_canonical_json()
        if len(raw) > MAX_MANIFEST_BYTES:
            raise ValidationError("manifest exceeds maximum size")
        mname = manifest_filename(self.next_generation)
        target = safe_path(manifests_dir, mname, must_exist=False)
        atomic_write(target, raw)
        digest = hashlib.sha256(raw).hexdigest()
        return Summary(
            status="CHECKPOINTED",
            job_id=self.job_id,
            attempt_id=self.attempt_id,
            generation=self.next_generation,
            processed_records=m.processed_records,
            total_records=m.total_records,
            manifest_file=mname,
            manifest_digest=digest,
            segment_count=len(m.segments),
            total_bytes=sum(s.bytes for s in m.segments),
        )

    def complete(self) -> Summary:
        """Atomically publish output/final-manifest.json, verify output, and return COMPLETED Summary."""
        output_dir = validate_root(os.path.join(self.job_dir, "output"))
        m = self._build_manifest()
        raw = m.to_canonical_json()
        if len(raw) > MAX_MANIFEST_BYTES:
            raise ValidationError("manifest exceeds maximum size")
        target = safe_path(output_dir, "final-manifest.json", must_exist=False)
        atomic_write(target, raw)
        digest = hashlib.sha256(raw).hexdigest()
        _, output_digest = verify_final_output(
            self.job_dir,
            job_id=self.job_id,
            device_id=self.device_id,
            total_records=self.total_records,
            input_digest=batch_input_digest(self.total_records),
            manifest_digest=digest,
        )
        return Summary(
            status="COMPLETED",
            job_id=self.job_id,
            attempt_id=self.attempt_id,
            processed_records=m.processed_records,
            total_records=m.total_records,
            output_digest=output_digest,
            segment_count=len(m.segments),
            total_bytes=sum(s.bytes for s in m.segments),
        )

    def run(self, *, on_record: Optional[Callable[[int], None]] = None) -> Summary:
        """Execute canonical batch records from start_record..total_records with cooperative polling."""
        buf = bytearray()
        new_start = self.start_record
        last = self.start_record - 1
        interrupted = False
        for rid in range(self.start_record, self.total_records + 1):
            if self.should_checkpoint():
                interrupted = True
                break
            buf.extend(batch_record_line(rid).encode("utf-8"))
            last = rid
            if on_record is not None:
                on_record(rid)
            if rid < self.total_records and self.should_checkpoint():
                interrupted = True
                break
        if last >= new_start:
            self.record_segment(new_start, last, bytes(buf))
        if interrupted:
            return self.save_checkpoint()
        return self.complete()

    @staticmethod
    def verify_manifest(
        job_dir: str | os.PathLike[str],
        manifest_rel_dir: str,
        manifest_name: str,
        **kwargs: Any,
    ) -> tuple[Manifest, str, int]:
        return verify_manifest(job_dir, manifest_rel_dir, manifest_name, **kwargs)


class UserCheckpoint:
    """Ergonomic helper for custom Python scripts run via `fabric run --checkpoint -- python train.py`.

    Reads `FABRIC_CHECKPOINT_STATE_DIR` and `FABRIC_CHECKPOINT_REQUEST_FILE` injected by the Worker.
    When running locally outside Compute Fabric, `should_checkpoint()` returns False and `load_*`
    reads from an optional local fallback directory.
    """

    def __init__(
        self,
        state_dir: Optional[str] = None,
        request_file: Optional[str] = None,
        exit_code: int = EXIT_CODE_CHECKPOINTED,
    ) -> None:
        self.state_dir = state_dir or ""
        self.request_file = request_file or ""
        self.exit_code = exit_code

    @classmethod
    def from_env(cls, *, fallback_dir: Optional[str | os.PathLike[str]] = None) -> "UserCheckpoint":
        state_dir = os.environ.get("FABRIC_CHECKPOINT_STATE_DIR", "").strip()
        if not state_dir and fallback_dir is not None:
            state_dir = os.path.abspath(str(fallback_dir))
            os.makedirs(state_dir, exist_ok=True)
        req_file = os.environ.get("FABRIC_CHECKPOINT_REQUEST_FILE", "").strip()
        raw_code = os.environ.get("FABRIC_CHECKPOINT_EXIT_CODE", "").strip()
        code = int(raw_code) if raw_code.isdigit() else EXIT_CODE_CHECKPOINTED
        return cls(state_dir=state_dir, request_file=req_file, exit_code=code)

    @property
    def enabled(self) -> bool:
        return bool(self.state_dir)

    def should_checkpoint(self) -> bool:
        return requested(self.request_file)

    def load_bytes(self, filename: str = "state.bin") -> Optional[bytes]:
        if not self.state_dir:
            return None
        path = safe_path(self.state_dir, filename, must_exist=False)
        if not os.path.exists(path):
            return None
        with open(path, "rb") as f:
            return f.read()

    def load_json(self, filename: str = "state.json") -> Optional[Any]:
        raw = self.load_bytes(filename)
        if raw is None:
            return None
        return json.loads(raw.decode("utf-8"))

    def save_bytes(
        self,
        data: bytes,
        *,
        filename: str = "state.bin",
        step: Optional[int] = None,
        total_steps: Optional[int] = None,
    ) -> str:
        if not self.state_dir:
            raise ValidationError("FABRIC_CHECKPOINT_STATE_DIR is not configured")
        target = safe_path(self.state_dir, filename, must_exist=False)
        atomic_write(target, bytes(data))
        if step is not None and total_steps is not None:
            prog_path = safe_path(self.state_dir, "_fabric_progress.json", must_exist=False)
            prog = json.dumps(
                {"processed_records": int(step), "total_records": int(total_steps)},
                separators=(",", ":"),
            ).encode("utf-8")
            atomic_write(prog_path, prog)
        return target

    def save_json(
        self,
        obj: Any,
        *,
        filename: str = "state.json",
        step: Optional[int] = None,
        total_steps: Optional[int] = None,
    ) -> str:
        payload = json.dumps(obj, sort_keys=True).encode("utf-8")
        return self.save_bytes(payload, filename=filename, step=step, total_steps=total_steps)

    def save_json_and_exit(
        self,
        obj: Any,
        *,
        filename: str = "state.json",
        step: Optional[int] = None,
        total_steps: Optional[int] = None,
    ) -> None:
        self.save_json(obj, filename=filename, step=step, total_steps=total_steps)
        raise SystemExit(self.exit_code)
