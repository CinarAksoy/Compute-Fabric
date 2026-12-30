"""Frozen dataclass models for Compute Fabric OpenAPI v1.9.0 responses."""

from __future__ import annotations

import base64
from dataclasses import dataclass, field
from typing import Any, Mapping, Optional


def _dict(v: Any) -> dict[str, Any]:
    return dict(v) if isinstance(v, Mapping) else {}


def _list_dicts(v: Any) -> tuple[dict[str, Any], ...]:
    if not isinstance(v, list):
        return ()
    return tuple(dict(x) for x in v if isinstance(x, Mapping))


def decode_output_text(output_obj: Optional[Mapping[str, Any]]) -> str:
    """Decode a Controller CapturedOutput ({data: base64, truncated: bool}) to UTF-8 text."""
    if not output_obj:
        return ""
    raw = output_obj.get("data")
    if not isinstance(raw, str) or not raw:
        return ""
    return base64.b64decode(raw).decode("utf-8", errors="replace")


@dataclass(frozen=True)
class Device:
    device_id: str
    display_name: str
    registration_status: str
    availability: str
    fresh: bool
    slot_reserved: bool
    last_heartbeat_at: Optional[str] = None
    capabilities: dict[str, Any] = field(default_factory=dict)
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "Device":
        return cls(
            device_id=str(d.get("device_id", "")),
            display_name=str(d.get("display_name", "")),
            registration_status=str(d.get("registration_status", "")),
            availability=str(d.get("availability", "")),
            fresh=bool(d.get("fresh", False)),
            slot_reserved=bool(d.get("slot_reserved", False)),
            last_heartbeat_at=d.get("last_heartbeat_at"),
            capabilities=_dict(d.get("capabilities")),
            raw=dict(d),
        )


@dataclass(frozen=True)
class CheckpointPolicy:
    version: int = 1
    format_version: int = 1
    runtime_version: int = 1
    migratable: Optional[bool] = None
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "CheckpointPolicy":
        return cls(
            version=int(d.get("version", 1)),
            format_version=int(d.get("format_version", 1)),
            runtime_version=int(d.get("runtime_version", 1)),
            migratable=bool(d["migratable"]) if d.get("migratable") is not None else None,
            raw=dict(d),
        )

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "version": self.version,
            "format_version": self.format_version,
            "runtime_version": self.runtime_version,
        }
        if self.migratable is not None:
            out["migratable"] = self.migratable
        return out


@dataclass(frozen=True)
class CheckpointRef:
    checkpoint_id: str
    job_id: str
    source_attempt_id: str
    device_id: str
    format_version: int
    runtime_version: int
    processed_records: int
    total_records: int
    input_digest: str
    manifest_digest: str
    generation: int
    storage_mode: Optional[str] = None
    portable: Optional[bool] = None
    source_os: Optional[str] = None
    source_arch: Optional[str] = None
    durable_blob_count: Optional[int] = None
    durable_bytes: Optional[int] = None
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "CheckpointRef":
        return cls(
            checkpoint_id=str(d.get("checkpoint_id", "")),
            job_id=str(d.get("job_id", "")),
            source_attempt_id=str(d.get("source_attempt_id", "")),
            device_id=str(d.get("device_id", "")),
            format_version=int(d.get("format_version", 0)),
            runtime_version=int(d.get("runtime_version", 0)),
            processed_records=int(d.get("processed_records", 0)),
            total_records=int(d.get("total_records", 0)),
            input_digest=str(d.get("input_digest", "")),
            manifest_digest=str(d.get("manifest_digest", "")),
            generation=int(d.get("generation", 0)),
            storage_mode=d.get("storage_mode"),
            portable=bool(d["portable"]) if d.get("portable") is not None else None,
            source_os=d.get("source_os"),
            source_arch=d.get("source_arch"),
            durable_blob_count=(
                int(d["durable_blob_count"]) if d.get("durable_blob_count") is not None else None
            ),
            durable_bytes=int(d["durable_bytes"]) if d.get("durable_bytes") is not None else None,
            raw=dict(d),
        )


@dataclass(frozen=True)
class Attempt:
    attempt_id: str
    worker_id: str
    fencing_token: str = ""
    state: str = ""
    lease_expires_at: Optional[str] = None
    selected_gpu_id: Optional[str] = None
    resume_checkpoint_id: Optional[str] = None
    committed_checkpoint_id: Optional[str] = None
    migrated_from_device_id: Optional[str] = None
    decline_reason: Optional[str] = None
    decline_detail: Optional[str] = None
    profile_revision: Optional[str] = None
    image_digest: Optional[str] = None
    result: Optional[dict[str, Any]] = None
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "Attempt":
        res = d.get("result")
        return cls(
            attempt_id=str(d.get("attempt_id", "")),
            worker_id=str(d.get("worker_id", "")),
            fencing_token=str(d.get("fencing_token", "")),
            state=str(d.get("state", "")),
            lease_expires_at=d.get("lease_expires_at"),
            selected_gpu_id=d.get("selected_gpu_id"),
            resume_checkpoint_id=d.get("resume_checkpoint_id"),
            committed_checkpoint_id=d.get("committed_checkpoint_id"),
            migrated_from_device_id=d.get("migrated_from_device_id"),
            decline_reason=d.get("decline_reason"),
            decline_detail=d.get("decline_detail"),
            profile_revision=d.get("profile_revision"),
            image_digest=d.get("image_digest"),
            result=dict(res) if isinstance(res, Mapping) else None,
            raw=dict(d),
        )


@dataclass(frozen=True)
class AttemptTimelineEntry:
    attempt_id: str
    worker_id: str
    state: str = ""
    migrated_from_device_id: Optional[str] = None
    pause_reason: Optional[str] = None
    decline_reason: Optional[str] = None
    staging_ms: Optional[int] = None
    runtime_ms: Optional[int] = None
    checkpoint_ms: Optional[int] = None
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "AttemptTimelineEntry":
        return cls(
            attempt_id=str(d.get("attempt_id", "")),
            worker_id=str(d.get("worker_id", "")),
            state=str(d.get("state", "")),
            migrated_from_device_id=d.get("migrated_from_device_id"),
            pause_reason=d.get("pause_reason"),
            decline_reason=d.get("decline_reason"),
            staging_ms=int(d["staging_ms"]) if d.get("staging_ms") is not None else None,
            runtime_ms=int(d["runtime_ms"]) if d.get("runtime_ms") is not None else None,
            checkpoint_ms=int(d["checkpoint_ms"]) if d.get("checkpoint_ms") is not None else None,
            raw=dict(d),
        )


@dataclass(frozen=True)
class SubmitJobResult:
    job_id: str
    replayed: bool = False
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "SubmitJobResult":
        return cls(
            job_id=str(d.get("job_id", "")),
            replayed=bool(d.get("replayed", False)),
            raw=dict(d),
        )


@dataclass(frozen=True)
class PauseJobResult:
    job_id: str
    state: str
    pause_pending: bool = False
    replayed: bool = False
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "PauseJobResult":
        return cls(
            job_id=str(d.get("job_id", "")),
            state=str(d.get("state", "")),
            pause_pending=bool(d.get("pause_pending", False)),
            replayed=bool(d.get("replayed", False)),
            raw=dict(d),
        )


@dataclass(frozen=True)
class ResumeJobResult:
    job_id: str
    state: str
    replayed: bool = False
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "ResumeJobResult":
        return cls(
            job_id=str(d.get("job_id", "")),
            state=str(d.get("state", "")),
            replayed=bool(d.get("replayed", False)),
            raw=dict(d),
        )


@dataclass(frozen=True)
class CancelJobResult:
    job_id: str
    state: str
    disposition: str = ""
    cancel_pending: bool = False
    cancellation_outcome: Optional[str] = None
    replayed: bool = False
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "CancelJobResult":
        return cls(
            job_id=str(d.get("job_id", "")),
            state=str(d.get("state", "")),
            disposition=str(d.get("disposition", "")),
            cancel_pending=bool(d.get("cancel_pending", False)),
            cancellation_outcome=d.get("cancellation_outcome"),
            replayed=bool(d.get("replayed", False)),
            raw=dict(d),
        )


@dataclass(frozen=True)
class Job:
    job_id: str
    state: str
    spec: dict[str, Any]
    execution_attempts_used: int = 0
    pause_reason: Optional[str] = None
    pause_pending: bool = False
    cancel_pending: bool = False
    cancellation_outcome: Optional[str] = None
    failure_detail: Optional[str] = None
    project_alias: Optional[str] = None
    approval_id: Optional[str] = None
    session_id: Optional[str] = None
    trace_id: Optional[str] = None
    current_checkpoint: Optional[CheckpointRef] = None
    latest_attempt: Optional[dict[str, Any]] = None
    raw: dict[str, Any] = field(default_factory=dict)

    @property
    def stdout_text(self) -> str:
        if not self.latest_attempt:
            return ""
        res = self.latest_attempt.get("result")
        if not isinstance(res, Mapping):
            return ""
        return decode_output_text(res.get("stdout"))

    @property
    def stderr_text(self) -> str:
        if not self.latest_attempt:
            return ""
        res = self.latest_attempt.get("result")
        if not isinstance(res, Mapping):
            return ""
        return decode_output_text(res.get("stderr"))

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "Job":
        cp = d.get("current_checkpoint")
        la = d.get("latest_attempt")
        return cls(
            job_id=str(d.get("job_id", "")),
            state=str(d.get("state", "")),
            spec=_dict(d.get("spec")),
            execution_attempts_used=int(d.get("execution_attempts_used", 0)),
            pause_reason=d.get("pause_reason"),
            pause_pending=bool(d.get("pause_pending", False)),
            cancel_pending=bool(d.get("cancel_pending", False)),
            cancellation_outcome=d.get("cancellation_outcome"),
            failure_detail=d.get("failure_detail"),
            project_alias=d.get("project_alias"),
            approval_id=d.get("approval_id"),
            session_id=d.get("session_id"),
            trace_id=d.get("trace_id"),
            current_checkpoint=CheckpointRef.from_dict(cp) if isinstance(cp, Mapping) else None,
            latest_attempt=dict(la) if isinstance(la, Mapping) else None,
            raw=dict(d),
        )


@dataclass(frozen=True)
class JobSummary:
    job_id: str
    subject: str
    command_id: str
    state: str
    execution_attempts_used: int = 0
    project_alias: Optional[str] = None
    session_id: Optional[str] = None
    trace_id: Optional[str] = None
    pause_reason: Optional[str] = None
    pause_pending: bool = False
    cancel_pending: bool = False
    current_checkpoint: Optional[CheckpointRef] = None
    latest_attempt: Optional[dict[str, Any]] = None
    created_at: Optional[str] = None
    updated_at: Optional[str] = None
    completed_at: Optional[str] = None
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "JobSummary":
        cp = d.get("current_checkpoint")
        la = d.get("latest_attempt")
        return cls(
            job_id=str(d.get("job_id", "")),
            subject=str(d.get("subject", "")),
            command_id=str(d.get("command_id", "")),
            state=str(d.get("state", "")),
            execution_attempts_used=int(d.get("execution_attempts_used", 0)),
            project_alias=d.get("project_alias"),
            session_id=d.get("session_id"),
            trace_id=d.get("trace_id"),
            pause_reason=d.get("pause_reason"),
            pause_pending=bool(d.get("pause_pending", False)),
            cancel_pending=bool(d.get("cancel_pending", False)),
            current_checkpoint=CheckpointRef.from_dict(cp) if isinstance(cp, Mapping) else None,
            latest_attempt=dict(la) if isinstance(la, Mapping) else None,
            created_at=d.get("created_at"),
            updated_at=d.get("updated_at"),
            completed_at=d.get("completed_at"),
            raw=dict(d),
        )


@dataclass(frozen=True)
class JobList:
    jobs: tuple[JobSummary, ...]
    next_cursor: str = ""
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "JobList":
        items = d.get("jobs") or []
        return cls(
            jobs=tuple(JobSummary.from_dict(x) for x in items if isinstance(x, Mapping)),
            next_cursor=str(d.get("next_cursor") or ""),
            raw=dict(d),
        )


@dataclass(frozen=True)
class ArtifactRef:
    artifact_id: str
    job_id: str
    attempt_id: str
    name: str
    media_type: str
    size: int
    sha256: str
    created_at: Optional[str] = None
    expires_at: Optional[str] = None
    expired: bool = False
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "ArtifactRef":
        return cls(
            artifact_id=str(d.get("artifact_id", "")),
            job_id=str(d.get("job_id", "")),
            attempt_id=str(d.get("attempt_id", "")),
            name=str(d.get("name", "")),
            media_type=str(d.get("media_type", "")),
            size=int(d.get("size", 0)),
            sha256=str(d.get("sha256", "")),
            created_at=d.get("created_at"),
            expires_at=d.get("expires_at"),
            expired=bool(d.get("expired", False)),
            raw=dict(d),
        )


@dataclass(frozen=True)
class ArtifactList:
    job_id: str
    attempt_id: str
    artifacts: tuple[ArtifactRef, ...]
    next_cursor: str = ""
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "ArtifactList":
        items = d.get("artifacts") or []
        return cls(
            job_id=str(d.get("job_id", "")),
            attempt_id=str(d.get("attempt_id", "")),
            artifacts=tuple(ArtifactRef.from_dict(x) for x in items if isinstance(x, Mapping)),
            next_cursor=str(d.get("next_cursor") or ""),
            raw=dict(d),
        )


@dataclass(frozen=True)
class SnapshotUploadResult:
    snapshot_id: str
    manifest_digest: str
    file_count: int
    total_bytes: int
    blobs_uploaded: int
    blobs_reused: int
    bytes_transmitted: int
    excluded_count: int
    raw: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Approval:
    approval_id: str
    owner: str
    requester_subject: str
    operation: str
    state: str
    project_alias: str = ""
    snapshot_id: str = ""
    manifest_digest: str = ""
    profile_id: str = ""
    profile_revision: str = ""
    submission_key: str = ""
    decided_by: Optional[str] = None
    decision_note: Optional[str] = None
    consumed_job_id: Optional[str] = None
    replayed: bool = False
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "Approval":
        return cls(
            approval_id=str(d.get("approval_id", "")),
            owner=str(d.get("owner", "")),
            requester_subject=str(d.get("requester_subject", "")),
            operation=str(d.get("operation", "")),
            state=str(d.get("state", "")),
            project_alias=str(d.get("project_alias", "")),
            snapshot_id=str(d.get("snapshot_id", "")),
            manifest_digest=str(d.get("manifest_digest", "")),
            profile_id=str(d.get("profile_id", "")),
            profile_revision=str(d.get("profile_revision", "")),
            submission_key=str(d.get("submission_key", "")),
            decided_by=d.get("decided_by"),
            decision_note=d.get("decision_note"),
            consumed_job_id=d.get("consumed_job_id"),
            replayed=bool(d.get("replayed", False)),
            raw=dict(d),
        )


@dataclass(frozen=True)
class AgentSession:
    session_id: str
    owner: str
    subject: str
    state: str
    version: int
    state_json: Any = None
    project_alias: Optional[str] = None
    close_reason: Optional[str] = None
    trace_id: Optional[str] = None
    created_at: Optional[str] = None
    updated_at: Optional[str] = None
    expires_at: Optional[str] = None
    closed_at: Optional[str] = None
    replayed: bool = False
    jobs: tuple[dict[str, Any], ...] = ()
    approvals: tuple[dict[str, Any], ...] = ()
    artifacts: tuple[dict[str, Any], ...] = ()
    usage_summary: dict[str, Any] = field(default_factory=dict)
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "AgentSession":
        return cls(
            session_id=str(d.get("session_id", "")),
            owner=str(d.get("owner", "")),
            subject=str(d.get("subject", "")),
            state=str(d.get("state", "")),
            version=int(d.get("version", 0)),
            state_json=d.get("state_json"),
            project_alias=d.get("project_alias"),
            close_reason=d.get("close_reason"),
            trace_id=d.get("trace_id"),
            created_at=d.get("created_at"),
            updated_at=d.get("updated_at"),
            expires_at=d.get("expires_at"),
            closed_at=d.get("closed_at"),
            replayed=bool(d.get("replayed", False)),
            jobs=_list_dicts(d.get("jobs")),
            approvals=_list_dicts(d.get("approvals")),
            artifacts=_list_dicts(d.get("artifacts")),
            usage_summary=_dict(d.get("usage_summary")),
            raw=dict(d),
        )


@dataclass(frozen=True)
class UsageRecord:
    id: int
    session_id: str
    model: str
    input_tokens: int
    output_tokens: int
    estimated_cost_usd: float
    caller_reported: bool = True
    job_id: Optional[str] = None
    trace_id: Optional[str] = None
    recorded_at: Optional[str] = None
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "UsageRecord":
        return cls(
            id=int(d.get("id", 0)),
            session_id=str(d.get("session_id", "")),
            model=str(d.get("model", "")),
            input_tokens=int(d.get("input_tokens", 0)),
            output_tokens=int(d.get("output_tokens", 0)),
            estimated_cost_usd=float(d.get("estimated_cost_usd", 0.0)),
            caller_reported=bool(d.get("caller_reported", True)),
            job_id=d.get("job_id"),
            trace_id=d.get("trace_id"),
            recorded_at=d.get("recorded_at"),
            raw=dict(d),
        )


@dataclass(frozen=True)
class Service:
    service_id: str
    owner: str
    subject: str
    alias: str
    profile_id: str
    profile_version: int
    profile_revision: str
    desired_state: str
    state: str
    cpu_cores: int
    memory_mib: int
    restart_policy: str
    endpoint: dict[str, Any] = field(default_factory=dict)
    instance: Optional[dict[str, Any]] = None
    target_device_id: Optional[str] = None
    replayed: Optional[bool] = None
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "Service":
        inst = d.get("instance")
        return cls(
            service_id=str(d.get("service_id", "")),
            owner=str(d.get("owner", "")),
            subject=str(d.get("subject", "")),
            alias=str(d.get("alias", "")),
            profile_id=str(d.get("profile_id", "")),
            profile_version=int(d.get("profile_version", 0)),
            profile_revision=str(d.get("profile_revision", "")),
            desired_state=str(d.get("desired_state", "")),
            state=str(d.get("state", "")),
            cpu_cores=int(d.get("cpu_cores", 0)),
            memory_mib=int(d.get("memory_mib", 0)),
            restart_policy=str(d.get("restart_policy", "")),
            endpoint=_dict(d.get("endpoint")),
            instance=dict(inst) if isinstance(inst, Mapping) else None,
            target_device_id=d.get("target_device_id"),
            replayed=d.get("replayed"),
            raw=dict(d),
        )


@dataclass(frozen=True)
class ServiceActionResult:
    service_id: str
    alias: str
    desired_state: str
    state: str
    instance_id: Optional[str] = None
    replayed: bool = False
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "ServiceActionResult":
        return cls(
            service_id=str(d.get("service_id", "")),
            alias=str(d.get("alias", "")),
            desired_state=str(d.get("desired_state", "")),
            state=str(d.get("state", "")),
            instance_id=d.get("instance_id"),
            replayed=bool(d.get("replayed", False)),
            raw=dict(d),
        )


@dataclass(frozen=True)
class ServiceHealthEvent:
    id: int
    service_id: str
    event_type: str
    new_state: str
    restart_count: int = 0
    instance_id: Optional[str] = None
    device_id: Optional[str] = None
    prev_state: Optional[str] = None
    probe_status: Optional[int] = None
    probe_ms: Optional[int] = None
    diagnostic: Optional[str] = None
    occurred_at: Optional[str] = None
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "ServiceHealthEvent":
        return cls(
            id=int(d.get("id", 0)),
            service_id=str(d.get("service_id", "")),
            event_type=str(d.get("event_type", "")),
            new_state=str(d.get("new_state", "")),
            restart_count=int(d.get("restart_count", 0)),
            instance_id=d.get("instance_id"),
            device_id=d.get("device_id"),
            prev_state=d.get("prev_state"),
            probe_status=d.get("probe_status"),
            probe_ms=d.get("probe_ms"),
            diagnostic=d.get("diagnostic"),
            occurred_at=d.get("occurred_at"),
            raw=dict(d),
        )


@dataclass(frozen=True)
class MonitoringSummary:
    window: str
    generated_at: str
    devices: dict[str, Any]
    queue: dict[str, Any]
    jobs: dict[str, Any]
    interruptions: dict[str, Any]
    latencies_ms: dict[str, Any]
    usage: dict[str, Any]
    compute_ms: Optional[dict[str, Any]] = None
    subject: Optional[str] = None
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "MonitoringSummary":
        cm = d.get("compute_ms")
        return cls(
            window=str(d.get("window", "")),
            generated_at=str(d.get("generated_at", "")),
            devices=_dict(d.get("devices")),
            queue=_dict(d.get("queue")),
            jobs=_dict(d.get("jobs")),
            interruptions=_dict(d.get("interruptions")),
            latencies_ms=_dict(d.get("latencies_ms")),
            usage=_dict(d.get("usage")),
            compute_ms=dict(cm) if isinstance(cm, Mapping) else None,
            subject=d.get("subject"),
            raw=dict(d),
        )


@dataclass(frozen=True)
class JobTimeline:
    job_id: str
    owner: str
    subject: str
    command_id: str
    state: str
    telemetry: dict[str, Any]
    attempts: tuple[dict[str, Any], ...]
    checkpoints: tuple[CheckpointRef, ...]
    usage: tuple[UsageRecord, ...]
    audit_events: tuple[dict[str, Any], ...]
    session_id: Optional[str] = None
    trace_id: Optional[str] = None
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "JobTimeline":
        return cls(
            job_id=str(d.get("job_id", "")),
            owner=str(d.get("owner", "")),
            subject=str(d.get("subject", "")),
            command_id=str(d.get("command_id", "")),
            state=str(d.get("state", "")),
            telemetry=_dict(d.get("telemetry")),
            attempts=_list_dicts(d.get("attempts")),
            checkpoints=tuple(
                CheckpointRef.from_dict(x)
                for x in (d.get("checkpoints") or [])
                if isinstance(x, Mapping)
            ),
            usage=tuple(
                UsageRecord.from_dict(x)
                for x in (d.get("usage") or [])
                if isinstance(x, Mapping)
            ),
            audit_events=_list_dicts(d.get("audit_events")),
            session_id=d.get("session_id"),
            trace_id=d.get("trace_id"),
            raw=dict(d),
        )


@dataclass(frozen=True)
class AuditEvent:
    id: int
    occurred_at: str
    actor_type: str
    owner: str
    subject: str
    action: str
    resource_id: str
    outcome: str
    detail: Optional[str] = None
    project_alias: Optional[str] = None
    operation_id: Optional[str] = None
    request_id: Optional[str] = None
    session_id: Optional[str] = None
    trace_id: Optional[str] = None
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "AuditEvent":
        return cls(
            id=int(d.get("id", 0)),
            occurred_at=str(d.get("occurred_at", "")),
            actor_type=str(d.get("actor_type", "")),
            owner=str(d.get("owner", "")),
            subject=str(d.get("subject", "")),
            action=str(d.get("action", "")),
            resource_id=str(d.get("resource_id", "")),
            outcome=str(d.get("outcome", "")),
            detail=d.get("detail"),
            project_alias=d.get("project_alias"),
            operation_id=d.get("operation_id"),
            request_id=d.get("request_id"),
            session_id=d.get("session_id"),
            trace_id=d.get("trace_id"),
            raw=dict(d),
        )
