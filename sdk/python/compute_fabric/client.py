"""High-level Compute Fabric Python client covering OpenAPI v1.8.0."""

from __future__ import annotations

import os
import time
from typing import Any, Iterable, Mapping, Optional, Sequence
from urllib.parse import quote, urlencode

from .artifacts import download_artifact as _download_artifact
from .config import ClientConfig
from .errors import ValidationError
from .models import (
    AgentSession,
    Approval,
    ArtifactList,
    ArtifactRef,
    AuditEvent,
    CancelJobResult,
    Device,
    Job,
    JobList,
    JobTimeline,
    MonitoringSummary,
    PauseJobResult,
    ResumeJobResult,
    Service,
    ServiceActionResult,
    ServiceHealthEvent,
    SnapshotUploadResult,
    SubmitJobResult,
    UsageRecord,
)
from .snapshots import DEFAULT_CHUNK_SIZE, upload_snapshot as _upload_snapshot
from .transport import HTTPSTransport, new_idempotency_key

_TERMINAL_JOB_STATES = frozenset({"SUCCEEDED", "FAILED", "LOST", "CANCELLED"})
_UNSET: Any = object()


def _query(path: str, params: Mapping[str, Any]) -> str:
    clean = {k: str(v) for k, v in params.items() if v is not None and v != ""}
    if not clean:
        return path
    return f"{path}?{urlencode(clean)}"


class Client:
    """Thread-safe, zero-dependency Compute Fabric client over OpenAPI v1.8.0."""

    def __init__(self, config: ClientConfig) -> None:
        self._config = config
        self._transport = HTTPSTransport(config)

    @classmethod
    def from_env(cls, *, timeout: float = 30.0) -> "Client":
        return cls(ClientConfig.from_env(timeout=timeout))

    @classmethod
    def from_profile(
        cls,
        profile_dir: Optional[str | os.PathLike[str]] = None,
        *,
        timeout: float = 30.0,
    ) -> "Client":
        return cls(ClientConfig.from_profile(profile_dir=profile_dir, timeout=timeout))

    def __enter__(self) -> "Client":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def close(self) -> None:
        self._transport.close()

    def __repr__(self) -> str:
        return f"Client({self._config!r})"

    __str__ = __repr__

    # --- Devices ---

    def list_devices(self, *, trace_id: Optional[str] = None) -> list[Device]:
        data = self._transport.request_json("GET", "/v1/devices", trace_id=trace_id)
        items = (data or {}).get("devices") or []
        return [Device.from_dict(x) for x in items]

    # --- Jobs ---

    def submit_job(
        self,
        spec: Mapping[str, Any],
        *,
        idempotency_key: Optional[str] = None,
        approval_id: Optional[str] = None,
        session_id: Optional[str] = None,
        trace_id: Optional[str] = None,
    ) -> SubmitJobResult:
        headers: dict[str, str] = {}
        if approval_id:
            headers["X-Fabric-Approval-Id"] = approval_id
        if session_id:
            headers["X-Fabric-Session-Id"] = session_id
        data = self._transport.request_json(
            "POST",
            "/v1/jobs",
            body=dict(spec),
            idempotency_key=idempotency_key or new_idempotency_key("job"),
            headers=headers or None,
            trace_id=trace_id,
        )
        return SubmitJobResult.from_dict(data)

    def run_command(
        self,
        argv: Sequence[str],
        *,
        workspace_dir: Optional[str | os.PathLike[str]] = None,
        cpu_cores: int = 1,
        memory_mib: int = 256,
        os_target: str = "ANY",
        architecture: str = "ANY",
        timeout_seconds: int = 3600,
        max_attempts: int = 1,
        retry_on_failure: bool = False,
        retry_on_loss: bool = False,
        checkpoint: bool = False,
        migratable: bool = False,
        wait: bool = False,
        poll_interval: float = 1.0,
        idempotency_key: Optional[str] = None,
        trace_id: Optional[str] = None,
    ) -> SubmitJobResult | Job:
        """Submit an owner-only custom command (`command_id='exec'`), optionally snapshotting workspace_dir."""
        if not argv or not str(argv[0]).strip():
            raise ValidationError("argv must contain at least one executable name")
        args_list = [str(a) for a in argv]
        spec: dict[str, Any] = {
            "command_id": "exec",
            "arguments": args_list,
            "workspace_id": "demo",
            "requirements": {
                "logical_cpu_cores": int(cpu_cores),
                "memory_mib": int(memory_mib),
                "os": str(os_target).upper(),
                "architecture": str(architecture).upper(),
            },
            "timeout_seconds": int(timeout_seconds),
            "retry_policy": {
                "max_execution_attempts": int(max_attempts),
                "retry_on_failure": bool(retry_on_failure),
                "retry_on_loss": bool(retry_on_loss),
            },
        }
        if workspace_dir is not None:
            snap = self.upload_snapshot(workspace_dir, trace_id=trace_id)
            spec["snapshot"] = {
                "snapshot_id": snap.snapshot_id,
                "manifest_digest": snap.manifest_digest,
            }
        if checkpoint or migratable:
            cp: dict[str, Any] = {
                "version": 1,
                "format_version": 1,
                "runtime_version": 1,
            }
            if migratable:
                cp["migratable"] = True
            spec["checkpoint_policy"] = cp
        submitted = self.submit_job(spec, idempotency_key=idempotency_key, trace_id=trace_id)
        if not wait:
            return submitted
        return self.wait_job(submitted.job_id, poll_interval=poll_interval, trace_id=trace_id)

    def list_jobs(
        self,
        *,
        state: Optional[str] = None,
        command_id: Optional[str] = None,
        subject: Optional[str] = None,
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
        trace_id: Optional[str] = None,
    ) -> JobList:
        path = _query(
            "/v1/jobs",
            {
                "state": state,
                "command_id": command_id,
                "subject": subject,
                "limit": limit,
                "cursor": cursor,
            },
        )
        data = self._transport.request_json("GET", path, trace_id=trace_id)
        return JobList.from_dict(data or {})

    def get_job(self, job_id: str, *, trace_id: Optional[str] = None) -> Job:
        data = self._transport.request_json(
            "GET", f"/v1/jobs/{quote(job_id, safe='')}", trace_id=trace_id
        )
        return Job.from_dict(data)

    def wait_job(
        self,
        job_id: str,
        *,
        poll_interval: float = 1.0,
        timeout: Optional[float] = None,
        stop_on_paused: bool = False,
        trace_id: Optional[str] = None,
    ) -> Job:
        if poll_interval <= 0:
            raise ValidationError("poll_interval must be positive")
        deadline = (time.monotonic() + timeout) if timeout is not None else None
        stop_states = set(_TERMINAL_JOB_STATES)
        if stop_on_paused:
            stop_states.add("PAUSED")
        while True:
            job = self.get_job(job_id, trace_id=trace_id)
            if job.state in stop_states:
                return job
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError(f"timed out waiting for job {job_id} (last state={job.state})")
            sleep_for = poll_interval
            if deadline is not None:
                sleep_for = min(sleep_for, max(0.01, deadline - time.monotonic()))
            time.sleep(sleep_for)

    def pause_job(
        self,
        job_id: str,
        *,
        idempotency_key: Optional[str] = None,
        trace_id: Optional[str] = None,
    ) -> PauseJobResult:
        data = self._transport.request_json(
            "POST",
            f"/v1/jobs/{quote(job_id, safe='')}/pause",
            body={"mode": "CHECKPOINT"},
            idempotency_key=idempotency_key or new_idempotency_key("pause"),
            trace_id=trace_id,
        )
        return PauseJobResult.from_dict(data)

    def resume_job(
        self,
        job_id: str,
        *,
        idempotency_key: Optional[str] = None,
        trace_id: Optional[str] = None,
    ) -> ResumeJobResult:
        data = self._transport.request_json(
            "POST",
            f"/v1/jobs/{quote(job_id, safe='')}/resume",
            body={},
            idempotency_key=idempotency_key or new_idempotency_key("resume"),
            trace_id=trace_id,
        )
        return ResumeJobResult.from_dict(data)

    def cancel_job(
        self,
        job_id: str,
        *,
        reason: Optional[str] = None,
        idempotency_key: Optional[str] = None,
        trace_id: Optional[str] = None,
    ) -> CancelJobResult:
        body: dict[str, Any] = {}
        if reason:
            body["reason"] = reason
        data = self._transport.request_json(
            "POST",
            f"/v1/jobs/{quote(job_id, safe='')}/cancel",
            body=body,
            idempotency_key=idempotency_key or new_idempotency_key("cancel"),
            trace_id=trace_id,
        )
        return CancelJobResult.from_dict(data)

    # --- Workspaces & Artifacts ---

    def upload_snapshot(
        self,
        root: str | os.PathLike[str],
        *,
        selected_paths: Optional[Sequence[str]] = None,
        exclude_patterns: Optional[Iterable[str]] = None,
        project_alias: Optional[str] = None,
        idempotency_key: Optional[str] = None,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        trace_id: Optional[str] = None,
    ) -> SnapshotUploadResult:
        return _upload_snapshot(
            self._transport,
            root,
            selected_paths=selected_paths,
            exclude_patterns=exclude_patterns,
            project_alias=project_alias,
            idempotency_key=idempotency_key,
            chunk_size=chunk_size,
            trace_id=trace_id,
        )

    def list_artifacts(
        self,
        job_id: str,
        *,
        attempt_id: Optional[str] = None,
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
        trace_id: Optional[str] = None,
    ) -> ArtifactList:
        path = _query(
            f"/v1/jobs/{quote(job_id, safe='')}/artifacts",
            {"attempt_id": attempt_id, "limit": limit, "cursor": cursor},
        )
        data = self._transport.request_json("GET", path, trace_id=trace_id)
        return ArtifactList.from_dict(data or {})

    def get_artifact(
        self, job_id: str, artifact_id: str, *, trace_id: Optional[str] = None
    ) -> ArtifactRef:
        data = self._transport.request_json(
            "GET",
            f"/v1/jobs/{quote(job_id, safe='')}/artifacts/{quote(artifact_id, safe='')}",
            trace_id=trace_id,
        )
        return ArtifactRef.from_dict(data)

    def download_artifact(
        self,
        job_id: str,
        artifact: str | ArtifactRef,
        dest_path: str | os.PathLike[str],
        *,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        trace_id: Optional[str] = None,
    ) -> ArtifactRef:
        return _download_artifact(
            self._transport,
            job_id,
            artifact,
            dest_path,
            chunk_size=chunk_size,
            trace_id=trace_id,
        )

    # --- Approvals ---

    def request_approval(
        self,
        request: Mapping[str, Any],
        *,
        idempotency_key: Optional[str] = None,
        trace_id: Optional[str] = None,
    ) -> Approval:
        body = dict(request)
        body.setdefault("operation", "SUBMIT_GO_TEST")
        data = self._transport.request_json(
            "POST",
            "/v1/approvals",
            body=body,
            idempotency_key=idempotency_key or new_idempotency_key("appr"),
            trace_id=trace_id,
        )
        return Approval.from_dict(data)

    def list_approvals(
        self,
        *,
        state: Optional[str] = None,
        limit: Optional[int] = None,
        trace_id: Optional[str] = None,
    ) -> list[Approval]:
        path = _query("/v1/approvals", {"state": state, "limit": limit})
        data = self._transport.request_json("GET", path, trace_id=trace_id)
        return [Approval.from_dict(x) for x in ((data or {}).get("approvals") or [])]

    def get_approval(self, approval_id: str, *, trace_id: Optional[str] = None) -> Approval:
        data = self._transport.request_json(
            "GET", f"/v1/approvals/{quote(approval_id, safe='')}", trace_id=trace_id
        )
        return Approval.from_dict(data)

    def approve_approval(
        self,
        approval_id: str,
        *,
        note: Optional[str] = None,
        idempotency_key: Optional[str] = None,
        trace_id: Optional[str] = None,
    ) -> Approval:
        body: dict[str, Any] = {"decision": "APPROVED"}
        if note:
            body["note"] = note
        data = self._transport.request_json(
            "POST",
            f"/v1/approvals/{quote(approval_id, safe='')}/decision",
            body=body,
            idempotency_key=idempotency_key or new_idempotency_key("dec"),
            trace_id=trace_id,
        )
        return Approval.from_dict(data)

    def deny_approval(
        self,
        approval_id: str,
        *,
        note: Optional[str] = None,
        idempotency_key: Optional[str] = None,
        trace_id: Optional[str] = None,
    ) -> Approval:
        body: dict[str, Any] = {"decision": "DENIED"}
        if note:
            body["note"] = note
        data = self._transport.request_json(
            "POST",
            f"/v1/approvals/{quote(approval_id, safe='')}/decision",
            body=body,
            idempotency_key=idempotency_key or new_idempotency_key("dec"),
            trace_id=trace_id,
        )
        return Approval.from_dict(data)

    def revoke_approval(
        self,
        approval_id: str,
        *,
        note: Optional[str] = None,
        idempotency_key: Optional[str] = None,
        trace_id: Optional[str] = None,
    ) -> Approval:
        body: dict[str, Any] = {}
        if note:
            body["note"] = note
        data = self._transport.request_json(
            "POST",
            f"/v1/approvals/{quote(approval_id, safe='')}/revoke",
            body=body,
            idempotency_key=idempotency_key or new_idempotency_key("rev"),
            trace_id=trace_id,
        )
        return Approval.from_dict(data)

    # --- Durable Agent Sessions & Usage ---

    def create_session(
        self,
        *,
        project_alias: Optional[str] = None,
        state_json: Optional[Mapping[str, Any]] = None,
        expires_in_seconds: Optional[int] = None,
        idempotency_key: Optional[str] = None,
        trace_id: Optional[str] = None,
    ) -> AgentSession:
        body: dict[str, Any] = {}
        if project_alias:
            body["project_alias"] = project_alias
        if state_json is not None:
            body["state_json"] = dict(state_json)
        if expires_in_seconds is not None:
            body["expires_in_seconds"] = int(expires_in_seconds)
        data = self._transport.request_json(
            "POST",
            "/v1/agent-sessions",
            body=body,
            idempotency_key=idempotency_key or new_idempotency_key("sess"),
            trace_id=trace_id,
        )
        return AgentSession.from_dict(data)

    def list_sessions(
        self,
        *,
        subject: Optional[str] = None,
        state: Optional[str] = None,
        limit: Optional[int] = None,
        trace_id: Optional[str] = None,
    ) -> list[AgentSession]:
        path = _query(
            "/v1/agent-sessions", {"subject": subject, "state": state, "limit": limit}
        )
        data = self._transport.request_json("GET", path, trace_id=trace_id)
        return [AgentSession.from_dict(x) for x in ((data or {}).get("sessions") or [])]

    def get_session(self, session_id: str, *, trace_id: Optional[str] = None) -> AgentSession:
        data = self._transport.request_json(
            "GET", f"/v1/agent-sessions/{quote(session_id, safe='')}", trace_id=trace_id
        )
        return AgentSession.from_dict(data)

    def update_session(
        self,
        session_id: str,
        *,
        expected_version: int,
        state: Optional[str] = None,
        state_json: Any = _UNSET,
        extend_ttl_seconds: Optional[int] = None,
        trace_id: Optional[str] = None,
    ) -> AgentSession:
        body: dict[str, Any] = {"expected_version": int(expected_version)}
        if state:
            body["state"] = state
        if state_json is not _UNSET:
            body["state_json"] = dict(state_json) if isinstance(state_json, Mapping) else state_json
        if extend_ttl_seconds is not None:
            body["extend_ttl_seconds"] = int(extend_ttl_seconds)
        data = self._transport.request_json(
            "PATCH",
            f"/v1/agent-sessions/{quote(session_id, safe='')}",
            body=body,
            trace_id=trace_id,
        )
        return AgentSession.from_dict(data)

    def record_session_usage(
        self,
        session_id: str,
        *,
        model: str,
        input_tokens: int,
        output_tokens: int,
        job_id: Optional[str] = None,
        estimated_cost_usd: float = 0.0,
        trace_id: Optional[str] = None,
    ) -> UsageRecord:
        body: dict[str, Any] = {
            "model": model,
            "input_tokens": int(input_tokens),
            "output_tokens": int(output_tokens),
        }
        if job_id:
            body["job_id"] = job_id
        if estimated_cost_usd:
            body["estimated_cost_usd"] = float(estimated_cost_usd)
        data = self._transport.request_json(
            "POST",
            f"/v1/agent-sessions/{quote(session_id, safe='')}/usage",
            body=body,
            trace_id=trace_id,
        )
        return UsageRecord.from_dict(data)

    def close_session(
        self,
        session_id: str,
        *,
        reason: Optional[str] = None,
        trace_id: Optional[str] = None,
    ) -> AgentSession:
        body: dict[str, Any] = {}
        if reason:
            body["reason"] = reason
        data = self._transport.request_json(
            "POST",
            f"/v1/agent-sessions/{quote(session_id, safe='')}/close",
            body=body if body else None,
            trace_id=trace_id,
        )
        return AgentSession.from_dict(data)

    # --- Private Services ---

    def list_services(
        self, *, state: Optional[str] = None, trace_id: Optional[str] = None
    ) -> list[Service]:
        path = _query("/v1/services", {"state": state})
        data = self._transport.request_json("GET", path, trace_id=trace_id)
        return [Service.from_dict(x) for x in ((data or {}).get("services") or [])]

    def get_service(self, service_id: str, *, trace_id: Optional[str] = None) -> Service:
        data = self._transport.request_json(
            "GET", f"/v1/services/{quote(service_id, safe='')}", trace_id=trace_id
        )
        return Service.from_dict(data)

    def deploy_service(
        self,
        request: Mapping[str, Any],
        *,
        idempotency_key: Optional[str] = None,
        trace_id: Optional[str] = None,
    ) -> Service:
        data = self._transport.request_json(
            "POST",
            "/v1/services",
            body=dict(request),
            idempotency_key=idempotency_key or new_idempotency_key("svc"),
            trace_id=trace_id,
        )
        return Service.from_dict(data)

    def stop_service(
        self,
        service_id: str,
        *,
        idempotency_key: Optional[str] = None,
        trace_id: Optional[str] = None,
    ) -> ServiceActionResult:
        data = self._transport.request_json(
            "POST",
            f"/v1/services/{quote(service_id, safe='')}/stop",
            body={},
            idempotency_key=idempotency_key or new_idempotency_key("svcstop"),
            trace_id=trace_id,
        )
        return ServiceActionResult.from_dict(data)

    def start_service(
        self,
        service_id: str,
        *,
        idempotency_key: Optional[str] = None,
        trace_id: Optional[str] = None,
    ) -> ServiceActionResult:
        data = self._transport.request_json(
            "POST",
            f"/v1/services/{quote(service_id, safe='')}/start",
            body={},
            idempotency_key=idempotency_key or new_idempotency_key("svcstart"),
            trace_id=trace_id,
        )
        return ServiceActionResult.from_dict(data)

    def list_service_events(
        self,
        service_id: str,
        *,
        limit: Optional[int] = None,
        trace_id: Optional[str] = None,
    ) -> list[ServiceHealthEvent]:
        path = _query(
            f"/v1/services/{quote(service_id, safe='')}/events", {"limit": limit}
        )
        data = self._transport.request_json("GET", path, trace_id=trace_id)
        return [ServiceHealthEvent.from_dict(x) for x in ((data or {}).get("events") or [])]

    # --- Monitoring & Audit ---

    def monitoring_summary(
        self,
        *,
        window: Optional[str] = None,
        subject: Optional[str] = None,
        trace_id: Optional[str] = None,
    ) -> MonitoringSummary:
        path = _query("/v1/monitoring/summary", {"window": window, "subject": subject})
        data = self._transport.request_json("GET", path, trace_id=trace_id)
        return MonitoringSummary.from_dict(data)

    def job_timeline(self, job_id: str, *, trace_id: Optional[str] = None) -> JobTimeline:
        data = self._transport.request_json(
            "GET", f"/v1/monitoring/jobs/{quote(job_id, safe='')}/timeline", trace_id=trace_id
        )
        return JobTimeline.from_dict(data)

    def list_audit_events(
        self,
        *,
        action: Optional[str] = None,
        subject: Optional[str] = None,
        limit: Optional[int] = None,
        trace_id: Optional[str] = None,
    ) -> list[AuditEvent]:
        path = _query(
            "/v1/audit-events", {"action": action, "subject": subject, "limit": limit}
        )
        data = self._transport.request_json("GET", path, trace_id=trace_id)
        return [AuditEvent.from_dict(x) for x in ((data or {}).get("events") or [])]
