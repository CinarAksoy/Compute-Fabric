"""Validate the Step 1 schemas, published examples, and local Markdown links."""

import base64
import json
import re
import subprocess
import sys
import tempfile
from datetime import datetime, timedelta
from pathlib import Path

import yaml
from cryptography import x509
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
from cryptography.x509.oid import ExtendedKeyUsageOID
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory, text_format
from google.protobuf.json_format import MessageToDict
from jsonschema import Draft202012Validator
from openapi_spec_validator import validate
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT202012


ROOT = Path(__file__).resolve().parents[2]
HTTP_PATH = ROOT / "api/v1/openapi.yaml"
CONTRACT_PATH = ROOT / "docs/contracts/controller-v1.md"
SCHEMA_URI = "https://fabric.example.net/openapi/v1"


def pointer(parts):
    return "#/" + "/".join(str(part).replace("~", "~0").replace("/", "~1") for part in parts)


def validate_http(document):
    validate(document)
    resource = Resource.from_contents(document, default_specification=DRAFT202012)
    registry = Registry().with_resource(SCHEMA_URI, resource)
    count = 0

    def visit(node, path):
        nonlocal count
        if isinstance(node, dict):
            if "schema" in node:
                examples = []
                if "example" in node:
                    examples.append(node["example"])
                examples.extend(example["value"] for example in node.get("examples", {}).values())
                validator = Draft202012Validator(
                    {"$ref": SCHEMA_URI + pointer(path + ["schema"])},
                    registry=registry,
                    format_checker=Draft202012Validator.FORMAT_CHECKER,
                )
                for example in examples:
                    validator.validate(example)
                    count += 1
            for key, value in node.items():
                visit(value, path + [key])
        elif isinstance(node, list):
            for index, value in enumerate(node):
                visit(value, path + [index])

    visit(document, [])
    print(f"OpenAPI 3.1 valid; {count} HTTP examples valid")


def validate_proto(contract):
    with tempfile.TemporaryDirectory() as temp:
        descriptor_path = Path(temp) / "worker.pb"
        subprocess.run(
            [sys.executable, "-m", "grpc_tools.protoc", "--version"], check=True
        )
        subprocess.run(
            [
                sys.executable, "-m", "grpc_tools.protoc", "-I", str(ROOT / "proto"),
                "--include_imports", f"--descriptor_set_out={descriptor_path}",
                "fabric/worker/v1/worker.proto",
            ],
            cwd=ROOT,
            check=True,
        )
        descriptors = descriptor_pb2.FileDescriptorSet.FromString(descriptor_path.read_bytes())

    pool = descriptor_pool.DescriptorPool()
    for descriptor in descriptors.file:
        pool.Add(descriptor)
    examples = {}
    count = 0
    for name, body in re.findall(r"```textproto (\w+)\n(.*?)```", contract, re.DOTALL):
        descriptor = pool.FindMessageTypeByName(f"fabric.worker.v1.{name}")
        message = message_factory.GetMessageClass(descriptor)()
        text_format.Parse(body, message)
        examples.setdefault(name, []).append(message)
        count += 1
    service = pool.FindServiceByName("fabric.worker.v1.WorkerService")
    for method in service.methods:
        if method.input_type.name not in examples or method.output_type.name not in examples:
            raise ValueError(f"Missing examples for {method.name}")
    print(f"Protobuf compiled; {count} textproto examples parsed; all {len(service.methods)} RPCs covered")
    return pool, examples


def validate_shared_examples(document, pool, examples):
    schemas = document["components"]["schemas"]
    enum_prefixes = {
        "JobState": "JOB_STATE_",
        "AttemptState": "ATTEMPT_STATE_",
        "DeclineReason": "DECLINE_REASON_",
        "PauseReason": "PAUSE_REASON_",
        "CheckpointStorageMode": "CHECKPOINT_STORAGE_MODE_",
        "ServicePolicyMode": "SERVICE_POLICY_MODE_",
        "ServiceState": "SERVICE_STATE_",
        "ServiceDesiredState": "SERVICE_DESIRED_STATE_",
    }
    for name, prefix in enum_prefixes.items():
        descriptor = pool.FindEnumTypeByName(f"fabric.worker.v1.{name}")
        values = {value.name.removeprefix(prefix) for value in descriptor.values if value.number}
        if values != set(schemas[name]["enum"]):
            raise ValueError(f"HTTP and protobuf {name} values differ")
    rp_enum = pool.FindEnumTypeByName("fabric.worker.v1.ServiceRestartPolicy")
    rp_values = {v.name.removeprefix("SERVICE_RESTART_POLICY_").lower().replace("_", "-") for v in rp_enum.values if v.number}
    if rp_values != set(schemas["ServiceRestartPolicy"]["enum"]):
        raise ValueError("HTTP and protobuf ServiceRestartPolicy values differ")
    outcome_enum = pool.FindEnumTypeByName("fabric.worker.v1.ResultOutcome")
    outcomes = {value.name.removeprefix("RESULT_OUTCOME_") for value in outcome_enum.values if value.number}
    if outcomes != set(schemas["Result"]["properties"]["outcome"]["enum"]):
        raise ValueError("HTTP and protobuf result outcomes differ")

    paths = document["paths"]
    completed = paths["/v1/jobs/{id}"]["get"]["responses"]["200"]["content"]["application/json"]["examples"]["completed"]["value"]
    offer = examples["ClaimWorkResponse"][0].offer
    report = examples["ReportResultRequest"][0]
    spec = MessageToDict(offer.job, preserving_proto_field_name=True, always_print_fields_with_no_presence=True)
    spec["requirements"]["os"] = spec["requirements"]["os"].removeprefix("OPERATING_SYSTEM_")
    spec["requirements"]["architecture"] = spec["requirements"]["architecture"].removeprefix("ARCHITECTURE_")
    if spec != completed["spec"]:
        raise ValueError("Normalized job specs in HTTP and protobuf examples differ")
    result = completed["latest_attempt"]["result"]
    if not (
        completed["job_id"] == offer.attempt.job_id == report.attempt.job_id
        and completed["latest_attempt"]["attempt_id"] == offer.attempt.attempt_id == report.attempt.attempt_id
        and completed["latest_attempt"]["fencing_token"] == str(offer.attempt.fencing_token) == str(report.attempt.fencing_token)
        and result["exit_code"] == report.result.exit_code == 0
        and base64.b64decode(result["stdout"]["data"], validate=True) == report.result.stdout.data == b"5050"
        and base64.b64decode(result["stderr"]["data"], validate=True) == report.result.stderr.data
        and report.result.stdout.HasField("truncated") and report.result.stderr.HasField("truncated")
    ):
        raise ValueError("Worked HTTP and protobuf sum examples disagree")
    print("Shared states, outcomes, identifiers, normalized job spec and sum output agree")

    gpu = paths["/v1/jobs/{id}"]["get"]["responses"]["200"]["content"]["application/json"]["examples"]["gpuCompleted"]["value"]
    device = paths["/v1/devices"]["get"]["responses"]["200"]["content"]["application/json"]["examples"]["gpu"]["value"]["devices"][0]
    gpu_offer = next(r.offer for r in examples["ClaimWorkResponse"] if r.HasField("offer") and r.offer.job.command_id == "gpu_demo")
    gpu_accept = next(r for r in examples["AcceptAttemptRequest"] if r.HasField("selected_gpu_id"))
    gpu_report = next(r for r in examples["ReportResultRequest"] if r.attempt == gpu_offer.attempt)
    gpu_caps = next(r.capabilities.gpu for r in examples["HeartbeatRequest"] if r.capabilities.HasField("gpu"))
    gpu_claim = next(r for r in examples["ClaimWorkRequest"] if r.gpu_version == 1)
    gpu_spec = MessageToDict(gpu_offer.job, preserving_proto_field_name=True, always_print_fields_with_no_presence=True)
    gpu_spec["requirements"]["os"] = gpu_spec["requirements"]["os"].removeprefix("OPERATING_SYSTEM_")
    gpu_spec["requirements"]["architecture"] = gpu_spec["requirements"]["architecture"].removeprefix("ARCHITECTURE_")
    if gpu_spec != gpu["spec"] or MessageToDict(gpu_caps, preserving_proto_field_name=True, always_print_fields_with_no_presence=True) != device["capabilities"]["gpu"]:
        raise ValueError("GPU normalized request or capability examples disagree")
    gpu_result = gpu["latest_attempt"]["result"]
    gpu_output = json.loads(gpu_report.result.stdout.data)
    if not (
        gpu_claim.gpu_version == 1 == gpu_caps.version
        and gpu_offer.attempt == gpu_accept.attempt == gpu_report.attempt
        and gpu["job_id"] == gpu_offer.attempt.job_id
        and gpu["latest_attempt"]["attempt_id"] == gpu_offer.attempt.attempt_id
        and gpu["latest_attempt"]["fencing_token"] == str(gpu_offer.attempt.fencing_token)
        and gpu["latest_attempt"]["selected_gpu_id"] == gpu_offer.selected_gpu_id == gpu_accept.selected_gpu_id == gpu_caps.devices[0].id == gpu_output["gpu_id"]
        and gpu_result["exit_code"] == gpu_report.result.exit_code == 0
        and base64.b64decode(gpu_result["stdout"]["data"], validate=True) == gpu_report.result.stdout.data
        and base64.b64decode(gpu_result["stderr"]["data"], validate=True) == gpu_report.result.stderr.data
        and gpu_output["checksum"] == sum((i*i+17) & 0xffffffff for i in range(gpu_output["elements"]))
    ):
        raise ValueError("Worked HTTP and protobuf GPU examples disagree")
    print("GPU capability, version, selected UUID, normalized request and CPU-verified checksum examples agree")

    batch = paths["/v1/jobs/{id}"]["get"]["responses"]["200"]["content"]["application/json"]["examples"]["batchPaused"]["value"]
    batch_device = paths["/v1/devices"]["get"]["responses"]["200"]["content"]["application/json"]["examples"]["batch"]["value"]["devices"][0]
    batch_offer = next(r.offer for r in examples["ClaimWorkResponse"] if r.HasField("offer") and r.offer.attempt.job_id == "J3")
    batch_begin = next(r for r in examples["BeginCheckpointRequest"] if r.attempt == batch_offer.attempt)
    batch_commit = next(r for r in examples["CommitCheckpointRequest"] if r.attempt == batch_offer.attempt)
    batch_commit_resp = next(r for r in examples["CommitCheckpointResponse"] if r.checkpoint.job_id == "J3")
    batch_caps = next(r.capabilities.checkpoint for r in examples["HeartbeatRequest"] if r.capabilities.HasField("checkpoint") and r.capabilities.checkpoint.version == 1)
    batch_claim = next(r for r in examples["ClaimWorkRequest"] if r.checkpoint_version == 1)
    batch_spec = MessageToDict(batch_offer.job, preserving_proto_field_name=True, always_print_fields_with_no_presence=True)
    batch_spec["requirements"]["os"] = batch_spec["requirements"]["os"].removeprefix("OPERATING_SYSTEM_")
    batch_spec["requirements"]["architecture"] = batch_spec["requirements"]["architecture"].removeprefix("ARCHITECTURE_")
    cp_dict = MessageToDict(batch_commit_resp.checkpoint, preserving_proto_field_name=True, always_print_fields_with_no_presence=True)
    cp_dict["processed_records"] = int(cp_dict["processed_records"])
    cp_dict["total_records"] = int(cp_dict["total_records"])
    if batch_spec != batch["spec"] or MessageToDict(batch_caps, preserving_proto_field_name=True, always_print_fields_with_no_presence=True) != batch_device["capabilities"]["checkpoint"]:
        raise ValueError("Batch normalized request or checkpoint capability examples disagree")
    if not (
        batch_claim.checkpoint_version == 1 == batch_caps.version
        and batch_offer.attempt == batch_begin.attempt == batch_commit.attempt
        and batch["job_id"] == batch_offer.attempt.job_id
        and batch["latest_attempt"]["attempt_id"] == batch_offer.attempt.attempt_id
        and batch["latest_attempt"]["state"] == "CHECKPOINTED"
        and batch["latest_attempt"]["committed_checkpoint_id"] == batch_commit_resp.checkpoint.checkpoint_id
        and batch["current_checkpoint"] == cp_dict
        and batch_commit.HasField("confirmed_process_exited") and batch_commit.confirmed_process_exited
        and batch_commit.HasField("confirmed_files_verified") and batch_commit.confirmed_files_verified
    ):
        raise ValueError("Worked HTTP and protobuf batch checkpoint examples disagree")
    print("Batch checkpoint capability, version, normalized request, manifest, and commit examples agree")

    inv = paths["/v1/jobs/{id}"]["get"]["responses"]["200"]["content"]["application/json"]["examples"]["inventoryCompleted"]["value"]
    inv_device = paths["/v1/devices"]["get"]["responses"]["200"]["content"]["application/json"]["examples"]["inventory"]["value"]["devices"][0]
    inv_offer = next(r.offer for r in examples["ClaimWorkResponse"] if r.HasField("offer") and r.offer.job.command_id == "inventory")
    inv_accept = next(r for r in examples["AcceptAttemptRequest"] if r.HasField("snapshot_id"))
    inv_manifest = examples["GetSnapshotManifestResponse"][-1]
    inv_blob = examples["ReadSnapshotBlobChunkResponse"][-1]
    inv_commit_art = examples["CommitArtifactResponse"][-1]
    inv_report = next(r for r in examples["ReportResultRequest"] if r.attempt == inv_offer.attempt)
    inv_caps = next(r.capabilities.workspace for r in examples["HeartbeatRequest"] if r.capabilities.HasField("workspace"))
    inv_claim = next(r for r in examples["ClaimWorkRequest"] if r.workspace_version == 1)
    inv_spec = MessageToDict(inv_offer.job, preserving_proto_field_name=True, always_print_fields_with_no_presence=True)
    inv_spec["requirements"]["os"] = inv_spec["requirements"]["os"].removeprefix("OPERATING_SYSTEM_")
    inv_spec["requirements"]["architecture"] = inv_spec["requirements"]["architecture"].removeprefix("ARCHITECTURE_")
    inv_caps_dict = MessageToDict(inv_caps, preserving_proto_field_name=True, always_print_fields_with_no_presence=True)
    inv_caps_dict["max_snapshot_bytes"] = int(inv_caps_dict["max_snapshot_bytes"])
    inv_caps_dict["max_artifact_bytes"] = int(inv_caps_dict["max_artifact_bytes"])
    if inv_spec != inv["spec"] or inv_caps_dict != inv_device["capabilities"]["workspace"]:
        raise ValueError("Inventory normalized request or workspace capability examples disagree")
    art_dict = MessageToDict(inv_commit_art.artifact, preserving_proto_field_name=True, always_print_fields_with_no_presence=True)
    art_dict["size"] = int(art_dict["size"])
    if not (
        inv_claim.workspace_version == 1 == inv_caps.version
        and inv_offer.attempt == inv_accept.attempt == inv_report.attempt
        and inv_accept.snapshot_id == inv_offer.job.snapshot.snapshot_id == inv_manifest.snapshot_id
        and inv_manifest.manifest_digest == inv_offer.job.snapshot.manifest_digest
        and len(inv_blob.data) == inv_manifest.files[0].size
        and inv["job_id"] == inv_offer.attempt.job_id
        and inv["latest_attempt"]["attempt_id"] == inv_offer.attempt.attempt_id
        and inv["latest_attempt"]["result"]["artifacts"] == [art_dict]
        and len(inv_report.result.artifacts) == 1
        and inv_report.result.artifacts[0] == inv_commit_art.artifact
    ):
        raise ValueError("Worked HTTP and protobuf inventory snapshot/artifact examples disagree")
    print("Workspace snapshot, capability, version, manifest, blob transfer, and artifact examples agree")

    gt = paths["/v1/jobs/{id}"]["get"]["responses"]["200"]["content"]["application/json"]["examples"]["goTestCompleted"]["value"]
    gt_device = paths["/v1/devices"]["get"]["responses"]["200"]["content"]["application/json"]["examples"]["goTest"]["value"]["devices"][0]
    gt_offer = next(r.offer for r in examples["ClaimWorkResponse"] if r.HasField("offer") and r.offer.job.command_id == "go-test")
    gt_accept = next(r for r in examples["AcceptAttemptRequest"] if r.HasField("profile_revision"))
    gt_report = next(r for r in examples["ReportResultRequest"] if r.attempt == gt_offer.attempt)
    gt_caps = next(r.capabilities.container for r in examples["HeartbeatRequest"] if r.capabilities.HasField("container"))
    gt_claim = next(r for r in examples["ClaimWorkRequest"] if r.container_version == 1)
    gt_spec = MessageToDict(gt_offer.job, preserving_proto_field_name=True, always_print_fields_with_no_presence=True)
    gt_spec["requirements"]["os"] = gt_spec["requirements"]["os"].removeprefix("OPERATING_SYSTEM_")
    gt_spec["requirements"]["architecture"] = gt_spec["requirements"]["architecture"].removeprefix("ARCHITECTURE_")
    gt_spec["execution_profile"]["target_os"] = gt_spec["execution_profile"]["target_os"].removeprefix("OPERATING_SYSTEM_")
    gt_spec["execution_profile"]["target_arch"] = gt_spec["execution_profile"]["target_arch"].removeprefix("ARCHITECTURE_")
    gt_caps_dict = MessageToDict(gt_caps, preserving_proto_field_name=True, always_print_fields_with_no_presence=True)
    for prof in gt_caps_dict["profiles"]:
        prof["target_os"] = prof["target_os"].removeprefix("OPERATING_SYSTEM_")
        prof["target_arch"] = prof["target_arch"].removeprefix("ARCHITECTURE_")
    if gt_spec != gt["spec"] or gt_caps_dict != gt_device["capabilities"]["container"]:
        raise ValueError("Container go-test normalized request or capability examples disagree")
    if not (
        gt_claim.container_version == 1 == gt_caps.version
        and gt_claim.workspace_version == 1
        and gt_offer.attempt == gt_accept.attempt == gt_report.attempt
        and gt_accept.snapshot_id == gt_offer.job.snapshot.snapshot_id
        and gt_accept.profile_revision == gt_offer.job.execution_profile.revision == gt_caps.profiles[0].revision
        and gt_accept.image_digest == gt_offer.selected_image_digest == gt_caps.profiles[0].image_digest
        and gt["job_id"] == gt_offer.attempt.job_id
        and gt["latest_attempt"]["attempt_id"] == gt_offer.attempt.attempt_id
        and gt["latest_attempt"]["profile_revision"] == gt_accept.profile_revision
        and gt["latest_attempt"]["image_digest"] == gt_accept.image_digest
        and len(gt_report.result.artifacts) == 1
        and gt_report.result.artifacts[0].name == "test-report.json"
    ):
        raise ValueError("Worked HTTP and protobuf go-test container examples disagree")
    print("Container profile capability, version, target, revision, image digest, and test report examples agree")

    cancel_job = paths["/v1/jobs/{id}"]["get"]["responses"]["200"]["content"]["application/json"]["examples"]["goTestCancelled"]["value"]
    cancel_claim = next(r for r in examples["ClaimWorkRequest"] if r.cancel_version == 1)
    cancel_offer = next(r.offer for r in examples["ClaimWorkResponse"] if r.HasField("offer") and r.offer.attempt.job_id == "J6")
    cancel_hb = next(r for r in examples["HeartbeatResponse"] if r.HasField("cancel_requested_attempt"))
    cancel_renew = next(r for r in examples["RenewLeaseResponse"] if r.cancel_requested)
    cancel_report = next(r for r in examples["ReportResultRequest"] if r.attempt == cancel_offer.attempt)
    if not (
        cancel_claim.cancel_version == 1
        and cancel_offer.attempt == cancel_hb.cancel_requested_attempt == cancel_report.attempt
        and cancel_renew.cancel_requested
        and cancel_job["job_id"] == cancel_offer.attempt.job_id
        and cancel_job["state"] == "CANCELLED"
        and cancel_job["cancellation_outcome"] == "TERMINATION_CONFIRMED"
        and cancel_job["latest_attempt"]["state"] == "CANCELLED"
        and cancel_job["latest_attempt"]["result"]["outcome"] == "CANCELLED"
        and cancel_report.result.outcome == outcome_enum.values_by_name["RESULT_OUTCOME_CANCELLED"].number
    ):
        raise ValueError("Worked HTTP and protobuf Step 9 cancellation examples disagree")
    print("Delegated cancellation, approval, and audit examples agree")

    s12_job = paths["/v1/jobs/{id}"]["get"]["responses"]["200"]["content"]["application/json"]["examples"]["agentBatchSession"]["value"]
    s12_sess = paths["/v1/agent-sessions/{id}"]["get"]["responses"]["200"]["content"]["application/json"]["example"]
    s12_timeline = paths["/v1/monitoring/jobs/{id}/timeline"]["get"]["responses"]["200"]["content"]["application/json"]["example"]
    s12_summary = paths["/v1/monitoring/summary"]["get"]["responses"]["200"]["content"]["application/json"]["example"]
    s12_offer = next(r.offer for r in examples["ClaimWorkResponse"] if r.HasField("offer") and r.offer.attempt.job_id == "J7")
    s12_report = next(r for r in examples["ReportResultRequest"] if r.attempt == s12_offer.attempt)
    if not (
        s12_job["job_id"] == s12_offer.attempt.job_id == s12_timeline["job_id"] == s12_sess["jobs"][0]["job_id"]
        and s12_job["session_id"] == s12_sess["session_id"] == s12_timeline["session_id"]
        and s12_job["trace_id"] == s12_sess["trace_id"] == s12_timeline["trace_id"] == s12_offer.trace_id
        and s12_report.timings.runtime_ms == s12_timeline["telemetry"]["runtime_ms"] == s12_summary["latencies_ms"]["runtime_p50"]
        and s12_summary["usage"]["caller_reported"] is True
    ):
        raise ValueError("Worked HTTP and protobuf Step 12 session/monitoring examples disagree")
    print("Agent session, trace correlation, monitoring summary, and Worker timings examples agree")

    s13_svc = paths["/v1/services/{id}"]["get"]["responses"]["200"]["content"]["application/json"]["example"]
    s13_sync = examples["SyncServicesResponse"][-1].services[0]
    s13_rep = examples["ReportServiceStatusRequest"][-1]
    s13_hb = next(r.capabilities.service for r in examples["HeartbeatRequest"] if r.capabilities.HasField("service"))
    if not (
        s13_svc["service_id"] == s13_sync.service_id == s13_rep.service_id
        and s13_svc["alias"] == s13_sync.alias
        and s13_svc["instance"]["instance_id"] == s13_sync.instance_id == s13_rep.instance_id
        and s13_svc["instance"]["generation"] == s13_sync.generation == s13_rep.generation
        and s13_svc["endpoint"]["port"] == s13_sync.host_port == s13_svc["instance"]["host_port"]
        and s13_svc["profile_revision"] == s13_sync.profile_revision == s13_hb.profiles[0].revision
        and s13_svc["state"] == "HEALTHY"
        and s13_rep.state == pool.FindEnumTypeByName("fabric.worker.v1.ServiceState").values_by_name["SERVICE_STATE_HEALTHY"].number
        and s13_hb.version == 1
        and s13_svc["trace_id"] == s13_sync.trace_id
    ):
        raise ValueError("Worked HTTP and protobuf Step 13 private service examples disagree")
    print("Private service capability, placement, health status, and loopback endpoint examples agree")

    s14_jobs = paths["/v1/jobs"]["get"]["responses"]["200"]["content"]["application/json"]["example"]
    s14_j7 = next(j for j in s14_jobs["jobs"] if j["job_id"] == "J7")
    s14_j3 = next(j for j in s14_jobs["jobs"] if j["job_id"] == "J3")
    if not (
        s14_j7["state"] == s12_job["state"]
        and s14_j7["session_id"] == s12_job["session_id"]
        and s14_j7["trace_id"] == s12_job["trace_id"]
        and s14_j7["latest_attempt"]["attempt_id"] == s12_job["latest_attempt"]["attempt_id"]
        and s14_j3["current_checkpoint"]["checkpoint_id"] == batch["current_checkpoint"]["checkpoint_id"]
        and all("stdout" not in str(j) and "stderr" not in str(j) for j in s14_jobs["jobs"])
    ):
        raise ValueError("Worked HTTP Step 14 GET /v1/jobs examples disagree")
    cm = s12_summary.get("compute_ms")
    if not (
        cm is not None
        and cm["total_runtime_ms"] == cm["cpu_runtime_ms"] + cm["gpu_runtime_ms"]
        and cm["total_runtime_ms"] == s12_summary["latencies_ms"]["runtime_p50"]
        and cm["window_ms"] == 86400000
    ):
        raise ValueError("Worked HTTP Step 14 MonitoringSummary.compute_ms example invalid")
    print("Job list summaries and MonitoringSummary.compute_ms examples agree")

    if document["info"]["version"] != "1.10.0":
        raise ValueError(f"Expected OpenAPI version 1.10.0, got {document['info']['version']}")
    s19_job = paths["/v1/jobs/{id}"]["get"]["responses"]["200"]["content"]["application/json"]["examples"]["batchMigratedCompleted"]["value"]
    s19_dev = paths["/v1/devices"]["get"]["responses"]["200"]["content"]["application/json"]["examples"]["batchMigration"]["value"]["devices"][0]
    s19_caps = next(r.capabilities.checkpoint for r in examples["HeartbeatRequest"] if r.capabilities.HasField("checkpoint") and r.capabilities.checkpoint.version == 2)
    s19_claim = next(r for r in examples["ClaimWorkRequest"] if r.checkpoint_version == 2)
    s19_begin_up = examples["BeginCheckpointUploadRequest"][-1]
    s19_begin_up_resp = examples["BeginCheckpointUploadResponse"][-1]
    s19_write_chunk = examples["WriteCheckpointBlobChunkRequest"][-1]
    s19_write_chunk_resp = examples["WriteCheckpointBlobChunkResponse"][-1]
    s19_commit = next(r for r in examples["CommitCheckpointRequest"] if r.attempt.job_id == "J8")
    s19_commit_resp = next(r for r in examples["CommitCheckpointResponse"] if r.checkpoint.job_id == "J8")
    s19_offer = next(r.offer for r in examples["ClaimWorkResponse"] if r.HasField("offer") and r.offer.attempt.job_id == "J8")
    s19_read_manifest = examples["ReadCheckpointManifestRequest"][-1]
    s19_read_manifest_resp = examples["ReadCheckpointManifestResponse"][-1]
    s19_read_chunk = examples["ReadCheckpointBlobChunkRequest"][-1]
    s19_read_chunk_resp = examples["ReadCheckpointBlobChunkResponse"][-1]
    s19_spec = MessageToDict(s19_offer.job, preserving_proto_field_name=True, always_print_fields_with_no_presence=True)
    s19_spec["requirements"]["os"] = s19_spec["requirements"]["os"].removeprefix("OPERATING_SYSTEM_")
    s19_spec["requirements"]["architecture"] = s19_spec["requirements"]["architecture"].removeprefix("ARCHITECTURE_")
    s19_cp_dict = MessageToDict(s19_commit_resp.checkpoint, preserving_proto_field_name=True, always_print_fields_with_no_presence=True)
    s19_cp_dict["processed_records"] = int(s19_cp_dict["processed_records"])
    s19_cp_dict["total_records"] = int(s19_cp_dict["total_records"])
    s19_cp_dict["durable_bytes"] = int(s19_cp_dict["durable_bytes"])
    s19_cp_dict["storage_mode"] = s19_cp_dict["storage_mode"].removeprefix("CHECKPOINT_STORAGE_MODE_")
    s19_cp_dict["source_os"] = s19_cp_dict["source_os"].removeprefix("OPERATING_SYSTEM_")
    s19_cp_dict["source_arch"] = s19_cp_dict["source_arch"].removeprefix("ARCHITECTURE_")
    if s19_spec != s19_job["spec"] or MessageToDict(s19_caps, preserving_proto_field_name=True, always_print_fields_with_no_presence=True) != s19_dev["capabilities"]["checkpoint"]:
        raise ValueError("Step 19 migrated batch normalized request or checkpoint v2 capability examples disagree")
    if not (
        s19_claim.checkpoint_version == 2 == s19_caps.version
        and s19_begin_up.attempt == s19_write_chunk.attempt == s19_commit.attempt
        and s19_begin_up_resp.upload_id == s19_write_chunk.upload_id == s19_write_chunk_resp.upload_id == s19_commit.checkpoint_upload_id
        and s19_commit.HasField("portable") and s19_commit.portable
        and s19_commit_resp.checkpoint == s19_offer.resume_checkpoint
        and s19_job["current_checkpoint"] == s19_cp_dict
        and s19_job["latest_attempt"]["attempt_id"] == s19_offer.attempt.attempt_id
        and s19_job["latest_attempt"]["resume_checkpoint_id"] == s19_commit_resp.checkpoint.checkpoint_id
        and s19_job["latest_attempt"]["migrated_from_device_id"] == s19_commit_resp.checkpoint.device_id
        and s19_read_manifest.attempt == s19_read_chunk.attempt == s19_offer.attempt
        and s19_read_manifest.checkpoint_id == s19_read_manifest_resp.checkpoint_id == s19_read_chunk.checkpoint_id == s19_commit_resp.checkpoint.checkpoint_id
        and s19_read_manifest_resp.manifest_digest == s19_begin_up.manifest_digest
        and s19_read_chunk.sha256 == s19_read_manifest_resp.segments[0].sha256 == s19_begin_up.segments[0].sha256
        and s19_read_chunk_resp.total_size == s19_begin_up.segments[0].size
    ):
        raise ValueError("Worked HTTP and protobuf Step 19 durable checkpoint migration examples disagree")

    s19_replay_req = paths["/v1/replays"]["post"]["requestBody"]["content"]["application/json"]["example"]
    s19_replay_201 = paths["/v1/replays"]["post"]["responses"]["201"]["content"]["application/json"]["example"]
    s19_replay_list = paths["/v1/replays"]["get"]["responses"]["200"]["content"]["application/json"]["example"]
    s19_replay_get = paths["/v1/replays/{id}"]["get"]["responses"]["200"]["content"]["application/json"]["example"]
    if not (
        s19_replay_req["side_effects"] == "disabled"
        and s19_replay_201["side_effects"] == "disabled"
        and s19_replay_201["redacted"] is True
        and s19_replay_201["source_type"] == s19_replay_req["source_type"] == "job"
        and s19_replay_201["source_id"] == s19_replay_req["source_id"] == s19_job["job_id"]
        and s19_replay_201["eval_id"] == s19_replay_get["eval_id"] == s19_replay_list["replays"][0]["eval_id"]
        and s19_replay_201["summary"]["migrations_observed"] == 1
        and s19_replay_201["summary"]["migrated_from_device_ids"] == [s19_job["latest_attempt"]["migrated_from_device_id"]]
    ):
        raise ValueError("Worked HTTP Step 19 replay/evaluation examples disagree")
    print("Step 19 durable checkpoint migration, v2 capabilities, and zero-side-effect replay examples agree")

    exec_job = paths["/v1/jobs/{id}"]["get"]["responses"]["200"]["content"]["application/json"]["examples"]["execCompleted"]["value"]
    exec_dev = paths["/v1/devices"]["get"]["responses"]["200"]["content"]["application/json"]["examples"]["exec"]["value"]["devices"][0]
    exec_offer = next(r.offer for r in examples["ClaimWorkResponse"] if r.HasField("offer") and r.offer.job.command_id == "exec")
    exec_accept = next(r for r in examples["AcceptAttemptRequest"] if r.attempt == exec_offer.attempt)
    exec_report = next(r for r in examples["ReportResultRequest"] if r.attempt == exec_offer.attempt)
    exec_hb = next(
        r.capabilities
        for r in examples["HeartbeatRequest"]
        if any(c.command_id == "exec" for c in r.capabilities.supported_commands)
    )
    exec_spec = MessageToDict(exec_offer.job, preserving_proto_field_name=True, always_print_fields_with_no_presence=True)
    exec_spec["requirements"]["os"] = exec_spec["requirements"]["os"].removeprefix("OPERATING_SYSTEM_")
    exec_spec["requirements"]["architecture"] = exec_spec["requirements"]["architecture"].removeprefix("ARCHITECTURE_")
    if exec_spec != exec_job["spec"]:
        raise ValueError("Owner exec normalized request examples disagree")
    if not (
        any(c["command_id"] == "exec" for c in exec_dev["capabilities"]["supported_commands"])
        and exec_hb.workspace.version == 1
        and exec_accept.snapshot_id == exec_offer.job.snapshot.snapshot_id
        and exec_job["job_id"] == exec_offer.attempt.job_id
        and exec_job["latest_attempt"]["attempt_id"] == exec_offer.attempt.attempt_id
        and exec_job["trace_id"] == exec_offer.trace_id
        and base64.b64decode(exec_job["latest_attempt"]["result"]["stdout"]["data"], validate=True) == exec_report.result.stdout.data == b"epoch=5 loss=0.042\n"
        and len(exec_report.result.artifacts) == 1
        and exec_report.result.artifacts[0].name == "model.json"
    ):
        raise ValueError("Worked HTTP and protobuf owner exec examples disagree")
    print("Owner-only exec capability, normalized argv spec, snapshot staging, and output artifact examples agree")


def validate_enrollment_example(document):
    enrollment = document["paths"]["/v1/enrollments"]["post"]
    request = enrollment["requestBody"]["content"]["application/json"]["example"]
    response = enrollment["responses"]["201"]["content"]["application/json"]["example"]
    csr = x509.load_pem_x509_csr(request["csr_pem"].encode())
    certificate = x509.load_pem_x509_certificate(response["certificate_pem"].encode())
    issuer = x509.load_pem_x509_certificate(response["issuer_chain_pem"][0].encode())
    if not csr.is_signature_valid:
        raise ValueError("Example CSR signature invalid")
    if csr.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw) != certificate.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw):
        raise ValueError("Example certificate does not match the CSR key")
    certificate.verify_directly_issued_by(issuer)
    issuer.verify_directly_issued_by(issuer)
    identities = certificate.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
    if identities.get_values_for_type(x509.UniformResourceIdentifier) != ["urn:fabric:worker:" + response["device_id"]]:
        raise ValueError("Example certificate identity does not match the device ID")
    usage = certificate.extensions.get_extension_for_class(x509.ExtendedKeyUsage).value
    if ExtendedKeyUsageOID.CLIENT_AUTH not in usage:
        raise ValueError("Example certificate does not authorize client authentication")
    expected_expiry = datetime.fromisoformat(response["expires_at"].replace("Z", "+00:00"))
    if certificate.not_valid_after_utc != expected_expiry or expected_expiry - certificate.not_valid_before_utc != timedelta(days=30):
        raise ValueError("Example certificate expiry does not match the contract")
    print("Enrollment example CSR, key, issuer signature, identity, usage and expiry valid")


def validate_links():
    count = 0
    for path in [*ROOT.glob("*.md"), *(ROOT / "docs").rglob("*.md")]:
        for target in re.findall(r"\]\(([^)]+)\)", path.read_text(encoding="utf-8")):
            if "://" in target or target.startswith("#"):
                continue
            local_path = target.split("#", 1)[0]
            if not (path.parent / local_path).exists():
                raise ValueError(f"Broken link in {path.relative_to(ROOT)}: {target}")
            count += 1
    print(f"{count} local Markdown links valid")


if __name__ == "__main__":
    http = yaml.safe_load(HTTP_PATH.read_text(encoding="utf-8"))
    validate_http(http)
    validate_enrollment_example(http)
    proto_pool, proto_examples = validate_proto(CONTRACT_PATH.read_text(encoding="utf-8"))
    validate_shared_examples(http, proto_pool, proto_examples)
    validate_links()
