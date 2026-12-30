export type JobState =
  | "QUEUED"
  | "ASSIGNED"
  | "RUNNING"
  | "CHECKPOINTING"
  | "PAUSED"
  | "SUCCEEDED"
  | "FAILED"
  | "LOST"
  | "CANCELLED";

export type AttemptState =
  | "OFFERED"
  | "ACCEPTED"
  | "RUNNING"
  | "CHECKPOINTING"
  | "CHECKPOINTED"
  | "SUCCEEDED"
  | "FAILED"
  | "DECLINED"
  | "LOST"
  | "CANCELLED";

export type PauseReason = "OWNER_ACTIVITY" | "MANUAL";

export type CheckpointStorageMode = "LOCAL_ONLY" | "DURABLE_CONTROLLER";

export type ServiceState =
  | "PENDING"
  | "STARTING"
  | "HEALTHY"
  | "UNHEALTHY"
  | "CRASH_LOOP_BACKOFF"
  | "STOPPING"
  | "STOPPED"
  | "LOST";

export type TargetOS = "ANY" | "WINDOWS" | "LINUX";
export type TargetArch = "ANY" | "AMD64" | "ARM64";

export interface CommandWorkspace {
  command_id: string;
  workspace_id: string;
}

export interface ExecutionProfileCapability {
  profile_id: string;
  version: number;
  revision: string;
  target_os: "LINUX";
  target_arch: "AMD64" | "ARM64";
  image_digest: string;
  max_cpu_cores: number;
  max_memory_mib: number;
  max_timeout_seconds: number;
  max_pids: number;
  max_tmp_mib: number;
}

export interface ContainerCapabilities {
  version: number;
  runtime: string;
  profiles: ExecutionProfileCapability[];
}

export interface DeviceCapabilities {
  os?: string;
  architecture?: string;
  logical_cpu_cores?: number;
  memory_mib?: number;
  supported_commands?: CommandWorkspace[];
  container?: ContainerCapabilities;
  [key: string]: unknown;
}

export interface Device {
  device_id: string;
  display_name: string;
  registration_status: string;
  availability: string;
  fresh: boolean;
  slot_reserved: boolean;
  last_heartbeat_at?: string;
  capabilities?: DeviceCapabilities;
  [key: string]: unknown;
}

export interface CheckpointPolicy {
  version: number;
  format_version: number;
  runtime_version: number;
  migratable?: boolean;
}

export interface SnapshotRef {
  snapshot_id: string;
  manifest_digest: string;
}

export interface ExecutionProfileRef {
  profile_id: string;
  version: number;
  revision: string;
  target_os: "LINUX";
  target_arch: "AMD64" | "ARM64";
}

export interface JobRequirements {
  logical_cpu_cores: number;
  memory_mib: number;
  os: TargetOS;
  architecture: TargetArch;
  gpu?: {
    version: number;
    runtime: string;
    min_vram_mib: number;
  };
}

export interface RetryPolicy {
  max_execution_attempts: number;
  retry_on_failure: boolean;
  retry_on_loss: boolean;
}

export interface SubmitJobRequest {
  command_id: string;
  arguments: string[];
  workspace_id: string;
  requirements: JobRequirements;
  timeout_seconds: number;
  retry_policy: RetryPolicy;
  checkpoint_policy?: CheckpointPolicy;
  snapshot?: SnapshotRef;
  execution_profile?: ExecutionProfileRef;
}

export interface SubmitJobResponse {
  job_id: string;
  replayed?: boolean;
}

export interface CapturedOutput {
  data: string;
  truncated: boolean;
}

export interface ArtifactRef {
  artifact_id: string;
  job_id: string;
  attempt_id: string;
  name: string;
  media_type: string;
  size: number;
  sha256: string;
  created_at?: string;
  expires_at?: string;
  expired?: boolean;
}

export interface ArtifactList {
  job_id: string;
  attempt_id: string;
  artifacts: ArtifactRef[];
  next_cursor?: string;
}

export interface AttemptResult {
  outcome: string;
  exit_code?: number | null;
  local_stop_reason?: string;
  failure_detail?: string;
  stdout?: CapturedOutput;
  stderr?: CapturedOutput;
  output_withheld?: boolean;
  artifacts?: ArtifactRef[];
}

export interface AttemptDetail {
  attempt_id: string;
  worker_id: string;
  fencing_token?: string;
  state: AttemptState | string;
  result?: AttemptResult;
  decline_reason?: string;
  decline_detail?: string;
  selected_gpu_id?: string;
  resume_checkpoint_id?: string;
  committed_checkpoint_id?: string;
  migrated_from_device_id?: string;
}

export interface AttemptTimelineEntry {
  attempt_id: string;
  worker_id: string;
  state: AttemptState | string;
  migrated_from_device_id?: string;
  pause_reason?: PauseReason | string;
  decline_reason?: string;
  staging_ms?: number;
  runtime_ms?: number;
  checkpoint_ms?: number;
  [key: string]: unknown;
}

export interface CheckpointRef {
  checkpoint_id: string;
  job_id: string;
  source_attempt_id: string;
  device_id: string;
  format_version: number;
  runtime_version: number;
  processed_records: number;
  total_records: number;
  input_digest: string;
  manifest_digest: string;
  generation: number;
  storage_mode?: CheckpointStorageMode;
  portable?: boolean;
  source_os?: string;
  source_arch?: string;
  durable_blob_count?: number;
  durable_bytes?: number;
}

export interface Job {
  job_id: string;
  state: JobState | string;
  spec: SubmitJobRequest;
  execution_attempts_used: number;
  pause_reason?: PauseReason | string;
  pause_pending?: boolean;
  cancel_pending?: boolean;
  cancellation_outcome?: string;
  failure_detail?: string;
  project_alias?: string;
  approval_id?: string;
  session_id?: string;
  trace_id?: string;
  current_checkpoint?: CheckpointRef | null;
  latest_attempt?: AttemptDetail | null;
  [key: string]: unknown;
}

export interface JobSummary {
  job_id: string;
  subject: string;
  command_id: string;
  state: JobState | string;
  project_alias?: string;
  session_id?: string;
  trace_id?: string;
  pause_reason?: string;
  pause_pending?: boolean;
  cancel_pending?: boolean;
  execution_attempts_used: number;
  current_checkpoint?: CheckpointRef | null;
  latest_attempt?: {
    attempt_id: string;
    worker_id: string;
    state: string;
    migrated_from_device_id?: string;
  } | null;
  created_at?: string;
  updated_at?: string;
  completed_at?: string;
}

export interface JobList {
  jobs: JobSummary[];
  next_cursor?: string;
}

export interface PauseJobResponse {
  job_id: string;
  state: string;
  pause_pending: boolean;
  replayed?: boolean;
}

export interface ResumeJobResponse {
  job_id: string;
  state: string;
  replayed?: boolean;
}

export interface CancelJobResponse {
  job_id: string;
  state: string;
  disposition: string;
  cancel_pending: boolean;
  cancellation_outcome?: string;
  replayed?: boolean;
}

export interface SnapshotUploadResult {
  snapshot_id: string;
  manifest_digest: string;
  file_count: number;
  total_bytes: number;
  blobs_uploaded: number;
  blobs_reused: number;
  bytes_transmitted: number;
  excluded_count: number;
}

export interface ApprovalDescriptor {
  requestable?: boolean;
  operation: string;
  project_alias?: string;
  snapshot_id?: string;
  manifest_digest?: string;
  profile_id?: string;
  profile_version?: number;
  profile_revision?: string;
  target_os?: string;
  target_arch?: string;
  cpu_cores?: number;
  memory_mib?: number;
  timeout_seconds?: number;
  submission_key?: string;
}

export interface Approval {
  approval_id: string;
  owner: string;
  requester_subject: string;
  operation: string;
  state: string;
  project_alias?: string;
  snapshot_id?: string;
  manifest_digest?: string;
  profile_id?: string;
  profile_revision?: string;
  submission_key?: string;
  decided_by?: string;
  decision_note?: string;
  consumed_job_id?: string;
  replayed?: boolean;
  [key: string]: unknown;
}

export interface CreateApprovalRequest {
  operation?: string;
  project_alias: string;
  snapshot_id: string;
  manifest_digest: string;
  profile_id: string;
  profile_version: number;
  profile_revision: string;
  target_os: string;
  target_arch: string;
  cpu_cores: number;
  memory_mib: number;
  timeout_seconds: number;
  submission_key: string;
  reason?: string;
  expires_in_seconds?: number;
}

export interface UsageRecord {
  id: number;
  session_id: string;
  job_id?: string;
  trace_id?: string;
  model: string;
  input_tokens: number;
  output_tokens: number;
  estimated_cost_usd: number;
  caller_reported: boolean;
  recorded_at?: string;
}

export interface AgentSession {
  session_id: string;
  owner: string;
  subject: string;
  project_alias?: string;
  state: string;
  state_json: unknown;
  version: number;
  close_reason?: string;
  trace_id?: string;
  created_at?: string;
  updated_at?: string;
  expires_at?: string;
  closed_at?: string;
  replayed?: boolean;
  jobs?: unknown[];
  approvals?: Approval[];
  artifacts?: ArtifactRef[];
  usage_summary?: Record<string, unknown>;
}

export interface CreateSessionRequest {
  project_alias?: string;
  state_json?: Record<string, unknown>;
  expires_in_seconds?: number;
}

export interface UpdateSessionRequest {
  expected_version: number;
  state?: string;
  state_json?: Record<string, unknown>;
  extend_ttl_seconds?: number;
}

export interface RecordUsageRequest {
  job_id?: string;
  model: string;
  input_tokens: number;
  output_tokens: number;
  estimated_cost_usd?: number;
}

export interface DeployServiceRequest {
  alias: string;
  profile_id: string;
  profile_version?: number;
  profile_revision?: string;
  device_id?: string;
  cpu_cores?: number;
  memory_mib?: number;
  restart_policy?: string;
}

export interface Service {
  service_id: string;
  owner: string;
  subject: string;
  alias: string;
  profile_id: string;
  profile_version: number;
  profile_revision: string;
  target_device_id?: string;
  desired_state: string;
  state: ServiceState | string;
  cpu_cores: number;
  memory_mib: number;
  restart_policy: string;
  endpoint?: Record<string, unknown>;
  instance?: Record<string, unknown> | null;
  replayed?: boolean;
  [key: string]: unknown;
}

export interface ServiceActionResult {
  service_id: string;
  alias: string;
  desired_state: string;
  state: string;
  instance_id?: string;
  replayed?: boolean;
}

export interface ServiceHealthEvent {
  id: number;
  service_id: string;
  instance_id?: string;
  device_id?: string;
  event_type: string;
  prev_state?: string;
  new_state: string;
  restart_count: number;
  probe_status?: number;
  probe_ms?: number;
  diagnostic?: string;
  occurred_at?: string;
}

export interface MonitoringSummary {
  window: string;
  subject?: string;
  generated_at: string;
  devices: Record<string, number>;
  queue: Record<string, number>;
  jobs: Record<string, number>;
  interruptions: Record<string, number>;
  latencies_ms: Record<string, number>;
  compute_ms?: {
    total_runtime_ms: number;
    cpu_runtime_ms: number;
    gpu_runtime_ms: number;
    window_ms: number;
  };
  usage: Record<string, unknown>;
}

export interface JobTimeline {
  job_id: string;
  owner: string;
  subject: string;
  command_id: string;
  state: string;
  session_id?: string;
  trace_id?: string;
  telemetry: Record<string, unknown>;
  attempts: AttemptTimelineEntry[];
  checkpoints: CheckpointRef[];
  usage: UsageRecord[];
  audit_events: AuditEvent[];
}

export interface AuditEvent {
  id: number;
  occurred_at: string;
  actor_type: string;
  owner: string;
  subject: string;
  action: string;
  resource_id: string;
  outcome: string;
  detail?: string;
  project_alias?: string;
  operation_id?: string;
  request_id?: string;
  session_id?: string;
  trace_id?: string;
}
