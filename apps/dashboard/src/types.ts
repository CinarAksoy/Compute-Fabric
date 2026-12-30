export type NavSection =
  | 'overview'
  | 'devices'
  | 'jobs'
  | 'agents'
  | 'services'
  | 'monitoring';

export interface AuthExchangeResponse {
  authenticated: boolean;
  csrf_token: string;
}

export type OverviewPart = 'devices' | 'monitoring' | 'approvals' | 'services' | 'audit_events' | 'jobs_list';

export interface BootstrapResponse {
  csrf_token: string;
  controller_url: string;
  listen_addr: string;
  version: string;
  connected: boolean;
  controller_status: string;
  controller_error?: string;
  device_count: number;
  local_worker_enabled?: boolean;
  capabilities: {
    devices: string;
    jobs_list: string;
    monitoring: string;
    approvals: string;
    sessions: string;
    services: string;
    audit: string;
  };
}

export interface GPUDeviceInfo {
  id: string;
  runtime: string;
  total_vram_mib: number;
  free_vram_mib: number;
  available_vram_mib: number;
  sample_age_ms: number;
  process_memory_query_available: boolean;
  cuda_driver_version: number;
}

export interface ExecutionProfileCapability {
  profile_id: string;
  version: number;
  revision: string;
  target_os: string;
  target_arch: string;
  image_digest: string;
  max_cpu_cores: number;
  max_memory_mib: number;
  max_timeout_seconds: number;
  max_pids: number;
  max_tmp_mib: number;
}

export interface ServiceProfileCapability {
  profile_id: string;
  version: number;
  revision: string;
  target_os: string;
  target_arch: string;
  image_digest: string;
  default_cpu_cores: number;
  default_memory_mib: number;
  max_cpu_cores: number;
  max_memory_mib: number;
  health_path: string;
  auth_required: boolean;
}

export interface DeviceCapabilities {
  os: string;
  architecture: string;
  logical_cpu_cores: number;
  memory_mib: number;
  supported_commands?: { command_id: string; workspace_id: string }[];
  gpu?: { version: number; devices: GPUDeviceInfo[] };
  checkpoint?: { version: number; format_version: number; runtime_version: number };
  workspace?: { version: number; max_snapshot_bytes: number; max_artifact_bytes: number };
  container?: { version: number; runtime: string; profiles: ExecutionProfileCapability[] };
  service?: {
    version: number;
    runtime: string;
    policy: 'DISABLED' | 'ON_DEMAND' | 'ALWAYS_ON';
    max_service_cpu: number;
    max_service_memory_mib: number;
    port_range_start: number;
    port_range_end: number;
    profiles: ServiceProfileCapability[];
  };
}

export interface DeviceInfo {
  device_id: string;
  display_name: string;
  registration_status: string;
  availability: string;
  last_heartbeat_at: string | null;
  fresh: boolean;
  slot_reserved: boolean;
  reserved_service_cpu_cores?: number;
  reserved_service_memory_mib?: number;
  available_cpu_cores?: number;
  available_memory_mib?: number;
  capabilities: DeviceCapabilities | null;
}

export interface CheckpointInfo {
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
}

export interface JobLatestAttemptSummary {
  attempt_id: string;
  worker_id: string;
  state: string;
}

export interface JobSummary {
  job_id: string;
  subject: string;
  command_id: string;
  state: string;
  project_alias?: string;
  session_id?: string;
  trace_id?: string;
  pause_reason?: string;
  pause_pending?: boolean;
  cancel_pending?: boolean;
  execution_attempts_used: number;
  current_checkpoint?: CheckpointInfo;
  latest_attempt: JobLatestAttemptSummary | null;
  created_at: string;
  updated_at: string;
  completed_at?: string;
}

export interface JobList {
  jobs: JobSummary[];
  next_cursor?: string;
}

export interface ArtifactSummary {
  artifact_id: string;
  name: string;
  media_type: string;
  size: number;
  sha256: string;
}

export interface ArtifactInfo extends ArtifactSummary {
  job_id: string;
  attempt_id: string;
  created_at: string;
  expires_at: string;
  expired: boolean;
}

export interface ArtifactPreview {
  artifact_id: string;
  name: string;
  media_type: string;
  size: number;
  sha256: string;
  offset: number;
  length: number;
  truncated: boolean;
  untrusted_data: boolean;
  content: string;
}

export interface JobDetail {
  job_id: string;
  state: string;
  spec: {
    command_id: string;
    arguments: string[];
    workspace_id: string;
    requirements: {
      logical_cpu_cores: number;
      memory_mib: number;
      os: string;
      architecture: string;
      gpu?: { version: number; runtime: string; min_vram_mib: number };
    };
    timeout_seconds: number;
    retry_policy: {
      max_execution_attempts: number;
      retry_on_failure: boolean;
      retry_on_loss: boolean;
    };
    checkpoint_policy?: { version: number; format_version: number; runtime_version: number };
    snapshot?: { snapshot_id: string; manifest_digest: string };
    execution_profile?: {
      profile_id: string;
      version: number;
      revision: string;
      target_os: string;
      target_arch: string;
    };
  };
  execution_attempts_used: number;
  pause_reason?: string;
  pause_pending?: boolean;
  resume_eligible?: boolean;
  unavailable_reason?: string;
  failure_detail?: string;
  project_alias?: string;
  approval_id?: string;
  session_id?: string;
  trace_id?: string;
  cancel_pending?: boolean;
  cancellation_outcome?: string;
  scheduling_status?: { code: string; action: string; message: string };
  current_checkpoint?: CheckpointInfo;
  latest_attempt: {
    attempt_id: string;
    worker_id: string;
    fencing_token: string;
    state: string;
    lease_expires_at: string;
    selected_gpu_id?: string;
    resume_checkpoint_id?: string;
    committed_checkpoint_id?: string;
    decline_reason?: string;
    decline_detail?: string;
    profile_revision?: string;
    image_digest?: string;
    result?: {
      outcome: string;
      exit_code?: number;
      local_stop_reason?: string;
      failure_detail?: string;
      // Absent with output_withheld=true when a read-only inspector token
      // (audit:read / monitoring:read without jobs:admin) reads another subject's job.
      stdout?: { data: string; truncated: boolean };
      stderr?: { data: string; truncated: boolean };
      output_withheld?: boolean;
      artifacts?: ArtifactSummary[];
    };
  } | null;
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

export interface UsageSummary {
  caller_reported: boolean;
  records_count: number;
  input_tokens: number;
  output_tokens: number;
  estimated_cost_usd: number;
}

export interface JobTimeline {
  job_id: string;
  owner: string;
  subject: string;
  command_id: string;
  state: string;
  session_id?: string;
  trace_id?: string;
  created_at: string;
  updated_at: string;
  completed_at?: string;
  telemetry: {
    worker_id?: string;
    queue_ms: number;
    staging_ms: number;
    runtime_ms: number;
    checkpoint_ms: number;
    owner_activity_interruptions: number;
    manual_pause_interruptions: number;
    checkpoints_committed: number;
    retries: number;
    processed_records: number;
    total_records: number;
    terminal_state?: string;
    error_code?: string;
  };
  attempts: {
    attempt_id: string;
    worker_id: string;
    state: string;
    pause_reason?: string;
    decline_reason?: string;
    staging_ms: number;
    runtime_ms: number;
    checkpoint_ms: number;
    created_at: string;
    started_at?: string;
    completed_at?: string;
  }[];
  checkpoints: CheckpointInfo[];
  usage: {
    id: number;
    model: string;
    input_tokens: number;
    output_tokens: number;
    estimated_cost_usd: number;
    caller_reported: boolean;
    recorded_at: string;
  }[];
  audit_events: AuditEvent[];
}

export interface GoTestReport {
  schema_version: number;
  untrusted_output_notice?: string;
  classification: string;
  actionable_summary?: string;
  evidence?: {
    complete: boolean;
    malformed_lines: number;
    events_truncated: boolean;
    diagnostics_truncated: boolean;
    warnings?: string[];
  };
  summary?: {
    packages_total: number;
    packages_passed: number;
    packages_failed: number;
    tests_total: number;
    tests_passed: number;
    tests_failed: number;
    tests_skipped: number;
  };
  failures?: {
    package: string;
    test?: string;
    kind: string;
    elapsed_seconds?: number;
    source_file?: string;
    source_line?: number;
    expected?: string;
    actual?: string;
    message?: string;
    output: string;
    truncated: boolean;
  }[];
}

export interface Approval {
  approval_id: string;
  owner: string;
  requester_subject: string;
  operation: string;
  state: string;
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
  summary: { file_count: number; total_bytes: number; sample_files: string[] };
  created_at: string;
  expires_at: string;
  decided_at?: string;
  decided_by?: string;
  decision_note?: string;
  consumed_job_id?: string;
  consumed_at?: string;
  replayed?: boolean;
}

export interface AgentSession {
  session_id: string;
  owner: string;
  subject: string;
  project_alias?: string;
  state: string;
  state_json: Record<string, unknown>;
  version: number;
  close_reason?: string;
  trace_id?: string;
  created_at: string;
  updated_at: string;
  expires_at: string;
  closed_at?: string;
}

export interface AgentSessionDetail extends AgentSession {
  jobs: {
    job_id: string;
    command_id: string;
    state: string;
    pause_reason?: string;
    trace_id?: string;
    execution_attempts_used: number;
    current_checkpoint?: CheckpointInfo;
    created_at: string;
    updated_at: string;
  }[];
  approvals: Approval[];
  artifacts: ArtifactInfo[];
  usage_summary: UsageSummary;
}

export interface ServiceInstanceInfo {
  instance_id: string;
  service_id: string;
  device_id: string;
  generation: number;
  state: string;
  host_port: number;
  reserved_cpu_cores: number;
  reserved_memory_mib: number;
  image_digest: string;
  restart_count: number;
  consecutive_failures: number;
  last_health_at?: string;
  last_probe_status?: number;
  last_probe_ms?: number;
  last_diagnostic?: string;
  backoff_until?: string;
  created_at: string;
  updated_at: string;
  stopped_at?: string;
}

export interface ServiceInfo {
  service_id: string;
  owner: string;
  subject: string;
  alias: string;
  profile_id: string;
  profile_version: number;
  profile_revision: string;
  target_device_id?: string;
  target_availability?: string;
  desired_state: string;
  state: string;
  cpu_cores: number;
  memory_mib: number;
  restart_policy: string;
  endpoint: {
    host: string;
    port: number;
    health_path: string;
    auth_required: boolean;
    access_hint: string;
  };
  instance?: ServiceInstanceInfo;
  trace_id?: string;
  created_at: string;
  updated_at: string;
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
  trace_id?: string;
  occurred_at: string;
}

export interface MonitoringSummary {
  window: string;
  subject?: string;
  generated_at: string;
  devices: { total: number; active: number; fresh: number; ready: number; busy: number };
  queue: { queued: number; leased: number; running: number; checkpointing: number; paused: number };
  jobs: { total: number; succeeded: number; failed: number; lost: number; cancelled: number; active: number };
  interruptions: {
    owner_activity: number;
    manual_pause: number;
    checkpoints_committed: number;
    checkpoint_records_preserved: number;
  };
  latencies_ms: {
    queue_p50: number;
    queue_p95: number;
    staging_p50: number;
    staging_p95: number;
    runtime_p50: number;
    runtime_p95: number;
    checkpoint_p50: number;
    checkpoint_p95: number;
  };
  compute_ms?: {
    total_runtime_ms: number;
    cpu_runtime_ms: number;
    gpu_runtime_ms: number;
    window_ms: number;
  };
  usage: UsageSummary;
}

export interface OverviewResponse {
  generated_at: string;
  controller_url: string;
  devices: DeviceInfo[];
  monitoring: MonitoringSummary | null;
  pending_approvals: Approval[];
  services: ServiceInfo[];
  audit_events: AuditEvent[];
  jobs_list_supported: boolean;
  errors: Record<string, string>;
}

export interface QuietHourWindow {
  start: string;
  end: string;
}

// Omitted idle_only, idle_threshold_seconds, and cooldown_seconds keep the
// Worker's startup values.
export interface LocalPolicy {
  version: number;
  idle_only?: boolean;
  idle_threshold_seconds?: number;
  cooldown_seconds?: number;
  quiet_hours?: QuietHourWindow[];
  blocked_executables?: string[];
  updated_at?: string;
}

export interface LocalWorkerStatusResponse {
  configured: boolean;
  status: {
    schema_version: number;
    worker_pid: number;
    device_id?: string;
    connectivity: string;
    admission_state: string;
    effective_policy: {
      idle_only: boolean;
      idle_threshold_seconds: number;
      cooldown_seconds: number;
      quiet_hours_count: number;
      blocked_executables_count: number;
      source: string;
    };
    active_job?: {
      job_id: string;
      attempt_id: string;
      command_id: string;
      checkpoint_progress?: string;
      started_at: string;
    };
    active_services?: {
      service_id: string;
      alias: string;
      state: string;
      host_port?: number;
    }[];
    last_error_code?: string;
    last_error?: string;
    updated_at: string;
    exists: boolean;
    live: boolean;
    stale: boolean;
    paused: boolean;
    stop_marker: boolean;
    // True only once the Worker exited or confirmed its jobs and services halted.
    stop_confirmed: boolean;
    policy_error?: boolean;
  };
  paused: boolean;
  stopped: boolean;
  policy_exists: boolean;
  policy?: LocalPolicy;
  policy_error?: string;
  pause_error?: string;
  status_error?: string;
  removed_service_containers?: number;
  sweep_note?: string;
}
