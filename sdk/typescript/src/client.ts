import { downloadArtifact as downloadArtifactImpl, type DownloadArtifactOptions } from "./artifacts.js";
import { ClientConfig } from "./config.js";
import { ValidationError } from "./errors.js";
import { uploadSnapshot as uploadSnapshotImpl, type UploadSnapshotOptions } from "./snapshots.js";
import { HttpsTransport, newIdempotencyKey, type Transport } from "./transport.js";
import type {
  AgentSession,
  Approval,
  ArtifactList,
  ArtifactRef,
  AuditEvent,
  CancelJobResponse,
  CreateApprovalRequest,
  CreateSessionRequest,
  DeployServiceRequest,
  Device,
  Job,
  JobList,
  JobTimeline,
  MonitoringSummary,
  PauseJobResponse,
  RecordUsageRequest,
  ResumeJobResponse,
  Service,
  ServiceActionResult,
  ServiceHealthEvent,
  SnapshotUploadResult,
  SubmitJobRequest,
  SubmitJobResponse,
  UpdateSessionRequest,
  UsageRecord,
} from "./types.js";

const TERMINAL_JOB_STATES = new Set(["SUCCEEDED", "FAILED", "LOST", "CANCELLED"]);
const INSPECT_SYMBOL = Symbol.for("nodejs.util.inspect.custom");

function withQuery(basePath: string, params: Record<string, string | number | undefined>): string {
  const qs = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== "") {
      qs.set(k, String(v));
    }
  }
  const encoded = qs.toString();
  return encoded ? `${basePath}?${encoded}` : basePath;
}

export function decodeOutputText(out?: { data?: string } | null): string {
  if (!out?.data) return "";
  return Buffer.from(out.data, "base64").toString("utf-8");
}

export interface RequestMetaOptions {
  traceId?: string;
  signal?: AbortSignal;
}

export interface SubmitJobOptions extends RequestMetaOptions {
  idempotencyKey?: string;
  approvalId?: string;
  sessionId?: string;
}

export interface WaitJobOptions extends RequestMetaOptions {
  pollIntervalMs?: number;
  timeoutMs?: number;
  stopOnPaused?: boolean;
}

export class FabricClient {
  readonly #config: ClientConfig;
  readonly #transport: Transport;

  constructor(config: ClientConfig, transport?: Transport) {
    this.#config = config;
    this.#transport = transport ?? new HttpsTransport(config);
  }

  static fromEnv(timeoutMs = 30_000): FabricClient {
    return new FabricClient(ClientConfig.fromEnv(timeoutMs));
  }

  static fromProfile(profileDir?: string, timeoutMs = 30_000): FabricClient {
    return new FabricClient(ClientConfig.fromProfile(profileDir, timeoutMs));
  }

  close(): void {
    this.#transport.close();
  }

  toJSON(): Record<string, unknown> {
    return { config: this.#config.toJSON() };
  }

  [INSPECT_SYMBOL](): string {
    return `FabricClient(${JSON.stringify(this.#config.toJSON())})`;
  }

  // --- Devices ---

  async listDevices(opts: RequestMetaOptions = {}): Promise<Device[]> {
    const res = await this.#transport.requestJson<{ devices?: Device[] }>("GET", "/v1/devices", opts);
    return res?.devices ?? [];
  }

  // --- Jobs ---

  async submitJob(spec: SubmitJobRequest, opts: SubmitJobOptions = {}): Promise<SubmitJobResponse> {
    const headers: Record<string, string> = {};
    if (opts.approvalId) headers["X-Fabric-Approval-Id"] = opts.approvalId;
    if (opts.sessionId) headers["X-Fabric-Session-Id"] = opts.sessionId;
    return this.#transport.requestJson<SubmitJobResponse>("POST", "/v1/jobs", {
      body: spec,
      idempotencyKey: opts.idempotencyKey ?? newIdempotencyKey("job"),
      headers: Object.keys(headers).length > 0 ? headers : undefined,
      traceId: opts.traceId,
      signal: opts.signal,
    });
  }

  async runCommand(
    argv: string[],
    opts: SubmitJobOptions & {
      workspaceDir?: string;
      cpuCores?: number;
      memoryMib?: number;
      os?: "ANY" | "WINDOWS" | "LINUX";
      architecture?: "ANY" | "AMD64" | "ARM64";
      timeoutSeconds?: number;
      maxAttempts?: number;
      retryOnFailure?: boolean;
      retryOnLoss?: boolean;
      checkpoint?: boolean;
      migratable?: boolean;
    } = {},
  ): Promise<SubmitJobResponse> {
    if (!Array.isArray(argv) || argv.length === 0 || !argv[0]?.trim()) {
      throw new ValidationError("argv must contain at least one executable name");
    }
    let snapshot: { snapshot_id: string; manifest_digest: string } | undefined;
    if (opts.workspaceDir) {
      const up = await this.uploadSnapshot(opts.workspaceDir, {
        traceId: opts.traceId,
        signal: opts.signal,
      });
      snapshot = { snapshot_id: up.snapshot_id, manifest_digest: up.manifest_digest };
    }
    const spec: SubmitJobRequest = {
      command_id: "exec",
      arguments: [...argv],
      workspace_id: "demo",
      requirements: {
        logical_cpu_cores: opts.cpuCores ?? 1,
        memory_mib: opts.memoryMib ?? 256,
        os: opts.os ?? "ANY",
        architecture: opts.architecture ?? "ANY",
      },
      timeout_seconds: opts.timeoutSeconds ?? 3600,
      retry_policy: {
        max_execution_attempts: opts.maxAttempts ?? 1,
        retry_on_failure: opts.retryOnFailure ?? false,
        retry_on_loss: opts.retryOnLoss ?? false,
      },
      ...(snapshot ? { snapshot } : {}),
      ...(opts.checkpoint || opts.migratable
        ? {
            checkpoint_policy: {
              version: 1,
              format_version: 1,
              runtime_version: 1,
              ...(opts.migratable ? { migratable: true } : {}),
            },
          }
        : {}),
    };
    return this.submitJob(spec, opts);
  }

  async listJobs(
    opts: RequestMetaOptions & {
      state?: string;
      commandId?: string;
      subject?: string;
      limit?: number;
      cursor?: string;
    } = {},
  ): Promise<JobList> {
    const path = withQuery("/v1/jobs", {
      state: opts.state,
      command_id: opts.commandId,
      subject: opts.subject,
      limit: opts.limit,
      cursor: opts.cursor,
    });
    const res = await this.#transport.requestJson<JobList>("GET", path, opts);
    return { jobs: res?.jobs ?? [], next_cursor: res?.next_cursor };
  }

  async getJob(jobId: string, opts: RequestMetaOptions = {}): Promise<Job> {
    return this.#transport.requestJson<Job>("GET", `/v1/jobs/${encodeURIComponent(jobId)}`, opts);
  }

  async waitJob(jobId: string, opts: WaitJobOptions = {}): Promise<Job> {
    const pollMs = opts.pollIntervalMs ?? 1000;
    if (pollMs <= 0) {
      throw new ValidationError("pollIntervalMs must be positive");
    }
    const deadline = opts.timeoutMs !== undefined ? Date.now() + opts.timeoutMs : undefined;
    const stopStates = new Set(TERMINAL_JOB_STATES);
    if (opts.stopOnPaused) stopStates.add("PAUSED");

    while (true) {
      const job = await this.getJob(jobId, opts);
      if (stopStates.has(job.state)) {
        return job;
      }
      if (deadline !== undefined && Date.now() >= deadline) {
        throw new Error(`timed out waiting for job ${jobId} (last state=${job.state})`);
      }
      const waitMs = deadline !== undefined ? Math.min(pollMs, Math.max(10, deadline - Date.now())) : pollMs;
      await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => {
          opts.signal?.removeEventListener("abort", onAbort);
          resolve();
        }, waitMs);
        const onAbort = (): void => {
          clearTimeout(timer);
          reject(opts.signal?.reason ?? new Error("aborted"));
        };
        if (opts.signal) {
          if (opts.signal.aborted) {
            onAbort();
            return;
          }
          opts.signal.addEventListener("abort", onAbort, { once: true });
        }
      });
    }
  }

  async pauseJob(
    jobId: string,
    opts: RequestMetaOptions & { idempotencyKey?: string } = {},
  ): Promise<PauseJobResponse> {
    return this.#transport.requestJson<PauseJobResponse>(
      "POST",
      `/v1/jobs/${encodeURIComponent(jobId)}/pause`,
      {
        body: { mode: "CHECKPOINT" },
        idempotencyKey: opts.idempotencyKey ?? newIdempotencyKey("pause"),
        traceId: opts.traceId,
        signal: opts.signal,
      },
    );
  }

  async resumeJob(
    jobId: string,
    opts: RequestMetaOptions & { idempotencyKey?: string } = {},
  ): Promise<ResumeJobResponse> {
    return this.#transport.requestJson<ResumeJobResponse>(
      "POST",
      `/v1/jobs/${encodeURIComponent(jobId)}/resume`,
      {
        body: {},
        idempotencyKey: opts.idempotencyKey ?? newIdempotencyKey("resume"),
        traceId: opts.traceId,
        signal: opts.signal,
      },
    );
  }

  async cancelJob(
    jobId: string,
    opts: RequestMetaOptions & { reason?: string; idempotencyKey?: string } = {},
  ): Promise<CancelJobResponse> {
    const body: Record<string, string> = {};
    if (opts.reason) body.reason = opts.reason;
    return this.#transport.requestJson<CancelJobResponse>(
      "POST",
      `/v1/jobs/${encodeURIComponent(jobId)}/cancel`,
      {
        body,
        idempotencyKey: opts.idempotencyKey ?? newIdempotencyKey("cancel"),
        traceId: opts.traceId,
        signal: opts.signal,
      },
    );
  }

  // --- Workspaces & Artifacts ---

  async uploadSnapshot(rootDir: string, opts: UploadSnapshotOptions = {}): Promise<SnapshotUploadResult> {
    return uploadSnapshotImpl(this.#transport, rootDir, opts);
  }

  async listArtifacts(
    jobId: string,
    opts: RequestMetaOptions & { attemptId?: string; limit?: number; cursor?: string } = {},
  ): Promise<ArtifactList> {
    const path = withQuery(`/v1/jobs/${encodeURIComponent(jobId)}/artifacts`, {
      attempt_id: opts.attemptId,
      limit: opts.limit,
      cursor: opts.cursor,
    });
    const res = await this.#transport.requestJson<ArtifactList>("GET", path, opts);
    return {
      job_id: res?.job_id ?? jobId,
      attempt_id: res?.attempt_id ?? "",
      artifacts: res?.artifacts ?? [],
      next_cursor: res?.next_cursor,
    };
  }

  async getArtifact(jobId: string, artifactId: string, opts: RequestMetaOptions = {}): Promise<ArtifactRef> {
    return this.#transport.requestJson<ArtifactRef>(
      "GET",
      `/v1/jobs/${encodeURIComponent(jobId)}/artifacts/${encodeURIComponent(artifactId)}`,
      opts,
    );
  }

  async downloadArtifact(
    jobId: string,
    artifact: string | ArtifactRef,
    destPath: string,
    opts: DownloadArtifactOptions = {},
  ): Promise<ArtifactRef> {
    return downloadArtifactImpl(this.#transport, jobId, artifact, destPath, opts);
  }

  // --- Approvals ---

  async requestApproval(
    request: CreateApprovalRequest,
    opts: RequestMetaOptions & { idempotencyKey?: string } = {},
  ): Promise<Approval> {
    return this.#transport.requestJson<Approval>("POST", "/v1/approvals", {
      body: { ...request, operation: request.operation ?? "SUBMIT_GO_TEST" },
      idempotencyKey: opts.idempotencyKey ?? newIdempotencyKey("appr"),
      traceId: opts.traceId,
      signal: opts.signal,
    });
  }

  async listApprovals(
    opts: RequestMetaOptions & { state?: string; limit?: number } = {},
  ): Promise<Approval[]> {
    const path = withQuery("/v1/approvals", { state: opts.state, limit: opts.limit });
    const res = await this.#transport.requestJson<{ approvals?: Approval[] }>("GET", path, opts);
    return res?.approvals ?? [];
  }

  async getApproval(approvalId: string, opts: RequestMetaOptions = {}): Promise<Approval> {
    return this.#transport.requestJson<Approval>(
      "GET",
      `/v1/approvals/${encodeURIComponent(approvalId)}`,
      opts,
    );
  }

  async approveApproval(
    approvalId: string,
    opts: RequestMetaOptions & { note?: string; idempotencyKey?: string } = {},
  ): Promise<Approval> {
    const body: Record<string, string> = { decision: "APPROVED" };
    if (opts.note) body.note = opts.note;
    return this.#transport.requestJson<Approval>(
      "POST",
      `/v1/approvals/${encodeURIComponent(approvalId)}/decision`,
      {
        body,
        idempotencyKey: opts.idempotencyKey ?? newIdempotencyKey("dec"),
        traceId: opts.traceId,
        signal: opts.signal,
      },
    );
  }

  async denyApproval(
    approvalId: string,
    opts: RequestMetaOptions & { note?: string; idempotencyKey?: string } = {},
  ): Promise<Approval> {
    const body: Record<string, string> = { decision: "DENIED" };
    if (opts.note) body.note = opts.note;
    return this.#transport.requestJson<Approval>(
      "POST",
      `/v1/approvals/${encodeURIComponent(approvalId)}/decision`,
      {
        body,
        idempotencyKey: opts.idempotencyKey ?? newIdempotencyKey("dec"),
        traceId: opts.traceId,
        signal: opts.signal,
      },
    );
  }

  async revokeApproval(
    approvalId: string,
    opts: RequestMetaOptions & { note?: string; idempotencyKey?: string } = {},
  ): Promise<Approval> {
    const body: Record<string, string> = {};
    if (opts.note) body.note = opts.note;
    return this.#transport.requestJson<Approval>(
      "POST",
      `/v1/approvals/${encodeURIComponent(approvalId)}/revoke`,
      {
        body,
        idempotencyKey: opts.idempotencyKey ?? newIdempotencyKey("rev"),
        traceId: opts.traceId,
        signal: opts.signal,
      },
    );
  }

  // --- Durable Agent Sessions & Usage ---

  async createSession(
    req: CreateSessionRequest = {},
    opts: RequestMetaOptions & { idempotencyKey?: string } = {},
  ): Promise<AgentSession> {
    return this.#transport.requestJson<AgentSession>("POST", "/v1/agent-sessions", {
      body: req,
      idempotencyKey: opts.idempotencyKey ?? newIdempotencyKey("sess"),
      traceId: opts.traceId,
      signal: opts.signal,
    });
  }

  async listSessions(
    opts: RequestMetaOptions & { subject?: string; state?: string; limit?: number } = {},
  ): Promise<AgentSession[]> {
    const path = withQuery("/v1/agent-sessions", {
      subject: opts.subject,
      state: opts.state,
      limit: opts.limit,
    });
    const res = await this.#transport.requestJson<{ sessions?: AgentSession[] }>("GET", path, opts);
    return res?.sessions ?? [];
  }

  async getSession(sessionId: string, opts: RequestMetaOptions = {}): Promise<AgentSession> {
    return this.#transport.requestJson<AgentSession>(
      "GET",
      `/v1/agent-sessions/${encodeURIComponent(sessionId)}`,
      opts,
    );
  }

  async updateSession(
    sessionId: string,
    req: UpdateSessionRequest,
    opts: RequestMetaOptions = {},
  ): Promise<AgentSession> {
    return this.#transport.requestJson<AgentSession>(
      "PATCH",
      `/v1/agent-sessions/${encodeURIComponent(sessionId)}`,
      { body: req, traceId: opts.traceId, signal: opts.signal },
    );
  }

  async recordSessionUsage(
    sessionId: string,
    req: RecordUsageRequest,
    opts: RequestMetaOptions = {},
  ): Promise<UsageRecord> {
    return this.#transport.requestJson<UsageRecord>(
      "POST",
      `/v1/agent-sessions/${encodeURIComponent(sessionId)}/usage`,
      { body: req, traceId: opts.traceId, signal: opts.signal },
    );
  }

  async closeSession(
    sessionId: string,
    opts: RequestMetaOptions & { reason?: string } = {},
  ): Promise<AgentSession> {
    const body = opts.reason ? { reason: opts.reason } : undefined;
    return this.#transport.requestJson<AgentSession>(
      "POST",
      `/v1/agent-sessions/${encodeURIComponent(sessionId)}/close`,
      { body, traceId: opts.traceId, signal: opts.signal },
    );
  }

  // --- Private Services ---

  async listServices(opts: RequestMetaOptions & { state?: string } = {}): Promise<Service[]> {
    const path = withQuery("/v1/services", { state: opts.state });
    const res = await this.#transport.requestJson<{ services?: Service[] }>("GET", path, opts);
    return res?.services ?? [];
  }

  async getService(serviceId: string, opts: RequestMetaOptions = {}): Promise<Service> {
    return this.#transport.requestJson<Service>(
      "GET",
      `/v1/services/${encodeURIComponent(serviceId)}`,
      opts,
    );
  }

  async deployService(
    req: DeployServiceRequest,
    opts: RequestMetaOptions & { idempotencyKey?: string } = {},
  ): Promise<Service> {
    return this.#transport.requestJson<Service>("POST", "/v1/services", {
      body: req,
      idempotencyKey: opts.idempotencyKey ?? newIdempotencyKey("svc"),
      traceId: opts.traceId,
      signal: opts.signal,
    });
  }

  async stopService(
    serviceId: string,
    opts: RequestMetaOptions & { idempotencyKey?: string } = {},
  ): Promise<ServiceActionResult> {
    return this.#transport.requestJson<ServiceActionResult>(
      "POST",
      `/v1/services/${encodeURIComponent(serviceId)}/stop`,
      {
        body: {},
        idempotencyKey: opts.idempotencyKey ?? newIdempotencyKey("svcstop"),
        traceId: opts.traceId,
        signal: opts.signal,
      },
    );
  }

  async startService(
    serviceId: string,
    opts: RequestMetaOptions & { idempotencyKey?: string } = {},
  ): Promise<ServiceActionResult> {
    return this.#transport.requestJson<ServiceActionResult>(
      "POST",
      `/v1/services/${encodeURIComponent(serviceId)}/start`,
      {
        body: {},
        idempotencyKey: opts.idempotencyKey ?? newIdempotencyKey("svcstart"),
        traceId: opts.traceId,
        signal: opts.signal,
      },
    );
  }

  async listServiceEvents(
    serviceId: string,
    opts: RequestMetaOptions & { limit?: number } = {},
  ): Promise<ServiceHealthEvent[]> {
    const path = withQuery(`/v1/services/${encodeURIComponent(serviceId)}/events`, {
      limit: opts.limit,
    });
    const res = await this.#transport.requestJson<{ events?: ServiceHealthEvent[] }>("GET", path, opts);
    return res?.events ?? [];
  }

  // --- Monitoring & Audit ---

  async getMonitoringSummary(
    opts: RequestMetaOptions & { window?: string; subject?: string } = {},
  ): Promise<MonitoringSummary> {
    const path = withQuery("/v1/monitoring/summary", {
      window: opts.window,
      subject: opts.subject,
    });
    return this.#transport.requestJson<MonitoringSummary>("GET", path, opts);
  }

  async getJobTimeline(jobId: string, opts: RequestMetaOptions = {}): Promise<JobTimeline> {
    return this.#transport.requestJson<JobTimeline>(
      "GET",
      `/v1/monitoring/jobs/${encodeURIComponent(jobId)}/timeline`,
      opts,
    );
  }

  async listAuditEvents(
    opts: RequestMetaOptions & { action?: string; subject?: string; limit?: number } = {},
  ): Promise<AuditEvent[]> {
    const path = withQuery("/v1/audit-events", {
      action: opts.action,
      subject: opts.subject,
      limit: opts.limit,
    });
    const res = await this.#transport.requestJson<{ events?: AuditEvent[] }>("GET", path, opts);
    return res?.events ?? [];
  }
}
