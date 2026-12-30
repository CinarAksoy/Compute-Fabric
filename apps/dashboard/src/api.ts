import type {
  AgentSession,
  AgentSessionDetail,
  Approval,
  ArtifactInfo,
  ArtifactPreview,
  AuditEvent,
  BootstrapResponse,
  DeviceInfo,
  JobDetail,
  JobList,
  JobTimeline,
  MonitoringSummary,
  OverviewResponse,
  ServiceHealthEvent,
  ServiceInfo,
} from './types';

// CSRF token lives strictly in JS module memory — never localStorage/sessionStorage.
let csrfToken = '';

export function setCsrfToken(token: string): void {
  csrfToken = token;
}

export function getCsrfToken(): string {
  return csrfToken;
}

export class ApiError extends Error {
  status: number;
  code: string;
  requestId?: string;
  guidance?: string;

  constructor(status: number, code: string, message: string, requestId?: string, guidance?: string) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.code = code;
    this.requestId = requestId;
    this.guidance = guidance;
  }
}

async function request<T>(path: string, init: RequestInit = {}): Promise<T> {
  const method = (init.method ?? 'GET').toUpperCase();
  const headers = new Headers(init.headers);
  if (method !== 'GET' && method !== 'HEAD') {
    if (csrfToken) {
      headers.set('X-Fabric-CSRF', csrfToken);
    }
    if (init.body !== undefined && !headers.has('Content-Type')) {
      headers.set('Content-Type', 'application/json');
    }
  }
  const resp = await fetch(path, {
    ...init,
    method,
    headers,
    credentials: 'same-origin',
  });
  const text = await resp.text();
  let parsed: unknown = null;
  if (text) {
    try {
      parsed = JSON.parse(text);
    } catch {
      parsed = null;
    }
  }
  if (!resp.ok) {
    const errObj = (parsed ?? {}) as {
      code?: string;
      message?: string;
      request_id?: string;
      guidance?: string;
    };
    throw new ApiError(
      resp.status,
      errObj.code ?? `HTTP_${resp.status}`,
      errObj.message ?? `Request failed (${resp.status})`,
      errObj.request_id,
      errObj.guidance
    );
  }
  return parsed as T;
}

function buildQuery(params: Record<string, string | number | undefined>): string {
  const sp = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== '') {
      sp.set(k, String(v));
    }
  }
  const enc = sp.toString();
  return enc ? `?${enc}` : '';
}

export const api = {
  async bootstrap(): Promise<BootstrapResponse> {
    const res = await request<BootstrapResponse>('/api/bootstrap');
    setCsrfToken(res.csrf_token);
    return res;
  },
  overview(): Promise<OverviewResponse> {
    return request<OverviewResponse>('/api/overview');
  },
  devices(): Promise<{ devices: DeviceInfo[] }> {
    return request<{ devices: DeviceInfo[] }>('/api/devices');
  },
  listJobs(params: {
    state?: string;
    command_id?: string;
    subject?: string;
    limit?: number;
    cursor?: string;
  }): Promise<JobList> {
    return request<JobList>(`/api/jobs${buildQuery(params)}`);
  },
  getJob(jobId: string): Promise<JobDetail> {
    return request<JobDetail>(`/api/jobs/${encodeURIComponent(jobId)}`);
  },
  jobTimeline(jobId: string): Promise<JobTimeline> {
    return request<JobTimeline>(`/api/jobs/${encodeURIComponent(jobId)}/timeline`);
  },
  listArtifacts(jobId: string, attemptId?: string): Promise<{ artifacts: ArtifactInfo[]; next_cursor?: string }> {
    return request(`/api/jobs/${encodeURIComponent(jobId)}/artifacts${buildQuery({ attempt_id: attemptId, limit: 50 })}`);
  },
  previewArtifact(jobId: string, artifactId: string, offset = 0, length = 65536): Promise<ArtifactPreview> {
    return request(
      `/api/jobs/${encodeURIComponent(jobId)}/artifacts/${encodeURIComponent(artifactId)}/preview${buildQuery({ offset, length })}`
    );
  },
  artifactDownloadUrl(jobId: string, artifactId: string): string {
    return `/api/jobs/${encodeURIComponent(jobId)}/artifacts/${encodeURIComponent(artifactId)}/content`;
  },
  submitJob(payload: {
    command_id: 'sum' | 'batch' | 'gpu_demo';
    arguments: string[];
    cpu_cores?: number;
    memory_mib?: number;
    timeout_seconds?: number;
    min_vram_mib?: number;
  }): Promise<{ job_id: string; replayed: boolean }> {
    return request('/api/jobs', { method: 'POST', body: JSON.stringify(payload) });
  },
  pauseJob(jobId: string): Promise<{ job_id: string; state: string; pause_pending: boolean }> {
    return request(`/api/jobs/${encodeURIComponent(jobId)}/pause`, {
      method: 'POST',
      body: JSON.stringify({ mode: 'CHECKPOINT' }),
    });
  },
  resumeJob(jobId: string): Promise<{ job_id: string; state: string }> {
    return request(`/api/jobs/${encodeURIComponent(jobId)}/resume`, {
      method: 'POST',
      body: JSON.stringify({}),
    });
  },
  cancelJob(jobId: string, reason: string): Promise<{ job_id: string; state: string; disposition: string }> {
    return request(`/api/jobs/${encodeURIComponent(jobId)}/cancel`, {
      method: 'POST',
      body: JSON.stringify(reason ? { reason } : {}),
    });
  },
  listApprovals(state?: string, limit = 50): Promise<{ approvals: Approval[] }> {
    return request(`/api/approvals${buildQuery({ state, limit })}`);
  },
  approveApproval(id: string, note: string): Promise<Approval> {
    return request(`/api/approvals/${encodeURIComponent(id)}/approve`, {
      method: 'POST',
      body: JSON.stringify(note ? { note } : {}),
    });
  },
  denyApproval(id: string, note: string): Promise<Approval> {
    return request(`/api/approvals/${encodeURIComponent(id)}/deny`, {
      method: 'POST',
      body: JSON.stringify(note ? { note } : {}),
    });
  },
  revokeApproval(id: string, note: string): Promise<Approval> {
    return request(`/api/approvals/${encodeURIComponent(id)}/revoke`, {
      method: 'POST',
      body: JSON.stringify(note ? { note } : {}),
    });
  },
  listSessions(params: { subject?: string; state?: string; limit?: number }): Promise<{ sessions: AgentSession[] }> {
    return request(`/api/sessions${buildQuery(params)}`);
  },
  getSession(id: string): Promise<AgentSessionDetail> {
    return request(`/api/sessions/${encodeURIComponent(id)}`);
  },
  closeSession(id: string, reason: string): Promise<AgentSession> {
    return request(`/api/sessions/${encodeURIComponent(id)}/close`, {
      method: 'POST',
      body: JSON.stringify(reason ? { reason } : {}),
    });
  },
  listServices(state?: string): Promise<{ services: ServiceInfo[] }> {
    return request(`/api/services${buildQuery({ state })}`);
  },
  serviceEvents(id: string, limit = 25): Promise<{ service_id: string; events: ServiceHealthEvent[] }> {
    return request(`/api/services/${encodeURIComponent(id)}/events${buildQuery({ limit })}`);
  },
  deployService(payload: {
    alias: string;
    profile_id: string;
    device_id?: string;
    cpu_cores?: number;
    memory_mib?: number;
    restart_policy?: string;
  }): Promise<ServiceInfo> {
    return request('/api/services', { method: 'POST', body: JSON.stringify(payload) });
  },
  stopService(id: string): Promise<{ service_id: string; state: string; desired_state: string }> {
    return request(`/api/services/${encodeURIComponent(id)}/stop`, {
      method: 'POST',
      body: JSON.stringify({}),
    });
  },
  startService(id: string): Promise<{ service_id: string; state: string; desired_state: string; instance_id?: string }> {
    return request(`/api/services/${encodeURIComponent(id)}/start`, {
      method: 'POST',
      body: JSON.stringify({}),
    });
  },
  monitoringSummary(window: string, subject: string): Promise<MonitoringSummary> {
    return request(`/api/monitoring/summary${buildQuery({ window, subject })}`);
  },
  auditEvents(params: { action?: string; subject?: string; limit?: number }): Promise<{ events: AuditEvent[] }> {
    return request(`/api/audit-events${buildQuery(params)}`);
  },
};
