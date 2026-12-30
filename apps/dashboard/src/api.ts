import type {
  AgentSession,
  AgentSessionDetail,
  Approval,
  ArtifactInfo,
  ArtifactPreview,
  AuditEvent,
  AuthExchangeResponse,
  BootstrapResponse,
  DeviceInfo,
  JobDetail,
  JobList,
  JobTimeline,
  LocalPolicy,
  LocalWorkerStatusResponse,
  MonitoringSummary,
  OverviewPart,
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

// The BFF's own 401 for a missing or stale dashboard session. A revoked
// Controller token arrives as CONTROLLER_UNAUTHENTICATED instead.
export const SESSION_REQUIRED_CODE = 'UNAUTHENTICATED';

type SessionLostListener = () => void;
const sessionLostListeners = new Set<SessionLostListener>();

export function onSessionLost(listener: SessionLostListener): () => void {
  sessionLostListeners.add(listener);
  return () => {
    sessionLostListeners.delete(listener);
  };
}

const LAUNCH_TOKEN_RE = /^[0-9a-f]{64}$/;

// Reads the one-time #launch=<token> fragment and immediately removes it from
// the address bar and history entry. The fragment is never sent to the server.
export function takeLaunchFragment(win: Window = window): string | null {
  const hash = win.location.hash.replace(/^#/, '');
  if (!hash) return null;
  const token = new URLSearchParams(hash).get('launch');
  if (token === null) return null;
  win.history.replaceState(null, '', win.location.pathname + win.location.search);
  return LAUNCH_TOKEN_RE.test(token) ? token : null;
}

// Accepts a raw launch token or a pasted launch URL.
export function normalizeLaunchInput(raw: string): string | null {
  const trimmed = raw.trim();
  const idx = trimmed.indexOf('#');
  const candidate = idx >= 0 ? new URLSearchParams(trimmed.slice(idx + 1)).get('launch') ?? '' : trimmed;
  const lower = candidate.toLowerCase();
  return LAUNCH_TOKEN_RE.test(lower) ? lower : null;
}

let launchExchange: { token: string; result: Promise<boolean> } | null = null;

// Exchanges a launch token at most once per page load, so StrictMode's
// double-invoked effects share one request for the single-use token.
export function exchangeLaunchTokenOnce(token: string): Promise<boolean> {
  if (launchExchange?.token !== token) {
    launchExchange = {
      token,
      result: api.exchangeLaunchToken(token).then(
        () => true,
        () => false
      ),
    };
  }
  return launchExchange.result;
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

async function request<T>(path: string, init: RequestInit = {}, notifySessionLost = true): Promise<T> {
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
    if (notifySessionLost && resp.status === 401 && errObj.code === SESSION_REQUIRED_CODE) {
      sessionLostListeners.forEach((l) => l());
    }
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
  async exchangeLaunchToken(token: string): Promise<AuthExchangeResponse> {
    const res = await request<AuthExchangeResponse>(
      '/api/auth/exchange',
      { method: 'POST', body: JSON.stringify({ launch_token: token }) },
      false
    );
    setCsrfToken(res.csrf_token);
    return res;
  },
  // Callers handle a 401 here themselves by showing the unlock form.
  async bootstrap(): Promise<BootstrapResponse> {
    const res = await request<BootstrapResponse>('/api/bootstrap', {}, false);
    setCsrfToken(res.csrf_token);
    return res;
  },
  overview(parts?: OverviewPart[]): Promise<OverviewResponse> {
    return request<OverviewResponse>(`/api/overview${buildQuery({ parts: parts?.join(',') })}`);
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
  localWorkerStatus(): Promise<LocalWorkerStatusResponse> {
    return request('/api/local-worker/status');
  },
  updateLocalWorkerPolicy(policy: LocalPolicy): Promise<LocalWorkerStatusResponse> {
    return request('/api/local-worker/policy', {
      method: 'POST',
      body: JSON.stringify(policy),
    });
  },
  setLocalWorkerPaused(paused: boolean, checkpointRunning = true): Promise<LocalWorkerStatusResponse> {
    return request('/api/local-worker/pause', {
      method: 'POST',
      body: JSON.stringify({ paused, checkpoint_running: checkpointRunning }),
    });
  },
  stopLocalWorker(): Promise<LocalWorkerStatusResponse> {
    return request('/api/local-worker/stop', {
      method: 'POST',
      body: JSON.stringify({ confirm: true }),
    });
  },
};
