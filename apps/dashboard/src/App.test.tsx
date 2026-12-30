import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { App } from './App';
import { api, normalizeLaunchInput, setCsrfToken, takeLaunchFragment } from './api';
import { parseGoTestReport } from './reports';
import { calculateEnergyEstimate } from './utils';

function mockJson(data: unknown, status = 200): Response {
  return new Response(JSON.stringify(data), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

const sampleBootstrap = {
  csrf_token: 'csrf-test-token-1234',
  controller_url: 'https://127.0.0.1:18443',
  listen_addr: '127.0.0.1:18080',
  version: '1.8.0',
  connected: true,
  controller_status: 'connected',
  device_count: 1,
  capabilities: {
    devices: 'ok',
    jobs_list: 'ok',
    monitoring: 'ok',
    approvals: 'ok',
    sessions: 'ok',
    services: 'ok',
    audit: 'ok',
  },
};

const samplePendingApproval = {
  approval_id: 'P1',
  owner: 'owner',
  requester_subject: 'codex-agent',
  operation: 'SUBMIT_GO_TEST',
  state: 'PENDING',
  project_alias: 'calc-demo',
  snapshot_id: 'S1',
  manifest_digest: '4f97137437c0f0bc4dab6cd85fdce08c4f8ed248cd1f8824720488f5f4dcdfb7',
  profile_id: 'go-test',
  profile_version: 1,
  profile_revision: 'c611e2cdc8de53527c524b96d4bce2b873df092b12748d591a707ed491488c1d',
  target_os: 'LINUX',
  target_arch: 'AMD64',
  cpu_cores: 2,
  memory_mib: 1024,
  timeout_seconds: 90,
  submission_key: 'gotest-01',
  reason: 'Run unit tests',
  summary: { file_count: 3, total_bytes: 512, sample_files: ['math.go', 'math_test.go'] },
  created_at: new Date().toISOString(),
  expires_at: new Date(Date.now() + 600_000).toISOString(),
};

const sampleOverview = {
  generated_at: new Date().toISOString(),
  controller_url: 'https://127.0.0.1:18443',
  devices: [
    {
      device_id: 'W1',
      display_name: 'home-worker',
      registration_status: 'ACTIVE',
      availability: 'READY',
      last_heartbeat_at: new Date().toISOString(),
      fresh: true,
      slot_reserved: false,
      capabilities: {
        os: 'WINDOWS',
        architecture: 'AMD64',
        logical_cpu_cores: 8,
        memory_mib: 16384,
      },
    },
  ],
  monitoring: {
    window: '24h',
    generated_at: new Date().toISOString(),
    devices: { total: 1, active: 1, fresh: 1, ready: 1, busy: 0 },
    queue: { queued: 0, leased: 0, running: 1, checkpointing: 0, paused: 1 },
    jobs: { total: 2, succeeded: 1, failed: 0, lost: 0, cancelled: 0, active: 1 },
    interruptions: {
      owner_activity: 1,
      manual_pause: 0,
      checkpoints_committed: 1,
      checkpoint_records_preserved: 4500,
    },
    latencies_ms: {
      queue_p50: 100,
      queue_p95: 100,
      staging_p50: 0,
      staging_p95: 0,
      runtime_p50: 3600000,
      runtime_p95: 3600000,
      checkpoint_p50: 120,
      checkpoint_p95: 120,
    },
    compute_ms: {
      total_runtime_ms: 3600000,
      cpu_runtime_ms: 3600000,
      gpu_runtime_ms: 0,
      window_ms: 86400000,
    },
    usage: {
      caller_reported: true,
      records_count: 1,
      input_tokens: 1200,
      output_tokens: 300,
      estimated_cost_usd: 0.015,
    },
  },
  pending_approvals: [samplePendingApproval],
  services: [],
  audit_events: [],
  jobs_list_supported: true,
  errors: {},
};

const LAUNCH_TOKEN = 'a1'.repeat(32);

const checkpointC1 = {
  checkpoint_id: 'C1',
  job_id: 'J3',
  source_attempt_id: 'A3',
  device_id: 'W1',
  format_version: 1,
  runtime_version: 1,
  processed_records: 4500,
  total_records: 10000,
  input_digest: 'a'.repeat(64),
  manifest_digest: 'b'.repeat(64),
  generation: 1,
};

const jobSummaryJ3 = {
  job_id: 'J3',
  subject: 'owner-cli',
  command_id: 'batch',
  state: 'PAUSED',
  pause_reason: 'OWNER_ACTIVITY',
  execution_attempts_used: 0,
  current_checkpoint: checkpointC1,
  latest_attempt: { attempt_id: 'A3', worker_id: 'W1', state: 'CHECKPOINTED' },
  created_at: new Date().toISOString(),
  updated_at: new Date().toISOString(),
};

const jobDetailJ3 = {
  job_id: 'J3',
  state: 'PAUSED',
  spec: {
    command_id: 'batch',
    arguments: ['10000'],
    workspace_id: 'demo',
    requirements: { logical_cpu_cores: 1, memory_mib: 64, os: 'ANY', architecture: 'ANY' },
    timeout_seconds: 300,
    retry_policy: { max_execution_attempts: 1, retry_on_failure: false, retry_on_loss: false },
    checkpoint_policy: { version: 1, format_version: 1, runtime_version: 1 },
  },
  execution_attempts_used: 0,
  pause_reason: 'OWNER_ACTIVITY',
  resume_eligible: true,
  current_checkpoint: checkpointC1,
  latest_attempt: null as unknown,
};

const reportArtifact = {
  artifact_id: 'R1',
  job_id: 'J3',
  attempt_id: 'A3',
  name: 'test-report.json',
  media_type: 'application/json',
  size: 120,
  sha256: 'c'.repeat(64),
  created_at: new Date().toISOString(),
  expires_at: new Date(Date.now() + 3600_000).toISOString(),
  expired: false,
};

// Fetch handler for the Jobs screen with J3 and a test-report.json preview.
function jobsFetch(previewContent: string, previewTruncated = false, detail: unknown = jobDetailJ3) {
  return async (input: RequestInfo | URL) => {
    const url = String(input);
    if (url === '/api/bootstrap') return mockJson(sampleBootstrap);
    if (url === '/api/overview') return mockJson(sampleOverview);
    if (url.startsWith('/api/jobs?')) return mockJson({ jobs: [jobSummaryJ3] });
    if (url === '/api/jobs/J3') return mockJson(detail);
    if (url === '/api/jobs/J3/timeline') return mockJson({}, 403);
    if (url.startsWith('/api/jobs/J3/artifacts?')) return mockJson({ artifacts: [reportArtifact] });
    if (url.startsWith('/api/jobs/J3/artifacts/R1/preview')) {
      return mockJson({
        artifact_id: 'R1',
        name: 'test-report.json',
        media_type: 'application/json',
        size: previewTruncated ? 200_000 : 120,
        sha256: 'c'.repeat(64),
        offset: 0,
        length: previewContent.length,
        truncated: previewTruncated,
        untrusted_data: true,
        content: previewContent,
      });
    }
    return mockJson({});
  };
}

async function openJobJ3Artifacts(user: ReturnType<typeof userEvent.setup>) {
  await waitFor(() => expect(screen.getByText('Open Jobs')).toBeInTheDocument());
  await user.click(screen.getByText('Open Jobs'));
  await waitFor(() => expect(screen.getByText('4500/10000 records')).toBeInTheDocument());
  await user.click(screen.getByText('J3'));
  await waitFor(() => expect(screen.getByText('4500 / 10000 records (45%)')).toBeInTheDocument());
  await user.click(screen.getByRole('tab', { name: /Artifacts & Test Report/i }));
}

function callsTo(spy: ReturnType<typeof vi.fn>, path: string) {
  return spy.mock.calls.filter((c) => String(c[0]) === path);
}

describe('Dashboard SPA', () => {
  const fetchSpy = vi.fn();

  beforeEach(() => {
    setCsrfToken('');
    localStorage.clear();
    sessionStorage.clear();
    window.history.replaceState(null, '', '/');
    fetchSpy.mockReset();
    vi.stubGlobal('fetch', fetchSpy);
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('calculates labeled energy estimate accurately', () => {
    // 200 W for 1 hour (3,600,000 ms) at $0.25/kWh -> 0.2 kWh -> $0.05
    const est = calculateEnergyEstimate(200, 3_600_000, 0.25);
    expect(est.runHours).toBeCloseTo(1, 6);
    expect(est.estimatedKwh).toBeCloseTo(0.2, 6);
    expect(est.estimatedCost).toBeCloseTo(0.05, 6);
    expect(calculateEnergyEstimate(-10, 1000, 0.5).estimatedKwh).toBe(0);
  });

  it('injects X-Fabric-CSRF header strictly from memory on mutating requests', async () => {
    fetchSpy.mockImplementation(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url === '/api/bootstrap') return mockJson(sampleBootstrap);
      return mockJson({ approval_id: 'P1', state: 'APPROVED' });
    });

    await api.bootstrap();
    expect(localStorage.getItem('csrf_token')).toBeNull();
    expect(sessionStorage.length).toBe(0);

    await api.approveApproval('P1', 'looks safe');
    const postCall = fetchSpy.mock.calls.find((c) => String(c[0]) === '/api/approvals/P1/approve');
    expect(postCall).toBeTruthy();
    const init = postCall![1] as RequestInit;
    const headers = new Headers(init.headers);
    expect(headers.get('X-Fabric-CSRF')).toBe('csrf-test-token-1234');
    expect(init.credentials).toBe('same-origin');
  });

  it('renders pending approvals and commits one-click Approve decision', async () => {
    let approved = false;
    fetchSpy.mockImplementation(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url === '/api/bootstrap') return mockJson(sampleBootstrap);
      if (url === '/api/overview') return mockJson(sampleOverview);
      if (url.startsWith('/api/approvals?state=PENDING')) {
        return mockJson({ approvals: approved ? [] : [samplePendingApproval] });
      }
      if (url === '/api/approvals/P1/approve' && init?.method === 'POST') {
        approved = true;
        return mockJson({ ...samplePendingApproval, state: 'APPROVED' });
      }
      if (url.startsWith('/api/sessions')) return mockJson({ sessions: [] });
      if (url.startsWith('/api/audit-events')) return mockJson({ events: [] });
      return mockJson({});
    });

    const user = userEvent.setup();
    render(<App />);

    await waitFor(() => expect(screen.getByText('Review Approvals')).toBeInTheDocument());
    await user.click(screen.getByText('Review Approvals'));

    await waitFor(() => expect(screen.getByText('P1')).toBeInTheDocument());
    await user.type(screen.getByLabelText('Owner note for P1'), 'ok');
    await user.click(screen.getByRole('button', { name: 'Approve' }));

    await waitFor(() => {
      const call = fetchSpy.mock.calls.find((c) => String(c[0]) === '/api/approvals/P1/approve');
      expect(call).toBeTruthy();
      expect(new Headers((call![1] as RequestInit).headers).get('X-Fabric-CSRF')).toBe(
        'csrf-test-token-1234'
      );
    });
  });

  it('renders checkpoint progress and escapes untrusted test-report.json / diagnostic output', async () => {
    const xss = '<img src=x onerror="window.__xss=1">';
    fetchSpy.mockImplementation(
      jobsFetch(
        JSON.stringify({
          schema_version: 1,
          classification: 'ASSERTION_FAILURE',
          actionable_summary: xss,
          summary: { packages_total: 1, packages_passed: 0, packages_failed: 1, tests_total: 1, tests_passed: 0, tests_failed: 1, tests_skipped: 0 },
          failures: [{ package: 'ex', test: 'TestX', kind: 'ASSERTION', output: xss, truncated: false }],
        })
      )
    );

    const user = userEvent.setup();
    render(<App />);
    await openJobJ3Artifacts(user);

    await waitFor(() =>
      expect(screen.getByText(/Untrusted workload output — test-report.json/i)).toBeInTheDocument()
    );
    expect(screen.getAllByText(xss).length).toBeGreaterThanOrEqual(2);
    expect(document.querySelector('img')).toBeNull();
  });

  it('shows graceful fallback when older Controller lacks GET /v1/jobs', async () => {
    fetchSpy.mockImplementation(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url === '/api/bootstrap') {
        return mockJson({
          ...sampleBootstrap,
          capabilities: { ...sampleBootstrap.capabilities, jobs_list: 'unsupported' },
        });
      }
      if (url === '/api/overview') {
        return mockJson({ ...sampleOverview, jobs_list_supported: false });
      }
      if (url.startsWith('/api/jobs?')) {
        return mockJson({ code: 'JOBS_LIST_UNSUPPORTED', message: 'Upgrade Controller.' }, 404);
      }
      return mockJson({});
    });

    const user = userEvent.setup();
    render(<App />);
    await waitFor(() => expect(screen.getByText('Open Jobs')).toBeInTheDocument());
    await user.click(screen.getByText('Open Jobs'));
    await waitFor(() => expect(screen.getByText(/JOBS_LIST_UNSUPPORTED/)).toBeInTheDocument());
  });

  it('reads and clears the #launch= fragment before anything else', () => {
    window.history.replaceState(null, '', `/?view=jobs#launch=${LAUNCH_TOKEN}`);
    expect(takeLaunchFragment()).toBe(LAUNCH_TOKEN);
    expect(window.location.hash).toBe('');
    expect(window.location.search).toBe('?view=jobs');
    expect(window.location.href).not.toContain(LAUNCH_TOKEN);
    expect(takeLaunchFragment()).toBeNull();

    window.history.replaceState(null, '', '/#launch=not-a-token');
    expect(takeLaunchFragment()).toBeNull();
    expect(window.location.hash).toBe('');

    expect(normalizeLaunchInput(`http://127.0.0.1:18080/#launch=${LAUNCH_TOKEN}`)).toBe(LAUNCH_TOKEN);
    expect(normalizeLaunchInput(` ${LAUNCH_TOKEN.toUpperCase()} `)).toBe(LAUNCH_TOKEN);
    expect(normalizeLaunchInput('nope')).toBeNull();
  });

  it('exchanges the launch token before bootstrap and uses the returned CSRF token', async () => {
    fetchSpy.mockImplementation(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url === '/api/auth/exchange') return mockJson({ authenticated: true, csrf_token: 'csrf-from-exchange' });
      if (url === '/api/bootstrap') return mockJson({ ...sampleBootstrap, csrf_token: 'csrf-from-exchange' });
      if (url === '/api/overview') return mockJson(sampleOverview);
      return mockJson({});
    });

    render(<App launchToken={LAUNCH_TOKEN} />);
    await waitFor(() => expect(screen.getByText('Review Approvals')).toBeInTheDocument());

    const urls = fetchSpy.mock.calls.map((c) => String(c[0]));
    expect(urls.indexOf('/api/auth/exchange')).toBe(0);
    expect(urls.indexOf('/api/bootstrap')).toBeGreaterThan(0);
    const [, init] = callsTo(fetchSpy, '/api/auth/exchange')[0];
    expect((init as RequestInit).method).toBe('POST');
    expect(JSON.parse(String((init as RequestInit).body))).toEqual({ launch_token: LAUNCH_TOKEN });
    expect(callsTo(fetchSpy, '/api/auth/exchange')).toHaveLength(1);

    await api.approveApproval('P1', '');
    const post = callsTo(fetchSpy, '/api/approvals/P1/approve')[0];
    expect(new Headers((post[1] as RequestInit).headers).get('X-Fabric-CSRF')).toBe('csrf-from-exchange');
    expect(localStorage.length).toBe(0);
    expect(sessionStorage.length).toBe(0);
  });

  it('shows the unlock form when there is no session and unlocks with a pasted launch URL', async () => {
    let unlocked = false;
    fetchSpy.mockImplementation(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url === '/api/bootstrap') {
        return unlocked
          ? mockJson(sampleBootstrap)
          : mockJson({ code: 'UNAUTHENTICATED', message: 'Dashboard session required' }, 401);
      }
      if (url === '/api/auth/exchange' && init?.method === 'POST') {
        const body = JSON.parse(String(init.body)) as { launch_token: string };
        if (body.launch_token !== LAUNCH_TOKEN) {
          return mockJson({ code: 'UNAUTHENTICATED', message: 'Launch token is invalid or already used' }, 401);
        }
        unlocked = true;
        return mockJson({ authenticated: true, csrf_token: 'csrf-test-token-1234' });
      }
      if (url === '/api/overview') return mockJson(sampleOverview);
      return mockJson({});
    });

    const user = userEvent.setup();
    render(<App />);
    await waitFor(() => expect(screen.getByText('Enter dashboard launch token')).toBeInTheDocument());
    expect(callsTo(fetchSpy, '/api/overview')).toHaveLength(0);

    await user.type(screen.getByLabelText('Launch token'), 'b2'.repeat(32));
    await user.click(screen.getByRole('button', { name: 'Unlock' }));
    await waitFor(() => expect(screen.getByText(/invalid or already used/)).toBeInTheDocument());

    await user.type(screen.getByLabelText('Launch token'), `http://127.0.0.1:18080/#launch=${LAUNCH_TOKEN}`);
    await user.click(screen.getByRole('button', { name: 'Unlock' }));
    await waitFor(() => expect(screen.getByText('Review Approvals')).toBeInTheDocument());
    expect(localStorage.length).toBe(0);
    expect(sessionStorage.length).toBe(0);
  });

  it('falls back to the unlock form with a notice when the launch URL was already used', async () => {
    fetchSpy.mockImplementation(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url === '/api/auth/exchange') {
        return mockJson({ code: 'UNAUTHENTICATED', message: 'Launch token is invalid or already used' }, 401);
      }
      if (url === '/api/bootstrap') return mockJson({ code: 'UNAUTHENTICATED', message: 'Dashboard session required' }, 401);
      return mockJson({});
    });

    // A distinct token: the exchange is memoized per page load, keyed by token.
    render(<App launchToken={'c3'.repeat(32)} />);
    await waitFor(() => expect(screen.getByText(/launch URL was already used/)).toBeInTheDocument());
    expect(screen.getByText('Enter dashboard launch token')).toBeInTheDocument();
  });

  it('locks on a lost dashboard session but not on a revoked Controller token', async () => {
    let sessionAlive = true;
    fetchSpy.mockImplementation(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url === '/api/bootstrap') return mockJson(sampleBootstrap);
      if (url === '/api/overview') return mockJson(sampleOverview);
      if (url.startsWith('/api/monitoring/summary')) {
        return sessionAlive
          ? mockJson({ code: 'CONTROLLER_UNAUTHENTICATED', message: 'Controller rejected the dashboard owner token' }, 401)
          : mockJson({ code: 'UNAUTHENTICATED', message: 'Dashboard session required' }, 401);
      }
      return mockJson({});
    });

    const user = userEvent.setup();
    render(<App />);
    await waitFor(() => expect(screen.getByText('Review Approvals')).toBeInTheDocument());
    await user.click(screen.getByText('Monitoring & Analytics'));
    await waitFor(() => expect(screen.getByText(/Controller rejected the dashboard owner token/)).toBeInTheDocument());
    expect(screen.queryByText('Enter dashboard launch token')).toBeNull();

    sessionAlive = false;
    await user.click(screen.getByRole('button', { name: 'Refresh' }));
    await waitFor(() => expect(screen.getByText('Enter dashboard launch token')).toBeInTheDocument());
    expect(screen.getByText(/session ended/)).toBeInTheDocument();
  });

  it('runs bootstrap once and refreshes only active-screen data', async () => {
    fetchSpy.mockImplementation(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url === '/api/bootstrap') return mockJson(sampleBootstrap);
      if (url === '/api/overview') return mockJson(sampleOverview);
      if (url.startsWith('/api/monitoring/summary')) return mockJson(sampleOverview.monitoring);
      return mockJson({});
    });

    const user = userEvent.setup();
    render(<App />);
    await waitFor(() => expect(screen.getByText('Review Approvals')).toBeInTheDocument());
    await user.click(screen.getByRole('button', { name: 'Refresh' }));
    await waitFor(() => expect(callsTo(fetchSpy, '/api/overview')).toHaveLength(2));

    // Off the overview-backed screens, a refresh reloads that screen only.
    await user.click(screen.getByText('Monitoring & Analytics'));
    await user.click(screen.getByRole('button', { name: 'Refresh' }));
    await waitFor(() =>
      expect(fetchSpy.mock.calls.filter((c) => String(c[0]).startsWith('/api/monitoring/summary')).length).toBeGreaterThanOrEqual(2)
    );
    expect(callsTo(fetchSpy, '/api/overview')).toHaveLength(2);
    expect(callsTo(fetchSpy, '/api/bootstrap')).toHaveLength(1);
  });

  it('skips overview parts a scoped token is forbidden from reading', async () => {
    fetchSpy.mockImplementation(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url === '/api/bootstrap') {
        return mockJson({
          ...sampleBootstrap,
          capabilities: { ...sampleBootstrap.capabilities, approvals: 'forbidden', audit: 'forbidden' },
        });
      }
      if (url.startsWith('/api/overview')) return mockJson({ ...sampleOverview, pending_approvals: [] });
      return mockJson({});
    });

    render(<App />);
    await waitFor(() => expect(fetchSpy.mock.calls.some((c) => String(c[0]).startsWith('/api/overview'))).toBe(true));
    const overviewURL = fetchSpy.mock.calls.map((c) => String(c[0])).find((u) => u.startsWith('/api/overview'))!;
    const parts = new URLSearchParams(overviewURL.split('?')[1]).get('parts')!.split(',');
    expect(parts).toEqual(['devices', 'monitoring', 'services', 'jobs_list']);
  });

  it('commits a Deny decision with the CSRF header', async () => {
    let denied = false;
    fetchSpy.mockImplementation(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url === '/api/bootstrap') return mockJson(sampleBootstrap);
      if (url === '/api/overview') return mockJson(sampleOverview);
      if (url.startsWith('/api/approvals?state=PENDING')) {
        return mockJson({ approvals: denied ? [] : [samplePendingApproval] });
      }
      if (url === '/api/approvals/P1/deny' && init?.method === 'POST') {
        denied = true;
        return mockJson({ ...samplePendingApproval, state: 'DENIED' });
      }
      if (url.startsWith('/api/sessions')) return mockJson({ sessions: [] });
      if (url.startsWith('/api/audit-events')) return mockJson({ events: [] });
      return mockJson({});
    });

    const user = userEvent.setup();
    render(<App />);
    await waitFor(() => expect(screen.getByText('Review Approvals')).toBeInTheDocument());
    await user.click(screen.getByText('Review Approvals'));
    await waitFor(() => expect(screen.getByText('P1')).toBeInTheDocument());
    await user.type(screen.getByLabelText('Owner note for P1'), 'not this snapshot');
    await user.click(screen.getByRole('button', { name: 'Deny' }));

    await waitFor(() => expect(screen.getByText('P1 denied')).toBeInTheDocument());
    const [, init] = callsTo(fetchSpy, '/api/approvals/P1/deny')[0];
    expect(new Headers((init as RequestInit).headers).get('X-Fabric-CSRF')).toBe('csrf-test-token-1234');
    expect(JSON.parse(String((init as RequestInit).body))).toEqual({ note: 'not this snapshot' });
    expect(callsTo(fetchSpy, '/api/approvals/P1/approve')).toHaveLength(0);
    await waitFor(() => expect(screen.getByText('No approval requests match this filter.')).toBeInTheDocument());
  });

  it('revokes an APPROVED grant from the filtered approvals list', async () => {
    let revoked = false;
    const approved = { ...samplePendingApproval, state: 'APPROVED' };
    fetchSpy.mockImplementation(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url === '/api/bootstrap') return mockJson(sampleBootstrap);
      if (url === '/api/overview') return mockJson({ ...sampleOverview, pending_approvals: [] });
      if (url.startsWith('/api/approvals?state=PENDING')) return mockJson({ approvals: [] });
      if (url.startsWith('/api/approvals?state=APPROVED')) {
        return mockJson({ approvals: revoked ? [] : [approved] });
      }
      if (url === '/api/approvals/P1/revoke' && init?.method === 'POST') {
        revoked = true;
        return mockJson({ ...approved, state: 'REVOKED' });
      }
      if (url.startsWith('/api/sessions')) return mockJson({ sessions: [] });
      if (url.startsWith('/api/audit-events')) return mockJson({ events: [] });
      return mockJson({});
    });

    const user = userEvent.setup();
    render(<App />);
    await waitFor(() => expect(screen.getByText('Agents & Audit')).toBeInTheDocument());
    await user.click(screen.getByText('Agents & Audit'));
    await user.selectOptions(screen.getByLabelText('Approval state filter'), 'APPROVED');
    await waitFor(() => expect(screen.getByRole('button', { name: 'Revoke' })).toBeInTheDocument());
    expect(screen.queryByRole('button', { name: 'Approve' })).toBeNull();
    await user.click(screen.getByRole('button', { name: 'Revoke' }));

    await waitFor(() => expect(screen.getByText('P1 revoked')).toBeInTheDocument());
    const [, init] = callsTo(fetchSpy, '/api/approvals/P1/revoke')[0];
    expect((init as RequestInit).method).toBe('POST');
    expect(new Headers((init as RequestInit).headers).get('X-Fabric-CSRF')).toBe('csrf-test-token-1234');
  });

  it('coerces a malformed test-report.json shape without crashing the screen', async () => {
    fetchSpy.mockImplementation(
      jobsFetch(
        JSON.stringify({
          schema_version: '1',
          classification: 'ASSERTION_FAILURE',
          summary: { tests_passed: 'many', tests_failed: 2, tests_skipped: null },
          failures: [
            { package: 'ex', test: { nested: true }, kind: 7, output: { bytes: [1, 2] }, source_line: 'x' },
            'not-an-object',
          ],
        })
      )
    );

    const user = userEvent.setup();
    render(<App />);
    await openJobJ3Artifacts(user);

    await waitFor(() => expect(screen.getByText('{"bytes":[1,2]}')).toBeInTheDocument());
    expect(screen.getByText(/Tests: 0 passed \/ 2 failed/)).toBeInTheDocument();
    expect(screen.queryByText(/failed to render/)).toBeNull();
  });

  it('explains truncated or malformed test-report.json instead of hiding it', async () => {
    const full = JSON.stringify({ schema_version: 1, classification: 'PASS', failures: [] });
    fetchSpy.mockImplementation(jobsFetch(full.slice(0, 20), true));

    const user = userEvent.setup();
    const { unmount } = render(<App />);
    await openJobJ3Artifacts(user);
    await waitFor(() => expect(screen.getByText(/larger than the 64 KiB preview limit/)).toBeInTheDocument());
    unmount();

    fetchSpy.mockImplementation(jobsFetch(full.slice(0, 20)));
    render(<App />);
    await openJobJ3Artifacts(user);
    await waitFor(() => expect(screen.getByText(/malformed or truncated JSON/)).toBeInTheDocument());

    expect(parseGoTestReport('[1,2]', false)).toEqual({
      ok: false,
      message: 'test-report.json does not match the expected report structure.',
    });
  });

  it('shows a withheld-output notice instead of stdout/stderr for inspector tokens', async () => {
    const withheld = {
      ...jobDetailJ3,
      state: 'SUCCEEDED',
      latest_attempt: {
        attempt_id: 'A3',
        worker_id: 'W1',
        fencing_token: '1',
        state: 'SUCCEEDED',
        lease_expires_at: new Date().toISOString(),
        result: { outcome: 'EXITED', exit_code: 0, output_withheld: true },
      },
    };
    fetchSpy.mockImplementation(jobsFetch('{}', false, withheld));

    const user = userEvent.setup();
    render(<App />);
    await waitFor(() => expect(screen.getByText('Open Jobs')).toBeInTheDocument());
    await user.click(screen.getByText('Open Jobs'));
    await waitFor(() => expect(screen.getByText('J3')).toBeInTheDocument());
    await user.click(screen.getByText('J3'));
    await waitFor(() => expect(screen.getByText(/stdout\/stderr withheld/)).toBeInTheDocument());
    expect(screen.queryByText(/stdout \(truncated=/)).toBeNull();
  });

  it('omits local worker panel when disabled and saves policy when enabled', async () => {
    const user = userEvent.setup();
    fetchSpy.mockImplementation(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.endsWith('/api/bootstrap')) {
        return mockJson({ ...sampleBootstrap, local_worker_enabled: false });
      }
      if (url.includes('/api/overview')) {
        return mockJson(sampleOverview);
      }
      return mockJson({});
    });
    const { unmount } = render(<App />);
    await waitFor(() => expect(screen.getByRole('button', { name: 'Devices' })).toBeInTheDocument());
    await user.click(screen.getByRole('button', { name: 'Devices' }));
    await waitFor(() => expect(screen.getByText(/home-worker/)).toBeInTheDocument());
    expect(screen.queryByText(/This Machine \(Offline Local Worker Controls\)/)).toBeNull();
    unmount();

    let savedBody: unknown = null;
    const localPayload = {
      configured: true,
      paused: false,
      stopped: false,
      policy_exists: true,
      policy: {
        version: 1,
        idle_only: false,
        idle_threshold_seconds: 300,
        cooldown_seconds: 2,
        quiet_hours: [],
        blocked_executables: [],
      },
      status: {
        schema_version: 1,
        worker_pid: 4242,
        device_id: 'W1',
        connectivity: 'CONNECTED',
        admission_state: 'READY',
        effective_policy: {
          idle_only: false,
          idle_threshold_seconds: 300,
          cooldown_seconds: 2,
          quiet_hours_count: 0,
          blocked_executables_count: 0,
          source: 'policy.json',
        },
        updated_at: new Date().toISOString(),
        exists: true,
        live: true,
        stale: false,
        paused: false,
        stop_marker: false,
        stop_confirmed: false,
      },
    };
    fetchSpy.mockImplementation(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.endsWith('/api/bootstrap')) {
        return mockJson({ ...sampleBootstrap, local_worker_enabled: true });
      }
      if (url.includes('/api/overview')) {
        return mockJson(sampleOverview);
      }
      if (url.endsWith('/api/local-worker/status')) {
        return mockJson(localPayload);
      }
      if (url.endsWith('/api/local-worker/policy')) {
        savedBody = JSON.parse(String(init?.body ?? '{}'));
        return mockJson({ ...localPayload, policy: savedBody });
      }
      return mockJson({});
    });

    render(<App />);
    await waitFor(() => expect(screen.getByRole('button', { name: 'Devices' })).toBeInTheDocument());
    await user.click(screen.getByRole('button', { name: 'Devices' }));
    await waitFor(() =>
      expect(screen.getByText(/This Machine \(Offline Local Worker Controls\)/)).toBeInTheDocument()
    );
    await user.type(screen.getByLabelText('Blocked executable basename'), 'OBS64.EXE');
    await user.click(screen.getByRole('button', { name: 'Add .exe' }));
    await user.click(screen.getByRole('button', { name: 'Save Local Policy' }));
    await waitFor(() => expect(savedBody).not.toBeNull());
    expect((savedBody as { blocked_executables: string[] }).blocked_executables).toEqual(['obs64.exe']);
  });

  it('keeps the startup idle-only setting when saving without policy.json and reports a pending stop', async () => {
    const user = userEvent.setup();
    let savedBody: Record<string, unknown> | null = null;
    const status = {
      schema_version: 1,
      worker_pid: 4242,
      device_id: 'W1',
      connectivity: 'CONNECTED',
      admission_state: 'READY',
      effective_policy: {
        idle_only: true,
        idle_threshold_seconds: 420,
        cooldown_seconds: 2,
        quiet_hours_count: 0,
        blocked_executables_count: 0,
        source: 'env',
      },
      updated_at: new Date().toISOString(),
      exists: true,
      live: true,
      stale: false,
      paused: false,
      stop_marker: false,
      stop_confirmed: false,
    };
    // No policy.json: the BFF returns no policy object.
    const localPayload = { configured: true, paused: false, stopped: false, policy_exists: false, status };
    fetchSpy.mockImplementation(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.endsWith('/api/bootstrap')) {
        return mockJson({ ...sampleBootstrap, local_worker_enabled: true });
      }
      if (url.includes('/api/overview')) {
        return mockJson(sampleOverview);
      }
      if (url.endsWith('/api/local-worker/status')) {
        return mockJson(localPayload);
      }
      if (url.endsWith('/api/local-worker/policy')) {
        savedBody = JSON.parse(String(init?.body ?? '{}'));
        return mockJson({ ...localPayload, policy_exists: true, policy: savedBody });
      }
      if (url.endsWith('/api/local-worker/stop')) {
        return mockJson({
          ...localPayload,
          stopped: true,
          removed_service_containers: 0,
          status: { ...status, admission_state: 'STOPPING_EMERGENCY', stop_marker: true, stop_confirmed: false },
        });
      }
      return mockJson({});
    });

    render(<App />);
    await waitFor(() => expect(screen.getByRole('button', { name: 'Devices' })).toBeInTheDocument());
    await user.click(screen.getByRole('button', { name: 'Devices' }));
    await waitFor(() => expect(screen.getByLabelText('Idle-Only Mode')).toBeInTheDocument());
    expect((screen.getByLabelText('Idle-Only Mode') as HTMLSelectElement).value).toBe('inherit');
    expect(screen.getByText(/idle-only on, threshold 420s/)).toBeInTheDocument();

    await user.clear(screen.getByLabelText('Quiet hours start'));
    await user.type(screen.getByLabelText('Quiet hours start'), '22:00');
    await user.click(screen.getByRole('button', { name: 'Add Window' }));
    await user.click(screen.getByRole('button', { name: 'Save Local Policy' }));
    await waitFor(() => expect(savedBody).not.toBeNull());
    const body = savedBody as unknown as Record<string, unknown>;
    expect(body).not.toHaveProperty('idle_only');
    expect(body).not.toHaveProperty('idle_threshold_seconds');
    expect(body).not.toHaveProperty('cooldown_seconds');
    expect(body.quiet_hours).toEqual([{ start: '22:00', end: '07:00' }]);

    await user.click(screen.getByRole('button', { name: 'Emergency Stop' }));
    await user.click(screen.getByRole('button', { name: 'Confirm Emergency Stop' }));
    await waitFor(() => expect(screen.getByText(/Emergency stop requested; waiting for worker exit/)).toBeInTheDocument());
    expect(screen.queryByText(/Emergency stop completed/)).toBeNull();
  });
});
