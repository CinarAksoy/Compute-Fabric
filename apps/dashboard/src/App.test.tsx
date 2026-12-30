import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { App } from './App';
import { api, setCsrfToken } from './api';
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

describe('Dashboard SPA', () => {
  const fetchSpy = vi.fn();

  beforeEach(() => {
    setCsrfToken('');
    localStorage.clear();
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
    fetchSpy.mockImplementation(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url === '/api/bootstrap') return mockJson(sampleBootstrap);
      if (url === '/api/overview') return mockJson(sampleOverview);
      if (url.startsWith('/api/jobs?')) {
        return mockJson({
          jobs: [
            {
              job_id: 'J3',
              subject: 'owner-cli',
              command_id: 'batch',
              state: 'PAUSED',
              pause_reason: 'OWNER_ACTIVITY',
              execution_attempts_used: 0,
              current_checkpoint: {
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
              },
              latest_attempt: { attempt_id: 'A3', worker_id: 'W1', state: 'CHECKPOINTED' },
              created_at: new Date().toISOString(),
              updated_at: new Date().toISOString(),
            },
          ],
        });
      }
      if (url === '/api/jobs/J3') {
        return mockJson({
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
          current_checkpoint: {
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
          },
          latest_attempt: null,
        });
      }
      if (url === '/api/jobs/J3/timeline') return mockJson({}, 403);
      if (url.startsWith('/api/jobs/J3/artifacts?')) {
        return mockJson({
          artifacts: [
            {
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
            },
          ],
        });
      }
      if (url.startsWith('/api/jobs/J3/artifacts/R1/preview')) {
        return mockJson({
          artifact_id: 'R1',
          name: 'test-report.json',
          media_type: 'application/json',
          size: 120,
          sha256: 'c'.repeat(64),
          offset: 0,
          length: 120,
          truncated: false,
          untrusted_data: true,
          content: JSON.stringify({
            schema_version: 1,
            classification: 'ASSERTION_FAILURE',
            actionable_summary: xss,
            summary: { packages_total: 1, packages_passed: 0, packages_failed: 1, tests_total: 1, tests_passed: 0, tests_failed: 1, tests_skipped: 0 },
            failures: [{ package: 'ex', test: 'TestX', kind: 'ASSERTION', output: xss, truncated: false }],
          }),
        });
      }
      return mockJson({});
    });

    const user = userEvent.setup();
    render(<App />);

    await waitFor(() => expect(screen.getByText('Open Jobs')).toBeInTheDocument());
    await user.click(screen.getByText('Open Jobs'));

    await waitFor(() => expect(screen.getByText('4500/10000 records')).toBeInTheDocument());
    await user.click(screen.getByText('J3'));

    await waitFor(() => expect(screen.getByText('4500 / 10000 records (45%)')).toBeInTheDocument());
    await user.click(screen.getByRole('tab', { name: /Artifacts & Test Report/i }));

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
});
