import { useCallback, useEffect, useRef, useState } from 'react';
import { ApiError, SESSION_REQUIRED_CODE, api, exchangeLaunchTokenOnce, onSessionLost } from './api';
import { ErrorBoundary } from './components/ErrorBoundary';
import { UnlockScreen } from './components/UnlockScreen';
import { AgentsScreen } from './screens/AgentsScreen';
import { DevicesScreen } from './screens/DevicesScreen';
import { JobsScreen } from './screens/JobsScreen';
import { MonitoringScreen } from './screens/MonitoringScreen';
import { OverviewScreen } from './screens/OverviewScreen';
import { ServicesScreen } from './screens/ServicesScreen';
import type { BootstrapResponse, NavSection, OverviewPart, OverviewResponse } from './types';

const NAV_ITEMS: { id: NavSection; label: string }[] = [
  { id: 'overview', label: 'Overview' },
  { id: 'devices', label: 'Devices' },
  { id: 'jobs', label: 'Jobs' },
  { id: 'agents', label: 'Agents & Approvals' },
  { id: 'services', label: 'Private Services' },
  { id: 'monitoring', label: 'Monitoring & Analytics' },
];

// Active-screen polling cadence; ticks are skipped while the tab is hidden.
export const POLL_INTERVAL_MS = 10_000;

const PART_CAPABILITY: Record<OverviewPart, keyof BootstrapResponse['capabilities']> = {
  devices: 'devices',
  monitoring: 'monitoring',
  approvals: 'approvals',
  services: 'services',
  audit_events: 'audit',
  jobs_list: 'jobs_list',
};
const ALL_PARTS = Object.keys(PART_CAPABILITY) as OverviewPart[];

// Overview parts the owner token may read. Skipping forbidden parts keeps a
// scoped token from writing a Controller denial audit row on every poll.
// undefined means no filter (every part allowed).
function allowedOverviewParts(b: BootstrapResponse | null): OverviewPart[] | undefined {
  if (!b) return undefined;
  const parts = ALL_PARTS.filter((p) => b.capabilities[PART_CAPABILITY[p]] !== 'forbidden');
  return parts.length === ALL_PARTS.length ? undefined : parts;
}

type AuthState = 'checking' | 'locked' | 'ready';

export function App({ launchToken = null }: { launchToken?: string | null }) {
  const [auth, setAuth] = useState<AuthState>('checking');
  const [unlockNotice, setUnlockNotice] = useState<string | null>(null);
  const [section, setSection] = useState<NavSection>('overview');
  const [bootstrap, setBootstrap] = useState<BootstrapResponse | null>(null);
  const [bootError, setBootError] = useState<string | null>(null);
  const [overview, setOverview] = useState<OverviewResponse | null>(null);
  const [overviewErr, setOverviewErr] = useState<string | null>(null);
  const [overviewLoading, setOverviewLoading] = useState(false);
  const overviewLoaded = useRef(false);
  const [pendingCount, setPendingCount] = useState(0);
  const [polling, setPolling] = useState(true);
  const [refreshTick, setRefreshTick] = useState(0);
  const [toast, setToast] = useState<{ msg: string; isError: boolean } | null>(null);

  const notify = useCallback((msg: string, isError = false) => {
    setToast({ msg, isError });
  }, []);

  useEffect(() => {
    if (!toast) return;
    const t = window.setTimeout(() => setToast(null), 4500);
    return () => window.clearTimeout(t);
  }, [toast]);

  // Bootstrap runs once per sign-in, never on the polling tick.
  const signIn = useCallback(async () => {
    try {
      const b = await api.bootstrap();
      setBootstrap(b);
      setBootError(null);
      setAuth('ready');
    } catch (err) {
      if (err instanceof ApiError && err.status === 401 && err.code === SESSION_REQUIRED_CODE) {
        setAuth('locked');
        return;
      }
      setBootError(err instanceof Error ? err.message : 'Unable to reach dashboard BFF.');
      setAuth('ready');
    }
  }, []);

  useEffect(() => {
    let cancelled = false;
    void (async () => {
      if (launchToken) {
        const ok = await exchangeLaunchTokenOnce(launchToken);
        if (!ok && !cancelled) {
          setUnlockNotice('That launch URL was already used or is invalid. Use the latest launch URL printed by fabric-dashboard.');
        }
      }
      if (!cancelled) await signIn();
    })();
    return () => {
      cancelled = true;
    };
  }, [launchToken, signIn]);

  useEffect(
    () =>
      onSessionLost(() => {
        setAuth('locked');
        setBootstrap(null);
        setOverview(null);
        overviewLoaded.current = false;
        setUnlockNotice('Your dashboard session ended (for example, fabric-dashboard restarted). Enter the current launch token.');
      }),
    []
  );

  const unlock = useCallback(
    async (token: string): Promise<string | null> => {
      try {
        await api.exchangeLaunchToken(token);
      } catch (err) {
        return err instanceof Error ? err.message : 'Launch token rejected.';
      }
      setUnlockNotice(null);
      await signIn();
      return null;
    },
    [signIn]
  );

  const loadOverview = useCallback(async () => {
    const parts = allowedOverviewParts(bootstrap);
    if (parts && parts.length === 0) return;
    setOverviewLoading(true);
    try {
      const res = await api.overview(parts);
      setOverview(res);
      overviewLoaded.current = true;
      setPendingCount(res.pending_approvals.length);
      setOverviewErr(null);
    } catch (err) {
      setOverviewErr(err instanceof Error ? err.message : 'Failed to load overview.');
    } finally {
      setOverviewLoading(false);
    }
  }, [bootstrap]);

  // The overview loads once after sign-in (for the approvals badge) and then
  // refreshes only while an overview-backed screen is visible.
  const wantsOverview = section === 'overview' || section === 'devices';
  useEffect(() => {
    if (auth !== 'ready') return;
    if (overviewLoaded.current && !wantsOverview) return;
    void loadOverview();
  }, [auth, wantsOverview, loadOverview, refreshTick]);

  useEffect(() => {
    if (!polling || auth !== 'ready') return;
    const tick = () => {
      if (!document.hidden) setRefreshTick((t) => t + 1);
    };
    const id = window.setInterval(tick, POLL_INTERVAL_MS);
    document.addEventListener('visibilitychange', tick);
    return () => {
      window.clearInterval(id);
      document.removeEventListener('visibilitychange', tick);
    };
  }, [polling, auth]);

  if (auth === 'checking') {
    return (
      <div className="unlock-shell">
        <p className="muted">Connecting to dashboard…</p>
      </div>
    );
  }
  if (auth === 'locked') {
    return <UnlockScreen notice={unlockNotice} onUnlock={unlock} />;
  }

  const currentLabel = NAV_ITEMS.find((i) => i.id === section)?.label ?? 'Overview';
  const jobsListSupported = overview
    ? overview.jobs_list_supported
    : bootstrap?.capabilities.jobs_list !== 'unsupported';
  // Live connectivity comes from the polled overview once it includes devices.
  const liveDevices = overview !== null && bootstrap?.capabilities.devices !== 'forbidden';
  const connected = liveDevices ? !overview.errors.devices : (bootstrap?.connected ?? false);
  const deviceCount = liveDevices ? overview.devices.length : (bootstrap?.device_count ?? 0);
  const disconnectedReason = bootError ?? (liveDevices ? overview.errors.devices : undefined) ?? bootstrap?.controller_error;

  return (
    <div className="app-shell">
      <aside className="sidebar" aria-label="Primary navigation">
        <div className="brand">
          <div className="brand-mark" aria-hidden="true">
            CF
          </div>
          <div>
            <div className="brand-title">Compute Fabric</div>
            <div className="brand-sub">Owner Control Plane</div>
          </div>
        </div>

        <nav className="nav-list">
          {NAV_ITEMS.map((item) => (
            <button
              key={item.id}
              type="button"
              className={`nav-btn ${section === item.id ? 'active' : ''}`}
              aria-current={section === item.id ? 'page' : undefined}
              onClick={() => setSection(item.id)}
            >
              <span>{item.label}</span>
              {item.id === 'agents' && pendingCount > 0 && (
                <span className="nav-pill" aria-label={`${pendingCount} pending approvals`}>
                  {pendingCount}
                </span>
              )}
            </button>
          ))}
        </nav>

        <div className="sidebar-foot">
          <div>Loopback BFF v{bootstrap?.version ?? '1.8.0'}</div>
          <div className="mono">{bootstrap?.listen_addr ?? '127.0.0.1'}</div>
          <div className="mono">{bootstrap?.controller_url ?? 'connecting…'}</div>
        </div>
      </aside>

      <div className="main-area">
        <header className="topbar">
          <div>
            <h1 className="topbar-title">{currentLabel}</h1>
            <div className="topbar-sub">
              {connected
                ? `Connected to ${bootstrap?.controller_url ?? 'Controller'} · ${deviceCount} device(s)`
                : disconnectedReason ?? 'Connecting to Controller…'}
            </div>
          </div>
          <div className="topbar-actions">
            <span className={`badge ${connected ? 'badge-ok' : 'badge-bad'}`}>
              {connected ? 'CONTROLLER ONLINE' : 'DISCONNECTED'}
            </span>
            <button
              type="button"
              className="btn"
              onClick={() => setPolling((p) => !p)}
            >
              {polling ? 'Pause Polling' : 'Resume Polling'}
            </button>
            <button
              type="button"
              className="btn btn-primary"
              onClick={() => setRefreshTick((t) => t + 1)}
            >
              Refresh
            </button>
          </div>
        </header>

        <main className="content">
          {bootError && <div className="notice notice-bad">{bootError}</div>}

          <ErrorBoundary key={section}>
            {section === 'overview' && (
              <OverviewScreen
                data={overview}
                loading={overviewLoading}
                error={overviewErr}
                onNavigate={setSection}
              />
            )}
            {section === 'devices' && (
              <DevicesScreen
                devices={overview?.devices ?? []}
                loading={overviewLoading}
                error={overviewErr}
                localWorkerEnabled={Boolean(bootstrap?.local_worker_enabled)}
                refreshTick={refreshTick}
                onNotify={notify}
              />
            )}
            {section === 'jobs' && (
              <JobsScreen
                jobsListSupported={jobsListSupported}
                onNotify={notify}
                refreshTick={refreshTick}
              />
            )}
            {section === 'agents' && (
              <AgentsScreen
                onNotify={notify}
                onApprovalsChanged={setPendingCount}
                refreshTick={refreshTick}
              />
            )}
            {section === 'services' && (
              <ServicesScreen onNotify={notify} refreshTick={refreshTick} />
            )}
            {section === 'monitoring' && <MonitoringScreen refreshTick={refreshTick} />}
          </ErrorBoundary>
        </main>
      </div>

      {toast && (
        <div
          className={`toast ${toast.isError ? 'toast-error' : ''}`}
          role="status"
          aria-live="polite"
        >
          <span>{toast.msg}</span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => setToast(null)}
          >
            Dismiss
          </button>
        </div>
      )}
    </div>
  );
}
