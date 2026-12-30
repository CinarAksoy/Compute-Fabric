import { useCallback, useEffect, useState } from 'react';
import { api } from './api';
import { AgentsScreen } from './screens/AgentsScreen';
import { DevicesScreen } from './screens/DevicesScreen';
import { JobsScreen } from './screens/JobsScreen';
import { MonitoringScreen } from './screens/MonitoringScreen';
import { OverviewScreen } from './screens/OverviewScreen';
import { ServicesScreen } from './screens/ServicesScreen';
import type { BootstrapResponse, NavSection, OverviewResponse } from './types';

const NAV_ITEMS: { id: NavSection; label: string }[] = [
  { id: 'overview', label: 'Overview' },
  { id: 'devices', label: 'Devices' },
  { id: 'jobs', label: 'Jobs' },
  { id: 'agents', label: 'Agents & Approvals' },
  { id: 'services', label: 'Private Services' },
  { id: 'monitoring', label: 'Monitoring & Analytics' },
];

export function App() {
  const [section, setSection] = useState<NavSection>('overview');
  const [bootstrap, setBootstrap] = useState<BootstrapResponse | null>(null);
  const [bootError, setBootError] = useState<string | null>(null);
  const [overview, setOverview] = useState<OverviewResponse | null>(null);
  const [overviewErr, setOverviewErr] = useState<string | null>(null);
  const [overviewLoading, setOverviewLoading] = useState(false);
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

  const loadBootstrap = useCallback(async () => {
    try {
      const b = await api.bootstrap();
      setBootstrap(b);
      setBootError(null);
    } catch (err) {
      setBootError(err instanceof Error ? err.message : 'Unable to reach dashboard BFF.');
    }
  }, []);

  const loadOverview = useCallback(async () => {
    setOverviewLoading(true);
    try {
      const res = await api.overview();
      setOverview(res);
      setPendingCount(res.pending_approvals.length);
      setOverviewErr(null);
    } catch (err) {
      setOverviewErr(err instanceof Error ? err.message : 'Failed to load overview.');
    } finally {
      setOverviewLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadBootstrap();
    void loadOverview();
  }, [loadBootstrap, loadOverview, refreshTick]);

  useEffect(() => {
    if (!polling) return;
    const id = window.setInterval(() => {
      setRefreshTick((t) => t + 1);
    }, 5000);
    return () => window.clearInterval(id);
  }, [polling]);

  const currentLabel = NAV_ITEMS.find((i) => i.id === section)?.label ?? 'Overview';
  const jobsListSupported = overview
    ? overview.jobs_list_supported
    : bootstrap?.capabilities.jobs_list !== 'unsupported';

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
              {bootstrap?.connected
                ? `Connected to ${bootstrap.controller_url} · ${bootstrap.device_count} device(s)`
                : bootError ?? bootstrap?.controller_error ?? 'Connecting to Controller…'}
            </div>
          </div>
          <div className="topbar-actions">
            <span className={`badge ${bootstrap?.connected ? 'badge-ok' : 'badge-bad'}`}>
              {bootstrap?.connected ? 'CONTROLLER ONLINE' : 'DISCONNECTED'}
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
