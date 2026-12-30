import { StateBadge } from '../components/Badges';
import type { NavSection, OverviewResponse } from '../types';
import { formatAge } from '../utils';

interface Props {
  data: OverviewResponse | null;
  loading: boolean;
  error: string | null;
  onNavigate: (section: NavSection) => void;
}

export function OverviewScreen({ data, loading, error, onNavigate }: Props) {
  if (error && !data) {
    return <div className="notice notice-bad">{error}</div>;
  }
  if (loading && !data) {
    return <div className="card muted">Loading cluster overview…</div>;
  }
  if (!data) {
    return null;
  }

  const activeDevices = data.devices.filter((d) => d.registration_status === 'ACTIVE');
  const readyCount = activeDevices.filter((d) => d.fresh && d.availability === 'READY').length;
  const busyCount = activeDevices.filter((d) => d.fresh && d.availability === 'BUSY').length;
  const staleCount = activeDevices.filter((d) => !d.fresh).length;

  const q = data.monitoring?.queue;
  const queueDepth = q ? q.queued + q.leased + q.running + q.checkpointing : 0;
  const pausedCount = q?.paused ?? 0;

  const healthyServices = data.services.filter((s) => s.state === 'HEALTHY').length;
  const unhealthyServices = data.services.filter(
    (s) => s.state === 'UNHEALTHY' || s.state === 'CRASH_LOOP_BACKOFF' || s.state === 'LOST'
  ).length;

  const pendingApprovals = data.pending_approvals.length;
  const partialErrors = Object.entries(data.errors ?? {}).filter(
    ([k]) => !(k === 'jobs_list' && !data.jobs_list_supported)
  );

  return (
    <>
      {!data.jobs_list_supported && (
        <div className="notice notice-info">
          Connected Controller does not expose <code>GET /v1/jobs</code> yet (OpenAPI v1.7.0 / Step 13).
          Upgrade to <code>:step14</code> for paginated job browsing; direct job ID lookup, devices,
          approvals, sessions, services, and monitoring remain available.
        </div>
      )}
      {partialErrors.length > 0 && (
        <div className="notice notice-warn">
          <strong>Partial data warnings:</strong>{' '}
          {partialErrors.map(([k, msg]) => `${k}: ${msg}`).join(' | ')}
        </div>
      )}

      <div className="stat-grid">
        <div className="stat-card">
          <div className="stat-label">Devices</div>
          <div className="stat-value">
            {readyCount} <span className="muted small">ready</span>
          </div>
          <div className="stat-meta">
            {busyCount} busy · {staleCount} stale · {activeDevices.length} active
          </div>
          <button type="button" className="btn btn-sm" onClick={() => onNavigate('devices')}>
            View Devices
          </button>
        </div>

        <div className="stat-card">
          <div className="stat-label">Queue Depth</div>
          <div className="stat-value">{queueDepth}</div>
          <div className="stat-meta">
            {q?.running ?? 0} running · {q?.queued ?? 0} queued · {pausedCount} paused
          </div>
          <button type="button" className="btn btn-sm" onClick={() => onNavigate('jobs')}>
            Open Jobs
          </button>
        </div>

        <div className={`stat-card ${pendingApprovals > 0 ? 'stat-card-highlight' : ''}`}>
          <div className="stat-label">Pending Approvals</div>
          <div className="stat-value">{pendingApprovals}</div>
          <div className="stat-meta">
            {pendingApprovals > 0
              ? 'Delegated agent requests awaiting review'
              : 'No requests waiting for decision'}
          </div>
          <button
            type="button"
            className={`btn btn-sm ${pendingApprovals > 0 ? 'btn-primary' : ''}`}
            onClick={() => onNavigate('agents')}
          >
            {pendingApprovals > 0 ? 'Review Approvals' : 'Agents & Audit'}
          </button>
        </div>

        <div className="stat-card">
          <div className="stat-label">Private Services</div>
          <div className="stat-value">
            {healthyServices} <span className="muted small">healthy</span>
          </div>
          <div className="stat-meta">
            {unhealthyServices} unhealthy/lost · {data.services.length} total
          </div>
          <button type="button" className="btn btn-sm" onClick={() => onNavigate('services')}>
            Manage Services
          </button>
        </div>
      </div>

      <div className="two-col">
        <section className="card">
          <div className="card-header">
            <h2 className="card-title">24h Compute Snapshot</h2>
            <button type="button" className="btn btn-sm" onClick={() => onNavigate('monitoring')}>
              Analytics
            </button>
          </div>
          {data.monitoring ? (
            <div className="kv-grid">
              <div>
                <div className="kv-label">Succeeded</div>
                <div className="kv-val">{data.monitoring.jobs.succeeded}</div>
              </div>
              <div>
                <div className="kv-label">Failed / Lost</div>
                <div className="kv-val">
                  {data.monitoring.jobs.failed} / {data.monitoring.jobs.lost}
                </div>
              </div>
              <div>
                <div className="kv-label">Cancelled</div>
                <div className="kv-val">{data.monitoring.jobs.cancelled}</div>
              </div>
              <div>
                <div className="kv-label">Checkpoints</div>
                <div className="kv-val">{data.monitoring.interruptions.checkpoints_committed}</div>
              </div>
              <div>
                <div className="kv-label">Owner Interrupts</div>
                <div className="kv-val">{data.monitoring.interruptions.owner_activity}</div>
              </div>
              <div>
                <div className="kv-label">Manual Pauses</div>
                <div className="kv-val">{data.monitoring.interruptions.manual_pause}</div>
              </div>
            </div>
          ) : (
            <p className="muted small">Monitoring summary unavailable for current token scopes.</p>
          )}
        </section>

        <section className="card">
          <div className="card-header">
            <h2 className="card-title">Pending Approvals</h2>
            <button type="button" className="btn btn-sm" onClick={() => onNavigate('agents')}>
              Open Queue
            </button>
          </div>
          {data.pending_approvals.length === 0 ? (
            <p className="muted small">No pending approvals right now.</p>
          ) : (
            <div className="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>ID</th>
                    <th>Requester</th>
                    <th>Project</th>
                    <th>Profile</th>
                  </tr>
                </thead>
                <tbody>
                  {data.pending_approvals.slice(0, 5).map((a) => (
                    <tr key={a.approval_id} className="clickable-row" onClick={() => onNavigate('agents')}>
                      <td className="mono">{a.approval_id}</td>
                      <td>{a.requester_subject}</td>
                      <td className="mono">{a.project_alias}</td>
                      <td>
                        <StateBadge state={a.state} /> {a.profile_id}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </section>
      </div>

      <section className="card">
        <div className="card-header">
          <h2 className="card-title">Recent Audit Events</h2>
          <span className="muted small">Updated {formatAge(data.generated_at)}</span>
        </div>
        {data.audit_events.length === 0 ? (
          <p className="muted small">No recent audit events recorded.</p>
        ) : (
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Time</th>
                  <th>Actor</th>
                  <th>Action</th>
                  <th>Resource</th>
                  <th>Outcome</th>
                  <th>Trace</th>
                </tr>
              </thead>
              <tbody>
                {data.audit_events.map((ev) => (
                  <tr key={ev.id}>
                    <td className="small muted">{formatAge(ev.occurred_at)}</td>
                    <td>
                      <span className="mono">{ev.subject}</span>{' '}
                      <span className="muted small">({ev.actor_type})</span>
                    </td>
                    <td className="mono">{ev.action}</td>
                    <td className="mono">{ev.resource_id || '—'}</td>
                    <td>
                      <StateBadge state={ev.outcome.toUpperCase()} />
                    </td>
                    <td className="mono small">{ev.trace_id || '—'}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>
    </>
  );
}
