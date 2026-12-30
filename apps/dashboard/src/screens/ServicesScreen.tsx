import { useCallback, useEffect, useState } from 'react';
import { api } from '../api';
import { StateBadge, UntrustedFrame } from '../components/Badges';
import type { ServiceHealthEvent, ServiceInfo } from '../types';
import { buildSshTunnelHint, formatAge } from '../utils';

interface Props {
  onNotify: (msg: string, isError?: boolean) => void;
  refreshTick: number;
}

export function ServicesScreen({ onNotify, refreshTick }: Props) {
  const [services, setServices] = useState<ServiceInfo[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [busyId, setBusyId] = useState<string | null>(null);
  const [sshTarget, setSshTarget] = useState('ubuntu@51.170.38.26');
  const [eventsService, setEventsService] = useState<string | null>(null);
  const [events, setEvents] = useState<ServiceHealthEvent[]>([]);
  const [showDeploy, setShowDeploy] = useState(false);

  const load = useCallback(async () => {
    setLoading(true);
    try {
      const res = await api.listServices();
      setServices(res.services);
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to load services.');
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void load();
  }, [load, refreshTick]);

  const openEvents = async (id: string) => {
    if (eventsService === id) {
      setEventsService(null);
      return;
    }
    try {
      const res = await api.serviceEvents(id, 30);
      setEventsService(id);
      setEvents(res.events);
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Failed to load events', true);
    }
  };

  const control = async (id: string, action: 'stop' | 'start') => {
    setBusyId(id);
    try {
      if (action === 'stop') {
        await api.stopService(id);
        onNotify(`Stop requested for ${id}`);
      } else {
        await api.startService(id);
        onNotify(`Start requested for ${id}`);
      }
      await load();
    } catch (err) {
      onNotify(err instanceof Error ? err.message : `Failed to ${action} ${id}`, true);
    } finally {
      setBusyId(null);
    }
  };

  const copyHint = (cmd: string) => {
    void navigator.clipboard?.writeText(cmd).then(
      () => onNotify('Copied SSH tunnel command'),
      () => onNotify('Clipboard unavailable', true)
    );
  };

  return (
    <>
      <section className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Private Services</h2>
            <div className="small muted">Loopback-only services exposed via SSH tunnel.</div>
          </div>
          <div className="row-actions">
            <input
              type="text"
              aria-label="SSH target for tunnel hints"
              value={sshTarget}
              onChange={(e) => setSshTarget(e.target.value)}
              placeholder="ubuntu@worker-host"
            />
            <button type="button" className="btn btn-primary" onClick={() => setShowDeploy(true)}>
              Deploy Service
            </button>
          </div>
        </div>
        {error && <div className="notice notice-bad">{error}</div>}
        {loading && services.length === 0 ? (
          <p className="muted small">Loading services…</p>
        ) : services.length === 0 ? (
          <p className="muted small">No private services registered for this owner.</p>
        ) : (
          <div className="content">
            {services.map((s) => {
              const tunnelCmd = buildSshTunnelHint(s.endpoint.port, sshTarget.trim() || 'ubuntu@<host>');
              return (
                <article className="card" key={s.service_id}>
                  <div className="card-header">
                    <div>
                      <h3 className="card-title">
                        <span className="mono">{s.service_id}</span> · {s.alias}
                      </h3>
                      <div className="small muted mono">
                        {s.profile_id} v{s.profile_version} · device {s.target_device_id || 'auto'} ·{' '}
                        {s.cpu_cores} CPU / {s.memory_mib} MiB · restart={s.restart_policy}
                      </div>
                    </div>
                    <div className="row-actions">
                      <StateBadge state={s.state} />
                      <span className="small muted">desired: {s.desired_state}</span>
                    </div>
                  </div>

                  {s.instance && (
                    <div className="kv-grid">
                      <div>
                        <div className="kv-label">Instance</div>
                        <div className="kv-val mono">
                          {s.instance.instance_id} (gen {s.instance.generation})
                        </div>
                      </div>
                      <div>
                        <div className="kv-label">Restarts / Failures</div>
                        <div className="kv-val">
                          {s.instance.restart_count} / {s.instance.consecutive_failures}
                        </div>
                      </div>
                      <div>
                        <div className="kv-label">Last Probe</div>
                        <div className="kv-val">
                          {s.instance.last_probe_status !== undefined
                            ? `HTTP ${s.instance.last_probe_status} (${s.instance.last_probe_ms ?? 0} ms)`
                            : '—'}
                        </div>
                      </div>
                      <div>
                        <div className="kv-label">Backoff</div>
                        <div className="kv-val small">
                          {s.instance.backoff_until ? formatAge(s.instance.backoff_until) : 'none'}
                        </div>
                      </div>
                    </div>
                  )}

                  {s.instance?.last_diagnostic && (
                    <UntrustedFrame label="Untrusted service probe diagnostic">
                      <div className="mono small">{s.instance.last_diagnostic}</div>
                    </UntrustedFrame>
                  )}

                  <div>
                    <div className="kv-label">
                      Loopback Endpoint: http://{s.endpoint.host}:{s.endpoint.port}
                      {s.endpoint.health_path}
                    </div>
                    <div className="inline-cmd">
                      <code>{tunnelCmd}</code>
                      <button type="button" className="btn btn-sm" onClick={() => copyHint(tunnelCmd)}>
                        Copy SSH Tunnel
                      </button>
                    </div>
                  </div>

                  <div className="row-actions">
                    <button
                      type="button"
                      className="btn btn-sm"
                      onClick={() => void openEvents(s.service_id)}
                    >
                      {eventsService === s.service_id ? 'Hide Events' : 'Health Events'}
                    </button>
                    {s.desired_state === 'RUNNING' ? (
                      <button
                        type="button"
                        className="btn btn-danger btn-sm"
                        disabled={busyId === s.service_id}
                        onClick={() => void control(s.service_id, 'stop')}
                      >
                        Stop
                      </button>
                    ) : (
                      <button
                        type="button"
                        className="btn btn-success btn-sm"
                        disabled={busyId === s.service_id}
                        onClick={() => void control(s.service_id, 'start')}
                      >
                        Start
                      </button>
                    )}
                  </div>

                  {eventsService === s.service_id && (
                    <div className="table-wrap">
                      <table>
                        <thead>
                          <tr>
                            <th>Time</th>
                            <th>Event</th>
                            <th>Transition</th>
                            <th>Restarts</th>
                            <th>Diagnostic</th>
                          </tr>
                        </thead>
                        <tbody>
                          {events.map((ev) => (
                            <tr key={ev.id}>
                              <td className="small muted">{formatAge(ev.occurred_at)}</td>
                              <td className="mono small">{ev.event_type}</td>
                              <td className="small">
                                {ev.prev_state || '—'} → {ev.new_state}
                              </td>
                              <td>{ev.restart_count}</td>
                              <td className="mono small">{ev.diagnostic || '—'}</td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  )}
                </article>
              );
            })}
          </div>
        )}
      </section>

      {showDeploy && (
        <DeployServiceModal
          onClose={() => setShowDeploy(false)}
          onDeployed={() => {
            setShowDeploy(false);
            onNotify('Service deployment requested');
            void load();
          }}
          onNotify={onNotify}
        />
      )}
    </>
  );
}

function DeployServiceModal({
  onClose,
  onDeployed,
  onNotify,
}: {
  onClose: () => void;
  onDeployed: () => void;
  onNotify: (msg: string, isError?: boolean) => void;
}) {
  const [alias, setAlias] = useState('demo-api');
  const [profileId, setProfileId] = useState('service-demo');
  const [deviceId, setDeviceId] = useState('');
  const [cpu, setCpu] = useState('1');
  const [mem, setMem] = useState('64');
  const [restart, setRestart] = useState('on-failure');
  const [busy, setBusy] = useState(false);

  const submit = async (e: React.FormEvent) => {
    e.preventDefault();
    setBusy(true);
    try {
      await api.deployService({
        alias: alias.trim(),
        profile_id: profileId.trim(),
        device_id: deviceId.trim() || undefined,
        cpu_cores: Number(cpu) || 1,
        memory_mib: Number(mem) || 64,
        restart_policy: restart,
      });
      onDeployed();
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Deploy failed', true);
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="modal-backdrop" onClick={onClose}>
      <div className="modal" role="dialog" aria-modal="true" aria-label="Deploy private service" onClick={(e) => e.stopPropagation()}>
        <div className="modal-header">
          <h2 className="card-title">Deploy Private Service</h2>
          <button type="button" className="btn btn-sm" onClick={onClose}>
            Close
          </button>
        </div>
        <form onSubmit={(e) => void submit(e)}>
          <div className="modal-body">
            <div className="field">
              <label htmlFor="svc-alias">Alias</label>
              <input id="svc-alias" value={alias} onChange={(e) => setAlias(e.target.value)} required />
            </div>
            <div className="field">
              <label htmlFor="svc-profile">Profile ID</label>
              <input id="svc-profile" value={profileId} onChange={(e) => setProfileId(e.target.value)} required />
            </div>
            <div className="field">
              <label htmlFor="svc-device">Target Device (optional)</label>
              <input id="svc-device" value={deviceId} onChange={(e) => setDeviceId(e.target.value)} placeholder="W1" />
            </div>
            <div className="two-col">
              <div className="field">
                <label htmlFor="svc-cpu">CPU Cores</label>
                <input id="svc-cpu" type="number" min={1} max={64} value={cpu} onChange={(e) => setCpu(e.target.value)} />
              </div>
              <div className="field">
                <label htmlFor="svc-mem">Memory (MiB)</label>
                <input id="svc-mem" type="number" min={32} value={mem} onChange={(e) => setMem(e.target.value)} />
              </div>
            </div>
            <div className="field">
              <label htmlFor="svc-restart">Restart Policy</label>
              <select id="svc-restart" value={restart} onChange={(e) => setRestart(e.target.value)}>
                <option value="never">never</option>
                <option value="on-failure">on-failure</option>
                <option value="always">always</option>
              </select>
            </div>
          </div>
          <div className="modal-footer">
            <button type="button" className="btn" onClick={onClose}>
              Cancel
            </button>
            <button type="submit" className="btn btn-primary" disabled={busy}>
              {busy ? 'Deploying…' : 'Deploy'}
            </button>
          </div>
        </form>
      </div>
    </div>
  );
}
