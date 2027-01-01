import { useCallback, useEffect, useState } from 'react';
import { api } from '../api';
import { ProgressBar } from '../components/Badges';
import type { MonitoringSummary } from '../types';
import { calculateEnergyEstimate, formatDurationMs } from '../utils';

const PREFS_KEY = 'fabric_dashboard_energy_prefs_v1';

interface EnergyPrefs {
  avgWatts: number;
  tariffPerKwh: number;
}

function loadPrefs(): EnergyPrefs {
  try {
    const raw = window.localStorage.getItem(PREFS_KEY);
    if (!raw) return { avgWatts: 120, tariffPerKwh: 0.15 };
    const parsed = JSON.parse(raw) as Partial<EnergyPrefs>;
    return {
      avgWatts: Number.isFinite(parsed.avgWatts) && (parsed.avgWatts ?? 0) >= 0 ? Number(parsed.avgWatts) : 120,
      tariffPerKwh:
        Number.isFinite(parsed.tariffPerKwh) && (parsed.tariffPerKwh ?? 0) >= 0
          ? Number(parsed.tariffPerKwh)
          : 0.15,
    };
  } catch {
    return { avgWatts: 120, tariffPerKwh: 0.15 };
  }
}

export function MonitoringScreen({ refreshTick }: { refreshTick: number }) {
  const [windowVal, setWindowVal] = useState<'1h' | '24h' | '7d'>('24h');
  const [subject, setSubject] = useState('all');
  const [summary, setSummary] = useState<MonitoringSummary | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [prefs, setPrefs] = useState<EnergyPrefs>(() => loadPrefs());

  const load = useCallback(async () => {
    try {
      const s = await api.monitoringSummary(windowVal, subject.trim() || 'all');
      setSummary(s);
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Monitoring summary unavailable.');
    }
  }, [windowVal, subject]);

  useEffect(() => {
    void load();
  }, [load, refreshTick]);

  const updatePrefs = (next: EnergyPrefs) => {
    setPrefs(next);
    try {
      // Non-sensitive local UI preference only — never tokens or credentials.
      window.localStorage.setItem(PREFS_KEY, JSON.stringify(next));
    } catch {
      // Ignore storage quota errors in private browsing.
    }
  };

  const totalRunMs = summary?.compute_ms?.total_runtime_ms ?? 0;
  const cpuRunMs = summary?.compute_ms?.cpu_runtime_ms ?? 0;
  const gpuRunMs = summary?.compute_ms?.gpu_runtime_ms ?? 0;
  const windowMs = summary?.compute_ms?.window_ms ?? 0;
  const energy = calculateEnergyEstimate(prefs.avgWatts, totalRunMs, prefs.tariffPerKwh);

  return (
    <>
      <section className="card">
        <div className="card-header">
          <h2 className="card-title">Monitoring & Analytics</h2>
          <div className="filter-bar">
            <div className="field">
              <label htmlFor="mon-window">Window</label>
              <select
                id="mon-window"
                value={windowVal}
                onChange={(e) => setWindowVal(e.target.value as '1h' | '24h' | '7d')}
              >
                <option value="1h">1h</option>
                <option value="24h">24h</option>
                <option value="7d">7d</option>
              </select>
            </div>
            <div className="field">
              <label htmlFor="mon-subject">Subject</label>
              <input
                id="mon-subject"
                value={subject}
                onChange={(e) => setSubject(e.target.value)}
                placeholder="all or subject"
              />
            </div>
          </div>
        </div>
        {error && <div className="notice notice-bad">{error}</div>}
        {summary && (
          <div className="stat-grid">
            <div className="stat-card">
              <div className="stat-label">Jobs in Window</div>
              <div className="stat-value">{summary.jobs.total}</div>
              <div className="stat-meta">
                {summary.jobs.succeeded} ok · {summary.jobs.failed} fail · {summary.jobs.lost} lost ·{' '}
                {summary.jobs.cancelled} cancel
              </div>
            </div>
            <div className="stat-card">
              <div className="stat-label">Interruptions</div>
              <div className="stat-value">
                {summary.interruptions.owner_activity + summary.interruptions.manual_pause}
              </div>
              <div className="stat-meta">
                {summary.interruptions.owner_activity} owner activity · {summary.interruptions.manual_pause} manual
              </div>
            </div>
            <div className="stat-card">
              <div className="stat-label">Records Preserved</div>
              <div className="stat-value">
                {summary.interruptions.checkpoint_records_preserved.toLocaleString()}
              </div>
              <div className="stat-meta">
                {summary.interruptions.checkpoints_committed} checkpoints committed
              </div>
            </div>
            <div className="stat-card">
              <div className="stat-label">Productive Compute</div>
              <div className="stat-value">{formatDurationMs(totalRunMs)}</div>
              <div className="stat-meta">
                {summary.compute_ms
                  ? gpuRunMs > 0
                    ? `CPU ${formatDurationMs(cpuRunMs)} · GPU ${formatDurationMs(gpuRunMs)}`
                    : `CPU ${formatDurationMs(cpuRunMs)}`
                  : 'Upgrade Controller to :step14 for compute_ms'}
              </div>
            </div>
          </div>
        )}
      </section>

      {summary && (
        <div className="two-col">
          <section className="card">
            <div className="card-header">
              <h3 className="card-title">Phase Latencies (p50 / p95)</h3>
            </div>
            <table>
              <thead>
                <tr>
                  <th>Phase</th>
                  <th>p50</th>
                  <th>p95</th>
                </tr>
              </thead>
              <tbody>
                <tr>
                  <td>Queue</td>
                  <td className="mono">{formatDurationMs(summary.latencies_ms.queue_p50)}</td>
                  <td className="mono">{formatDurationMs(summary.latencies_ms.queue_p95)}</td>
                </tr>
                <tr>
                  <td>Staging</td>
                  <td className="mono">{formatDurationMs(summary.latencies_ms.staging_p50)}</td>
                  <td className="mono">{formatDurationMs(summary.latencies_ms.staging_p95)}</td>
                </tr>
                <tr>
                  <td>Runtime</td>
                  <td className="mono">{formatDurationMs(summary.latencies_ms.runtime_p50)}</td>
                  <td className="mono">{formatDurationMs(summary.latencies_ms.runtime_p95)}</td>
                </tr>
                <tr>
                  <td>Checkpoint</td>
                  <td className="mono">{formatDurationMs(summary.latencies_ms.checkpoint_p50)}</td>
                  <td className="mono">{formatDurationMs(summary.latencies_ms.checkpoint_p95)}</td>
                </tr>
              </tbody>
            </table>
            {windowMs > 0 && (
              <div>
                <div className="small muted">
                  Productive compute vs {summary.window} window ({formatDurationMs(totalRunMs)} /{' '}
                  {formatDurationMs(windowMs)})
                </div>
                <ProgressBar
                  value={totalRunMs}
                  max={windowMs}
                  label="Productive compute ratio"
                  tone="ok"
                />
              </div>
            )}
          </section>

          <section className="card">
            <div className="card-header">
              <h3 className="card-title">Agent Token & Cost Usage</h3>
              <span className="badge badge-warn">Caller-reported</span>
            </div>
            <div className="kv-grid">
              <div>
                <div className="kv-label">Records</div>
                <div className="kv-val">{summary.usage.records_count}</div>
              </div>
              <div>
                <div className="kv-label">Input Tokens</div>
                <div className="kv-val">{summary.usage.input_tokens.toLocaleString()}</div>
              </div>
              <div>
                <div className="kv-label">Output Tokens</div>
                <div className="kv-val">{summary.usage.output_tokens.toLocaleString()}</div>
              </div>
              <div>
                <div className="kv-label">Estimated Cost (USD)</div>
                <div className="kv-val">${summary.usage.estimated_cost_usd.toFixed(4)}</div>
              </div>
            </div>
            <p className="small muted">
              Token counts and USD figures are self-reported by delegated agents and are not billed by Compute Fabric.
            </p>
          </section>
        </div>
      )}

      <section className="card">
        <div className="card-header">
          <h3 className="card-title">Energy Estimate</h3>
          <span className="badge badge-warn">Estimate only — not metered power</span>
        </div>
        <p className="small muted">
          Formula: <code>kWh = average_watts × measured_run_hours / 1000</code>, multiplied by your entered
          electricity tariff. Inputs are stored locally in this browser as non-sensitive UI preferences only.
        </p>
        <div className="filter-bar">
          <div className="field">
            <label htmlFor="energy-watts">Assumed average watts (W)</label>
            <input
              id="energy-watts"
              type="number"
              min={0}
              step={1}
              value={prefs.avgWatts}
              onChange={(e) => updatePrefs({ ...prefs, avgWatts: Number(e.target.value) })}
            />
          </div>
          <div className="field">
            <label htmlFor="energy-tariff">Tariff ($ / kWh)</label>
            <input
              id="energy-tariff"
              type="number"
              min={0}
              step={0.01}
              value={prefs.tariffPerKwh}
              onChange={(e) => updatePrefs({ ...prefs, tariffPerKwh: Number(e.target.value) })}
            />
          </div>
        </div>
        <div className="energy-result">
          <div>
            <div className="kv-label">Measured Run Hours</div>
            <div className="kv-val mono">{energy.runHours.toFixed(4)} h</div>
          </div>
          <div>
            <div className="kv-label">Estimated Energy</div>
            <div className="kv-val mono">{energy.estimatedKwh.toFixed(5)} kWh</div>
          </div>
          <div>
            <div className="kv-label">Estimated Electricity Cost</div>
            <div className="kv-val mono">${energy.estimatedCost.toFixed(5)}</div>
          </div>
        </div>
      </section>
    </>
  );
}
