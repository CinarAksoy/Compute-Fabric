import { useCallback, useEffect, useState } from 'react';
import { api } from '../api';
import type { LocalPolicy, LocalWorkerStatusResponse, QuietHourWindow } from '../types';
import { StateBadge } from './Badges';

interface Props {
  refreshTick: number;
  onNotify: (msg: string, isError?: boolean) => void;
}

// 'inherit' leaves idle_only out of policy.json so the Worker keeps its
// startup FABRIC_IDLE_ONLY setting; only an explicit choice writes it.
type IdleMode = 'inherit' | 'on' | 'off';

export function LocalWorkerPanel({ refreshTick, onNotify }: Props) {
  const [data, setData] = useState<LocalWorkerStatusResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);
  const [confirmStop, setConfirmStop] = useState(false);

  // Editable policy draft state (seeded from loaded policy.json once per load/save).
  // Empty threshold/cooldown fields inherit the Worker's startup values.
  const [draftInit, setDraftInit] = useState(false);
  const [idleMode, setIdleMode] = useState<IdleMode>('inherit');
  const [thresholdSec, setThresholdSec] = useState('');
  const [cooldownSec, setCooldownSec] = useState('');
  const [quietHours, setQuietHours] = useState<QuietHourWindow[]>([]);
  const [newStart, setNewStart] = useState('22:00');
  const [newEnd, setNewEnd] = useState('07:00');
  const [blockedExes, setBlockedExes] = useState<string[]>([]);
  const [newExe, setNewExe] = useState('');

  // A missing policy.json seeds an all-inherit draft. An invalid one is never
  // seeded, so saving cannot overwrite it with guessed values.
  const seedDraft = useCallback((p?: LocalPolicy) => {
    setIdleMode(p?.idle_only === undefined ? 'inherit' : p.idle_only ? 'on' : 'off');
    setThresholdSec(p?.idle_threshold_seconds === undefined ? '' : String(p.idle_threshold_seconds));
    setCooldownSec(p?.cooldown_seconds === undefined ? '' : String(p.cooldown_seconds));
    setQuietHours(p?.quiet_hours ?? []);
    setBlockedExes(p?.blocked_executables ?? []);
    setDraftInit(true);
  }, []);

  const load = useCallback(async () => {
    try {
      const res = await api.localWorkerStatus();
      setData(res);
      setError(null);
      if (!draftInit && !res.policy_error) {
        seedDraft(res.policy);
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Unable to read local Worker status.');
    }
  }, [draftInit, seedDraft]);

  useEffect(() => {
    void load();
  }, [load, refreshTick]);

  const handleTogglePause = async () => {
    if (!data) return;
    setSaving(true);
    try {
      const res = await api.setLocalWorkerPaused(!data.paused, true);
      setData(res);
      onNotify(res.paused ? 'Local admission paused.' : 'Local admission resumed.');
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Failed to toggle local pause.', true);
    } finally {
      setSaving(false);
    }
  };

  const handleStop = async () => {
    setSaving(true);
    try {
      const res = await api.stopLocalWorker();
      setData(res);
      setConfirmStop(false);
      const removed = res.removed_service_containers ?? 0;
      onNotify(
        res.status.stop_confirmed
          ? `Emergency stop completed (${removed} service container(s) removed).`
          : `Emergency stop requested; waiting for worker exit (${removed} service container(s) removed).`
      );
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Failed to trigger emergency stop.', true);
    } finally {
      setSaving(false);
    }
  };

  const handleAddQuiet = () => {
    const s = newStart.trim();
    const e = newEnd.trim();
    if (!/^(?:[01]\d|2[0-3]):[0-5]\d$/.test(s) || !/^(?:[01]\d|2[0-3]):[0-5]\d$/.test(e) || s === e) {
      onNotify('Enter distinct HH:MM 24-hour times for quiet hours.', true);
      return;
    }
    setQuietHours((prev) => [...prev, { start: s, end: e }]);
  };

  const handleAddExe = () => {
    const norm = newExe.trim().toLowerCase();
    if (!/^[a-z0-9][a-z0-9._-]{0,63}\.exe$/.test(norm)) {
      onNotify('Enter a lowercase .exe basename only (no paths or wildcards).', true);
      return;
    }
    if (blockedExes.includes(norm)) {
      setNewExe('');
      return;
    }
    setBlockedExes((prev) => [...prev, norm]);
    setNewExe('');
  };

  const handleSavePolicy = async () => {
    const payload: LocalPolicy = {
      version: 1,
      quiet_hours: quietHours,
      blocked_executables: blockedExes,
    };
    if (idleMode !== 'inherit') {
      payload.idle_only = idleMode === 'on';
    }
    if (thresholdSec.trim() !== '') {
      const th = Number.parseInt(thresholdSec, 10);
      if (!Number.isFinite(th) || th < 1 || th > 86400) {
        onNotify('Idle threshold must be between 1 and 86400 seconds (or empty to inherit).', true);
        return;
      }
      payload.idle_threshold_seconds = th;
    }
    if (cooldownSec.trim() !== '') {
      const cd = Number.parseInt(cooldownSec, 10);
      if (!Number.isFinite(cd) || cd < 0 || cd > 3600) {
        onNotify('Cooldown must be between 0 and 3600 seconds (or empty to inherit).', true);
        return;
      }
      payload.cooldown_seconds = cd;
    }
    setSaving(true);
    try {
      const res = await api.updateLocalWorkerPolicy(payload);
      setData(res);
      seedDraft(res.policy);
      onNotify('Local policy.json saved.');
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Failed to save local policy.', true);
    } finally {
      setSaving(false);
    }
  };

  return (
    <section className="card" aria-label="Local Worker Controls">
      <div className="card-header">
        <div>
          <h2 className="card-title">This Machine (Offline Local Worker Controls)</h2>
          <div className="small muted">
            Direct owner-ACL state control via FABRIC_WORKER_STATE · works offline from the Controller
          </div>
        </div>
        {data && (
          <div className="row-actions">
            <StateBadge state={data.status.admission_state} />
            <StateBadge state={data.status.connectivity} />
          </div>
        )}
      </div>

      {error && <div className="notice notice-bad">{error}</div>}
      {data?.policy_error && (
        <div className="notice notice-bad">
          policy.json is invalid (fail-closed to BLOCKED): {data.policy_error}
        </div>
      )}

      {data && (
        <>
          <div className="row-actions">
            <button type="button" className="btn" disabled={saving} onClick={handleTogglePause}>
              {data.paused ? 'Resume Work (Local)' : 'Pause Work (Local)'}
            </button>
            {!confirmStop ? (
              <button
                type="button"
                className="btn btn-danger"
                disabled={saving}
                onClick={() => setConfirmStop(true)}
              >
                Emergency Stop
              </button>
            ) : (
              <>
                <button
                  type="button"
                  className="btn btn-danger"
                  disabled={saving}
                  onClick={handleStop}
                >
                  Confirm Emergency Stop
                </button>
                <button
                  type="button"
                  className="btn"
                  disabled={saving}
                  onClick={() => setConfirmStop(false)}
                >
                  Cancel
                </button>
              </>
            )}
            <span className="small muted mono">
              PID {data.status.worker_pid || '—'} · live={String(data.status.live)}
            </span>
          </div>

          <hr />

          <div className="small muted">
            Effective now ({data.status.effective_policy.source || 'unknown'}): idle-only{' '}
            {data.status.effective_policy.idle_only ? 'on' : 'off'}, threshold{' '}
            {data.status.effective_policy.idle_threshold_seconds}s, cooldown{' '}
            {data.status.effective_policy.cooldown_seconds}s. Inherited fields keep the Worker&apos;s
            startup settings.
          </div>
          <div className="filter-bar">
            <div className="field">
              <label htmlFor="local-idle-mode">Idle-Only Mode</label>
              <select
                id="local-idle-mode"
                value={idleMode}
                onChange={(e) => setIdleMode(e.target.value as IdleMode)}
              >
                <option value="inherit">Inherit Worker startup setting</option>
                <option value="on">On</option>
                <option value="off">Off</option>
              </select>
            </div>
            <div className="field">
              <label htmlFor="local-idle-threshold">Idle Threshold (s)</label>
              <input
                id="local-idle-threshold"
                type="number"
                min={1}
                max={86400}
                placeholder="inherit"
                value={thresholdSec}
                onChange={(e) => setThresholdSec(e.target.value)}
              />
            </div>
            <div className="field">
              <label htmlFor="local-cooldown">Cooldown (s)</label>
              <input
                id="local-cooldown"
                type="number"
                min={0}
                max={3600}
                placeholder="inherit"
                value={cooldownSec}
                onChange={(e) => setCooldownSec(e.target.value)}
              />
            </div>
          </div>

          <div className="kv-label">Quiet Hours (Local Time)</div>
          <div className="chip-list">
            {quietHours.map((w, idx) => (
              <span className="chip" key={`${w.start}-${w.end}-${idx}`}>
                {w.start}–{w.end}{' '}
                <button
                  type="button"
                  className="btn btn-sm"
                  aria-label={`Remove quiet window ${w.start}-${w.end}`}
                  onClick={() => setQuietHours((prev) => prev.filter((_, i) => i !== idx))}
                >
                  ×
                </button>
              </span>
            ))}
          </div>
          <div className="filter-bar">
            <div className="field">
              <label htmlFor="quiet-start">Start (HH:MM)</label>
              <input
                id="quiet-start"
                aria-label="Quiet hours start"
                placeholder="22:00"
                value={newStart}
                onChange={(e) => setNewStart(e.target.value)}
              />
            </div>
            <div className="field">
              <label htmlFor="quiet-end">End (HH:MM)</label>
              <input
                id="quiet-end"
                aria-label="Quiet hours end"
                placeholder="07:00"
                value={newEnd}
                onChange={(e) => setNewEnd(e.target.value)}
              />
            </div>
            <button type="button" className="btn btn-sm" onClick={handleAddQuiet}>
              Add Window
            </button>
          </div>

          <div className="kv-label">App Guard (Blocked .exe Basenames — Never Sent to Controller)</div>
          <div className="chip-list">
            {blockedExes.map((exe) => (
              <span className="chip mono" key={exe}>
                {exe}{' '}
                <button
                  type="button"
                  className="btn btn-sm"
                  aria-label={`Remove ${exe}`}
                  onClick={() => setBlockedExes((prev) => prev.filter((item) => item !== exe))}
                >
                  ×
                </button>
              </span>
            ))}
          </div>
          <div className="filter-bar">
            <div className="field">
              <label htmlFor="blocked-exe-input">Executable Basename</label>
              <input
                id="blocked-exe-input"
                className="mono"
                aria-label="Blocked executable basename"
                placeholder="obs64.exe"
                value={newExe}
                onChange={(e) => setNewExe(e.target.value)}
              />
            </div>
            <button type="button" className="btn btn-sm" onClick={handleAddExe}>
              Add .exe
            </button>
            <button
              type="button"
              className="btn btn-primary"
              disabled={saving || !draftInit}
              onClick={handleSavePolicy}
            >
              Save Local Policy
            </button>
          </div>

          <p className="small muted">
            Privacy boundary: activity checks read only elapsed input time and configured foreground
            executable basenames. Zero keystrokes, window titles, clipboard data, or screenshots are
            collected, and executable names never leave this machine.
          </p>
        </>
      )}
    </section>
  );
}
