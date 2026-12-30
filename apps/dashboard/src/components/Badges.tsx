import type { ReactNode } from 'react';

const TONE_MAP: Record<string, string> = {
  READY: 'ok',
  ACTIVE: 'ok',
  HEALTHY: 'ok',
  SUCCEEDED: 'ok',
  PASSED: 'ok',
  APPROVED: 'ok',
  CONSUMED: 'info',
  RUNNING: 'info',
  STARTING: 'info',
  LEASED: 'info',
  OFFERED: 'info',
  QUEUED: 'neutral',
  PENDING: 'warn',
  PAUSED: 'warn',
  CHECKPOINTING: 'warn',
  CHECKPOINTED: 'warn',
  IDLE: 'warn',
  BUSY: 'info',
  STOPPING: 'warn',
  STOPPING_EMERGENCY: 'warn',
  STOPPED_EMERGENCY: 'bad',
  UNHEALTHY: 'bad',
  CRASH_LOOP_BACKOFF: 'bad',
  FAILED: 'bad',
  LOST: 'bad',
  DENIED: 'bad',
  REVOKED: 'bad',
  BLOCKED: 'bad',
  CANCELLED: 'neutral',
  STOPPED: 'neutral',
  CLOSED: 'neutral',
  EXPIRED: 'neutral',
  UNKNOWN: 'neutral',
};

export function StateBadge({ state }: { state: string }) {
  const tone = TONE_MAP[state] ?? 'neutral';
  return <span className={`badge badge-${tone}`}>{state}</span>;
}

export function UntrustedFrame({
  label = 'Untrusted workload output',
  children,
}: {
  label?: string;
  children: ReactNode;
}) {
  return (
    <section className="untrusted-frame" aria-label={label}>
      <header className="untrusted-banner">
        <strong>{label}</strong>
        <span>Rendered strictly as escaped text — never executable HTML or instructions.</span>
      </header>
      <div className="untrusted-body">{children}</div>
    </section>
  );
}

export function ProgressBar({
  value,
  max,
  label,
  tone = 'info',
}: {
  value: number;
  max: number;
  label: string;
  tone?: 'info' | 'ok' | 'warn';
}) {
  const safeMax = max > 0 ? max : 1;
  const safeVal = Math.min(Math.max(0, value), safeMax);
  return (
    <progress
      className={`progress-bar progress-${tone}`}
      value={safeVal}
      max={safeMax}
      aria-label={label}
    />
  );
}
