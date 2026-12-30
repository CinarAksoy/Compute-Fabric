export function formatBytes(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes < 0) return '0 B';
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KiB`;
  if (bytes < 1024 * 1024 * 1024) return `${(bytes / (1024 * 1024)).toFixed(1)} MiB`;
  return `${(bytes / (1024 * 1024 * 1024)).toFixed(2)} GiB`;
}

export function formatDurationMs(ms: number): string {
  if (!Number.isFinite(ms) || ms <= 0) return '0 ms';
  if (ms < 1000) return `${Math.round(ms)} ms`;
  if (ms < 60_000) return `${(ms / 1000).toFixed(2)} s`;
  if (ms < 3_600_000) {
    const mins = Math.floor(ms / 60_000);
    const secs = Math.round((ms % 60_000) / 1000);
    return `${mins}m ${secs}s`;
  }
  const hrs = ms / 3_600_000;
  return `${hrs.toFixed(2)} h`;
}

export function formatAge(iso: string | null | undefined, nowMs = Date.now()): string {
  if (!iso) return 'never';
  const ts = Date.parse(iso);
  if (Number.isNaN(ts)) return 'unknown';
  const diffSec = Math.max(0, Math.round((nowMs - ts) / 1000));
  if (diffSec < 60) return `${diffSec}s ago`;
  if (diffSec < 3600) return `${Math.floor(diffSec / 60)}m ago`;
  if (diffSec < 86400) return `${Math.floor(diffSec / 3600)}h ago`;
  return `${Math.floor(diffSec / 86400)}d ago`;
}

export function formatCountdown(iso: string, nowMs = Date.now()): string {
  const ts = Date.parse(iso);
  if (Number.isNaN(ts)) return '—';
  const diffSec = Math.floor((ts - nowMs) / 1000);
  if (diffSec <= 0) return 'expired';
  if (diffSec < 60) return `${diffSec}s`;
  if (diffSec < 3600) return `${Math.floor(diffSec / 60)}m ${diffSec % 60}s`;
  return `${Math.floor(diffSec / 3600)}h ${Math.floor((diffSec % 3600) / 60)}m`;
}

export function truncateDigest(digest: string | undefined, head = 12, tail = 8): string {
  if (!digest) return '—';
  if (digest.length <= head + tail + 3) return digest;
  return `${digest.slice(0, head)}…${digest.slice(-tail)}`;
}

export function decodeBase64UTF8(b64: string | undefined): string {
  if (!b64) return '';
  try {
    const bin = atob(b64);
    const bytes = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i += 1) {
      bytes[i] = bin.charCodeAt(i);
    }
    return new TextDecoder('utf-8', { fatal: false }).decode(bytes);
  } catch {
    return '[invalid base64 payload]';
  }
}

export interface EnergyEstimate {
  runHours: number;
  estimatedKwh: number;
  estimatedCost: number;
}

/**
 * Computes an explicitly labeled non-metered energy estimate:
 *   kWh = average_watts * measured_run_hours / 1000
 *   cost = kWh * tariff_per_kwh
 */
export function calculateEnergyEstimate(
  avgWatts: number,
  measuredRunMs: number,
  tariffPerKwh: number
): EnergyEstimate {
  const safeWatts = Number.isFinite(avgWatts) && avgWatts > 0 ? avgWatts : 0;
  const safeMs = Number.isFinite(measuredRunMs) && measuredRunMs > 0 ? measuredRunMs : 0;
  const safeTariff = Number.isFinite(tariffPerKwh) && tariffPerKwh > 0 ? tariffPerKwh : 0;
  const runHours = safeMs / 3_600_000;
  const estimatedKwh = (safeWatts * runHours) / 1000;
  const estimatedCost = estimatedKwh * safeTariff;
  return { runHours, estimatedKwh, estimatedCost };
}

export function buildSshTunnelHint(port: number, target = 'ubuntu@<worker-host>'): string {
  const safePort = Number.isInteger(port) && port >= 1024 && port <= 65535 ? port : 19100;
  return `ssh -N -L 127.0.0.1:${safePort}:127.0.0.1:${safePort} ${target}`;
}
