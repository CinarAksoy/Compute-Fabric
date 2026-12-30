import { StateBadge } from '../components/Badges';
import { LocalWorkerPanel } from '../components/LocalWorkerPanel';
import type { DeviceInfo } from '../types';
import { formatAge } from '../utils';

interface Props {
  devices: DeviceInfo[];
  loading: boolean;
  error: string | null;
  localWorkerEnabled?: boolean;
  refreshTick?: number;
  onNotify?: (msg: string, isError?: boolean) => void;
}

export function DevicesScreen({
  devices,
  loading,
  error,
  localWorkerEnabled = false,
  refreshTick = 0,
  onNotify = () => {},
}: Props) {
  const localPanel = localWorkerEnabled ? (
    <LocalWorkerPanel refreshTick={refreshTick} onNotify={onNotify} />
  ) : null;
  if (error && devices.length === 0) {
    return (
      <>
        {localPanel}
        <div className="notice notice-bad">{error}</div>
      </>
    );
  }
  if (loading && devices.length === 0) {
    return (
      <>
        {localPanel}
        <div className="card muted">Loading devices…</div>
      </>
    );
  }
  if (devices.length === 0) {
    return (
      <>
        {localPanel}
        <div className="card muted">No registered Workers found for this owner.</div>
      </>
    );
  }

  return (
    <>
      {localPanel}
      <div className="device-grid">
      {devices.map((d) => {
        const caps = d.capabilities;
        const resCPU = d.reserved_service_cpu_cores ?? 0;
        const resMem = d.reserved_service_memory_mib ?? 0;
        const availCPU = d.available_cpu_cores ?? caps?.logical_cpu_cores ?? 0;
        const availMem = d.available_memory_mib ?? caps?.memory_mib ?? 0;
        const servicePolicy = caps?.service?.policy ?? 'DISABLED';
        const gpuList = caps?.gpu?.devices ?? [];
        const profiles = caps?.container?.profiles ?? [];

        return (
          <article className="card" key={d.device_id}>
            <div className="card-header">
              <div>
                <h2 className="card-title">
                  <span className="mono">{d.device_id}</span> · {d.display_name}
                </h2>
                <div className="small muted">
                  Heartbeat: {formatAge(d.last_heartbeat_at)} ({d.fresh ? 'fresh' : 'stale'})
                </div>
              </div>
              <div className="row-actions">
                <StateBadge state={d.registration_status} />
                <StateBadge state={d.availability} />
                {d.slot_reserved && <StateBadge state="BUSY" />}
              </div>
            </div>

            <div className="kv-grid">
              <div>
                <div className="kv-label">OS / Arch</div>
                <div className="kv-val">{caps ? `${caps.os} / ${caps.architecture}` : 'No heartbeat'}</div>
              </div>
              <div>
                <div className="kv-label">CPU Headroom</div>
                <div className="kv-val">
                  {caps ? `${availCPU} / ${caps.logical_cpu_cores} cores` : '—'}
                  {resCPU > 0 && <div className="small muted">{resCPU} reserved by services</div>}
                </div>
              </div>
              <div>
                <div className="kv-label">RAM Headroom</div>
                <div className="kv-val">
                  {caps ? `${availMem} / ${caps.memory_mib} MiB` : '—'}
                  {resMem > 0 && <div className="small muted">{resMem} MiB reserved</div>}
                </div>
              </div>
              <div>
                <div className="kv-label">Service Policy</div>
                <div className="kv-val">
                  <StateBadge state={servicePolicy} />
                  {caps?.service && (
                    <div className="small muted">
                      ports {caps.service.port_range_start}–{caps.service.port_range_end}
                    </div>
                  )}
                </div>
              </div>
            </div>

            <hr />

            <div className="kv-label">GPU</div>
            {gpuList.length === 0 ? (
              <p className="small muted">No GPU advertised.</p>
            ) : (
              gpuList.map((g) => (
                <div className="notice notice-info small" key={g.id}>
                  <div className="mono">{g.id}</div>
                  <div>
                    {g.runtime} · driver {g.cuda_driver_version} · VRAM {g.available_vram_mib} avail /{' '}
                    {g.free_vram_mib} free / {g.total_vram_mib} MiB total (age {g.sample_age_ms} ms)
                  </div>
                </div>
              ))
            )}

            <div className="kv-label">Container Profiles</div>
            {profiles.length === 0 ? (
              <p className="small muted">No container profiles advertised.</p>
            ) : (
              <div className="chip-list">
                {profiles.map((p) => (
                  <span className="chip" key={`${p.profile_id}-${p.target_os}-${p.target_arch}`}>
                    {p.profile_id} v{p.version} ({p.target_os}/{p.target_arch}, max {p.max_cpu_cores}c/
                    {p.max_memory_mib}MiB)
                  </span>
                ))}
              </div>
            )}

            {caps?.supported_commands && caps.supported_commands.length > 0 && (
              <>
                <div className="kv-label">Commands</div>
                <div className="chip-list">
                  {caps.supported_commands.map((c) => (
                    <span className="chip" key={`${c.workspace_id}:${c.command_id}`}>
                      {c.command_id}
                    </span>
                  ))}
                </div>
              </>
            )}
          </article>
        );
      })}
      </div>
    </>
  );
}
