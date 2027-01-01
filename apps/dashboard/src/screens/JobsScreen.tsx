import { useCallback, useEffect, useState } from 'react';
import { ApiError, api } from '../api';
import { ProgressBar, StateBadge, UntrustedFrame } from '../components/Badges';
import { parseGoTestReport, type ParsedReport } from '../reports';
import type {
  ArtifactInfo,
  ArtifactPreview,
  JobDetail,
  JobSummary,
  JobTimeline,
} from '../types';
import { decodeBase64UTF8, formatAge, formatBytes, formatDurationMs, truncateDigest } from '../utils';

interface Props {
  jobsListSupported: boolean;
  onNotify: (msg: string, isError?: boolean) => void;
  refreshTick: number;
}

const JOB_STATES = [
  '',
  'QUEUED',
  'LEASED',
  'RUNNING',
  'CHECKPOINTING',
  'PAUSED',
  'SUCCEEDED',
  'FAILED',
  'LOST',
  'CANCELLED',
];

const COMMANDS = ['', 'exec', 'batch', 'sum', 'inventory', 'go-test'];

export function JobsScreen({ jobsListSupported, onNotify, refreshTick }: Props) {
  const [stateFilter, setStateFilter] = useState('');
  const [cmdFilter, setCmdFilter] = useState('');
  const [subjectFilter, setSubjectFilter] = useState('all');
  const [limit, setLimit] = useState(25);
  const [cursorStack, setCursorStack] = useState<string[]>(['']);
  const [jobs, setJobs] = useState<JobSummary[]>([]);
  const [nextCursor, setNextCursor] = useState('');
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [unsupported, setUnsupported] = useState(!jobsListSupported);

  const [lookupId, setLookupId] = useState('');
  const [selectedJobId, setSelectedJobId] = useState<string | null>(null);
  const [showSubmitModal, setShowSubmitModal] = useState(false);

  const currentCursor = cursorStack[cursorStack.length - 1];

  const loadJobs = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const res = await api.listJobs({
        state: stateFilter || undefined,
        command_id: cmdFilter || undefined,
        subject: subjectFilter.trim() || 'all',
        limit,
        cursor: currentCursor || undefined,
      });
      setJobs(res.jobs);
      setNextCursor(res.next_cursor ?? '');
      setUnsupported(false);
    } catch (err) {
      if (err instanceof ApiError && err.code === 'JOBS_LIST_UNSUPPORTED') {
        setUnsupported(true);
        setJobs([]);
      } else {
        setError(err instanceof Error ? err.message : 'Failed to load jobs.');
      }
    } finally {
      setLoading(false);
    }
  }, [stateFilter, cmdFilter, subjectFilter, limit, currentCursor]);

  useEffect(() => {
    void loadJobs();
  }, [loadJobs, refreshTick]);

  const resetPaging = () => setCursorStack(['']);

  const handleLookup = (e: React.FormEvent) => {
    e.preventDefault();
    const id = lookupId.trim();
    if (/^J[1-9][0-9]{0,17}$/.test(id)) {
      setSelectedJobId(id);
    } else {
      onNotify('Enter a valid job ID such as J1.', true);
    }
  };

  return (
    <>
      <section className="card">
        <div className="card-header">
          <h2 className="card-title">Jobs</h2>
          <div className="row-actions">
            <form onSubmit={handleLookup} className="row-actions">
              <input
                type="text"
                aria-label="Inspect job by ID"
                placeholder="Open job ID (e.g. J1)"
                value={lookupId}
                onChange={(e) => setLookupId(e.target.value)}
              />
              <button type="submit" className="btn">
                Inspect
              </button>
            </form>
            <button type="button" className="btn btn-primary" onClick={() => setShowSubmitModal(true)}>
              Submit Job
            </button>
          </div>
        </div>

        {unsupported && (
          <div className="notice notice-warn">
            Connected Controller returned <code>JOBS_LIST_UNSUPPORTED</code> (Step 13 / OpenAPI v1.7.0).
            Use <strong>Inspect</strong> with a job ID above, or upgrade the Controller to <code>:step14</code>.
          </div>
        )}

        <div className="filter-bar">
          <div className="field">
            <label htmlFor="jobs-state">State</label>
            <select
              id="jobs-state"
              value={stateFilter}
              onChange={(e) => {
                setStateFilter(e.target.value);
                resetPaging();
              }}
            >
              {JOB_STATES.map((st) => (
                <option key={st || 'all'} value={st}>
                  {st || 'All states'}
                </option>
              ))}
            </select>
          </div>
          <div className="field">
            <label htmlFor="jobs-cmd">Command</label>
            <select
              id="jobs-cmd"
              value={cmdFilter}
              onChange={(e) => {
                setCmdFilter(e.target.value);
                resetPaging();
              }}
            >
              {COMMANDS.map((c) => (
                <option key={c || 'all'} value={c}>
                  {c || 'All commands'}
                </option>
              ))}
            </select>
          </div>
          <div className="field">
            <label htmlFor="jobs-subject">Subject</label>
            <input
              id="jobs-subject"
              type="text"
              value={subjectFilter}
              onChange={(e) => {
                setSubjectFilter(e.target.value);
                resetPaging();
              }}
              placeholder="all or subject"
            />
          </div>
          <div className="field">
            <label htmlFor="jobs-limit">Page size</label>
            <select
              id="jobs-limit"
              value={limit}
              onChange={(e) => {
                setLimit(Number(e.target.value));
                resetPaging();
              }}
            >
              <option value={10}>10</option>
              <option value={25}>25</option>
              <option value={50}>50</option>
              <option value={100}>100</option>
            </select>
          </div>
        </div>
      </section>

      {error && <div className="notice notice-bad">{error}</div>}

      <section className="card">
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Job</th>
                <th>State</th>
                <th>Command</th>
                <th>Subject</th>
                <th>Checkpoint / Attempt</th>
                <th>Correlation</th>
                <th>Updated</th>
              </tr>
            </thead>
            <tbody>
              {loading && jobs.length === 0 ? (
                <tr>
                  <td colSpan={7} className="muted">
                    Loading jobs…
                  </td>
                </tr>
              ) : jobs.length === 0 ? (
                <tr>
                  <td colSpan={7} className="muted">
                    {unsupported ? 'Job listing unavailable on this Controller.' : 'No matching jobs found.'}
                  </td>
                </tr>
              ) : (
                jobs.map((j) => {
                  const cp = j.current_checkpoint;
                  return (
                    <tr
                      key={j.job_id}
                      className="clickable-row"
                      onClick={() => setSelectedJobId(j.job_id)}
                    >
                      <td className="mono">{j.job_id}</td>
                      <td>
                        <StateBadge state={j.state} />
                        {j.pause_pending && <div className="small muted">pause pending</div>}
                        {j.cancel_pending && <div className="small muted">cancel pending</div>}
                        {j.pause_reason && <div className="small muted">{j.pause_reason}</div>}
                      </td>
                      <td className="mono">
                        {j.command_id}
                        {j.project_alias && <div className="small muted">{j.project_alias}</div>}
                      </td>
                      <td>{j.subject}</td>
                      <td className="small">
                        {cp ? (
                          <div>
                            <div className="mono">
                              {cp.processed_records}/{cp.total_records} records
                            </div>
                            <ProgressBar
                              value={cp.processed_records}
                              max={cp.total_records}
                              label={`Checkpoint progress for ${j.job_id}`}
                              tone={j.state === 'SUCCEEDED' ? 'ok' : 'warn'}
                            />
                          </div>
                        ) : j.latest_attempt ? (
                          <span className="mono">
                            {j.latest_attempt.attempt_id} ({j.latest_attempt.state}@{j.latest_attempt.worker_id})
                          </span>
                        ) : (
                          '—'
                        )}
                      </td>
                      <td className="mono small">
                        {j.session_id && <div>{j.session_id}</div>}
                        {j.trace_id ? truncateDigest(j.trace_id, 10, 6) : '—'}
                      </td>
                      <td className="small muted">{formatAge(j.updated_at)}</td>
                    </tr>
                  );
                })
              )}
            </tbody>
          </table>
        </div>

        <div className="card-header">
          <span className="muted small">Page {cursorStack.length}</span>
          <div className="row-actions">
            <button
              type="button"
              className="btn btn-sm"
              disabled={cursorStack.length <= 1}
              onClick={() => setCursorStack((s) => s.slice(0, -1))}
            >
              Previous
            </button>
            <button
              type="button"
              className="btn btn-sm"
              disabled={!nextCursor}
              onClick={() => setCursorStack((s) => [...s, nextCursor])}
            >
              Next
            </button>
          </div>
        </div>
      </section>

      {selectedJobId && (
        <JobInspectorDrawer
          jobId={selectedJobId}
          refreshTick={refreshTick}
          onClose={() => setSelectedJobId(null)}
          onChanged={() => void loadJobs()}
          onNotify={onNotify}
        />
      )}

      {showSubmitModal && (
        <SubmitJobModal
          onClose={() => setShowSubmitModal(false)}
          onSubmitted={(jobId) => {
            setShowSubmitModal(false);
            onNotify(`Submitted ${jobId}`);
            void loadJobs();
            setSelectedJobId(jobId);
          }}
          onNotify={onNotify}
        />
      )}
    </>
  );
}

function JobInspectorDrawer({
  jobId,
  refreshTick,
  onClose,
  onChanged,
  onNotify,
}: {
  jobId: string;
  refreshTick: number;
  onClose: () => void;
  onChanged: () => void;
  onNotify: (msg: string, isError?: boolean) => void;
}) {
  const [tab, setTab] = useState<'overview' | 'timeline' | 'artifacts'>('overview');
  const [job, setJob] = useState<JobDetail | null>(null);
  const [timeline, setTimeline] = useState<JobTimeline | null>(null);
  const [artifacts, setArtifacts] = useState<ArtifactInfo[]>([]);
  const [reportResult, setReportResult] = useState<ParsedReport | null>(null);
  const [preview, setPreview] = useState<ArtifactPreview | null>(null);
  const [busy, setBusy] = useState(false);
  const [cancelReason, setCancelReason] = useState('');
  const [showCancelConfirm, setShowCancelConfirm] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const loadDetail = useCallback(async () => {
    try {
      const detail = await api.getJob(jobId);
      setJob(detail);
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to load job detail.');
    }
    try {
      const tl = await api.jobTimeline(jobId);
      setTimeline(tl);
    } catch {
      setTimeline(null);
    }
    try {
      const list = await api.listArtifacts(jobId);
      setArtifacts(list.artifacts);
      const reportMeta = list.artifacts.find((a) => a.name === 'test-report.json' && !a.expired);
      if (reportMeta) {
        try {
          const repPreview = await api.previewArtifact(jobId, reportMeta.artifact_id, 0, 65536);
          setReportResult(parseGoTestReport(repPreview.content, repPreview.truncated));
        } catch (err) {
          setReportResult({
            ok: false,
            message: `test-report.json could not be loaded: ${err instanceof Error ? err.message : 'preview failed'}`,
          });
        }
      } else {
        setReportResult(null);
      }
    } catch {
      setArtifacts([]);
      setReportResult(null);
    }
  }, [jobId]);

  useEffect(() => {
    void loadDetail();
  }, [loadDetail, refreshTick]);

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') onClose();
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [onClose]);

  const runAction = async (fn: () => Promise<unknown>, okMsg: string) => {
    setBusy(true);
    try {
      await fn();
      onNotify(okMsg);
      await loadDetail();
      onChanged();
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Action failed', true);
    } finally {
      setBusy(false);
    }
  };

  const openPreview = async (art: ArtifactInfo) => {
    try {
      const p = await api.previewArtifact(jobId, art.artifact_id, 0, 65536);
      setPreview(p);
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Preview failed', true);
    }
  };

  const testReport = reportResult?.ok ? reportResult.report : null;
  const cp = job?.current_checkpoint;
  const canPause =
    job?.spec.checkpoint_policy &&
    (job.state === 'QUEUED' || job.state === 'LEASED' || job.state === 'RUNNING');
  const canResume = job?.spec.checkpoint_policy && job.state === 'PAUSED' && job.resume_eligible !== false;
  const canCancel =
    job && !['SUCCEEDED', 'FAILED', 'LOST', 'CANCELLED'].includes(job.state);

  return (
    <div className="drawer-backdrop" onClick={onClose}>
      <aside
        className="drawer"
        role="dialog"
        aria-modal="true"
        aria-label={`Job ${jobId} inspector`}
        onClick={(e) => e.stopPropagation()}
      >
        <div className="drawer-header">
          <div>
            <h2 className="card-title">
              <span className="mono">{jobId}</span> {job && <StateBadge state={job.state} />}
            </h2>
            <div className="small muted mono">
              {job?.spec.command_id} {job?.project_alias ? `· ${job.project_alias}` : ''}
            </div>
          </div>
          <button type="button" className="btn btn-sm" onClick={onClose}>
            Close
          </button>
        </div>

        <div className="drawer-body">
          {error && <div className="notice notice-bad">{error}</div>}
          {!job ? (
            <p className="muted">Loading {jobId}…</p>
          ) : (
            <>
              <div className="row-actions">
                {canPause && (
                  <button
                    type="button"
                    className="btn"
                    disabled={busy}
                    onClick={() => void runAction(() => api.pauseJob(jobId), `Pause requested for ${jobId}`)}
                  >
                    Pause (--checkpoint)
                  </button>
                )}
                {canResume && (
                  <button
                    type="button"
                    className="btn btn-primary"
                    disabled={busy}
                    onClick={() => void runAction(() => api.resumeJob(jobId), `Resumed ${jobId}`)}
                  >
                    Resume
                  </button>
                )}
                {canCancel && !showCancelConfirm && (
                  <button
                    type="button"
                    className="btn btn-danger"
                    disabled={busy}
                    onClick={() => setShowCancelConfirm(true)}
                  >
                    Cancel Job
                  </button>
                )}
              </div>

              {showCancelConfirm && (
                <div className="notice notice-warn">
                  <div className="field">
                    <label htmlFor="cancel-reason">Cancellation reason (optional)</label>
                    <input
                      id="cancel-reason"
                      type="text"
                      value={cancelReason}
                      onChange={(e) => setCancelReason(e.target.value)}
                      placeholder="owner emergency stop"
                    />
                  </div>
                  <div className="row-actions">
                    <button
                      type="button"
                      className="btn btn-danger btn-sm"
                      disabled={busy}
                      onClick={() =>
                        void runAction(async () => {
                          await api.cancelJob(jobId, cancelReason.trim());
                          setShowCancelConfirm(false);
                          setCancelReason('');
                        }, `Cancellation requested for ${jobId}`)
                      }
                    >
                      Confirm Cancel
                    </button>
                    <button
                      type="button"
                      className="btn btn-sm"
                      onClick={() => setShowCancelConfirm(false)}
                    >
                      Keep Running
                    </button>
                  </div>
                </div>
              )}

              {cp && (
                <section className="card">
                  <div className="card-header">
                    <h3 className="card-title">Checkpoint Progress</h3>
                    <span className="mono small">
                      {cp.checkpoint_id} · gen {cp.generation} · {cp.device_id}
                    </span>
                  </div>
                  <div className="kv-val mono">
                    {cp.processed_records} / {cp.total_records} records (
                    {cp.total_records > 0
                      ? Math.round((cp.processed_records / cp.total_records) * 100)
                      : 0}
                    %)
                  </div>
                  <ProgressBar
                    value={cp.processed_records}
                    max={cp.total_records}
                    label="Checkpoint record progress"
                    tone={job.state === 'SUCCEEDED' ? 'ok' : 'warn'}
                  />
                  <div className="small muted">
                    Pause reason: {job.pause_reason || '—'} · Resume eligible:{' '}
                    {job.resume_eligible === undefined ? '—' : String(job.resume_eligible)}
                  </div>
                </section>
              )}

              <div className="tabs" role="tablist">
                <button
                  type="button"
                  role="tab"
                  aria-selected={tab === 'overview'}
                  className={`tab-btn ${tab === 'overview' ? 'active' : ''}`}
                  onClick={() => setTab('overview')}
                >
                  Summary & Output
                </button>
                <button
                  type="button"
                  role="tab"
                  aria-selected={tab === 'timeline'}
                  className={`tab-btn ${tab === 'timeline' ? 'active' : ''}`}
                  onClick={() => setTab('timeline')}
                >
                  Timeline
                </button>
                <button
                  type="button"
                  role="tab"
                  aria-selected={tab === 'artifacts'}
                  className={`tab-btn ${tab === 'artifacts' ? 'active' : ''}`}
                  onClick={() => setTab('artifacts')}
                >
                  Artifacts & Test Report ({artifacts.length})
                </button>
              </div>

              {tab === 'overview' && (
                <>
                  <div className="kv-grid">
                    <div>
                      <div className="kv-label">Attempts Used</div>
                      <div className="kv-val">
                        {job.execution_attempts_used} / {job.spec.retry_policy.max_execution_attempts}
                      </div>
                    </div>
                    <div>
                      <div className="kv-label">Session</div>
                      <div className="kv-val mono">{job.session_id || '—'}</div>
                    </div>
                    <div>
                      <div className="kv-label">Approval</div>
                      <div className="kv-val mono">{job.approval_id || '—'}</div>
                    </div>
                    <div>
                      <div className="kv-label">Trace ID</div>
                      <div className="kv-val mono">{job.trace_id || '—'}</div>
                    </div>
                  </div>
                  {job.latest_attempt?.result && (
                    <UntrustedFrame label="Untrusted workload stdout / stderr">
                      <div className="small muted">
                        Outcome: <strong>{job.latest_attempt.result.outcome}</strong>
                        {job.latest_attempt.result.exit_code !== undefined
                          ? ` · Exit code: ${job.latest_attempt.result.exit_code}`
                          : ''}
                      </div>
                      {job.latest_attempt.result.output_withheld ? (
                        <div className="notice notice-info small">
                          stdout/stderr withheld: this owner token can inspect another subject&apos;s job but needs
                          jobs:admin to read its output.
                        </div>
                      ) : (
                        <>
                          <div className="kv-label">stdout (truncated={String(job.latest_attempt.result.stdout?.truncated ?? false)})</div>
                          <pre className="code-block">{decodeBase64UTF8(job.latest_attempt.result.stdout?.data ?? '') || '(empty)'}</pre>
                          <div className="kv-label">stderr (truncated={String(job.latest_attempt.result.stderr?.truncated ?? false)})</div>
                          <pre className="code-block">{decodeBase64UTF8(job.latest_attempt.result.stderr?.data ?? '') || '(empty)'}</pre>
                        </>
                      )}
                    </UntrustedFrame>
                  )}
                </>
              )}

              {tab === 'timeline' && (
                <>
                  {!timeline ? (
                    <p className="muted small">Timeline unavailable (requires monitoring:read or audit:read).</p>
                  ) : (
                    <>
                      <div className="kv-grid">
                        <div>
                          <div className="kv-label">Queue</div>
                          <div className="kv-val">{formatDurationMs(timeline.telemetry.queue_ms)}</div>
                        </div>
                        <div>
                          <div className="kv-label">Staging</div>
                          <div className="kv-val">{formatDurationMs(timeline.telemetry.staging_ms)}</div>
                        </div>
                        <div>
                          <div className="kv-label">Runtime</div>
                          <div className="kv-val">{formatDurationMs(timeline.telemetry.runtime_ms)}</div>
                        </div>
                        <div>
                          <div className="kv-label">Checkpoint</div>
                          <div className="kv-val">{formatDurationMs(timeline.telemetry.checkpoint_ms)}</div>
                        </div>
                      </div>
                      <div className="kv-label">Attempts</div>
                      <div className="table-wrap">
                        <table>
                          <thead>
                            <tr>
                              <th>Attempt</th>
                              <th>Worker</th>
                              <th>State</th>
                              <th>Runtime</th>
                              <th>Checkpoint</th>
                            </tr>
                          </thead>
                          <tbody>
                            {timeline.attempts.map((a) => (
                              <tr key={a.attempt_id}>
                                <td className="mono">{a.attempt_id}</td>
                                <td className="mono">{a.worker_id}</td>
                                <td>
                                  <StateBadge state={a.state} />
                                </td>
                                <td>{formatDurationMs(a.runtime_ms)}</td>
                                <td>{formatDurationMs(a.checkpoint_ms)}</td>
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                      <div className="kv-label">Audit Events</div>
                      <div className="table-wrap">
                        <table>
                          <thead>
                            <tr>
                              <th>Time</th>
                              <th>Actor</th>
                              <th>Action</th>
                              <th>Outcome</th>
                            </tr>
                          </thead>
                          <tbody>
                            {timeline.audit_events.map((ev) => (
                              <tr key={ev.id}>
                                <td className="small muted">{formatAge(ev.occurred_at)}</td>
                                <td className="mono small">{ev.subject}</td>
                                <td className="mono small">{ev.action}</td>
                                <td className="small">{ev.outcome}</td>
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                    </>
                  )}
                </>
              )}

              {tab === 'artifacts' && (
                <>
                  {reportResult && !reportResult.ok && (
                    <UntrustedFrame label="Untrusted workload output — test-report.json">
                      <div className="notice notice-warn small" role="status">
                        {reportResult.message}
                      </div>
                    </UntrustedFrame>
                  )}
                  {testReport && (
                    <UntrustedFrame label="Untrusted workload output — test-report.json">
                      <div className="row-actions">
                        <StateBadge state={testReport.classification} />
                        {testReport.summary && (
                          <span className="small">
                            Tests: {testReport.summary.tests_passed} passed / {testReport.summary.tests_failed} failed /{' '}
                            {testReport.summary.tests_skipped} skipped
                          </span>
                        )}
                      </div>
                      {testReport.actionable_summary && (
                        <p className="small">{testReport.actionable_summary}</p>
                      )}
                      {testReport.failures && testReport.failures.length > 0 && (
                        <div>
                          {testReport.failures.map((f, idx) => (
                            <div className="failure-card" key={`${idx}-${f.package}`}>
                              <div className="mono">
                                <strong>{f.test || f.package}</strong> ({f.kind})
                              </div>
                              {f.source_file && (
                                <div className="small mono muted">
                                  {f.source_file}
                                  {f.source_line ? `:${f.source_line}` : ''}
                                </div>
                              )}
                              {(f.expected || f.actual) && (
                                <div className="small mono">
                                  expected={f.expected ?? '—'} · actual={f.actual ?? '—'}
                                </div>
                              )}
                              <pre className="code-block">{f.output}</pre>
                            </div>
                          ))}
                        </div>
                      )}
                    </UntrustedFrame>
                  )}

                  {artifacts.length === 0 ? (
                    <p className="muted small">No committed artifacts for this job.</p>
                  ) : (
                    <div className="table-wrap">
                      <table>
                        <thead>
                          <tr>
                            <th>Artifact</th>
                            <th>Size</th>
                            <th>SHA-256</th>
                            <th>Actions</th>
                          </tr>
                        </thead>
                        <tbody>
                          {artifacts.map((art) => (
                            <tr key={art.artifact_id}>
                              <td>
                                <div className="mono">{art.name}</div>
                                <div className="small muted">{art.media_type}</div>
                              </td>
                              <td className="small">{formatBytes(art.size)}</td>
                              <td className="mono small">{truncateDigest(art.sha256, 10, 8)}</td>
                              <td className="row-actions">
                                <button
                                  type="button"
                                  className="btn btn-sm"
                                  disabled={art.expired}
                                  onClick={() => void openPreview(art)}
                                >
                                  Preview
                                </button>
                                {!art.expired && (
                                  <a
                                    className="btn btn-sm"
                                    href={api.artifactDownloadUrl(jobId, art.artifact_id)}
                                  >
                                    Download
                                  </a>
                                )}
                              </td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  )}

                  {preview && (
                    <UntrustedFrame label={`Untrusted workload output — ${preview.name}`}>
                      <div className="small muted">
                        Showing {preview.length} / {preview.size} bytes (truncated={String(preview.truncated)})
                      </div>
                      <pre className="code-block">{preview.content}</pre>
                    </UntrustedFrame>
                  )}
                </>
              )}
            </>
          )}
        </div>
      </aside>
    </div>
  );
}

function splitArgvLine(input: string): string[] {
  const args: string[] = [];
  let cur = '';
  let quote: '"' | "'" | null = null;
  let hasToken = false;
  for (let i = 0; i < input.length; i++) {
    const ch = input[i];
    if (quote) {
      if (ch === quote) {
        quote = null;
      } else if (ch === '\\' && quote === '"' && i + 1 < input.length) {
        cur += input[++i];
      } else {
        cur += ch;
      }
      hasToken = true;
    } else if (ch === '"' || ch === "'") {
      quote = ch;
      hasToken = true;
    } else if (/\s/.test(ch)) {
      if (hasToken) {
        args.push(cur);
        cur = '';
        hasToken = false;
      }
    } else {
      cur += ch;
      hasToken = true;
    }
  }
  if (quote) {
    throw new Error(`Unclosed ${quote} quote in command arguments.`);
  }
  if (hasToken) {
    args.push(cur);
  }
  return args;
}

function SubmitJobModal({
  onClose,
  onSubmitted,
  onNotify,
}: {
  onClose: () => void;
  onSubmitted: (jobId: string) => void;
  onNotify: (msg: string, isError?: boolean) => void;
}) {
  const [command, setCommand] = useState<'exec' | 'batch' | 'sum'>('exec');
  const [cmdLine, setCmdLine] = useState('python -c "print(\'hello from Compute Fabric\')"');
  const [arg1, setArg1] = useState('1');
  const [arg2, setArg2] = useState('100');
  const [submitting, setSubmitting] = useState(false);

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setSubmitting(true);
    try {
      let args: string[];
      if (command === 'exec') {
        args = splitArgvLine(cmdLine);
        if (args.length === 0) {
          throw new Error('Provide an executable and optional arguments.');
        }
      } else if (command === 'batch') {
        args = [arg1.trim()];
      } else {
        args = [arg1.trim(), arg2.trim()];
      }
      const res = await api.submitJob({ command_id: command, arguments: args });
      onSubmitted(res.job_id);
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Job submission failed', true);
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div className="modal-backdrop" onClick={onClose}>
      <div className="modal" role="dialog" aria-modal="true" aria-label="Submit owner job" onClick={(e) => e.stopPropagation()}>
        <div className="modal-header">
          <h2 className="card-title">Submit Owner Job</h2>
          <button type="button" className="btn btn-sm" onClick={onClose}>
            Close
          </button>
        </div>
        <form onSubmit={(e) => void handleSubmit(e)}>
          <div className="modal-body">
            <div className="field">
              <label htmlFor="submit-cmd">Workload</label>
              <select
                id="submit-cmd"
                value={command}
                onChange={(e) => {
                  const next = e.target.value as 'exec' | 'batch' | 'sum';
                  setCommand(next);
                  if (next === 'sum') {
                    setArg1('1');
                    setArg2('100');
                  } else if (next === 'batch') {
                    setArg1('10000');
                  }
                }}
              >
                <option value="exec">exec (Owner custom command — direct argv)</option>
                <option value="batch">batch (Checkpointable CPU batch)</option>
                <option value="sum">sum (CPU range sum)</option>
              </select>
            </div>
            {command === 'exec' ? (
              <div className="field">
                <label htmlFor="submit-cmdline">Command & Arguments (owner-only; use `fabric run -- ...` to sync local files)</label>
                <input
                  id="submit-cmdline"
                  value={cmdLine}
                  onChange={(e) => setCmdLine(e.target.value)}
                  placeholder="python train.py --epochs 5"
                  required
                />
              </div>
            ) : (
              <>
                <div className="field">
                  <label htmlFor="submit-arg1">
                    {command === 'batch' ? 'Records (1–1,000,000)' : 'Start'}
                  </label>
                  <input id="submit-arg1" value={arg1} onChange={(e) => setArg1(e.target.value)} required />
                </div>
                {command === 'sum' && (
                  <div className="field">
                    <label htmlFor="submit-arg2">End</label>
                    <input id="submit-arg2" value={arg2} onChange={(e) => setArg2(e.target.value)} required />
                  </div>
                )}
              </>
            )}
          </div>
          <div className="modal-footer">
            <button type="button" className="btn" onClick={onClose}>
              Cancel
            </button>
            <button type="submit" className="btn btn-primary" disabled={submitting}>
              {submitting ? 'Submitting…' : 'Submit Job'}
            </button>
          </div>
        </form>
      </div>
    </div>
  );
}
