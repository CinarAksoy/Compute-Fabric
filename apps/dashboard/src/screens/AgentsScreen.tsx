import { useCallback, useEffect, useState } from 'react';
import { api } from '../api';
import { StateBadge, UntrustedFrame } from '../components/Badges';
import type { AgentSession, AgentSessionDetail, Approval, AuditEvent } from '../types';
import { formatAge, formatBytes, formatCountdown, truncateDigest } from '../utils';

interface Props {
  onNotify: (msg: string, isError?: boolean) => void;
  onApprovalsChanged: (pendingCount: number) => void;
  refreshTick: number;
}

export function AgentsScreen({ onNotify, onApprovalsChanged, refreshTick }: Props) {
  const [subTab, setSubTab] = useState<'approvals' | 'sessions' | 'audit'>('approvals');
  const [approvalState, setApprovalState] = useState('PENDING');
  const [approvals, setApprovals] = useState<Approval[]>([]);
  const [notes, setNotes] = useState<Record<string, string>>({});
  const [busyId, setBusyId] = useState<string | null>(null);
  const [approvalsErr, setApprovalsErr] = useState<string | null>(null);

  const [sessions, setSessions] = useState<AgentSession[]>([]);
  const [expandedSession, setExpandedSession] = useState<AgentSessionDetail | null>(null);
  const [sessionsErr, setSessionsErr] = useState<string | null>(null);

  const [auditEvents, setAuditEvents] = useState<AuditEvent[]>([]);
  const [auditAction, setAuditAction] = useState('');
  const [auditSubject, setAuditSubject] = useState('');
  const [auditErr, setAuditErr] = useState<string | null>(null);

  const loadApprovals = useCallback(async () => {
    try {
      const res = await api.listApprovals(approvalState || undefined, 50);
      setApprovals(res.approvals);
      setApprovalsErr(null);
      if (approvalState === 'PENDING') {
        onApprovalsChanged(res.approvals.length);
      } else {
        const pendingRes = await api.listApprovals('PENDING', 50);
        onApprovalsChanged(pendingRes.approvals.length);
      }
    } catch (err) {
      setApprovalsErr(err instanceof Error ? err.message : 'Failed to load approvals.');
    }
  }, [approvalState, onApprovalsChanged]);

  const loadSessions = useCallback(async () => {
    try {
      const res = await api.listSessions({ subject: 'all', limit: 50 });
      setSessions(res.sessions);
      setSessionsErr(null);
    } catch (err) {
      setSessionsErr(err instanceof Error ? err.message : 'Failed to load sessions.');
    }
  }, []);

  const loadAudit = useCallback(async () => {
    try {
      const res = await api.auditEvents({
        action: auditAction.trim() || undefined,
        subject: auditSubject.trim() || undefined,
        limit: 50,
      });
      setAuditEvents(res.events);
      setAuditErr(null);
    } catch (err) {
      setAuditErr(err instanceof Error ? err.message : 'Failed to load audit events.');
    }
  }, [auditAction, auditSubject]);

  useEffect(() => {
    void loadApprovals();
    void loadSessions();
    void loadAudit();
  }, [loadApprovals, loadSessions, loadAudit, refreshTick]);

  const decide = async (id: string, action: 'approve' | 'deny' | 'revoke') => {
    setBusyId(id);
    const note = (notes[id] ?? '').trim();
    try {
      if (action === 'approve') {
        await api.approveApproval(id, note);
      } else if (action === 'deny') {
        await api.denyApproval(id, note);
      } else {
        await api.revokeApproval(id, note);
      }
      onNotify(`${id} ${action === 'approve' ? 'approved' : action === 'deny' ? 'denied' : 'revoked'}`);
      await loadApprovals();
    } catch (err) {
      onNotify(err instanceof Error ? err.message : `Failed to ${action} ${id}`, true);
    } finally {
      setBusyId(null);
    }
  };

  const inspectSession = async (id: string) => {
    if (expandedSession?.session_id === id) {
      setExpandedSession(null);
      return;
    }
    try {
      const detail = await api.getSession(id);
      setExpandedSession(detail);
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Failed to load session', true);
    }
  };

  const closeSession = async (id: string) => {
    setBusyId(id);
    try {
      await api.closeSession(id, 'closed from owner dashboard');
      onNotify(`Closed ${id}`);
      setExpandedSession(null);
      await loadSessions();
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Failed to close session', true);
    } finally {
      setBusyId(null);
    }
  };

  const copyText = (text: string, label: string) => {
    void navigator.clipboard?.writeText(text).then(
      () => onNotify(`Copied ${label}`),
      () => onNotify('Clipboard unavailable', true)
    );
  };

  return (
    <>
      <div className="tabs" role="tablist">
        <button
          type="button"
          role="tab"
          aria-selected={subTab === 'approvals'}
          className={`tab-btn ${subTab === 'approvals' ? 'active' : ''}`}
          onClick={() => setSubTab('approvals')}
        >
          Approvals Queue
        </button>
        <button
          type="button"
          role="tab"
          aria-selected={subTab === 'sessions'}
          className={`tab-btn ${subTab === 'sessions' ? 'active' : ''}`}
          onClick={() => setSubTab('sessions')}
        >
          Agent Sessions ({sessions.length})
        </button>
        <button
          type="button"
          role="tab"
          aria-selected={subTab === 'audit'}
          className={`tab-btn ${subTab === 'audit' ? 'active' : ''}`}
          onClick={() => setSubTab('audit')}
        >
          Audit Log
        </button>
      </div>

      {subTab === 'approvals' && (
        <section className="card">
          <div className="card-header">
            <h2 className="card-title">Delegated Approval Requests</h2>
            <select
              aria-label="Approval state filter"
              value={approvalState}
              onChange={(e) => setApprovalState(e.target.value)}
            >
              <option value="PENDING">PENDING</option>
              <option value="">All states</option>
              <option value="APPROVED">APPROVED</option>
              <option value="CONSUMED">CONSUMED</option>
              <option value="DENIED">DENIED</option>
              <option value="REVOKED">REVOKED</option>
              <option value="EXPIRED">EXPIRED</option>
            </select>
          </div>
          {approvalsErr && <div className="notice notice-bad">{approvalsErr}</div>}
          {approvals.length === 0 ? (
            <p className="muted small">No approval requests match this filter.</p>
          ) : (
            <div className="content">
              {approvals.map((a) => (
                <article
                  key={a.approval_id}
                  className={`approval-card ${a.state === 'PENDING' ? 'pending' : ''}`}
                >
                  <div className="card-header">
                    <div>
                      <strong className="mono">{a.approval_id}</strong>{' '}
                      <StateBadge state={a.state} />{' '}
                      <span className="small muted">by {a.requester_subject}</span>
                    </div>
                    <span className="small muted">
                      Expires in <strong>{formatCountdown(a.expires_at)}</strong>
                    </span>
                  </div>

                  <div className="kv-grid">
                    <div>
                      <div className="kv-label">Project</div>
                      <div className="kv-val mono">{a.project_alias}</div>
                    </div>
                    <div>
                      <div className="kv-label">Snapshot</div>
                      <div className="kv-val mono">
                        {a.snapshot_id} ({a.summary.file_count} files, {formatBytes(a.summary.total_bytes)})
                      </div>
                    </div>
                    <div>
                      <div className="kv-label">Manifest Digest</div>
                      <div className="kv-val mono">
                        {truncateDigest(a.manifest_digest)}{' '}
                        <button
                          type="button"
                          className="btn btn-sm"
                          onClick={() => copyText(a.manifest_digest, 'manifest digest')}
                        >
                          Copy
                        </button>
                      </div>
                    </div>
                    <div>
                      <div className="kv-label">Profile & Limits</div>
                      <div className="kv-val mono">
                        {a.profile_id} v{a.profile_version} ({a.target_os}/{a.target_arch}) · {a.cpu_cores}c /{' '}
                        {a.memory_mib}MiB / {a.timeout_seconds}s
                      </div>
                    </div>
                  </div>

                  <div className="small muted mono">Revision: {truncateDigest(a.profile_revision)}</div>
                  {a.summary.sample_files.length > 0 && (
                    <div className="chip-list">
                      {a.summary.sample_files.map((f) => (
                        <span className="chip" key={f}>
                          {f}
                        </span>
                      ))}
                    </div>
                  )}
                  {a.reason && (
                    <div className="notice notice-info small">
                      <strong>Requester reason:</strong> {a.reason}
                    </div>
                  )}

                  {(a.state === 'PENDING' || a.state === 'APPROVED') && (
                    <div className="row-actions">
                      <input
                        type="text"
                        aria-label={`Owner note for ${a.approval_id}`}
                        placeholder="Optional owner note"
                        value={notes[a.approval_id] ?? ''}
                        onChange={(e) =>
                          setNotes((prev) => ({ ...prev, [a.approval_id]: e.target.value }))
                        }
                      />
                      {a.state === 'PENDING' && (
                        <>
                          <button
                            type="button"
                            className="btn btn-success"
                            disabled={busyId === a.approval_id}
                            onClick={() => void decide(a.approval_id, 'approve')}
                          >
                            Approve
                          </button>
                          <button
                            type="button"
                            className="btn btn-danger"
                            disabled={busyId === a.approval_id}
                            onClick={() => void decide(a.approval_id, 'deny')}
                          >
                            Deny
                          </button>
                        </>
                      )}
                      {a.state === 'APPROVED' && (
                        <button
                          type="button"
                          className="btn btn-danger"
                          disabled={busyId === a.approval_id}
                          onClick={() => void decide(a.approval_id, 'revoke')}
                        >
                          Revoke
                        </button>
                      )}
                    </div>
                  )}
                  {a.consumed_job_id && (
                    <div className="small muted">
                      Consumed by job <span className="mono">{a.consumed_job_id}</span>
                    </div>
                  )}
                </article>
              ))}
            </div>
          )}
        </section>
      )}

      {subTab === 'sessions' && (
        <section className="card">
          <div className="card-header">
            <h2 className="card-title">Durable Agent Sessions</h2>
          </div>
          {sessionsErr && <div className="notice notice-bad">{sessionsErr}</div>}
          {sessions.length === 0 ? (
            <p className="muted small">No agent sessions found.</p>
          ) : (
            <div className="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>Session</th>
                    <th>State</th>
                    <th>Subject</th>
                    <th>Project</th>
                    <th>Version</th>
                    <th>Updated</th>
                    <th>Actions</th>
                  </tr>
                </thead>
                <tbody>
                  {sessions.map((s) => (
                    <tr key={s.session_id}>
                      <td className="mono">{s.session_id}</td>
                      <td>
                        <StateBadge state={s.state} />
                      </td>
                      <td>{s.subject}</td>
                      <td className="mono">{s.project_alias || '—'}</td>
                      <td className="mono">v{s.version}</td>
                      <td className="small muted">{formatAge(s.updated_at)}</td>
                      <td className="row-actions">
                        <button
                          type="button"
                          className="btn btn-sm"
                          onClick={() => void inspectSession(s.session_id)}
                        >
                          {expandedSession?.session_id === s.session_id ? 'Hide' : 'Inspect'}
                        </button>
                        {(s.state === 'ACTIVE' || s.state === 'IDLE') && (
                          <button
                            type="button"
                            className="btn btn-danger btn-sm"
                            disabled={busyId === s.session_id}
                            onClick={() => void closeSession(s.session_id)}
                          >
                            Close Session
                          </button>
                        )}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}

          {expandedSession && (
            <div className="card">
              <div className="card-header">
                <h3 className="card-title mono">
                  {expandedSession.session_id} Detail (v{expandedSession.version})
                </h3>
                <span className="badge badge-info">
                  Caller-reported usage: {expandedSession.usage_summary.input_tokens} in /{' '}
                  {expandedSession.usage_summary.output_tokens} out ($
                  {expandedSession.usage_summary.estimated_cost_usd.toFixed(4)})
                </span>
              </div>
              <UntrustedFrame label="Untrusted session state_json">
                <pre className="code-block">{JSON.stringify(expandedSession.state_json, null, 2)}</pre>
              </UntrustedFrame>
              <div className="small muted">
                Linked jobs: {expandedSession.jobs.map((j) => `${j.job_id} (${j.state})`).join(', ') || 'none'}
              </div>
              <div className="small muted">
                Linked approvals:{' '}
                {expandedSession.approvals.map((a) => `${a.approval_id} (${a.state})`).join(', ') || 'none'}
              </div>
            </div>
          )}
        </section>
      )}

      {subTab === 'audit' && (
        <section className="card">
          <div className="card-header">
            <h2 className="card-title">Owner Audit Log</h2>
            <div className="filter-bar">
              <div className="field">
                <label htmlFor="audit-action">Action</label>
                <input
                  id="audit-action"
                  value={auditAction}
                  onChange={(e) => setAuditAction(e.target.value)}
                  placeholder="approval.approve"
                />
              </div>
              <div className="field">
                <label htmlFor="audit-subject">Subject</label>
                <input
                  id="audit-subject"
                  value={auditSubject}
                  onChange={(e) => setAuditSubject(e.target.value)}
                  placeholder="codex-agent"
                />
              </div>
            </div>
          </div>
          {auditErr && <div className="notice notice-bad">{auditErr}</div>}
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Time</th>
                  <th>Actor</th>
                  <th>Action</th>
                  <th>Resource</th>
                  <th>Outcome</th>
                  <th>Detail / Trace</th>
                </tr>
              </thead>
              <tbody>
                {auditEvents.map((ev) => (
                  <tr key={ev.id}>
                    <td className="small muted">{formatAge(ev.occurred_at)}</td>
                    <td className="mono small">
                      {ev.subject} ({ev.actor_type})
                    </td>
                    <td className="mono small">{ev.action}</td>
                    <td className="mono small">{ev.resource_id || '—'}</td>
                    <td>
                      <StateBadge state={ev.outcome.toUpperCase()} />
                    </td>
                    <td className="small">
                      {ev.detail && <div>{ev.detail}</div>}
                      {ev.trace_id && <div className="mono muted">{ev.trace_id}</div>}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      )}
    </>
  );
}
