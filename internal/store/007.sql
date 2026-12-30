CREATE SEQUENCE agent_session_ids MAXVALUE 999999999999999999;

CREATE TABLE agent_sessions (
    id bigint PRIMARY KEY DEFAULT nextval('agent_session_ids'),
    owner text NOT NULL,
    subject text NOT NULL,
    idempotency_key text NOT NULL,
    project_alias text CHECK (project_alias IS NULL OR project_alias ~ '^[a-z0-9][a-z0-9._-]{0,63}$'),
    state text NOT NULL CHECK (state IN ('ACTIVE','IDLE','CLOSED','EXPIRED')),
    state_json jsonb NOT NULL DEFAULT '{}'::jsonb,
    version integer NOT NULL DEFAULT 1 CHECK (version >= 1),
    close_reason text,
    trace_id text CHECK (trace_id IS NULL OR trace_id ~ '^tr_[0-9a-f]{16,32}$'),
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    closed_at timestamptz,
    UNIQUE(owner, subject, idempotency_key)
);

CREATE INDEX idx_agent_sessions_owner_subject ON agent_sessions(owner, subject, updated_at DESC, id DESC);
CREATE INDEX idx_agent_sessions_owner_state ON agent_sessions(owner, state, updated_at DESC, id DESC);
-- Serves the per-transaction expiry reconcile (state IN (...) AND expires_at <= now).
CREATE INDEX IF NOT EXISTS idx_agent_sessions_active_expiry ON agent_sessions (expires_at) WHERE state IN ('ACTIVE', 'IDLE');

ALTER TABLE jobs ADD COLUMN session_id bigint REFERENCES agent_sessions(id);
ALTER TABLE jobs ADD COLUMN trace_id text CHECK (trace_id IS NULL OR trace_id ~ '^tr_[0-9a-f]{16,32}$');
ALTER TABLE jobs ADD COLUMN created_at timestamptz NOT NULL DEFAULT clock_timestamp();
ALTER TABLE jobs ADD COLUMN updated_at timestamptz NOT NULL DEFAULT clock_timestamp();
ALTER TABLE jobs ADD COLUMN completed_at timestamptz;
CREATE INDEX idx_jobs_session_id ON jobs(session_id, id DESC) WHERE session_id IS NOT NULL;
CREATE INDEX idx_jobs_trace_id ON jobs(trace_id) WHERE trace_id IS NOT NULL;

ALTER TABLE attempts ADD COLUMN created_at timestamptz NOT NULL DEFAULT clock_timestamp();
ALTER TABLE attempts ADD COLUMN started_at timestamptz;
ALTER TABLE attempts ADD COLUMN completed_at timestamptz;
ALTER TABLE attempts ADD COLUMN staging_ms bigint NOT NULL DEFAULT 0 CHECK (staging_ms >= 0);
ALTER TABLE attempts ADD COLUMN runtime_ms bigint NOT NULL DEFAULT 0 CHECK (runtime_ms >= 0);
ALTER TABLE attempts ADD COLUMN checkpoint_ms bigint NOT NULL DEFAULT 0 CHECK (checkpoint_ms >= 0);

ALTER TABLE approvals ADD COLUMN session_id bigint REFERENCES agent_sessions(id);
ALTER TABLE approvals ADD COLUMN trace_id text CHECK (trace_id IS NULL OR trace_id ~ '^tr_[0-9a-f]{16,32}$');
CREATE INDEX idx_approvals_session_id ON approvals(session_id, id DESC) WHERE session_id IS NOT NULL;

ALTER TABLE audit_events ADD COLUMN session_id bigint REFERENCES agent_sessions(id);
ALTER TABLE audit_events ADD COLUMN trace_id text CHECK (trace_id IS NULL OR trace_id ~ '^tr_[0-9a-f]{16,32}$');
CREATE INDEX idx_audit_events_trace_id ON audit_events(owner, trace_id, occurred_at ASC, id ASC) WHERE trace_id IS NOT NULL;
CREATE INDEX idx_audit_events_session_id ON audit_events(owner, session_id, occurred_at ASC, id ASC) WHERE session_id IS NOT NULL;
-- Serves job timelines, which select audit events by the job's resource IDs.
CREATE INDEX IF NOT EXISTS idx_audit_events_owner_resource ON audit_events(owner, resource_id, occurred_at DESC, id DESC);

CREATE TABLE job_telemetry (
    job_id bigint PRIMARY KEY REFERENCES jobs(id),
    owner text NOT NULL,
    subject text NOT NULL,
    session_id bigint REFERENCES agent_sessions(id),
    trace_id text CHECK (trace_id IS NULL OR trace_id ~ '^tr_[0-9a-f]{16,32}$'),
    command_id text NOT NULL,
    worker_id bigint REFERENCES devices(id),
    queue_ms bigint NOT NULL DEFAULT 0 CHECK (queue_ms >= 0),
    staging_ms bigint NOT NULL DEFAULT 0 CHECK (staging_ms >= 0),
    runtime_ms bigint NOT NULL DEFAULT 0 CHECK (runtime_ms >= 0),
    checkpoint_ms bigint NOT NULL DEFAULT 0 CHECK (checkpoint_ms >= 0),
    owner_activity_interruptions integer NOT NULL DEFAULT 0 CHECK (owner_activity_interruptions >= 0),
    manual_pause_interruptions integer NOT NULL DEFAULT 0 CHECK (manual_pause_interruptions >= 0),
    checkpoints_committed integer NOT NULL DEFAULT 0 CHECK (checkpoints_committed >= 0),
    retries integer NOT NULL DEFAULT 0 CHECK (retries >= 0),
    processed_records bigint NOT NULL DEFAULT 0 CHECK (processed_records >= 0),
    total_records bigint NOT NULL DEFAULT 0 CHECK (total_records >= 0),
    terminal_state text,
    error_code text,
    usage_json jsonb,
    updated_at timestamptz NOT NULL
);

CREATE INDEX idx_job_telemetry_owner_updated ON job_telemetry(owner, updated_at DESC);
CREATE INDEX idx_job_telemetry_owner_subject ON job_telemetry(owner, subject, updated_at DESC);

CREATE TABLE agent_session_usage (
    id bigserial PRIMARY KEY,
    session_id bigint NOT NULL REFERENCES agent_sessions(id),
    job_id bigint REFERENCES jobs(id),
    owner text NOT NULL,
    subject text NOT NULL,
    trace_id text CHECK (trace_id IS NULL OR trace_id ~ '^tr_[0-9a-f]{16,32}$'),
    model text NOT NULL,
    input_tokens bigint NOT NULL DEFAULT 0 CHECK (input_tokens >= 0),
    output_tokens bigint NOT NULL DEFAULT 0 CHECK (output_tokens >= 0),
    estimated_cost_usd double precision NOT NULL DEFAULT 0 CHECK (estimated_cost_usd >= 0),
    caller_reported boolean NOT NULL DEFAULT true,
    recorded_at timestamptz NOT NULL
);

CREATE INDEX idx_agent_session_usage_owner ON agent_session_usage(owner, recorded_at DESC);
CREATE INDEX idx_agent_session_usage_session ON agent_session_usage(session_id, recorded_at DESC);
