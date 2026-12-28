ALTER TABLE jobs DROP CONSTRAINT jobs_state_check;
ALTER TABLE jobs ADD CONSTRAINT jobs_state_check CHECK (state IN ('QUEUED','LEASED','RUNNING','CHECKPOINTING','PAUSED','SUCCEEDED','FAILED','LOST','CANCELLED'));

ALTER TABLE attempts DROP CONSTRAINT attempts_state_check;
ALTER TABLE attempts ADD CONSTRAINT attempts_state_check CHECK (state IN ('OFFERED','RUNNING','CHECKPOINTING','CHECKPOINTED','DECLINED','EXPIRED','SUCCEEDED','FAILED','LOST','CANCELLED'));

ALTER TABLE job_controls DROP CONSTRAINT job_controls_operation_check;
ALTER TABLE job_controls ADD CONSTRAINT job_controls_operation_check CHECK (operation IN ('PAUSE','RESUME','CANCEL'));

ALTER TABLE upload_sessions ADD COLUMN project_alias text CHECK (project_alias IS NULL OR project_alias ~ '^[a-z0-9][a-z0-9._-]{0,63}$');
ALTER TABLE snapshots ADD COLUMN project_alias text CHECK (project_alias IS NULL OR project_alias ~ '^[a-z0-9][a-z0-9._-]{0,63}$');

CREATE SEQUENCE approval_ids MAXVALUE 999999999999999999;

CREATE TABLE approvals (
    id bigint PRIMARY KEY DEFAULT nextval('approval_ids'),
    owner text NOT NULL,
    requester_subject text NOT NULL,
    idempotency_key text NOT NULL,
    operation text NOT NULL CHECK (operation IN ('SUBMIT_GO_TEST')),
    project_alias text NOT NULL CHECK (project_alias ~ '^[a-z0-9][a-z0-9._-]{0,63}$'),
    snapshot_id bigint NOT NULL REFERENCES snapshots(id),
    manifest_digest text NOT NULL CHECK (manifest_digest ~ '^[0-9a-f]{64}$'),
    profile_id text NOT NULL,
    profile_version integer NOT NULL CHECK (profile_version >= 1),
    profile_revision text NOT NULL CHECK (profile_revision ~ '^[0-9a-f]{64}$'),
    target_os text NOT NULL,
    target_arch text NOT NULL,
    cpu_cores integer NOT NULL CHECK (cpu_cores BETWEEN 1 AND 64),
    memory_mib integer NOT NULL CHECK (memory_mib BETWEEN 256 AND 1048576),
    timeout_seconds integer NOT NULL CHECK (timeout_seconds BETWEEN 1 AND 300),
    submission_key text NOT NULL,
    spec_fingerprint bytea NOT NULL,
    summary_json bytea NOT NULL,
    state text NOT NULL CHECK (state IN ('PENDING','APPROVED','DENIED','EXPIRED','CONSUMED','REVOKED')),
    reason text,
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    decided_at timestamptz,
    decided_by text,
    decision_note text,
    decision_key text,
    revoke_key text,
    consumed_job_id bigint REFERENCES jobs(id),
    consumed_at timestamptz,
    UNIQUE(owner, requester_subject, idempotency_key)
);

CREATE INDEX idx_approvals_owner_state ON approvals(owner, state, created_at DESC, id DESC);
CREATE INDEX idx_approvals_requester ON approvals(owner, requester_subject, created_at DESC, id DESC);

ALTER TABLE jobs ADD COLUMN cancel_requested boolean NOT NULL DEFAULT false;
ALTER TABLE jobs ADD COLUMN cancel_requested_at timestamptz;
ALTER TABLE jobs ADD COLUMN cancel_reason text;
ALTER TABLE jobs ADD COLUMN cancellation_outcome text CHECK (cancellation_outcome IS NULL OR cancellation_outcome IN ('CANCELLED_BEFORE_LAUNCH','TERMINATION_CONFIRMED','WORKER_UNREACHABLE','COMPLETED_BEFORE_CANCEL'));
ALTER TABLE jobs ADD COLUMN project_alias text CHECK (project_alias IS NULL OR project_alias ~ '^[a-z0-9][a-z0-9._-]{0,63}$');
ALTER TABLE jobs ADD COLUMN approval_id bigint REFERENCES approvals(id);
CREATE UNIQUE INDEX idx_jobs_approval_id ON jobs(approval_id) WHERE approval_id IS NOT NULL;

ALTER TABLE audit_events ADD COLUMN project_alias text;
ALTER TABLE audit_events ADD COLUMN operation_id text;
ALTER TABLE audit_events ADD COLUMN request_id text;
ALTER TABLE audit_events ADD COLUMN metadata_json bytea;
CREATE INDEX idx_audit_events_owner_time ON audit_events(owner, occurred_at DESC, id DESC);
