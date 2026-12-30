ALTER TABLE checkpoints
    ADD COLUMN storage_mode text NOT NULL DEFAULT 'LOCAL_ONLY' CHECK (storage_mode IN ('LOCAL_ONLY','DURABLE_CONTROLLER')),
    ADD COLUMN portable boolean NOT NULL DEFAULT false,
    ADD COLUMN source_os text CHECK (source_os IS NULL OR source_os IN ('WINDOWS','LINUX')),
    ADD COLUMN source_arch text CHECK (source_arch IS NULL OR source_arch IN ('AMD64','ARM64')),
    ADD COLUMN manifest_json bytea,
    ADD COLUMN expires_at timestamptz;

ALTER TABLE attempts
    ADD COLUMN migrated_from_device bigint REFERENCES devices(id);

CREATE SEQUENCE checkpoint_upload_ids MAXVALUE 999999999999999999;
CREATE SEQUENCE replay_evaluation_ids MAXVALUE 999999999999999999;

CREATE TABLE checkpoint_uploads (
    id bigint PRIMARY KEY DEFAULT nextval('checkpoint_upload_ids'),
    job bigint NOT NULL REFERENCES jobs(id),
    attempt bigint NOT NULL REFERENCES attempts(id),
    owner text NOT NULL,
    subject text NOT NULL,
    manifest_digest text NOT NULL CHECK (manifest_digest ~ '^[0-9a-f]{64}$'),
    manifest_size bigint NOT NULL CHECK (manifest_size BETWEEN 1 AND 1048576),
    segments_json bytea NOT NULL,
    total_bytes bigint NOT NULL CHECK (total_bytes >= 0),
    reused_blob_count integer NOT NULL DEFAULT 0 CHECK (reused_blob_count >= 0),
    reused_bytes bigint NOT NULL DEFAULT 0 CHECK (reused_bytes >= 0),
    reserved_bytes bigint NOT NULL CHECK (reserved_bytes >= 0),
    state text NOT NULL CHECK (state IN ('OPEN','COMMITTED','EXPIRED')),
    checkpoint_id bigint REFERENCES checkpoints(id),
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    UNIQUE(attempt, manifest_digest)
);

CREATE TABLE checkpoint_upload_blobs (
    upload_id bigint NOT NULL REFERENCES checkpoint_uploads(id) ON DELETE CASCADE,
    sha256 text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    size bigint NOT NULL CHECK (size >= 0),
    staging_key text NOT NULL UNIQUE CHECK (staging_key ~ '^[0-9a-f]{32}$'),
    confirmed_offset bigint NOT NULL DEFAULT 0 CHECK (confirmed_offset >= 0 AND confirmed_offset <= size),
    published boolean NOT NULL DEFAULT false,
    PRIMARY KEY (upload_id, sha256)
);

CREATE TABLE checkpoint_blobs (
    checkpoint_id bigint NOT NULL REFERENCES checkpoints(id) ON DELETE CASCADE,
    owner text NOT NULL,
    subject text NOT NULL,
    name text NOT NULL,
    kind text NOT NULL CHECK (kind IN ('MANIFEST','SEGMENT')),
    sha256 text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    size bigint NOT NULL CHECK (size >= 0),
    PRIMARY KEY (checkpoint_id, name),
    FOREIGN KEY (owner, subject, sha256) REFERENCES blobs(owner, subject, sha256)
);

CREATE TABLE replay_evaluations (
    id bigint PRIMARY KEY DEFAULT nextval('replay_evaluation_ids'),
    owner text NOT NULL,
    subject text NOT NULL,
    idempotency_key text NOT NULL,
    source_type text NOT NULL CHECK (source_type IN ('job','session','trace')),
    source_id text NOT NULL,
    trace_id text CHECK (trace_id IS NULL OR trace_id ~ '^tr_[0-9a-f]{16,32}$'),
    side_effects text NOT NULL CHECK (side_effects = 'disabled'),
    request_body bytea NOT NULL,
    request_fp bytea NOT NULL,
    policy_json jsonb NOT NULL DEFAULT '{}'::jsonb,
    total_checks integer NOT NULL CHECK (total_checks >= 0),
    passed integer NOT NULL CHECK (passed >= 0),
    failed integer NOT NULL CHECK (failed >= 0),
    report_json bytea NOT NULL CHECK (octet_length(report_json) <= 131072),
    created_at timestamptz NOT NULL,
    UNIQUE(owner, subject, idempotency_key)
);

CREATE INDEX idx_checkpoints_durable_expiry ON checkpoints(storage_mode, expires_at) WHERE storage_mode = 'DURABLE_CONTROLLER';
CREATE INDEX idx_checkpoint_uploads_expiry ON checkpoint_uploads(state, expires_at);
CREATE INDEX idx_checkpoint_blobs_owner_sha ON checkpoint_blobs(owner, subject, sha256);
CREATE INDEX idx_replay_evaluations_owner_created ON replay_evaluations(owner, created_at DESC, id DESC);
CREATE INDEX idx_replay_evaluations_owner_subject ON replay_evaluations(owner, subject, created_at DESC, id DESC);
