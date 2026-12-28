CREATE SEQUENCE upload_session_ids MAXVALUE 999999999999999999;
CREATE SEQUENCE snapshot_ids MAXVALUE 999999999999999999;
CREATE SEQUENCE artifact_ids MAXVALUE 999999999999999999;
CREATE SEQUENCE artifact_upload_ids MAXVALUE 999999999999999999;

CREATE TABLE blobs (
    owner text NOT NULL,
    subject text NOT NULL,
    sha256 text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    size bigint NOT NULL CHECK (size >= 0),
    storage_key text NOT NULL UNIQUE CHECK (storage_key ~ '^[0-9a-f]{32}$'),
    created_at timestamptz NOT NULL,
    PRIMARY KEY (owner, subject, sha256)
);

CREATE TABLE snapshots (
    id bigint PRIMARY KEY DEFAULT nextval('snapshot_ids'),
    owner text NOT NULL,
    subject text NOT NULL,
    manifest_version integer NOT NULL CHECK (manifest_version = 1),
    manifest_digest text NOT NULL CHECK (manifest_digest ~ '^[0-9a-f]{64}$'),
    manifest_json bytea NOT NULL,
    provenance_json bytea,
    file_count integer NOT NULL CHECK (file_count >= 0),
    total_bytes bigint NOT NULL CHECK (total_bytes >= 0),
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL
);

CREATE TABLE snapshot_blobs (
    snapshot_id bigint NOT NULL REFERENCES snapshots(id) ON DELETE CASCADE,
    owner text NOT NULL,
    subject text NOT NULL,
    sha256 text NOT NULL,
    PRIMARY KEY (snapshot_id, sha256),
    FOREIGN KEY (owner, subject, sha256) REFERENCES blobs(owner, subject, sha256)
);

CREATE TABLE upload_sessions (
    id bigint PRIMARY KEY DEFAULT nextval('upload_session_ids'),
    owner text NOT NULL,
    subject text NOT NULL,
    idempotency_key text NOT NULL,
    manifest_version integer NOT NULL CHECK (manifest_version = 1),
    manifest_digest text NOT NULL CHECK (manifest_digest ~ '^[0-9a-f]{64}$'),
    manifest_json bytea NOT NULL,
    provenance_json bytea,
    file_count integer NOT NULL CHECK (file_count >= 0),
    total_bytes bigint NOT NULL CHECK (total_bytes >= 0),
    reused_blob_count integer NOT NULL DEFAULT 0 CHECK (reused_blob_count >= 0),
    reused_bytes bigint NOT NULL DEFAULT 0 CHECK (reused_bytes >= 0),
    reserved_bytes bigint NOT NULL CHECK (reserved_bytes >= 0),
    state text NOT NULL CHECK (state IN ('OPEN','COMMITTED','CANCELLED','EXPIRED')),
    snapshot_id bigint REFERENCES snapshots(id),
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    UNIQUE(owner, subject, idempotency_key)
);

CREATE TABLE upload_session_blobs (
    session_id bigint NOT NULL REFERENCES upload_sessions(id) ON DELETE CASCADE,
    sha256 text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    size bigint NOT NULL CHECK (size >= 0),
    staging_key text NOT NULL UNIQUE CHECK (staging_key ~ '^[0-9a-f]{32}$'),
    confirmed_offset bigint NOT NULL DEFAULT 0 CHECK (confirmed_offset >= 0 AND confirmed_offset <= size),
    published boolean NOT NULL DEFAULT false,
    PRIMARY KEY (session_id, sha256)
);

CREATE TABLE artifacts (
    id bigint PRIMARY KEY DEFAULT nextval('artifact_ids'),
    job bigint NOT NULL REFERENCES jobs(id),
    attempt bigint NOT NULL REFERENCES attempts(id),
    owner text NOT NULL,
    subject text NOT NULL,
    name text NOT NULL,
    media_type text NOT NULL,
    size bigint NOT NULL CHECK (size >= 0),
    sha256 text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    storage_key text NOT NULL CHECK (storage_key ~ '^[0-9a-f]{32}$'),
    committed boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    UNIQUE(attempt, name),
    FOREIGN KEY (owner, subject, sha256) REFERENCES blobs(owner, subject, sha256)
);

CREATE TABLE artifact_uploads (
    id bigint PRIMARY KEY DEFAULT nextval('artifact_upload_ids'),
    job bigint NOT NULL REFERENCES jobs(id),
    attempt bigint NOT NULL REFERENCES attempts(id),
    owner text NOT NULL,
    subject text NOT NULL,
    name text NOT NULL,
    media_type text NOT NULL,
    size bigint NOT NULL CHECK (size >= 0),
    sha256 text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    staging_key text NOT NULL UNIQUE CHECK (staging_key ~ '^[0-9a-f]{32}$'),
    confirmed_offset bigint NOT NULL DEFAULT 0 CHECK (confirmed_offset >= 0 AND confirmed_offset <= size),
    state text NOT NULL CHECK (state IN ('OPEN','STAGED','COMMITTED','EXPIRED')),
    artifact_id bigint REFERENCES artifacts(id),
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    UNIQUE(attempt, name)
);

ALTER TABLE jobs ADD COLUMN snapshot_id bigint REFERENCES snapshots(id);
ALTER TABLE jobs ADD COLUMN staging_failures integer NOT NULL DEFAULT 0 CHECK (staging_failures BETWEEN 0 AND 10);
ALTER TABLE jobs ADD COLUMN failure_detail text;

CREATE TABLE audit_events (
    id bigserial PRIMARY KEY,
    occurred_at timestamptz NOT NULL,
    actor_type text NOT NULL,
    owner text NOT NULL,
    subject text NOT NULL,
    action text NOT NULL,
    resource_id text NOT NULL,
    outcome text NOT NULL,
    detail text
);

CREATE INDEX idx_snapshots_owner_subject ON snapshots(owner, subject, expires_at);
CREATE INDEX idx_artifacts_job_attempt ON artifacts(job, attempt, id);
CREATE INDEX idx_upload_sessions_expiry ON upload_sessions(state, expires_at);
CREATE INDEX idx_artifact_uploads_expiry ON artifact_uploads(state, expires_at);
