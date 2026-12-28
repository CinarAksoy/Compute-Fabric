ALTER TABLE jobs DROP CONSTRAINT jobs_state_check;
ALTER TABLE jobs ADD CONSTRAINT jobs_state_check CHECK (state IN ('QUEUED','LEASED','RUNNING','CHECKPOINTING','PAUSED','SUCCEEDED','FAILED','LOST'));

ALTER TABLE attempts DROP CONSTRAINT attempts_state_check;
ALTER TABLE attempts ADD CONSTRAINT attempts_state_check CHECK (state IN ('OFFERED','RUNNING','CHECKPOINTING','CHECKPOINTED','DECLINED','EXPIRED','SUCCEEDED','FAILED','LOST'));

DROP INDEX live_job;
DROP INDEX live_device;
CREATE UNIQUE INDEX live_job ON attempts(job) WHERE state IN ('OFFERED','RUNNING','CHECKPOINTING');
CREATE UNIQUE INDEX live_device ON attempts(device) WHERE state IN ('OFFERED','RUNNING','CHECKPOINTING');

CREATE SEQUENCE checkpoint_ids MAXVALUE 999999999999999999;
CREATE TABLE checkpoints (
    id bigint PRIMARY KEY DEFAULT nextval('checkpoint_ids'),
    job bigint NOT NULL REFERENCES jobs(id),
    attempt bigint NOT NULL REFERENCES attempts(id),
    device bigint NOT NULL REFERENCES devices(id),
    generation integer NOT NULL CHECK (generation BETWEEN 1 AND 20),
    format_version integer NOT NULL CHECK (format_version = 1),
    runtime_version integer NOT NULL CHECK (runtime_version = 1),
    processed_records bigint NOT NULL CHECK (processed_records >= 0),
    total_records bigint NOT NULL CHECK (total_records >= 1),
    input_digest text NOT NULL CHECK (input_digest ~ '^[0-9a-f]{64}$'),
    manifest_digest text NOT NULL CHECK (manifest_digest ~ '^[0-9a-f]{64}$'),
    segment_count integer NOT NULL CHECK (segment_count >= 0),
    total_bytes bigint NOT NULL CHECK (total_bytes >= 0),
    pause_reason text NOT NULL CHECK (pause_reason IN ('OWNER_ACTIVITY','MANUAL')),
    created_at timestamptz NOT NULL,
    UNIQUE(job, generation),
    UNIQUE(job, attempt),
    UNIQUE(job, id)
);

ALTER TABLE jobs ADD COLUMN current_checkpoint bigint;
ALTER TABLE jobs ADD COLUMN pause_reason text CHECK (pause_reason IS NULL OR pause_reason IN ('OWNER_ACTIVITY','MANUAL'));
ALTER TABLE jobs ADD COLUMN pause_requested boolean NOT NULL DEFAULT false;
ALTER TABLE jobs ADD COLUMN pause_requested_attempt bigint;
ALTER TABLE jobs ADD COLUMN pause_count integer NOT NULL DEFAULT 0 CHECK (pause_count BETWEEN 0 AND 20);
ALTER TABLE jobs ADD COLUMN zero_progress_pauses integer NOT NULL DEFAULT 0 CHECK (zero_progress_pauses BETWEEN 0 AND 2);
ALTER TABLE jobs ADD COLUMN unavailable_reason text;
ALTER TABLE jobs ADD FOREIGN KEY (id, current_checkpoint) REFERENCES checkpoints(job, id);

ALTER TABLE attempts ADD COLUMN resume_checkpoint bigint;
ALTER TABLE attempts ADD COLUMN committed_checkpoint bigint;
ALTER TABLE attempts ADD COLUMN pause_reason text CHECK (pause_reason IS NULL OR pause_reason IN ('OWNER_ACTIVITY','MANUAL'));
ALTER TABLE attempts ADD COLUMN checkpoint_payload bytea;
ALTER TABLE attempts ADD COLUMN decline_detail text;
ALTER TABLE attempts ADD FOREIGN KEY (job, resume_checkpoint) REFERENCES checkpoints(job, id);
ALTER TABLE attempts ADD FOREIGN KEY (job, committed_checkpoint) REFERENCES checkpoints(job, id);

CREATE TABLE job_controls (
    owner text NOT NULL,
    subject text NOT NULL,
    job bigint NOT NULL REFERENCES jobs(id),
    operation text NOT NULL CHECK (operation IN ('PAUSE','RESUME')),
    idempotency_key text NOT NULL,
    request_body bytea NOT NULL,
    response_body bytea NOT NULL,
    PRIMARY KEY (owner, subject, job, operation, idempotency_key)
);
