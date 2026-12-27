CREATE SEQUENCE job_ids MAXVALUE 999999999999999999;
CREATE SEQUENCE worker_ids MAXVALUE 999999999999999999;
CREATE SEQUENCE attempt_ids MAXVALUE 999999999999999999;
CREATE TABLE jobs (
    id bigint PRIMARY KEY DEFAULT nextval('job_ids'),
    owner text NOT NULL, subject text NOT NULL, submission_key text NOT NULL,
    spec bytea NOT NULL, fingerprint bytea NOT NULL,
    state text NOT NULL DEFAULT 'QUEUED' CHECK (state IN ('QUEUED','LEASED','RUNNING','SUCCEEDED','FAILED','LOST')),
    used integer NOT NULL DEFAULT 0 CHECK(used BETWEEN 0 AND 3),
    latest bigint, fence bigint NOT NULL DEFAULT 0 CHECK(fence BETWEEN 0 AND 999999999999999999),
    UNIQUE(owner, subject, submission_key)
);
CREATE TABLE devices (
    id bigint PRIMARY KEY DEFAULT nextval('worker_ids'),
    owner text NOT NULL, name text NOT NULL, fingerprint bytea NOT NULL UNIQUE,
    expires timestamptz NOT NULL, revoked boolean NOT NULL DEFAULT false,
    heartbeat timestamptz, availability text NOT NULL DEFAULT 'UNKNOWN', capabilities bytea
);
CREATE TABLE enrollment_tokens (
    digest bytea PRIMARY KEY, owner text NOT NULL, expires timestamptz NOT NULL,
    revoked boolean NOT NULL DEFAULT false, device bigint REFERENCES devices(id)
);
CREATE TABLE attempts (
    id bigint PRIMARY KEY DEFAULT nextval('attempt_ids'),
    job bigint NOT NULL REFERENCES jobs(id), device bigint NOT NULL REFERENCES devices(id),
    fence bigint NOT NULL CHECK(fence BETWEEN 1 AND 999999999999999999),
    state text NOT NULL CHECK(state IN ('OFFERED','RUNNING','DECLINED','EXPIRED','SUCCEEDED','FAILED','LOST')),
    expires timestamptz NOT NULL, renewal bigint NOT NULL DEFAULT 0 CHECK(renewal BETWEEN 0 AND 4294967295),
    decline integer, result bytea, ack_job text,
    UNIQUE(job, fence), UNIQUE(job, id)
);
ALTER TABLE jobs ADD FOREIGN KEY (id, latest) REFERENCES attempts(job, id);
CREATE UNIQUE INDEX live_job ON attempts(job) WHERE state IN ('OFFERED','RUNNING');
CREATE UNIQUE INDEX live_device ON attempts(device) WHERE state IN ('OFFERED','RUNNING');
