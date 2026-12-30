CREATE SEQUENCE service_ids MAXVALUE 999999999999999999;
CREATE SEQUENCE service_instance_ids MAXVALUE 999999999999999999;

CREATE TABLE services (
    id bigint PRIMARY KEY DEFAULT nextval('service_ids'),
    owner text NOT NULL,
    subject text NOT NULL,
    idempotency_key text NOT NULL,
    alias text NOT NULL CHECK (alias ~ '^[a-z0-9][a-z0-9._-]{0,63}$'),
    profile_id text NOT NULL,
    profile_version integer NOT NULL CHECK (profile_version >= 1),
    profile_revision text NOT NULL CHECK (profile_revision ~ '^[0-9a-f]{64}$'),
    target_device_id bigint REFERENCES devices(id),
    desired_state text NOT NULL CHECK (desired_state IN ('RUNNING','STOPPED')),
    cpu_cores integer NOT NULL CHECK (cpu_cores BETWEEN 1 AND 64),
    memory_mib integer NOT NULL CHECK (memory_mib BETWEEN 32 AND 1048576),
    restart_policy text NOT NULL CHECK (restart_policy IN ('never','on-failure','always')),
    endpoint_port integer NOT NULL CHECK (endpoint_port BETWEEN 1024 AND 65535),
    health_path text NOT NULL,
    auth_required boolean NOT NULL DEFAULT false,
    request_body bytea NOT NULL,
    request_fp bytea NOT NULL,
    trace_id text CHECK (trace_id IS NULL OR trace_id ~ '^tr_[0-9a-f]{16,32}$'),
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    UNIQUE(owner, subject, idempotency_key),
    UNIQUE(owner, alias)
);

CREATE INDEX idx_services_owner_state ON services(owner, desired_state, id);

CREATE TABLE service_instances (
    id bigint PRIMARY KEY DEFAULT nextval('service_instance_ids'),
    service_id bigint NOT NULL REFERENCES services(id),
    device_id bigint NOT NULL REFERENCES devices(id),
    generation bigint NOT NULL CHECK (generation BETWEEN 1 AND 999999999999999999),
    state text NOT NULL CHECK (state IN ('PENDING','STARTING','HEALTHY','UNHEALTHY','CRASH_LOOP_BACKOFF','STOPPING','STOPPED','LOST')),
    host_port integer NOT NULL CHECK (host_port BETWEEN 1024 AND 65535),
    reserved_cpu_cores integer NOT NULL CHECK (reserved_cpu_cores BETWEEN 1 AND 64),
    reserved_memory_mib integer NOT NULL CHECK (reserved_memory_mib BETWEEN 32 AND 1048576),
    image_digest text NOT NULL CHECK (image_digest ~ '^sha256:[0-9a-f]{64}$'),
    restart_count integer NOT NULL DEFAULT 0 CHECK (restart_count >= 0),
    consecutive_failures integer NOT NULL DEFAULT 0 CHECK (consecutive_failures >= 0),
    last_health_at timestamptz,
    last_probe_status integer,
    last_probe_ms integer,
    last_diagnostic text,
    last_reported_at timestamptz,
    dispatched_at timestamptz,
    backoff_until timestamptz,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    stopped_at timestamptz,
    UNIQUE(service_id, generation)
);

CREATE UNIQUE INDEX idx_service_instances_live_service ON service_instances(service_id)
    WHERE state IN ('PENDING','STARTING','HEALTHY','UNHEALTHY','CRASH_LOOP_BACKOFF','STOPPING');
CREATE UNIQUE INDEX idx_service_instances_live_port ON service_instances(device_id, host_port)
    WHERE state IN ('PENDING','STARTING','HEALTHY','UNHEALTHY','CRASH_LOOP_BACKOFF','STOPPING');
CREATE INDEX idx_service_instances_device_active ON service_instances(device_id, state);
CREATE INDEX idx_service_instances_service_latest ON service_instances(service_id, generation DESC, id DESC);

CREATE TABLE service_health_events (
    id bigserial PRIMARY KEY,
    service_id bigint NOT NULL REFERENCES services(id),
    instance_id bigint REFERENCES service_instances(id),
    device_id bigint REFERENCES devices(id),
    event_type text NOT NULL,
    prev_state text,
    new_state text NOT NULL,
    restart_count integer NOT NULL DEFAULT 0 CHECK (restart_count >= 0),
    probe_status integer,
    probe_ms integer,
    diagnostic text,
    trace_id text CHECK (trace_id IS NULL OR trace_id ~ '^tr_[0-9a-f]{16,32}$'),
    occurred_at timestamptz NOT NULL
);

CREATE INDEX idx_service_health_events_service ON service_health_events(service_id, occurred_at DESC, id DESC);
CREATE INDEX idx_service_health_events_occurred ON service_health_events(occurred_at);

CREATE TABLE service_controls (
    owner text NOT NULL,
    subject text NOT NULL,
    service_id bigint NOT NULL REFERENCES services(id),
    operation text NOT NULL CHECK (operation IN ('START','STOP')),
    idempotency_key text NOT NULL,
    request_body bytea NOT NULL,
    response_body bytea NOT NULL,
    created_at timestamptz NOT NULL,
    PRIMARY KEY(owner, subject, service_id, operation, idempotency_key)
);
