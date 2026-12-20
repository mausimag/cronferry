CREATE TABLE scheduler_state (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    version BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0)
);

INSERT INTO scheduler_state (id, version) VALUES (1, 0);

CREATE TABLE jobs (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL,
    description TEXT,
    owner TEXT,
    schedule TEXT NOT NULL,
    timezone TEXT NOT NULL DEFAULT 'UTC',
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    url TEXT NOT NULL,
    method TEXT NOT NULL DEFAULT 'POST',
    headers JSONB NOT NULL DEFAULT '{}'::jsonb,
    query_params JSONB NOT NULL DEFAULT '{}'::jsonb,
    body JSONB,
    timeout_seconds INTEGER NOT NULL DEFAULT 30 CHECK (timeout_seconds > 0),
    max_attempts INTEGER NOT NULL DEFAULT 1 CHECK (max_attempts > 0),
    retry_backoff_seconds INTEGER NOT NULL DEFAULT 30 CHECK (retry_backoff_seconds >= 0),
    version BIGINT NOT NULL DEFAULT 1 CHECK (version > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    deleted_at TIMESTAMPTZ,
    CONSTRAINT jobs_name_format_check CHECK (name ~ '^[a-z0-9][a-z0-9_-]{0,62}$')
);

CREATE UNIQUE INDEX idx_jobs_active_name
    ON jobs (name)
    WHERE deleted_at IS NULL;

CREATE TABLE job_executions (
    id UUID PRIMARY KEY,
    job_id UUID NOT NULL REFERENCES jobs(id),
    job_version BIGINT NOT NULL,
    scheduled_at TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL CHECK (status IN (
        'pending', 'running', 'retry_pending', 'succeeded', 'failed', 'interrupted', 'unknown'
    )),
    worker_id UUID,
    claim_token UUID,
    attempt INTEGER NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    next_attempt_at TIMESTAMPTZ,
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    heartbeat_at TIMESTAMPTZ,
    lease_until TIMESTAMPTZ,
    duration_ms BIGINT CHECK (duration_ms >= 0),
    http_status_code SMALLINT,
    error_code TEXT,
    error_message TEXT,
    termination_reason TEXT,
    response_body TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    request_config JSONB NOT NULL,
    trigger_kind TEXT NOT NULL DEFAULT 'scheduled'
        CHECK (trigger_kind IN ('scheduled', 'manual'))
);

CREATE UNIQUE INDEX idx_executions_scheduled_unique
    ON job_executions (job_id, scheduled_at)
    WHERE trigger_kind = 'scheduled';

CREATE INDEX idx_executions_pending
    ON job_executions (next_attempt_at)
    WHERE status IN ('pending', 'retry_pending');

CREATE INDEX idx_executions_lease
    ON job_executions (lease_until)
    WHERE status = 'running';

CREATE INDEX idx_executions_job_history
    ON job_executions (job_id, scheduled_at DESC, id DESC);

CREATE TABLE execution_attempts (
    execution_id UUID NOT NULL REFERENCES job_executions(id),
    attempt INTEGER NOT NULL CHECK (attempt > 0),
    status TEXT NOT NULL,
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    duration_ms BIGINT,
    http_status_code SMALLINT,
    error_code TEXT,
    termination_reason TEXT,
    PRIMARY KEY (execution_id, attempt)
);

CREATE FUNCTION record_execution_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.status = 'running' AND NEW.status <> 'running' THEN
        INSERT INTO execution_attempts (
            execution_id, attempt, status, started_at, duration_ms,
            http_status_code, error_code, termination_reason
        )
        VALUES (
            NEW.id, OLD.attempt, NEW.status, OLD.started_at, NEW.duration_ms,
            NEW.http_status_code, NEW.error_code, NEW.termination_reason
        )
        ON CONFLICT (execution_id, attempt) DO NOTHING;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER record_execution_attempt_trigger AFTER UPDATE ON job_executions
FOR EACH ROW EXECUTE FUNCTION record_execution_attempt();

CREATE TABLE scheduler_nodes (
    id UUID PRIMARY KEY,
    hostname TEXT,
    ip_address INET,
    http_port INTEGER CHECK (http_port BETWEEN 1 AND 65535),
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    lease_until TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_scheduler_nodes_lease_until
    ON scheduler_nodes (lease_until);

CREATE TABLE scheduler_leader (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    node_id UUID,
    epoch BIGINT NOT NULL DEFAULT 0 CHECK (epoch >= 0),
    promoted_at TIMESTAMPTZ NOT NULL DEFAULT 'epoch',
    lease_until TIMESTAMPTZ NOT NULL DEFAULT 'epoch'
);

INSERT INTO scheduler_leader (id) VALUES (1);
