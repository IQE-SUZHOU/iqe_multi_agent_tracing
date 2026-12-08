CREATE SEQUENCE IF NOT EXISTS c6_dispatch_seq;

CREATE TABLE IF NOT EXISTS trace_steps (
    id bigserial PRIMARY KEY,
    task_id text NOT NULL,
    sub_task_id text,
    step_id text NOT NULL,
    attempt integer NOT NULL,
    dispatch_seq bigint,
    stage text,
    action text,
    status text NOT NULL DEFAULT 'dispatched',
    dispatched_at timestamptz,
    started_at timestamptz,
    finished_at timestamptz,
    duration_ms integer,
    first_event_id bigint,
    last_event_id bigint,
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE NULLS NOT DISTINCT (task_id, sub_task_id, step_id, attempt)
);

CREATE TABLE IF NOT EXISTS trace_events (
    id bigserial PRIMARY KEY,
    task_id text NOT NULL,
    sub_task_id text,
    step_attempt_id bigint REFERENCES trace_steps(id) ON DELETE CASCADE,
    source text NOT NULL,
    channel text NOT NULL,
    stage text,
    action text,
    step_id text,
    attempt integer,
    kind text NOT NULL,
    dispatch_seq bigint,
    observed_dispatch_seq bigint,
    agent_seq bigint,
    msg_id text,
    status text,
    duration_ms integer,
    ts_agent timestamptz,
    ts_ingest timestamptz NOT NULL DEFAULT now(),
    content_ref text,
    content_len integer,
    summary text,
    attrs jsonb NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE IF NOT EXISTS trace_contents (
    content_id text PRIMARY KEY,
    task_id text NOT NULL,
    sub_task_id text,
    step_id text,
    attempt integer,
    kind text NOT NULL,
    media_type text NOT NULL,
    sha256 text NOT NULL,
    size_bytes bigint NOT NULL,
    body bytea NOT NULL,
    ts_ingest timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS trace_dedupe (
    dedupe_key text PRIMARY KEY,
    event_id bigint REFERENCES trace_events(id) ON DELETE CASCADE,
    ts_ingest timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS trace_quarantine (
    id bigserial PRIMARY KEY,
    channel text NOT NULL,
    routing_key text,
    msg_id text,
    error text NOT NULL,
    payload jsonb,
    ts_ingest timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_steps_task_order
    ON trace_steps (task_id, dispatch_seq, id);
CREATE INDEX IF NOT EXISTS ix_steps_subtask_order
    ON trace_steps (task_id, sub_task_id, dispatch_seq, id);
CREATE INDEX IF NOT EXISTS ix_events_task_order
    ON trace_events (task_id, observed_dispatch_seq, id);
CREATE INDEX IF NOT EXISTS ix_events_step_order
    ON trace_events (step_attempt_id, agent_seq, id);
CREATE INDEX IF NOT EXISTS ix_contents_task
    ON trace_contents (task_id, sub_task_id, step_id, attempt);
