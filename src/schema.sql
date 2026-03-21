CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS events (
    event_id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    stream_id        TEXT NOT NULL,
    stream_position  BIGINT NOT NULL,
    global_position  BIGINT GENERATED ALWAYS AS IDENTITY,
    event_type       TEXT NOT NULL,
    event_version    SMALLINT NOT NULL DEFAULT 1,
    payload          JSONB NOT NULL,
    metadata         JSONB NOT NULL DEFAULT '{}'::jsonb,
    recorded_at      TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT uq_stream_position UNIQUE (stream_id, stream_position)
);

CREATE INDEX IF NOT EXISTS idx_events_stream_id ON events (stream_id, stream_position);
CREATE INDEX IF NOT EXISTS idx_events_global_pos ON events (global_position);
CREATE INDEX IF NOT EXISTS idx_events_type ON events (event_type);
CREATE INDEX IF NOT EXISTS idx_events_recorded ON events (recorded_at);

CREATE TABLE IF NOT EXISTS event_streams (
    stream_id        TEXT PRIMARY KEY,
    aggregate_type   TEXT NOT NULL,
    current_version  BIGINT NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    archived_at      TIMESTAMPTZ,
    metadata         JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE IF NOT EXISTS projection_checkpoints (
    projection_name  TEXT PRIMARY KEY,
    last_position    BIGINT NOT NULL DEFAULT 0,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS outbox (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id         UUID NOT NULL REFERENCES events(event_id),
    destination      TEXT NOT NULL,
    payload          JSONB NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at     TIMESTAMPTZ,
    attempts         SMALLINT NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_outbox_unpublished ON outbox (created_at) WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS application_summary (
    application_id           TEXT PRIMARY KEY,
    state                    TEXT NOT NULL,
    applicant_id             TEXT,
    requested_amount_usd     NUMERIC,
    approved_amount_usd      NUMERIC,
    risk_tier                TEXT,
    fraud_score              DOUBLE PRECISION,
    compliance_status        TEXT,
    decision                 TEXT,
    agent_sessions_completed TEXT[] NOT NULL DEFAULT '{}',
    last_event_type          TEXT,
    last_event_at            TIMESTAMPTZ,
    human_reviewer_id        TEXT,
    final_decision_at        TIMESTAMPTZ,
    updated_at               TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS agent_performance_ledger (
    agent_id              TEXT NOT NULL,
    model_version         TEXT NOT NULL,
    analyses_completed    BIGINT NOT NULL DEFAULT 0,
    decisions_generated   BIGINT NOT NULL DEFAULT 0,
    sum_confidence        DOUBLE PRECISION NOT NULL DEFAULT 0,
    sum_duration_ms       BIGINT NOT NULL DEFAULT 0,
    confidence_count      BIGINT NOT NULL DEFAULT 0,
    duration_count        BIGINT NOT NULL DEFAULT 0,
    approve_count         BIGINT NOT NULL DEFAULT 0,
    decline_count         BIGINT NOT NULL DEFAULT 0,
    refer_count           BIGINT NOT NULL DEFAULT 0,
    override_count        BIGINT NOT NULL DEFAULT 0,
    decision_count        BIGINT NOT NULL DEFAULT 0,
    first_seen_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_seen_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (agent_id, model_version)
);

CREATE TABLE IF NOT EXISTS compliance_audit_current (
    application_id      TEXT PRIMARY KEY,
    regulation_version  TEXT,
    checks_required     TEXT[] NOT NULL DEFAULT '{}',
    passed_rules        JSONB NOT NULL DEFAULT '[]'::jsonb,
    failed_rules        JSONB NOT NULL DEFAULT '[]'::jsonb,
    status              TEXT NOT NULL DEFAULT 'PENDING',
    last_global_position BIGINT NOT NULL DEFAULT 0,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS compliance_audit_snapshots (
    application_id   TEXT NOT NULL,
    effective_at     TIMESTAMPTZ NOT NULL,
    global_position  BIGINT NOT NULL,
    state            JSONB NOT NULL,
    PRIMARY KEY (application_id, global_position)
);

CREATE INDEX IF NOT EXISTS idx_compliance_snapshots_app_time
    ON compliance_audit_snapshots (application_id, effective_at DESC);

CREATE TABLE IF NOT EXISTS application_orchestrator (
    application_id         TEXT PRIMARY KEY,
    orchestrator_agent_id  TEXT NOT NULL,
    model_version          TEXT NOT NULL,
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE projection_checkpoints
    ADD COLUMN IF NOT EXISTS last_event_recorded_at TIMESTAMPTZ;

ALTER TABLE agent_performance_ledger ADD COLUMN IF NOT EXISTS avg_confidence_score DOUBLE PRECISION NOT NULL DEFAULT 0;
ALTER TABLE agent_performance_ledger ADD COLUMN IF NOT EXISTS avg_duration_ms DOUBLE PRECISION NOT NULL DEFAULT 0;
ALTER TABLE agent_performance_ledger ADD COLUMN IF NOT EXISTS approve_rate DOUBLE PRECISION NOT NULL DEFAULT 0;
ALTER TABLE agent_performance_ledger ADD COLUMN IF NOT EXISTS decline_rate DOUBLE PRECISION NOT NULL DEFAULT 0;
ALTER TABLE agent_performance_ledger ADD COLUMN IF NOT EXISTS refer_rate DOUBLE PRECISION NOT NULL DEFAULT 0;
ALTER TABLE agent_performance_ledger ADD COLUMN IF NOT EXISTS human_override_rate DOUBLE PRECISION NOT NULL DEFAULT 0;
ALTER TABLE agent_performance_ledger ADD COLUMN IF NOT EXISTS human_override_count BIGINT NOT NULL DEFAULT 0;
