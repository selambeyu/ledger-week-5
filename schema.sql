-- Enable UUID generation
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- Stores the current version of each event stream (aggregate).
-- This is crucial for optimistic concurrency control.
CREATE TABLE IF NOT EXISTS event_streams (
    stream_id UUID PRIMARY KEY,
    current_version INT NOT NULL DEFAULT 0
);

-- The append-only log of all events.
-- global_position provides a total ordering for all events in the system.
CREATE TABLE IF NOT EXISTS events (
    global_position BIGSERIAL PRIMARY KEY,
    stream_id UUID NOT NULL,
    stream_position INT NOT NULL,
    event_type TEXT NOT NULL,
    data JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT (now()),
    CONSTRAINT fk_stream
        FOREIGN KEY(stream_id)
        REFERENCES event_streams(stream_id),
    -- Each event in a stream must have a unique position.
    CONSTRAINT unique_stream_position
        UNIQUE (stream_id, stream_position)
);

-- Tracks the progress of each projection.
-- This allows projections to resume from where they left off.
CREATE TABLE IF NOT EXISTS projection_checkpoints (
    projection_name TEXT PRIMARY KEY,
    last_processed_position BIGINT NOT NULL DEFAULT 0
);

-- Table for the transactional outbox pattern
CREATE TABLE IF NOT EXISTS outbox (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    topic TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT (now()),
    processed_at TIMESTAMPTZ NULL
);
CREATE INDEX IF NOT EXISTS idx_outbox_unprocessed ON outbox (created_at) WHERE processed_at IS NULL;


-- Example read-model table for our projection.
CREATE TABLE IF NOT EXISTS application_summaries (
    application_id UUID PRIMARY KEY,
    status TEXT NOT NULL,
    submission_count INT NOT NULL DEFAULT 0,
    last_updated_at TIMESTAMPTZ
);
