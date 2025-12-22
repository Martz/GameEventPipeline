-- Enable TimescaleDB extension
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- Raw event log
CREATE TABLE game_events (
    event_id UUID NOT NULL,
    event_type TEXT NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    server_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    player_id TEXT NOT NULL,
    payload JSONB,
    metadata JSONB,
    PRIMARY KEY (event_id, timestamp)
);

-- Convert to hypertable
SELECT create_hypertable('game_events', 'timestamp');

-- Indexes for common query patterns
CREATE INDEX idx_events_player ON game_events (player_id, timestamp DESC);
CREATE INDEX idx_events_session ON game_events (session_id, timestamp);
CREATE INDEX idx_events_type ON game_events (event_type, timestamp DESC);

-- Player sessions table
CREATE TABLE player_sessions (
    session_id TEXT PRIMARY KEY,
    player_id TEXT NOT NULL,
    server_id TEXT NOT NULL,
    map_id TEXT,
    started_at TIMESTAMPTZ,
    ended_at TIMESTAMPTZ,
    outcome TEXT,
    total_loot_value INTEGER DEFAULT 0,
    kills INTEGER DEFAULT 0,
    deaths INTEGER DEFAULT 0
);

CREATE INDEX idx_sessions_player ON player_sessions (player_id, started_at DESC);
