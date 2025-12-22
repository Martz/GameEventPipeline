CREATE DATABASE IF NOT EXISTS game_analytics;

CREATE TABLE IF NOT EXISTS game_analytics.session_analytics (
    session_id String,
    player_id String,
    server_id String,
    map_id String,
    started_at DateTime,
    duration_seconds UInt32,
    outcome String,
    kills UInt16,
    deaths UInt16,
    damage_dealt UInt32,
    damage_received UInt32,
    loot_collected UInt16,
    loot_value UInt32,
    zones_visited Array(String),
    weapons_used Array(String)
) ENGINE = MergeTree()
ORDER BY (started_at, player_id);

CREATE TABLE IF NOT EXISTS game_analytics.combat_events (
    event_id String,
    timestamp DateTime,
    server_id String,
    session_id String,
    player_id String,
    target_id String,
    event_type String,
    zone_id String,
    weapon String,
    damage UInt16,
    distance Float32
) ENGINE = MergeTree()
ORDER BY (timestamp, zone_id);

CREATE TABLE IF NOT EXISTS game_analytics.loot_events (
    event_id String,
    timestamp DateTime,
    server_id String,
    session_id String,
    player_id String,
    action String,
    item_id String,
    item_type String,
    rarity String,
    value UInt32,
    zone_id String
) ENGINE = MergeTree()
ORDER BY (timestamp, item_type);
