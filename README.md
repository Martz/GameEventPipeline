# Game Event Pipeline

A proof of concept for learning about specialised databases through a practical game analytics example. This project demonstrates when and why you'd choose different database technologies for different query patterns.

## What You'll Learn

| Database | Strength | Example Use Case |
|----------|----------|------------------|
| **Redis Streams** | Real time message queuing | Event ingestion, pub/sub patterns |
| **TimescaleDB** | Time series queries on structured data | "What happened in my last session?" |
| **ClickHouse** | Fast aggregations over billions of rows | "Which map has highest extraction rate?" |
| **Qdrant** | Similarity search with vectors | "Find players with similar playstyle" |

## Architecture Overview

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────────────┐
│  Game Emulator  │────▶│  Redis Streams  │────▶│   Ingestion Service     │
│  (event source) │     │  (message bus)  │     │   (consumer + router)   │
└─────────────────┘     └─────────────────┘     └───────────┬─────────────┘
                                                            │
                        ┌───────────────────────────────────┼───────────────┐
                        ▼                                   ▼               ▼
               ┌─────────────────┐              ┌───────────────┐  ┌─────────────┐
               │   TimescaleDB   │              │   ClickHouse  │  │   Qdrant    │
               │ (all events)    │              │  (aggregates) │  │ (vectors)   │
               └─────────────────┘              └───────────────┘  └─────────────┘
                        │                                │                 │
                        └────────────────────────────────┴─────────────────┘
                                                │
                                       ┌─────────────────┐
                                       │  Query Service  │
                                       │   (REST API)    │
                                       └─────────────────┘
```

### Data Flow

1. **Game Emulator** generates realistic game events (player movement, combat, loot)
2. **Redis Streams** provides durable message queue with consumer groups
3. **Ingestion Service** reads events and fans out to all three databases:
   - Every event → TimescaleDB (complete history)
   - Combat/loot/session events → ClickHouse (analytics)
   - Session end events → Qdrant (behaviour vectors)
4. **Query Service** exposes REST endpoints for each database

## Quick Start

### Prerequisites

- Node.js 20+
- Docker and Docker Compose
- pnpm (`npm install -g pnpm`)

### 1. Start Infrastructure

```bash
pnpm infra:up
```

This starts all four databases. Wait for health checks to pass:

```bash
docker compose ps
```

### 2. Build All Packages

```bash
pnpm install
pnpm build
```

### 3. Run the Pipeline

Open three terminals:

```bash
# Terminal 1: Start ingestion service (consumes events, writes to databases)
pnpm ingestion

# Terminal 2: Start game emulator (generates events)
pnpm emulator

# Terminal 3: Start query service (REST API)
pnpm query
```

### 4. Explore the Data

Open http://localhost:3000 to see all available API endpoints.

#### Example Queries

```bash
# TimescaleDB: Recent events across all players
curl http://localhost:3000/api/timescale/events/recent

# ClickHouse: Map extraction rates
curl http://localhost:3000/api/clickhouse/analytics/maps

# ClickHouse: Combat hot zones
curl http://localhost:3000/api/clickhouse/analytics/hot-zones

# Qdrant: Collection statistics
curl http://localhost:3000/api/qdrant/similarity/stats
```

## Project Structure

```
game-event-pipeline/
├── docker-compose.yml              # Database infrastructure
├── docker/
│   ├── timescale/init.sql          # TimescaleDB schema
│   └── clickhouse/init.sql         # ClickHouse schema
├── packages/
│   ├── common/                     # Shared types and utilities
│   │   └── src/
│   │       ├── types/              # Event type definitions
│   │       ├── broker/             # Redis Streams abstraction
│   │       └── utils/              # UUID, random helpers
│   ├── game-emulator/              # Generates realistic game events
│   │   └── src/
│   │       ├── state/              # Player and world state
│   │       ├── events/             # Event factory
│   │       └── emulator.ts         # Core simulation loop
│   ├── ingestion-service/          # Routes events to databases
│   │   └── src/
│   │       ├── clients/            # Database clients
│   │       └── ingestion.ts        # Fan-out logic
│   └── query-service/              # REST API for queries
│       └── src/
│           └── routes/             # Per-database route handlers
└── docs/
    └── plans/                      # Design and implementation docs
```

## Database Comparison

### TimescaleDB (PostgreSQL + Hypertables)

**Best for:** Player-centric queries, session history, time-windowed aggregations

**Schema approach:** Store complete events with JSONB payloads, partition by time

**Key features used:**
- Hypertables for automatic time partitioning
- `time_bucket()` for time-series aggregations
- Standard SQL with PostgreSQL extensions

**Example queries:**
```sql
-- Player's session history
SELECT * FROM game_events
WHERE player_id = $1
ORDER BY timestamp DESC LIMIT 100;

-- K/D ratio over time
SELECT
  time_bucket('1 day', timestamp) AS day,
  COUNT(*) FILTER (WHERE event_type = 'player.combat.kill') AS kills,
  COUNT(*) FILTER (WHERE event_type = 'player.combat.death') AS deaths
FROM game_events
WHERE player_id = $1
GROUP BY day;
```

### ClickHouse (Columnar Analytics)

**Best for:** Aggregate queries, percentiles, cross-player analytics

**Schema approach:** Denormalised tables optimised for specific query patterns

**Key features used:**
- MergeTree engine for fast insertions
- Columnar storage for efficient aggregations
- Array columns for multi-valued attributes
- `quantile()` functions for percentile calculations

**Example queries:**
```sql
-- Map extraction rates
SELECT
  map_id,
  count() AS total_sessions,
  countIf(outcome = 'extracted') / count() AS extraction_rate
FROM session_analytics
GROUP BY map_id;

-- Combat hot zones
SELECT zone_id, count() AS kills
FROM combat_events
WHERE event_type = 'kill'
GROUP BY zone_id
ORDER BY kills DESC;
```

### Qdrant (Vector Database)

**Best for:** Similarity search, player matching, recommendation systems

**Schema approach:** Convert session metrics to fixed-dimension vectors

**Key features used:**
- Cosine similarity for behaviour comparison
- Payload filtering (playstyle, outcome)
- Automatic indexing for fast nearest-neighbour search

**Vector structure (64 dimensions):**
- Indices 0-15: Combat metrics (kills, deaths, damage ratio)
- Indices 16-31: Loot behaviour (items collected, value, rarity)
- Indices 32-47: Movement patterns (zones visited)
- Indices 48-63: Session timing (duration, activity distribution)

**Example queries:**
```typescript
// Find similar players
await qdrant.search("player_sessions", {
  vector: playerVector,
  limit: 10,
  filter: { must: [{ key: "outcome", match: { value: "extracted" }}] }
});
```

### Redis Streams

**Best for:** Message queuing, event sourcing, real-time processing

**Key features used:**
- Consumer groups for reliable delivery
- Automatic message acknowledgement
- Built-in persistence with AOF

**Pattern:** Publish once, consume by multiple services (fan-out)

## Configuration

Environment variables (all optional, sensible defaults provided):

| Variable | Default | Description |
|----------|---------|-------------|
| `REDIS_HOST` | localhost | Redis server |
| `REDIS_PORT` | 6379 | Redis port |
| `TIMESCALE_HOST` | localhost | TimescaleDB server |
| `TIMESCALE_PORT` | 5432 | PostgreSQL port |
| `CLICKHOUSE_HOST` | localhost | ClickHouse server |
| `CLICKHOUSE_PORT` | 8123 | ClickHouse HTTP port |
| `QDRANT_HOST` | localhost | Qdrant server |
| `QDRANT_PORT` | 6333 | Qdrant REST port |
| `PLAYER_COUNT` | 15 | Simulated players |
| `TICK_RATE_MS` | 500 | Simulation speed |

## Troubleshooting

### ClickHouse DateTime Format

ClickHouse DateTime columns require format `YYYY-MM-DD HH:MM:SS`, not ISO 8601.

```typescript
// Wrong: event.timestamp (JavaScript Date object)
// Right: event.timestamp.toISOString().replace('T', ' ').slice(0, 19)
```

### Qdrant Point IDs

Qdrant requires point IDs to be unsigned integers or valid UUIDs.

```typescript
// Wrong: sessionId.slice(0, 32)
// Right: crypto.randomUUID()
```

### Redis Connection Errors on Shutdown

The emulator may show connection errors when terminated. This is expected behaviour from SIGTERM handling and doesn't indicate a problem.

## Stopping

```bash
# Stop services (Ctrl+C in each terminal)

# Stop and remove containers
pnpm infra:down

# Stop and remove containers + volumes (deletes all data)
docker compose down -v
```

## Further Reading

- [TimescaleDB Documentation](https://docs.timescale.com/)
- [ClickHouse Documentation](https://clickhouse.com/docs)
- [Qdrant Documentation](https://qdrant.tech/documentation/)
- [Redis Streams Tutorial](https://redis.io/docs/data-types/streams-tutorial/)

## Design Documents

- [Architecture Design](docs/plans/2024-12-22-game-event-pipeline-design.md)
- [Implementation Plan](docs/plans/2024-12-22-game-event-pipeline-implementation.md)
- [Learning Guide](docs/learning-guide.md)
