# Learning Guide: Specialised Databases for Game Analytics

This guide explains what was built, why each technology was chosen, and what you can learn from exploring the codebase.

## Overview

This project demonstrates a common pattern in modern data architecture: using specialised databases for different query patterns rather than forcing everything into a single general-purpose database.

### The Problem

Game analytics generates diverse data that needs to be queried in fundamentally different ways:

| Query Type | Example | Challenge |
|------------|---------|-----------|
| Player timeline | "What happened in my last raid?" | Need efficient time-ordered retrieval |
| Aggregate analytics | "Which map has highest extraction rate?" | Need fast GROUP BY across millions of rows |
| Similarity search | "Find players like me" | Need vector distance calculations |
| Real-time ingestion | Handle 1000+ events/second | Need durable, ordered message queue |

No single database excels at all of these. This project shows how to combine four technologies, each handling what it does best.

## Technology Deep Dives

### Redis Streams: The Message Bus

**What it is:** Redis Streams is a log data structure built into Redis, similar to Apache Kafka but simpler to operate.

**Why we use it:**
- Durable message storage (events survive restarts with AOF persistence)
- Consumer groups (multiple consumers can process the same stream)
- Acknowledgement semantics (messages aren't lost if a consumer crashes)

**Key code to study:**

`packages/common/src/broker/redis-streams.ts` - The broker abstraction:

```typescript
// Publishing an event
async publish(stream: string, event: GameEvent): Promise<string> {
  const messageId = await this.client.xadd(
    stream,
    "*",  // Auto-generate message ID
    "event", JSON.stringify(event)
  );
  return messageId;
}

// Consumer group pattern
async subscribe(stream, consumerGroup, consumerId, handler) {
  // Create consumer group if it doesn't exist
  await this.client.xgroup("CREATE", stream, consumerGroup, "0", "MKSTREAM");

  // Read new messages for this consumer
  const messages = await this.client.xreadgroup(
    "GROUP", consumerGroup, consumerId,
    "COUNT", 10,
    "BLOCK", 5000,  // Wait up to 5 seconds for new messages
    "STREAMS", stream, ">"  // Only unread messages
  );
}
```

**Learning exercises:**
1. Run `docker compose exec redis redis-cli` and explore: `XINFO STREAM game_events`
2. Watch messages arrive in real-time: `XREAD BLOCK 0 STREAMS game_events $`
3. Check consumer group state: `XINFO GROUPS game_events`

### TimescaleDB: Time-Series Events

**What it is:** PostgreSQL with extensions for time-series data. Hypertables automatically partition data by time.

**Why we use it:**
- Familiar SQL interface
- Efficient time-range queries
- Automatic data compression and retention policies
- JSONB for flexible event payloads

**Key schema decisions:**

`docker/timescale/init.sql`:

```sql
-- Store all events with JSONB payload for flexibility
CREATE TABLE game_events (
  event_id UUID NOT NULL,
  timestamp TIMESTAMPTZ NOT NULL,
  event_type TEXT NOT NULL,
  player_id TEXT NOT NULL,
  session_id TEXT NOT NULL,
  server_id TEXT NOT NULL,
  payload JSONB,
  metadata JSONB,
  PRIMARY KEY (event_id, timestamp)  -- timestamp required for hypertable
);

-- Convert to hypertable, partitioned by week
SELECT create_hypertable('game_events', 'timestamp', chunk_time_interval => INTERVAL '7 days');
```

**Why JSONB for payload:**
- Different event types have different fields
- Schema can evolve without migrations
- PostgreSQL can index inside JSONB if needed

**Learning exercises:**

```bash
# Connect to TimescaleDB
docker compose exec timescaledb psql -U gamedb -d game_events

# View hypertable chunks
SELECT * FROM timescaledb_information.chunks;

# Query with time bucket
SELECT
  time_bucket('1 hour', timestamp) AS hour,
  event_type,
  COUNT(*)
FROM game_events
GROUP BY hour, event_type
ORDER BY hour DESC;

# Query JSONB payload
SELECT
  payload->>'weapon' AS weapon,
  COUNT(*)
FROM game_events
WHERE event_type = 'player.combat.damage'
GROUP BY weapon;
```

### ClickHouse: Analytics Engine

**What it is:** A columnar database designed for OLAP (analytics) queries. Stores data by column rather than row for fast aggregations.

**Why we use it:**
- 10-100x faster than PostgreSQL for aggregate queries
- Handles billions of rows efficiently
- Specialised functions (quantiles, arrays, top-K)
- Minimal storage with compression

**Key schema decisions:**

`docker/clickhouse/init.sql`:

```sql
-- Denormalised for query speed, not storage efficiency
CREATE TABLE session_analytics (
  session_id String,
  player_id String,
  map_id String,
  started_at DateTime,
  outcome String,
  kills UInt16,
  loot_value UInt32,
  zones_visited Array(String),  -- Arrays are first-class citizens
  weapons_used Array(String)
) ENGINE = MergeTree()
ORDER BY (started_at, player_id);  -- Primary key determines storage order
```

**Why denormalise:**
- ClickHouse is optimised for scanning, not joining
- Pre-compute and store what you'll query
- Storage is cheap; query latency matters

**Why ORDER BY matters:**
- Data is physically stored in this order
- Queries filtering on these columns are much faster
- Choose based on most common query patterns

**Learning exercises:**

```bash
# Connect to ClickHouse
docker compose exec clickhouse clickhouse-client --user gamedb --password gamedb --database game_analytics

# See storage efficiency
SELECT
  table,
  formatReadableSize(sum(bytes)) AS size,
  sum(rows) AS rows
FROM system.parts
WHERE database = 'game_analytics'
GROUP BY table;

# Percentile calculations
SELECT
  quantile(0.5)(kills) AS median_kills,
  quantile(0.95)(kills) AS p95_kills,
  quantile(0.99)(loot_value) AS p99_loot
FROM session_analytics;

# Array functions
SELECT
  arrayJoin(weapons_used) AS weapon,
  COUNT(*) AS times_used
FROM session_analytics
GROUP BY weapon
ORDER BY times_used DESC;
```

### Qdrant: Vector Similarity

**What it is:** A vector database optimised for similarity search. Stores high-dimensional vectors and finds nearest neighbours efficiently.

**Why we use it:**
- Fast approximate nearest-neighbour search
- Payload filtering (combine vector search with metadata)
- Cosine/Euclidean/Dot product similarity

**Key concepts:**

`packages/ingestion-service/src/clients/qdrant.ts`:

```typescript
// Convert session metrics to a 64-dimensional vector
private computeVector(metrics: SessionMetrics): number[] {
  const vector: number[] = new Array(64).fill(0);

  // Normalise metrics to 0-1 range
  vector[0] = Math.min(metrics.kills / 10, 1);  // Combat block
  vector[16] = Math.min(metrics.lootCollected / 20, 1);  // Loot block
  vector[32] = Math.min(metrics.zonesVisited / 20, 1);  // Movement block
  vector[48] = Math.min(metrics.sessionDuration / 300000, 1);  // Timing block

  return vector;
}
```

**Why 64 dimensions:**
- Balance between expressiveness and storage
- Each block of 16 captures one aspect of behaviour
- Sparse vectors still work (many zeros is fine)

**Why normalise to 0-1:**
- Cosine similarity compares direction, not magnitude
- Different metrics have different scales (kills vs milliseconds)
- Normalisation ensures fair comparison

**Learning exercises:**

```bash
# Qdrant REST API
curl http://localhost:6333/collections/player_sessions

# Collection info
curl http://localhost:6333/collections/player_sessions | jq

# Search for similar sessions (requires a vector)
# Use the query service API instead:
curl http://localhost:3000/api/qdrant/similarity/playstyle/aggressive
```

## Architectural Patterns

### Event Sourcing

All game actions are captured as immutable events. The current state can always be reconstructed by replaying events.

```typescript
// Every action becomes an event
interface GameEvent {
  eventId: string;      // Unique identifier
  eventType: string;    // What happened
  timestamp: Date;      // When it happened
  playerId: string;     // Who did it
  payload: unknown;     // Event-specific data
}
```

**Benefits:**
- Complete audit trail
- Debug by replaying events
- Derive new views without changing source

### Fan-Out Pattern

One event stream feeds multiple databases, each storing what it needs.

```typescript
// packages/ingestion-service/src/ingestion.ts
async processEvent(event: GameEvent): Promise<void> {
  // All events go to TimescaleDB (source of truth)
  await this.timescale.insertEvent(event);

  // Only analytics-relevant events go to ClickHouse
  if (this.isAnalyticsEvent(event)) {
    await this.clickhouse.processEvent(event);
  }

  // Only session summaries go to Qdrant
  if (event.eventType === EventTypes.SESSION_END) {
    await this.qdrant.processEvent(event);
  }
}
```

**Benefits:**
- Each database gets optimised data
- No complex queries joining across databases
- Easy to add new consumers

### Consumer Groups

Multiple ingestion service instances can run in parallel safely.

```typescript
// Each consumer gets a unique ID
const consumerId = `consumer_${generateShortId()}`;

// Redis ensures each message is delivered to only one consumer
await broker.subscribe("game_events", "ingestion_group", consumerId, handler);
```

**Benefits:**
- Horizontal scaling
- Fault tolerance (crashed consumer, another takes over)
- No duplicate processing

## Exercises for Learning

### Beginner: Explore the Data

1. Run the full pipeline for 30 seconds
2. Query each database to see what data it contains
3. Compare the same player across databases

### Intermediate: Add a New Event Type

1. Add `player.inventory.use` event type
2. Update the emulator to generate these events
3. Add a ClickHouse table for item usage analytics
4. Query which items are used most frequently

### Advanced: Add a New Database

1. Add Elasticsearch for full-text search on event payloads
2. Create an ingestion client that indexes searchable fields
3. Add query endpoints for text search

### Expert: Production Patterns

1. Add retry logic for failed database writes
2. Implement dead-letter queue for poison messages
3. Add metrics collection (Prometheus)
4. Implement graceful shutdown with in-flight message handling

## Key Takeaways

1. **Right tool for the job:** Different query patterns need different database architectures. Don't force analytics into a transactional database.

2. **Event sourcing enables flexibility:** Capturing events immutably means you can derive new views later without re-instrumenting.

3. **Fan-out simplifies queries:** Pre-routing data to specialised stores means each query hits optimised storage.

4. **Abstractions enable evolution:** The EventBroker interface means switching from Redis Streams to Kafka requires changing one implementation.

5. **Normalisation is a trade-off:** TimescaleDB uses JSONB for flexibility; ClickHouse denormalises for speed. Both are valid choices for their use cases.

## Further Exploration

- Replace Redis Streams with Apache Kafka
- Add a real-time dashboard with WebSockets
- Implement retention policies (delete old data)
- Add multi-tenancy (multiple game servers)
- Deploy to Kubernetes with proper scaling
