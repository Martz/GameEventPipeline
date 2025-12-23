# Game Event Pipeline Design

## Overview

A proof of concept demonstrating event-driven architecture for game analytics, using an extraction shooter as the concrete example while maintaining extensible patterns for other game types.

### Goals

- Capture granular game events in real time
- Route events to specialised databases based on query patterns
- Derive insights at player, server, and cross-player levels
- Learn what each database technology excels at

### Technology Stack

| Component | Technology | Purpose |
|-----------|------------|---------|
| Runtime | TypeScript / Node.js | Application code |
| Message Broker | Redis Streams (Kafka-ready abstraction) | Event ingestion |
| Time-series DB | TimescaleDB | Player event history, recent queries |
| Analytics DB | ClickHouse | Fast aggregations at scale |
| Vector DB | Qdrant | Similarity search, recommendations |
| Infrastructure | Docker Compose | Local database orchestration |

---

## Project Structure

```
game-event-pipeline/
├── docker-compose.yml          # Redis, TimescaleDB, ClickHouse, Qdrant
├── packages/
│   ├── common/                 # Shared types, event schemas, utilities
│   ├── game-emulator/          # Generates realistic game events
│   ├── ingestion-service/      # Consumes events, routes to databases
│   └── query-service/          # API for querying insights
└── docs/
    └── plans/
```

---

## Event Schema

### Base Event (All Game Types)

```typescript
interface GameEvent {
  eventId: string;              // UUID
  eventType: string;            // e.g., "player.loot.pickup"
  timestamp: Date;
  serverId: string;
  sessionId: string;            // Current raid/match
  playerId: string;
  payload: Record<string, unknown>;  // Game-specific data
  metadata: {
    gameType: "extraction" | "battle_royale" | "mmo";
    version: string;            // Schema version for evolution
  };
}
```

### Extraction Shooter Event Types

| Event Type | Description | Payload Example |
|------------|-------------|-----------------|
| `session.start` | Player enters raid | `{ mapId, loadout, spawnPoint }` |
| `session.end` | Player extracts or dies | `{ outcome, duration, lootValue }` |
| `player.movement.zone` | Entered new area | `{ zoneId, fromZone, position }` |
| `player.loot.pickup` | Item collected | `{ itemId, itemType, rarity, value }` |
| `player.loot.drop` | Item dropped | `{ itemId, reason }` |
| `player.combat.damage` | Damage dealt/received | `{ targetId, weapon, damage, bodyPart }` |
| `player.combat.kill` | Player eliminated target | `{ targetId, weapon, distance }` |
| `player.inventory.change` | Inventory modified | `{ action, items, totalValue }` |
| `world.spawn.loot` | Loot spawned in world | `{ itemId, position, zoneId }` |
| `world.spawn.enemy` | AI enemy spawned | `{ enemyType, position, difficulty }` |

---

## Data Flow Architecture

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
               │ (player events) │              │  (aggregates) │  │ (vectors)   │
               └─────────────────┘              └───────────────┘  └─────────────┘
```

### Message Broker Abstraction

```typescript
interface EventBroker {
  publish(stream: string, event: GameEvent): Promise<string>;
  subscribe(stream: string, group: string, handler: EventHandler): void;
  acknowledge(stream: string, group: string, messageId: string): Promise<void>;
}

// Implementations
class RedisStreamsBroker implements EventBroker { ... }
class KafkaBroker implements EventBroker { ... }  // Future
```

### Routing Strategy

| Destination | Events Routed | Purpose |
|-------------|---------------|---------|
| TimescaleDB | All events | Source of truth, full event log |
| ClickHouse | Aggregatable events (combat, loot, sessions) | Pre-processed analytics |
| Qdrant | Session summaries (computed after session ends) | Player behaviour vectors |

---

## Database Schemas

### TimescaleDB (PostgreSQL + Hypertables)

```sql
-- Raw event log, partitioned by time
CREATE TABLE game_events (
  event_id      UUID PRIMARY KEY,
  event_type    TEXT NOT NULL,
  timestamp     TIMESTAMPTZ NOT NULL,
  server_id     TEXT NOT NULL,
  session_id    TEXT NOT NULL,
  player_id     TEXT NOT NULL,
  payload       JSONB,
  metadata      JSONB
);
SELECT create_hypertable('game_events', 'timestamp');

-- Indexes for common query patterns
CREATE INDEX idx_events_player ON game_events (player_id, timestamp DESC);
CREATE INDEX idx_events_session ON game_events (session_id, timestamp);
CREATE INDEX idx_events_type ON game_events (event_type, timestamp DESC);

-- Player sessions (materialised for quick lookups)
CREATE TABLE player_sessions (
  session_id    TEXT PRIMARY KEY,
  player_id     TEXT NOT NULL,
  server_id     TEXT NOT NULL,
  map_id        TEXT,
  started_at    TIMESTAMPTZ,
  ended_at      TIMESTAMPTZ,
  outcome       TEXT,  -- 'extracted', 'died', 'disconnected'
  total_loot_value INTEGER DEFAULT 0,
  kills         INTEGER DEFAULT 0,
  deaths        INTEGER DEFAULT 0
);
CREATE INDEX idx_sessions_player ON player_sessions (player_id, started_at DESC);
```

### ClickHouse (Columnar Analytics)

```sql
-- Denormalised session analytics for fast aggregations
CREATE TABLE session_analytics (
  session_id       String,
  player_id        String,
  server_id        String,
  map_id           String,
  started_at       DateTime,
  duration_seconds UInt32,
  outcome          String,
  kills            UInt16,
  deaths           UInt16,
  damage_dealt     UInt32,
  damage_received  UInt32,
  loot_collected   UInt16,
  loot_value       UInt32,
  zones_visited    Array(String),
  weapons_used     Array(String)
) ENGINE = MergeTree()
ORDER BY (started_at, player_id);

-- Combat events for zone analysis
CREATE TABLE combat_events (
  event_id         String,
  timestamp        DateTime,
  server_id        String,
  session_id       String,
  player_id        String,
  target_id        String,
  event_type       String,  -- 'damage', 'kill', 'death'
  zone_id          String,
  weapon           String,
  damage           UInt16,
  distance         Float32
) ENGINE = MergeTree()
ORDER BY (timestamp, zone_id);

-- Loot events for economy analysis
CREATE TABLE loot_events (
  event_id         String,
  timestamp        DateTime,
  server_id        String,
  session_id       String,
  player_id        String,
  action           String,  -- 'pickup', 'drop', 'extract'
  item_id          String,
  item_type        String,
  rarity           String,
  value            UInt32,
  zone_id          String
) ENGINE = MergeTree()
ORDER BY (timestamp, item_type);
```

### Qdrant (Vector Collections)

```typescript
// Player session behaviour vectors
interface PlayerSessionVector {
  id: string;              // session_id
  vector: number[];        // 64-dimensional behaviour embedding
  payload: {
    playerId: string;
    mapId: string;
    playstyle: "aggressive" | "cautious" | "looter" | "balanced";
    outcome: string;
    sessionDuration: number;
    totalLootValue: number;
  };
}

// Vector dimensions encode:
// [0-15]  Combat metrics: kills, deaths, damage ratio, engagement distance, accuracy
// [16-31] Loot behaviour: items collected, value focus, rarity preference, drop rate
// [32-47] Movement: zones visited, time per zone, exploration vs exploitation
// [48-63] Session dynamics: early/mid/late game activity, extraction timing
```

Collection configuration:
```typescript
await qdrant.createCollection("player_sessions", {
  vectors: { size: 64, distance: "Cosine" },
  optimizers_config: { indexing_threshold: 1000 }
});
```

---

## Query Patterns & Insights

### TimescaleDB: Player-Level, Recent Events

```sql
-- "What happened in my last raid?"
SELECT event_type, timestamp, payload
FROM game_events
WHERE player_id = $1 AND session_id = $2
ORDER BY timestamp;

-- "My kill/death ratio over the past week"
SELECT
  time_bucket('1 day', timestamp) AS day,
  COUNT(*) FILTER (WHERE event_type = 'player.combat.kill') AS kills,
  COUNT(*) FILTER (WHERE event_type = 'player.combat.death') AS deaths
FROM game_events
WHERE player_id = $1 AND timestamp > NOW() - INTERVAL '7 days'
GROUP BY day ORDER BY day;

-- "Timeline of my inventory changes this session"
SELECT timestamp, payload->>'action' AS action, payload->>'items' AS items
FROM game_events
WHERE player_id = $1 AND session_id = $2 AND event_type = 'player.inventory.change'
ORDER BY timestamp;
```

### ClickHouse: Aggregate Analytics

```sql
-- "Which map has the highest extraction rate?"
SELECT
  map_id,
  count() AS total_sessions,
  countIf(outcome = 'extracted') AS extractions,
  countIf(outcome = 'extracted') / count() AS extraction_rate,
  avg(loot_value) AS avg_loot_value
FROM session_analytics
GROUP BY map_id
ORDER BY extraction_rate DESC;

-- "Hot zones: where do most kills happen?"
SELECT
  zone_id,
  count() AS total_kills,
  avg(distance) AS avg_engagement_distance,
  topK(3)(weapon) AS top_weapons
FROM combat_events
WHERE event_type = 'kill'
GROUP BY zone_id
ORDER BY total_kills DESC
LIMIT 10;

-- "Loot economy: most valuable items extracted"
SELECT
  item_type,
  rarity,
  count() AS times_extracted,
  sum(value) AS total_value_extracted,
  avg(value) AS avg_value
FROM loot_events
WHERE action = 'extract'
GROUP BY item_type, rarity
ORDER BY total_value_extracted DESC
LIMIT 20;

-- "Player performance percentiles"
SELECT
  quantile(0.5)(kills) AS median_kills,
  quantile(0.9)(kills) AS top_10_percent_kills,
  quantile(0.99)(loot_value) AS top_1_percent_loot
FROM session_analytics
WHERE outcome = 'extracted';
```

### Qdrant: Similarity & Recommendations

```typescript
// "Find players with similar playstyle to me"
const similarPlayers = await qdrant.search("player_sessions", {
  vector: currentPlayerVector,
  limit: 10,
  filter: {
    must: [
      { key: "outcome", match: { value: "extracted" }},
      { key: "mapId", match: { value: "factory" }}
    ]
  }
});

// "Recommend loadout based on successful similar players"
const recommendations = await qdrant.search("player_sessions", {
  vector: currentPlayerVector,
  limit: 50,
  filter: {
    must: [
      { key: "outcome", match: { value: "extracted" }},
      { key: "totalLootValue", range: { gte: 50000 }}
    ]
  }
});
// Then aggregate loadout data from matched sessions

// "Find anomalous sessions" (potential cheaters or exceptional plays)
const outliers = await qdrant.search("player_sessions", {
  vector: averagePlayerVector,
  limit: 100,
  score_threshold: 0.3  // Low similarity = outlier
});
```

---

## Game Emulator Design

### Architecture

```typescript
class GameEmulator {
  private players: Map<string, PlayerState>;
  private worldState: WorldState;
  private broker: EventBroker;
  private config: EmulatorConfig;

  async start(): Promise<void> {
    await this.initialiseWorld();
    await this.spawnPlayers();
    this.runSimulationLoop();
  }

  private async runSimulationLoop(): Promise<void> {
    setInterval(async () => {
      await this.tick();
    }, this.config.tickRateMs);
  }

  private async tick(): Promise<void> {
    for (const player of this.players.values()) {
      await this.simulatePlayerBehaviour(player);
    }
    await this.simulateWorldEvents();
    await this.checkSessionCompletions();
  }
}

interface PlayerState {
  playerId: string;
  sessionId: string;
  position: Vector3;
  currentZone: string;
  inventory: Item[];
  health: number;
  playstyle: "aggressive" | "cautious" | "looter" | "balanced";
  skillRating: number;
  sessionStartTime: Date;
}

interface WorldState {
  serverId: string;
  mapId: string;
  zones: Zone[];
  lootSpawns: LootSpawn[];
  activePlayers: Set<string>;
}
```

### Behaviour Simulation

```typescript
async simulatePlayerBehaviour(player: PlayerState): Promise<void> {
  const action = this.decideAction(player);

  switch (action) {
    case "move":
      await this.movePlayer(player);
      break;
    case "loot":
      await this.attemptLoot(player);
      break;
    case "combat":
      await this.engageCombat(player);
      break;
    case "extract":
      await this.attemptExtraction(player);
      break;
  }
}

private decideAction(player: PlayerState): PlayerAction {
  // Weighted random based on playstyle
  const weights = this.getActionWeights(player.playstyle);
  const nearbyLoot = this.findNearbyLoot(player);
  const nearbyPlayers = this.findNearbyPlayers(player);
  const extractionAvailable = this.canExtract(player);

  // Adjust weights based on context
  if (nearbyLoot.length > 0) weights.loot *= 2;
  if (nearbyPlayers.length > 0 && player.playstyle === "aggressive") weights.combat *= 3;
  if (extractionAvailable && player.inventory.length > 5) weights.extract *= 2;

  return this.weightedRandom(weights);
}
```

### Configuration

```typescript
interface EmulatorConfig {
  // Server settings
  playerCount: number;              // 10-20 for small server
  tickRateMs: number;               // 100ms = 10 ticks/second
  mapId: string;

  // Session settings
  sessionDurationRange: [number, number];  // [5min, 25min] in ms
  extractionChance: number;         // Base probability of successful extract

  // Event probabilities (per tick)
  eventProbabilities: {
    lootSpawn: number;              // 0.1 = 10% chance per tick
    playerMovement: number;         // 0.8 = 80% chance player moves
    combatEncounter: number;        // Based on proximity
    playerExtract: number;          // Based on inventory/time
  };

  // Playstyle distribution
  playstyleDistribution: {
    aggressive: number;             // 0.25
    cautious: number;               // 0.25
    looter: number;                 // 0.30
    balanced: number;               // 0.20
  };
}

const defaultConfig: EmulatorConfig = {
  playerCount: 15,
  tickRateMs: 100,
  mapId: "factory",
  sessionDurationRange: [300000, 1500000],  // 5-25 minutes
  extractionChance: 0.4,
  eventProbabilities: {
    lootSpawn: 0.05,
    playerMovement: 0.7,
    combatEncounter: 0.1,
    playerExtract: 0.02
  },
  playstyleDistribution: {
    aggressive: 0.25,
    cautious: 0.25,
    looter: 0.30,
    balanced: 0.20
  }
};
```

---

## Vector Embedding Strategy

When a session ends, compute a behaviour vector for similarity search:

```typescript
interface SessionMetrics {
  // Combat (normalised 0-1)
  killCount: number;
  deathCount: number;
  damageDealtRatio: number;      // dealt / (dealt + received)
  avgEngagementDistance: number;

  // Loot (normalised 0-1)
  itemsCollected: number;
  totalLootValue: number;
  rarityPreference: number;      // weighted avg rarity
  dropRate: number;              // items dropped / collected

  // Movement (normalised 0-1)
  zonesVisited: number;
  avgTimePerZone: number;
  explorationScore: number;      // unique zones / total moves

  // Timing (normalised 0-1)
  sessionDuration: number;
  earlyGameActivity: number;     // events in first third
  lateGameActivity: number;      // events in last third
  extractionTiming: number;      // when they left (early/late)
}

function computeSessionVector(metrics: SessionMetrics): number[] {
  return [
    // Combat block (16 dimensions)
    metrics.killCount, metrics.deathCount,
    metrics.damageDealtRatio, metrics.avgEngagementDistance,
    // ... padding and derived features

    // Loot block (16 dimensions)
    metrics.itemsCollected, metrics.totalLootValue,
    metrics.rarityPreference, metrics.dropRate,
    // ... padding and derived features

    // Movement block (16 dimensions)
    metrics.zonesVisited, metrics.avgTimePerZone,
    metrics.explorationScore,
    // ... padding and derived features

    // Timing block (16 dimensions)
    metrics.sessionDuration, metrics.earlyGameActivity,
    metrics.lateGameActivity, metrics.extractionTiming,
    // ... padding and derived features
  ];
}
```

---

## Implementation Plan

### Phase 1: Infrastructure Setup
- Create project structure with TypeScript monorepo (pnpm workspaces)
- Write Docker Compose configuration for all databases
- Verify all services start and are accessible

### Phase 2: Common Package
- Define TypeScript interfaces for all event types
- Implement EventBroker abstraction
- Create RedisStreamsBroker implementation
- Add utility functions (UUID generation, serialisation)

### Phase 3: Game Emulator
- Implement PlayerState and WorldState classes
- Create behaviour simulation logic
- Wire up event publishing to Redis Streams
- Add configuration and CLI interface

### Phase 4: Ingestion Service
- Create Redis Streams consumer
- Implement database clients (TimescaleDB, ClickHouse, Qdrant)
- Build routing logic for event fan-out
- Add session completion detection and vector computation

### Phase 5: Query Service
- Create REST API with example endpoints
- Implement queries for each database
- Add simple web UI or CLI for exploring data

### Phase 6: Documentation & Examples
- Write README with setup instructions
- Create example query scripts
- Document learnings about each database

---

## Success Criteria

- [x] Docker Compose brings up all infrastructure with one command
- [x] Emulator generates realistic event streams
- [x] Events flow through Redis to all three databases
- [x] Can query player history from TimescaleDB
- [x] Can run aggregate analytics in ClickHouse
- [x] Can find similar players in Qdrant
- [x] Each database's strengths are clearly demonstrated

**Completed:** 2024-12-23

All success criteria verified during end-to-end testing. See the [Learning Guide](../learning-guide.md) for detailed exploration of each database.
