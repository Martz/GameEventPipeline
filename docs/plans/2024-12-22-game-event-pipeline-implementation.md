# Game Event Pipeline Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Build a proof-of-concept event pipeline demonstrating game analytics with TimescaleDB, ClickHouse, and Qdrant.

**Architecture:** Game emulator generates events → Redis Streams for ingestion → Fan-out to three specialised databases → Query service exposes each database's strengths.

**Tech Stack:** TypeScript, Node.js, pnpm workspaces, Docker Compose, Redis Streams, TimescaleDB, ClickHouse, Qdrant

---

## Task 1: Initialise Monorepo Structure

**Files:**
- Create: `package.json`
- Create: `pnpm-workspace.yaml`
- Create: `tsconfig.base.json`
- Create: `.gitignore`

**Step 1: Initialise pnpm workspace**

```bash
cd /Users/martinpalastanga/code/MoreDBExamples
pnpm init
```

**Step 2: Create workspace configuration**

Create `pnpm-workspace.yaml`:
```yaml
packages:
  - "packages/*"
```

**Step 3: Create base TypeScript configuration**

Create `tsconfig.base.json`:
```json
{
  "compilerOptions": {
    "target": "ES2022",
    "module": "NodeNext",
    "moduleResolution": "NodeNext",
    "lib": ["ES2022"],
    "strict": true,
    "esModuleInterop": true,
    "skipLibCheck": true,
    "forceConsistentCasingInFileNames": true,
    "declaration": true,
    "declarationMap": true,
    "sourceMap": true,
    "outDir": "dist",
    "rootDir": "src"
  }
}
```

**Step 4: Create .gitignore**

Create `.gitignore`:
```
node_modules/
dist/
.env
*.log
.DS_Store
```

**Step 5: Update package.json with workspace settings**

Update `package.json`:
```json
{
  "name": "game-event-pipeline",
  "version": "0.1.0",
  "private": true,
  "type": "module",
  "scripts": {
    "build": "pnpm -r build",
    "clean": "pnpm -r clean",
    "lint": "pnpm -r lint"
  },
  "devDependencies": {
    "typescript": "^5.3.0"
  }
}
```

**Step 6: Create package directories**

```bash
mkdir -p packages/common/src
mkdir -p packages/game-emulator/src
mkdir -p packages/ingestion-service/src
mkdir -p packages/query-service/src
```

**Step 7: Commit**

```bash
git init
git add .
git commit -m "feat: initialise monorepo structure with pnpm workspaces"
```

---

## Task 2: Docker Compose Infrastructure

**Files:**
- Create: `docker-compose.yml`
- Create: `docker/timescale/init.sql`
- Create: `docker/clickhouse/init.sql`

**Step 1: Create Docker Compose configuration**

Create `docker-compose.yml`:
```yaml
services:
  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"
    volumes:
      - redis_data:/data
    command: redis-server --appendonly yes
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 5s
      timeout: 3s
      retries: 5

  timescaledb:
    image: timescale/timescaledb:latest-pg16
    ports:
      - "5432:5432"
    environment:
      POSTGRES_USER: gamedb
      POSTGRES_PASSWORD: gamedb
      POSTGRES_DB: game_events
    volumes:
      - timescale_data:/var/lib/postgresql/data
      - ./docker/timescale/init.sql:/docker-entrypoint-initdb.d/init.sql
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U gamedb -d game_events"]
      interval: 5s
      timeout: 3s
      retries: 5

  clickhouse:
    image: clickhouse/clickhouse-server:24-alpine
    ports:
      - "8123:8123"
      - "9000:9000"
    volumes:
      - clickhouse_data:/var/lib/clickhouse
      - ./docker/clickhouse/init.sql:/docker-entrypoint-initdb.d/init.sql
    environment:
      CLICKHOUSE_USER: gamedb
      CLICKHOUSE_PASSWORD: gamedb
      CLICKHOUSE_DB: game_analytics
    healthcheck:
      test: ["CMD", "clickhouse-client", "--query", "SELECT 1"]
      interval: 5s
      timeout: 3s
      retries: 5

  qdrant:
    image: qdrant/qdrant:latest
    ports:
      - "6333:6333"
      - "6334:6334"
    volumes:
      - qdrant_data:/qdrant/storage
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:6333/readyz"]
      interval: 5s
      timeout: 3s
      retries: 5

volumes:
  redis_data:
  timescale_data:
  clickhouse_data:
  qdrant_data:
```

**Step 2: Create TimescaleDB init script**

Create `docker/timescale/init.sql`:
```sql
-- Enable TimescaleDB extension
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- Raw event log
CREATE TABLE game_events (
    event_id UUID PRIMARY KEY,
    event_type TEXT NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    server_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    player_id TEXT NOT NULL,
    payload JSONB,
    metadata JSONB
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
```

**Step 3: Create ClickHouse init script**

Create `docker/clickhouse/init.sql`:
```sql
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
```

**Step 4: Verify infrastructure starts**

```bash
docker compose up -d
docker compose ps
```

Expected: All 4 services running and healthy.

**Step 5: Test connectivity**

```bash
# Test Redis
docker compose exec redis redis-cli ping

# Test TimescaleDB
docker compose exec timescaledb psql -U gamedb -d game_events -c "SELECT 1"

# Test ClickHouse
docker compose exec clickhouse clickhouse-client --query "SELECT 1"

# Test Qdrant
curl http://localhost:6333/readyz
```

**Step 6: Commit**

```bash
git add .
git commit -m "feat: add Docker Compose infrastructure for all databases"
```

---

## Task 3: Common Package - Types and Interfaces

**Files:**
- Create: `packages/common/package.json`
- Create: `packages/common/tsconfig.json`
- Create: `packages/common/src/index.ts`
- Create: `packages/common/src/types/events.ts`
- Create: `packages/common/src/types/game.ts`

**Step 1: Create common package.json**

Create `packages/common/package.json`:
```json
{
  "name": "@game-pipeline/common",
  "version": "0.1.0",
  "type": "module",
  "main": "dist/index.js",
  "types": "dist/index.d.ts",
  "scripts": {
    "build": "tsc",
    "clean": "rm -rf dist"
  },
  "devDependencies": {
    "typescript": "^5.3.0"
  }
}
```

**Step 2: Create common tsconfig.json**

Create `packages/common/tsconfig.json`:
```json
{
  "extends": "../../tsconfig.base.json",
  "compilerOptions": {
    "outDir": "dist",
    "rootDir": "src"
  },
  "include": ["src/**/*"]
}
```

**Step 3: Create event types**

Create `packages/common/src/types/events.ts`:
```typescript
export type GameType = "extraction" | "battle_royale" | "mmo";

export interface EventMetadata {
  gameType: GameType;
  version: string;
}

export interface GameEvent<T = Record<string, unknown>> {
  eventId: string;
  eventType: string;
  timestamp: Date;
  serverId: string;
  sessionId: string;
  playerId: string;
  payload: T;
  metadata: EventMetadata;
}

// Extraction shooter specific payloads
export interface SessionStartPayload {
  mapId: string;
  loadout: string[];
  spawnPoint: string;
}

export interface SessionEndPayload {
  outcome: "extracted" | "died" | "disconnected";
  duration: number;
  lootValue: number;
}

export interface MovementPayload {
  zoneId: string;
  fromZone: string | null;
  position: { x: number; y: number; z: number };
}

export interface LootPickupPayload {
  itemId: string;
  itemType: string;
  rarity: "common" | "uncommon" | "rare" | "epic" | "legendary";
  value: number;
}

export interface LootDropPayload {
  itemId: string;
  reason: "manual" | "death" | "trade";
}

export interface CombatDamagePayload {
  targetId: string;
  weapon: string;
  damage: number;
  bodyPart: "head" | "torso" | "limbs";
  distance: number;
}

export interface CombatKillPayload {
  targetId: string;
  weapon: string;
  distance: number;
}

// Event type constants
export const EventTypes = {
  SESSION_START: "session.start",
  SESSION_END: "session.end",
  PLAYER_MOVEMENT: "player.movement.zone",
  PLAYER_LOOT_PICKUP: "player.loot.pickup",
  PLAYER_LOOT_DROP: "player.loot.drop",
  PLAYER_COMBAT_DAMAGE: "player.combat.damage",
  PLAYER_COMBAT_KILL: "player.combat.kill",
  WORLD_SPAWN_LOOT: "world.spawn.loot",
} as const;

export type EventType = (typeof EventTypes)[keyof typeof EventTypes];
```

**Step 4: Create game types**

Create `packages/common/src/types/game.ts`:
```typescript
export interface Vector3 {
  x: number;
  y: number;
  z: number;
}

export type Playstyle = "aggressive" | "cautious" | "looter" | "balanced";
export type Rarity = "common" | "uncommon" | "rare" | "epic" | "legendary";

export interface Item {
  itemId: string;
  itemType: string;
  rarity: Rarity;
  value: number;
}

export interface Zone {
  zoneId: string;
  name: string;
  position: Vector3;
  radius: number;
  lootDensity: number;
  dangerLevel: number;
  isExtractionPoint: boolean;
}

export interface MapConfig {
  mapId: string;
  name: string;
  zones: Zone[];
}

// Factory map configuration
export const FACTORY_MAP: MapConfig = {
  mapId: "factory",
  name: "Abandoned Factory",
  zones: [
    { zoneId: "spawn_a", name: "Spawn Alpha", position: { x: 0, y: 0, z: 0 }, radius: 50, lootDensity: 0.2, dangerLevel: 0.1, isExtractionPoint: false },
    { zoneId: "spawn_b", name: "Spawn Bravo", position: { x: 500, y: 0, z: 0 }, radius: 50, lootDensity: 0.2, dangerLevel: 0.1, isExtractionPoint: false },
    { zoneId: "warehouse", name: "Main Warehouse", position: { x: 250, y: 0, z: 100 }, radius: 80, lootDensity: 0.7, dangerLevel: 0.6, isExtractionPoint: false },
    { zoneId: "offices", name: "Office Block", position: { x: 150, y: 0, z: 200 }, radius: 60, lootDensity: 0.8, dangerLevel: 0.4, isExtractionPoint: false },
    { zoneId: "loading_dock", name: "Loading Dock", position: { x: 350, y: 0, z: 200 }, radius: 70, lootDensity: 0.5, dangerLevel: 0.5, isExtractionPoint: false },
    { zoneId: "basement", name: "Underground Storage", position: { x: 250, y: -20, z: 150 }, radius: 90, lootDensity: 0.9, dangerLevel: 0.8, isExtractionPoint: false },
    { zoneId: "extract_north", name: "North Extraction", position: { x: 250, y: 0, z: 300 }, radius: 40, lootDensity: 0.1, dangerLevel: 0.3, isExtractionPoint: true },
    { zoneId: "extract_south", name: "South Extraction", position: { x: 250, y: 0, z: -50 }, radius: 40, lootDensity: 0.1, dangerLevel: 0.3, isExtractionPoint: true },
  ],
};

// Loot table
export const LOOT_TABLE: Omit<Item, "itemId">[] = [
  { itemType: "medkit", rarity: "common", value: 500 },
  { itemType: "ammo_box", rarity: "common", value: 200 },
  { itemType: "armor_vest", rarity: "uncommon", value: 2000 },
  { itemType: "rifle_parts", rarity: "uncommon", value: 1500 },
  { itemType: "intel_folder", rarity: "rare", value: 5000 },
  { itemType: "gold_bar", rarity: "rare", value: 8000 },
  { itemType: "prototype_chip", rarity: "epic", value: 15000 },
  { itemType: "encryption_key", rarity: "epic", value: 20000 },
  { itemType: "experimental_serum", rarity: "legendary", value: 50000 },
  { itemType: "black_keycard", rarity: "legendary", value: 75000 },
];

export const WEAPONS = [
  "pistol",
  "smg",
  "assault_rifle",
  "shotgun",
  "sniper",
  "knife",
];
```

**Step 5: Create index export**

Create `packages/common/src/index.ts`:
```typescript
export * from "./types/events.js";
export * from "./types/game.js";
```

**Step 6: Build and verify**

```bash
cd packages/common
pnpm install
pnpm build
```

Expected: `dist/` folder created with compiled JS and type declarations.

**Step 7: Commit**

```bash
git add .
git commit -m "feat(common): add event and game type definitions"
```

---

## Task 4: Common Package - Event Broker Abstraction

**Files:**
- Create: `packages/common/src/broker/types.ts`
- Create: `packages/common/src/broker/redis-streams.ts`
- Modify: `packages/common/src/index.ts`
- Modify: `packages/common/package.json`

**Step 1: Create broker types**

Create `packages/common/src/broker/types.ts`:
```typescript
import { GameEvent } from "../types/events.js";

export type EventHandler = (
  event: GameEvent,
  messageId: string
) => Promise<void>;

export interface EventBroker {
  connect(): Promise<void>;
  disconnect(): Promise<void>;
  publish(stream: string, event: GameEvent): Promise<string>;
  subscribe(
    stream: string,
    consumerGroup: string,
    consumerId: string,
    handler: EventHandler
  ): Promise<void>;
  acknowledge(
    stream: string,
    consumerGroup: string,
    messageId: string
  ): Promise<void>;
}

export interface BrokerConfig {
  host: string;
  port: number;
}
```

**Step 2: Add Redis dependency**

Update `packages/common/package.json`:
```json
{
  "name": "@game-pipeline/common",
  "version": "0.1.0",
  "type": "module",
  "main": "dist/index.js",
  "types": "dist/index.d.ts",
  "scripts": {
    "build": "tsc",
    "clean": "rm -rf dist"
  },
  "dependencies": {
    "ioredis": "^5.3.0"
  },
  "devDependencies": {
    "@types/node": "^20.10.0",
    "typescript": "^5.3.0"
  }
}
```

**Step 3: Create Redis Streams implementation**

Create `packages/common/src/broker/redis-streams.ts`:
```typescript
import Redis from "ioredis";
import { GameEvent } from "../types/events.js";
import { EventBroker, EventHandler, BrokerConfig } from "./types.js";

export class RedisStreamsBroker implements EventBroker {
  private client: Redis | null = null;
  private subscriberClient: Redis | null = null;
  private config: BrokerConfig;
  private isRunning = false;

  constructor(config: BrokerConfig) {
    this.config = config;
  }

  async connect(): Promise<void> {
    this.client = new Redis({
      host: this.config.host,
      port: this.config.port,
    });
    this.subscriberClient = new Redis({
      host: this.config.host,
      port: this.config.port,
    });
    await this.client.ping();
  }

  async disconnect(): Promise<void> {
    this.isRunning = false;
    if (this.client) {
      await this.client.quit();
      this.client = null;
    }
    if (this.subscriberClient) {
      await this.subscriberClient.quit();
      this.subscriberClient = null;
    }
  }

  async publish(stream: string, event: GameEvent): Promise<string> {
    if (!this.client) {
      throw new Error("Broker not connected");
    }

    const serialised = JSON.stringify({
      ...event,
      timestamp: event.timestamp.toISOString(),
    });

    const messageId = await this.client.xadd(
      stream,
      "*",
      "event",
      serialised
    );

    return messageId;
  }

  async subscribe(
    stream: string,
    consumerGroup: string,
    consumerId: string,
    handler: EventHandler
  ): Promise<void> {
    if (!this.subscriberClient) {
      throw new Error("Broker not connected");
    }

    // Create consumer group if it doesn't exist
    try {
      await this.subscriberClient.xgroup(
        "CREATE",
        stream,
        consumerGroup,
        "0",
        "MKSTREAM"
      );
    } catch (error) {
      // Group already exists, ignore
      if (!(error instanceof Error && error.message.includes("BUSYGROUP"))) {
        throw error;
      }
    }

    this.isRunning = true;

    // Start consuming loop
    this.consumeLoop(stream, consumerGroup, consumerId, handler);
  }

  private async consumeLoop(
    stream: string,
    consumerGroup: string,
    consumerId: string,
    handler: EventHandler
  ): Promise<void> {
    while (this.isRunning && this.subscriberClient) {
      try {
        const results = await this.subscriberClient.xreadgroup(
          "GROUP",
          consumerGroup,
          consumerId,
          "COUNT",
          10,
          "BLOCK",
          1000,
          "STREAMS",
          stream,
          ">"
        );

        if (!results) continue;

        for (const [, messages] of results) {
          for (const [messageId, fields] of messages) {
            const eventData = fields[1]; // fields is [key, value]
            const parsed = JSON.parse(eventData);
            const event: GameEvent = {
              ...parsed,
              timestamp: new Date(parsed.timestamp),
            };

            await handler(event, messageId);
          }
        }
      } catch (error) {
        if (this.isRunning) {
          console.error("Error in consume loop:", error);
          await new Promise((resolve) => setTimeout(resolve, 1000));
        }
      }
    }
  }

  async acknowledge(
    stream: string,
    consumerGroup: string,
    messageId: string
  ): Promise<void> {
    if (!this.client) {
      throw new Error("Broker not connected");
    }
    await this.client.xack(stream, consumerGroup, messageId);
  }
}
```

**Step 4: Update index exports**

Update `packages/common/src/index.ts`:
```typescript
export * from "./types/events.js";
export * from "./types/game.js";
export * from "./broker/types.js";
export * from "./broker/redis-streams.js";
```

**Step 5: Install dependencies and build**

```bash
cd packages/common
pnpm install
pnpm build
```

**Step 6: Commit**

```bash
git add .
git commit -m "feat(common): add EventBroker abstraction with Redis Streams implementation"
```

---

## Task 5: Common Package - Utilities

**Files:**
- Create: `packages/common/src/utils/uuid.ts`
- Create: `packages/common/src/utils/random.ts`
- Modify: `packages/common/src/index.ts`

**Step 1: Create UUID utility**

Create `packages/common/src/utils/uuid.ts`:
```typescript
import { randomUUID } from "crypto";

export function generateEventId(): string {
  return randomUUID();
}

export function generatePlayerId(): string {
  return `player_${randomUUID().slice(0, 8)}`;
}

export function generateSessionId(): string {
  return `session_${randomUUID().slice(0, 12)}`;
}

export function generateServerId(): string {
  return `server_${randomUUID().slice(0, 6)}`;
}

export function generateItemId(): string {
  return `item_${randomUUID().slice(0, 8)}`;
}
```

**Step 2: Create random utility**

Create `packages/common/src/utils/random.ts`:
```typescript
export function randomInt(min: number, max: number): number {
  return Math.floor(Math.random() * (max - min + 1)) + min;
}

export function randomFloat(min: number, max: number): number {
  return Math.random() * (max - min) + min;
}

export function randomElement<T>(array: T[]): T {
  return array[Math.floor(Math.random() * array.length)];
}

export function weightedRandom<T extends string>(
  weights: Record<T, number>
): T {
  const entries = Object.entries(weights) as [T, number][];
  const total = entries.reduce((sum, [, weight]) => sum + weight, 0);
  let random = Math.random() * total;

  for (const [key, weight] of entries) {
    random -= weight;
    if (random <= 0) {
      return key;
    }
  }

  return entries[0][0];
}

export function probability(chance: number): boolean {
  return Math.random() < chance;
}
```

**Step 3: Update index exports**

Update `packages/common/src/index.ts`:
```typescript
export * from "./types/events.js";
export * from "./types/game.js";
export * from "./broker/types.js";
export * from "./broker/redis-streams.js";
export * from "./utils/uuid.js";
export * from "./utils/random.js";
```

**Step 4: Build and verify**

```bash
cd packages/common
pnpm build
```

**Step 5: Commit**

```bash
git add .
git commit -m "feat(common): add UUID and random utility functions"
```

---

## Task 6: Game Emulator - Package Setup

**Files:**
- Create: `packages/game-emulator/package.json`
- Create: `packages/game-emulator/tsconfig.json`
- Create: `packages/game-emulator/src/index.ts`

**Step 1: Create package.json**

Create `packages/game-emulator/package.json`:
```json
{
  "name": "@game-pipeline/game-emulator",
  "version": "0.1.0",
  "type": "module",
  "main": "dist/index.js",
  "bin": {
    "game-emulator": "dist/index.js"
  },
  "scripts": {
    "build": "tsc",
    "clean": "rm -rf dist",
    "start": "node dist/index.js",
    "dev": "tsc && node dist/index.js"
  },
  "dependencies": {
    "@game-pipeline/common": "workspace:*"
  },
  "devDependencies": {
    "@types/node": "^20.10.0",
    "typescript": "^5.3.0"
  }
}
```

**Step 2: Create tsconfig.json**

Create `packages/game-emulator/tsconfig.json`:
```json
{
  "extends": "../../tsconfig.base.json",
  "compilerOptions": {
    "outDir": "dist",
    "rootDir": "src"
  },
  "include": ["src/**/*"]
}
```

**Step 3: Create entry point stub**

Create `packages/game-emulator/src/index.ts`:
```typescript
#!/usr/bin/env node

console.log("Game Emulator starting...");
```

**Step 4: Install and build**

```bash
pnpm install
cd packages/game-emulator
pnpm build
```

**Step 5: Commit**

```bash
git add .
git commit -m "feat(game-emulator): initialise package structure"
```

---

## Task 7: Game Emulator - Configuration

**Files:**
- Create: `packages/game-emulator/src/config.ts`

**Step 1: Create configuration**

Create `packages/game-emulator/src/config.ts`:
```typescript
import { Playstyle } from "@game-pipeline/common";

export interface EmulatorConfig {
  // Server settings
  serverId: string;
  playerCount: number;
  tickRateMs: number;
  mapId: string;

  // Session settings
  sessionDurationRange: [number, number]; // [min, max] in ms
  extractionChance: number;

  // Event probabilities (per tick)
  eventProbabilities: {
    lootSpawn: number;
    playerMovement: number;
    combatEncounter: number;
    playerExtract: number;
  };

  // Playstyle distribution
  playstyleDistribution: Record<Playstyle, number>;

  // Redis connection
  redis: {
    host: string;
    port: number;
  };

  // Stream name
  streamName: string;
}

export const defaultConfig: EmulatorConfig = {
  serverId: "",
  playerCount: 15,
  tickRateMs: 500,
  mapId: "factory",
  sessionDurationRange: [60000, 180000], // 1-3 minutes for faster testing
  extractionChance: 0.4,
  eventProbabilities: {
    lootSpawn: 0.05,
    playerMovement: 0.6,
    combatEncounter: 0.15,
    playerExtract: 0.03,
  },
  playstyleDistribution: {
    aggressive: 0.25,
    cautious: 0.25,
    looter: 0.3,
    balanced: 0.2,
  },
  redis: {
    host: "localhost",
    port: 6379,
  },
  streamName: "game:events",
};

export function loadConfig(overrides: Partial<EmulatorConfig> = {}): EmulatorConfig {
  return {
    ...defaultConfig,
    ...overrides,
    redis: { ...defaultConfig.redis, ...overrides.redis },
    eventProbabilities: {
      ...defaultConfig.eventProbabilities,
      ...overrides.eventProbabilities,
    },
    playstyleDistribution: {
      ...defaultConfig.playstyleDistribution,
      ...overrides.playstyleDistribution,
    },
  };
}
```

**Step 2: Commit**

```bash
git add .
git commit -m "feat(game-emulator): add configuration module"
```

---

## Task 8: Game Emulator - Player and World State

**Files:**
- Create: `packages/game-emulator/src/state/player-state.ts`
- Create: `packages/game-emulator/src/state/world-state.ts`

**Step 1: Create PlayerState**

Create `packages/game-emulator/src/state/player-state.ts`:
```typescript
import {
  Vector3,
  Playstyle,
  Item,
  Zone,
  generatePlayerId,
  generateSessionId,
  randomElement,
  WEAPONS,
} from "@game-pipeline/common";

export interface PlayerState {
  playerId: string;
  sessionId: string;
  position: Vector3;
  currentZone: Zone;
  inventory: Item[];
  health: number;
  playstyle: Playstyle;
  skillRating: number;
  sessionStartTime: Date;
  loadout: string[];
  damageDealt: number;
  damageReceived: number;
  kills: number;
  deaths: number;
  zonesVisited: Set<string>;
}

export function createPlayer(
  playstyle: Playstyle,
  spawnZone: Zone
): PlayerState {
  const loadout = [
    randomElement(WEAPONS),
    "medkit",
    "ammo_box",
  ];

  return {
    playerId: generatePlayerId(),
    sessionId: generateSessionId(),
    position: { ...spawnZone.position },
    currentZone: spawnZone,
    inventory: [],
    health: 100,
    playstyle,
    skillRating: Math.random() * 0.5 + 0.5, // 0.5 to 1.0
    sessionStartTime: new Date(),
    loadout,
    damageDealt: 0,
    damageReceived: 0,
    kills: 0,
    deaths: 0,
    zonesVisited: new Set([spawnZone.zoneId]),
  };
}

export function calculateInventoryValue(player: PlayerState): number {
  return player.inventory.reduce((sum, item) => sum + item.value, 0);
}

export function getSessionDuration(player: PlayerState): number {
  return Date.now() - player.sessionStartTime.getTime();
}
```

**Step 2: Create WorldState**

Create `packages/game-emulator/src/state/world-state.ts`:
```typescript
import {
  Zone,
  Item,
  MapConfig,
  FACTORY_MAP,
  generateItemId,
  randomElement,
  LOOT_TABLE,
} from "@game-pipeline/common";
import { PlayerState } from "./player-state.js";

export interface LootSpawn {
  item: Item;
  zone: Zone;
  spawnedAt: Date;
}

export interface WorldState {
  serverId: string;
  map: MapConfig;
  lootSpawns: LootSpawn[];
  activePlayers: Map<string, PlayerState>;
}

export function createWorldState(serverId: string, mapId: string): WorldState {
  const map = mapId === "factory" ? FACTORY_MAP : FACTORY_MAP;

  return {
    serverId,
    map,
    lootSpawns: [],
    activePlayers: new Map(),
  };
}

export function spawnLoot(world: WorldState): LootSpawn | null {
  const zone = randomElement(world.map.zones.filter((z) => !z.isExtractionPoint));
  const lootTemplate = randomElement(LOOT_TABLE);

  const spawn: LootSpawn = {
    item: {
      itemId: generateItemId(),
      ...lootTemplate,
    },
    zone,
    spawnedAt: new Date(),
  };

  world.lootSpawns.push(spawn);
  return spawn;
}

export function removeLoot(world: WorldState, itemId: string): void {
  world.lootSpawns = world.lootSpawns.filter((s) => s.item.itemId !== itemId);
}

export function getPlayersInZone(world: WorldState, zoneId: string): PlayerState[] {
  return Array.from(world.activePlayers.values()).filter(
    (p) => p.currentZone.zoneId === zoneId
  );
}

export function getLootInZone(world: WorldState, zoneId: string): LootSpawn[] {
  return world.lootSpawns.filter((s) => s.zone.zoneId === zoneId);
}

export function getSpawnZones(world: WorldState): Zone[] {
  return world.map.zones.filter(
    (z) => z.zoneId.startsWith("spawn") || z.dangerLevel < 0.2
  );
}

export function getExtractionZones(world: WorldState): Zone[] {
  return world.map.zones.filter((z) => z.isExtractionPoint);
}

export function getAdjacentZones(world: WorldState, currentZone: Zone): Zone[] {
  // Simple distance-based adjacency
  return world.map.zones.filter((z) => {
    if (z.zoneId === currentZone.zoneId) return false;
    const dx = z.position.x - currentZone.position.x;
    const dz = z.position.z - currentZone.position.z;
    const distance = Math.sqrt(dx * dx + dz * dz);
    return distance < 200; // Adjacent if within 200 units
  });
}
```

**Step 3: Commit**

```bash
git add .
git commit -m "feat(game-emulator): add player and world state management"
```

---

## Task 9: Game Emulator - Event Factory

**Files:**
- Create: `packages/game-emulator/src/events/event-factory.ts`

**Step 1: Create event factory**

Create `packages/game-emulator/src/events/event-factory.ts`:
```typescript
import {
  GameEvent,
  EventTypes,
  SessionStartPayload,
  SessionEndPayload,
  MovementPayload,
  LootPickupPayload,
  LootDropPayload,
  CombatDamagePayload,
  CombatKillPayload,
  generateEventId,
  Item,
  Zone,
} from "@game-pipeline/common";
import { PlayerState, calculateInventoryValue, getSessionDuration } from "../state/player-state.js";

function createBaseEvent<T>(
  serverId: string,
  player: PlayerState,
  eventType: string,
  payload: T
): GameEvent<T> {
  return {
    eventId: generateEventId(),
    eventType,
    timestamp: new Date(),
    serverId,
    sessionId: player.sessionId,
    playerId: player.playerId,
    payload,
    metadata: {
      gameType: "extraction",
      version: "1.0.0",
    },
  };
}

export function createSessionStartEvent(
  serverId: string,
  player: PlayerState
): GameEvent<SessionStartPayload> {
  return createBaseEvent(serverId, player, EventTypes.SESSION_START, {
    mapId: player.currentZone.zoneId.includes("spawn") ? "factory" : "factory",
    loadout: player.loadout,
    spawnPoint: player.currentZone.zoneId,
  });
}

export function createSessionEndEvent(
  serverId: string,
  player: PlayerState,
  outcome: "extracted" | "died" | "disconnected"
): GameEvent<SessionEndPayload> {
  return createBaseEvent(serverId, player, EventTypes.SESSION_END, {
    outcome,
    duration: getSessionDuration(player),
    lootValue: calculateInventoryValue(player),
  });
}

export function createMovementEvent(
  serverId: string,
  player: PlayerState,
  fromZone: Zone | null,
  toZone: Zone
): GameEvent<MovementPayload> {
  return createBaseEvent(serverId, player, EventTypes.PLAYER_MOVEMENT, {
    zoneId: toZone.zoneId,
    fromZone: fromZone?.zoneId ?? null,
    position: { ...player.position },
  });
}

export function createLootPickupEvent(
  serverId: string,
  player: PlayerState,
  item: Item
): GameEvent<LootPickupPayload> {
  return createBaseEvent(serverId, player, EventTypes.PLAYER_LOOT_PICKUP, {
    itemId: item.itemId,
    itemType: item.itemType,
    rarity: item.rarity,
    value: item.value,
  });
}

export function createLootDropEvent(
  serverId: string,
  player: PlayerState,
  item: Item,
  reason: "manual" | "death" | "trade"
): GameEvent<LootDropPayload> {
  return createBaseEvent(serverId, player, EventTypes.PLAYER_LOOT_DROP, {
    itemId: item.itemId,
    reason,
  });
}

export function createCombatDamageEvent(
  serverId: string,
  player: PlayerState,
  targetId: string,
  weapon: string,
  damage: number,
  distance: number
): GameEvent<CombatDamagePayload> {
  return createBaseEvent(serverId, player, EventTypes.PLAYER_COMBAT_DAMAGE, {
    targetId,
    weapon,
    damage,
    bodyPart: Math.random() < 0.1 ? "head" : Math.random() < 0.5 ? "torso" : "limbs",
    distance,
  });
}

export function createCombatKillEvent(
  serverId: string,
  player: PlayerState,
  targetId: string,
  weapon: string,
  distance: number
): GameEvent<CombatKillPayload> {
  return createBaseEvent(serverId, player, EventTypes.PLAYER_COMBAT_KILL, {
    targetId,
    weapon,
    distance,
  });
}
```

**Step 2: Commit**

```bash
git add .
git commit -m "feat(game-emulator): add event factory for creating game events"
```

---

## Task 10: Game Emulator - Core Simulation Logic

**Files:**
- Create: `packages/game-emulator/src/emulator.ts`

**Step 1: Create emulator class**

Create `packages/game-emulator/src/emulator.ts`:
```typescript
import {
  RedisStreamsBroker,
  GameEvent,
  weightedRandom,
  probability,
  randomElement,
  randomInt,
  generateServerId,
  Playstyle,
} from "@game-pipeline/common";
import { EmulatorConfig } from "./config.js";
import {
  PlayerState,
  createPlayer,
  calculateInventoryValue,
  getSessionDuration,
} from "./state/player-state.js";
import {
  WorldState,
  createWorldState,
  spawnLoot,
  removeLoot,
  getPlayersInZone,
  getLootInZone,
  getSpawnZones,
  getExtractionZones,
  getAdjacentZones,
} from "./state/world-state.js";
import {
  createSessionStartEvent,
  createSessionEndEvent,
  createMovementEvent,
  createLootPickupEvent,
  createCombatDamageEvent,
  createCombatKillEvent,
} from "./events/event-factory.js";

type PlayerAction = "move" | "loot" | "combat" | "extract" | "idle";

export class GameEmulator {
  private config: EmulatorConfig;
  private broker: RedisStreamsBroker;
  private world: WorldState;
  private tickInterval: NodeJS.Timeout | null = null;
  private isRunning = false;
  private tickCount = 0;
  private eventsPublished = 0;

  constructor(config: EmulatorConfig) {
    this.config = {
      ...config,
      serverId: config.serverId || generateServerId(),
    };
    this.broker = new RedisStreamsBroker(config.redis);
    this.world = createWorldState(this.config.serverId, this.config.mapId);
  }

  async start(): Promise<void> {
    console.log(`Starting game emulator for server ${this.config.serverId}`);
    await this.broker.connect();
    console.log("Connected to Redis");

    await this.spawnInitialPlayers();
    console.log(`Spawned ${this.world.activePlayers.size} players`);

    this.isRunning = true;
    this.tickInterval = setInterval(() => this.tick(), this.config.tickRateMs);
    console.log(`Simulation running at ${1000 / this.config.tickRateMs} ticks/second`);
  }

  async stop(): Promise<void> {
    console.log("Stopping emulator...");
    this.isRunning = false;
    if (this.tickInterval) {
      clearInterval(this.tickInterval);
      this.tickInterval = null;
    }
    await this.broker.disconnect();
    console.log(`Emulator stopped. Total events published: ${this.eventsPublished}`);
  }

  private async spawnInitialPlayers(): Promise<void> {
    const spawnZones = getSpawnZones(this.world);

    for (let i = 0; i < this.config.playerCount; i++) {
      const playstyle = weightedRandom(this.config.playstyleDistribution);
      const spawnZone = randomElement(spawnZones);
      const player = createPlayer(playstyle, spawnZone);

      this.world.activePlayers.set(player.playerId, player);
      await this.publishEvent(createSessionStartEvent(this.config.serverId, player));
    }
  }

  private async tick(): Promise<void> {
    this.tickCount++;

    // World events
    if (probability(this.config.eventProbabilities.lootSpawn)) {
      spawnLoot(this.world);
    }

    // Player actions
    const players = Array.from(this.world.activePlayers.values());
    for (const player of players) {
      await this.simulatePlayerBehaviour(player);
    }

    // Check for session completions
    await this.checkSessionCompletions();

    // Respawn players if needed
    await this.maintainPlayerCount();

    // Log progress periodically
    if (this.tickCount % 100 === 0) {
      console.log(
        `Tick ${this.tickCount}: ${this.world.activePlayers.size} players, ${this.eventsPublished} events`
      );
    }
  }

  private async simulatePlayerBehaviour(player: PlayerState): Promise<void> {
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
      case "idle":
        // Do nothing
        break;
    }
  }

  private decideAction(player: PlayerState): PlayerAction {
    const weights: Record<PlayerAction, number> = {
      move: this.config.eventProbabilities.playerMovement,
      loot: 0.2,
      combat: this.config.eventProbabilities.combatEncounter,
      extract: this.config.eventProbabilities.playerExtract,
      idle: 0.1,
    };

    // Adjust based on context
    const nearbyLoot = getLootInZone(this.world, player.currentZone.zoneId);
    const nearbyPlayers = getPlayersInZone(this.world, player.currentZone.zoneId).filter(
      (p) => p.playerId !== player.playerId
    );

    if (nearbyLoot.length > 0) {
      weights.loot *= 3;
      if (player.playstyle === "looter") weights.loot *= 2;
    }

    if (nearbyPlayers.length > 0) {
      if (player.playstyle === "aggressive") weights.combat *= 3;
      if (player.playstyle === "cautious") weights.move *= 2;
    }

    const extractionZones = getExtractionZones(this.world);
    const atExtraction = extractionZones.some(
      (z) => z.zoneId === player.currentZone.zoneId
    );
    const hasLoot = player.inventory.length > 0;
    const sessionDuration = getSessionDuration(player);

    if (atExtraction && hasLoot) {
      weights.extract *= 5;
    }

    if (sessionDuration > this.config.sessionDurationRange[0]) {
      weights.extract *= 2;
    }

    return weightedRandom(weights);
  }

  private async movePlayer(player: PlayerState): Promise<void> {
    const adjacentZones = getAdjacentZones(this.world, player.currentZone);
    if (adjacentZones.length === 0) return;

    // Weight zones by playstyle
    let targetZone = randomElement(adjacentZones);

    if (player.playstyle === "looter") {
      const highLootZones = adjacentZones.filter((z) => z.lootDensity > 0.5);
      if (highLootZones.length > 0) targetZone = randomElement(highLootZones);
    } else if (player.playstyle === "cautious") {
      const safeZones = adjacentZones.filter((z) => z.dangerLevel < 0.4);
      if (safeZones.length > 0) targetZone = randomElement(safeZones);
    }

    const fromZone = player.currentZone;
    player.currentZone = targetZone;
    player.position = { ...targetZone.position };
    player.zonesVisited.add(targetZone.zoneId);

    await this.publishEvent(
      createMovementEvent(this.config.serverId, player, fromZone, targetZone)
    );
  }

  private async attemptLoot(player: PlayerState): Promise<void> {
    const nearbyLoot = getLootInZone(this.world, player.currentZone.zoneId);
    if (nearbyLoot.length === 0) return;

    const lootSpawn = randomElement(nearbyLoot);
    player.inventory.push(lootSpawn.item);
    removeLoot(this.world, lootSpawn.item.itemId);

    await this.publishEvent(
      createLootPickupEvent(this.config.serverId, player, lootSpawn.item)
    );
  }

  private async engageCombat(player: PlayerState): Promise<void> {
    const nearbyPlayers = getPlayersInZone(
      this.world,
      player.currentZone.zoneId
    ).filter((p) => p.playerId !== player.playerId);

    if (nearbyPlayers.length === 0) return;

    const target = randomElement(nearbyPlayers);
    const weapon = randomElement(player.loadout.filter((l) => l !== "medkit" && l !== "ammo_box")) || "pistol";
    const damage = randomInt(15, 45);
    const distance = randomInt(5, 50);

    player.damageDealt += damage;
    target.damageReceived += damage;
    target.health -= damage;

    await this.publishEvent(
      createCombatDamageEvent(
        this.config.serverId,
        player,
        target.playerId,
        weapon,
        damage,
        distance
      )
    );

    // Check for kill
    if (target.health <= 0) {
      player.kills++;
      target.deaths++;

      await this.publishEvent(
        createCombatKillEvent(
          this.config.serverId,
          player,
          target.playerId,
          weapon,
          distance
        )
      );

      // End target's session
      await this.publishEvent(
        createSessionEndEvent(this.config.serverId, target, "died")
      );
      this.world.activePlayers.delete(target.playerId);
    }
  }

  private async attemptExtraction(player: PlayerState): Promise<void> {
    const extractionZones = getExtractionZones(this.world);
    const atExtraction = extractionZones.some(
      (z) => z.zoneId === player.currentZone.zoneId
    );

    if (!atExtraction) {
      // Move towards extraction
      const nearestExtraction = randomElement(extractionZones);
      player.currentZone = nearestExtraction;
      player.position = { ...nearestExtraction.position };
      return;
    }

    // Successfully extract
    await this.publishEvent(
      createSessionEndEvent(this.config.serverId, player, "extracted")
    );
    this.world.activePlayers.delete(player.playerId);
  }

  private async checkSessionCompletions(): Promise<void> {
    const now = Date.now();
    const maxDuration = this.config.sessionDurationRange[1];

    for (const player of this.world.activePlayers.values()) {
      const duration = now - player.sessionStartTime.getTime();
      if (duration > maxDuration) {
        // Force extraction or timeout
        await this.publishEvent(
          createSessionEndEvent(this.config.serverId, player, "extracted")
        );
        this.world.activePlayers.delete(player.playerId);
      }
    }
  }

  private async maintainPlayerCount(): Promise<void> {
    while (this.world.activePlayers.size < this.config.playerCount) {
      const playstyle = weightedRandom(this.config.playstyleDistribution);
      const spawnZones = getSpawnZones(this.world);
      const spawnZone = randomElement(spawnZones);
      const player = createPlayer(playstyle, spawnZone);

      this.world.activePlayers.set(player.playerId, player);
      await this.publishEvent(
        createSessionStartEvent(this.config.serverId, player)
      );
    }
  }

  private async publishEvent(event: GameEvent): Promise<void> {
    await this.broker.publish(this.config.streamName, event);
    this.eventsPublished++;
  }

  getStats(): { tickCount: number; eventsPublished: number; activePlayers: number } {
    return {
      tickCount: this.tickCount,
      eventsPublished: this.eventsPublished,
      activePlayers: this.world.activePlayers.size,
    };
  }
}
```

**Step 2: Commit**

```bash
git add .
git commit -m "feat(game-emulator): implement core simulation logic"
```

---

## Task 11: Game Emulator - CLI Entry Point

**Files:**
- Modify: `packages/game-emulator/src/index.ts`

**Step 1: Update entry point**

Update `packages/game-emulator/src/index.ts`:
```typescript
#!/usr/bin/env node

import { GameEmulator } from "./emulator.js";
import { loadConfig } from "./config.js";

async function main(): Promise<void> {
  const config = loadConfig({
    playerCount: parseInt(process.env.PLAYER_COUNT || "15", 10),
    tickRateMs: parseInt(process.env.TICK_RATE_MS || "500", 10),
    redis: {
      host: process.env.REDIS_HOST || "localhost",
      port: parseInt(process.env.REDIS_PORT || "6379", 10),
    },
  });

  const emulator = new GameEmulator(config);

  // Handle graceful shutdown
  process.on("SIGINT", async () => {
    console.log("\nReceived SIGINT, shutting down...");
    await emulator.stop();
    process.exit(0);
  });

  process.on("SIGTERM", async () => {
    console.log("\nReceived SIGTERM, shutting down...");
    await emulator.stop();
    process.exit(0);
  });

  try {
    await emulator.start();
    console.log("Emulator running. Press Ctrl+C to stop.");
  } catch (error) {
    console.error("Failed to start emulator:", error);
    process.exit(1);
  }
}

main().catch(console.error);
```

**Step 2: Build and test**

```bash
cd packages/game-emulator
pnpm build
```

**Step 3: Commit**

```bash
git add .
git commit -m "feat(game-emulator): add CLI entry point with graceful shutdown"
```

---

## Task 12: Ingestion Service - Package Setup

**Files:**
- Create: `packages/ingestion-service/package.json`
- Create: `packages/ingestion-service/tsconfig.json`
- Create: `packages/ingestion-service/src/index.ts`

**Step 1: Create package.json**

Create `packages/ingestion-service/package.json`:
```json
{
  "name": "@game-pipeline/ingestion-service",
  "version": "0.1.0",
  "type": "module",
  "main": "dist/index.js",
  "scripts": {
    "build": "tsc",
    "clean": "rm -rf dist",
    "start": "node dist/index.js",
    "dev": "tsc && node dist/index.js"
  },
  "dependencies": {
    "@game-pipeline/common": "workspace:*",
    "@clickhouse/client": "^0.2.0",
    "@qdrant/js-client-rest": "^1.7.0",
    "pg": "^8.11.0"
  },
  "devDependencies": {
    "@types/node": "^20.10.0",
    "@types/pg": "^8.10.0",
    "typescript": "^5.3.0"
  }
}
```

**Step 2: Create tsconfig.json**

Create `packages/ingestion-service/tsconfig.json`:
```json
{
  "extends": "../../tsconfig.base.json",
  "compilerOptions": {
    "outDir": "dist",
    "rootDir": "src"
  },
  "include": ["src/**/*"]
}
```

**Step 3: Create entry point stub**

Create `packages/ingestion-service/src/index.ts`:
```typescript
#!/usr/bin/env node

console.log("Ingestion Service starting...");
```

**Step 4: Install and build**

```bash
pnpm install
cd packages/ingestion-service
pnpm build
```

**Step 5: Commit**

```bash
git add .
git commit -m "feat(ingestion-service): initialise package structure"
```

---

## Task 13: Ingestion Service - Database Clients

**Files:**
- Create: `packages/ingestion-service/src/clients/timescale.ts`
- Create: `packages/ingestion-service/src/clients/clickhouse.ts`
- Create: `packages/ingestion-service/src/clients/qdrant.ts`

**Step 1: Create TimescaleDB client**

Create `packages/ingestion-service/src/clients/timescale.ts`:
```typescript
import pg from "pg";
import { GameEvent } from "@game-pipeline/common";

const { Pool } = pg;

export interface TimescaleConfig {
  host: string;
  port: number;
  user: string;
  password: string;
  database: string;
}

export class TimescaleClient {
  private pool: pg.Pool;

  constructor(config: TimescaleConfig) {
    this.pool = new Pool({
      host: config.host,
      port: config.port,
      user: config.user,
      password: config.password,
      database: config.database,
    });
  }

  async connect(): Promise<void> {
    await this.pool.query("SELECT 1");
  }

  async disconnect(): Promise<void> {
    await this.pool.end();
  }

  async insertEvent(event: GameEvent): Promise<void> {
    await this.pool.query(
      `INSERT INTO game_events (event_id, event_type, timestamp, server_id, session_id, player_id, payload, metadata)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
      [
        event.eventId,
        event.eventType,
        event.timestamp,
        event.serverId,
        event.sessionId,
        event.playerId,
        JSON.stringify(event.payload),
        JSON.stringify(event.metadata),
      ]
    );
  }

  async upsertSession(
    sessionId: string,
    playerId: string,
    serverId: string,
    mapId: string,
    startedAt: Date
  ): Promise<void> {
    await this.pool.query(
      `INSERT INTO player_sessions (session_id, player_id, server_id, map_id, started_at)
       VALUES ($1, $2, $3, $4, $5)
       ON CONFLICT (session_id) DO NOTHING`,
      [sessionId, playerId, serverId, mapId, startedAt]
    );
  }

  async endSession(
    sessionId: string,
    endedAt: Date,
    outcome: string,
    lootValue: number,
    kills: number,
    deaths: number
  ): Promise<void> {
    await this.pool.query(
      `UPDATE player_sessions
       SET ended_at = $2, outcome = $3, total_loot_value = $4, kills = $5, deaths = $6
       WHERE session_id = $1`,
      [sessionId, endedAt, outcome, lootValue, kills, deaths]
    );
  }
}
```

**Step 2: Create ClickHouse client**

Create `packages/ingestion-service/src/clients/clickhouse.ts`:
```typescript
import { createClient, ClickHouseClient } from "@clickhouse/client";
import { GameEvent, EventTypes } from "@game-pipeline/common";

export interface ClickHouseConfig {
  host: string;
  port: number;
  username: string;
  password: string;
  database: string;
}

interface SessionData {
  kills: number;
  deaths: number;
  damageDealt: number;
  damageReceived: number;
  lootCollected: number;
  lootValue: number;
  zonesVisited: string[];
  weaponsUsed: string[];
}

export class ClickHouseClientWrapper {
  private client: ClickHouseClient;
  private sessionData: Map<string, SessionData> = new Map();

  constructor(config: ClickHouseConfig) {
    this.client = createClient({
      host: `http://${config.host}:${config.port}`,
      username: config.username,
      password: config.password,
      database: config.database,
    });
  }

  async connect(): Promise<void> {
    await this.client.ping();
  }

  async disconnect(): Promise<void> {
    await this.client.close();
  }

  async processEvent(event: GameEvent): Promise<void> {
    // Track session data for aggregation
    if (!this.sessionData.has(event.sessionId)) {
      this.sessionData.set(event.sessionId, {
        kills: 0,
        deaths: 0,
        damageDealt: 0,
        damageReceived: 0,
        lootCollected: 0,
        lootValue: 0,
        zonesVisited: [],
        weaponsUsed: [],
      });
    }
    const data = this.sessionData.get(event.sessionId)!;

    switch (event.eventType) {
      case EventTypes.PLAYER_COMBAT_DAMAGE:
        await this.insertCombatEvent(event);
        data.damageDealt += (event.payload as { damage: number }).damage;
        const weapon = (event.payload as { weapon: string }).weapon;
        if (!data.weaponsUsed.includes(weapon)) {
          data.weaponsUsed.push(weapon);
        }
        break;

      case EventTypes.PLAYER_COMBAT_KILL:
        await this.insertCombatEvent(event);
        data.kills++;
        break;

      case EventTypes.PLAYER_LOOT_PICKUP:
        await this.insertLootEvent(event, "pickup");
        data.lootCollected++;
        data.lootValue += (event.payload as { value: number }).value;
        break;

      case EventTypes.PLAYER_MOVEMENT:
        const zoneId = (event.payload as { zoneId: string }).zoneId;
        if (!data.zonesVisited.includes(zoneId)) {
          data.zonesVisited.push(zoneId);
        }
        break;

      case EventTypes.SESSION_END:
        await this.insertSessionAnalytics(event, data);
        this.sessionData.delete(event.sessionId);
        break;
    }
  }

  private async insertCombatEvent(event: GameEvent): Promise<void> {
    const payload = event.payload as {
      targetId: string;
      weapon: string;
      damage?: number;
      distance: number;
    };

    await this.client.insert({
      table: "combat_events",
      values: [
        {
          event_id: event.eventId,
          timestamp: event.timestamp,
          server_id: event.serverId,
          session_id: event.sessionId,
          player_id: event.playerId,
          target_id: payload.targetId,
          event_type: event.eventType.includes("kill") ? "kill" : "damage",
          zone_id: "",
          weapon: payload.weapon,
          damage: payload.damage || 0,
          distance: payload.distance,
        },
      ],
      format: "JSONEachRow",
    });
  }

  private async insertLootEvent(
    event: GameEvent,
    action: string
  ): Promise<void> {
    const payload = event.payload as {
      itemId: string;
      itemType: string;
      rarity: string;
      value: number;
    };

    await this.client.insert({
      table: "loot_events",
      values: [
        {
          event_id: event.eventId,
          timestamp: event.timestamp,
          server_id: event.serverId,
          session_id: event.sessionId,
          player_id: event.playerId,
          action,
          item_id: payload.itemId,
          item_type: payload.itemType,
          rarity: payload.rarity,
          value: payload.value,
          zone_id: "",
        },
      ],
      format: "JSONEachRow",
    });
  }

  private async insertSessionAnalytics(
    event: GameEvent,
    data: SessionData
  ): Promise<void> {
    const payload = event.payload as {
      outcome: string;
      duration: number;
      lootValue: number;
    };

    await this.client.insert({
      table: "session_analytics",
      values: [
        {
          session_id: event.sessionId,
          player_id: event.playerId,
          server_id: event.serverId,
          map_id: "factory",
          started_at: new Date(event.timestamp.getTime() - payload.duration),
          duration_seconds: Math.floor(payload.duration / 1000),
          outcome: payload.outcome,
          kills: data.kills,
          deaths: data.deaths,
          damage_dealt: data.damageDealt,
          damage_received: data.damageReceived,
          loot_collected: data.lootCollected,
          loot_value: payload.lootValue,
          zones_visited: data.zonesVisited,
          weapons_used: data.weaponsUsed,
        },
      ],
      format: "JSONEachRow",
    });
  }
}
```

**Step 3: Create Qdrant client**

Create `packages/ingestion-service/src/clients/qdrant.ts`:
```typescript
import { QdrantClient } from "@qdrant/js-client-rest";
import { GameEvent, EventTypes } from "@game-pipeline/common";

export interface QdrantConfig {
  host: string;
  port: number;
}

interface SessionMetrics {
  playerId: string;
  mapId: string;
  kills: number;
  deaths: number;
  damageDealt: number;
  damageReceived: number;
  lootCollected: number;
  lootValue: number;
  zonesVisited: number;
  sessionDuration: number;
}

export class QdrantClientWrapper {
  private client: QdrantClient;
  private collectionName = "player_sessions";
  private sessionMetrics: Map<string, SessionMetrics> = new Map();

  constructor(config: QdrantConfig) {
    this.client = new QdrantClient({
      host: config.host,
      port: config.port,
    });
  }

  async connect(): Promise<void> {
    // Create collection if it doesn't exist
    const collections = await this.client.getCollections();
    const exists = collections.collections.some(
      (c) => c.name === this.collectionName
    );

    if (!exists) {
      await this.client.createCollection(this.collectionName, {
        vectors: { size: 64, distance: "Cosine" },
      });
    }
  }

  async disconnect(): Promise<void> {
    // Qdrant client doesn't need explicit disconnection
  }

  async processEvent(event: GameEvent): Promise<void> {
    if (!this.sessionMetrics.has(event.sessionId)) {
      this.sessionMetrics.set(event.sessionId, {
        playerId: event.playerId,
        mapId: "factory",
        kills: 0,
        deaths: 0,
        damageDealt: 0,
        damageReceived: 0,
        lootCollected: 0,
        lootValue: 0,
        zonesVisited: 0,
        sessionDuration: 0,
      });
    }

    const metrics = this.sessionMetrics.get(event.sessionId)!;

    switch (event.eventType) {
      case EventTypes.PLAYER_COMBAT_KILL:
        metrics.kills++;
        break;

      case EventTypes.PLAYER_COMBAT_DAMAGE:
        metrics.damageDealt += (event.payload as { damage: number }).damage;
        break;

      case EventTypes.PLAYER_LOOT_PICKUP:
        metrics.lootCollected++;
        metrics.lootValue += (event.payload as { value: number }).value;
        break;

      case EventTypes.PLAYER_MOVEMENT:
        metrics.zonesVisited++;
        break;

      case EventTypes.SESSION_END:
        const payload = event.payload as {
          outcome: string;
          duration: number;
          lootValue: number;
        };
        metrics.sessionDuration = payload.duration;
        await this.insertSessionVector(event.sessionId, metrics, payload.outcome);
        this.sessionMetrics.delete(event.sessionId);
        break;
    }
  }

  private async insertSessionVector(
    sessionId: string,
    metrics: SessionMetrics,
    outcome: string
  ): Promise<void> {
    const vector = this.computeVector(metrics);
    const playstyle = this.classifyPlaystyle(metrics);

    await this.client.upsert(this.collectionName, {
      wait: true,
      points: [
        {
          id: sessionId.replace(/[^a-zA-Z0-9]/g, "").slice(0, 32),
          vector,
          payload: {
            sessionId,
            playerId: metrics.playerId,
            mapId: metrics.mapId,
            playstyle,
            outcome,
            sessionDuration: metrics.sessionDuration,
            totalLootValue: metrics.lootValue,
          },
        },
      ],
    });
  }

  private computeVector(metrics: SessionMetrics): number[] {
    // Normalise metrics to 0-1 range
    const maxKills = 10;
    const maxDamage = 500;
    const maxLoot = 100000;
    const maxZones = 20;
    const maxDuration = 300000; // 5 minutes

    const vector: number[] = new Array(64).fill(0);

    // Combat block (indices 0-15)
    vector[0] = Math.min(metrics.kills / maxKills, 1);
    vector[1] = Math.min(metrics.deaths / 3, 1);
    vector[2] = metrics.damageDealt / (metrics.damageDealt + metrics.damageReceived + 1);
    vector[3] = Math.min(metrics.damageDealt / maxDamage, 1);

    // Loot block (indices 16-31)
    vector[16] = Math.min(metrics.lootCollected / 20, 1);
    vector[17] = Math.min(metrics.lootValue / maxLoot, 1);

    // Movement block (indices 32-47)
    vector[32] = Math.min(metrics.zonesVisited / maxZones, 1);

    // Timing block (indices 48-63)
    vector[48] = Math.min(metrics.sessionDuration / maxDuration, 1);

    return vector;
  }

  private classifyPlaystyle(metrics: SessionMetrics): string {
    const killFocus = metrics.kills / (metrics.lootCollected + 1);
    const lootFocus = metrics.lootValue / (metrics.damageDealt + 1);

    if (killFocus > 1) return "aggressive";
    if (lootFocus > 100) return "looter";
    if (metrics.zonesVisited < 3) return "cautious";
    return "balanced";
  }
}
```

**Step 4: Commit**

```bash
git add .
git commit -m "feat(ingestion-service): add database clients for TimescaleDB, ClickHouse, and Qdrant"
```

---

## Task 14: Ingestion Service - Core Logic

**Files:**
- Create: `packages/ingestion-service/src/config.ts`
- Create: `packages/ingestion-service/src/ingestion.ts`
- Modify: `packages/ingestion-service/src/index.ts`

**Step 1: Create configuration**

Create `packages/ingestion-service/src/config.ts`:
```typescript
export interface IngestionConfig {
  redis: {
    host: string;
    port: number;
  };
  timescale: {
    host: string;
    port: number;
    user: string;
    password: string;
    database: string;
  };
  clickhouse: {
    host: string;
    port: number;
    username: string;
    password: string;
    database: string;
  };
  qdrant: {
    host: string;
    port: number;
  };
  streamName: string;
  consumerGroup: string;
  consumerId: string;
}

export const defaultConfig: IngestionConfig = {
  redis: {
    host: "localhost",
    port: 6379,
  },
  timescale: {
    host: "localhost",
    port: 5432,
    user: "gamedb",
    password: "gamedb",
    database: "game_events",
  },
  clickhouse: {
    host: "localhost",
    port: 8123,
    username: "gamedb",
    password: "gamedb",
    database: "game_analytics",
  },
  qdrant: {
    host: "localhost",
    port: 6333,
  },
  streamName: "game:events",
  consumerGroup: "ingestion-service",
  consumerId: "consumer-1",
};

export function loadConfig(): IngestionConfig {
  return {
    ...defaultConfig,
    redis: {
      host: process.env.REDIS_HOST || defaultConfig.redis.host,
      port: parseInt(process.env.REDIS_PORT || String(defaultConfig.redis.port), 10),
    },
    timescale: {
      host: process.env.TIMESCALE_HOST || defaultConfig.timescale.host,
      port: parseInt(process.env.TIMESCALE_PORT || String(defaultConfig.timescale.port), 10),
      user: process.env.TIMESCALE_USER || defaultConfig.timescale.user,
      password: process.env.TIMESCALE_PASSWORD || defaultConfig.timescale.password,
      database: process.env.TIMESCALE_DB || defaultConfig.timescale.database,
    },
    clickhouse: {
      host: process.env.CLICKHOUSE_HOST || defaultConfig.clickhouse.host,
      port: parseInt(process.env.CLICKHOUSE_PORT || String(defaultConfig.clickhouse.port), 10),
      username: process.env.CLICKHOUSE_USER || defaultConfig.clickhouse.username,
      password: process.env.CLICKHOUSE_PASSWORD || defaultConfig.clickhouse.password,
      database: process.env.CLICKHOUSE_DB || defaultConfig.clickhouse.database,
    },
    qdrant: {
      host: process.env.QDRANT_HOST || defaultConfig.qdrant.host,
      port: parseInt(process.env.QDRANT_PORT || String(defaultConfig.qdrant.port), 10),
    },
  };
}
```

**Step 2: Create ingestion service**

Create `packages/ingestion-service/src/ingestion.ts`:
```typescript
import {
  RedisStreamsBroker,
  GameEvent,
  EventTypes,
} from "@game-pipeline/common";
import { IngestionConfig } from "./config.js";
import { TimescaleClient } from "./clients/timescale.js";
import { ClickHouseClientWrapper } from "./clients/clickhouse.js";
import { QdrantClientWrapper } from "./clients/qdrant.js";

export class IngestionService {
  private config: IngestionConfig;
  private broker: RedisStreamsBroker;
  private timescale: TimescaleClient;
  private clickhouse: ClickHouseClientWrapper;
  private qdrant: QdrantClientWrapper;
  private eventsProcessed = 0;
  private isRunning = false;

  constructor(config: IngestionConfig) {
    this.config = config;
    this.broker = new RedisStreamsBroker(config.redis);
    this.timescale = new TimescaleClient(config.timescale);
    this.clickhouse = new ClickHouseClientWrapper(config.clickhouse);
    this.qdrant = new QdrantClientWrapper(config.qdrant);
  }

  async start(): Promise<void> {
    console.log("Starting ingestion service...");

    // Connect to all databases
    await this.broker.connect();
    console.log("Connected to Redis");

    await this.timescale.connect();
    console.log("Connected to TimescaleDB");

    await this.clickhouse.connect();
    console.log("Connected to ClickHouse");

    await this.qdrant.connect();
    console.log("Connected to Qdrant");

    this.isRunning = true;

    // Start consuming events
    await this.broker.subscribe(
      this.config.streamName,
      this.config.consumerGroup,
      this.config.consumerId,
      async (event, messageId) => {
        await this.processEvent(event, messageId);
      }
    );

    console.log("Ingestion service running...");
  }

  async stop(): Promise<void> {
    console.log("Stopping ingestion service...");
    this.isRunning = false;

    await this.broker.disconnect();
    await this.timescale.disconnect();
    await this.clickhouse.disconnect();
    await this.qdrant.disconnect();

    console.log(`Ingestion service stopped. Events processed: ${this.eventsProcessed}`);
  }

  private async processEvent(event: GameEvent, messageId: string): Promise<void> {
    try {
      // Always insert to TimescaleDB (source of truth)
      await this.timescale.insertEvent(event);

      // Handle session lifecycle
      if (event.eventType === EventTypes.SESSION_START) {
        const payload = event.payload as { mapId: string };
        await this.timescale.upsertSession(
          event.sessionId,
          event.playerId,
          event.serverId,
          payload.mapId,
          event.timestamp
        );
      } else if (event.eventType === EventTypes.SESSION_END) {
        const payload = event.payload as {
          outcome: string;
          lootValue: number;
        };
        await this.timescale.endSession(
          event.sessionId,
          event.timestamp,
          payload.outcome,
          payload.lootValue,
          0, // kills - would need to aggregate
          0  // deaths - would need to aggregate
        );
      }

      // Process for ClickHouse analytics
      await this.clickhouse.processEvent(event);

      // Process for Qdrant vectors
      await this.qdrant.processEvent(event);

      // Acknowledge message
      await this.broker.acknowledge(
        this.config.streamName,
        this.config.consumerGroup,
        messageId
      );

      this.eventsProcessed++;

      if (this.eventsProcessed % 100 === 0) {
        console.log(`Processed ${this.eventsProcessed} events`);
      }
    } catch (error) {
      console.error("Error processing event:", error);
      // Don't acknowledge - will be reprocessed
    }
  }
}
```

**Step 3: Update entry point**

Update `packages/ingestion-service/src/index.ts`:
```typescript
#!/usr/bin/env node

import { IngestionService } from "./ingestion.js";
import { loadConfig } from "./config.js";

async function main(): Promise<void> {
  const config = loadConfig();
  const service = new IngestionService(config);

  process.on("SIGINT", async () => {
    console.log("\nReceived SIGINT, shutting down...");
    await service.stop();
    process.exit(0);
  });

  process.on("SIGTERM", async () => {
    console.log("\nReceived SIGTERM, shutting down...");
    await service.stop();
    process.exit(0);
  });

  try {
    await service.start();
  } catch (error) {
    console.error("Failed to start ingestion service:", error);
    process.exit(1);
  }
}

main().catch(console.error);
```

**Step 4: Build**

```bash
cd packages/ingestion-service
pnpm build
```

**Step 5: Commit**

```bash
git add .
git commit -m "feat(ingestion-service): implement event ingestion and routing to all databases"
```

---

## Task 15: Query Service - Package Setup and Basic API

**Files:**
- Create: `packages/query-service/package.json`
- Create: `packages/query-service/tsconfig.json`
- Create: `packages/query-service/src/index.ts`
- Create: `packages/query-service/src/routes/timescale.ts`
- Create: `packages/query-service/src/routes/clickhouse.ts`
- Create: `packages/query-service/src/routes/qdrant.ts`

**Step 1: Create package.json**

Create `packages/query-service/package.json`:
```json
{
  "name": "@game-pipeline/query-service",
  "version": "0.1.0",
  "type": "module",
  "main": "dist/index.js",
  "scripts": {
    "build": "tsc",
    "clean": "rm -rf dist",
    "start": "node dist/index.js",
    "dev": "tsc && node dist/index.js"
  },
  "dependencies": {
    "@game-pipeline/common": "workspace:*",
    "@clickhouse/client": "^0.2.0",
    "@qdrant/js-client-rest": "^1.7.0",
    "express": "^4.18.0",
    "pg": "^8.11.0"
  },
  "devDependencies": {
    "@types/express": "^4.17.0",
    "@types/node": "^20.10.0",
    "@types/pg": "^8.10.0",
    "typescript": "^5.3.0"
  }
}
```

**Step 2: Create tsconfig.json**

Create `packages/query-service/tsconfig.json`:
```json
{
  "extends": "../../tsconfig.base.json",
  "compilerOptions": {
    "outDir": "dist",
    "rootDir": "src"
  },
  "include": ["src/**/*"]
}
```

**Step 3: Create TimescaleDB routes**

Create `packages/query-service/src/routes/timescale.ts`:
```typescript
import { Router } from "express";
import pg from "pg";

const { Pool } = pg;

export function createTimescaleRoutes(pool: pg.Pool): Router {
  const router = Router();

  // Get player's recent sessions
  router.get("/players/:playerId/sessions", async (req, res) => {
    try {
      const { playerId } = req.params;
      const result = await pool.query(
        `SELECT session_id, started_at, ended_at, outcome, total_loot_value, kills, deaths
         FROM player_sessions
         WHERE player_id = $1
         ORDER BY started_at DESC
         LIMIT 10`,
        [playerId]
      );
      res.json(result.rows);
    } catch (error) {
      res.status(500).json({ error: String(error) });
    }
  });

  // Get events for a session
  router.get("/sessions/:sessionId/events", async (req, res) => {
    try {
      const { sessionId } = req.params;
      const result = await pool.query(
        `SELECT event_id, event_type, timestamp, payload
         FROM game_events
         WHERE session_id = $1
         ORDER BY timestamp`,
        [sessionId]
      );
      res.json(result.rows);
    } catch (error) {
      res.status(500).json({ error: String(error) });
    }
  });

  // Get player's kill/death ratio over time
  router.get("/players/:playerId/kd-history", async (req, res) => {
    try {
      const { playerId } = req.params;
      const result = await pool.query(
        `SELECT
           time_bucket('1 hour', timestamp) AS hour,
           COUNT(*) FILTER (WHERE event_type = 'player.combat.kill') AS kills,
           COUNT(*) FILTER (WHERE event_type = 'player.combat.death') AS deaths
         FROM game_events
         WHERE player_id = $1 AND timestamp > NOW() - INTERVAL '24 hours'
         GROUP BY hour
         ORDER BY hour`,
        [playerId]
      );
      res.json(result.rows);
    } catch (error) {
      res.status(500).json({ error: String(error) });
    }
  });

  // Get recent events stream
  router.get("/events/recent", async (req, res) => {
    try {
      const limit = parseInt(req.query.limit as string) || 50;
      const result = await pool.query(
        `SELECT event_id, event_type, timestamp, player_id, session_id, payload
         FROM game_events
         ORDER BY timestamp DESC
         LIMIT $1`,
        [limit]
      );
      res.json(result.rows);
    } catch (error) {
      res.status(500).json({ error: String(error) });
    }
  });

  return router;
}
```

**Step 4: Create ClickHouse routes**

Create `packages/query-service/src/routes/clickhouse.ts`:
```typescript
import { Router } from "express";
import { ClickHouseClient } from "@clickhouse/client";

export function createClickHouseRoutes(client: ClickHouseClient): Router {
  const router = Router();

  // Get map extraction rates
  router.get("/analytics/maps", async (req, res) => {
    try {
      const result = await client.query({
        query: `
          SELECT
            map_id,
            count() AS total_sessions,
            countIf(outcome = 'extracted') AS extractions,
            round(countIf(outcome = 'extracted') / count(), 3) AS extraction_rate,
            round(avg(loot_value), 0) AS avg_loot_value,
            round(avg(duration_seconds), 0) AS avg_duration
          FROM session_analytics
          GROUP BY map_id
          ORDER BY extraction_rate DESC
        `,
        format: "JSONEachRow",
      });
      const data = await result.json();
      res.json(data);
    } catch (error) {
      res.status(500).json({ error: String(error) });
    }
  });

  // Get hot zones (most kills)
  router.get("/analytics/hot-zones", async (req, res) => {
    try {
      const result = await client.query({
        query: `
          SELECT
            zone_id,
            count() AS total_kills,
            round(avg(distance), 1) AS avg_engagement_distance,
            topK(3)(weapon) AS top_weapons
          FROM combat_events
          WHERE event_type = 'kill'
          GROUP BY zone_id
          ORDER BY total_kills DESC
          LIMIT 10
        `,
        format: "JSONEachRow",
      });
      const data = await result.json();
      res.json(data);
    } catch (error) {
      res.status(500).json({ error: String(error) });
    }
  });

  // Get loot economy stats
  router.get("/analytics/loot", async (req, res) => {
    try {
      const result = await client.query({
        query: `
          SELECT
            item_type,
            rarity,
            count() AS times_picked_up,
            sum(value) AS total_value,
            round(avg(value), 0) AS avg_value
          FROM loot_events
          WHERE action = 'pickup'
          GROUP BY item_type, rarity
          ORDER BY total_value DESC
          LIMIT 20
        `,
        format: "JSONEachRow",
      });
      const data = await result.json();
      res.json(data);
    } catch (error) {
      res.status(500).json({ error: String(error) });
    }
  });

  // Get player performance percentiles
  router.get("/analytics/percentiles", async (req, res) => {
    try {
      const result = await client.query({
        query: `
          SELECT
            round(quantile(0.5)(kills), 1) AS median_kills,
            round(quantile(0.9)(kills), 1) AS top_10_percent_kills,
            round(quantile(0.5)(loot_value), 0) AS median_loot,
            round(quantile(0.9)(loot_value), 0) AS top_10_percent_loot,
            round(avg(duration_seconds), 0) AS avg_session_duration
          FROM session_analytics
        `,
        format: "JSONEachRow",
      });
      const data = await result.json();
      res.json(data);
    } catch (error) {
      res.status(500).json({ error: String(error) });
    }
  });

  return router;
}
```

**Step 5: Create Qdrant routes**

Create `packages/query-service/src/routes/qdrant.ts`:
```typescript
import { Router } from "express";
import { QdrantClient } from "@qdrant/js-client-rest";

export function createQdrantRoutes(client: QdrantClient): Router {
  const router = Router();
  const collectionName = "player_sessions";

  // Find similar players
  router.get("/similarity/players/:sessionId", async (req, res) => {
    try {
      const { sessionId } = req.params;
      const limit = parseInt(req.query.limit as string) || 10;

      // First get the vector for this session
      const points = await client.retrieve(collectionName, {
        ids: [sessionId.replace(/[^a-zA-Z0-9]/g, "").slice(0, 32)],
        with_vector: true,
      });

      if (points.length === 0) {
        return res.status(404).json({ error: "Session not found" });
      }

      const vector = points[0].vector as number[];

      // Search for similar sessions
      const similar = await client.search(collectionName, {
        vector,
        limit,
        with_payload: true,
      });

      res.json(
        similar.map((s) => ({
          sessionId: s.payload?.sessionId,
          playerId: s.payload?.playerId,
          playstyle: s.payload?.playstyle,
          outcome: s.payload?.outcome,
          score: s.score,
        }))
      );
    } catch (error) {
      res.status(500).json({ error: String(error) });
    }
  });

  // Find sessions by playstyle
  router.get("/similarity/playstyle/:playstyle", async (req, res) => {
    try {
      const { playstyle } = req.params;
      const limit = parseInt(req.query.limit as string) || 20;

      const results = await client.scroll(collectionName, {
        filter: {
          must: [{ key: "playstyle", match: { value: playstyle } }],
        },
        limit,
        with_payload: true,
      });

      res.json(
        results.points.map((p) => ({
          sessionId: p.payload?.sessionId,
          playerId: p.payload?.playerId,
          outcome: p.payload?.outcome,
          totalLootValue: p.payload?.totalLootValue,
        }))
      );
    } catch (error) {
      res.status(500).json({ error: String(error) });
    }
  });

  // Get collection stats
  router.get("/similarity/stats", async (req, res) => {
    try {
      const info = await client.getCollection(collectionName);
      res.json({
        vectorCount: info.points_count,
        vectorSize: info.config.params.vectors,
      });
    } catch (error) {
      res.status(500).json({ error: String(error) });
    }
  });

  return router;
}
```

**Step 6: Create main entry point**

Create `packages/query-service/src/index.ts`:
```typescript
#!/usr/bin/env node

import express from "express";
import pg from "pg";
import { createClient } from "@clickhouse/client";
import { QdrantClient } from "@qdrant/js-client-rest";
import { createTimescaleRoutes } from "./routes/timescale.js";
import { createClickHouseRoutes } from "./routes/clickhouse.js";
import { createQdrantRoutes } from "./routes/qdrant.js";

const { Pool } = pg;

async function main(): Promise<void> {
  const app = express();
  const port = parseInt(process.env.PORT || "3000", 10);

  // Database connections
  const pgPool = new Pool({
    host: process.env.TIMESCALE_HOST || "localhost",
    port: parseInt(process.env.TIMESCALE_PORT || "5432", 10),
    user: process.env.TIMESCALE_USER || "gamedb",
    password: process.env.TIMESCALE_PASSWORD || "gamedb",
    database: process.env.TIMESCALE_DB || "game_events",
  });

  const clickhouse = createClient({
    host: `http://${process.env.CLICKHOUSE_HOST || "localhost"}:${process.env.CLICKHOUSE_PORT || "8123"}`,
    username: process.env.CLICKHOUSE_USER || "gamedb",
    password: process.env.CLICKHOUSE_PASSWORD || "gamedb",
    database: process.env.CLICKHOUSE_DB || "game_analytics",
  });

  const qdrant = new QdrantClient({
    host: process.env.QDRANT_HOST || "localhost",
    port: parseInt(process.env.QDRANT_PORT || "6333", 10),
  });

  // Test connections
  await pgPool.query("SELECT 1");
  console.log("Connected to TimescaleDB");

  await clickhouse.ping();
  console.log("Connected to ClickHouse");

  await qdrant.getCollections();
  console.log("Connected to Qdrant");

  // Routes
  app.use("/api/timescale", createTimescaleRoutes(pgPool));
  app.use("/api/clickhouse", createClickHouseRoutes(clickhouse));
  app.use("/api/qdrant", createQdrantRoutes(qdrant));

  // Health check
  app.get("/health", (req, res) => {
    res.json({ status: "ok" });
  });

  // API documentation
  app.get("/", (req, res) => {
    res.json({
      name: "Game Event Pipeline Query Service",
      endpoints: {
        timescale: {
          "/api/timescale/players/:playerId/sessions": "Get player sessions",
          "/api/timescale/sessions/:sessionId/events": "Get session events",
          "/api/timescale/players/:playerId/kd-history": "Get K/D ratio over time",
          "/api/timescale/events/recent": "Get recent events",
        },
        clickhouse: {
          "/api/clickhouse/analytics/maps": "Get map extraction rates",
          "/api/clickhouse/analytics/hot-zones": "Get combat hot zones",
          "/api/clickhouse/analytics/loot": "Get loot economy stats",
          "/api/clickhouse/analytics/percentiles": "Get performance percentiles",
        },
        qdrant: {
          "/api/qdrant/similarity/players/:sessionId": "Find similar players",
          "/api/qdrant/similarity/playstyle/:playstyle": "Find by playstyle",
          "/api/qdrant/similarity/stats": "Get vector collection stats",
        },
      },
    });
  });

  app.listen(port, () => {
    console.log(`Query service running on http://localhost:${port}`);
  });

  // Graceful shutdown
  process.on("SIGINT", async () => {
    console.log("\nShutting down...");
    await pgPool.end();
    await clickhouse.close();
    process.exit(0);
  });
}

main().catch(console.error);
```

**Step 7: Install and build**

```bash
pnpm install
cd packages/query-service
pnpm build
```

**Step 8: Commit**

```bash
git add .
git commit -m "feat(query-service): add REST API with routes for all three databases"
```

---

## Task 16: Root Scripts and README

**Files:**
- Modify: `package.json`
- Create: `README.md`

**Step 1: Update root package.json with convenience scripts**

Update `package.json`:
```json
{
  "name": "game-event-pipeline",
  "version": "0.1.0",
  "private": true,
  "type": "module",
  "scripts": {
    "build": "pnpm -r build",
    "clean": "pnpm -r clean",
    "lint": "pnpm -r lint",
    "infra:up": "docker compose up -d",
    "infra:down": "docker compose down",
    "infra:logs": "docker compose logs -f",
    "emulator": "node packages/game-emulator/dist/index.js",
    "ingestion": "node packages/ingestion-service/dist/index.js",
    "query": "node packages/query-service/dist/index.js",
    "demo": "concurrently \"pnpm ingestion\" \"sleep 2 && pnpm emulator\""
  },
  "devDependencies": {
    "concurrently": "^8.2.0",
    "typescript": "^5.3.0"
  }
}
```

**Step 2: Create README**

Create `README.md`:
```markdown
# Game Event Pipeline

A proof-of-concept demonstrating event-driven architecture for game analytics using multiple specialised databases.

## Architecture

```
Game Emulator → Redis Streams → Ingestion Service → TimescaleDB
                                                  → ClickHouse
                                                  → Qdrant
```

## Quick Start

### 1. Start Infrastructure

```bash
pnpm infra:up
```

This starts Redis, TimescaleDB, ClickHouse, and Qdrant in Docker containers.

### 2. Build All Packages

```bash
pnpm install
pnpm build
```

### 3. Run the Pipeline

In separate terminals:

```bash
# Terminal 1: Ingestion service
pnpm ingestion

# Terminal 2: Game emulator
pnpm emulator

# Terminal 3: Query service
pnpm query
```

Or run demo mode:
```bash
pnpm demo
```

### 4. Query the Data

Open http://localhost:3000 to see available endpoints.

Example queries:
```bash
# Recent events (TimescaleDB)
curl http://localhost:3000/api/timescale/events/recent

# Map analytics (ClickHouse)
curl http://localhost:3000/api/clickhouse/analytics/maps

# Vector collection stats (Qdrant)
curl http://localhost:3000/api/qdrant/similarity/stats
```

## Database Comparison

| Database | Best For | Example Query |
|----------|----------|---------------|
| TimescaleDB | Player timelines, session history | "What happened in my last raid?" |
| ClickHouse | Aggregate analytics, percentiles | "Which map has highest extraction rate?" |
| Qdrant | Similarity search, recommendations | "Find players with similar playstyle" |

## Project Structure

```
packages/
├── common/              # Shared types and utilities
├── game-emulator/       # Generates realistic game events
├── ingestion-service/   # Routes events to databases
└── query-service/       # REST API for queries
```

## Configuration

Environment variables:

| Variable | Default | Description |
|----------|---------|-------------|
| REDIS_HOST | localhost | Redis host |
| REDIS_PORT | 6379 | Redis port |
| TIMESCALE_HOST | localhost | TimescaleDB host |
| CLICKHOUSE_HOST | localhost | ClickHouse host |
| QDRANT_HOST | localhost | Qdrant host |
| PLAYER_COUNT | 15 | Number of simulated players |
| TICK_RATE_MS | 500 | Simulation tick rate |

## Stopping

```bash
# Stop services (Ctrl+C in each terminal)

# Stop infrastructure
pnpm infra:down
```
```

**Step 3: Install concurrently**

```bash
pnpm install
```

**Step 4: Commit**

```bash
git add .
git commit -m "feat: add convenience scripts and README documentation"
```

---

## Task 17: End-to-End Test

**Step 1: Start infrastructure**

```bash
pnpm infra:up
docker compose ps
```

Expected: All 4 services healthy.

**Step 2: Build all packages**

```bash
pnpm build
```

**Step 3: Start ingestion service**

```bash
pnpm ingestion
```

Expected: "Connected to..." messages for all databases.

**Step 4: Start emulator (new terminal)**

```bash
pnpm emulator
```

Expected: Events being generated and published.

**Step 5: Start query service (new terminal)**

```bash
pnpm query
```

Expected: "Query service running on http://localhost:3000"

**Step 6: Test queries**

```bash
# Get recent events
curl http://localhost:3000/api/timescale/events/recent | jq

# Get map analytics
curl http://localhost:3000/api/clickhouse/analytics/maps | jq

# Get vector stats
curl http://localhost:3000/api/qdrant/similarity/stats | jq
```

**Step 7: Final commit**

```bash
git add .
git commit -m "docs: complete implementation, tested end-to-end"
```

---

## Success Criteria Checklist

- [ ] Docker Compose brings up all infrastructure with one command
- [ ] Emulator generates realistic event streams
- [ ] Events flow through Redis to all three databases
- [ ] Can query player history from TimescaleDB
- [ ] Can run aggregate analytics in ClickHouse
- [ ] Can find similar players in Qdrant
- [ ] Each database's strengths are clearly demonstrated
