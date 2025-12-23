# Game Event Pipeline

A proof of concept demonstrating event driven architecture for game analytics using multiple specialised databases.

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
