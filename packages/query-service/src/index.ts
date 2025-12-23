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
