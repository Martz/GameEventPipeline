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
