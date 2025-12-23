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
