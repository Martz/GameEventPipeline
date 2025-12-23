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
