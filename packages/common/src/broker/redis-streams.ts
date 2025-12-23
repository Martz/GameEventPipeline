import { Redis } from "ioredis";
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

    if (!messageId) {
      throw new Error("Failed to publish event");
    }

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

        for (const [, messages] of results as [string, [string, string[]][]][]) {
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
