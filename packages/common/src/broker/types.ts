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
