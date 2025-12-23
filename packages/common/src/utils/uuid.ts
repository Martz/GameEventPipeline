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
