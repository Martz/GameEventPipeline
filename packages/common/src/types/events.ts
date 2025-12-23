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
