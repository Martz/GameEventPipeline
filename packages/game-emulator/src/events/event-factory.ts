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
