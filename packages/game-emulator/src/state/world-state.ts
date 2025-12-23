import {
  Zone,
  Item,
  MapConfig,
  FACTORY_MAP,
  generateItemId,
  randomElement,
  LOOT_TABLE,
} from "@game-pipeline/common";
import { PlayerState } from "./player-state.js";

export interface LootSpawn {
  item: Item;
  zone: Zone;
  spawnedAt: Date;
}

export interface WorldState {
  serverId: string;
  map: MapConfig;
  lootSpawns: LootSpawn[];
  activePlayers: Map<string, PlayerState>;
}

export function createWorldState(serverId: string, mapId: string): WorldState {
  const map = mapId === "factory" ? FACTORY_MAP : FACTORY_MAP;

  return {
    serverId,
    map,
    lootSpawns: [],
    activePlayers: new Map(),
  };
}

export function spawnLoot(world: WorldState): LootSpawn | null {
  const zone = randomElement(world.map.zones.filter((z) => !z.isExtractionPoint));
  const lootTemplate = randomElement(LOOT_TABLE);

  const spawn: LootSpawn = {
    item: {
      itemId: generateItemId(),
      ...lootTemplate,
    },
    zone,
    spawnedAt: new Date(),
  };

  world.lootSpawns.push(spawn);
  return spawn;
}

export function removeLoot(world: WorldState, itemId: string): void {
  world.lootSpawns = world.lootSpawns.filter((s) => s.item.itemId !== itemId);
}

export function getPlayersInZone(world: WorldState, zoneId: string): PlayerState[] {
  return Array.from(world.activePlayers.values()).filter(
    (p) => p.currentZone.zoneId === zoneId
  );
}

export function getLootInZone(world: WorldState, zoneId: string): LootSpawn[] {
  return world.lootSpawns.filter((s) => s.zone.zoneId === zoneId);
}

export function getSpawnZones(world: WorldState): Zone[] {
  return world.map.zones.filter(
    (z) => z.zoneId.startsWith("spawn") || z.dangerLevel < 0.2
  );
}

export function getExtractionZones(world: WorldState): Zone[] {
  return world.map.zones.filter((z) => z.isExtractionPoint);
}

export function getAdjacentZones(world: WorldState, currentZone: Zone): Zone[] {
  // Simple distance-based adjacency
  return world.map.zones.filter((z) => {
    if (z.zoneId === currentZone.zoneId) return false;
    const dx = z.position.x - currentZone.position.x;
    const dz = z.position.z - currentZone.position.z;
    const distance = Math.sqrt(dx * dx + dz * dz);
    return distance < 200; // Adjacent if within 200 units
  });
}
