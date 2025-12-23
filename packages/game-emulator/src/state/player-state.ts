import {
  Vector3,
  Playstyle,
  Item,
  Zone,
  generatePlayerId,
  generateSessionId,
  randomElement,
  WEAPONS,
} from "@game-pipeline/common";

export interface PlayerState {
  playerId: string;
  sessionId: string;
  position: Vector3;
  currentZone: Zone;
  inventory: Item[];
  health: number;
  playstyle: Playstyle;
  skillRating: number;
  sessionStartTime: Date;
  loadout: string[];
  damageDealt: number;
  damageReceived: number;
  kills: number;
  deaths: number;
  zonesVisited: Set<string>;
}

export function createPlayer(
  playstyle: Playstyle,
  spawnZone: Zone
): PlayerState {
  const loadout = [
    randomElement(WEAPONS),
    "medkit",
    "ammo_box",
  ];

  return {
    playerId: generatePlayerId(),
    sessionId: generateSessionId(),
    position: { ...spawnZone.position },
    currentZone: spawnZone,
    inventory: [],
    health: 100,
    playstyle,
    skillRating: Math.random() * 0.5 + 0.5, // 0.5 to 1.0
    sessionStartTime: new Date(),
    loadout,
    damageDealt: 0,
    damageReceived: 0,
    kills: 0,
    deaths: 0,
    zonesVisited: new Set([spawnZone.zoneId]),
  };
}

export function calculateInventoryValue(player: PlayerState): number {
  return player.inventory.reduce((sum, item) => sum + item.value, 0);
}

export function getSessionDuration(player: PlayerState): number {
  return Date.now() - player.sessionStartTime.getTime();
}
