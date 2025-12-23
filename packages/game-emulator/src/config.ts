import { Playstyle } from "@game-pipeline/common";

export interface EmulatorConfig {
  // Server settings
  serverId: string;
  playerCount: number;
  tickRateMs: number;
  mapId: string;

  // Session settings
  sessionDurationRange: [number, number]; // [min, max] in ms
  extractionChance: number;

  // Event probabilities (per tick)
  eventProbabilities: {
    lootSpawn: number;
    playerMovement: number;
    combatEncounter: number;
    playerExtract: number;
  };

  // Playstyle distribution
  playstyleDistribution: Record<Playstyle, number>;

  // Redis connection
  redis: {
    host: string;
    port: number;
  };

  // Stream name
  streamName: string;
}

export const defaultConfig: EmulatorConfig = {
  serverId: "",
  playerCount: 15,
  tickRateMs: 500,
  mapId: "factory",
  sessionDurationRange: [60000, 180000], // 1-3 minutes for faster testing
  extractionChance: 0.4,
  eventProbabilities: {
    lootSpawn: 0.05,
    playerMovement: 0.6,
    combatEncounter: 0.15,
    playerExtract: 0.03,
  },
  playstyleDistribution: {
    aggressive: 0.25,
    cautious: 0.25,
    looter: 0.3,
    balanced: 0.2,
  },
  redis: {
    host: "localhost",
    port: 6379,
  },
  streamName: "game:events",
};

export function loadConfig(overrides: Partial<EmulatorConfig> = {}): EmulatorConfig {
  return {
    ...defaultConfig,
    ...overrides,
    redis: { ...defaultConfig.redis, ...overrides.redis },
    eventProbabilities: {
      ...defaultConfig.eventProbabilities,
      ...overrides.eventProbabilities,
    },
    playstyleDistribution: {
      ...defaultConfig.playstyleDistribution,
      ...overrides.playstyleDistribution,
    },
  };
}
