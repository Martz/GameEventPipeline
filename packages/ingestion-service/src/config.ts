export interface IngestionConfig {
  redis: {
    host: string;
    port: number;
  };
  timescale: {
    host: string;
    port: number;
    user: string;
    password: string;
    database: string;
  };
  clickhouse: {
    host: string;
    port: number;
    username: string;
    password: string;
    database: string;
  };
  qdrant: {
    host: string;
    port: number;
  };
  streamName: string;
  consumerGroup: string;
  consumerId: string;
}

export const defaultConfig: IngestionConfig = {
  redis: {
    host: "localhost",
    port: 6379,
  },
  timescale: {
    host: "localhost",
    port: 5432,
    user: "gamedb",
    password: "gamedb",
    database: "game_events",
  },
  clickhouse: {
    host: "localhost",
    port: 8123,
    username: "gamedb",
    password: "gamedb",
    database: "game_analytics",
  },
  qdrant: {
    host: "localhost",
    port: 6333,
  },
  streamName: "game:events",
  consumerGroup: "ingestion-service",
  consumerId: "consumer-1",
};

export function loadConfig(): IngestionConfig {
  return {
    ...defaultConfig,
    redis: {
      host: process.env.REDIS_HOST || defaultConfig.redis.host,
      port: parseInt(process.env.REDIS_PORT || String(defaultConfig.redis.port), 10),
    },
    timescale: {
      host: process.env.TIMESCALE_HOST || defaultConfig.timescale.host,
      port: parseInt(process.env.TIMESCALE_PORT || String(defaultConfig.timescale.port), 10),
      user: process.env.TIMESCALE_USER || defaultConfig.timescale.user,
      password: process.env.TIMESCALE_PASSWORD || defaultConfig.timescale.password,
      database: process.env.TIMESCALE_DB || defaultConfig.timescale.database,
    },
    clickhouse: {
      host: process.env.CLICKHOUSE_HOST || defaultConfig.clickhouse.host,
      port: parseInt(process.env.CLICKHOUSE_PORT || String(defaultConfig.clickhouse.port), 10),
      username: process.env.CLICKHOUSE_USER || defaultConfig.clickhouse.username,
      password: process.env.CLICKHOUSE_PASSWORD || defaultConfig.clickhouse.password,
      database: process.env.CLICKHOUSE_DB || defaultConfig.clickhouse.database,
    },
    qdrant: {
      host: process.env.QDRANT_HOST || defaultConfig.qdrant.host,
      port: parseInt(process.env.QDRANT_PORT || String(defaultConfig.qdrant.port), 10),
    },
  };
}
