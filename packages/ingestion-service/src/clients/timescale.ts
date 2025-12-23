import pg from "pg";
import { GameEvent } from "@game-pipeline/common";

const { Pool } = pg;

export interface TimescaleConfig {
  host: string;
  port: number;
  user: string;
  password: string;
  database: string;
}

export class TimescaleClient {
  private pool: pg.Pool;

  constructor(config: TimescaleConfig) {
    this.pool = new Pool({
      host: config.host,
      port: config.port,
      user: config.user,
      password: config.password,
      database: config.database,
    });
  }

  async connect(): Promise<void> {
    await this.pool.query("SELECT 1");
  }

  async disconnect(): Promise<void> {
    await this.pool.end();
  }

  async insertEvent(event: GameEvent): Promise<void> {
    await this.pool.query(
      `INSERT INTO game_events (event_id, event_type, timestamp, server_id, session_id, player_id, payload, metadata)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
      [
        event.eventId,
        event.eventType,
        event.timestamp,
        event.serverId,
        event.sessionId,
        event.playerId,
        JSON.stringify(event.payload),
        JSON.stringify(event.metadata),
      ]
    );
  }

  async upsertSession(
    sessionId: string,
    playerId: string,
    serverId: string,
    mapId: string,
    startedAt: Date
  ): Promise<void> {
    await this.pool.query(
      `INSERT INTO player_sessions (session_id, player_id, server_id, map_id, started_at)
       VALUES ($1, $2, $3, $4, $5)
       ON CONFLICT (session_id) DO NOTHING`,
      [sessionId, playerId, serverId, mapId, startedAt]
    );
  }

  async endSession(
    sessionId: string,
    endedAt: Date,
    outcome: string,
    lootValue: number,
    kills: number,
    deaths: number
  ): Promise<void> {
    await this.pool.query(
      `UPDATE player_sessions
       SET ended_at = $2, outcome = $3, total_loot_value = $4, kills = $5, deaths = $6
       WHERE session_id = $1`,
      [sessionId, endedAt, outcome, lootValue, kills, deaths]
    );
  }
}
