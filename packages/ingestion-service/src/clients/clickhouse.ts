import { createClient, ClickHouseClient } from "@clickhouse/client";
import { GameEvent, EventTypes } from "@game-pipeline/common";

export interface ClickHouseConfig {
  host: string;
  port: number;
  username: string;
  password: string;
  database: string;
}

interface SessionData {
  kills: number;
  deaths: number;
  damageDealt: number;
  damageReceived: number;
  lootCollected: number;
  lootValue: number;
  zonesVisited: string[];
  weaponsUsed: string[];
}

function formatDateForClickHouse(date: Date): string {
  return date.toISOString().replace("T", " ").slice(0, 19);
}

export class ClickHouseClientWrapper {
  private client: ClickHouseClient;
  private sessionData: Map<string, SessionData> = new Map();

  constructor(config: ClickHouseConfig) {
    this.client = createClient({
      host: `http://${config.host}:${config.port}`,
      username: config.username,
      password: config.password,
      database: config.database,
    });
  }

  async connect(): Promise<void> {
    await this.client.ping();
  }

  async disconnect(): Promise<void> {
    await this.client.close();
  }

  async processEvent(event: GameEvent): Promise<void> {
    // Track session data for aggregation
    if (!this.sessionData.has(event.sessionId)) {
      this.sessionData.set(event.sessionId, {
        kills: 0,
        deaths: 0,
        damageDealt: 0,
        damageReceived: 0,
        lootCollected: 0,
        lootValue: 0,
        zonesVisited: [],
        weaponsUsed: [],
      });
    }
    const data = this.sessionData.get(event.sessionId)!;

    switch (event.eventType) {
      case EventTypes.PLAYER_COMBAT_DAMAGE:
        await this.insertCombatEvent(event);
        data.damageDealt += (event.payload as { damage: number }).damage;
        const weapon = (event.payload as { weapon: string }).weapon;
        if (!data.weaponsUsed.includes(weapon)) {
          data.weaponsUsed.push(weapon);
        }
        break;

      case EventTypes.PLAYER_COMBAT_KILL:
        await this.insertCombatEvent(event);
        data.kills++;
        break;

      case EventTypes.PLAYER_LOOT_PICKUP:
        await this.insertLootEvent(event, "pickup");
        data.lootCollected++;
        data.lootValue += (event.payload as { value: number }).value;
        break;

      case EventTypes.PLAYER_MOVEMENT:
        const zoneId = (event.payload as { zoneId: string }).zoneId;
        if (!data.zonesVisited.includes(zoneId)) {
          data.zonesVisited.push(zoneId);
        }
        break;

      case EventTypes.SESSION_END:
        await this.insertSessionAnalytics(event, data);
        this.sessionData.delete(event.sessionId);
        break;
    }
  }

  private async insertCombatEvent(event: GameEvent): Promise<void> {
    const payload = event.payload as {
      targetId: string;
      weapon: string;
      damage?: number;
      distance: number;
    };

    await this.client.insert({
      table: "combat_events",
      values: [
        {
          event_id: event.eventId,
          timestamp: formatDateForClickHouse(event.timestamp),
          server_id: event.serverId,
          session_id: event.sessionId,
          player_id: event.playerId,
          target_id: payload.targetId,
          event_type: event.eventType.includes("kill") ? "kill" : "damage",
          zone_id: "",
          weapon: payload.weapon,
          damage: payload.damage || 0,
          distance: payload.distance,
        },
      ],
      format: "JSONEachRow",
    });
  }

  private async insertLootEvent(
    event: GameEvent,
    action: string
  ): Promise<void> {
    const payload = event.payload as {
      itemId: string;
      itemType: string;
      rarity: string;
      value: number;
    };

    await this.client.insert({
      table: "loot_events",
      values: [
        {
          event_id: event.eventId,
          timestamp: formatDateForClickHouse(event.timestamp),
          server_id: event.serverId,
          session_id: event.sessionId,
          player_id: event.playerId,
          action,
          item_id: payload.itemId,
          item_type: payload.itemType,
          rarity: payload.rarity,
          value: payload.value,
          zone_id: "",
        },
      ],
      format: "JSONEachRow",
    });
  }

  private async insertSessionAnalytics(
    event: GameEvent,
    data: SessionData
  ): Promise<void> {
    const payload = event.payload as {
      outcome: string;
      duration: number;
      lootValue: number;
    };

    await this.client.insert({
      table: "session_analytics",
      values: [
        {
          session_id: event.sessionId,
          player_id: event.playerId,
          server_id: event.serverId,
          map_id: "factory",
          started_at: formatDateForClickHouse(
            new Date(event.timestamp.getTime() - payload.duration)
          ),
          duration_seconds: Math.floor(payload.duration / 1000),
          outcome: payload.outcome,
          kills: data.kills,
          deaths: data.deaths,
          damage_dealt: data.damageDealt,
          damage_received: data.damageReceived,
          loot_collected: data.lootCollected,
          loot_value: payload.lootValue,
          zones_visited: data.zonesVisited,
          weapons_used: data.weaponsUsed,
        },
      ],
      format: "JSONEachRow",
    });
  }
}
