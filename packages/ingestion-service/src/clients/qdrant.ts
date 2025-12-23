import { QdrantClient } from "@qdrant/js-client-rest";
import { GameEvent, EventTypes } from "@game-pipeline/common";

export interface QdrantConfig {
  host: string;
  port: number;
}

interface SessionMetrics {
  playerId: string;
  mapId: string;
  kills: number;
  deaths: number;
  damageDealt: number;
  damageReceived: number;
  lootCollected: number;
  lootValue: number;
  zonesVisited: number;
  sessionDuration: number;
}

export class QdrantClientWrapper {
  private client: QdrantClient;
  private collectionName = "player_sessions";
  private sessionMetrics: Map<string, SessionMetrics> = new Map();

  constructor(config: QdrantConfig) {
    this.client = new QdrantClient({
      host: config.host,
      port: config.port,
    });
  }

  async connect(): Promise<void> {
    // Create collection if it doesn't exist
    const collections = await this.client.getCollections();
    const exists = collections.collections.some(
      (c) => c.name === this.collectionName
    );

    if (!exists) {
      await this.client.createCollection(this.collectionName, {
        vectors: { size: 64, distance: "Cosine" },
      });
    }
  }

  async disconnect(): Promise<void> {
    // Qdrant client doesn't need explicit disconnection
  }

  async processEvent(event: GameEvent): Promise<void> {
    if (!this.sessionMetrics.has(event.sessionId)) {
      this.sessionMetrics.set(event.sessionId, {
        playerId: event.playerId,
        mapId: "factory",
        kills: 0,
        deaths: 0,
        damageDealt: 0,
        damageReceived: 0,
        lootCollected: 0,
        lootValue: 0,
        zonesVisited: 0,
        sessionDuration: 0,
      });
    }

    const metrics = this.sessionMetrics.get(event.sessionId)!;

    switch (event.eventType) {
      case EventTypes.PLAYER_COMBAT_KILL:
        metrics.kills++;
        break;

      case EventTypes.PLAYER_COMBAT_DAMAGE:
        metrics.damageDealt += (event.payload as { damage: number }).damage;
        break;

      case EventTypes.PLAYER_LOOT_PICKUP:
        metrics.lootCollected++;
        metrics.lootValue += (event.payload as { value: number }).value;
        break;

      case EventTypes.PLAYER_MOVEMENT:
        metrics.zonesVisited++;
        break;

      case EventTypes.SESSION_END:
        const payload = event.payload as {
          outcome: string;
          duration: number;
          lootValue: number;
        };
        metrics.sessionDuration = payload.duration;
        await this.insertSessionVector(event.sessionId, metrics, payload.outcome);
        this.sessionMetrics.delete(event.sessionId);
        break;
    }
  }

  private async insertSessionVector(
    sessionId: string,
    metrics: SessionMetrics,
    outcome: string
  ): Promise<void> {
    const vector = this.computeVector(metrics);
    const playstyle = this.classifyPlaystyle(metrics);

    await this.client.upsert(this.collectionName, {
      wait: true,
      points: [
        {
          id: sessionId.replace(/[^a-zA-Z0-9]/g, "").slice(0, 32),
          vector,
          payload: {
            sessionId,
            playerId: metrics.playerId,
            mapId: metrics.mapId,
            playstyle,
            outcome,
            sessionDuration: metrics.sessionDuration,
            totalLootValue: metrics.lootValue,
          },
        },
      ],
    });
  }

  private computeVector(metrics: SessionMetrics): number[] {
    // Normalise metrics to 0-1 range
    const maxKills = 10;
    const maxDamage = 500;
    const maxLoot = 100000;
    const maxZones = 20;
    const maxDuration = 300000; // 5 minutes

    const vector: number[] = new Array(64).fill(0);

    // Combat block (indices 0-15)
    vector[0] = Math.min(metrics.kills / maxKills, 1);
    vector[1] = Math.min(metrics.deaths / 3, 1);
    vector[2] = metrics.damageDealt / (metrics.damageDealt + metrics.damageReceived + 1);
    vector[3] = Math.min(metrics.damageDealt / maxDamage, 1);

    // Loot block (indices 16-31)
    vector[16] = Math.min(metrics.lootCollected / 20, 1);
    vector[17] = Math.min(metrics.lootValue / maxLoot, 1);

    // Movement block (indices 32-47)
    vector[32] = Math.min(metrics.zonesVisited / maxZones, 1);

    // Timing block (indices 48-63)
    vector[48] = Math.min(metrics.sessionDuration / maxDuration, 1);

    return vector;
  }

  private classifyPlaystyle(metrics: SessionMetrics): string {
    const killFocus = metrics.kills / (metrics.lootCollected + 1);
    const lootFocus = metrics.lootValue / (metrics.damageDealt + 1);

    if (killFocus > 1) return "aggressive";
    if (lootFocus > 100) return "looter";
    if (metrics.zonesVisited < 3) return "cautious";
    return "balanced";
  }
}
