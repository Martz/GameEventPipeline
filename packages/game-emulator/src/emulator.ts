import {
  RedisStreamsBroker,
  GameEvent,
  weightedRandom,
  probability,
  randomElement,
  randomInt,
  generateServerId,
  Playstyle,
} from "@game-pipeline/common";
import { EmulatorConfig } from "./config.js";
import {
  PlayerState,
  createPlayer,
  calculateInventoryValue,
  getSessionDuration,
} from "./state/player-state.js";
import {
  WorldState,
  createWorldState,
  spawnLoot,
  removeLoot,
  getPlayersInZone,
  getLootInZone,
  getSpawnZones,
  getExtractionZones,
  getAdjacentZones,
} from "./state/world-state.js";
import {
  createSessionStartEvent,
  createSessionEndEvent,
  createMovementEvent,
  createLootPickupEvent,
  createCombatDamageEvent,
  createCombatKillEvent,
} from "./events/event-factory.js";

type PlayerAction = "move" | "loot" | "combat" | "extract" | "idle";

export class GameEmulator {
  private config: EmulatorConfig;
  private broker: RedisStreamsBroker;
  private world: WorldState;
  private tickInterval: NodeJS.Timeout | null = null;
  private isRunning = false;
  private tickCount = 0;
  private eventsPublished = 0;

  constructor(config: EmulatorConfig) {
    this.config = {
      ...config,
      serverId: config.serverId || generateServerId(),
    };
    this.broker = new RedisStreamsBroker(config.redis);
    this.world = createWorldState(this.config.serverId, this.config.mapId);
  }

  async start(): Promise<void> {
    console.log(`Starting game emulator for server ${this.config.serverId}`);
    await this.broker.connect();
    console.log("Connected to Redis");

    await this.spawnInitialPlayers();
    console.log(`Spawned ${this.world.activePlayers.size} players`);

    this.isRunning = true;
    this.tickInterval = setInterval(() => this.tick(), this.config.tickRateMs);
    console.log(`Simulation running at ${1000 / this.config.tickRateMs} ticks/second`);
  }

  async stop(): Promise<void> {
    console.log("Stopping emulator...");
    this.isRunning = false;
    if (this.tickInterval) {
      clearInterval(this.tickInterval);
      this.tickInterval = null;
    }
    await this.broker.disconnect();
    console.log(`Emulator stopped. Total events published: ${this.eventsPublished}`);
  }

  private async spawnInitialPlayers(): Promise<void> {
    const spawnZones = getSpawnZones(this.world);

    for (let i = 0; i < this.config.playerCount; i++) {
      const playstyle = weightedRandom(this.config.playstyleDistribution);
      const spawnZone = randomElement(spawnZones);
      const player = createPlayer(playstyle, spawnZone);

      this.world.activePlayers.set(player.playerId, player);
      await this.publishEvent(createSessionStartEvent(this.config.serverId, player));
    }
  }

  private async tick(): Promise<void> {
    this.tickCount++;

    // World events
    if (probability(this.config.eventProbabilities.lootSpawn)) {
      spawnLoot(this.world);
    }

    // Player actions
    const players = Array.from(this.world.activePlayers.values());
    for (const player of players) {
      await this.simulatePlayerBehaviour(player);
    }

    // Check for session completions
    await this.checkSessionCompletions();

    // Respawn players if needed
    await this.maintainPlayerCount();

    // Log progress periodically
    if (this.tickCount % 100 === 0) {
      console.log(
        `Tick ${this.tickCount}: ${this.world.activePlayers.size} players, ${this.eventsPublished} events`
      );
    }
  }

  private async simulatePlayerBehaviour(player: PlayerState): Promise<void> {
    const action = this.decideAction(player);

    switch (action) {
      case "move":
        await this.movePlayer(player);
        break;
      case "loot":
        await this.attemptLoot(player);
        break;
      case "combat":
        await this.engageCombat(player);
        break;
      case "extract":
        await this.attemptExtraction(player);
        break;
      case "idle":
        // Do nothing
        break;
    }
  }

  private decideAction(player: PlayerState): PlayerAction {
    const weights: Record<PlayerAction, number> = {
      move: this.config.eventProbabilities.playerMovement,
      loot: 0.2,
      combat: this.config.eventProbabilities.combatEncounter,
      extract: this.config.eventProbabilities.playerExtract,
      idle: 0.1,
    };

    // Adjust based on context
    const nearbyLoot = getLootInZone(this.world, player.currentZone.zoneId);
    const nearbyPlayers = getPlayersInZone(this.world, player.currentZone.zoneId).filter(
      (p) => p.playerId !== player.playerId
    );

    if (nearbyLoot.length > 0) {
      weights.loot *= 3;
      if (player.playstyle === "looter") weights.loot *= 2;
    }

    if (nearbyPlayers.length > 0) {
      if (player.playstyle === "aggressive") weights.combat *= 3;
      if (player.playstyle === "cautious") weights.move *= 2;
    }

    const extractionZones = getExtractionZones(this.world);
    const atExtraction = extractionZones.some(
      (z) => z.zoneId === player.currentZone.zoneId
    );
    const hasLoot = player.inventory.length > 0;
    const sessionDuration = getSessionDuration(player);

    if (atExtraction && hasLoot) {
      weights.extract *= 5;
    }

    if (sessionDuration > this.config.sessionDurationRange[0]) {
      weights.extract *= 2;
    }

    return weightedRandom(weights);
  }

  private async movePlayer(player: PlayerState): Promise<void> {
    const adjacentZones = getAdjacentZones(this.world, player.currentZone);
    if (adjacentZones.length === 0) return;

    // Weight zones by playstyle
    let targetZone = randomElement(adjacentZones);

    if (player.playstyle === "looter") {
      const highLootZones = adjacentZones.filter((z) => z.lootDensity > 0.5);
      if (highLootZones.length > 0) targetZone = randomElement(highLootZones);
    } else if (player.playstyle === "cautious") {
      const safeZones = adjacentZones.filter((z) => z.dangerLevel < 0.4);
      if (safeZones.length > 0) targetZone = randomElement(safeZones);
    }

    const fromZone = player.currentZone;
    player.currentZone = targetZone;
    player.position = { ...targetZone.position };
    player.zonesVisited.add(targetZone.zoneId);

    await this.publishEvent(
      createMovementEvent(this.config.serverId, player, fromZone, targetZone)
    );
  }

  private async attemptLoot(player: PlayerState): Promise<void> {
    const nearbyLoot = getLootInZone(this.world, player.currentZone.zoneId);
    if (nearbyLoot.length === 0) return;

    const lootSpawn = randomElement(nearbyLoot);
    player.inventory.push(lootSpawn.item);
    removeLoot(this.world, lootSpawn.item.itemId);

    await this.publishEvent(
      createLootPickupEvent(this.config.serverId, player, lootSpawn.item)
    );
  }

  private async engageCombat(player: PlayerState): Promise<void> {
    const nearbyPlayers = getPlayersInZone(
      this.world,
      player.currentZone.zoneId
    ).filter((p) => p.playerId !== player.playerId);

    if (nearbyPlayers.length === 0) return;

    const target = randomElement(nearbyPlayers);
    const weapon = randomElement(player.loadout.filter((l) => l !== "medkit" && l !== "ammo_box")) || "pistol";
    const damage = randomInt(15, 45);
    const distance = randomInt(5, 50);

    player.damageDealt += damage;
    target.damageReceived += damage;
    target.health -= damage;

    await this.publishEvent(
      createCombatDamageEvent(
        this.config.serverId,
        player,
        target.playerId,
        weapon,
        damage,
        distance
      )
    );

    // Check for kill
    if (target.health <= 0) {
      player.kills++;
      target.deaths++;

      await this.publishEvent(
        createCombatKillEvent(
          this.config.serverId,
          player,
          target.playerId,
          weapon,
          distance
        )
      );

      // End target's session
      await this.publishEvent(
        createSessionEndEvent(this.config.serverId, target, "died")
      );
      this.world.activePlayers.delete(target.playerId);
    }
  }

  private async attemptExtraction(player: PlayerState): Promise<void> {
    const extractionZones = getExtractionZones(this.world);
    const atExtraction = extractionZones.some(
      (z) => z.zoneId === player.currentZone.zoneId
    );

    if (!atExtraction) {
      // Move towards extraction
      const nearestExtraction = randomElement(extractionZones);
      player.currentZone = nearestExtraction;
      player.position = { ...nearestExtraction.position };
      return;
    }

    // Successfully extract
    await this.publishEvent(
      createSessionEndEvent(this.config.serverId, player, "extracted")
    );
    this.world.activePlayers.delete(player.playerId);
  }

  private async checkSessionCompletions(): Promise<void> {
    const now = Date.now();
    const maxDuration = this.config.sessionDurationRange[1];

    for (const player of this.world.activePlayers.values()) {
      const duration = now - player.sessionStartTime.getTime();
      if (duration > maxDuration) {
        // Force extraction or timeout
        await this.publishEvent(
          createSessionEndEvent(this.config.serverId, player, "extracted")
        );
        this.world.activePlayers.delete(player.playerId);
      }
    }
  }

  private async maintainPlayerCount(): Promise<void> {
    while (this.world.activePlayers.size < this.config.playerCount) {
      const playstyle = weightedRandom(this.config.playstyleDistribution);
      const spawnZones = getSpawnZones(this.world);
      const spawnZone = randomElement(spawnZones);
      const player = createPlayer(playstyle, spawnZone);

      this.world.activePlayers.set(player.playerId, player);
      await this.publishEvent(
        createSessionStartEvent(this.config.serverId, player)
      );
    }
  }

  private async publishEvent<T = Record<string, unknown>>(event: GameEvent<T>): Promise<void> {
    await this.broker.publish(this.config.streamName, event as GameEvent);
    this.eventsPublished++;
  }

  getStats(): { tickCount: number; eventsPublished: number; activePlayers: number } {
    return {
      tickCount: this.tickCount,
      eventsPublished: this.eventsPublished,
      activePlayers: this.world.activePlayers.size,
    };
  }
}
