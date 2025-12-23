import { Router } from "express";
import pg from "pg";

const { Pool } = pg;

export function createTimescaleRoutes(pool: pg.Pool): Router {
  const router = Router();

  // Get player's recent sessions
  router.get("/players/:playerId/sessions", async (req, res) => {
    try {
      const { playerId } = req.params;
      const result = await pool.query(
        `SELECT session_id, started_at, ended_at, outcome, total_loot_value, kills, deaths
         FROM player_sessions
         WHERE player_id = $1
         ORDER BY started_at DESC
         LIMIT 10`,
        [playerId]
      );
      res.json(result.rows);
    } catch (error) {
      res.status(500).json({ error: String(error) });
    }
  });

  // Get events for a session
  router.get("/sessions/:sessionId/events", async (req, res) => {
    try {
      const { sessionId } = req.params;
      const result = await pool.query(
        `SELECT event_id, event_type, timestamp, payload
         FROM game_events
         WHERE session_id = $1
         ORDER BY timestamp`,
        [sessionId]
      );
      res.json(result.rows);
    } catch (error) {
      res.status(500).json({ error: String(error) });
    }
  });

  // Get player's kill/death ratio over time
  router.get("/players/:playerId/kd-history", async (req, res) => {
    try {
      const { playerId } = req.params;
      const result = await pool.query(
        `SELECT
           time_bucket('1 hour', timestamp) AS hour,
           COUNT(*) FILTER (WHERE event_type = 'player.combat.kill') AS kills,
           COUNT(*) FILTER (WHERE event_type = 'player.combat.death') AS deaths
         FROM game_events
         WHERE player_id = $1 AND timestamp > NOW() - INTERVAL '24 hours'
         GROUP BY hour
         ORDER BY hour`,
        [playerId]
      );
      res.json(result.rows);
    } catch (error) {
      res.status(500).json({ error: String(error) });
    }
  });

  // Get recent events stream
  router.get("/events/recent", async (req, res) => {
    try {
      const limit = parseInt(req.query.limit as string) || 50;
      const result = await pool.query(
        `SELECT event_id, event_type, timestamp, player_id, session_id, payload
         FROM game_events
         ORDER BY timestamp DESC
         LIMIT $1`,
        [limit]
      );
      res.json(result.rows);
    } catch (error) {
      res.status(500).json({ error: String(error) });
    }
  });

  return router;
}
