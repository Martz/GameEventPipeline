import { Router } from "express";
import { ClickHouseClient } from "@clickhouse/client";

export function createClickHouseRoutes(client: ClickHouseClient): Router {
  const router = Router();

  // Get map extraction rates
  router.get("/analytics/maps", async (req, res) => {
    try {
      const result = await client.query({
        query: `
          SELECT
            map_id,
            count() AS total_sessions,
            countIf(outcome = 'extracted') AS extractions,
            round(countIf(outcome = 'extracted') / count(), 3) AS extraction_rate,
            round(avg(loot_value), 0) AS avg_loot_value,
            round(avg(duration_seconds), 0) AS avg_duration
          FROM session_analytics
          GROUP BY map_id
          ORDER BY extraction_rate DESC
        `,
        format: "JSONEachRow",
      });
      const data = await result.json();
      res.json(data);
    } catch (error) {
      res.status(500).json({ error: String(error) });
    }
  });

  // Get hot zones (most kills)
  router.get("/analytics/hot-zones", async (req, res) => {
    try {
      const result = await client.query({
        query: `
          SELECT
            zone_id,
            count() AS total_kills,
            round(avg(distance), 1) AS avg_engagement_distance,
            topK(3)(weapon) AS top_weapons
          FROM combat_events
          WHERE event_type = 'kill'
          GROUP BY zone_id
          ORDER BY total_kills DESC
          LIMIT 10
        `,
        format: "JSONEachRow",
      });
      const data = await result.json();
      res.json(data);
    } catch (error) {
      res.status(500).json({ error: String(error) });
    }
  });

  // Get loot economy stats
  router.get("/analytics/loot", async (req, res) => {
    try {
      const result = await client.query({
        query: `
          SELECT
            item_type,
            rarity,
            count() AS times_picked_up,
            sum(value) AS total_value,
            round(avg(value), 0) AS avg_value
          FROM loot_events
          WHERE action = 'pickup'
          GROUP BY item_type, rarity
          ORDER BY total_value DESC
          LIMIT 20
        `,
        format: "JSONEachRow",
      });
      const data = await result.json();
      res.json(data);
    } catch (error) {
      res.status(500).json({ error: String(error) });
    }
  });

  // Get player performance percentiles
  router.get("/analytics/percentiles", async (req, res) => {
    try {
      const result = await client.query({
        query: `
          SELECT
            round(quantile(0.5)(kills), 1) AS median_kills,
            round(quantile(0.9)(kills), 1) AS top_10_percent_kills,
            round(quantile(0.5)(loot_value), 0) AS median_loot,
            round(quantile(0.9)(loot_value), 0) AS top_10_percent_loot,
            round(avg(duration_seconds), 0) AS avg_session_duration
          FROM session_analytics
        `,
        format: "JSONEachRow",
      });
      const data = await result.json();
      res.json(data);
    } catch (error) {
      res.status(500).json({ error: String(error) });
    }
  });

  return router;
}
