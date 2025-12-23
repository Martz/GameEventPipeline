import { Router } from "express";
import { QdrantClient } from "@qdrant/js-client-rest";

export function createQdrantRoutes(client: QdrantClient): Router {
  const router = Router();
  const collectionName = "player_sessions";

  // Find similar players
  router.get("/similarity/players/:sessionId", async (req, res) => {
    try {
      const { sessionId } = req.params;
      const limit = parseInt(req.query.limit as string) || 10;

      // First get the vector for this session
      const points = await client.retrieve(collectionName, {
        ids: [sessionId.replace(/[^a-zA-Z0-9]/g, "").slice(0, 32)],
        with_vector: true,
      });

      if (points.length === 0) {
        return res.status(404).json({ error: "Session not found" });
      }

      const vector = points[0].vector as number[];

      // Search for similar sessions
      const similar = await client.search(collectionName, {
        vector,
        limit,
        with_payload: true,
      });

      res.json(
        similar.map((s) => ({
          sessionId: s.payload?.sessionId,
          playerId: s.payload?.playerId,
          playstyle: s.payload?.playstyle,
          outcome: s.payload?.outcome,
          score: s.score,
        }))
      );
    } catch (error) {
      res.status(500).json({ error: String(error) });
    }
  });

  // Find sessions by playstyle
  router.get("/similarity/playstyle/:playstyle", async (req, res) => {
    try {
      const { playstyle } = req.params;
      const limit = parseInt(req.query.limit as string) || 20;

      const results = await client.scroll(collectionName, {
        filter: {
          must: [{ key: "playstyle", match: { value: playstyle } }],
        },
        limit,
        with_payload: true,
      });

      res.json(
        results.points.map((p) => ({
          sessionId: p.payload?.sessionId,
          playerId: p.payload?.playerId,
          outcome: p.payload?.outcome,
          totalLootValue: p.payload?.totalLootValue,
        }))
      );
    } catch (error) {
      res.status(500).json({ error: String(error) });
    }
  });

  // Get collection stats
  router.get("/similarity/stats", async (req, res) => {
    try {
      const info = await client.getCollection(collectionName);
      res.json({
        vectorCount: info.points_count,
        vectorSize: info.config.params.vectors,
      });
    } catch (error) {
      res.status(500).json({ error: String(error) });
    }
  });

  return router;
}
