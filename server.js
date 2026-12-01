require("dotenv").config();

const express = require("express");
const cors = require("cors");
const compression = require("compression");
const { requireAdmin } = require("./middleware/auth");
const { getFirebaseDb } = require("./config/firebase");
const { getSupabase } = require("./config/supabase");
const { discoverFirestore } = require("./services/firestoreDiscovery");

const app = express();
app.use(cors());
app.use(compression());
app.use(express.json({ limit: "1mb" }));

app.get("/", (_req, res) => {
  res.json({ ok: true, service: "firestore-to-supabase", status: "running" });
});

app.get("/api/health", (_req, res) => {
  res.json({ ok: true, service: "firestore-to-supabase" });
});

// Checks server-side configuration and verifies that both services can be reached.
app.get("/api/connections/test", requireAdmin, async (_req, res) => {
  const result = {
    firebase: { configured: false, connected: false },
    supabase: { configured: false, connected: false }
  };

  try {
    const db = getFirebaseDb();
    result.firebase.configured = true;
    await db.listCollections();
    result.firebase.connected = true;
  } catch (error) {
    result.firebase.error = safeMessage(error);
  }

  try {
    const supabase = getSupabase();
    result.supabase.configured = true;
    const { error } = await supabase
      .from("migration_jobs")
      .select("id")
      .limit(1);
    if (error) throw error;
    result.supabase.connected = true;
  } catch (error) {
    result.supabase.error = safeMessage(error);
  }

  const ok = result.firebase.connected && result.supabase.connected;
  res.status(ok ? 200 : 503).json({ ok, connections: result });
});

// Discovery is read-only. It does not write to or delete from Firestore.
app.post("/api/discovery/start", requireAdmin, async (req, res) => {
  try {
    const maxDepth = Number(req.body?.maxDepth ?? 20);
    if (!Number.isInteger(maxDepth) || maxDepth < 0 || maxDepth > 50) {
      return res.status(400).json({
        error: "maxDepth must be an integer between 0 and 50."
      });
    }

    const result = await discoverFirestore(getFirebaseDb(), { maxDepth });
    res.json({ ok: true, ...result });
  } catch (error) {
    res.status(500).json({ ok: false, error: safeMessage(error) });
  }
});

app.use((err, _req, res, _next) => {
  console.error("Unhandled application error:", safeMessage(err));
  res.status(500).json({ error: "Internal server error." });
});

function safeMessage(error) {
  return error?.message || "Unknown error";
}

const port = Number(process.env.PORT || 3000);
app.listen(port, "0.0.0.0", () => {
  console.log(`Firestore-to-Supabase service listening on port ${port}`);
});
