require("dotenv").config();

const express = require("express");
const cors = require("cors");
const compression = require("compression");
const { requireAdmin } = require("./middleware/auth");
const { getFirebaseDb } = require("./config/firebase");
const { getSupabase } = require("./config/supabase");
const { discoverFirestore } = require("./services/firestoreDiscovery");
const { randomUUID } = require("crypto");

const app = express();

// Discovery jobs are held in memory for this service process. If Render restarts,
// an interrupted discovery can be safely started again because discovery is read-only.
const discoveryJobs = new Map();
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

// Start discovery in the background so the HTTP request returns immediately.
// Discovery is read-only; it does not write to or delete from Firestore.
app.post("/api/discovery/start", requireAdmin, async (req, res) => {
  const maxDepth = Number(req.body?.maxDepth ?? 20);
  if (!Number.isInteger(maxDepth) || maxDepth < 0 || maxDepth > 50) {
    return res.status(400).json({
      error: "maxDepth must be an integer between 0 and 50."
    });
  }

  const jobId = randomUUID();
  const job = {
    jobId,
    status: "queued",
    maxDepth,
    collectionCount: 0,
    totalDocuments: 0,
    scannedDocuments: 0,
    currentCollection: null,
    rootCollectionCount: null,
    startedAt: new Date().toISOString(),
    completedAt: null,
    result: null,
    error: null
  };
  discoveryJobs.set(jobId, job);

  res.status(202).json({
    ok: true,
    message: "Discovery started. Poll the status endpoint for progress.",
    jobId,
    statusUrl: `/api/discovery/${jobId}`
  });

  setImmediate(async () => {
    try {
      job.status = "running";
      console.log(`[Discovery ${jobId}] Started; maxDepth=${maxDepth}`);
      const result = await discoverFirestore(getFirebaseDb(), {
        maxDepth,
        onProgress: (progress) => {
          Object.assign(job, progress);
          console.log(
            `[Discovery ${jobId}] ${progress.status}: collections=${progress.collectionCount}, ` +
            `documents=${progress.totalDocuments}, scanned=${progress.scannedDocuments}, ` +
            `current=${progress.currentCollection || "(root collections)"}`
          );
        }
      });

      job.status = "completed";
      job.result = result;
      job.collectionCount = result.collectionCount;
      job.totalDocuments = result.totalDocuments;
      job.scannedDocuments = result.scannedDocuments;
      job.currentCollection = null;
      job.completedAt = new Date().toISOString();
      console.log(`[Discovery ${jobId}] Completed: ${result.collectionCount} collections, ${result.totalDocuments} documents`);
    } catch (error) {
      job.status = "failed";
      job.error = safeMessage(error);
      job.completedAt = new Date().toISOString();
      console.error(`[Discovery ${jobId}] Failed: ${job.error}`);
    }
  });
});

// Read discovery progress/results. The same ADMIN_TOKEN is required.
app.get("/api/discovery/:jobId", requireAdmin, (req, res) => {
  const job = discoveryJobs.get(req.params.jobId);
  if (!job) {
    return res.status(404).json({
      ok: false,
      error: "Discovery job not found. It may have expired after a service restart."
    });
  }

  res.json({
    ok: job.status !== "failed",
    jobId: job.jobId,
    status: job.status,
    maxDepth: job.maxDepth,
    rootCollectionCount: job.rootCollectionCount,
    collectionCount: job.collectionCount,
    totalDocuments: job.totalDocuments,
    scannedDocuments: job.scannedDocuments,
    currentCollection: job.currentCollection,
    startedAt: job.startedAt,
    completedAt: job.completedAt,
    error: job.error,
    result: job.status === "completed" ? job.result : undefined
  });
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
