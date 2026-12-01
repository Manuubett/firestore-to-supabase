require('dotenv').config();

const express = require('express');
const cors = require('cors');
const compression = require('compression');
const { randomUUID } = require('crypto');
const { requireAdmin } = require('./middleware/auth');
const { getFirebaseDb } = require('./config/firebase');
const { getSupabase } = require('./config/supabase');
const { runPersistentDiscovery, isQuotaError } = require('./services/firestoreDiscovery');

const app = express();
const activeJobs = new Set();
app.use(cors());
app.use(compression());
app.use(express.json({ limit: '1mb' }));

app.get('/', (_req, res) => {
  res.json({ ok: true, service: 'firestore-to-supabase', status: 'running' });
});

app.get('/api/health', (_req, res) => {
  res.json({ ok: true, service: 'firestore-to-supabase' });
});

app.get('/api/connections/test', requireAdmin, async (_req, res) => {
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
    const { error } = await supabase.from('migration_jobs').select('id').limit(1);
    if (error) throw error;
    const { error: discoveryError } = await supabase.from('discovery_runs').select('id').limit(1);
    if (discoveryError) throw discoveryError;
    result.supabase.connected = true;
  } catch (error) {
    result.supabase.error = safeMessage(error);
  }

  const ok = result.firebase.connected && result.supabase.connected;
  res.status(ok ? 200 : 503).json({ ok, connections: result });
});

async function executeDiscovery(jobId) {
  if (activeJobs.has(jobId)) return;
  activeJobs.add(jobId);
  const supabase = getSupabase();
  try {
    console.log(`[Discovery ${jobId}] Starting/resuming durable scan`);
    const counts = await runPersistentDiscovery(getFirebaseDb(), supabase, jobId, {
      onProgress: (progress) => {
        console.log(`[Discovery ${jobId}] ${progress.status}: collections=${progress.collectionCount}, documents=${progress.totalDocuments}, scanned=${progress.scannedDocuments}, current=${progress.currentCollection || '(none)'}`);
      }
    });
    console.log(`[Discovery ${jobId}] Completed: ${counts.collectionCount} collections, ${counts.totalDocuments} documents`);
  } catch (error) {
    const quota = isQuotaError(error);
    const status = quota ? 'paused' : 'failed';
    const message = safeMessage(error);
    console.error(`[Discovery ${jobId}] ${status}: ${message}`);
    try {
      await supabase.from('discovery_runs').update({
        status,
        error: message,
        updated_at: new Date().toISOString()
      }).eq('id', jobId);
      const { data: current } = await supabase.from('discovery_runs')
        .select('current_collection').eq('id', jobId).single();
      if (current?.current_collection) {
        await supabase.from('discovery_collections').update({ last_error: message })
          .eq('job_id', jobId).eq('collection_path', current.current_collection);
      }
    } catch (saveError) {
      console.error(`[Discovery ${jobId}] Could not save failure state: ${safeMessage(saveError)}`);
    }
  } finally {
    activeJobs.delete(jobId);
  }
}

app.post('/api/discovery/start', requireAdmin, async (req, res) => {
  const maxDepth = Number(req.body?.maxDepth ?? 20);
  if (!Number.isInteger(maxDepth) || maxDepth < 0 || maxDepth > 50) {
    return res.status(400).json({ error: 'maxDepth must be an integer between 0 and 50.' });
  }

  try {
    const supabase = getSupabase();
    const jobId = randomUUID();
    const { error } = await supabase.from('discovery_runs').insert({
      id: jobId,
      source_project: process.env.FIREBASE_PROJECT_ID || 'unknown',
      status: 'queued',
      max_depth: maxDepth,
      root_initialized: false,
      root_collection_count: null,
      collection_count: 0,
      total_documents: 0,
      scanned_documents: 0,
      current_collection: null,
      error: null
    });
    if (error) throw error;

    res.status(202).json({
      ok: true,
      message: 'Discovery job created. Progress is saved in Supabase and can resume after a restart.',
      jobId,
      statusUrl: `/api/discovery/${jobId}`
    });
    setImmediate(() => executeDiscovery(jobId));
  } catch (error) {
    console.error('Could not create discovery job:', safeMessage(error));
    res.status(503).json({ ok: false, error: safeMessage(error) });
  }
});

app.post('/api/discovery/:jobId/resume', requireAdmin, async (req, res) => {
  try {
    const supabase = getSupabase();
    const { data: job, error } = await supabase.from('discovery_runs')
      .select('id,status').eq('id', req.params.jobId).single();
    if (error || !job) return res.status(404).json({ ok: false, error: 'Discovery job not found.' });
    if (!['paused', 'failed', 'scanning', 'queued'].includes(job.status)) {
      return res.status(409).json({ ok: false, error: `This job cannot be resumed from status ${job.status}.` });
    }
    if (activeJobs.has(job.id)) {
      return res.status(409).json({ ok: false, error: 'This job is already running.' });
    }
    await supabase.from('discovery_runs').update({ status: 'queued', error: null, updated_at: new Date().toISOString() }).eq('id', job.id);
    res.status(202).json({ ok: true, message: 'Discovery resume requested from its last saved checkpoint.', jobId: job.id });
    setImmediate(() => executeDiscovery(job.id));
  } catch (error) {
    res.status(503).json({ ok: false, error: safeMessage(error) });
  }
});

app.get('/api/discovery/:jobId', requireAdmin, async (req, res) => {
  try {
    const supabase = getSupabase();
    const { data: job, error } = await supabase.from('discovery_runs')
      .select('*').eq('id', req.params.jobId).single();
    if (error || !job) return res.status(404).json({ ok: false, error: 'Discovery job not found.' });

    const { data: collections, error: collectionsError } = await supabase.from('discovery_collections')
      .select('collection_path,depth,document_count,status,last_document_id,last_error')
      .eq('job_id', job.id)
      .order('collection_path', { ascending: true });
    if (collectionsError) throw collectionsError;

    res.json({
      ok: !['failed', 'paused'].includes(job.status),
      jobId: job.id,
      status: job.status,
      maxDepth: job.max_depth,
      rootCollectionCount: job.root_collection_count,
      collectionCount: job.collection_count,
      totalDocuments: job.total_documents,
      scannedDocuments: job.scanned_documents,
      currentCollection: job.current_collection,
      startedAt: job.created_at,
      updatedAt: job.updated_at,
      completedAt: job.completed_at,
      error: job.error,
      collections: job.status === 'completed' ? collections : undefined,
      partialCollections: job.status === 'completed' ? undefined : collections
    });
  } catch (error) {
    res.status(503).json({ ok: false, error: safeMessage(error) });
  }
});

app.use((err, _req, res, _next) => {
  console.error('Unhandled application error:', safeMessage(err));
  res.status(500).json({ error: 'Internal server error.' });
});

function safeMessage(error) {
  return error?.message || 'Unknown error';
}

async function recoverInterruptedJobs() {
  try {
    const supabase = getSupabase();
    const { data, error } = await supabase.from('discovery_runs')
      .select('id').in('status', ['queued', 'scanning']);
    if (error) throw error;
    for (const job of data || []) setImmediate(() => executeDiscovery(job.id));
    if (data?.length) console.log(`[Discovery] Recovering ${data.length} unfinished job(s)`);
  } catch (error) {
    console.error('[Discovery] Startup recovery skipped:', safeMessage(error));
  }
}

const port = Number(process.env.PORT || 3000);
app.listen(port, '0.0.0.0', () => {
  console.log(`Firestore-to-Supabase service listening on port ${port}`);
  recoverInterruptedJobs();
});
