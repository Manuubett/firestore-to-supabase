require('dotenv').config();

const express = require('express');
const cors = require('cors');
const compression = require('compression');
const { randomUUID } = require('crypto');
const { requireAdmin } = require('./middleware/auth');
const { getFirebaseDb } = require('./config/firebase');
const { getSupabase } = require('./config/supabase');
const { runPersistentDiscovery, isQuotaError: isDiscoveryQuotaError } = require('./services/firestoreDiscovery');
const { runMigration, isQuotaError: isMigrationQuotaError } = require('./services/firestoreMigration');

const app = express();
const activeDiscoveryJobs = new Set();
const activeMigrations = new Set();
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
    for (const table of ['migration_jobs', 'migration_collection_progress', 'discovery_runs', 'discovery_collections', 'firestore_documents', 'migration_errors']) {
      const { error } = await supabase.from(table).select('*', { head: true, count: 'exact' }).limit(1);
      if (error) throw new Error(`${table}: ${error.message}`);
    }
    result.supabase.connected = true;
  } catch (error) {
    result.supabase.error = safeMessage(error);
  }

  const ok = result.firebase.connected && result.supabase.connected;
  res.status(ok ? 200 : 503).json({ ok, connections: result });
});

// ----------------------------- DISCOVERY API -----------------------------

async function executeDiscovery(jobId) {
  if (activeDiscoveryJobs.has(jobId)) return;
  activeDiscoveryJobs.add(jobId);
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
    const status = isDiscoveryQuotaError(error) ? 'paused' : 'failed';
    const message = safeMessage(error);
    console.error(`[Discovery ${jobId}] ${status}: ${message}`);
    try {
      await supabase.from('discovery_runs').update({ status, error: message, updated_at: new Date().toISOString() }).eq('id', jobId);
      const { data: current } = await supabase.from('discovery_runs').select('current_collection').eq('id', jobId).single();
      if (current?.current_collection) {
        await supabase.from('discovery_collections').update({ last_error: message })
          .eq('job_id', jobId).eq('collection_path', current.current_collection);
      }
    } catch (saveError) {
      console.error(`[Discovery ${jobId}] Could not save failure state: ${safeMessage(saveError)}`);
    }
  } finally {
    activeDiscoveryJobs.delete(jobId);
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
    const { data: job, error } = await supabase.from('discovery_runs').select('id,status').eq('id', req.params.jobId).single();
    if (error || !job) return res.status(404).json({ ok: false, error: 'Discovery job not found.' });
    if (!['paused', 'failed', 'scanning', 'queued'].includes(job.status)) {
      return res.status(409).json({ ok: false, error: `This job cannot be resumed from status ${job.status}.` });
    }
    if (activeDiscoveryJobs.has(job.id)) return res.status(409).json({ ok: false, error: 'This job is already running.' });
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
    const { data: job, error } = await supabase.from('discovery_runs').select('*').eq('id', req.params.jobId).single();
    if (error || !job) return res.status(404).json({ ok: false, error: 'Discovery job not found.' });
    const { data: collections, error: collectionsError } = await supabase.from('discovery_collections')
      .select('collection_path,depth,document_count,status,last_document_id,last_error')
      .eq('job_id', job.id).order('collection_path', { ascending: true });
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

// ------------------------------ MIGRATION API -----------------------------

async function executeMigration(migrationId) {
  if (activeMigrations.has(migrationId)) return;
  activeMigrations.add(migrationId);
  const supabase = getSupabase();
  try {
    console.log(`[Migration ${migrationId}] Starting/resuming data transfer`);
    const result = await runMigration(getFirebaseDb(), supabase, migrationId, {
      onProgress: (progress) => {
        console.log(`[Migration ${migrationId}] ${progress.status}: imported=${progress.importedDocuments}, failed=${progress.failedDocuments}, current=${progress.currentCollection}`);
      }
    });
    console.log(`[Migration ${migrationId}] Finished with status=${result.status}, imported=${result.importedDocuments}, failed=${result.failedDocuments}`);
  } catch (error) {
    const status = isMigrationQuotaError(error) ? 'paused' : 'failed';
    const message = safeMessage(error);
    console.error(`[Migration ${migrationId}] ${status}: ${message}`);
    try {
      await supabase.from('migration_jobs').update({ status, updated_at: new Date().toISOString() }).eq('id', migrationId);
      const { data: running } = await supabase.from('migration_collection_progress')
        .select('collection_path').eq('migration_id', migrationId).eq('status', 'running').limit(1);
      if (running?.[0]) {
        await supabase.from('migration_collection_progress').update({ last_error: message, updated_at: new Date().toISOString() })
          .eq('migration_id', migrationId).eq('collection_path', running[0].collection_path);
      }
    } catch (saveError) {
      console.error(`[Migration ${migrationId}] Could not save failure state: ${safeMessage(saveError)}`);
    }
  } finally {
    activeMigrations.delete(migrationId);
  }
}

app.post('/api/migration/start', requireAdmin, async (req, res) => {
  const discoveryJobId = String(req.body?.discoveryJobId || '').trim();
  const maxDocuments = req.body?.maxDocuments === undefined || req.body?.maxDocuments === null
    ? null
    : Number(req.body.maxDocuments);

  if (!discoveryJobId) return res.status(400).json({ ok: false, error: 'discoveryJobId is required.' });
  if (maxDocuments !== null && (!Number.isInteger(maxDocuments) || maxDocuments < 1 || maxDocuments > 1000)) {
    return res.status(400).json({ ok: false, error: 'maxDocuments must be an integer between 1 and 1000.' });
  }

  try {
    const supabase = getSupabase();
    const { data: discovery, error: discoveryError } = await supabase.from('discovery_runs')
      .select('id,source_project,status,collection_count,total_documents')
      .eq('id', discoveryJobId).single();
    if (discoveryError || !discovery) return res.status(404).json({ ok: false, error: 'Discovery job not found.' });
    if (discovery.status !== 'completed') {
      return res.status(409).json({ ok: false, error: `Discovery must be completed before migration. Current status: ${discovery.status}.` });
    }

    const { data: discoveredCollections, error: collectionsError } = await supabase.from('discovery_collections')
      .select('collection_path,depth,document_count,status')
      .eq('job_id', discoveryJobId)
      .order('depth', { ascending: true })
      .order('collection_path', { ascending: true });
    if (collectionsError) throw collectionsError;
    if (!discoveredCollections?.length) return res.status(409).json({ ok: false, error: 'Discovery report contains no collections.' });
    const unfinished = discoveredCollections.filter((item) => item.status !== 'completed');
    if (unfinished.length) {
      return res.status(409).json({ ok: false, error: `${unfinished.length} discovered collection(s) are not completed. Do not start migration yet.` });
    }

    const migrationId = randomUUID();
    const totalDocuments = discoveredCollections.reduce((sum, item) => sum + Number(item.document_count || 0), 0);
    const { error: insertError } = await supabase.from('migration_jobs').insert({
      id: migrationId,
      source_project: discovery.source_project,
      status: 'pending',
      total_collections: discoveredCollections.length,
      total_documents: totalDocuments,
      imported_documents: 0,
      failed_documents: 0,
      skipped_documents: 0,
      started_at: null,
      completed_at: null,
      max_documents: maxDocuments
    });
    if (insertError) throw insertError;

    const progressRows = discoveredCollections.map((item) => ({
      migration_id: migrationId,
      collection_path: item.collection_path,
      depth: item.depth,
      total_documents: item.document_count,
      imported_documents: 0,
      failed_documents: 0,
      last_document_id: null,
      status: 'pending',
      last_error: null
    }));
    const { error: progressError } = await supabase.from('migration_collection_progress').insert(progressRows);
    if (progressError) {
      await supabase.from('migration_jobs').delete().eq('id', migrationId);
      throw progressError;
    }

    res.status(202).json({
      ok: true,
      message: maxDocuments === null
        ? 'Full migration job created. Progress is checkpointed in Supabase and can resume after a restart.'
        : `Pilot migration created with a limit of ${maxDocuments} documents. It will stop as pilot_completed; start a new full job after reviewing the pilot.`,
      migrationId,
      sourceProject: discovery.source_project,
      totalCollections: discoveredCollections.length,
      totalDocuments,
      maxDocuments,
      statusUrl: `/api/migration/${migrationId}`
    });
    setImmediate(() => executeMigration(migrationId));
  } catch (error) {
    console.error('Could not create migration job:', safeMessage(error));
    res.status(503).json({ ok: false, error: safeMessage(error) });
  }
});

app.get('/api/migration/:migrationId', requireAdmin, async (req, res) => {
  try {
    const supabase = getSupabase();
    const { data: job, error } = await supabase.from('migration_jobs').select('*').eq('id', req.params.migrationId).single();
    if (error || !job) return res.status(404).json({ ok: false, error: 'Migration job not found.' });
    const { data: collections, error: collectionError } = await supabase.from('migration_collection_progress')
      .select('collection_path,depth,total_documents,imported_documents,failed_documents,last_document_id,status,last_error')
      .eq('migration_id', job.id).order('depth', { ascending: true }).order('collection_path', { ascending: true });
    if (collectionError) throw collectionError;
    res.json({
      ok: !['failed', 'paused'].includes(job.status),
      migrationId: job.id,
      sourceProject: job.source_project,
      status: job.status,
      totalCollections: job.total_collections,
      totalDocuments: job.total_documents,
      importedDocuments: job.imported_documents,
      failedDocuments: job.failed_documents,
      skippedDocuments: job.skipped_documents,
      maxDocuments: job.max_documents,
      startedAt: job.started_at,
      updatedAt: job.updated_at,
      completedAt: job.completed_at,
      collections
    });
  } catch (error) {
    res.status(503).json({ ok: false, error: safeMessage(error) });
  }
});

app.post('/api/migration/:migrationId/resume', requireAdmin, async (req, res) => {
  try {
    const supabase = getSupabase();
    const { data: job, error } = await supabase.from('migration_jobs').select('id,status,max_documents').eq('id', req.params.migrationId).single();
    if (error || !job) return res.status(404).json({ ok: false, error: 'Migration job not found.' });
    if (!['paused', 'failed', 'running', 'pending'].includes(job.status)) {
      return res.status(409).json({ ok: false, error: `This migration cannot be resumed from status ${job.status}.` });
    }
    if (job.max_documents !== null) {
      return res.status(409).json({ ok: false, error: 'Pilot jobs are not resumable. After reviewing the pilot, start a new full migration job.' });
    }
    if (activeMigrations.has(job.id)) return res.status(409).json({ ok: false, error: 'This migration is already running.' });
    await supabase.from('migration_jobs').update({ status: 'pending', updated_at: new Date().toISOString() }).eq('id', job.id);
    res.status(202).json({ ok: true, message: 'Migration resume requested from its last saved checkpoint.', migrationId: job.id });
    setImmediate(() => executeMigration(job.id));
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
  const supabase = getSupabase();
  try {
    const { data: discoveryJobs, error: discoveryError } = await supabase.from('discovery_runs')
      .select('id').in('status', ['queued', 'scanning']);
    if (discoveryError) throw discoveryError;
    for (const job of discoveryJobs || []) setImmediate(() => executeDiscovery(job.id));
    if (discoveryJobs?.length) console.log(`[Discovery] Recovering ${discoveryJobs.length} unfinished job(s)`);
  } catch (error) {
    console.error('[Discovery] Startup recovery skipped:', safeMessage(error));
  }

  try {
    const { data: migrationJobs, error: migrationError } = await supabase.from('migration_jobs')
      .select('id').in('status', ['pending', 'running']);
    if (migrationError) throw migrationError;
    for (const job of migrationJobs || []) setImmediate(() => executeMigration(job.id));
    if (migrationJobs?.length) console.log(`[Migration] Recovering ${migrationJobs.length} unfinished job(s)`);
  } catch (error) {
    console.error('[Migration] Startup recovery skipped:', safeMessage(error));
  }
}

const port = Number(process.env.PORT || 3000);
app.listen(port, '0.0.0.0', () => {
  console.log(`Firestore-to-Supabase service listening on port ${port}`);
  recoverInterruptedJobs();
});
