const admin = require('firebase-admin');

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function errorCode(error) {
  const raw = error?.code ?? error?.errorInfo?.code;
  if (typeof raw === 'number') return raw;
  if (typeof raw === 'string') {
    const match = raw.match(/(?:^|\s)(\d{1,2})(?:\s|$)/);
    if (match) return Number(match[1]);
    const names = {
      RESOURCE_EXHAUSTED: 8,
      DEADLINE_EXCEEDED: 4,
      ABORTED: 10,
      UNAVAILABLE: 14,
      INTERNAL: 13
    };
    for (const [name, code] of Object.entries(names)) {
      if (raw.includes(name)) return code;
    }
  }
  const message = error?.message || '';
  if (message.includes('RESOURCE_EXHAUSTED') || message.includes('Quota exceeded')) return 8;
  if (message.includes('DEADLINE_EXCEEDED')) return 4;
  if (message.includes('UNAVAILABLE')) return 14;
  return null;
}

function isQuotaError(error) {
  return errorCode(error) === 8 || /quota exceeded|resource_exhausted/i.test(error?.message || '');
}

async function withFirestoreRetry(operation, label) {
  const maxAttempts = Math.max(1, Number(process.env.DISCOVERY_RETRY_ATTEMPTS || 5));
  for (let attempt = 1; ; attempt += 1) {
    try {
      return await operation();
    } catch (error) {
      const code = errorCode(error);
      const retryable = [4, 8, 10, 13, 14].includes(code);
      if (!retryable || attempt >= maxAttempts) {
        error.isQuotaError = isQuotaError(error);
        throw error;
      }
      const base = Math.min(30000, 1000 * (2 ** (attempt - 1)));
      const jitter = Math.floor(Math.random() * 500);
      const waitMs = base + jitter;
      console.warn(`[Discovery] ${label} failed (attempt ${attempt}/${maxAttempts}, code=${code}); retrying in ${waitMs}ms`);
      await sleep(waitMs);
    }
  }
}

async function must(result, context) {
  if (result.error) throw new Error(`${context}: ${result.error.message}`);
  return result.data;
}

async function getRun(supabase, jobId) {
  const data = await must(
    await supabase.from('discovery_runs').select('*').eq('id', jobId).single(),
    'Could not load discovery job'
  );
  return data;
}

async function updateRun(supabase, jobId, values) {
  await must(
    await supabase.from('discovery_runs').update({ ...values, updated_at: new Date().toISOString() }).eq('id', jobId),
    'Could not update discovery job'
  );
}

async function refreshRunCounts(supabase, jobId, extra = {}) {
  const rows = await must(
    await supabase.from('discovery_collections')
      .select('collection_path, document_count, status')
      .eq('job_id', jobId),
    'Could not refresh discovery counts'
  );
  const totalDocuments = rows.reduce((sum, row) => sum + Number(row.document_count || 0), 0);
  const collectionCount = rows.length;
  await updateRun(supabase, jobId, {
    collection_count: collectionCount,
    total_documents: totalDocuments,
    scanned_documents: totalDocuments,
    ...extra
  });
  return { collectionCount, totalDocuments, scannedDocuments: totalDocuments };
}

async function seedRootCollections(db, supabase, run) {
  const roots = await withFirestoreRetry(() => db.listCollections(), 'list root collections');
  if (roots.length) {
    const rows = roots.map((collection) => ({
      job_id: run.id,
      collection_path: collection.path,
      depth: 0,
      status: 'pending',
      last_document_id: null,
      document_count: 0
    }));
    await must(
      await supabase.from('discovery_collections').upsert(rows, {
        onConflict: 'job_id,collection_path',
        ignoreDuplicates: true
      }),
      'Could not save root collections'
    );
  }

  // Mark initialization only after root rows are safely persisted. If the
  // process stops before this update, repeating the upsert is harmless.
  await updateRun(supabase, run.id, {
    root_collection_count: roots.length,
    root_initialized: true,
    status: 'scanning',
    current_collection: null
  });
  console.log(`[Discovery ${run.id}] Root collections found: ${roots.length}`);
}

async function saveChildCollections(supabase, jobId, parentDepth, childCollections, maxDepth) {
  if (parentDepth >= maxDepth || childCollections.length === 0) return;
  const rows = childCollections.map((collection) => ({
    job_id: jobId,
    collection_path: collection.path,
    depth: parentDepth + 1,
    status: 'pending',
    last_document_id: null,
    document_count: 0
  }));
  await must(
    await supabase.from('discovery_collections').upsert(rows, {
      onConflict: 'job_id,collection_path',
      ignoreDuplicates: true
    }),
    'Could not queue subcollections'
  );
}

async function scanOneCollection(db, supabase, jobId, initialRow, maxDepth, options) {
  const pageSize = Math.min(200, Math.max(10, Number(process.env.DISCOVERY_PAGE_SIZE || 100)));
  const requestDelayMs = Math.max(0, Number(process.env.DISCOVERY_REQUEST_DELAY_MS || 150));
  let row = initialRow;
  const collectionRef = db.collection(row.collection_path);

  await must(
    await supabase.from('discovery_collections')
      .update({ status: 'scanning', last_error: null })
      .eq('job_id', jobId)
      .eq('collection_path', row.collection_path),
    'Could not mark collection as scanning'
  );
  await updateRun(supabase, jobId, { current_collection: row.collection_path, status: 'scanning' });

  while (true) {
    let query = collectionRef
      .orderBy(admin.firestore.FieldPath.documentId())
      .limit(pageSize);
    if (row.last_document_id) query = query.startAfter(row.last_document_id);

    const snapshot = await withFirestoreRetry(() => query.get(), `read page ${row.collection_path}`);
    if (snapshot.empty) break;

    for (const doc of snapshot.docs) {
      if (row.depth < maxDepth) {
        const children = await withFirestoreRetry(
          () => doc.ref.listCollections(),
          `list subcollections for ${doc.ref.path}`
        );
        await saveChildCollections(supabase, jobId, row.depth, children, maxDepth);
        if (requestDelayMs) await sleep(requestDelayMs);
      }

      // Cursor and count are saved together in one row. If a restart happens,
      // the same document is either safely repeated or the cursor has advanced.
      row = {
        ...row,
        last_document_id: doc.id,
        document_count: Number(row.document_count || 0) + 1
      };
      await must(
        await supabase.from('discovery_collections').update({
          last_document_id: row.last_document_id,
          document_count: row.document_count,
          status: 'scanning',
          last_error: null
        }).eq('job_id', jobId).eq('collection_path', row.collection_path),
        `Could not checkpoint ${row.collection_path}`
      );
    }

    const counts = await refreshRunCounts(supabase, jobId, {
      current_collection: row.collection_path,
      status: 'scanning'
    });
    options.onProgress?.({
      currentCollection: row.collection_path,
      ...counts,
      status: 'scanning'
    });
    console.log(`[Discovery ${jobId}] ${row.collection_path}: ${row.document_count} documents; total scanned ${counts.scannedDocuments}`);

    if (snapshot.size < pageSize) break;
  }

  await must(
    await supabase.from('discovery_collections').update({ status: 'completed', last_error: null })
      .eq('job_id', jobId).eq('collection_path', row.collection_path),
    `Could not complete ${row.collection_path}`
  );
}

async function runPersistentDiscovery(db, supabase, jobId, options = {}) {
  let run = await getRun(supabase, jobId);
  const maxDepth = Number(run.max_depth);

  await updateRun(supabase, jobId, { status: 'scanning', error: null, completed_at: null });
  if (!run.root_initialized) {
    await seedRootCollections(db, supabase, run);
    run = await getRun(supabase, jobId);
  }

  while (true) {
    const pending = await must(
      await supabase.from('discovery_collections')
        .select('*')
        .eq('job_id', jobId)
        .in('status', ['pending', 'scanning'])
        .order('depth', { ascending: true })
        .order('collection_path', { ascending: true })
        .limit(1),
      'Could not load next collection'
    );
    if (!pending.length) break;
    await scanOneCollection(db, supabase, jobId, pending[0], maxDepth, options);
  }

  const counts = await refreshRunCounts(supabase, jobId, {
    status: 'completed',
    current_collection: null,
    completed_at: new Date().toISOString(),
    error: null
  });
  return counts;
}

module.exports = {
  runPersistentDiscovery,
  isQuotaError,
  errorCode
};
