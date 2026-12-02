const admin = require('firebase-admin');

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const TYPE_KEY = '__firestore_migration_type__';

function serializeFirestoreValue(value) {
  if (value === null) return null;
  if (value === undefined) return { [TYPE_KEY]: 'undefined' };

  if (typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number') {
    if (Number.isNaN(value)) return { [TYPE_KEY]: 'number', value: 'NaN' };
    if (value === Infinity) return { [TYPE_KEY]: 'number', value: 'Infinity' };
    if (value === -Infinity) return { [TYPE_KEY]: 'number', value: '-Infinity' };
    if (Object.is(value, -0)) return { [TYPE_KEY]: 'number', value: '-0' };
    return value;
  }
  if (typeof value === 'bigint') return { [TYPE_KEY]: 'bigint', value: value.toString() };

  if (Buffer.isBuffer(value) || value instanceof Uint8Array) {
    return { [TYPE_KEY]: 'bytes', base64: Buffer.from(value).toString('base64') };
  }
  if ((value?.constructor?.name === 'Bytes' || value?.constructor?.name === 'Blob') && typeof value.toBase64 === 'function') {
    return { [TYPE_KEY]: 'bytes', base64: value.toBase64() };
  }

  if (value instanceof Date) {
    return { [TYPE_KEY]: 'date', iso: value.toISOString() };
  }

  if (admin.firestore.Timestamp && value instanceof admin.firestore.Timestamp) {
    return {
      [TYPE_KEY]: 'timestamp',
      seconds: value.seconds,
      nanoseconds: value.nanoseconds
    };
  }

  if (admin.firestore.GeoPoint && value instanceof admin.firestore.GeoPoint) {
    return {
      [TYPE_KEY]: 'geopoint',
      latitude: value.latitude,
      longitude: value.longitude
    };
  }

  if (value instanceof admin.firestore.DocumentReference) {
    return {
      [TYPE_KEY]: 'document_reference',
      projectId: value.firestore?.projectId || null,
      path: value.path
    };
  }

  if (Array.isArray(value)) {
    return value.map((item) => serializeFirestoreValue(item));
  }

  if (typeof value === 'object') {
    const entries = Object.entries(value).map(([key, child]) => [key, serializeFirestoreValue(child)]);
    // Escape user maps containing our reserved marker so they can be decoded without ambiguity.
    if (Object.prototype.hasOwnProperty.call(value, TYPE_KEY)) {
      return { [TYPE_KEY]: 'map', entries };
    }
    return Object.fromEntries(entries);
  }

  return { [TYPE_KEY]: 'unsupported', value: String(value) };
}

function errorCode(error) {
  const raw = error?.code ?? error?.errorInfo?.code;
  if (typeof raw === 'number') return raw;
  if (typeof raw === 'string') {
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
    const match = raw.match(/(?:^|\s)(\d{1,2})(?:\s|$)/);
    if (match) return Number(match[1]);
  }
  const message = error?.message || '';
  if (/RESOURCE_EXHAUSTED|quota exceeded/i.test(message)) return 8;
  if (/DEADLINE_EXCEEDED/i.test(message)) return 4;
  if (/UNAVAILABLE/i.test(message)) return 14;
  return null;
}

function isQuotaError(error) {
  return errorCode(error) === 8 || /quota exceeded|resource_exhausted/i.test(error?.message || '');
}

async function withFirestoreRetry(operation, label) {
  const maxAttempts = Math.max(1, Number(process.env.MIGRATION_RETRY_ATTEMPTS || 5));
  for (let attempt = 1; ; attempt += 1) {
    try {
      return await operation();
    } catch (error) {
      const code = errorCode(error);
      if (![4, 8, 10, 13, 14].includes(code) || attempt >= maxAttempts) throw error;
      const delay = Math.min(30000, 1000 * (2 ** (attempt - 1))) + Math.floor(Math.random() * 500);
      console.warn(`[Migration] ${label} failed (attempt ${attempt}/${maxAttempts}, code=${code}); retrying in ${delay}ms`);
      await sleep(delay);
    }
  }
}

async function must(result, context) {
  if (result.error) throw new Error(`${context}: ${result.error.message}`);
  return result.data;
}

async function refreshMigrationTotals(supabase, migrationId, extra = {}) {
  const rows = await must(
    await supabase.from('migration_collection_progress')
      .select('imported_documents,failed_documents')
      .eq('migration_id', migrationId),
    'Could not refresh migration totals'
  );
  const imported = rows.reduce((sum, row) => sum + Number(row.imported_documents || 0), 0);
  const failed = rows.reduce((sum, row) => sum + Number(row.failed_documents || 0), 0);
  await must(
    await supabase.from('migration_jobs').update({
      imported_documents: imported,
      failed_documents: failed,
      skipped_documents: 0,
      updated_at: new Date().toISOString(),
      ...extra
    }).eq('id', migrationId),
    'Could not update migration job totals'
  );
  return { importedDocuments: imported, failedDocuments: failed };
}

async function recordDocumentError(supabase, migrationId, documentPath, message) {
  const existing = await must(
    await supabase.from('migration_errors')
      .select('id,attempt_count')
      .eq('migration_id', migrationId)
      .eq('document_path', documentPath)
      .limit(1),
    'Could not check existing document error'
  );
  const values = {
    error_message: message.slice(0, 4000),
    attempt_count: Number(existing[0]?.attempt_count || 0) + 1,
    resolved: false,
    updated_at: new Date().toISOString()
  };
  if (existing[0]) {
    await must(
      await supabase.from('migration_errors').update(values).eq('id', existing[0].id),
      'Could not update document error'
    );
  } else {
    await must(
      await supabase.from('migration_errors').insert({
        migration_id: migrationId,
        document_path: documentPath,
        ...values
      }),
      'Could not record document error'
    );
  }
}

async function processCollection(db, supabase, migration, row, options) {
  const pageSize = Math.min(200, Math.max(10, Number(process.env.MIGRATION_PAGE_SIZE || 100)));
  const writeBatchSize = Math.min(100, Math.max(10, Number(process.env.MIGRATION_WRITE_BATCH_SIZE || 50)));
  const requestDelayMs = Math.max(0, Number(process.env.MIGRATION_REQUEST_DELAY_MS || 100));
  let lastDocumentId = row.last_document_id;
  let importedCount = Number(row.imported_documents || 0);
  let failedCount = Number(row.failed_documents || 0);

  await must(
    await supabase.from('migration_collection_progress').update({ status: 'running', last_error: null })
      .eq('migration_id', migration.id).eq('collection_path', row.collection_path),
    `Could not mark ${row.collection_path} as running`
  );

  const collectionRef = db.collection(row.collection_path);
  while (true) {
    const currentTotals = await refreshMigrationTotals(supabase, migration.id);
    if (migration.max_documents !== null && currentTotals.importedDocuments + currentTotals.failedDocuments >= Number(migration.max_documents)) {
      return { pilotLimitReached: true, importedCount, failedCount };
    }

    let effectivePageSize = pageSize;
    if (migration.max_documents !== null) {
      const remaining = Number(migration.max_documents) - currentTotals.importedDocuments - currentTotals.failedDocuments;
      effectivePageSize = Math.max(1, Math.min(pageSize, remaining));
    }

    let query = collectionRef.orderBy(admin.firestore.FieldPath.documentId()).limit(effectivePageSize);
    if (lastDocumentId) query = query.startAfter(lastDocumentId);
    const snapshot = await withFirestoreRetry(() => query.get(), `read ${row.collection_path}`);
    if (snapshot.empty) break;

    const goodRows = [];
    const badDocs = [];
    for (const doc of snapshot.docs) {
      const documentPath = doc.ref.path;
      try {
        goodRows.push({
          source_project: migration.source_project,
          collection_path: row.collection_path,
          document_id: doc.id,
          document_path: documentPath,
          data: serializeFirestoreValue(doc.data() || {}),
          last_migration_id: migration.id,
          migrated_at: new Date().toISOString(),
          updated_at: new Date().toISOString()
        });
      } catch (error) {
        badDocs.push({ documentPath, message: error?.message || 'Could not serialize Firestore document.' });
      }
    }

    // Upserts are idempotent because the destination has UNIQUE(source_project, document_path).
    for (let offset = 0; offset < goodRows.length; offset += writeBatchSize) {
      const chunk = goodRows.slice(offset, offset + writeBatchSize);
      await must(
        await supabase.from('firestore_documents').upsert(chunk, {
          onConflict: 'source_project,document_path'
        }),
        `Could not write documents from ${row.collection_path}`
      );
    }

    for (const failed of badDocs) {
      await recordDocumentError(supabase, migration.id, failed.documentPath, failed.message);
    }

    // Save the cursor only after all successful upserts and error records have been saved.
    // If this checkpoint fails, the page is replayed safely by the unique-key upsert.
    lastDocumentId = snapshot.docs[snapshot.docs.length - 1].id;
    importedCount += goodRows.length;
    failedCount += badDocs.length;
    await must(
      await supabase.from('migration_collection_progress').update({
        last_document_id: lastDocumentId,
        imported_documents: importedCount,
        failed_documents: failedCount,
        status: 'running',
        last_error: null,
        updated_at: new Date().toISOString()
      }).eq('migration_id', migration.id).eq('collection_path', row.collection_path),
      `Could not checkpoint ${row.collection_path}`
    );

    const totals = await refreshMigrationTotals(supabase, migration.id);
    options.onProgress?.({
      migrationId: migration.id,
      currentCollection: row.collection_path,
      importedDocuments: totals.importedDocuments,
      failedDocuments: totals.failedDocuments,
      status: 'running'
    });
    console.log(`[Migration ${migration.id}] ${row.collection_path}: imported=${importedCount}, failed=${failedCount}, total=${totals.importedDocuments}`);

    if (requestDelayMs) await sleep(requestDelayMs);
    if (snapshot.size < effectivePageSize) break;
  }

  await must(
    await supabase.from('migration_collection_progress').update({
      status: 'completed',
      last_error: null,
      updated_at: new Date().toISOString()
    }).eq('migration_id', migration.id).eq('collection_path', row.collection_path),
    `Could not complete ${row.collection_path}`
  );
  return { pilotLimitReached: false, importedCount, failedCount };
}

async function runMigration(db, supabase, migrationId, options = {}) {
  const migration = await must(
    await supabase.from('migration_jobs').select('*').eq('id', migrationId).single(),
    'Could not load migration job'
  );

  await must(
    await supabase.from('migration_jobs').update({
      status: 'running',
      started_at: migration.started_at || new Date().toISOString(),
      completed_at: null,
      updated_at: new Date().toISOString()
    }).eq('id', migrationId),
    'Could not mark migration as running'
  );

  while (true) {
    const totals = await refreshMigrationTotals(supabase, migrationId);
    if (migration.max_documents !== null && totals.importedDocuments + totals.failedDocuments >= Number(migration.max_documents)) {
      await refreshMigrationTotals(supabase, migrationId, {
        status: 'pilot_completed',
        completed_at: new Date().toISOString()
      });
      return { status: 'pilot_completed', ...totals };
    }

    const pending = await must(
      await supabase.from('migration_collection_progress')
        .select('*')
        .eq('migration_id', migrationId)
        .in('status', ['pending', 'running'])
        .order('depth', { ascending: true })
        .order('collection_path', { ascending: true })
        .limit(1),
      'Could not load next collection to migrate'
    );
    if (!pending.length) break;

    const result = await processCollection(db, supabase, migration, pending[0], options);
    if (result.pilotLimitReached) {
      const updatedTotals = await refreshMigrationTotals(supabase, migrationId, {
        status: 'pilot_completed',
        completed_at: new Date().toISOString()
      });
      return { status: 'pilot_completed', ...updatedTotals };
    }
  }

  const totals = await refreshMigrationTotals(supabase, migrationId);
  const status = totals.failedDocuments > 0 ? 'completed_with_errors' : 'completed';
  await refreshMigrationTotals(supabase, migrationId, {
    status,
    completed_at: new Date().toISOString()
  });
  return { status, ...totals };
}

module.exports = {
  runMigration,
  serializeFirestoreValue,
  isQuotaError,
  errorCode
};
