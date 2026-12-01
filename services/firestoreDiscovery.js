/**
 * Read-only discovery of root collections and recursively reachable
 * subcollections. Firestore's API cannot globally enumerate orphaned
 * subcollections whose parent documents no longer exist.
 */
async function discoverFirestore(db, options = {}) {
  const maxDepth = options.maxDepth ?? 20;
  const onProgress = options.onProgress || (() => {});
  const collections = [];
  const visitedCollectionPaths = new Set();
  let totalDocuments = 0;
  let scannedDocuments = 0;

  async function scanCollection(collectionRef, depth) {
    const path = collectionRef.path;
    if (visitedCollectionPaths.has(path)) return;
    visitedCollectionPaths.add(path);

    onProgress({
      currentCollection: path,
      collectionCount: collections.length,
      totalDocuments,
      scannedDocuments,
      status: 'scanning'
    });

    const snapshot = await collectionRef.get();
    const entry = {
      collectionPath: path,
      documentCount: snapshot.size,
      depth
    };
    collections.push(entry);
    totalDocuments += snapshot.size;

    onProgress({
      currentCollection: path,
      collectionCount: collections.length,
      totalDocuments,
      scannedDocuments,
      status: 'scanning'
    });

    if (depth < maxDepth) {
      for (const doc of snapshot.docs) {
        scannedDocuments += 1;
        if (scannedDocuments % 25 === 0) {
          onProgress({
            currentCollection: path,
            collectionCount: collections.length,
            totalDocuments,
            scannedDocuments,
            status: 'scanning'
          });
        }

        const childCollections = await doc.ref.listCollections();
        for (const childCollection of childCollections) {
          await scanCollection(childCollection, depth + 1);
        }
      }
    } else {
      scannedDocuments += snapshot.size;
    }
  }

  const rootCollections = await db.listCollections();
  onProgress({
    currentCollection: null,
    collectionCount: 0,
    totalDocuments: 0,
    scannedDocuments: 0,
    status: 'scanning',
    rootCollectionCount: rootCollections.length
  });

  for (const collection of rootCollections) {
    await scanCollection(collection, 0);
  }

  collections.sort((a, b) => a.collectionPath.localeCompare(b.collectionPath));

  return {
    sourceProject: process.env.FIREBASE_PROJECT_ID || null,
    collectionCount: collections.length,
    totalDocuments,
    scannedDocuments,
    maxDepth,
    collections
  };
}

module.exports = { discoverFirestore };
