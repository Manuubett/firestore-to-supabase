/**
 * Read-only discovery of root collections and recursively reachable
 * subcollections. Firestore's API cannot globally enumerate orphaned
 * subcollections whose parent documents no longer exist.
 */
async function discoverFirestore(db, options = {}) {
  const maxDepth = options.maxDepth ?? 20;
  const collections = [];
  const visitedCollectionPaths = new Set();
  let totalDocuments = 0;

  async function scanCollection(collectionRef, depth) {
    const path = collectionRef.path;
    if (visitedCollectionPaths.has(path)) return;
    visitedCollectionPaths.add(path);

    const snapshot = await collectionRef.get();
    const entry = {
      collectionPath: path,
      documentCount: snapshot.size,
      depth
    };
    collections.push(entry);
    totalDocuments += snapshot.size;

    if (depth >= maxDepth) return;

    for (const doc of snapshot.docs) {
      const childCollections = await doc.ref.listCollections();
      for (const childCollection of childCollections) {
        await scanCollection(childCollection, depth + 1);
      }
    }
  }

  const rootCollections = await db.listCollections();
  for (const collection of rootCollections) {
    await scanCollection(collection, 0);
  }

  collections.sort((a, b) =>
    a.collectionPath.localeCompare(b.collectionPath)
  );

  return {
    sourceProject: process.env.FIREBASE_PROJECT_ID || null,
    collectionCount: collections.length,
    totalDocuments,
    maxDepth,
    collections
  };
}

module.exports = { discoverFirestore };
