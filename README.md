# Firestore to Supabase

A separate Node.js service for safely discovering and migrating Firestore data into Supabase.

## Current starter functionality

- Public health endpoint: `GET /api/health`
- Protected Firebase and Supabase connection test: `GET /api/connections/test`
- Protected, read-only Firestore collection discovery: `POST /api/discovery/start`
- Recursive discovery of reachable subcollections
- No Firestore writes or deletes

## Local setup

1. Install Node.js 20 or newer.
2. Run `npm install`.
3. Copy `.env.example` to `.env`.
4. Fill in the environment variables (never commit `.env`).
5. Run `npm start`.

## Environment variables

- `PORT`: supplied automatically by Render.
- `ADMIN_TOKEN`: long random secret used as a Bearer token for protected endpoints.
- `FIREBASE_SERVICE_ACCOUNT_JSON`: complete service-account JSON.
- `FIREBASE_PROJECT_ID`: Firebase project ID.
- `SUPABASE_URL`: Supabase project URL.
- `SUPABASE_SERVICE_ROLE_KEY`: server-side Supabase service-role key.

Never put credentials in frontend code, GitHub, screenshots, or chat messages.

## Test endpoints

Health:
`GET /api/health`

Protected connection test:
`GET /api/connections/test`

Protected discovery:
`POST /api/discovery/start`
JSON body:
`{"maxDepth":20}`

For protected endpoints, send:
`Authorization: Bearer YOUR_ADMIN_TOKEN`

## Important discovery limitation

The Firestore Admin SDK can list root collections and subcollections reachable through existing documents. It cannot globally discover orphaned subcollections whose parent documents have been deleted.

## Next development stages

1. Persist discovery results.
2. Implement batched document export and JSON-safe Firestore type conversion.
3. Implement idempotent Supabase upserts.
4. Add durable checkpoints, retries, and reports.
5. Add an authenticated dashboard.
6. Test on separate non-production Firebase and Supabase projects before production use.
