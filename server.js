-- Durable Firestore discovery checkpoints.
-- Run once in Supabase Dashboard -> SQL Editor.

create table if not exists public.discovery_runs (
  id uuid primary key,
  source_project text not null,
  status text not null default 'queued'
    check (status in ('queued', 'scanning', 'paused', 'completed', 'failed')),
  max_depth integer not null default 20,
  root_initialized boolean not null default false,
  root_collection_count integer,
  collection_count integer not null default 0,
  total_documents bigint not null default 0,
  scanned_documents bigint not null default 0,
  current_collection text,
  error text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  completed_at timestamptz
);

create table if not exists public.discovery_collections (
  id bigint generated always as identity primary key,
  job_id uuid not null references public.discovery_runs(id) on delete cascade,
  collection_path text not null,
  depth integer not null,
  status text not null default 'pending'
    check (status in ('pending', 'scanning', 'completed')),
  last_document_id text,
  document_count bigint not null default 0,
  last_error text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  unique (job_id, collection_path)
);

create index if not exists idx_discovery_runs_status
  on public.discovery_runs(status);
create index if not exists idx_discovery_collections_job_status_depth
  on public.discovery_collections(job_id, status, depth);

alter table public.discovery_runs enable row level security;
alter table public.discovery_collections enable row level security;
