-- Lock records of TUS uploads (TUS_LOCK_TYPE=postgres-v2), one row per upload being
-- written. The columns are those of tusLocksCollection in the metastore. A single-tenant
-- deployment keeps the same table in its own database (migrations/tenant).
CREATE TABLE IF NOT EXISTS public.tus_locks (
    pk text COLLATE "C" NOT NULL,
    owner text NOT NULL,
    release_requested_at bigint,
    tenant text,
    ttl bigint NOT NULL,
    version text NOT NULL,
    PRIMARY KEY (pk)
);
