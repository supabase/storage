-- Lock records of TUS uploads (TUS_LOCK_TYPE=postgres-v2), one row per upload being
-- written. The columns are those of tusLocksCollection in the metastore. Single-tenant
-- only: a multitenant deployment keeps the same table in its multitenant database
-- (migrations/multitenant).
DO $$
DECLARE
    is_multitenant bool = COALESCE(current_setting('storage.multitenant', true), 'false')::boolean;
    anon_role text = COALESCE(current_setting('storage.anon_role', true), 'anon');
    authenticated_role text = COALESCE(current_setting('storage.authenticated_role', true), 'authenticated');
    service_role text = COALESCE(current_setting('storage.service_role', true), 'service_role');
    super_user text = COALESCE(current_setting('storage.super_user', true), 'postgres');
    role_name text;
BEGIN
    IF is_multitenant THEN
        RETURN;
    END IF;

    CREATE TABLE IF NOT EXISTS storage.tus_locks (
        pk text COLLATE "C" NOT NULL,
        owner text NOT NULL,
        release_requested_at bigint,
        tenant text,
        ttl bigint NOT NULL,
        version text NOT NULL,
        PRIMARY KEY (pk)
    );

    -- Only the service reads and writes locks, as the owner of the table. No policy, so
    -- every other role is refused even where a default grant gave it the table.
    IF NOT (SELECT relrowsecurity FROM pg_catalog.pg_class
            WHERE oid = 'storage.tus_locks'::regclass) THEN
        ALTER TABLE storage.tus_locks ENABLE ROW LEVEL SECURITY;
    END IF;

    REVOKE ALL ON TABLE storage.tus_locks FROM PUBLIC;

    FOREACH role_name IN ARRAY ARRAY[anon_role, authenticated_role, service_role]
    LOOP
        IF role_name <> super_user
           AND EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = role_name) THEN
            EXECUTE format('REVOKE ALL ON TABLE storage.tus_locks FROM %I', role_name);
        END IF;
    END LOOP;
END;
$$;
