-- Add durable outbox for backend multipart upload aborts and activate
-- lifecycle scheduling for unversioned buckets with enabled multipart rules.

CREATE TABLE IF NOT EXISTS storage.lifecycle_abandoned_multipart_uploads (
    upload_id text PRIMARY KEY,
    bucket_id text NOT NULL,
    key text COLLATE "C" NOT NULL,
    version text NOT NULL,
    attempted_at timestamptz NOT NULL DEFAULT now()
);

DO $$
BEGIN
    IF NOT (SELECT relrowsecurity FROM pg_catalog.pg_class
            WHERE oid = 'storage.lifecycle_abandoned_multipart_uploads'::regclass) THEN
        ALTER TABLE storage.lifecycle_abandoned_multipart_uploads ENABLE ROW LEVEL SECURITY;
    END IF;
    IF to_regclass('storage.lifecycle_abandoned_multipart_uploads_attempted_at_idx') IS NULL THEN
        CREATE INDEX IF NOT EXISTS lifecycle_abandoned_multipart_uploads_attempted_at_idx
          ON storage.lifecycle_abandoned_multipart_uploads (attempted_at);
    END IF;
END;
$$;

DO $$
DECLARE
    anon_role text = COALESCE(NULLIF(current_setting('storage.anon_role', true), ''), 'anon');
    authenticated_role text = COALESCE(NULLIF(current_setting('storage.authenticated_role', true), ''), 'authenticated');
    service_role text = COALESCE(NULLIF(current_setting('storage.service_role', true), ''), 'service_role');
    super_user text = COALESCE(NULLIF(current_setting('storage.super_user', true), ''), 'postgres');
    postgres_oid oid;
    role_name text;
BEGIN
    REVOKE ALL ON TABLE storage.lifecycle_abandoned_multipart_uploads FROM PUBLIC;

    FOREACH role_name IN ARRAY ARRAY[anon_role, authenticated_role]
    LOOP
        IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = role_name) THEN
            EXECUTE format('REVOKE ALL ON TABLE storage.lifecycle_abandoned_multipart_uploads FROM %I', role_name);
        END IF;
    END LOOP;

    FOREACH role_name IN ARRAY ARRAY[super_user, service_role]
    LOOP
        IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = role_name) THEN
            EXECUTE format('GRANT ALL ON TABLE storage.lifecycle_abandoned_multipart_uploads TO %I', role_name);
        END IF;
    END LOOP;

    -- Retain read access for dumps without granting extra write privileges unless
    -- postgres is a configured role or owns the table.
    SELECT oid INTO postgres_oid FROM pg_catalog.pg_roles WHERE rolname = 'postgres';
    IF postgres_oid IS NOT NULL
       AND 'postgres' NOT IN (super_user, service_role)
       AND (SELECT relowner FROM pg_catalog.pg_class
            WHERE oid = 'storage.lifecycle_abandoned_multipart_uploads'::regclass) <> postgres_oid THEN
        REVOKE ALL ON TABLE storage.lifecycle_abandoned_multipart_uploads FROM postgres;
        GRANT SELECT ON TABLE storage.lifecycle_abandoned_multipart_uploads TO postgres;
    END IF;
END;
$$;

-- Policy changes reset pending work but an in-flight batch must finish
-- recovery before its state can be cleared.
-- Enabled multipart rules also activate unversioned buckets.
CREATE OR REPLACE FUNCTION storage.reconcile_lifecycle_state(target_bucket_id text, policy_changed boolean)
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog
AS $$
DECLARE
    bucket storage.buckets%ROWTYPE;
    active boolean;
    idle boolean;
    state_generation uuid;
BEGIN
    SELECT * INTO bucket FROM storage.buckets WHERE id = target_bucket_id FOR NO KEY UPDATE;
    IF NOT FOUND THEN
        RETURN;
    END IF;

    SELECT continuation IS NULL OR (
               continuation @> '{"continuationVersion": 1}'
               AND continuation #> '{batch,inFlight}' IS NULL
           ), generation
    INTO idle, state_generation
    FROM storage.bucket_lifecycle_states
    WHERE bucket_id = target_bucket_id
    FOR UPDATE;

    IF bucket.lifecycle_configuration IS NULL THEN
        DELETE FROM storage.bucket_lifecycle_states
        WHERE bucket_id = target_bucket_id
          AND idle IS TRUE;

        UPDATE storage.bucket_lifecycle_states
        SET next_run_at = clock_timestamp(), updated_at = clock_timestamp()
        WHERE bucket_id = target_bucket_id
          AND idle IS NOT TRUE;
        RETURN;
    END IF;

    active := CASE WHEN bucket.versioning_status = 'DISABLED'
        THEN bucket.lifecycle_configuration @>
            '{"rules":[{"status":"Enabled","abortIncompleteMultipartUpload":{}}]}'::jsonb
        ELSE bucket.lifecycle_configuration @> '{"rules":[{"status":"Enabled"}]}'::jsonb
    END;

    -- The state row records the generation it was reconciled with so callers need not detect
    -- policy changes. Rows without a recorded generation keep their work.
    policy_changed := policy_changed OR (
        state_generation IS NOT NULL AND state_generation <> bucket.lifecycle_configuration_generation
    );

    INSERT INTO storage.bucket_lifecycle_states AS state (bucket_id, generation, next_run_at)
    VALUES (bucket.id, bucket.lifecycle_configuration_generation, CASE WHEN active THEN clock_timestamp() END)
    ON CONFLICT (bucket_id) DO UPDATE
    SET next_run_at = CASE
            WHEN policy_changed THEN
                CASE WHEN active OR idle IS NOT TRUE THEN clock_timestamp() END
            ELSE EXCLUDED.next_run_at
        END,
        generation = EXCLUDED.generation,
        claim_id = CASE WHEN policy_changed AND idle IS TRUE
                        THEN NULL ELSE state.claim_id END,
        claim_until = CASE WHEN policy_changed AND idle IS TRUE
                           THEN NULL ELSE state.claim_until END,
        continuation = CASE WHEN policy_changed AND idle IS TRUE
                            THEN NULL ELSE state.continuation END,
        failure_count = CASE WHEN policy_changed AND idle IS TRUE
                             THEN 0 ELSE state.failure_count END,
        last_error = CASE WHEN policy_changed AND idle IS TRUE
                          THEN NULL ELSE state.last_error END,
        updated_at = clock_timestamp()
    WHERE policy_changed OR (state.next_run_at IS NULL AND EXCLUDED.next_run_at IS NOT NULL);
END;
$$;
