-- postgres-migrations disable-transaction
-- Earlier migrations enabled RLS on these tables. Only repair tables where
-- it was disabled, since even a redundant ALTER takes an ACCESS EXCLUSIVE lock.
DO $$
DECLARE
    table_name name;
BEGIN
    FOR table_name IN
        SELECT tablename
        FROM pg_catalog.pg_tables
        WHERE schemaname = 'storage'
          AND NOT rowsecurity
          AND tablename IN (
              'buckets',
              'objects',
              's3_multipart_uploads',
              's3_multipart_uploads_parts',
              'buckets_analytics',
              'iceberg_namespaces',
              'iceberg_tables',
              'buckets_vectors',
              'vector_indexes',
              'bucket_lifecycle_states',
              'lifecycle_abandoned_artifacts',
              'migrations'
          )
        ORDER BY tablename
    LOOP
        IF current_setting('lock_timeout') = '0' THEN
            SET LOCAL lock_timeout = '250ms';
        END IF;
        EXECUTE format('ALTER TABLE storage.%I ENABLE ROW LEVEL SECURITY', table_name);
        -- Release the lock before waiting on the next table. Retries skip committed repairs.
        COMMIT;
    END LOOP;
END;
$$;
