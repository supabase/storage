-- postgres-migrations disable-transaction
DO $$
DECLARE
    batch_size INTEGER := 10000;
    row_count INTEGER := 0;
    last_id UUID := NULL;
BEGIN
    LOOP
        WITH batch AS (
            SELECT id
            FROM storage.objects
            WHERE last_id IS NULL OR id > last_id
            ORDER BY id
            LIMIT batch_size
        ),
        tail AS (
            SELECT id FROM batch ORDER BY id DESC LIMIT 1
        ),
        updated AS (
            UPDATE storage.objects o
            SET name_lower = lower(o.name)
            FROM batch b
            WHERE o.id = b.id
              AND o.name_lower IS DISTINCT FROM lower(o.name)
        )
        SELECT (SELECT count(*) FROM batch), (SELECT id FROM tail)
        INTO row_count, last_id;

        COMMIT;

        EXIT WHEN row_count IS NULL OR row_count < batch_size;
        PERFORM pg_sleep(0.05);
    END LOOP;
END;
$$;
