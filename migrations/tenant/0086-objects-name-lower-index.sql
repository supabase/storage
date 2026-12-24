-- postgres-migrations disable-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_objects_bucket_id_name_lower_col
    ON storage.objects (bucket_id, name_lower COLLATE "C");
