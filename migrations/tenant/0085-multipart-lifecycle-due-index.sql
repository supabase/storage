-- postgres-migrations disable-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS s3_multipart_uploads_due_idx
ON storage.s3_multipart_uploads (
    bucket_id,
    created_at,
    id COLLATE "C"
);
