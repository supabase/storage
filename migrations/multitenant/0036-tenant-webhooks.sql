ALTER TABLE public.tenants
ADD COLUMN IF NOT EXISTS webhook_url text,
ADD COLUMN IF NOT EXISTS webhook_secret text,
ADD COLUMN IF NOT EXISTS webhook_buckets text[],
ADD COLUMN IF NOT EXISTS webhook_prefixes text[],
ADD COLUMN IF NOT EXISTS webhook_events text[];
