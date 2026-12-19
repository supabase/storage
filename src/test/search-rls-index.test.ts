import { runMigrationsOnTenant } from '@internal/database/migrations'
import { loadMigrationFiles } from 'postgres-migrations'
import { getConfig } from '../config'
import { useMockQueue } from './common'
import { useStorage, withDeleteEnabled } from './utils/storage'

const { databaseURL, tenantId } = getConfig()

describe('storage.search leakproof index under RLS', () => {
  useMockQueue()
  const tHelper = useStorage()

  const bucketId = tHelper.random.name('search-rls')
  const ownerId = '317eadce-631a-4429-a0bb-f19a7a517b4a'
  const sanitizedBucket = bucketId.replace(/[^a-zA-Z0-9_]/g, '_')
  const policyName = `rls_eval_counter_${sanitizedBucket}`
  const counterFn = `storage.rls_eval_counter_${sanitizedBucket}`

  beforeAll(async () => {
    const db = tHelper.database.connection
    await db.query(
      `INSERT INTO storage.buckets (id, name, public) VALUES ($1, $1, false) ON CONFLICT (id) DO NOTHING`,
      [bucketId]
    )

    await db.query(`
      CREATE OR REPLACE FUNCTION ${counterFn}(owner_col uuid, target uuid)
      RETURNS boolean
      LANGUAGE plpgsql
      STABLE
      AS $$
      BEGIN
        PERFORM set_config(
          'app.rls_eval_count',
          (COALESCE(NULLIF(current_setting('app.rls_eval_count', true), ''), '0')::int + 1)::text,
          true
        );
        RETURN owner_col = target;
      END;
      $$;
    `)

    await db.query(
      `INSERT INTO storage.objects (bucket_id, name, owner)
       SELECT $1, 'dir_' || lpad((i % 100)::text, 3, '0') || '/file_' || i || '.png', $2::uuid
       FROM generate_series(1, 2000) AS i`,
      [bucketId, ownerId]
    )

    await db.query(
      `INSERT INTO storage.objects (bucket_id, name, owner)
       VALUES ($1, 'Photos/Alpha.png', $2::uuid),
              ($1, 'photos/beta.png', $2::uuid)`,
      [bucketId, ownerId]
    )

    await db.query(`
      CREATE POLICY "${policyName}" ON storage.objects
      FOR SELECT TO authenticated
      USING (bucket_id = '${bucketId}' AND ${counterFn}(owner, '${ownerId}'::uuid));
    `)

    await db.query('ANALYZE storage.objects')
  })

  afterAll(async () => {
    const db = tHelper.database.connection
    await db.query(`DROP POLICY IF EXISTS "${policyName}" ON storage.objects`)
    await db.query(`DROP FUNCTION IF EXISTS ${counterFn}(uuid, uuid)`)
    await withDeleteEnabled(db, async (tx) => {
      await tx.query('DELETE FROM storage.objects WHERE bucket_id = $1', [bucketId])
      await tx.query('DELETE FROM storage.buckets WHERE id = $1', [bucketId])
    })
  })

  it('maintains name_lower via trigger on insert and rename update', async () => {
    const db = tHelper.database.connection
    const objectName = `MixedCase/${Date.now()}/Item.JPG`
    const renamedName = `RenamedCase/${Date.now()}/Item.JPG`

    const inserted = await db.query<{ name_lower: string }>(
      `INSERT INTO storage.objects (bucket_id, name, owner)
       VALUES ($1, $2, $3::uuid)
       RETURNING name_lower`,
      [bucketId, objectName, ownerId]
    )
    expect(inserted.rows[0].name_lower).toBe(objectName.toLowerCase())

    const updated = await db.query<{ name_lower: string }>(
      `UPDATE storage.objects
       SET name = $1
       WHERE bucket_id = $2 AND name = $3
       RETURNING name_lower`,
      [renamedName, bucketId, objectName]
    )
    expect(updated.rows[0].name_lower).toBe(renamedName.toLowerCase())

    await withDeleteEnabled(db, async (tx) => {
      await tx.query('DELETE FROM storage.objects WHERE bucket_id = $1 AND name = $2', [
        bucketId,
        renamedName,
      ])
    })
  })

  it('uses idx_objects_bucket_id_name_lower_col under RLS and avoids full bucket scan', async () => {
    const db = tHelper.database.connection
    const tnx = await db.beginTransaction()
    try {
      await tnx.query('SET LOCAL ROLE authenticated')
      await tnx.query(`SELECT set_config('app.rls_eval_count', '0', true)`)

      const searchResult = await tnx.query<{ name: string }>(
        `SELECT name FROM storage.search('PHOTOS/', $1, 10, 1, 0, '', 'name', 'asc')`,
        [bucketId]
      )
      expect(searchResult.rows.map((r) => r.name)).toEqual(['Alpha.png', 'beta.png'])

      const evalCountResult = await tnx.query<{ calls: number }>(
        `SELECT current_setting('app.rls_eval_count')::int AS calls`
      )
      expect(evalCountResult.rows[0].calls).toBeLessThan(20)

      const explainResult = await tnx.query<{ 'QUERY PLAN': unknown[] }>(
        `EXPLAIN (FORMAT JSON)
         SELECT o.name
         FROM storage.objects o
         WHERE o.bucket_id = '${bucketId}'
           AND o.name_lower COLLATE "C" >= 'photos/'
           AND o.name_lower COLLATE "C" < 'photos0'
           AND o.archived_at IS NULL
           AND NOT o.is_delete_marker
         ORDER BY o.name_lower COLLATE "C" ASC
         LIMIT 1`
      )
      const planText = JSON.stringify(explainResult.rows[0]['QUERY PLAN'])
      expect(planText).toContain('idx_objects_bucket_id_name_lower_col')
      expect(planText).not.toContain('Seq Scan')

      await tnx.commit()
    } catch (err) {
      await tnx.rollback()
      throw err
    }
  })

  it('backfills across multiple batches without overwriting updated_at', async () => {
    const db = tHelper.database.connection
    const migrations = await loadMigrationFiles('./migrations/tenant')
    const backfill = migrations.find((m) => m.name === 'backfill-objects-name-lower')
    expect(backfill).toBeDefined()

    const sentinelUpdatedAt = '2020-01-01T00:00:00.000Z'

    // Seed extra rows so the backfill exercises >6 batches (generic plan threshold)
    await db.query(
      `INSERT INTO storage.objects (bucket_id, name, owner, updated_at)
       SELECT $1, 'batch_fill/item_' || i || '.png', $2::uuid, $3::timestamptz
       FROM generate_series(1, 4500) AS i`,
      [bucketId, ownerId, sentinelUpdatedAt]
    )

    await db.query('ALTER TABLE storage.objects DISABLE TRIGGER set_objects_name_lower')
    await db.query('ALTER TABLE storage.objects DISABLE TRIGGER update_objects_updated_at')
    try {
      await db.query(
        `UPDATE storage.objects
         SET name_lower = NULL, updated_at = $2::timestamptz
         WHERE bucket_id = $1`,
        [bucketId, sentinelUpdatedAt]
      )
    } finally {
      await db.query('ALTER TABLE storage.objects ENABLE TRIGGER update_objects_updated_at')
      await db.query('ALTER TABLE storage.objects ENABLE TRIGGER set_objects_name_lower')
    }

    // Execute migration 0085 directly outside a transaction (uses DO ... COMMIT batching)
    await db.query(backfill!.contents)

    const mismatch = await db.query<{ cnt: number }>(
      `SELECT count(*)::int AS cnt
       FROM storage.objects
       WHERE bucket_id = $1
         AND (name_lower IS DISTINCT FROM lower(name) OR updated_at <> $2::timestamptz)`,
      [bucketId, sentinelUpdatedAt]
    )
    expect(mismatch.rows[0].cnt).toBe(0)

    // Normal runtime updates still bump updated_at when preserve_updated_at is unset
    const normalUpdate = await db.query<{ updated_at: Date }>(
      `UPDATE storage.objects
       SET name = 'Photos/Alpha-Renamed.png'
       WHERE bucket_id = $1 AND name = 'Photos/Alpha.png'
       RETURNING updated_at`,
      [bucketId]
    )
    expect(normalUpdate.rows[0].updated_at.getTime()).toBeGreaterThan(
      new Date(sentinelUpdatedAt).getTime()
    )

    await runMigrationsOnTenant({
      databaseUrl: databaseURL!,
      tenantId,
      waitForLock: true,
    })
  })
})
