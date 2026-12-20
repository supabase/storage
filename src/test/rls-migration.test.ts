import { randomUUID } from 'node:crypto'
import { migrate, runMigrationsOnTenant } from '@internal/database/migrations'
import { Client, escapeIdentifier } from 'pg'
import { getConfig } from '../config'

// Multigres does not support creating a disposable database through the pooler.
describe.skipIf(getConfig().databaseEngine === 'multigres')('Storage RLS migration', () => {
  const name = `rls_upgrade_${randomUUID().replaceAll('-', '')}`
  const url = new URL(getConfig().databaseURL)
  url.pathname = `/${name}`
  const databaseUrl = url.toString()
  const admin = new Client({ connectionString: getConfig().databaseURL })
  let client: Client
  const repair = () => runMigrationsOnTenant({ databaseUrl, upToMigration: 'restore-storage-rls' })

  beforeAll(async () => {
    await admin.connect()
  })

  beforeEach(async () => {
    await admin.query(`CREATE DATABASE ${name}`)
    client = new Client({ connectionString: databaseUrl })
    await client.connect()
    await runMigrationsOnTenant({ databaseUrl, upToMigration: 'inline-path-helper-functions' })
  })

  afterEach(async () => {
    await client.end()
    await admin.query(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`)
  })

  afterAll(async () => {
    await admin.end()
  })

  it('restores RLS on managed tables and preserves an existing object policy', async () => {
    const tables = await client.query<{ tablename: string }>(
      "SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname = 'storage' AND rowsecurity"
    )
    for (const { tablename } of tables.rows) {
      await client.query(
        `ALTER TABLE storage.${escapeIdentifier(tablename)} DISABLE ROW LEVEL SECURITY`
      )
    }
    await client.query(`
      CREATE TABLE storage.custom_table (id integer);
      INSERT INTO storage.buckets (id, name) VALUES ('test', 'test');
      INSERT INTO storage.objects (bucket_id, name) VALUES ('test', 'visible'), ('test', 'hidden');
      CREATE POLICY read_visible ON storage.objects FOR SELECT USING (name = 'visible');
    `)

    await repair()

    const disabled = await client.query(
      "SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname = 'storage' AND NOT rowsecurity"
    )
    expect(disabled.rows).toEqual([{ tablename: 'custom_table' }])

    await client.query('BEGIN')
    try {
      await client.query("SELECT set_config('role', $1, true)", [getConfig().dbAuthenticatedRole])
      expect((await client.query('SELECT name FROM storage.objects')).rows).toEqual([
        { name: 'visible' },
      ])
      expect((await client.query('SELECT id FROM storage.buckets')).rows).toEqual([])
    } finally {
      await client.query('ROLLBACK')
    }
  })

  it.each([
    ['0', '250ms'],
    ['50ms', '50ms'],
    ['250ms', '250ms'],
    ['2s', '2s'],
  ])('with lock_timeout=%s each ALTER uses %s', async (timeout, expected) => {
    // Observe both ALTERs without relying on wall-clock timing.
    await client.query(`
      ALTER TABLE storage.buckets DISABLE ROW LEVEL SECURITY;
      ALTER TABLE storage.objects DISABLE ROW LEVEL SECURITY;
      CREATE TEMP TABLE alter_timeouts (timeout text);
      CREATE FUNCTION capture_lock_timeout() RETURNS event_trigger LANGUAGE plpgsql AS $$
      BEGIN
        INSERT INTO pg_temp.alter_timeouts VALUES (current_setting('lock_timeout'));
      END;
      $$;
      CREATE EVENT TRIGGER capture_timeout ON ddl_command_start WHEN TAG IN ('ALTER TABLE')
        EXECUTE FUNCTION capture_lock_timeout();
    `)
    await client.query("SELECT set_config('lock_timeout', $1, false)", [timeout])
    await migrate({
      client,
      migrationsDirectory: './migrations/tenant',
      migrationsTableSchema: 'storage',
      waitForLock: true,
      upToMigration: 'restore-storage-rls',
    })
    expect((await client.query('TABLE pg_temp.alter_timeouts')).rows).toEqual([
      { timeout: expected },
      { timeout: expected },
    ])
    expect((await client.query('SHOW lock_timeout')).rows[0].lock_timeout).toBe(timeout)
  })

  it('does not wait on readers when RLS is already enabled', async () => {
    await client.query('BEGIN')
    try {
      await client.query('LOCK TABLE storage.buckets, storage.objects IN ACCESS SHARE MODE')
      await repair()
    } finally {
      await client.query('ROLLBACK')
    }
  })

  it('keeps earlier repairs on timeout and skips them on retry', async () => {
    await client.query(`
      ALTER TABLE storage.buckets DISABLE ROW LEVEL SECURITY;
      ALTER TABLE storage.objects DISABLE ROW LEVEL SECURITY;
    `)
    const state = async () => {
      const { rows } = await client.query(`
        SELECT (SELECT max(id) FROM storage.migrations) AS migration,
               ARRAY(SELECT tablename::text FROM pg_catalog.pg_tables
                     WHERE schemaname = 'storage' AND NOT rowsecurity) AS disabled
      `)
      return rows[0]
    }

    await client.query('BEGIN')
    try {
      await client.query('SELECT 1 FROM storage.objects LIMIT 1')
      await expect(repair()).rejects.toThrow('lock timeout')
      expect(await state()).toEqual({ migration: 82, disabled: ['objects'] })
    } finally {
      await client.query('ROLLBACK')
    }

    await client.query('BEGIN')
    try {
      await client.query('SELECT 1 FROM storage.buckets LIMIT 1')
      await repair()
      expect(await state()).toEqual({ migration: 83, disabled: [] })
    } finally {
      await client.query('ROLLBACK')
    }
  })
})
