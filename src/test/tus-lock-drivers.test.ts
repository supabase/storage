import { randomUUID } from 'node:crypto'
import { readFile } from 'node:fs/promises'
import { closeMultitenantPg } from '@internal/database'
import { runMultitenantMigrations } from '@internal/database/migrations'
import { PostgresSchemaManager, pgQueryable } from '@internal/metastore/adapters/postgres'
import { Pool } from 'pg'
import { getConfig, mergeConfig } from '../config'
import {
  createTusPostgresLocker,
  deleteExpiredTusLocks,
  TUS_LOCKS_POSTGRES_TABLE,
  tusLocksPostgresTarget,
} from '../http/routes/tus/lockers'
import {
  type MetastoreLock,
  type MetastoreLocker,
  tusLocksCollection,
} from '../storage/protocols/tus/metastore-locker'

/**
 * The Postgres side of `TUS_LOCK_TYPE=postgres-v2`: the table its migrations create in
 * each kind of deployment, and the locker the service builds on it.
 */
describe('TUS lock driver on Postgres', () => {
  const collection = tusLocksCollection(TUS_LOCKS_POSTGRES_TABLE)
  let tenantDb: Pool
  let multitenantDb: Pool
  let lockers: MetastoreLocker[] = []

  const uploadId = () => `tenant-a/bucket/object-${randomUUID()}.bin/${randomUUID()}`
  const lockRows = async (db: Pool, schema: string, key: string) => {
    const result = await db.query(`SELECT owner FROM "${schema}"."tus_locks" WHERE pk = $1`, [key])
    return result.rows
  }

  async function startLocker() {
    const locker = await createTusPostgresLocker()
    lockers.push(locker)
    return locker
  }

  beforeAll(async () => {
    const { databaseURL, multitenantDatabaseUrl } = getConfig()
    tenantDb = new Pool({ connectionString: databaseURL, max: 2 })
    multitenantDb = new Pool({ connectionString: multitenantDatabaseUrl, max: 2 })
    await runMultitenantMigrations()
  })

  afterEach(async () => {
    await Promise.all(lockers.map((locker) => locker.close()))
    lockers = []
  })

  afterAll(async () => {
    await Promise.all([tenantDb.end(), multitenantDb.end(), closeMultitenantPg()])
  })

  describe('lock table', () => {
    it('is what the lock collection expects in a single-tenant database', async () => {
      const schema = new PostgresSchemaManager(pgQueryable(tenantDb), 'storage')

      expect(await schema.verify([collection])).toEqual([])
    })

    it('is what the lock collection expects in the multitenant database', async () => {
      const schema = new PostgresSchemaManager(pgQueryable(multitenantDb), 'public')

      expect(await schema.verify([collection])).toEqual([])
    })

    it('is closed to the API roles in a single-tenant database', async () => {
      const { dbAnonRole, dbAuthenticatedRole, dbServiceRole, dbSuperUser } = getConfig()
      const apiRoles = [dbAnonRole, dbAuthenticatedRole, dbServiceRole].filter(
        (role) => role !== dbSuperUser
      )

      const table = await tenantDb.query(
        `SELECT relrowsecurity FROM pg_catalog.pg_class WHERE oid = 'storage.tus_locks'::regclass`
      )
      expect(table.rows).toEqual([{ relrowsecurity: true }])

      const policies = await tenantDb.query(
        `SELECT 1 FROM pg_catalog.pg_policies WHERE schemaname = 'storage' AND tablename = 'tus_locks'`
      )
      expect(policies.rows).toEqual([])

      const granted = await tenantDb.query(
        `SELECT rolname FROM pg_catalog.pg_roles
         WHERE rolname = ANY($1)
           AND has_table_privilege(rolname, 'storage.tus_locks', 'SELECT, INSERT, UPDATE, DELETE')`,
        [apiRoles]
      )
      expect(granted.rows).toEqual([])
    })

    it('is left out of a tenant database by the tenant migration, which can be replayed', async () => {
      const migration = await readFile('./migrations/tenant/0084-tus-locks.sql', 'utf8')
      const exists = async () => {
        const result = await client.query(`SELECT to_regclass('storage.tus_locks') AS found`)
        return result.rows[0].found !== null
      }

      // In a transaction that is rolled back: the table of the other tests stays as it is.
      const client = await tenantDb.connect()
      try {
        await client.query('BEGIN')
        await client.query('DROP TABLE storage.tus_locks')

        await client.query(`SELECT set_config('storage.multitenant', 'true', true)`)
        await client.query(migration)
        expect(await exists()).toBe(false)

        await client.query(`SELECT set_config('storage.multitenant', 'false', true)`)
        await client.query(migration)
        await client.query(migration)
        expect(await exists()).toBe(true)
      } finally {
        await client.query('ROLLBACK')
        client.release()
      }
    })
  })

  describe('where the table is looked for', () => {
    it('is the storage schema of the one database, through its pooler when there is one', () => {
      mergeConfig({
        isMultitenant: false,
        databaseURL: 'postgresql://direct/postgres',
        databasePoolURL: 'postgresql://pooler/postgres',
      })
      expect(tusLocksPostgresTarget()).toEqual({
        connectionString: 'postgresql://pooler/postgres',
        schema: 'storage',
      })

      mergeConfig({ databasePoolURL: '' })
      expect(tusLocksPostgresTarget()).toEqual({
        connectionString: 'postgresql://direct/postgres',
        schema: 'storage',
      })
    })

    it('is the public schema of the multitenant database, through its pooler when there is one', () => {
      mergeConfig({
        isMultitenant: true,
        multitenantDatabaseUrl: 'postgresql://direct/multitenant',
        multitenantDatabasePoolUrl: 'postgresql://pooler/multitenant',
      })
      expect(tusLocksPostgresTarget()).toEqual({
        connectionString: 'postgresql://pooler/multitenant',
        schema: 'public',
      })

      mergeConfig({ multitenantDatabasePoolUrl: undefined })
      expect(tusLocksPostgresTarget()).toEqual({
        connectionString: 'postgresql://direct/multitenant',
        schema: 'public',
      })
    })

    it('is refused when the deployment has no such database', () => {
      mergeConfig({
        isMultitenant: true,
        multitenantDatabaseUrl: undefined,
        multitenantDatabasePoolUrl: undefined,
      })

      expect(() => tusLocksPostgresTarget()).toThrow(/needs the database/)
    })
  })

  describe.each([
    { mode: 'single-tenant', isMultitenant: false, schema: 'storage', db: () => tenantDb },
    { mode: 'multitenant', isMultitenant: true, schema: 'public', db: () => multitenantDb },
  ])('locker of a $mode deployment', ({ isMultitenant, schema, db }) => {
    beforeEach(() => {
      mergeConfig({ isMultitenant })
    })

    it('keeps the lock of an upload in the lock table until it is released', async () => {
      const locker = await startLocker()
      const lock = locker.newLock(uploadId()) as MetastoreLock

      await lock.lock(new AbortController().signal, () => {})
      expect(await lockRows(db(), schema, lock.key)).toEqual([{ owner: lock.owner }])

      await lock.unlock()
      expect(await lockRows(db(), schema, lock.key)).toEqual([])
    })

    it('excludes a second instance for as long as the first one holds the lock', async () => {
      const [first, second] = [await startLocker(), await startLocker()]
      const id = uploadId()
      const held = first.newLock(id) as MetastoreLock
      const waiting = second.newLock(id) as MetastoreLock
      const asked = Promise.withResolvers<void>()

      await held.lock(new AbortController().signal, () => asked.resolve())
      const acquired = waiting.lock(new AbortController().signal, () => {})

      // The holder is asked to finish, and the waiting request gets the lock once it has.
      await asked.promise
      expect(await lockRows(db(), schema, held.key)).toEqual([{ owner: held.owner }])
      await held.unlock()
      await acquired
      expect(await lockRows(db(), schema, held.key)).toEqual([{ owner: waiting.owner }])

      await waiting.unlock()
    })

    it('removes the records past their ttl and leaves the others', async () => {
      const now = Math.floor(Date.now() / 1000)
      const expired = `expired-${randomUUID()}`
      const live = `live-${randomUUID()}`
      await db().query(
        `INSERT INTO "${schema}"."tus_locks" (pk, owner, ttl, version)
         VALUES ($1, 'gone', $2, 'v'), ($3, 'here', $4, 'v')`,
        [expired, now - 5, live, now + 3600]
      )

      try {
        expect(await deleteExpiredTusLocks(pgQueryable(db()), schema)).toBeGreaterThanOrEqual(1)
        expect(await lockRows(db(), schema, expired)).toEqual([])
        expect(await lockRows(db(), schema, live)).toEqual([{ owner: 'here' }])
      } finally {
        await db().query(`DELETE FROM "${schema}"."tus_locks" WHERE pk = ANY($1)`, [
          [expired, live],
        ])
      }
    })
  })

  it('does not start where the lock table is missing', async () => {
    // The tenant database has no lock table in its public schema.
    mergeConfig({
      isMultitenant: true,
      multitenantDatabaseUrl: getConfig().databaseURL,
      multitenantDatabasePoolUrl: undefined,
    })

    await expect(createTusPostgresLocker()).rejects.toThrow(/tus_locks: table does not exist/)
  })
})
