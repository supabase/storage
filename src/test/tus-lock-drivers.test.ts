import { randomUUID } from 'node:crypto'
import { readFile } from 'node:fs/promises'
import { setTimeout as sleep } from 'node:timers/promises'
import { PgTenantConnection } from '@internal/database'
import { PostgresSchemaManager, pgQueryable } from '@internal/metastore/adapters/postgres'
import { Pool } from 'pg'
import { getConfig, mergeConfig } from '../config'
import {
  createTusPostgresLocker,
  deleteExpiredTusLocks,
  TUS_LOCKS_POSTGRES_TABLE,
  type TusPostgresLockerOptions,
} from '../http/routes/tus/lockers'
import {
  type MetastoreLock,
  type MetastoreLocker,
  tusLocksCollection,
} from '../storage/protocols/tus/metastore-locker'

const TENANT_MIGRATION = './migrations/tenant/0084-tus-locks.sql'

/**
 * The Postgres side of `TUS_LOCK_TYPE=postgres-v2`: the table the tenant migrations create
 * in every tenant database, and the locker the service builds on the tenant pools.
 */
describe('TUS lock driver on Postgres', () => {
  const collection = tusLocksCollection(TUS_LOCKS_POSTGRES_TABLE)
  /** The tenant database of the tests, which the tenant migrations ran on. */
  let tenantDb: Pool
  /** A database the tenant migrations never ran on: it has no `storage.tus_locks`. */
  let unmigratedDb: Pool
  let lockers: MetastoreLocker[] = []

  const uploadId = (tenantId: string) =>
    `${tenantId}/bucket/object-${randomUUID()}.bin/${randomUUID()}`
  const lockRows = async (key: string, db: Pool = tenantDb) => {
    const result = await db.query(`SELECT owner FROM storage.tus_locks WHERE pk = $1`, [key])
    return result.rows
  }

  async function startLocker(options?: TusPostgresLockerOptions) {
    const locker = await createTusPostgresLocker(options)
    lockers.push(locker)
    return locker
  }

  /** The lock of a new upload of `tenantId`, as one of its requests asks for it. */
  function lockOf(locker: MetastoreLocker, tenantId: string, id = uploadId(tenantId)) {
    return locker.forRequest({ tenantId }).newLock(id) as MetastoreLock
  }

  const acquire = (lock: MetastoreLock, cancelReq = () => {}) =>
    lock.lock(new AbortController().signal, cancelReq)

  beforeAll(() => {
    tenantDb = new Pool({ connectionString: getConfig().databaseURL, max: 2 })
    unmigratedDb = new Pool({ connectionString: getConfig().multitenantDatabaseUrl, max: 2 })
  })

  afterEach(async () => {
    await Promise.all(lockers.map((locker) => locker.close()))
    lockers = []
  })

  afterAll(async () => {
    await Promise.all([tenantDb.end(), unmigratedDb.end()])
    // The tenant pools that the lockers of this file ran on.
    await PgTenantConnection.stop()
  })

  describe('lock table', () => {
    it('is what the lock collection expects in a migrated tenant database', async () => {
      const schema = new PostgresSchemaManager(pgQueryable(tenantDb), 'storage')

      expect(await schema.verify([collection])).toEqual([])
    })

    it('is closed to the API roles', async () => {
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

    it.each(['false', 'true'])(
      'is created by the tenant migration with storage.multitenant=%s, which can be replayed',
      async (multitenant) => {
        const migration = await readFile(TENANT_MIGRATION, 'utf8')

        // In a transaction that is rolled back: the table of the other tests stays as it is.
        const client = await tenantDb.connect()
        try {
          await client.query('BEGIN')
          await client.query('DROP TABLE storage.tus_locks')
          await client.query(`SELECT set_config('storage.multitenant', $1, true)`, [multitenant])

          await client.query(migration)
          await client.query(migration)

          const table = await client.query(`SELECT to_regclass('storage.tus_locks') AS found`)
          expect(table.rows[0].found).not.toBeNull()
        } finally {
          await client.query('ROLLBACK')
          client.release()
        }
      }
    )
  })

  // The locker as the service builds it: its statements run on the tenant pool.
  describe('locker of a single-tenant deployment', () => {
    const { tenantId } = getConfig()

    beforeEach(() => {
      mergeConfig({ isMultitenant: false })
    })

    it('keeps the lock of an upload in the lock table until it is released', async () => {
      const lock = lockOf(await startLocker(), tenantId)

      await acquire(lock)
      expect(await lockRows(lock.key)).toEqual([{ owner: lock.owner }])

      await lock.unlock()
      expect(await lockRows(lock.key)).toEqual([])
    })

    it('excludes a second instance for as long as the first one holds the lock', async () => {
      const [first, second] = [await startLocker(), await startLocker()]
      const id = uploadId(tenantId)
      const held = lockOf(first, tenantId, id)
      const waiting = lockOf(second, tenantId, id)
      const asked = Promise.withResolvers<void>()

      await acquire(held, () => asked.resolve())
      const acquired = acquire(waiting)

      // The holder is asked to finish, and the waiting request gets the lock once it has.
      await asked.promise
      expect(await lockRows(held.key)).toEqual([{ owner: held.owner }])
      await held.unlock()
      await acquired
      expect(await lockRows(held.key)).toEqual([{ owner: waiting.owner }])

      await waiting.unlock()
    })

    it('removes the expired records of a tenant when one of its uploads first asks for a lock', async () => {
      const now = Math.floor(Date.now() / 1000)
      const expired = `expired-${randomUUID()}`
      const live = `live-${randomUUID()}`
      await tenantDb.query(
        `INSERT INTO storage.tus_locks (pk, owner, ttl, version)
         VALUES ($1, 'gone', $2, 'v'), ($3, 'here', $4, 'v')`,
        [expired, now - 5, live, now + 3600]
      )

      try {
        const lock = lockOf(await startLocker(), tenantId)
        await acquire(lock)

        // Nothing waits for the removal: it lands shortly after the lock was asked for.
        for (let i = 0; i < 50 && (await lockRows(expired)).length > 0; i++) {
          await sleep(20)
        }
        expect(await lockRows(expired)).toEqual([])
        expect(await lockRows(live)).toEqual([{ owner: 'here' }])
        expect(await lockRows(lock.key)).toEqual([{ owner: lock.owner }])

        await lock.unlock()
      } finally {
        await tenantDb.query(`DELETE FROM storage.tus_locks WHERE pk = ANY($1)`, [[expired, live]])
      }
    })

    it('removes the records past their ttl and leaves the others', async () => {
      const now = Math.floor(Date.now() / 1000)
      const expired = `expired-${randomUUID()}`
      const live = `live-${randomUUID()}`
      await tenantDb.query(
        `INSERT INTO storage.tus_locks (pk, owner, ttl, version)
         VALUES ($1, 'gone', $2, 'v'), ($3, 'here', $4, 'v')`,
        [expired, now - 5, live, now + 3600]
      )

      try {
        expect(await deleteExpiredTusLocks(pgQueryable(tenantDb))).toBeGreaterThanOrEqual(1)
        expect(await lockRows(expired)).toEqual([])
        expect(await lockRows(live)).toEqual([{ owner: 'here' }])
      } finally {
        await tenantDb.query(`DELETE FROM storage.tus_locks WHERE pk = ANY($1)`, [[expired, live]])
      }
    })

    it('does not start where the lock table is missing', async () => {
      await expect(
        createTusPostgresLocker({ databaseOf: () => pgQueryable(unmigratedDb) })
      ).rejects.toThrow(/tus_locks: table does not exist/)
    })
  })

  // Two tenants, each with a database of its own. The databases are handed to the locker
  // here: which pool a tenant has is the business of the tenant wiring, not of the locker.
  describe('locker of a multitenant deployment', () => {
    beforeEach(() => {
      mergeConfig({ isMultitenant: true })
    })

    it('keeps the lock of each tenant in the database of that tenant', async () => {
      // A second tenant database, on another server: the lock table as the migration makes it.
      const otherDb = unmigratedDb
      await otherDb.query('CREATE SCHEMA storage')
      try {
        await otherDb.query(await readFile(TENANT_MIGRATION, 'utf8'))
        const locker = await startLocker({
          databaseOf: (tenantId) => pgQueryable(tenantId === 'tenant-a' ? tenantDb : otherDb),
        })
        const first = lockOf(locker, 'tenant-a')
        const second = lockOf(locker, 'tenant-b')

        await Promise.all([acquire(first), acquire(second)])
        expect(await lockRows(first.key, tenantDb)).toEqual([{ owner: first.owner }])
        expect(await lockRows(first.key, otherDb)).toEqual([])
        expect(await lockRows(second.key, otherDb)).toEqual([{ owner: second.owner }])
        expect(await lockRows(second.key, tenantDb)).toEqual([])

        // Each release goes to the database its lock was taken in.
        await Promise.all([first.unlock(), second.unlock()])
        expect(await lockRows(first.key, tenantDb)).toEqual([])
        expect(await lockRows(second.key, otherDb)).toEqual([])
      } finally {
        await otherDb.query('DROP SCHEMA storage CASCADE')
      }
    })

    it('starts without looking at a tenant database, and refuses the lock of a tenant that has no lock table yet', async () => {
      const databaseOf = vi.fn(() => pgQueryable(unmigratedDb))

      const locker = await startLocker({ databaseOf })
      expect(databaseOf).not.toHaveBeenCalled()

      await expect(acquire(lockOf(locker, 'tenant-a'))).rejects.toMatchObject({
        code: 'LockTimeout',
      })
      expect(databaseOf).toHaveBeenCalledWith('tenant-a')
    })

    it('refuses a lock that names no tenant', async () => {
      const locker = await startLocker({ databaseOf: () => pgQueryable(tenantDb) })

      expect(() => locker.newLock(uploadId('tenant-a'))).toThrow(/needs the tenant/)
    })
  })
})
