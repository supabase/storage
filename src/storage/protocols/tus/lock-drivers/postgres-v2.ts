import { createLruCache } from '@internal/cache'
import { getPostgresConnection, getServiceKeyUser } from '@internal/database'
import { type Collection, createMetastore, defineCollections } from '@internal/metastore'
import { type PgQueryable, postgres } from '@internal/metastore/adapters/postgres'
import { logger, logSchema } from '@internal/monitoring'
import { getConfig } from '../../../../config'
import {
  METASTORE_LOCKER_DEFAULTS,
  MetastoreLocker,
  type TusLocksCollection,
  tusLocksCollection,
} from '../metastore-locker'
import { configuredLockTimings, MetastoreLockDriver } from './metastore'

/** The lock table, created by `migrations/tenant` in every tenant database. */
export const TUS_LOCKS_SCHEMA = 'storage'
export const TUS_LOCKS_TABLE = 'tus_locks'

/** The same collection definition serves every tenant database. */
const COLLECTIONS = defineCollections({ tusLocks: tusLocksCollection(TUS_LOCKS_TABLE) })

/** How often an instance removes a tenant's expired lock records while it keeps uploading. */
const EXPIRED_LOCKS_SWEEP_MS = 10 * 60 * 1000

/**
 * For how many tenants an instance keeps the lock table ready. One that was dropped is
 * built again on the tenant's next upload; a lock held meanwhile keeps its own.
 */
const TENANTS_KEPT = 2000

export interface PostgresV2LockDriverOptions {
  /** Gives the database of a tenant. Default: the tenant's connection pool. */
  databaseOf?: (tenantId: string) => PgQueryable
}

/**
 * `postgres-v2`: a row of `storage.tus_locks` in the database of the upload's tenant
 * (`MetastoreLocker`), next to the objects it protects.
 *
 * A single-tenant deployment checks the table at startup and does not start when it is not
 * as the locker expects. A multitenant deployment has a database per tenant and checks
 * none: a tenant whose migrations have not run yet has no table, and its uploads are
 * refused (503) until they have.
 */
export class PostgresV2LockDriver extends MetastoreLockDriver {
  private constructor(
    locker: MetastoreLocker,
    private readonly tables: TenantLockTables
  ) {
    super(locker)
  }

  static async start(options: PostgresV2LockDriverOptions = {}): Promise<PostgresV2LockDriver> {
    const { isMultitenant, tenantId } = getConfig()
    const tables = new TenantLockTables(
      options.databaseOf ?? tenantPool,
      isMultitenant ? 'off' : 'fail'
    )

    if (!isMultitenant) {
      await tables.verify(tenantId)
    }

    const locker = new MetastoreLocker({
      locks: ({ tenantId }) => {
        if (!tenantId) {
          throw new Error('A TUS lock on Postgres needs the tenant of its request')
        }
        return tables.locksOf(tenantId)
      },
      ...configuredLockTimings(),
    })
    return new PostgresV2LockDriver(locker, tables)
  }

  /**
   * Removes the lock records of a tenant that are past the `ttl` their holder last wrote,
   * by the clock of the database, and returns how many. A live holder moves its `ttl` on
   * long before it is reached, and one whose record is removed all the same finds out on
   * its next tick and aborts its request.
   */
  removeExpiredLocks(tenantId: string): Promise<number> {
    return this.tables.removeExpired(tenantId)
  }
}

/** The lock table of one tenant: its database, and the lock collection on it. */
interface TenantLockTable {
  db: PgQueryable
  locks: Collection<TusLocksCollection>
  verify(): Promise<void>
  /** When this instance next removes the tenant's expired lock records. */
  sweepDueAt: number
}

/**
 * The lock tables of the tenants seen last. Nothing is opened per tenant but a small
 * object: the statements run on the pool the tenant's requests use.
 */
class TenantLockTables {
  private readonly tables = createLruCache<string, TenantLockTable>({ max: TENANTS_KEPT })

  constructor(
    private readonly databaseOf: (tenantId: string) => PgQueryable,
    private readonly verifyLevel: 'off' | 'fail'
  ) {}

  /** The lock collection of a tenant. Also removes its expired records when that is due. */
  locksOf(tenantId: string): Collection<TusLocksCollection> {
    const table = this.tableOf(tenantId)
    this.sweepWhenDue(tenantId, table)
    return table.locks
  }

  /** Fails when the tenant's table is not what the lock collection expects. */
  verify(tenantId: string): Promise<void> {
    return this.tableOf(tenantId).verify()
  }

  async removeExpired(tenantId: string): Promise<number> {
    const result = await this.tableOf(tenantId).db.query(
      {
        text: `DELETE FROM "${TUS_LOCKS_SCHEMA}"."${TUS_LOCKS_TABLE}" WHERE ttl <= floor(extract(epoch FROM now()))::bigint`,
      },
      { signal: AbortSignal.timeout(METASTORE_LOCKER_DEFAULTS.callTimeoutMs) }
    )
    return result.rowCount ?? 0
  }

  private tableOf(tenantId: string): TenantLockTable {
    let table = this.tables.get(tenantId)
    if (!table) {
      const db = this.databaseOf(tenantId)
      const metastore = createMetastore({
        adapter: postgres({ db, schema: TUS_LOCKS_SCHEMA }),
        collections: COLLECTIONS,
        schema: { verify: this.verifyLevel },
      })
      table = {
        db,
        locks: metastore.collection('tusLocks'),
        verify: () => metastore.start(),
        sweepDueAt: 0,
      }
      this.tables.set(tenantId, table)
    }
    return table
  }

  /**
   * Postgres does not expire rows, and the record of a holder that died stays until another
   * request asks for the same upload. So an instance removes a tenant's expired records on
   * the tenant's first upload here, then every few minutes while its uploads keep coming.
   * Nothing waits for the removal.
   */
  private sweepWhenDue(tenantId: string, table: TenantLockTable): void {
    const now = Date.now()
    if (now < table.sweepDueAt) {
      return
    }
    // Instances started together do not all sweep at the same moment.
    table.sweepDueAt = now + EXPIRED_LOCKS_SWEEP_MS * (0.75 + Math.random() * 0.5)

    this.removeExpired(tenantId).catch((error) => {
      logSchema.warning(logger, '[TUS] Failed to remove expired lock records', {
        type: 'tus',
        tenantId,
        error,
      })
    })
  }
}

/**
 * The database of one tenant, as the Postgres adapter takes it. Every statement borrows a
 * connection from the pool the tenant's requests use and gives it back when the statement
 * ends, so a lock keeps no connection while its request runs. The pool goes through the
 * tenant's pooler where it has one, which works in any pooling mode: every lock call is a
 * single statement.
 */
function tenantPool(tenantId: string): PgQueryable {
  return {
    query: async (statement, options) => {
      const superUser = await getServiceKeyUser(tenantId)
      const connection = await getPostgresConnection({
        tenantId,
        user: superUser,
        superUser,
        // Not a request of the tenant's own: there is no forwarded host to check.
        host: '',
        disableHostCheck: true,
      })
      try {
        return await connection.query(statement, options)
      } finally {
        connection.dispose()
      }
    },
  }
}
