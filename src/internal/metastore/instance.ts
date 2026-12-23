import { createLruCache } from '@internal/cache'
import { getPostgresConnection, getServiceKeyUser } from '@internal/database'
import { logger, logSchema } from '@internal/monitoring'
import { getConfig } from '../../config'
import { createDynamoClient, dynamodb } from './adapters/dynamodb'
import { type PgQueryable, postgres } from './adapters/postgres'
import { createMetastore, defineCollections, type Metastore } from './client'
import {
  DEFAULT_TUS_LOCKS_TABLE,
  TENANT_METASTORE_SCHEMA,
  TENANT_TUS_LOCKS_TABLE,
  type TusLocksCollection,
  tusLocksCollection,
} from './collections'

/**
 * The metastores of this process. Each is made once and shared by whatever keeps rows in
 * it, and `closeMetastores` closes them at shutdown.
 *
 * There are two kinds, because the two backends are different places. DynamoDB is one
 * store for the whole service. Postgres is the database of a tenant, so there is a
 * metastore per tenant database, each on the pool that the tenant's requests use.
 */

/** The collections the service keeps in a metastore, the same on either backend. */
export type ServiceMetastore = Metastore<{ tusLocks: TusLocksCollection }>

/** Schema changes of the DynamoDB tables, one JSON file each. */
const DYNAMO_MIGRATIONS_DIRECTORY = './migrations/metastore'

const TENANT_COLLECTIONS = defineCollections({
  tusLocks: tusLocksCollection(TENANT_TUS_LOCKS_TABLE),
})

/**
 * For how many tenants a process keeps a metastore ready. One that was dropped is made
 * again on the tenant's next call; whoever still holds a collection of it keeps using it.
 */
const TENANTS_KEPT = 2000

let dynamo: Promise<ServiceMetastore> | undefined

/**
 * The metastore on DynamoDB. The first call makes and starts it; a start that failed is
 * tried again by the next call.
 *
 * With `TUS_LOCK_DYNAMODB_CREATE_TABLE` (local and self-hosted) the migration files are
 * applied at start and the tables must then match their collections. Without it the tables
 * belong to infrastructure code: this process only compares them with the collections and
 * logs what differs.
 */
export function getDynamoMetastore(): Promise<ServiceMetastore> {
  dynamo ??= startDynamoMetastore().catch((e) => {
    dynamo = undefined
    throw e
  })
  return dynamo
}

async function startDynamoMetastore(): Promise<ServiceMetastore> {
  const {
    tusLockDynamoTable: locksTable,
    tusLockDynamoRegion,
    tusLockDynamoEndpoint,
    tusLockDynamoAccessKeyId,
    tusLockDynamoSecretAccessKey,
    tusLockDynamoCreateTable,
    tusLockDynamoVerify,
  } = getConfig()

  const metastore = createMetastore({
    adapter: dynamodb({
      client: createDynamoClient({
        region: tusLockDynamoRegion,
        endpoint: tusLockDynamoEndpoint,
        credentials:
          tusLockDynamoAccessKeyId && tusLockDynamoSecretAccessKey
            ? {
                accessKeyId: tusLockDynamoAccessKeyId,
                secretAccessKey: tusLockDynamoSecretAccessKey,
              }
            : undefined,
      }),
      migrations: {
        directory: DYNAMO_MIGRATIONS_DIRECTORY,
        // The files name the default table. A deployment that renames it keeps its own
        // record of what was applied, so two of them can share one account and region.
        tables: { [DEFAULT_TUS_LOCKS_TABLE]: locksTable },
        migrationsTable: `${locksTable}-migrations`,
      },
      // `ttl` is a plain column of the lock collection, so the startup check is told here
      // that DynamoDB must delete rows on it.
      expiryAttributes: { [locksTable]: 'ttl' },
    }),
    collections: defineCollections({ tusLocks: tusLocksCollection(locksTable) }),
    schema: { migrate: tusLockDynamoCreateTable, verify: tusLockDynamoVerify },
    onDrift: (drift) => {
      logSchema.warning(logger, '[Metastore] A DynamoDB table is not as its collection expects', {
        type: 'metastore',
        metadata: JSON.stringify(drift),
      })
    },
    onVerifyError: (error) => {
      logSchema.warning(logger, '[Metastore] Could not check the DynamoDB tables', {
        type: 'metastore',
        error,
      })
    },
  })

  try {
    await metastore.start()
  } catch (e) {
    await metastore.close().catch(() => {})
    throw e
  }
  return metastore
}

/**
 * The metastores on the tenant databases, one per tenant. Nothing is opened for a tenant
 * but a small object: every call is one statement on the pool the tenant's requests use.
 *
 * Postgres does not expire rows, so the metastore of a tenant removes the lock records
 * past their `ttl` while that tenant keeps writing locks.
 */
export class TenantMetastores {
  private readonly metastores = createLruCache<string, ServiceMetastore>({ max: TENANTS_KEPT })

  /** @param databaseOf Gives the database of a tenant. Default: the tenant's connection pool. */
  constructor(private readonly databaseOf: (tenantId: string) => PgQueryable = tenantPool) {}

  /**
   * A single-tenant deployment has one database: its tables are checked here, and the
   * call fails when one is not as its collection expects. A multitenant deployment checks
   * none. A tenant whose migrations have not run yet has no tables, and the calls on its
   * metastore fail until they have.
   */
  async start(): Promise<void> {
    const { isMultitenant, tenantId } = getConfig()
    if (!isMultitenant) {
      await this.of(tenantId).start()
    }
  }

  /** The metastore on the database of `tenantId`: the same one until the cache drops it. */
  of(tenantId: string): ServiceMetastore {
    let metastore = this.metastores.get(tenantId)
    if (!metastore) {
      metastore = createMetastore({
        adapter: postgres({
          db: this.databaseOf(tenantId),
          schema: TENANT_METASTORE_SCHEMA,
          expiryColumns: { [TENANT_TUS_LOCKS_TABLE]: 'ttl' },
          onExpiryError: (error, table) => {
            logSchema.warning(logger, '[Metastore] Failed to remove expired rows', {
              type: 'metastore',
              tenantId,
              project: tenantId,
              metadata: JSON.stringify({ table }),
              error,
            })
          },
        }),
        collections: TENANT_COLLECTIONS,
        schema: { verify: 'fail' },
      })
      this.metastores.set(tenantId, metastore)
    }
    return metastore
  }
}

export const tenantMetastores = new TenantMetastores()

/**
 * Closes what the metastores of this process hold open. For shutdown, once no request is
 * left to use them. The tenant metastores hold nothing: the tenant pools are closed on
 * their own.
 */
export async function closeMetastores(): Promise<void> {
  const started = dynamo
  dynamo = undefined
  if (!started) {
    return
  }
  // One whose start failed has closed itself.
  const metastore = await started.catch(() => undefined)
  await metastore?.close()
}

/**
 * The database of one tenant, as the Postgres adapter takes it. Every statement borrows a
 * connection from the pool the tenant's requests use and gives it back when the statement
 * ends, so nothing keeps a connection between calls. The pool goes through the tenant's
 * pooler where it has one, which works in any pooling mode: every call is a single
 * statement.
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
