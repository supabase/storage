import type * as http from 'node:http'
import type * as https from 'node:https'
import { S3Client } from '@aws-sdk/client-s3'
import { createLruCache } from '@internal/cache'
import { getPostgresConnection, getServiceKeyUser } from '@internal/database'
import { createMetastore, defineCollections, type Metastore } from '@internal/metastore'
import { createDynamoClient, dynamodb } from '@internal/metastore/adapters/dynamodb'
import { type PgQueryable, postgres } from '@internal/metastore/adapters/postgres'
import { logger, logSchema } from '@internal/monitoring'
import { NodeHttpHandler } from '@smithy/node-http-handler'
import { type LockNotifier, PgLocker } from '@storage/protocols/tus'
import { ChainedLocker } from '@storage/protocols/tus/chained-locker'
import type { TusLockDriver } from '@storage/protocols/tus/lock-type'
import {
  DEFAULT_TUS_LOCKS_TABLE,
  METASTORE_LOCKER_DEFAULTS,
  MetastoreLocker,
  tusLocksCollection,
} from '@storage/protocols/tus/metastore-locker'
import { S3Locker } from '@storage/protocols/tus/s3-locker'
import type { Locker } from '@tus/server'
import { getConfig } from '../../../config'
import type { MultiPartRequest } from './lifecycle'

/** Schema changes of the metastore's DynamoDB tables, one JSON file each. */
const METASTORE_MIGRATIONS_DIRECTORY = './migrations/metastore'

/** The lock table on Postgres, created by `migrations/tenant` in every tenant database. */
export const TUS_LOCKS_POSTGRES_SCHEMA = 'storage'
export const TUS_LOCKS_POSTGRES_TABLE = 'tus_locks'

/** The lock collection on Postgres. The same definition serves every tenant database. */
const TUS_LOCKS_POSTGRES_COLLECTIONS = defineCollections({
  tusLocks: tusLocksCollection(TUS_LOCKS_POSTGRES_TABLE),
})

/**
 * How often an instance removes a tenant's lock records on Postgres that are past their
 * `ttl`, while that tenant keeps uploading.
 */
const EXPIRED_LOCKS_SWEEP_MS = 10 * 60 * 1000

/**
 * For how many tenants an instance keeps the lock collection on Postgres ready. One that
 * was dropped is built again on the tenant's next upload; a lock held meanwhile keeps its own.
 */
const TENANT_LOCK_TABLES_KEPT = 2000

/** The keep-alive agents of the TUS routes, shared with the S3 lock driver. */
type HttpAgents = { httpsAgent: https.Agent; httpAgent: http.Agent }

/** What the TUS routes already run and the older drivers (`postgres`, `s3`) build on. */
export interface TusLockerDependencies {
  lockNotifier: LockNotifier
  agent: HttpAgents
}

/** The upload locks of this instance, on every driver that `TUS_LOCK_TYPE` names. */
export interface TusLockers {
  /** The locker of one request. With several drivers their locks are taken as one. */
  forRequest(req: MultiPartRequest): Locker
  /** Closes what the drivers keep open. Locks of requests still running are left alone. */
  close(): Promise<void>
}

/** One started driver: how a request gets its locker, and what to close at shutdown. */
interface DriverLockers {
  forRequest(req: MultiPartRequest): Locker
  close?(): Promise<void>
}

/**
 * How each driver starts. `createTusLockers` calls the ones `TUS_LOCK_TYPE` names once,
 * when the TUS routes are registered: that is when a driver builds what it shares between
 * requests, such as its client or its `MetastoreLocker`. After that
 * only `forRequest` of the result runs per request, and it builds nothing but a small
 * object around that request.
 */
const START_DRIVER: Record<
  TusLockDriver,
  (dependencies: TusLockerDependencies) => DriverLockers | Promise<DriverLockers>
> = {
  postgres: ({ lockNotifier }) => ({
    forRequest: (req) => new PgLocker(req.upload.storage.db, lockNotifier),
  }),

  s3: ({ lockNotifier, agent }) => {
    const { storageS3Bucket } = getConfig()
    const s3Client = createTusLockS3Client(agent)
    return {
      forRequest: (req) =>
        new S3Locker({
          bucket: storageS3Bucket,
          keyPrefix: `__tus_locks/${req.upload.tenantId}/`,
          logger: console,
          lockTtlMs: 15 * 1000, // 15 seconds
          maxRetries: 10,
          retryDelayMs: 250,
          renewalIntervalMs: 10 * 1000, // 10 seconds
          s3Client,
          notifier: lockNotifier,
        }),
    }
  },

  dynamodb: async () => metastoreDriver(await createTusDynamoLocker()),

  'postgres-v2': async () => metastoreDriver(await createTusPostgresLocker()),
}

/**
 * Starts the given lock drivers, in the order their locks are taken (`parseTusLockType`).
 * A driver that cannot start fails the whole call, after closing the ones that did.
 * Called once per process: what it returns serves every request.
 */
export async function createTusLockers(
  drivers: readonly TusLockDriver[],
  dependencies: TusLockerDependencies
): Promise<TusLockers> {
  const started: DriverLockers[] = []
  const close = async () => {
    const results = await Promise.allSettled(started.map((driver) => driver.close?.()))
    const failed = results.find((result) => result.status === 'rejected')
    if (failed) {
      throw failed.reason
    }
  }

  try {
    for (const driver of drivers) {
      started.push(await START_DRIVER[driver](dependencies))
    }
  } catch (e) {
    await close().catch(() => {})
    throw e
  }

  const [only] = started
  return {
    forRequest:
      started.length === 1
        ? (req) => only.forRequest(req)
        : (req) => new ChainedLocker(started.map((driver) => driver.forRequest(req))),
    close,
  }
}

/** The S3 client of the `s3` lock driver: the routes' agents, with a short connect timeout. */
export function createTusLockS3Client(agent: HttpAgents) {
  const { tusS3ClientTimeout, storageS3Region, storageS3Endpoint, storageS3ForcePathStyle } =
    getConfig()
  const client = new S3Client({
    requestHandler: new NodeHttpHandler({
      ...agent,
      connectionTimeout: 5000,
      socketTimeout: tusS3ClientTimeout,
    }),
    region: storageS3Region,
    endpoint: storageS3Endpoint,
    forcePathStyle: storageS3ForcePathStyle,
  })
  client.middlewareStack.remove('loggerMiddleware')
  return client
}

/**
 * The upload locker on a DynamoDB-backed metastore. With `TUS_LOCK_DYNAMODB_CREATE_TABLE`
 * (local and self-hosted) the migration files are applied at startup and the table must
 * then match the locker. Without it the table belongs to infrastructure code: this
 * instance only compares it with what the locker expects and logs what differs.
 *
 * Builds a DynamoDB client and a metastore: call it once and share the locker.
 */
export async function createTusDynamoLocker(): Promise<MetastoreLocker> {
  const {
    tusLockDynamoTable,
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
        directory: METASTORE_MIGRATIONS_DIRECTORY,
        // The files name the default table. A deployment that renames it keeps its own
        // record of what was applied, so two of them can share one account and region.
        tables: { [DEFAULT_TUS_LOCKS_TABLE]: tusLockDynamoTable },
        migrationsTable: `${tusLockDynamoTable}-migrations`,
      },
      // `ttl` is a plain column of the lock collection, so the startup check is told here
      // that DynamoDB must delete records on it.
      expiryAttributes: { [tusLockDynamoTable]: 'ttl' },
    }),
    collections: defineCollections({ tusLocks: tusLocksCollection(tusLockDynamoTable) }),
    schema: { migrate: tusLockDynamoCreateTable, verify: tusLockDynamoVerify },
    onDrift: (drift) => {
      logSchema.warning(logger, '[TUS] The DynamoDB lock table is not as the locker expects', {
        type: 'tus',
        metadata: JSON.stringify(drift),
      })
    },
    onVerifyError: (error) => {
      logSchema.warning(logger, '[TUS] Could not check the DynamoDB lock table', {
        type: 'tus',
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

  return new MetastoreLocker({
    locks: metastore.collection('tusLocks'),
    close: () => metastore.close(),
    ...lockTimings(),
  })
}

/**
 * The database of one tenant, as the Postgres adapter takes it. Every statement borrows a
 * connection from the pool the tenant's requests use (`getPostgresConnection`) and gives it
 * back when the statement ends, so a lock keeps no connection while its request runs. The
 * pool goes through the tenant's pooler where it has one, which works in any pooling mode:
 * every lock call is a single statement.
 */
export function tenantQueryable(tenantId: string): PgQueryable {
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

/** The lock table of one tenant: its database, and the lock collection on it. */
interface TenantLockTable {
  db: PgQueryable
  metastore: Metastore<typeof TUS_LOCKS_POSTGRES_COLLECTIONS>
  /** When this instance next removes the tenant's expired lock records. */
  sweepDueAt: number
}

/** What `createTusPostgresLocker` is built on. The service uses the defaults. */
export interface TusPostgresLockerOptions {
  /** Gives the database of a tenant. Default: the tenant's connection pool. */
  databaseOf?: (tenantId: string) => PgQueryable
}

/**
 * The upload locker on Postgres-backed metastores, one per tenant: the lock of an upload is
 * a row of `storage.tus_locks` in the database of its tenant, next to the objects it
 * protects. The tenant migrations create the table.
 *
 * The locker has no connections of its own: its statements run on the tenant pools the
 * rest of the service uses (`tenantQueryable`). Nothing is opened per tenant but a small
 * object, kept for the tenants seen last.
 *
 * A single-tenant deployment checks the table here and does not start when it is not as
 * the locker expects. A multitenant deployment has a database per tenant and checks none:
 * a tenant whose migrations have not run yet has no table, and its uploads are refused
 * (503) until they have.
 *
 * Call it once and share the locker.
 */
export async function createTusPostgresLocker(
  options: TusPostgresLockerOptions = {}
): Promise<MetastoreLocker> {
  const { isMultitenant, tenantId: singleTenantId } = getConfig()
  const databaseOf = options.databaseOf ?? tenantQueryable
  const tables = createLruCache<string, TenantLockTable>({ max: TENANT_LOCK_TABLES_KEPT })

  const tableOf = (tenantId: string): TenantLockTable => {
    let table = tables.get(tenantId)
    if (!table) {
      const db = databaseOf(tenantId)
      table = {
        db,
        metastore: createMetastore({
          adapter: postgres({ db, schema: TUS_LOCKS_POSTGRES_SCHEMA }),
          collections: TUS_LOCKS_POSTGRES_COLLECTIONS,
          schema: { verify: isMultitenant ? 'off' : 'fail' },
        }),
        sweepDueAt: 0,
      }
      tables.set(tenantId, table)
    }
    return table
  }

  if (!isMultitenant) {
    await tableOf(singleTenantId).metastore.start()
  }

  return new MetastoreLocker({
    locks: ({ tenantId }) => {
      if (!tenantId) {
        throw new Error('A TUS lock on Postgres needs the tenant of its request')
      }
      const table = tableOf(tenantId)
      sweepExpiredLocksWhenDue(tenantId, table)
      return table.metastore.collection('tusLocks')
    },
    ...lockTimings(),
  })
}

/**
 * Removes the tenant's lock records that are past their `ttl`, when this instance has not
 * done so for a while: on the tenant's first upload here, then every few minutes while its
 * uploads keep coming. Postgres does not expire rows, and the record of a holder that died
 * stays until another request asks for the same upload. Nothing waits for the removal.
 */
function sweepExpiredLocksWhenDue(tenantId: string, table: TenantLockTable): void {
  const now = Date.now()
  if (now < table.sweepDueAt) {
    return
  }
  // Instances started together do not all sweep at the same moment.
  table.sweepDueAt = now + EXPIRED_LOCKS_SWEEP_MS * (0.75 + Math.random() * 0.5)

  deleteExpiredTusLocks(table.db).catch((error) => {
    logSchema.warning(logger, '[TUS] Failed to remove expired lock records', {
      type: 'tus',
      tenantId,
      error,
    })
  })
}

/**
 * Removes the lock records of one tenant database that are past the `ttl` their holder
 * last wrote, by the clock of the database, and returns how many. A live holder moves its
 * `ttl` on long before it is reached, and one whose record is removed all the same finds
 * out on its next tick and aborts its request.
 */
export async function deleteExpiredTusLocks(db: PgQueryable): Promise<number> {
  const result = await db.query(
    {
      text: `DELETE FROM "${TUS_LOCKS_POSTGRES_SCHEMA}"."${TUS_LOCKS_POSTGRES_TABLE}" WHERE ttl <= floor(extract(epoch FROM now()))::bigint`,
    },
    { signal: AbortSignal.timeout(METASTORE_LOCKER_DEFAULTS.callTimeoutMs) }
  )
  return result.rowCount ?? 0
}

/** A request's locker on a metastore: when the lock is lost, the request is destroyed. */
export function metastoreLockerForRequest(locker: MetastoreLocker, req: MultiPartRequest): Locker {
  return locker.forRequest({
    tenantId: req.upload.tenantId,
    // Same path as the body idle timeout: the server aborts the upload context at once.
    abort: (reason) => {
      req.executionError ??= reason
      req.destroy(reason)
    },
  })
}

/** A started metastore driver: the one locker of the process, lent to each request. */
function metastoreDriver(locker: MetastoreLocker): DriverLockers {
  return {
    forRequest: (req) => metastoreLockerForRequest(locker, req),
    close: () => locker.close(),
  }
}

/** The lock timings as configured (`TUS_LOCK_*_MS`). */
function lockTimings() {
  const { tusLockTickMs, tusLockSelfFenceMs, tusLockTakeoverAfterMs, tusLockAcquireTimeoutMs } =
    getConfig()
  return {
    tickMs: tusLockTickMs,
    selfFenceMs: tusLockSelfFenceMs,
    takeoverAfterMs: tusLockTakeoverAfterMs,
    acquireTimeoutMs: tusLockAcquireTimeoutMs,
  }
}
