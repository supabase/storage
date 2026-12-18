import type * as http from 'node:http'
import type * as https from 'node:https'
import { S3Client } from '@aws-sdk/client-s3'
import { attachPoolErrorHandler } from '@internal/database/postgres/pool-errors'
import { getSslSettings } from '@internal/database/postgres/ssl'
import { createMetastore, defineCollections } from '@internal/metastore'
import { createDynamoClient, dynamodb } from '@internal/metastore/adapters/dynamodb'
import { type PgQueryable, pgQueryable, postgres } from '@internal/metastore/adapters/postgres'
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
import { Pool } from 'pg'
import { getConfig } from '../../../config'
import type { MultiPartRequest } from './lifecycle'

/** Schema changes of the metastore's DynamoDB tables, one JSON file each. */
const METASTORE_MIGRATIONS_DIRECTORY = './migrations/metastore'

/** The lock table on Postgres, created by `migrations/tenant` and `migrations/multitenant`. */
export const TUS_LOCKS_POSTGRES_TABLE = 'tus_locks'

/** How often an instance removes the lock records on Postgres that are past their `ttl`. */
const EXPIRED_LOCKS_SWEEP_MS = 10 * 60 * 1000

type HttpAgents = { httpsAgent: https.Agent; httpAgent: http.Agent }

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

/** One driver: how a request gets its locker, and what to close at shutdown. */
interface DriverLockers {
  forRequest(req: MultiPartRequest): Locker
  close?(): Promise<void>
}

const DRIVERS: Record<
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
      started.push(await DRIVERS[driver](dependencies))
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
  await metastore.start()

  return new MetastoreLocker({
    locks: metastore.collection('tusLocks'),
    close: () => metastore.close(),
    ...lockTimings(),
  })
}

/**
 * Where the lock table lives on Postgres: next to the tenants in a multitenant
 * deployment, in the one database of a single-tenant one. Through the connection pooler
 * where one is configured, which works in any pooling mode: every lock call is a single
 * statement.
 */
export function tusLocksPostgresTarget(): { connectionString: string; schema: string } {
  const {
    isMultitenant,
    multitenantDatabaseUrl,
    multitenantDatabasePoolUrl,
    databaseURL,
    databasePoolURL,
  } = getConfig()

  const [connectionString, schema] = isMultitenant
    ? [multitenantDatabasePoolUrl || multitenantDatabaseUrl, 'public']
    : [databasePoolURL || databaseURL, 'storage']

  if (!connectionString) {
    throw new Error('TUS_LOCK_TYPE=postgres-v2 needs the database of this deployment')
  }
  return { connectionString, schema }
}

/**
 * The upload locker on a Postgres-backed metastore. The table comes from the migrations
 * that run before the server starts, and startup fails when it is not as the locker
 * expects. The locker has connections of its own, so that a busy tenant pool cannot keep
 * the holder of a lock from proving it.
 */
export async function createTusPostgresLocker(): Promise<MetastoreLocker> {
  const {
    isMultitenant,
    databaseSSLRootCert,
    databaseApplicationName,
    tusLockPostgresMaxConnections,
  } = getConfig()
  const { connectionString, schema } = tusLocksPostgresTarget()
  const { callTimeoutMs } = METASTORE_LOCKER_DEFAULTS

  const pool = attachPoolErrorHandler(
    new Pool({
      connectionString,
      ssl: isMultitenant ? undefined : getSslSettings({ connectionString, databaseSSLRootCert }),
      application_name: databaseApplicationName,
      max: tusLockPostgresMaxConnections,
      // The locker stops waiting for a call after `callTimeoutMs`. These give the
      // connection back by then too: one that got no answer is closed.
      connectionTimeoutMillis: callTimeoutMs,
      query_timeout: callTimeoutMs,
    }),
    (error) => {
      logSchema.warning(logger, '[TUS] Idle lock connection error', { type: 'tus', error })
    }
  )
  const db = pgQueryable(pool)

  const metastore = createMetastore({
    adapter: postgres({ db, schema, close: () => pool.end() }),
    collections: defineCollections({ tusLocks: tusLocksCollection(TUS_LOCKS_POSTGRES_TABLE) }),
    schema: { verify: 'fail' },
  })
  try {
    await metastore.start()
  } catch (e) {
    await metastore.close().catch(() => {})
    throw e
  }

  const stopSweep = sweepExpiredLocks(db, schema)
  return new MetastoreLocker({
    locks: metastore.collection('tusLocks'),
    close: () => {
      stopSweep()
      return metastore.close()
    },
    ...lockTimings(),
  })
}

/**
 * Removes, every few minutes, the lock records that are past their `ttl`. Postgres does
 * not expire rows, and the record of a holder that died stays until another request asks
 * for the same upload. Returns what stops the sweep.
 */
function sweepExpiredLocks(db: PgQueryable, schema: string): () => void {
  // Instances started together do not all sweep at the same moment.
  const everyMs = EXPIRED_LOCKS_SWEEP_MS * (0.75 + Math.random() * 0.5)

  const timer = setInterval(() => {
    deleteExpiredTusLocks(db, schema).catch((error) => {
      logSchema.warning(logger, '[TUS] Failed to remove expired lock records', {
        type: 'tus',
        error,
      })
    })
  }, everyMs)
  timer.unref()

  return () => clearInterval(timer)
}

/**
 * Removes the lock records on Postgres that are past the `ttl` their holder last wrote,
 * by the clock of the database, and returns how many. A live holder moves its `ttl` on
 * long before it is reached, and one whose record is removed all the same finds out on
 * its next tick and aborts its request.
 */
export async function deleteExpiredTusLocks(db: PgQueryable, schema: string): Promise<number> {
  const result = await db.query({
    text: `DELETE FROM "${schema}"."${TUS_LOCKS_POSTGRES_TABLE}" WHERE ttl <= floor(extract(epoch FROM now()))::bigint`,
  })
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

function metastoreDriver(locker: MetastoreLocker): DriverLockers {
  return {
    forRequest: (req) => metastoreLockerForRequest(locker, req),
    close: () => locker.close(),
  }
}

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
