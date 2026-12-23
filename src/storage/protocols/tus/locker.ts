import type * as http from 'node:http'
import type * as https from 'node:https'
import { S3Client } from '@aws-sdk/client-s3'
import { PubSub } from '@internal/database'
import {
  getDynamoMetastore,
  type PostgresMetastores,
  postgresMetastores,
} from '@internal/metastore/instance'
import { NodeHttpHandler } from '@smithy/node-http-handler'
import type { Locker } from '@tus/server'
import { getConfig, type TusLockDriverName } from '../../../config'
import type { Database } from '../../database'
import { ChainedLocker } from './lockers/chained-locker'
import { locksPerTenant, MetastoreLocker } from './lockers/metastore-locker'
import { LockNotifier, PgLocker } from './lockers/postgres-locker'
import { S3Locker } from './lockers/s3-locker'

/** What a lock may use of the request that asks for it. */
export interface LockRequest {
  readonly tenantId: string
  /** The tenant database, as the request reaches it. */
  readonly db: Database
  /** Stops the request at once: no more of its body may reach the store. */
  abort(reason: Error): void
}

/** Keep-alive agents for the S3 lock client. The TUS routes share theirs with it. */
export type HttpAgents = { httpsAgent: https.Agent; httpAgent: http.Agent }

/** One lock driver of this process: it gives each request a locker, and closes what it opened. */
interface LockDriver {
  forRequest(request: LockRequest): Locker
  /**
   * Whether the driver has what it needs to lock for this request. One that has not is
   * left out of a chain. A driver without the method always can.
   */
  canLock?(request: LockRequest): Promise<boolean>
  close(): Promise<void>
}

/**
 * The order the locks of one request are taken in, whatever order `TUS_LOCK_TYPE` names
 * them in. Instances that hold the same drivers must take them in the same order, or two
 * requests could each hold one lock and wait for the other. `postgres` comes last: it
 * keeps a tenant connection for as long as it waits.
 */
const ACQUIRE_ORDER: readonly TusLockDriverName[] = ['dynamodb', 'postgres-v2', 's3', 'postgres']

/**
 * The upload locks of this process, on every driver that `TUS_LOCK_TYPE` names. Started
 * once: after that a request only asks for a locker of its own.
 *
 * With several drivers a request takes the lock of each one. That is how a fleet moves
 * from one driver to another: `a` → `a+b` → `b`, one deploy each, so that instances of
 * neighbouring deploys always share a lock.
 *
 * `postgres+postgres-v2` costs connections while it lasts: every upload keeps one of the
 * tenant pool for its advisory lock, and its `postgres-v2` lock borrows another for each
 * tick. A tenant whose uploads fill the pool starves those ticks, and the uploads abort.
 */
export class TusLocker {
  private constructor(private readonly drivers: readonly LockDriver[]) {}

  /** A driver that cannot start fails the whole call, after closing the ones that did. */
  static async start(
    names: readonly TusLockDriverName[],
    s3Agents: HttpAgents
  ): Promise<TusLocker> {
    const drivers: LockDriver[] = []
    try {
      for (const name of ACQUIRE_ORDER) {
        if (names.includes(name)) {
          drivers.push(await startDriver(name, s3Agents))
        }
      }
    } catch (e) {
      // Nobody else can reach the drivers that did start.
      await Promise.allSettled(drivers.map((driver) => driver.close()))
      throw e
    }
    return new TusLocker(drivers)
  }

  /**
   * The locker of one request. In a chain, a driver that cannot lock for the request is
   * left out: the others are held by every instance that shares the chain, so they still
   * keep two requests apart. A driver on its own is never left out, and refuses the
   * request itself.
   */
  async forRequest(request: LockRequest): Promise<Locker> {
    if (this.drivers.length === 1) {
      return this.drivers[0].forRequest(request)
    }

    const able: LockDriver[] = []
    for (const driver of this.drivers) {
      if (!driver.canLock || (await driver.canLock(request))) {
        able.push(driver)
      }
    }
    // A chain never locks nothing: with no driver left, each one refuses the request.
    const drivers = able.length > 0 ? able : this.drivers
    return new ChainedLocker(drivers.map((driver) => driver.forRequest(request)))
  }

  /** Closes every driver, and throws the first failure once all of them were tried. */
  async close(): Promise<void> {
    const results = await Promise.allSettled(this.drivers.map((driver) => driver.close()))
    const failed = results.find((result) => result.status === 'rejected')
    if (failed) {
      throw failed.reason
    }
  }
}

function startDriver(name: TusLockDriverName, s3Agents: HttpAgents): Promise<LockDriver> {
  switch (name) {
    case 'postgres':
      return startPostgresLocker()
    case 'postgres-v2':
      return startPostgresV2Driver()
    case 'dynamodb':
      return startDynamoLocker()
    case 's3':
      return startS3Locker(s3Agents)
  }
}

/**
 * `postgres`: an advisory lock on the tenant database, held by a transaction for as long
 * as the request runs. A waiting request asks the holder to finish over pub/sub.
 */
async function startPostgresLocker(): Promise<LockDriver> {
  const notifier = new LockNotifier(PubSub)
  await notifier.start()

  return {
    forRequest: (request) => new PgLocker(request.db, notifier),
    close: () => notifier.stop(),
  }
}

/**
 * `dynamodb`: a record in the lock collection of the metastore on DynamoDB, the same one
 * for every tenant.
 */
async function startDynamoLocker(): Promise<LockDriver> {
  const metastore = await getDynamoMetastore()

  return new MetastoreLocker({ locks: metastore.collection('tusLocks'), ...lockTimings() })
}

/**
 * `postgres-v2`: a record in the lock collection of the metastore on the tenant's
 * database, next to the objects it protects.
 *
 * The lock table comes with the tenant migration `tus-locks`. A tenant that has not run
 * it yet is left to the other driver of a chain. On `postgres-v2` alone its uploads are
 * refused (503) until it has: a fleet moves there once every tenant has the table.
 */
async function startPostgresV2Driver(): Promise<LockDriver> {
  const locker = await startPostgresV2Locker(postgresMetastores)

  return {
    forRequest: (request) => locker.forRequest(request),
    canLock: (request) => request.db.hasMigration('tus-locks'),
    close: () => locker.close(),
  }
}

/**
 * The locker of `postgres-v2` on the given metastores.
 *
 * The record of a holder that died is replaced when the same upload is locked again.
 * Until then it stays in the table: nothing removes the records past their `ttl` here.
 */
export async function startPostgresV2Locker(
  metastores: PostgresMetastores
): Promise<MetastoreLocker> {
  await metastores.start()

  return new MetastoreLocker({
    locks: locksPerTenant((tenantId) => metastores.of(tenantId)),
    ...lockTimings(),
  })
}

/**
 * `s3`: an object in the storage bucket. A waiting request asks the holder to finish over
 * pub/sub.
 */
async function startS3Locker(agents: HttpAgents): Promise<LockDriver> {
  const { storageS3Bucket } = getConfig()
  const client = createTusLockS3Client(agents)
  const notifier = new LockNotifier(PubSub)
  await notifier.start()

  return {
    forRequest: (request) =>
      new S3Locker({
        bucket: storageS3Bucket,
        keyPrefix: `__tus_locks/${request.tenantId}/`,
        logger: console,
        lockTtlMs: 15 * 1000,
        maxRetries: 10,
        retryDelayMs: 250,
        renewalIntervalMs: 10 * 1000,
        s3Client: client,
        notifier,
      }),
    // The client runs on agents it does not own, so it is not destroyed here.
    close: () => notifier.stop(),
  }
}

/** The S3 client of the lock objects, with a short connect timeout. */
export function createTusLockS3Client(agents: HttpAgents): S3Client {
  const { tusS3ClientTimeout, storageS3Region, storageS3Endpoint, storageS3ForcePathStyle } =
    getConfig()
  const client = new S3Client({
    requestHandler: new NodeHttpHandler({
      ...agents,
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

/** The timings of the metastore lock as configured (`TUS_LOCK_*_MS`). */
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
