import type { Locker } from '@tus/server'
import type { TusLockDriver } from '../../../config'
import { ChainedLocker } from './chained-locker'
import type { LockDriver, LockRequest } from './lock-drivers/driver'
import { DynamoLockDriver } from './lock-drivers/dynamodb'
import { PostgresLockDriver } from './lock-drivers/postgres'
import { PostgresV2LockDriver } from './lock-drivers/postgres-v2'
import { type HttpAgents, S3LockDriver } from './lock-drivers/s3'

/**
 * The order the locks of one request are taken in, whatever order `TUS_LOCK_TYPE` names
 * them in. Instances that hold the same drivers must take them in the same order, or two
 * requests could each hold one lock and wait for the other. `postgres` comes last: it
 * keeps a tenant connection for as long as it waits.
 */
const ACQUIRE_ORDER: readonly TusLockDriver[] = ['dynamodb', 'postgres-v2', 's3', 'postgres']

/**
 * The upload locks of this process, on every driver that `TUS_LOCK_TYPE` names. Started
 * once: after that a request only asks for a locker of its own.
 *
 * With several drivers a request takes the lock of each one. That is how a fleet moves
 * from one driver to another: `a` → `a+b` → `b`, one deploy each, so that instances of
 * neighbouring deploys always share a lock.
 */
export class TusLocker {
  private constructor(private readonly drivers: readonly LockDriver[]) {}

  /** A driver that cannot start fails the whole call, after closing the ones that did. */
  static async start(names: readonly TusLockDriver[], s3Agents: HttpAgents): Promise<TusLocker> {
    const drivers: LockDriver[] = []
    try {
      for (const name of ACQUIRE_ORDER) {
        if (names.includes(name)) {
          drivers.push(await startDriver(name, s3Agents))
        }
      }
    } catch (e) {
      await new TusLocker(drivers).close().catch(() => {})
      throw e
    }
    return new TusLocker(drivers)
  }

  forRequest(request: LockRequest): Locker {
    if (this.drivers.length === 1) {
      return this.drivers[0].forRequest(request)
    }
    return new ChainedLocker(this.drivers.map((driver) => driver.forRequest(request)))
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

function startDriver(name: TusLockDriver, s3Agents: HttpAgents): Promise<LockDriver> {
  switch (name) {
    case 'postgres':
      return PostgresLockDriver.start()
    case 'postgres-v2':
      return PostgresV2LockDriver.start()
    case 'dynamodb':
      return DynamoLockDriver.start()
    case 's3':
      return S3LockDriver.start(s3Agents)
  }
}
