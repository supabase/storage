import { PubSub } from '@internal/database'
import type { Locker } from '@tus/server'
import { LockNotifier, PgLocker } from '../postgres-locker'
import type { LockDriver, LockRequest } from './driver'

/**
 * `postgres`: an advisory lock on the tenant database, held by a transaction for as long as
 * the request runs (`PgLocker`). A waiting request asks the holder to finish over pub/sub.
 */
export class PostgresLockDriver implements LockDriver {
  private constructor(private readonly notifier: LockNotifier) {}

  static async start(): Promise<PostgresLockDriver> {
    const notifier = new LockNotifier(PubSub)
    await notifier.start()
    return new PostgresLockDriver(notifier)
  }

  forRequest(request: Pick<LockRequest, 'db'>): Locker {
    return new PgLocker(request.db, this.notifier)
  }

  close(): Promise<void> {
    return this.notifier.stop()
  }
}
