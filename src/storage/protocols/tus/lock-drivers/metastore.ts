import type { Locker } from '@tus/server'
import { getConfig } from '../../../../config'
import type { LockRequestContext, MetastoreLocker } from '../metastore-locker'
import type { LockDriver } from './driver'

/**
 * A driver whose locks are records of a metastore. One `MetastoreLocker` serves the
 * process, and a request gets a small object around it that knows how to abort that request.
 */
export abstract class MetastoreLockDriver implements LockDriver {
  protected constructor(private readonly locker: MetastoreLocker) {}

  forRequest(request: LockRequestContext): Locker {
    return this.locker.forRequest(request)
  }

  close(): Promise<void> {
    return this.locker.close()
  }
}

/** The lock timings as configured (`TUS_LOCK_*_MS`). */
export function configuredLockTimings() {
  const { tusLockTickMs, tusLockSelfFenceMs, tusLockTakeoverAfterMs, tusLockAcquireTimeoutMs } =
    getConfig()
  return {
    tickMs: tusLockTickMs,
    selfFenceMs: tusLockSelfFenceMs,
    takeoverAfterMs: tusLockTakeoverAfterMs,
    acquireTimeoutMs: tusLockAcquireTimeoutMs,
  }
}
