import type { Lock, Locker, RequestRelease } from '@tus/server'

/**
 * Holds several locks as one: acquired in the given order, released in reverse.
 *
 * Cutover step between two lock backends. An instance that takes both locks excludes
 * instances still on the old backend and instances already on the new one, so a fleet can
 * move old → both → new with no pair of neighbouring versions that ignore each other.
 */
export class ChainedLocker implements Locker {
  constructor(private readonly lockers: readonly Locker[]) {}

  newLock(id: string): Lock {
    return new ChainedLock(this.lockers.map((locker) => locker.newLock(id)))
  }
}

export class ChainedLock implements Lock {
  private acquired: Lock[] = []

  constructor(private readonly locks: readonly Lock[]) {}

  async lock(stopSignal: AbortSignal, cancelReq: RequestRelease): Promise<void> {
    for (const lock of this.locks) {
      try {
        await lock.lock(stopSignal, cancelReq)
      } catch (e) {
        // The server never calls unlock() after a failed lock().
        await this.unlock().catch(() => {})
        throw e
      }
      this.acquired.push(lock)
    }
  }

  async unlock(): Promise<void> {
    const acquired = this.acquired
    this.acquired = []

    let failure: { error: unknown } | undefined
    for (const lock of acquired.reverse()) {
      try {
        await lock.unlock()
      } catch (error) {
        failure ??= { error }
      }
    }

    if (failure) {
      throw failure.error
    }
  }
}
