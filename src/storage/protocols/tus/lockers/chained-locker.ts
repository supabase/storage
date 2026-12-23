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

  /** One lock made of the lock each locker gives for `id`. */
  newLock(id: string): Lock {
    return new ChainedLock(this.lockers.map((locker) => locker.newLock(id)))
  }
}

/** The lock of one upload on every chained backend. Held only while all of them are. */
export class ChainedLock implements Lock {
  private acquired: Lock[] = []
  private held = false

  constructor(private readonly locks: readonly Lock[]) {}

  /**
   * Takes the locks in order. When one cannot be taken, the ones already taken are
   * released and the failure is passed on.
   *
   * A lock asks for `cancelReq` from the moment it is taken itself, which is before the
   * chain is held. Such a call is dropped: it can be the chain's own doing, when a later
   * lock asks the holder it waits for over a channel an earlier lock listens on, and
   * passing it on would cancel the very request that is waiting. Nothing is lost by
   * that, as long as a lock asks again while its reason stands: a waiter does so every
   * time it retries.
   */
  async lock(stopSignal: AbortSignal, cancelReq: RequestRelease): Promise<void> {
    const cancelOnceHeld: RequestRelease = () => {
      if (this.held) {
        return cancelReq()
      }
    }

    for (const lock of this.locks) {
      try {
        await lock.lock(stopSignal, cancelOnceHeld)
      } catch (e) {
        // The server never calls unlock() after a failed lock().
        await this.unlock().catch(() => {})
        throw e
      }
      this.acquired.push(lock)
    }
    this.held = true
  }

  /**
   * Releases the locks that were taken, last taken first. Every one is tried, and the
   * first failure is thrown once all of them were.
   */
  async unlock(): Promise<void> {
    this.held = false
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
