import { createHash, randomUUID } from 'node:crypto'
import { ERRORS } from '@internal/errors'
import { logger, logSchema } from '@internal/monitoring'
import {
  type TusLockEvent,
  tusLockAcquireDuration,
  tusLockEvents,
} from '@internal/monitoring/metrics'
import type { Lock, Locker, RequestRelease } from '@tus/server'
import type { AcquireResult, DynamoLockStore } from './dynamodb-lock-store'

export interface DynamoLockerOptions {
  store: DynamoLockStore
  /** Holder: how often it reads its record. */
  tickMs?: number
  /** Holder: aborts its request after this long without a successful tick. */
  selfFenceMs?: number
  /** Contender: takes the lock over after the holder left a release request unanswered this long. */
  takeoverAfterMs?: number
  /** Contender: total budget of one `lock()` call. */
  acquireTimeoutMs?: number
  /** Contender: pause between acquire attempts, jittered by ±25%. */
  pollMs?: number
  /** Deadline of one store call made by a tick. Default: 70% of `tickMs`, at most 700 ms. */
  tickTimeoutMs?: number
  /** Deadline of every other store call. */
  callTimeoutMs?: number
  /** Holder: how often it pushes the record's garbage-collection deadline forward. */
  ttlRefreshMs?: number
  /** Background attempts to delete a record whose release failed. */
  releaseRetries?: number
  /** Pause before the first background attempt; doubles on each one. */
  releaseRetryDelayMs?: number
  /** Jitter source in [0, 1). */
  random?: () => number
}

export const DYNAMO_LOCKER_DEFAULTS = {
  tickMs: 1000,
  selfFenceMs: 3000,
  takeoverAfterMs: 10_000,
  acquireTimeoutMs: 12_000,
  pollMs: 250,
  callTimeoutMs: 2000,
  ttlRefreshMs: 6 * 60 * 60 * 1000,
  releaseRetries: 3,
  releaseRetryDelayMs: 200,
} as const

type DynamoLockerConfig = Required<Omit<DynamoLockerOptions, 'store'>>

/** What the locker needs from the request that asks for a lock. */
export interface DynamoLockRequestContext {
  /** Stored on the record for debugging. */
  tenantId?: string
  /**
   * Stops the request at once: no more of its body may reach the store. Called when the
   * holder can no longer prove that it holds the lock. The `cancelReq` callback of
   * `lock()` only stops it after the server's drain timeout.
   */
  abort?: (reason: Error) => void
}

/**
 * Per-upload lock for TUS requests on a DynamoDB table (`DynamoLockStore`).
 *
 * One record per upload id. A lock changes hands in two ways only:
 * - release: the holder deletes its record in `unlock()`, which the TUS server calls after
 *   the store call of that request has settled;
 * - takeover: a waiting request asked the holder to finish and the holder did not answer
 *   for `takeoverAfterMs`.
 *
 * A holder that can reach the store answers every release request by bumping `heartbeat`
 * until it has released, so it is never taken over. A holder that cannot prove its lock
 * for `selfFenceMs` aborts its own request, which leaves `takeoverAfterMs - selfFenceMs`
 * for its writes to drain before anyone else can hold the lock. Nothing compares clocks
 * across processes and nothing expires by time.
 *
 * One instance serves every request of the process: it owns the store, tells a holder in
 * the same process about a waiting request without a round trip, and finishes failed
 * releases in the background.
 */
export class DynamoLocker implements Locker {
  readonly store: DynamoLockStore
  readonly config: DynamoLockerConfig

  private readonly held = new Map<string, DynamoLock>()
  private readonly pendingReleases = new Set<Promise<void>>()
  private readonly closing = new AbortController()

  constructor(options: DynamoLockerOptions) {
    const { store, ...overrides } = options
    const tickMs = overrides.tickMs ?? DYNAMO_LOCKER_DEFAULTS.tickMs

    this.store = store
    this.config = {
      ...DYNAMO_LOCKER_DEFAULTS,
      tickTimeoutMs: Math.max(1, Math.min(700, Math.floor(tickMs * 0.7))),
      random: Math.random,
      ...dropUndefined(overrides),
    }

    validateConfig(this.config)
  }

  /** A locker bound to one request. */
  forRequest(context: DynamoLockRequestContext): Locker {
    return { newLock: (id: string) => new DynamoLock(this, id, context) }
  }

  newLock(id: string): Lock {
    return new DynamoLock(this, id, {})
  }

  get closed(): boolean {
    return this.closing.signal.aborted
  }

  /** Locks currently held by requests of this process. */
  get heldCount(): number {
    return this.held.size
  }

  /**
   * Rejects new acquisitions, finishes the releases still being retried and closes the
   * store. Locks of requests that are still running are left alone: releasing one while
   * its request may still write would hand the upload to a second writer.
   */
  async close(): Promise<void> {
    if (this.closed) {
      return
    }

    this.closing.abort()
    await Promise.allSettled([...this.pendingReleases])
    this.store.close()
  }

  /** @internal */
  register(key: string, lock: DynamoLock): void {
    this.held.set(key, lock)
  }

  /** @internal */
  unregister(key: string, lock: DynamoLock): void {
    if (this.held.get(key) === lock) {
      this.held.delete(key)
    }
  }

  /** @internal Same-process shortcut: the holder sees a release request without waiting for its next tick. */
  nudge(key: string): void {
    this.held.get(key)?.tickNow()
  }

  /** @internal */
  count(event: TusLockEvent): void {
    tusLockEvents.add(1, { event })
  }

  /** @internal */
  releaseInBackground(lock: PendingRelease): void {
    const task = this.retryRelease(lock)
    this.pendingReleases.add(task)
    void task.finally(() => this.pendingReleases.delete(task))
  }

  private async retryRelease(lock: PendingRelease): Promise<void> {
    const { releaseRetries, releaseRetryDelayMs, callTimeoutMs } = this.config
    let lastError: unknown

    for (let attempt = 0; attempt < releaseRetries; attempt++) {
      // Closing cuts the pause short: the remaining attempts run back to back.
      await sleep(releaseRetryDelayMs * 2 ** attempt, this.closing.signal)

      try {
        const result = await callStore(callTimeoutMs, undefined, (signal) =>
          this.store.release({ key: lock.key, owner: lock.owner }, { signal })
        )
        if (result === 'not-owner' && lock.takeoverMayPrecedeUnlock) {
          this.count('overrun')
          logLock('error', 'lock may have been taken over before its request finished', lock)
        }
        return
      } catch (e) {
        lastError = e
      }
    }

    if (lock.wasHeld) {
      logLock(
        'error',
        'lock record could not be deleted, left for takeover or TTL',
        lock,
        lastError
      )
    }
  }
}

interface PendingRelease {
  key: string
  owner: string
  id: string
  tenantId?: string
  /** The record was created by a completed acquisition, not by a write of unknown outcome. */
  wasHeld: boolean
  /**
   * unlock() came `takeoverAfterMs` or more after the last proof, so a takeover found by a
   * later delete may have happened while the request was still running. Before that point
   * no takeover is possible, and one found later happened after the request had finished.
   */
  takeoverMayPrecedeUnlock: boolean
}

type LockState = 'idle' | 'acquiring' | 'held' | 'released'

export class DynamoLock implements Lock {
  /** Fixed-size record key: upload ids embed object names of up to ~1 KB. */
  readonly key: string
  /** Identifies this acquisition. Every write on the record is conditional on it. */
  readonly owner = randomUUID()

  private state: LockState = 'idle'
  private cancelReq?: RequestRelease
  private cancelRequested = false
  /** A waiting request asked for the lock: every tick is now an answer. */
  private challenged = false
  /** The record is gone or belongs to someone else. */
  private lost = false
  /** The request was told to stop because the lock could not be proven. */
  private aborted = false
  /** A write that creates the record ended without an answer. */
  private writeOutcomeUnknown = false
  /** Why `lock()` failed, when the request itself was not stopped. */
  private acquireFailure: 'timeout' | 'acquire_failure' = 'acquire_failure'
  /** Start of the last store call that showed the record to be ours. */
  private lastProofAt = 0
  private ttlRefreshedAt = 0
  private tickTimer?: NodeJS.Timeout
  private fenceTimer?: NodeJS.Timeout
  private ticking?: Promise<void>

  constructor(
    private readonly locker: DynamoLocker,
    private readonly id: string,
    private readonly context: DynamoLockRequestContext
  ) {
    this.key = createHash('sha256').update(id).digest('base64url')
  }

  async lock(stopSignal: AbortSignal, cancelReq: RequestRelease): Promise<void> {
    if (this.state !== 'idle') {
      throw ERRORS.InternalError(undefined, 'TUS lock cannot be acquired twice')
    }

    this.state = 'acquiring'
    this.cancelReq = cancelReq
    const startedAt = now()

    try {
      await this.acquire(stopSignal, startedAt)
    } catch (e) {
      this.state = 'released'
      if (this.writeOutcomeUnknown) {
        // The record may exist without anyone ticking it. Remove it if it does.
        this.locker.releaseInBackground({
          ...this.describe(),
          wasHeld: false,
          takeoverMayPrecedeUnlock: false,
        })
      }
      this.locker.count(
        stopSignal.aborted || this.locker.closed ? 'acquire_aborted' : this.acquireFailure
      )
      // Never proceed without the write: any doubt is a 503.
      throw ERRORS.LockTimeout(e instanceof Error ? e : undefined)
    }

    this.locker.count('acquired')
    tusLockAcquireDuration.record((now() - startedAt) / 1000)
  }

  async unlock(): Promise<void> {
    if (this.state !== 'held') {
      return
    }

    this.state = 'released'
    this.stopTimers()
    this.locker.unregister(this.key, this)

    if (this.lost) {
      // Not ours any more. The conditional delete would be a wasted write.
      return
    }

    const { store, config } = this.locker
    // No takeover is possible sooner than `takeoverAfterMs` after the last proof. Another
    // owner found before that point got the lock after this request had finished: a retried
    // delete whose first attempt was applied sees exactly that.
    const takeoverMayPrecedeUnlock = now() - this.lastProofAt >= config.takeoverAfterMs
    try {
      const result = await callStore(config.callTimeoutMs, undefined, (signal) =>
        store.release({ key: this.key, owner: this.owner }, { signal })
      )
      if (result === 'not-owner' && takeoverMayPrecedeUnlock) {
        // Someone else held the lock while this request was still running.
        this.locker.count('overrun')
        logLock('error', 'lock was taken over before its request finished', this.describe())
      }
    } catch {
      this.locker.count('release_failure')
      this.locker.releaseInBackground({
        ...this.describe(),
        wasHeld: true,
        takeoverMayPrecedeUnlock,
      })
    }
  }

  /** @internal */
  tickNow(): void {
    if (this.state !== 'held' || this.lost || this.challenged || this.ticking) {
      return
    }

    clearTimeout(this.tickTimer)
    this.tickTimer = undefined
    void this.runTick()
  }

  private async acquire(stopSignal: AbortSignal, startedAt: number): Promise<void> {
    const { store, config } = this.locker
    const deadline = startedAt + config.acquireTimeoutMs
    const call = async <T>(fn: (signal: AbortSignal) => Promise<T>) => {
      const budget = Math.max(1, deadline - now())
      try {
        return await callStore(Math.min(config.callTimeoutMs, budget), stopSignal, fn)
      } catch (e) {
        if (budget < config.callTimeoutMs && e instanceof StoreCallTimeoutError) {
          // Cut short by the acquire budget, not by a store that failed.
          this.acquireFailure = 'timeout'
        }
        throw e
      }
    }

    // What the record looked like when last observed, and since when it is known to carry
    // an unanswered release request. Only local elapsed time is measured.
    let seen: { owner: string; heartbeat: number } | undefined
    let silentSince: number | undefined
    let contended = false
    let retryAtOnce = true

    for (;;) {
      const attemptAt = now()
      if (this.locker.closed) {
        throw new Error('TUS locker is closed')
      }
      if (stopSignal.aborted) {
        throw new Error('request aborted before the lock was acquired')
      }
      if (attemptAt >= deadline) {
        this.acquireFailure = 'timeout'
        throw new Error(`lock not acquired within ${config.acquireTimeoutMs}ms`)
      }

      let result: AcquireResult
      try {
        result = await call((signal) =>
          store.acquire(
            { key: this.key, owner: this.owner, tenant: this.context.tenantId },
            { signal }
          )
        )
      } catch (e) {
        this.writeOutcomeUnknown = true
        throw e
      }
      if (result.acquired) {
        return this.hold(attemptAt)
      }

      const holder = result.holder ?? (await call((signal) => store.read(this.key, { signal })))
      if (holder?.owner === this.owner) {
        // An earlier write of ours was applied although its answer never arrived.
        return this.hold(attemptAt)
      }

      if (!holder) {
        // Released between the failed write and the read.
        seen = undefined
        silentSince = undefined
        if (retryAtOnce) {
          retryAtOnce = false
          continue
        }
      } else {
        if (!contended) {
          contended = true
          this.locker.count('contended')
        }

        const observedAt = now()
        if (!seen || seen.owner !== holder.owner || seen.heartbeat !== holder.heartbeat) {
          // First sight, a new holder, or the holder answered: it is alive.
          seen = { owner: holder.owner, heartbeat: holder.heartbeat }
          silentSince = undefined
        }

        if (silentSince === undefined) {
          // The silence clock starts only once the request is known to be on the record.
          if (holder.releaseRequested) {
            silentSince = observedAt
          } else {
            const holderOwner = holder.owner
            const requested = await call((signal) =>
              store.requestRelease({ key: this.key, owner: holderOwner }, { signal })
            )
            if (requested) {
              silentSince = now()
              this.locker.count('kick_sent')
            }
            // Otherwise another waiter set it or the holder changed: the next attempt sees which.
          }
          this.locker.nudge(this.key)
        } else if (observedAt - silentSince >= config.takeoverAfterMs) {
          const takeoverAt = now()
          const { owner: seenOwner, heartbeat: seenHeartbeat } = seen
          let tookOver: boolean
          try {
            tookOver = await call((signal) =>
              store.takeover(
                {
                  key: this.key,
                  owner: this.owner,
                  tenant: this.context.tenantId,
                  seenOwner,
                  seenHeartbeat,
                },
                { signal }
              )
            )
          } catch (e) {
            this.writeOutcomeUnknown = true
            throw e
          }

          if (tookOver) {
            this.locker.count('takeover')
            logLock('warning', 'took over a lock whose holder stopped answering', this.describe())
            return this.hold(takeoverAt)
          }

          // The holder answered or released in the meantime: observe again. A retried write
          // whose first attempt was applied reports the same, so the record may be ours.
          this.writeOutcomeUnknown = true
          seen = undefined
          silentSince = undefined
          continue
        }
      }

      retryAtOnce = true
      const pause = config.pollMs * (0.75 + config.random() * 0.5)
      await sleep(Math.min(pause, Math.max(0, deadline - now())), stopSignal)
    }
  }

  private hold(proofAt: number): void {
    this.state = 'held'
    this.lastProofAt = proofAt
    this.ttlRefreshedAt = proofAt
    this.locker.register(this.key, this)
    this.scheduleTick(proofAt + this.locker.config.tickMs)
    this.armFence()
  }

  private scheduleTick(at: number): void {
    if (this.state !== 'held' || this.lost) {
      return
    }

    clearTimeout(this.tickTimer)
    this.tickTimer = setTimeout(
      () => {
        this.tickTimer = undefined
        void this.runTick()
      },
      Math.max(0, at - now())
    )
    this.tickTimer.unref?.()
  }

  private runTick(): Promise<void> {
    if (this.ticking) {
      return this.ticking
    }

    const startedAt = now()
    this.ticking = this.tick(startedAt).finally(() => {
      this.ticking = undefined
      this.scheduleTick(startedAt + this.locker.config.tickMs)
    })
    return this.ticking
  }

  private async tick(startedAt: number): Promise<void> {
    const { store, config } = this.locker
    const call = <T>(fn: (signal: AbortSignal) => Promise<T>) =>
      callStore(config.tickTimeoutMs, undefined, fn)

    try {
      if (!this.challenged) {
        const record = await call((signal) => store.read(this.key, { signal }))
        if (this.state !== 'held') {
          return
        }
        if (record?.owner !== this.owner) {
          return this.onLost(record !== undefined)
        }

        if (!record.releaseRequested) {
          this.proved(startedAt)

          if (startedAt - this.ttlRefreshedAt >= config.ttlRefreshMs) {
            const refreshed = await call((signal) =>
              store.refreshTtl({ key: this.key, owner: this.owner }, { signal })
            )
            if (this.state !== 'held') {
              return
            }
            if (refreshed !== 'applied') {
              return this.onLost(refreshed === 'not-owner')
            }
            this.ttlRefreshedAt = startedAt
          }
          return
        }

        // A request is waiting: finish up, and answer on this and every later tick.
        // This read is not a proof. The waiter counts the silence from its request and
        // sees answers only, so from here on only an answer may push the fence forward.
        this.challenged = true
        this.locker.count('kick_received')
        this.requestCancel()
      }

      const answeredAt = now()
      const answer = await call((signal) =>
        store.heartbeat({ key: this.key, owner: this.owner }, { signal })
      )
      if (this.state !== 'held') {
        return
      }
      if (answer !== 'applied') {
        return this.onLost(answer === 'not-owner')
      }
      this.proved(answeredAt)
    } catch {
      // The fence timer decides when missed ticks become an abort.
      if (this.state === 'held') {
        this.locker.count('tick_failure')
      }
    }
  }

  private proved(at: number): void {
    this.lastProofAt = at
    if (!this.aborted) {
      this.armFence()
    }
  }

  private armFence(): void {
    clearTimeout(this.fenceTimer)
    this.fenceTimer = setTimeout(
      () => {
        this.fenceTimer = undefined
        this.onUnproven()
      },
      Math.max(0, this.lastProofAt + this.locker.config.selfFenceMs - now())
    )
    this.fenceTimer.unref?.()
  }

  /** No proof for `selfFenceMs`: stop writing. Ticks go on, to answer while the request drains. */
  private onUnproven(): void {
    if (this.state !== 'held' || this.lost || this.aborted) {
      return
    }

    this.locker.count('self_abort')
    logLock('warning', 'lock could not be verified, aborting its request', this.describe())
    this.abortRequest('TUS upload lock could not be verified')
  }

  /**
   * The record is gone or belongs to someone else while this request is still running.
   * `takenOver`: it was seen in another owner's hands, which is an overrun for certain. A
   * record that is merely gone may also have been deleted from outside.
   */
  private onLost(takenOver: boolean): void {
    this.lost = true
    this.stopTimers()
    this.locker.count('lost')
    if (takenOver) {
      this.locker.count('overrun')
    }
    logLock(
      'error',
      takenOver
        ? 'lock was taken over before its request finished'
        : 'lock record disappeared while its request was still running',
      this.describe()
    )
    this.abortRequest('TUS upload lock was lost')
  }

  private abortRequest(message: string): void {
    if (this.aborted) {
      return
    }

    this.aborted = true
    clearTimeout(this.fenceTimer)
    this.fenceTimer = undefined
    this.requestCancel()

    try {
      this.context.abort?.(ERRORS.TusError(message, 503))
    } catch (e) {
      logLock('error', 'failed to abort the request of an unverified lock', this.describe(), e)
    }
  }

  private requestCancel(): void {
    if (this.cancelRequested) {
      return
    }

    this.cancelRequested = true
    try {
      this.cancelReq?.()
    } catch (e) {
      logLock('error', 'failed to cancel the request of a lock', this.describe(), e)
    }
  }

  private stopTimers(): void {
    clearTimeout(this.tickTimer)
    clearTimeout(this.fenceTimer)
    this.tickTimer = undefined
    this.fenceTimer = undefined
  }

  private describe() {
    return { key: this.key, owner: this.owner, id: this.id, tenantId: this.context.tenantId }
  }
}

function validateConfig(config: DynamoLockerConfig): void {
  const durations = [
    'tickMs',
    'selfFenceMs',
    'takeoverAfterMs',
    'acquireTimeoutMs',
    'pollMs',
    'tickTimeoutMs',
    'callTimeoutMs',
    'ttlRefreshMs',
    'releaseRetryDelayMs',
  ] as const

  for (const name of durations) {
    if (!Number.isSafeInteger(config[name]) || config[name] <= 0) {
      throw new Error(`TUS lock ${name} must be a positive integer`)
    }
  }
  if (!Number.isSafeInteger(config.releaseRetries) || config.releaseRetries < 0) {
    throw new Error('TUS lock releaseRetries must be a non-negative integer')
  }

  if (config.tickTimeoutMs > config.tickMs) {
    throw new Error('TUS lock tickTimeoutMs must not exceed tickMs')
  }
  // More than one tick must fit before the holder gives up on itself.
  if (config.selfFenceMs < 2 * config.tickMs) {
    throw new Error('TUS lock selfFenceMs must be at least twice tickMs')
  }
  // A cut-off holder drains between its own abort and a takeover. That room is
  // `takeoverAfterMs - selfFenceMs`, and it must be at least as long as the fence itself.
  if (config.takeoverAfterMs < 2 * config.selfFenceMs) {
    throw new Error('TUS lock takeoverAfterMs must be at least twice selfFenceMs')
  }
  // The silence clock is local to one waiting request, so that request must outlast it.
  if (config.acquireTimeoutMs < config.takeoverAfterMs + 2 * config.pollMs) {
    throw new Error('TUS lock acquireTimeoutMs must exceed takeoverAfterMs by two polls')
  }
}

function dropUndefined<T extends object>(value: T): Partial<T> {
  const result: Partial<T> = {}
  for (const key of Object.keys(value) as (keyof T)[]) {
    if (value[key] !== undefined) {
      result[key] = value[key]
    }
  }
  return result
}

function now(): number {
  return performance.now()
}

/** Resolves after `ms`, or as soon as `signal` aborts. */
function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal?.aborted) {
      return resolve()
    }

    const done = () => {
      clearTimeout(timer)
      signal?.removeEventListener('abort', done)
      resolve()
    }
    const timer = setTimeout(done, ms)
    signal?.addEventListener('abort', done, { once: true })
  })
}

class StoreCallTimeoutError extends Error {}

/**
 * Runs one store call with a deadline. Rejects when the deadline passes or `stopSignal`
 * aborts, whether or not the store honours the signal it is given.
 */
async function callStore<T>(
  timeoutMs: number,
  stopSignal: AbortSignal | undefined,
  fn: (signal: AbortSignal) => Promise<T>
): Promise<T> {
  const controller = new AbortController()
  const onStop = () => controller.abort(new Error('lock store call aborted'))
  const timer = setTimeout(
    () => controller.abort(new StoreCallTimeoutError(`lock store call exceeded ${timeoutMs}ms`)),
    timeoutMs
  )

  if (stopSignal?.aborted) {
    onStop()
  } else {
    stopSignal?.addEventListener('abort', onStop, { once: true })
  }

  try {
    return await new Promise<T>((resolve, reject) => {
      if (controller.signal.aborted) {
        return reject(controller.signal.reason)
      }
      controller.signal.addEventListener('abort', () => reject(controller.signal.reason), {
        once: true,
      })
      fn(controller.signal).then(resolve, reject)
    })
  } finally {
    clearTimeout(timer)
    stopSignal?.removeEventListener('abort', onStop)
  }
}

function logLock(
  level: 'warning' | 'error',
  message: string,
  lock: { key: string; id: string; tenantId?: string },
  error?: unknown
): void {
  logSchema[level](logger, `[TUS lock] ${message}`, {
    type: 'tusLock',
    tenantId: lock.tenantId,
    error,
    metadata: JSON.stringify({ uploadId: lock.id, lockKey: lock.key }),
  })
}
