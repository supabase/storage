import { createHash, randomUUID } from 'node:crypto'
import { ERRORS } from '@internal/errors'
import {
  type Collection,
  collection,
  type Row,
  type Stored,
  t,
  type Version,
} from '@internal/metastore'
import { pg } from '@internal/metastore/adapters/postgres'
import { logger, logSchema } from '@internal/monitoring'
import {
  type TusLockEvent,
  tusLockAcquireDuration,
  tusLockEvents,
} from '@internal/monitoring/metrics'
import type { Lock, Locker, RequestRelease } from '@tus/server'

export const DEFAULT_TUS_LOCKS_TABLE = 'storage-tus-locks'

/**
 * The lock records of the TUS upload locker, one row per upload id.
 *
 * `ttl` is epoch seconds and exists for garbage collection only: DynamoDB deletes rows past
 * it, nothing reads it to decide who holds a lock. That is why it is a plain column and
 * not the collection's expiry column, which would make readers compare it to their clock.
 */
export function tusLocksCollection(table: string = DEFAULT_TUS_LOCKS_TABLE) {
  return collection({
    table,
    columns: {
      /** Hash of the upload id. */
      id: t.string().column('pk'),
      /** Token of the acquisition that holds the lock. */
      owner: t.string(),
      /** Set by a waiting request to ask the holder to finish. Stays until the row is replaced. */
      releaseRequestedAt: t.number().optional().adapterType(pg.bigint()),
      /** For debugging. */
      tenant: t.string().optional(),
      ttl: t.number().adapterType(pg.bigint()),
    },
    key: ['id'],
  })
}

export type TusLocksCollection = ReturnType<typeof tusLocksCollection>
export type TusLockRow = Row<TusLocksCollection>
type LockRecord = Stored<TusLockRow>

export interface MetastoreLockerOptions {
  /** The lock collection of a metastore, on any adapter. */
  locks: Collection<TusLocksCollection>
  /** Called once by `close()`, after the last release: closes what `locks` runs on. */
  close?: () => void | Promise<void>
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
  /** How far ahead `ttl` is set on every write of the holder. Garbage collection only. */
  ttlMs?: number
  /** Holder: how often it pushes the record's garbage-collection deadline forward. */
  ttlRefreshMs?: number
  /** Background attempts to delete a record whose release failed. */
  releaseRetries?: number
  /** Pause before the first background attempt; doubles on each one. */
  releaseRetryDelayMs?: number
  /** Jitter source in [0, 1). */
  random?: () => number
}

export const METASTORE_LOCKER_DEFAULTS = {
  tickMs: 1000,
  selfFenceMs: 3000,
  takeoverAfterMs: 10_000,
  acquireTimeoutMs: 12_000,
  pollMs: 250,
  callTimeoutMs: 2000,
  ttlMs: 24 * 60 * 60 * 1000,
  ttlRefreshMs: 6 * 60 * 60 * 1000,
  releaseRetries: 3,
  releaseRetryDelayMs: 200,
} as const

type MetastoreLockerConfig = Required<Omit<MetastoreLockerOptions, 'locks' | 'close'>>

/**
 * A write on a record we own is refused when its version moved under us. Only a waiting
 * request's release request or a write of our own still in flight can do that, so a few
 * attempts always suffice.
 */
const OWNER_WRITE_ATTEMPTS = 4

/**
 * Outcome of a write that only the owner may make.
 * - `missing`: there was no record.
 * - `not-owner`: the record belongs to another owner and was left untouched.
 */
type OwnerWriteResult = { status: 'applied'; record: LockRecord } | 'missing' | 'not-owner'

/**
 * - `released`: the record was held by the owner and is now gone.
 * - `missing`: there was no record.
 * - `not-owner`: the record belongs to another owner and was left untouched.
 */
type ReleaseResult = 'released' | 'missing' | 'not-owner'

/** What the locker needs from the request that asks for a lock. */
export interface LockRequestContext {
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
 * Per-upload lock for TUS requests on a metastore collection (`tusLocksCollection`), so on
 * DynamoDB or Postgres alike.
 *
 * One record per upload id. The locker uses three calls only: create the record when it is
 * absent, replace or delete it when its version is the one last seen, and read it. The
 * version changes on every write, so "the version I saw is still there" means nobody
 * touched the record in between, whoever they are.
 *
 * A lock changes hands in two ways only:
 * - release: the holder deletes its record in `unlock()`, which the TUS server calls after
 *   the store call of that request has settled;
 * - takeover: a waiting request asked the holder to finish and the record did not change
 *   for `takeoverAfterMs`.
 *
 * A holder that can reach the store answers every release request by rewriting its record
 * on each tick until it has released, so it is never taken over. A holder that cannot prove
 * its lock for `selfFenceMs` aborts its own request, which leaves
 * `takeoverAfterMs - selfFenceMs` for its writes to drain before anyone else can hold the
 * lock. Nothing compares clocks across processes and nothing expires by time.
 *
 * One instance serves every request of the process: it tells a holder in the same process
 * about a waiting request without a round trip, and finishes failed releases in the
 * background.
 */
export class MetastoreLocker implements Locker {
  readonly locks: Collection<TusLocksCollection>
  readonly config: MetastoreLockerConfig

  private readonly held = new Map<string, MetastoreLock>()
  private readonly pendingReleases = new Set<Promise<void>>()
  private readonly closing = new AbortController()

  private readonly onClose?: () => void | Promise<void>

  constructor(options: MetastoreLockerOptions) {
    const { locks, close, ...overrides } = options
    const tickMs = overrides.tickMs ?? METASTORE_LOCKER_DEFAULTS.tickMs

    this.locks = locks
    this.onClose = close
    this.config = {
      ...METASTORE_LOCKER_DEFAULTS,
      tickTimeoutMs: Math.max(1, Math.min(700, Math.floor(tickMs * 0.7))),
      random: Math.random,
      ...dropUndefined(overrides),
    }

    validateConfig(this.config)
  }

  /** A locker bound to one request. */
  forRequest(context: LockRequestContext): Locker {
    return { newLock: (id: string) => new MetastoreLock(this, id, context) }
  }

  newLock(id: string): Lock {
    return new MetastoreLock(this, id, {})
  }

  get closed(): boolean {
    return this.closing.signal.aborted
  }

  /** Locks currently held by requests of this process. */
  get heldCount(): number {
    return this.held.size
  }

  /**
   * Rejects new acquisitions, finishes the releases still being retried and closes what
   * the lock collection runs on. Locks of requests that are still running are left alone: releasing one while
   * its request may still write would hand the upload to a second writer.
   */
  async close(): Promise<void> {
    if (this.closed) {
      return
    }

    this.closing.abort()
    await Promise.allSettled([...this.pendingReleases])
    await this.onClose?.()
  }

  /** @internal */
  register(key: string, lock: MetastoreLock): void {
    this.held.set(key, lock)
  }

  /** @internal */
  unregister(key: string, lock: MetastoreLock): void {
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
          // The version this process last saw may be stale by now: read it again.
          this.release(lock.key, lock.owner, undefined, signal)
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

  /** @internal The row of a record this acquisition is about to write. */
  newRow(lock: { key: string; owner: string; tenantId?: string }): TusLockRow {
    return {
      id: lock.key,
      owner: lock.owner,
      ...(lock.tenantId !== undefined ? { tenant: lock.tenantId } : {}),
      ttl: this.ttl(),
    }
  }

  /** @internal Epoch seconds, `ttlMs` from now. */
  ttl(): number {
    return Math.ceil((Date.now() + this.config.ttlMs) / 1000)
  }

  /**
   * @internal Rewrites the record of `owner`, starting from `known` when given. Every
   * applied write gives the record a new version, which is what a waiting request watches
   * for, and pushes `ttl` forward.
   */
  async ownerWrite(
    key: string,
    owner: string,
    known: LockRecord | undefined,
    signal: AbortSignal
  ): Promise<OwnerWriteResult> {
    let record = known

    for (let attempt = 0; attempt < OWNER_WRITE_ATTEMPTS; attempt++) {
      record ??= await this.locks.get({ id: key }, { consistent: true, signal })
      if (!record) {
        return 'missing'
      }
      if (record.row.owner !== owner) {
        return 'not-owner'
      }

      const row = { ...record.row, ttl: this.ttl() }
      const result = await this.locks.put(row, { expect: { version: record.version }, signal })
      if (result.ok) {
        return { status: 'applied', record: { row, version: result.version } }
      }
      // Refused: the record is gone, someone else's, or still ours under a newer version.
      if (!result.current) {
        return 'missing'
      }
      record = result.current
    }

    throw new Error('TUS lock record kept changing under its owner')
  }

  /**
   * @internal Deletes the record when `owner` holds it, starting from `version` when
   * known. The delete is conditional on the version, so it can never remove a record that
   * someone else wrote in the meantime.
   */
  async release(
    key: string,
    owner: string,
    version: Version | undefined,
    signal: AbortSignal
  ): Promise<ReleaseResult> {
    let expected = version

    for (let attempt = 0; attempt < OWNER_WRITE_ATTEMPTS; attempt++) {
      if (expected === undefined) {
        const record = await this.locks.get({ id: key }, { consistent: true, signal })
        if (!record) {
          return 'missing'
        }
        if (record.row.owner !== owner) {
          return 'not-owner'
        }
        expected = record.version
      }

      const result = await this.locks.delete({ id: key }, { expect: { version: expected }, signal })
      if (result.ok) {
        return 'released'
      }
      if (!result.current) {
        return 'missing'
      }
      if (result.current.row.owner !== owner) {
        return 'not-owner'
      }
      expected = result.current.version
    }

    throw new Error('TUS lock record kept changing under its owner')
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

export class MetastoreLock implements Lock {
  /** Fixed-size record key: upload ids embed object names of up to ~1 KB. */
  readonly key: string
  /** Identifies this acquisition. */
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
  /** The record as this holder last read or wrote it. Its version conditions the next write. */
  private record?: LockRecord
  private tickTimer?: NodeJS.Timeout
  private fenceTimer?: NodeJS.Timeout
  private ticking?: Promise<void>

  constructor(
    private readonly locker: MetastoreLocker,
    private readonly id: string,
    private readonly context: LockRequestContext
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

    const { config } = this.locker
    // No takeover is possible sooner than `takeoverAfterMs` after the last proof. Another
    // owner found before that point got the lock after this request had finished: a retried
    // delete whose first attempt was applied sees exactly that.
    const takeoverMayPrecedeUnlock = now() - this.lastProofAt >= config.takeoverAfterMs
    try {
      const result = await callStore(config.callTimeoutMs, undefined, (signal) =>
        this.locker.release(this.key, this.owner, this.record?.version, signal)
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
    const { locks, config } = this.locker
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

    // The version the record had when last observed, and since when it is known to carry
    // an unanswered release request under that version. Every write gives the record a new
    // version, so an unchanged version means the holder wrote nothing: it did not answer,
    // and it did not release. Only local elapsed time is measured.
    let seen: Version | undefined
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

      const row = this.locker.newRow(this.describe())
      let created: Awaited<ReturnType<typeof locks.put>>
      try {
        created = await call((signal) => locks.put(row, { expect: 'absent', signal }))
      } catch (e) {
        this.writeOutcomeUnknown = true
        throw e
      }
      if (created.ok) {
        return this.hold(attemptAt, { row, version: created.version })
      }

      const holder =
        created.current ??
        (await call((signal) => locks.get({ id: this.key }, { consistent: true, signal })))
      if (holder?.row.owner === this.owner) {
        // An earlier write of ours was applied although its answer never arrived.
        return this.hold(attemptAt, holder)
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
        if (seen !== holder.version) {
          // First sight, a new holder, or the holder answered: it is alive.
          seen = holder.version
          silentSince = undefined
        }

        if (silentSince === undefined) {
          // The silence clock starts only once the request is known to be on the record.
          if (holder.row.releaseRequestedAt !== undefined) {
            silentSince = observedAt
          } else {
            const requested = await call((signal) =>
              locks.put(
                { ...holder.row, releaseRequestedAt: Date.now() },
                { expect: { version: holder.version }, signal }
              )
            )
            if (requested.ok) {
              // The request itself gave the record the version to watch from here on.
              seen = requested.version
              silentSince = now()
              this.locker.count('kick_sent')
            }
            // Otherwise the record changed under the request: another waiter asked, or the
            // holder wrote or released. The next attempt sees which.
          }
          this.locker.nudge(this.key)
        } else if (observedAt - silentSince >= config.takeoverAfterMs) {
          const takeoverAt = now()
          const seenVersion = seen
          const takeoverRow = this.locker.newRow(this.describe())
          let takeover: Awaited<ReturnType<typeof locks.put>>
          try {
            takeover = await call((signal) =>
              locks.put(takeoverRow, { expect: { version: seenVersion }, signal })
            )
          } catch (e) {
            this.writeOutcomeUnknown = true
            throw e
          }

          if (takeover.ok || takeover.current?.row.owner === this.owner) {
            // The second case is a write that was applied although its answer never arrived.
            this.locker.count('takeover')
            logLock('warning', 'took over a lock whose holder stopped answering', this.describe())
            return this.hold(
              takeoverAt,
              takeover.ok
                ? { row: takeoverRow, version: takeover.version }
                : (takeover.current as LockRecord)
            )
          }

          // The holder answered or released in the meantime: observe again.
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

  private hold(proofAt: number, record: LockRecord): void {
    this.state = 'held'
    this.record = record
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
    const { locks, config } = this.locker
    const call = <T>(fn: (signal: AbortSignal) => Promise<T>) =>
      callStore(config.tickTimeoutMs, undefined, fn)
    const write = () =>
      call((signal) => this.locker.ownerWrite(this.key, this.owner, this.record, signal))

    try {
      if (!this.challenged) {
        const record = await call((signal) =>
          locks.get({ id: this.key }, { consistent: true, signal })
        )
        if (this.state !== 'held') {
          return
        }
        if (record?.row.owner !== this.owner) {
          return this.onLost(record !== undefined)
        }
        this.record = record

        if (record.row.releaseRequestedAt === undefined) {
          this.proved(startedAt)

          if (startedAt - this.ttlRefreshedAt >= config.ttlRefreshMs) {
            const refreshed = await write()
            if (this.state !== 'held') {
              return
            }
            if (typeof refreshed === 'string') {
              return this.onLost(refreshed === 'not-owner')
            }
            this.record = refreshed.record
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

      // The answer: any write of ours gives the record a new version, which is all the
      // waiter looks at.
      const answeredAt = now()
      const answer = await write()
      if (this.state !== 'held') {
        return
      }
      if (typeof answer === 'string') {
        return this.onLost(answer === 'not-owner')
      }
      this.record = answer.record
      this.ttlRefreshedAt = answeredAt
      this.proved(answeredAt)
    } catch {
      // The fence timer decides when missed ticks become an abort. The version this holder
      // knows may be stale after a write of unknown outcome: the next write finds out, and
      // retries on the version the store reports.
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

function validateConfig(config: MetastoreLockerConfig): void {
  const durations = [
    'tickMs',
    'selfFenceMs',
    'takeoverAfterMs',
    'acquireTimeoutMs',
    'pollMs',
    'tickTimeoutMs',
    'callTimeoutMs',
    'ttlMs',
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

  // A live holder must push the garbage-collection deadline forward well before it passes.
  if (config.ttlMs < 2 * config.ttlRefreshMs) {
    throw new Error('TUS lock ttlMs must be at least twice ttlRefreshMs')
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
