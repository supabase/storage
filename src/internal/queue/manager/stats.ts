import { NotSupportedError, type ProducerAdapter } from './adapter'

/**
 * Sampled gauges, read on the caller's cadence (a Prometheus collector, a health endpoint).
 * Point-in-time and momentarily stale by nature; rate-shaped numbers derive from
 * `QueueEvents`/middleware on the caller's side.
 */
export interface StatsQuery {
  /** Narrow the report to these queues; omitted means every queue in the backend. */
  readonly queues?: readonly string[]
  /** Cap on every {@link BoundedCount} read (default {@link DEFAULT_STATS_COUNT_CAP}): counts
   * are exact up to it and saturate at it, bounding the scan cost under a deep backlog. */
  readonly countCap?: number
  /**
   * Read the backend now, for a caller that acts on the numbers (a pacer measuring the room
   * its own last move left). The read skips the cached report and any identical read already
   * in flight, and replaces neither: it is the caller's own.
   */
  readonly fresh?: boolean
  /** Also count {@link QueueStats.redriveConflicts}. Off by default: on pg-boss it is one more
   * read per queue, over the queue's rows. */
  readonly redriveConflicts?: boolean
}

export const DEFAULT_STATS_COUNT_CAP = 250_000

/** A count read with bounded cost: exact up to the query's cap, saturating at it. */
export interface BoundedCount {
  readonly count: number
  /** True when the read hit the cap: the true number is at least `count`. */
  readonly saturated: boolean
}

/**
 * One queue's gauges. Every gauge is optional: `undefined` means this engine cannot compute
 * it, never 0. A dead-letter target is a queue, so its depth is that queue's `backlog`.
 */
export interface QueueStats {
  readonly queue: string
  /** Undelivered messages. May be engine-approximate. */
  readonly backlog?: BoundedCount
  /** Delivered but unsettled. */
  readonly inFlight?: BoundedCount
  /** Parked awaiting a retry slot: everything parked / the subset due now. */
  readonly retryParked?: { readonly total: BoundedCount; readonly due: BoundedCount }
  /** Age (ms at sample time) of the oldest undelivered message; `0` when nothing is waiting. */
  readonly oldestBacklogAgeMs?: number
  /**
   * Dead letters a redrive could not move: the target already held a job they conflict with
   * (on pg-boss, an `exclusive`, `singleton` or `stately` queue holding a job with the same
   * singleton key). They stay in the dead-letter queue, failed, out of its `backlog`, and no
   * redrive takes them again. Read only when the query asks for it; absent on an engine that
   * never refuses a redriven message.
   */
  readonly redriveConflicts?: BoundedCount
}

export interface StatsReport {
  readonly queues: readonly QueueStats[]
}

/** Default TTL (ms) of the manager's cached stats report. */
export const DEFAULT_STATS_TTL_MS = 5_000

/**
 * Wrap an adapter's raw `stats` so a hot caller can never hammer the backend: concurrent
 * calls with the same query coalesce onto one round trip, and the most recent settled report
 * is reused for `ttlMs` (`0` disables the reuse). A rejected round trip is never cached.
 * An adapter without stats yields an accessor that rejects with {@link NotSupportedError}.
 */
export function createStatsAccessor(
  adapter: Pick<ProducerAdapter, 'stats'>,
  ttlMs: number = DEFAULT_STATS_TTL_MS
): (query?: StatsQuery) => Promise<StatsReport> {
  const raw = adapter.stats?.bind(adapter)
  if (raw === undefined) {
    return () => Promise.reject(new NotSupportedError('stats'))
  }

  const inFlight = new Map<string, Promise<StatsReport>>()
  let memoKey: string | undefined
  let memo: Promise<StatsReport> | undefined
  let memoAt = 0

  const keyOf = (query?: StatsQuery): string =>
    JSON.stringify([
      query?.countCap ?? null,
      query?.queues ?? null,
      query?.redriveConflicts === true,
    ])

  return (query?: StatsQuery): Promise<StatsReport> => {
    const cap = query?.countCap
    if (cap !== undefined && !(Number.isSafeInteger(cap) && cap > 0)) {
      return Promise.reject(
        new RangeError(`queue: stats countCap must be a positive integer, got ${String(cap)}`)
      )
    }
    if (query?.fresh === true) return raw(query)
    const key = keyOf(query)
    const running = inFlight.get(key)
    if (running !== undefined) return running
    if (memo !== undefined && memoKey === key && ttlMs > 0 && Date.now() < memoAt + ttlMs) {
      return memo
    }
    const run = raw(query)
    inFlight.set(key, run)
    run.then(
      () => {
        inFlight.delete(key)
        memoKey = key
        memo = run
        memoAt = Date.now()
      },
      () => {
        inFlight.delete(key)
      }
    )
    return run
  }
}
