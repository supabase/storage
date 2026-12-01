import { logger, logSchema } from '@internal/monitoring'
import type { BasePayload, StorageJob } from '@internal/queue'
import { getQueue } from '@internal/queue'
import type { RedriveResult, StatsReport, SubscribeOptions } from '@internal/queue/manager'
import { NotSupportedError, QueueHandler } from '@internal/queue/manager'
import { storageEvent } from '../base'
import type { StorageQueues } from '../registry'

/**
 * Replays a queue's dead letters back onto it, paced so the queue's workers are not swamped.
 *
 * The move itself is the queue engine's `redrive` (pg-boss: one transaction per round; SQS:
 * copy, then delete). This job decides how much moves and when. A replay is a chain of jobs:
 * each runs one round, then sends the next with a delay. A round moves at most:
 *
 * - `batchSize` dead letters,
 * - what is left of the replay's `limit` (`remaining`),
 * - and the room left under `maxBacklog`: the queue's messages that are waiting or running
 *   (see {@link outstandingOf}). A queue whose workers have not caught up gets nothing this
 *   round, and the chain waits for it to drain.
 *
 * The chain ends when the replay moved its `limit`, when the dead-letter queue is empty, or at
 * `expiresAt`, whichever comes first.
 *
 * Replayed messages arrive as fresh ones, with their whole retry budget again. One that fails
 * again works through that budget and lands back in the dead-letter queue.
 *
 * What a worker crash can do: the next round is sent before this one is acked, so a crash in
 * between runs this round again (moving up to one more batch) and starts a second chain with
 * the same budget. Both chains still honour `maxBacklog`. A round that runs past its
 * `consumeTimeout`, or is cut off by a shutdown, is handed back and runs again the same way,
 * but it does not send a next round of its own unless that send had already gone out.
 */
export interface ReplayDeadLettersPayload extends BasePayload {
  /** The queue whose dead letters are replayed onto it. */
  queue: string
  /** Dead letters this replay may still move: the requested limit, less what it moved. */
  remaining: number
  /** The most dead letters one round moves. */
  batchSize: number
  /** The pause (ms) between two rounds. */
  delayMs: number
  /** A round moves nothing while the queue has this many messages waiting or running. */
  maxBacklog: number
  /** Dead letters moved by the rounds so far, for the logs. */
  moved: number
  /** Rounds run so far. */
  round: number
  /** Epoch ms after which the replay stops, whatever is left. */
  expiresAt: number
}

export class ReplayDeadLetters extends storageEvent<ReplayDeadLettersPayload>({
  type: 'ReplayDeadLetters',
  // A replay moves messages between queues: it has nothing to run inline.
  allowSync: false,
  // A system job: no tenant gates it.
  disableKeys: () => [],
}) {}

/** The most dead letters one replay moves; run another for more. Also the highest
 * `maxBacklog`: the round reads the queue's gauges capped there (see `engineTarget`). */
export const REPLAY_MAX_LIMIT = 100_000
/** The most dead letters one round moves. */
export const REPLAY_MAX_BATCH_SIZE = 1_000
/** What a replay runs with when the caller does not say: 100 every 5 seconds (20 a second),
 * paused while the queue has 1,000 or more waiting or running, for at most an hour. */
export const REPLAY_DEFAULTS = {
  batchSize: 100,
  delaySeconds: 5,
  maxBacklog: 1_000,
  maxMinutes: 60,
} as const

/** The pause before the next round when the queue was too busy for this one. */
const THROTTLED_DELAY_MS = 15_000
/** The pause before the next round when this one moved nothing but dead letters remain
 * (held by someone else, or not yet visible again). */
const IDLE_DELAY_MS = 30_000
/** The longest pause the next round can be sent with (the SQS delay limit). */
const MAX_DELAY_MS = 15 * 60_000

/** What a round reads and moves. A seam, so the round can be tested without an engine. */
export interface ReplayTarget {
  /** Messages on `queue` waiting or running, or `undefined` when the engine cannot tell.
   * Counting may stop at `cap`: all a round needs to know is whether it is reached. */
  outstanding(queue: string, cap: number): Promise<number | undefined>
  /** Move up to `limit` of `queue`'s dead letters back onto it. */
  redrive(queue: string, limit: number, signal: AbortSignal): Promise<RedriveResult>
}

export interface ReplayRoundResult {
  /** Dead letters this round moved. */
  readonly moved: number
  /** The queue had no room under `maxBacklog`, so nothing was moved. */
  readonly throttled: boolean
  /** Whether the dead-letter queue may still hold messages. */
  readonly deadLettersLeft: boolean
  /** The queue's messages waiting or running when the round started, when known. */
  readonly outstanding: number | undefined
  /** What ended the redrive early, after it moved `moved` dead letters. */
  readonly failure?: unknown
}

/** One round: measure the queue, then move what fits. */
export async function replayRound(
  payload: Pick<ReplayDeadLettersPayload, 'queue' | 'remaining' | 'batchSize' | 'maxBacklog'>,
  target: ReplayTarget,
  signal: AbortSignal
): Promise<ReplayRoundResult> {
  const outstanding = await target.outstanding(payload.queue, payload.maxBacklog)
  const room = outstanding === undefined ? payload.batchSize : payload.maxBacklog - outstanding
  const limit = Math.min(payload.batchSize, payload.remaining, room)
  if (limit <= 0) {
    return { moved: 0, throttled: true, deadLettersLeft: true, outstanding }
  }
  const result = await target.redrive(payload.queue, limit, signal)
  return {
    moved: result.moved,
    throttled: false,
    deadLettersLeft: result.remaining,
    outstanding,
    ...(result.failure !== undefined ? { failure: result.failure } : {}),
  }
}

/** The pause before the next round, or `undefined` when the replay is over. */
export function nextReplayRoundDelay(
  payload: Pick<ReplayDeadLettersPayload, 'remaining' | 'delayMs' | 'expiresAt'>,
  round: ReplayRoundResult,
  now: number
): number | undefined {
  if (payload.remaining - round.moved <= 0 || !round.deadLettersLeft || now >= payload.expiresAt) {
    return undefined
  }
  const wait = round.throttled
    ? Math.max(payload.delayMs, THROTTLED_DELAY_MS)
    : round.moved === 0
      ? Math.max(payload.delayMs, IDLE_DELAY_MS)
      : payload.delayMs
  return Math.min(MAX_DELAY_MS, Math.max(0, wait))
}

/**
 * The messages a queue has waiting or running: what its workers still have to get through
 * now. Retries parked for later are left out, since they are not deliverable yet, so a queue
 * with a long-backoff retry pile still takes a replay.
 *
 * Where the engine reports parked retries apart (pg-boss), that is the backlog, the deliveries
 * in flight and the retries that are due. Where it does not (SQS), a parked retry is a message
 * held out of sight exactly like one a worker is running, so in-flight cannot be told apart
 * from parked: only the backlog counts there.
 */
export const outstandingOf = (report: StatsReport, queue: string): number | undefined => {
  const row = report.queues.find((stats) => stats.queue === queue)
  if (row === undefined) return 0
  if (row.backlog === undefined) return undefined
  if (row.retryParked === undefined) return row.backlog.count
  return row.backlog.count + (row.inFlight?.count ?? 0) + row.retryParked.due.count
}

/** The running storage queue as a replay target. */
const engineTarget = (): ReplayTarget => {
  const queue = getQueue<StorageQueues>()
  return {
    async outstanding(name, cap) {
      try {
        // Capped at maxBacklog: a gauge that stops there already says the queue is full, and
        // the read scans no more than that. Fresh: a cached report can predate this replay's
        // last round (or another replay's) and count none of what it moved.
        return outstandingOf(
          await queue.stats({ queues: [name], countCap: cap, fresh: true }),
          name
        )
      } catch (error) {
        if (error instanceof NotSupportedError) return undefined
        throw error
      }
    },
    redrive: (name, limit, signal) =>
      // The admin route only schedules declared queues; the manager checks it again.
      queue.redrive(name as keyof StorageQueues & string, { limit, signal }),
  }
}

export class ReplayDeadLettersHandler extends QueueHandler(ReplayDeadLetters) {
  override readonly options: SubscribeOptions = {
    // One round is one redrive of at most a thousand messages: seconds.
    consumeTimeout: 120_000,
  }

  async handle(ctx: StorageJob<ReplayDeadLettersPayload>): Promise<void> {
    const { data } = ctx.message
    const label = `[ReplayDeadLetters] ${data.queue}, round ${data.round}`
    // A round can run after the deadline (sent with a delay, retried, or replayed from the
    // replay queue's own dead letters): it moves nothing then.
    if (Date.now() >= data.expiresAt) {
      logSchema.info(logger, `${label}: replay reached its time limit after ${data.moved}`, {
        type: 'queue',
        sbReqId: data.sbReqId,
        metadata: JSON.stringify({ queue: data.queue, round: data.round, movedTotal: data.moved }),
      })
      return
    }
    const round = await replayRound(data, engineTarget(), ctx.signal)
    const moved = data.moved + round.moved
    const delayMs = nextReplayRoundDelay(data, round, Date.now())
    const metadata = JSON.stringify({
      queue: data.queue,
      round: data.round,
      moved: round.moved,
      movedTotal: moved,
      outstanding: round.outstanding,
      throttled: round.throttled,
    })

    // Past its consumeTimeout, or cut off by a shutdown, this delivery has already been handed
    // back and the round will run again: say so rather than what comes next, and send no next
    // round, which would start a second chain.
    if (ctx.signal.aborted) {
      logSchema.warning(logger, `${label}: cut off after moving ${round.moved}; it runs again`, {
        type: 'queue',
        sbReqId: data.sbReqId,
        metadata,
      })
      ctx.signal.throwIfAborted()
    }
    if (round.failure !== undefined) {
      logSchema.warning(
        logger,
        `${label}: the redrive failed after moving ${round.moved}; the next round carries on`,
        { type: 'queue', sbReqId: data.sbReqId, error: round.failure, metadata }
      )
    }

    if (delayMs === undefined) {
      const why =
        data.remaining - round.moved <= 0
          ? 'reached its limit'
          : !round.deadLettersLeft
            ? 'emptied the dead-letter queue'
            : 'reached its time limit'
      logSchema.info(logger, `${label}: moved ${round.moved}; replay ${why} after ${moved}`, {
        type: 'queue',
        sbReqId: data.sbReqId,
        metadata,
      })
      return
    }

    logSchema.info(
      logger,
      round.throttled
        ? `${label}: ${data.queue} has ${round.outstanding} waiting or running (max ${data.maxBacklog}); waiting`
        : `${label}: moved ${round.moved} (${moved} so far)`,
      { type: 'queue', sbReqId: data.sbReqId, metadata }
    )

    // Sent before this job is acked: if the worker dies first, this job runs again and the
    // replay carries on from there.
    const next = new ReplayDeadLetters(
      { ...data, remaining: data.remaining - round.moved, moved, round: data.round + 1 },
      delayMs > 0 ? { delayMs } : undefined
    )
    await getQueue<StorageQueues>().produce(next as never, { signal: ctx.signal })
  }
}
