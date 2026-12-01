import { NotSupportedError, type RedriveResult, type StatsReport } from '@internal/queue/manager'
import { vi } from 'vitest'

// The move itself is the engine's redrive, held to the adapter conformance suite; only the
// pacing is checked here, so the queue and database graph stays out.
const queue = {
  stats: vi.fn<(query?: unknown) => Promise<StatsReport>>(),
  redrive: vi.fn<(name: string, options: { limit: number }) => Promise<RedriveResult>>(),
  produce: vi.fn<(message: unknown, options?: { signal?: AbortSignal }) => Promise<void>>(),
}
vi.mock('@internal/queue', () => ({ getQueue: () => queue }))
const log = vi.hoisted(() => ({ info: vi.fn(), warning: vi.fn() }))
vi.mock('@internal/monitoring', () => ({ logger: {}, logSchema: log }))
vi.mock('../base', () => ({
  storageEvent: (opts: { type: string }) =>
    class {
      static readonly eventType = opts.type
      constructor(
        readonly data: unknown,
        readonly init?: { delayMs?: number }
      ) {}
    },
}))

import {
  nextReplayRoundDelay,
  outstandingOf,
  ReplayDeadLettersHandler,
  type ReplayDeadLettersPayload,
  type ReplayTarget,
  replayRound,
} from './replay-dead-letters'

const signal = new AbortController().signal

const payload = (overrides: Partial<ReplayDeadLettersPayload> = {}): ReplayDeadLettersPayload => ({
  tenant: { ref: 'SYSTEM_TENANT', host: '' },
  queue: 'webhooks',
  remaining: 1_000,
  batchSize: 100,
  delayMs: 5_000,
  maxBacklog: 500,
  moved: 0,
  round: 0,
  expiresAt: 1_000_000,
  ...overrides,
})

/** A target with `outstanding` messages on the queue and `deadLetters` in its dead-letter
 * queue. */
const target = (outstanding: number | undefined, deadLetters: number) => {
  const redrive = vi.fn<ReplayTarget['redrive']>(async (_queue, limit) => {
    const moved = Math.min(limit, deadLetters)
    deadLetters -= moved
    return { moved, remaining: deadLetters > 0 }
  })
  return {
    outstanding: vi.fn<ReplayTarget['outstanding']>(async () => outstanding),
    redrive,
  }
}

const stats = (
  queue: string,
  backlog: number,
  inFlight: number,
  due = 0,
  parked = 0
): StatsReport => ({
  queues: [
    {
      queue,
      backlog: { count: backlog, saturated: false },
      inFlight: { count: inFlight, saturated: false },
      retryParked: {
        total: { count: parked, saturated: false },
        due: { count: due, saturated: false },
      },
    },
  ],
})

describe('replayRound', () => {
  it('moves a batch when the queue has room for it', async () => {
    const t = target(0, 5_000)
    expect(await replayRound(payload(), t, signal)).toEqual({
      moved: 100,
      throttled: false,
      deadLettersLeft: true,
      outstanding: 0,
    })
    expect(t.redrive).toHaveBeenCalledWith('webhooks', 100, signal)
    // The queue is measured no further than maxBacklog.
    expect(t.outstanding).toHaveBeenCalledWith('webhooks', 500)
  })

  it('moves no more than the room left under maxBacklog, nor than the limit left', async () => {
    const busy = target(450, 5_000)
    await replayRound(payload(), busy, signal)
    expect(busy.redrive).toHaveBeenCalledWith('webhooks', 50, signal)

    const nearlyDone = target(0, 5_000)
    await replayRound(payload({ remaining: 7 }), nearlyDone, signal)
    expect(nearlyDone.redrive).toHaveBeenCalledWith('webhooks', 7, signal)
  })

  it('moves nothing while the queue is at or over maxBacklog', async () => {
    for (const outstanding of [500, 10_000]) {
      const t = target(outstanding, 5_000)
      expect(await replayRound(payload(), t, signal)).toEqual({
        moved: 0,
        throttled: true,
        deadLettersLeft: true,
        outstanding,
      })
      expect(t.redrive).not.toHaveBeenCalled()
    }
  })

  it('paces by batch alone when the engine cannot measure the queue', async () => {
    const t = target(undefined, 5_000)
    await replayRound(payload(), t, signal)
    expect(t.redrive).toHaveBeenCalledWith('webhooks', 100, signal)
  })
})

describe('nextReplayRoundDelay', () => {
  const round = (moved: number, deadLettersLeft = true, throttled = false) => ({
    moved,
    throttled,
    deadLettersLeft,
    outstanding: 0,
  })

  it('paces a replay that is moving messages at its configured delay', () => {
    expect(nextReplayRoundDelay(payload(), round(100), 0)).toBe(5_000)
    expect(nextReplayRoundDelay(payload({ delayMs: 0 }), round(100), 0)).toBe(0)
  })

  it('waits longer while the queue is too busy, or nothing could be taken', () => {
    expect(nextReplayRoundDelay(payload(), round(0, true, true), 0)).toBe(15_000)
    expect(nextReplayRoundDelay(payload(), round(0), 0)).toBe(30_000)
    expect(nextReplayRoundDelay(payload({ delayMs: 60_000 }), round(0, true, true), 0)).toBe(60_000)
  })

  it('never waits longer than a message can be delayed', () => {
    expect(nextReplayRoundDelay(payload({ delayMs: 3_600_000 }), round(1), 0)).toBe(900_000)
  })

  it('ends at the limit, on an empty dead-letter queue, and at the time limit', () => {
    expect(nextReplayRoundDelay(payload({ remaining: 100 }), round(100), 0)).toBeUndefined()
    expect(nextReplayRoundDelay(payload(), round(40, false), 0)).toBeUndefined()
    expect(nextReplayRoundDelay(payload(), round(100), 1_000_000)).toBeUndefined()
    // A throttled replay stops at its time limit too, whatever is left.
    expect(nextReplayRoundDelay(payload(), round(0, true, true), 1_000_000)).toBeUndefined()
  })
})

describe('outstandingOf', () => {
  it('counts what is waiting, running and due for a retry, not retries parked for later', () => {
    expect(outstandingOf(stats('webhooks', 10, 4, 3, 50), 'webhooks')).toBe(17)
  })

  it('counts only the backlog where the engine cannot tell parked retries from running ones', () => {
    // SQS: no retryParked gauge, and its in-flight count holds the parked retries.
    const sqs: StatsReport = {
      queues: [
        {
          queue: 'webhooks',
          backlog: { count: 10, saturated: false },
          inFlight: { count: 5_000, saturated: false },
        },
      ],
    }
    expect(outstandingOf(sqs, 'webhooks')).toBe(10)
  })

  it('reads a queue the report does not list as empty', () => {
    expect(outstandingOf(stats('other', 10, 4), 'webhooks')).toBe(0)
  })

  it('is unknown when the engine reports no gauges for the queue', () => {
    expect(outstandingOf({ queues: [{ queue: 'webhooks' }] }, 'webhooks')).toBeUndefined()
  })
})

describe('ReplayDeadLettersHandler', () => {
  const run = (data: ReplayDeadLettersPayload, roundSignal: AbortSignal = signal) =>
    new ReplayDeadLettersHandler().handle({
      message: { data: { ...data, region: 'local' } },
      signal: roundSignal,
    } as never)

  it('runs a round and sends the next one, carrying what is left', async () => {
    queue.stats.mockResolvedValue(stats('webhooks', 0, 0))
    queue.redrive.mockResolvedValue({ moved: 100, remaining: true })
    queue.produce.mockResolvedValue()

    await run(payload({ remaining: 250, moved: 30, round: 2, expiresAt: Date.now() + 60_000 }))

    // Read fresh each round: a cached report would not count what the last round moved.
    expect(queue.stats).toHaveBeenCalledWith({ queues: ['webhooks'], countCap: 500, fresh: true })
    expect(queue.redrive).toHaveBeenCalledWith('webhooks', { limit: 100, signal })
    expect(queue.produce).toHaveBeenCalledTimes(1)
    const [next, options] = queue.produce.mock.calls[0] as [
      { data: ReplayDeadLettersPayload; init: unknown },
      unknown,
    ]
    expect(next.data).toMatchObject({ remaining: 150, moved: 130, round: 3 })
    expect(next.init).toEqual({ delayMs: 5_000 })
    // The send is bound to the round, so a round cut off mid-send stops waiting on it.
    expect(options).toEqual({ signal })
  })

  it('sends no next round once the round has run out of time', async () => {
    const timedOut = new AbortController()
    queue.stats.mockResolvedValue(stats('webhooks', 0, 0))
    // The attempt times out while the redrive is running; the redrive still returns.
    queue.redrive.mockImplementation(async () => {
      timedOut.abort(new Error('consumeTimeout'))
      return { moved: 100, remaining: true }
    })

    await expect(run(payload({ expiresAt: Date.now() + 60_000 }), timedOut.signal)).rejects.toThrow(
      'consumeTimeout'
    )
    // The delivery was handed back and runs this round again: a second chain would start here.
    expect(queue.produce).not.toHaveBeenCalled()
    // Logged as cut off, not as a round the replay carries on from.
    expect(log.info).not.toHaveBeenCalled()
    expect(log.warning).toHaveBeenCalledWith(
      expect.anything(),
      expect.stringContaining('cut off after moving 100'),
      expect.anything()
    )
  })

  it('reports a redrive that failed after moving some, and carries on', async () => {
    const failure = new Error('target unreachable')
    queue.stats.mockResolvedValue(stats('webhooks', 0, 0))
    queue.redrive.mockResolvedValue({ moved: 40, remaining: true, failure })
    queue.produce.mockResolvedValue()

    await run(payload({ expiresAt: Date.now() + 60_000 }))

    expect(log.warning).toHaveBeenCalledWith(
      expect.anything(),
      expect.stringContaining('failed after moving 40'),
      expect.objectContaining({ error: failure })
    )
    // The 40 are counted, so the next round's budget is right.
    const [next] = queue.produce.mock.calls[0] as [{ data: ReplayDeadLettersPayload }]
    expect(next.data).toMatchObject({ remaining: 960, moved: 40 })
  })

  it('moves nothing once the replay is past its deadline, however late the round runs', async () => {
    await run(payload({ expiresAt: Date.now() - 1 }))

    expect(queue.stats).not.toHaveBeenCalled()
    expect(queue.redrive).not.toHaveBeenCalled()
    expect(queue.produce).not.toHaveBeenCalled()
  })

  it('sends no next round once the dead-letter queue is empty', async () => {
    queue.stats.mockResolvedValue(stats('webhooks', 0, 0))
    queue.redrive.mockResolvedValue({ moved: 12, remaining: false })

    await run(payload({ expiresAt: Date.now() + 60_000 }))

    expect(queue.produce).not.toHaveBeenCalled()
  })

  it('keeps going without backpressure when the engine has no stats', async () => {
    queue.stats.mockRejectedValue(new NotSupportedError('stats'))
    queue.redrive.mockResolvedValue({ moved: 100, remaining: true })
    queue.produce.mockResolvedValue()

    await run(payload({ expiresAt: Date.now() + 60_000 }))

    expect(queue.redrive).toHaveBeenCalledWith('webhooks', { limit: 100, signal })
    expect(queue.produce).toHaveBeenCalledTimes(1)
  })

  it('fails the round when the stats read fails for any other reason', async () => {
    queue.stats.mockRejectedValue(new Error('database is down'))

    await expect(run(payload({ expiresAt: Date.now() + 60_000 }))).rejects.toThrow(
      'database is down'
    )
    expect(queue.redrive).not.toHaveBeenCalled()
    expect(queue.produce).not.toHaveBeenCalled()
  })
})
