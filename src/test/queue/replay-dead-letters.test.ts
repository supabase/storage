import { SYSTEM_TENANT, setQueueForTesting, stopQueue } from '@internal/queue'
import {
  createQueueManager,
  defineQueues,
  type JobContext,
  type Queue,
  queue,
} from '@internal/queue/manager'
import {
  ReplayDeadLetters,
  ReplayDeadLettersHandler,
  type ReplayDeadLettersPayload,
} from '@storage/events'
import { Pool } from 'pg'
import { getConfig } from '../../config'
import { pgboss } from '../../internal/queue/adapters/pgboss'

// A replay end to end over pg-boss on a real Postgres: the chain of rounds, the engine's
// redrive and the backlog read, on a throwaway schema the adapter installs and the file drops.
const SCHEMA = 'queue_replay_dead_letters_test'
const url =
  process.env.QUEUE_TEST_DATABASE_URL || getConfig().pgQueueConnectionURL || getConfig().databaseURL

vi.setConfig({ testTimeout: 60_000 })

interface Order {
  n: number
}

const queues = defineQueues({
  'replay-dead-letters': queue(ReplayDeadLetters),
  orders: queue<Order>({ retry: { maxAttempts: 1, deadLetter: 'orders-dead-letter' } }),
  'orders-dead-letter': queue<Order>(),
})

const until = async (check: () => void | Promise<void>, timeoutMs = 20_000): Promise<void> => {
  const deadline = Date.now() + timeoutMs
  for (;;) {
    try {
      await check()
      return
    } catch (error) {
      if (Date.now() >= deadline) throw error
    }
    await new Promise((resolve) => setTimeout(resolve, 50))
  }
}

// Multigres cannot install pg-boss's schema (its DDL runs dynamic SQL inside PL/pgSQL).
describe.skipIf(getConfig().databaseEngine === 'multigres')('replay dead letters', () => {
  const dropSchema = async () => {
    const pool = new Pool({ connectionString: url, max: 1 })
    try {
      await pool.query(`drop schema if exists ${SCHEMA} cascade`)
    } finally {
      await pool.end()
    }
  }
  let manager: Queue<typeof queues>
  const handled: number[] = []

  beforeAll(async () => {
    await dropSchema()
    manager = createQueueManager(
      pgboss({
        connectionString: url,
        bossOptions: { schema: SCHEMA, monitorIntervalSeconds: 1, superviseIntervalSeconds: 1 },
      }),
      {
        queues,
        handlers: [
          new ReplayDeadLettersHandler(),
          {
            queue: 'orders',
            handle: (ctx: JobContext<Order>) => void handled.push(ctx.message.data.n),
          },
        ],
        pollIdleIntervalMs: 50,
        statsTtlMs: 0,
      }
    )
    await manager.start()
    // The handler reaches the engine through the running queue.
    setQueueForTesting(manager)
  })
  afterAll(async () => {
    await stopQueue()
    await dropSchema()
  })

  const replay = (overrides: Partial<ReplayDeadLettersPayload>) =>
    new ReplayDeadLetters({
      tenant: SYSTEM_TENANT,
      queue: 'orders',
      remaining: 10,
      batchSize: 2,
      delayMs: 0,
      maxBacklog: 1_000,
      moved: 0,
      round: 0,
      expiresAt: Date.now() + 60_000,
      ...overrides,
    })
  const deadLetters = async (): Promise<number> => {
    const report = await manager.stats({ queues: ['orders-dead-letter'] })
    return report.queues[0]?.backlog?.count ?? 0
  }

  // Which dead letters a round takes is the engine's choice: these five are sent in one
  // insert, so they are equally old and come back in no particular order. Only how many move,
  // and that each comes back once, is asserted.
  const firstReplay: number[] = []

  it('moves dead letters back in rounds of batchSize and stops at its limit', async () => {
    await manager.produce(
      'orders-dead-letter',
      [1, 2, 3, 4, 5].map((n) => ({ data: { n } }))
    )

    await manager.produce(replay({ remaining: 3 }))

    await until(() => expect(handled).toHaveLength(3))
    firstReplay.push(...handled)
    expect(new Set(firstReplay).size).toBe(3)
    expect(await deadLetters()).toBe(2)
    // The chain has ended: no further round is waiting.
    await until(async () => {
      const report = await manager.stats({ queues: ['replay-dead-letters'] })
      const row = report.queues[0]
      expect((row?.backlog?.count ?? 0) + (row?.inFlight?.count ?? 0)).toBe(0)
    })
    expect(handled).toHaveLength(3)
  })

  it('ends on an empty dead-letter queue, and moves nothing past its deadline', async () => {
    handled.length = 0
    await manager.produce(replay({ expiresAt: Date.now() - 1 }))
    await new Promise((resolve) => setTimeout(resolve, 1_000))
    expect(handled).toEqual([])
    expect(await deadLetters()).toBe(2)

    await manager.produce(replay({ remaining: 100 }))
    await until(() => expect(handled).toHaveLength(2))
    // The two the first replay left, and every dead letter back exactly once across both.
    expect([...firstReplay, ...handled].sort()).toEqual([1, 2, 3, 4, 5])
    await until(async () => expect(await deadLetters()).toBe(0))
  })
})
