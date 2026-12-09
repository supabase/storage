import { memory } from '../adapters/memory'
import {
  createProducerQueue,
  createQueueManager,
  createSyncQueue,
  defineQueues,
  type JobContext,
  NotSupportedError,
  ownDeadLetterQueue,
  type QueueAdapter,
  queue,
} from './index'
import { rejection } from './test-support'

interface Order {
  id: number
}

const queues = defineQueues({
  'orders-dead-letter': queue<Order>(),
  orders: queue<Order>({ retry: { maxAttempts: 1, deadLetter: 'orders-dead-letter' } }),
  plain: queue<Order>(),
  'shared-dead-letter': queue<Order>(),
  a: queue<Order>({ retry: { maxAttempts: 1, deadLetter: 'shared-dead-letter' } }),
  b: queue<Order>({ retry: { maxAttempts: 1, deadLetter: 'shared-dead-letter' } }),
})

const waitFor = async (check: () => void, timeoutMs = 2_000): Promise<void> => {
  const deadline = Date.now() + timeoutMs
  for (;;) {
    try {
      check()
      return
    } catch (error) {
      if (Date.now() >= deadline) throw error
    }
    await new Promise((resolve) => setTimeout(resolve, 10))
  }
}

describe('ownDeadLetterQueue', () => {
  it("names the queue's own dead-letter queue", () => {
    expect(ownDeadLetterQueue(queues, 'orders')).toBe('orders-dead-letter')
  })

  it('refuses an undeclared queue, a queue without one, and a shared one', () => {
    expect(() => ownDeadLetterQueue(queues, 'nope')).toThrow(/"nope" is not a declared queue/)
    expect(() => ownDeadLetterQueue(queues, 'plain')).toThrow(/declares no dead-letter queue/)
    expect(() => ownDeadLetterQueue(queues, 'a')).toThrow(
      /"shared-dead-letter" collects from "a" and from "b"/
    )
  })
})

describe('redrive', () => {
  it("moves a queue's dead letters back onto it, where its handler gets them again", async () => {
    const manager = createQueueManager(memory(), { queues, pollIdleIntervalMs: 5 })
    await manager.start()
    const seen: { id: number; attempt: number }[] = []
    let failing = true
    const worker = manager.subscribe('orders', async (ctx: JobContext<Order>) => {
      seen.push({ id: ctx.message.data.id, attempt: ctx.message.attempt })
      if (failing) throw new Error('downstream is down')
    })
    try {
      await manager.produce('orders', [
        { data: { id: 1 } },
        { data: { id: 2 } },
        { data: { id: 3 } },
      ])
      // One attempt each, then the dead-letter queue.
      await waitFor(() => expect(seen).toHaveLength(3))
      failing = false

      expect(await manager.redrive('orders', { limit: 2 })).toEqual({ moved: 2, remaining: true })
      expect(await manager.redrive('orders', { limit: 2 })).toEqual({ moved: 1, remaining: false })
      await waitFor(() => expect(seen).toHaveLength(6))
      // Fresh messages: attempt 1 again, so the whole retry budget is back.
      expect(seen.slice(3).map((s) => s.attempt)).toEqual([1, 1, 1])
      expect(
        seen
          .slice(3)
          .map((s) => s.id)
          .sort()
      ).toEqual([1, 2, 3])
      expect(await manager.redrive('orders', { limit: 10 })).toEqual({
        moved: 0,
        remaining: false,
      })
    } finally {
      await worker.stop()
      await manager.close()
    }
  })

  it('is on the producer-only manager too: a redrive needs no consumer', async () => {
    const adapter = memory<unknown>()
    const producer = createProducerQueue(adapter, { queues })
    await producer.start()
    await producer.produce('orders-dead-letter', { id: 9 })
    expect(await producer.redrive('orders', { limit: 5 })).toEqual({ moved: 1, remaining: false })
    const stats = await adapter.stats?.({ queues: ['orders'] })
    expect(stats?.queues[0]?.backlog?.count).toBe(1)
    await producer.close()
  })

  it('passes the dead-letter queue, the target, the limit, the registry and the signal', async () => {
    const redrive = vi.fn<NonNullable<QueueAdapter['redrive']>>(async () => ({
      moved: 0,
      remaining: false,
    }))
    const producer = createProducerQueue({ ...memory(), redrive }, { queues })
    const signal = new AbortController().signal
    await producer.redrive('orders', { limit: 3, signal })
    expect(redrive).toHaveBeenCalledWith('orders-dead-letter', 'orders', {
      limit: 3,
      queues,
      signal,
    })
  })

  it('checks the request before reaching the adapter', async () => {
    const redrive = vi.fn<NonNullable<QueueAdapter['redrive']>>()
    const producer = createProducerQueue({ ...memory(), redrive }, { queues })
    for (const limit of [0, -1, 1.5, Number.NaN]) {
      expect(await rejection(producer.redrive('orders', { limit }))).toBeInstanceOf(RangeError)
    }
    expect(String(await rejection(producer.redrive('plain', { limit: 1 })))).toMatch(
      /declares no dead-letter queue/
    )
    expect(String(await rejection(producer.redrive('b', { limit: 1 })))).toMatch(
      /collects from "b" and from "a"/
    )
    const aborted = AbortSignal.abort(new Error('stop'))
    expect(
      String(await rejection(producer.redrive('orders', { limit: 1, signal: aborted })))
    ).toMatch(/stop/)
    expect(redrive).not.toHaveBeenCalled()
  })

  it('rejects with NotSupportedError when the adapter cannot redrive', async () => {
    const { redrive: _absent, ...adapter } = memory()
    const producer = createProducerQueue(adapter, { queues })
    const err = await rejection(producer.redrive('orders', { limit: 1 }))
    expect(err).toBeInstanceOf(NotSupportedError)
    expect((err as NotSupportedError).capability).toBe('redrive')
  })

  it('rejects with NotSupportedError on the sync queue, which never dead-letters', async () => {
    const sync = createSyncQueue({ queues })
    const err = await rejection(sync.redrive('orders', { limit: 1 }))
    expect(err).toBeInstanceOf(NotSupportedError)
  })
})
