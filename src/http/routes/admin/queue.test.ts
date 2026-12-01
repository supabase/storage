import { vi } from 'vitest'

describe('admin queue routes', () => {
  async function buildApp(config: Record<string, unknown>) {
    vi.resetModules()

    const { getConfig, mergeConfig } = await import('../../../config')
    // Hydrate the fresh module's config from env first — mergeConfig alone would leave every
    // unlisted key undefined, and the route's module graph (events → monitoring) reads them.
    getConfig()
    mergeConfig({
      adminApiKeys: 'test-admin-key',
      ...config,
    })

    const fastify = (await import('fastify')).default
    const { default: routes } = await import('./queue')

    const app = fastify()
    app.register(routes, { prefix: '/queue' })
    return app
  }

  it('schedules a move between the pg-boss schema generations', async () => {
    const app = await buildApp({ pgQueueEnable: true, queueAdapter: 'pgboss' })

    const { setQueueForTesting } = await import('@internal/queue')
    const produce = vi.fn().mockResolvedValue(undefined)
    setQueueForTesting({ produce, invoke: vi.fn() })

    try {
      for (const [to, type] of [
        ['pgboss-v12', 'MoveJobsV10ToV12'],
        ['pgboss-v10', 'MoveJobsV12ToV10'],
      ]) {
        produce.mockClear()
        const response = await app.inject({
          method: 'POST',
          url: '/queue/move',
          headers: {
            apikey: 'test-admin-key',
          },
          payload: { to },
        })

        expect(response.statusCode).toBe(200)
        expect(produce).toHaveBeenCalledTimes(1)
        const [message] = produce.mock.calls[0]
        expect(message.type).toBe(type)
        expect(message.data.tenant.ref).toBe('SYSTEM_TENANT')
      }
    } finally {
      await app.close()
    }
  })

  it('schedules a move to SQS as lanes, each carrying its batch size and pace', async () => {
    const app = await buildApp({ pgQueueEnable: true, queueAdapter: 'sqs' })

    const { setQueueForTesting } = await import('@internal/queue')
    const produce = vi.fn().mockResolvedValue(undefined)
    setQueueForTesting({ produce, invoke: vi.fn() })

    try {
      const before = Date.now()
      const response = await app.inject({
        method: 'POST',
        url: '/queue/move',
        headers: { apikey: 'test-admin-key' },
        payload: { to: 'sqs', parallelism: 2, batchSize: 100, delaySeconds: 1.5, maxMinutes: 10 },
      })

      expect(response.statusCode).toBe(200)
      // One send for all lanes.
      expect(produce).toHaveBeenCalledTimes(1)
      const [lanes] = produce.mock.calls[0]
      expect(lanes.map((lane: { type: string }) => lane.type)).toEqual([
        'MoveJobsV10ToSqs',
        'MoveJobsV10ToSqs',
      ])
      expect(lanes.map((lane: { data: unknown }) => lane.data)).toEqual([
        expect.objectContaining({ lane: 0, round: 0, batchSize: 100, delayMs: 1_500 }),
        expect.objectContaining({ lane: 1, round: 1, batchSize: 100, delayMs: 1_500 }),
      ])
      // The lanes stop at the time limit, whatever is left.
      expect(lanes[0].data.expiresAt).toBeGreaterThanOrEqual(before + 10 * 60_000)
      expect(lanes[0].data.expiresAt).toBeLessThanOrEqual(Date.now() + 10 * 60_000)
      expect(lanes[0].data.tenant.ref).toBe('SYSTEM_TENANT')

      // Defaults: 3 lanes of 500 jobs every 5 seconds, for at most 30 minutes.
      produce.mockClear()
      const defaultsFrom = Date.now()
      await app.inject({
        method: 'POST',
        url: '/queue/move',
        headers: { apikey: 'test-admin-key' },
        payload: { to: 'sqs' },
      })
      const [defaults] = produce.mock.calls[0]
      expect(defaults).toHaveLength(3)
      expect(defaults[0].data).toMatchObject({ batchSize: 500, delayMs: 5_000 })
      expect(defaults[0].data.expiresAt).toBeGreaterThanOrEqual(defaultsFrom + 30 * 60_000)
    } finally {
      await app.close()
    }
  })

  it('rejects a move to SQS when SQS is not the running adapter, or with too many lanes', async () => {
    const pgbossApp = await buildApp({ pgQueueEnable: true, queueAdapter: 'pgboss' })
    try {
      const response = await pgbossApp.inject({
        method: 'POST',
        url: '/queue/move',
        headers: { apikey: 'test-admin-key' },
        payload: { to: 'sqs' },
      })
      expect(response.statusCode).toBe(400)
      expect(JSON.parse(response.body).message).toContain("running queue adapter is 'pgboss'")
    } finally {
      await pgbossApp.close()
    }

    const sqsApp = await buildApp({ pgQueueEnable: true, queueAdapter: 'sqs' })
    try {
      const response = await sqsApp.inject({
        method: 'POST',
        url: '/queue/move',
        headers: { apikey: 'test-admin-key' },
        payload: { to: 'sqs', parallelism: 9 },
      })
      expect(response.statusCode).toBe(400)
    } finally {
      await sqsApp.close()
    }
  })

  it('rejects a move when pg-boss is not the running adapter', async () => {
    const app = await buildApp({ pgQueueEnable: true, queueAdapter: 'sqs' })

    try {
      const response = await app.inject({
        method: 'POST',
        url: '/queue/move',
        headers: {
          apikey: 'test-admin-key',
        },
        payload: { to: 'pgboss-v12' },
      })

      expect(response.statusCode).toBe(400)
      expect(JSON.parse(response.body).message).toContain("running queue adapter is 'sqs'")
    } finally {
      await app.close()
    }
  })

  it('rejects an unknown destination engine', async () => {
    const app = await buildApp({ pgQueueEnable: true, queueAdapter: 'pgboss' })

    try {
      const response = await app.inject({
        method: 'POST',
        url: '/queue/move',
        headers: {
          apikey: 'test-admin-key',
        },
        payload: { to: 'rabbitmq' },
      })

      expect(response.statusCode).toBe(400)
    } finally {
      await app.close()
    }
  })

  it('rejects a move when the queue is disabled', async () => {
    const app = await buildApp({ pgQueueEnable: false, queueAdapter: 'pgboss' })

    try {
      const response = await app.inject({
        method: 'POST',
        url: '/queue/move',
        headers: {
          apikey: 'test-admin-key',
        },
        payload: { to: 'pgboss-v12' },
      })

      expect(response.statusCode).toBe(400)
      expect(JSON.parse(response.body)).toEqual({ message: 'Queue is not enabled' })
    } finally {
      await app.close()
    }
  })

  describe('dead letters', () => {
    const replay = (app: Awaited<ReturnType<typeof buildApp>>, payload: object) =>
      app.inject({
        method: 'POST',
        url: '/queue/dead-letters/replay',
        headers: { apikey: 'test-admin-key' },
        payload,
      })

    it('schedules a replay onto a queue from its own dead-letter queue, paced as asked', async () => {
      const app = await buildApp({ pgQueueEnable: true, queueAdapter: 'sqs' })
      const { setQueueForTesting } = await import('@internal/queue')
      const produce = vi.fn().mockResolvedValue(undefined)
      setQueueForTesting({ produce, invoke: vi.fn() })

      try {
        const before = Date.now()
        const response = await replay(app, {
          queue: 'webhooks',
          limit: 2_500,
          batchSize: 250,
          delaySeconds: 2.5,
          maxBacklog: 800,
          maxMinutes: 20,
        })

        expect(response.statusCode).toBe(200)
        expect(JSON.parse(response.body).replay).toMatchObject({
          queue: 'webhooks',
          deadLetter: 'webhooks-dead-letter',
          limit: 2_500,
        })
        expect(produce).toHaveBeenCalledTimes(1)
        const [first] = produce.mock.calls[0]
        expect(first.type).toBe('ReplayDeadLetters')
        expect(first.data).toMatchObject({
          queue: 'webhooks',
          remaining: 2_500,
          batchSize: 250,
          delayMs: 2_500,
          maxBacklog: 800,
          moved: 0,
          round: 0,
        })
        expect(first.data.tenant.ref).toBe('SYSTEM_TENANT')
        expect(first.data.expiresAt).toBeGreaterThanOrEqual(before + 20 * 60_000)
        expect(first.data.expiresAt).toBeLessThanOrEqual(Date.now() + 20 * 60_000)
      } finally {
        await app.close()
      }
    })

    it('replays gently by default: 100 every 5s, under 1,000 outstanding, for an hour', async () => {
      const app = await buildApp({ pgQueueEnable: true, queueAdapter: 'pgboss' })
      const { setQueueForTesting } = await import('@internal/queue')
      const produce = vi.fn().mockResolvedValue(undefined)
      setQueueForTesting({ produce, invoke: vi.fn() })

      try {
        const before = Date.now()
        const response = await replay(app, { queue: 'tenants-migrations-v2', limit: 10 })
        expect(response.statusCode).toBe(200)
        const [first] = produce.mock.calls[0]
        expect(first.data).toMatchObject({
          queue: 'tenants-migrations-v2',
          remaining: 10,
          batchSize: 100,
          delayMs: 5_000,
          maxBacklog: 1_000,
        })
        expect(first.data.expiresAt).toBeGreaterThanOrEqual(before + 60 * 60_000)
      } finally {
        await app.close()
      }
    })

    it('requires a limit, and refuses one too large or a queue with no dead letters', async () => {
      const app = await buildApp({ pgQueueEnable: true, queueAdapter: 'pgboss' })
      const { setQueueForTesting } = await import('@internal/queue')
      const produce = vi.fn().mockResolvedValue(undefined)
      setQueueForTesting({ produce, invoke: vi.fn() })

      try {
        for (const payload of [
          { queue: 'webhooks' },
          { queue: 'webhooks', limit: 0 },
          { queue: 'webhooks', limit: 100_001 },
          { queue: 'webhooks', limit: 10, batchSize: 1_001 },
          // Past what the gauges are read up to.
          { queue: 'webhooks', limit: 10, maxBacklog: 100_001 },
          // A dead-letter queue is not itself replayed onto.
          { queue: 'webhooks-dead-letter', limit: 10 },
          { queue: 'no-such-queue', limit: 10 },
        ]) {
          expect((await replay(app, payload)).statusCode).toBe(400)
        }
        expect(produce).not.toHaveBeenCalled()
      } finally {
        await app.close()
      }
    })

    it('lists each dead-letter queue with how busy its queue is, fullest first', async () => {
      const app = await buildApp({ pgQueueEnable: true, queueAdapter: 'pgboss' })
      const { setQueueForTesting } = await import('@internal/queue')
      const count = (n: number, saturated = false) => ({ count: n, saturated })
      const stats = vi.fn().mockResolvedValue({
        queues: [
          {
            queue: 'webhooks',
            backlog: count(40),
            inFlight: count(2),
            retryParked: { total: count(900), due: count(1) },
          },
          {
            queue: 'webhooks-dead-letter',
            backlog: count(250_000, true),
            redriveConflicts: count(2),
          },
          { queue: 'backup-object-dead-letter', backlog: count(3) },
        ],
      })
      setQueueForTesting({ produce: vi.fn(), invoke: vi.fn(), stats })

      try {
        const response = await app.inject({
          method: 'GET',
          url: '/queue/dead-letters',
          headers: { apikey: 'test-admin-key' },
        })

        expect(response.statusCode).toBe(200)
        const { queues } = JSON.parse(response.body)
        // Every queue with a dead-letter queue in one read, and their dead-letter queues in
        // another: only that one counts conflicts.
        expect(stats).toHaveBeenCalledTimes(2)
        const [busy, dead] = stats.mock.calls.map(([query]) => query)
        expect(busy.queues).toContain('webhooks')
        expect(busy.queues.some((name: string) => name.endsWith('-dead-letter'))).toBe(false)
        expect(busy.redriveConflicts).toBeUndefined()
        expect(dead.queues).toContain('webhooks-dead-letter')
        expect(dead.queues.every((name: string) => name.endsWith('-dead-letter'))).toBe(true)
        expect(dead.redriveConflicts).toBe(true)
        expect(queues[0]).toEqual({
          queue: 'webhooks',
          deadLetter: 'webhooks-dead-letter',
          deadLetters: 250_000,
          deadLettersSaturated: true,
          // Dead letters a replay could not move, failed in place: not in `deadLetters`.
          conflicts: 2,
          // Waiting, running and due; the retries parked for later do not count.
          outstanding: 43,
        })
        expect(queues[1]).toMatchObject({ queue: 'backup-object', deadLetters: 3 })
        expect(queues.length).toBe(busy.queues.length)
      } finally {
        await app.close()
      }
    })

    it('refuses both when the queue is disabled', async () => {
      const app = await buildApp({ pgQueueEnable: false, queueAdapter: 'pgboss' })
      try {
        const listed = await app.inject({
          method: 'GET',
          url: '/queue/dead-letters',
          headers: { apikey: 'test-admin-key' },
        })
        expect(listed.statusCode).toBe(400)
        const replayed = await replay(app, { queue: 'webhooks', limit: 1 })
        expect(replayed.statusCode).toBe(400)
        expect(JSON.parse(replayed.body)).toEqual({ message: 'Queue is not enabled' })
      } finally {
        await app.close()
      }
    })
  })
})
