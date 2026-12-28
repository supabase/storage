import { vi } from 'vitest'
import type { LifecyclePayload } from './webhooks/webhook'

const {
  connection,
  constructDatabase,
  constructStorage,
  createAgent,
  createStorageBackend,
  getConfig,
  getPostgresConnection,
  getServiceKeyUser,
  logError,
  logInfo,
  produce,
} = vi.hoisted(() => ({
  connection: { dispose: vi.fn() },
  constructDatabase: vi.fn(),
  constructStorage: vi.fn(),
  createAgent: vi.fn(),
  createStorageBackend: vi.fn(),
  getConfig: vi.fn(() => ({
    region: 'local',
    storageBackendType: 's3',
    storageS3Bucket: 'test-storage',
    storageS3MaxSockets: 10,
    storageS3ClientTimeout: 1234,
    storageS3CopyClientTimeout: 5678,
    webhooksEnabled: true,
  })),
  getPostgresConnection: vi.fn(),
  getServiceKeyUser: vi.fn(),
  logError: vi.fn(),
  logInfo: vi.fn(),
  produce: vi.fn(),
}))

// `sendWebhook`'s producing side: the queue `Webhook.send` produces on (read by base.ts from
// `@internal/queue`) and the queue names it reads.
vi.mock('@internal/queue', () => ({
  getQueue: () => ({ produce }),
}))

vi.mock('./registry', () => ({
  QUEUES: { webhooks: 'webhooks' },
  defaultRetry: (name: string) => ({
    maxAttempts: 21,
    backoffMs: 5_000,
    deadLetter: `${name}-dead-letter`,
  }),
}))

vi.mock('@internal/database', () => ({
  getPostgresConnection,
  getServiceKeyUser,
}))

vi.mock('@internal/http', () => ({
  createAgent,
}))

vi.mock('@internal/monitoring', () => ({
  logger: { error: logError, info: logInfo },
}))

vi.mock('../backend', () => ({
  createStorageBackend,
}))

vi.mock('../database', () => ({
  StoragePgDB: class {
    constructor(...args: unknown[]) {
      constructDatabase(...args)
    }
  },
}))

vi.mock('../storage', () => ({
  Storage: class {
    constructor(...args: unknown[]) {
      constructStorage(...args)
    }
  },
}))

vi.mock('../../config', () => ({ getConfig }))

async function createStorageForTest() {
  const { createStorage } = await import('./base')

  return createStorage({
    tenant: { ref: 'tenant-a', host: 'tenant-a.example.test' },
  } as never)
}

describe('createStorage', () => {
  beforeEach(() => {
    vi.resetModules()
    vi.resetAllMocks()

    getConfig.mockReturnValue({
      region: 'local',
      storageBackendType: 's3',
      storageS3Bucket: 'test-storage',
      storageS3MaxSockets: 10,
      storageS3ClientTimeout: 1234,
      storageS3CopyClientTimeout: 5678,
      webhooksEnabled: true,
    })
    getServiceKeyUser.mockResolvedValue({})
    getPostgresConnection.mockResolvedValue(connection)
    createAgent.mockReturnValue({ monitor: vi.fn() })
    createStorageBackend.mockReturnValue({})
  })

  it('passes the S3 client timeout to the worker agent', async () => {
    await createStorageForTest()

    expect(createAgent).toHaveBeenCalledWith(
      's3_worker',
      expect.objectContaining({ requestTimeoutMs: 1234, copyTimeoutMs: 5678 })
    )
  })

  // v1 `BaseEvent.onStart`/`onClose`: the worker-shared backend's lifecycle, now the free
  // functions `getOrCreateStorageBackend` / `closeStorageBackend` (the queue's `onStop`).
  it('recreates the shared backend while the previous backend is closing', async () => {
    const { closeStorageBackend, getOrCreateStorageBackend } = await import('./base')
    const { promise, resolve } = Promise.withResolvers<void>()
    const first = { close: vi.fn(() => promise) }
    const next = { close: vi.fn() }
    const closed = vi.fn()
    createStorageBackend.mockReturnValueOnce(first).mockReturnValue(next)

    getOrCreateStorageBackend()
    const closing = closeStorageBackend().then(closed)
    const repeated = closeStorageBackend()
    getOrCreateStorageBackend()
    await createStorageForTest()

    expect(first.close).toHaveBeenCalledOnce()
    expect(closed).not.toHaveBeenCalled()
    expect(constructStorage.mock.lastCall?.[0]).toBe(next)

    resolve()
    await closing
    // The repeated close found no backend to close: it never waited on the first one.
    await expect(repeated).resolves.toBeUndefined()
    getOrCreateStorageBackend()
    await createStorageForTest()

    expect(createStorageBackend).toHaveBeenCalledTimes(2)
    expect(constructStorage.mock.lastCall?.[0]).toBe(next)
    await closeStorageBackend()
    expect(next.close).toHaveBeenCalledOnce()
  })

  it('recreates the backend after closing throws', async () => {
    const { closeStorageBackend, getOrCreateStorageBackend } = await import('./base')
    const closeError = new Error('close failed')
    const first = {
      close: vi.fn(() => {
        throw closeError
      }),
    }
    const next = { close: vi.fn() }
    createStorageBackend.mockReturnValueOnce(first).mockReturnValue(next)

    getOrCreateStorageBackend()
    // v1's `onClose` threw synchronously; `closeStorageBackend` is async, so it rejects.
    await expect(closeStorageBackend()).rejects.toBe(closeError)
    getOrCreateStorageBackend()
    await createStorageForTest()

    expect(constructStorage.mock.lastCall?.[0]).toBe(next)
  })

  it('disposes the connection when database construction fails', async () => {
    const constructionError = new Error('database construction failed')
    constructDatabase.mockImplementation(() => {
      throw constructionError
    })

    await expect(createStorageForTest()).rejects.toBe(constructionError)

    expect(connection.dispose).toHaveBeenCalledOnce()
    expect(createStorageBackend).not.toHaveBeenCalled()
    expect(constructStorage).not.toHaveBeenCalled()
  })

  it('disposes the connection when backend construction fails', async () => {
    const constructionError = new Error('backend construction failed')
    createStorageBackend.mockImplementation(() => {
      throw constructionError
    })

    await expect(createStorageForTest()).rejects.toBe(constructionError)

    expect(connection.dispose).toHaveBeenCalledOnce()
    expect(constructDatabase).toHaveBeenCalledOnce()
    expect(constructStorage).not.toHaveBeenCalled()
  })

  it('disposes the connection when storage construction fails', async () => {
    const constructionError = new Error('storage construction failed')
    constructStorage.mockImplementation(() => {
      throw constructionError
    })

    await expect(createStorageForTest()).rejects.toBe(constructionError)

    expect(connection.dispose).toHaveBeenCalledOnce()
    expect(constructDatabase).toHaveBeenCalledOnce()
    expect(createStorageBackend).toHaveBeenCalledOnce()
  })
})

function webhookPayload(): LifecyclePayload {
  return {
    tenant: { ref: 'tenant-a', host: 'tenant-a.example.test' },
    bucketId: 'bucket-a',
    name: 'path/file.png',
    version: 'version-1',
    reqId: 'req-1',
    sbReqId: 'sb-req-1',
    bytesChanged: -42,
    objectsChanged: -1,
  }
}

// v1 `BaseEvent.sendWebhook`, now the free function the lifecycle events delegate to.
describe('sendWebhook', () => {
  async function send(applyTime = Date.now()) {
    const { sendWebhook } = await import('./webhooks/webhook')
    return sendWebhook('ObjectCreated:Put', 'v1', webhookPayload(), applyTime)
  }

  beforeEach(() => {
    vi.resetModules()
    vi.resetAllMocks()
    produce.mockResolvedValue(undefined)
    getConfig.mockReturnValue({
      region: 'local',
      storageBackendType: 's3',
      storageS3Bucket: 'test-storage',
      storageS3MaxSockets: 10,
      storageS3ClientTimeout: 1234,
      storageS3CopyClientTimeout: 5678,
      webhooksEnabled: true,
    })
  })

  it('enqueues the webhook event', async () => {
    await send()

    expect(produce).toHaveBeenCalledTimes(1)
    const { Webhook } = await import('./webhooks/webhook')
    const [message] = produce.mock.calls[0]
    expect(message).toBeInstanceOf(Webhook)
    expect(message.data).toEqual(
      expect.objectContaining({
        tenant: webhookPayload().tenant,
        event: expect.objectContaining({
          type: 'ObjectCreated:Put',
          $version: 'v1',
          region: 'local',
          payload: webhookPayload(),
        }),
      })
    )
  })

  it('bounds the send, so a hung queue falls back instead of holding the caller', async () => {
    const { WEBHOOK_SEND_TIMEOUT_MS } = await import('./webhooks/webhook')

    await send()

    expect(produce.mock.calls[0][1]).toEqual({ sendTimeout: WEBHOOK_SEND_TIMEOUT_MS })
  })

  it('passes the caller-provided applyTime through to the webhook event', async () => {
    const commitTime = 1700000000000

    await send(commitTime)

    const [[sentWebhook]] = produce.mock.calls
    expect(sentWebhook.data.event.applyTime).toBe(commitTime)
  })

  it('logs the caller-provided applyTime when enqueuing the webhook fails', async () => {
    produce.mockRejectedValue(new Error('queue unavailable'))
    const commitTime = 1700000000000

    await send(commitTime)

    expect(logError).toHaveBeenCalledWith(
      expect.objectContaining({
        event: expect.objectContaining({ applyTime: commitTime }),
      }),
      'error sending webhook: ObjectCreated:Put'
    )
  })

  it('never enqueues when webhooks are disabled', async () => {
    getConfig.mockReturnValue({
      region: 'local',
      storageBackendType: 's3',
      storageS3Bucket: 'test-storage',
      storageS3MaxSockets: 10,
      storageS3ClientTimeout: 1234,
      storageS3CopyClientTimeout: 5678,
      webhooksEnabled: false,
    })

    await expect(send()).resolves.toBeUndefined()

    expect(produce).not.toHaveBeenCalled()
  })
})

describe('storageEvent message key', () => {
  async function load() {
    const { storageEvent } = await import('./base')
    return storageEvent
  }
  const tenant = { ref: 'tenant-a', host: 'tenant-a.local' }

  it('keys a message by its tenant, so SQS standard queues can keep tenants fair', async () => {
    const storageEvent = await load()
    class Keyed extends storageEvent<{ tenant: typeof tenant }>({ type: 'Keyed' }) {}

    expect(new Keyed({ tenant }).key).toBe('tenant-a')
  })

  it('leaves system messages keyless', async () => {
    const storageEvent = await load()
    class Keyed extends storageEvent<{ tenant: typeof tenant }>({ type: 'Keyed' }) {}

    expect(new Keyed({ tenant: { ref: 'SYSTEM_TENANT', host: '' } }).key).toBeUndefined()
  })

  it('lets an explicit key win', async () => {
    const storageEvent = await load()
    class Keyed extends storageEvent<{ tenant: typeof tenant }>({ type: 'Keyed' }) {}

    expect(new Keyed({ tenant }, { key: 'other' }).key).toBe('other')
  })
})

describe('sendWebhookBatch', () => {
  beforeEach(() => {
    vi.resetModules()
    vi.resetAllMocks()
    produce.mockResolvedValue(undefined)
    getConfig.mockReturnValue({
      region: 'local',
      storageBackendType: 's3',
      storageS3Bucket: 'test-storage',
      storageS3MaxSockets: 10,
      storageS3ClientTimeout: 1234,
      storageS3CopyClientTimeout: 5678,
      webhooksEnabled: true,
    })
  })

  const event = (eventType: string, name: string, applyTime: number) => ({
    eventType,
    version: 'v1',
    payload: { ...webhookPayload(), name },
    applyTime,
  })

  it('sends every event in one batch, in order', async () => {
    const { sendWebhookBatch, Webhook } = await import('./webhooks/webhook')

    await sendWebhookBatch([
      event('ObjectRemoved:Delete', 'a', 10),
      event('ObjectRemoved:Delete', 'b', 10),
      event('ObjectPromoted:Delete', 'a', 11),
    ])

    expect(produce).toHaveBeenCalledTimes(1)
    const [messages] = produce.mock.calls[0]
    expect(messages.every((message: unknown) => message instanceof Webhook)).toBe(true)
    expect(
      messages.map(
        (message: {
          data: { event: { type: string; applyTime: number; payload: { name: string } } }
        }) => [
          message.data.event.type,
          message.data.event.payload.name,
          message.data.event.applyTime,
        ]
      )
    ).toEqual([
      ['ObjectRemoved:Delete', 'a', 10],
      ['ObjectRemoved:Delete', 'b', 10],
      ['ObjectPromoted:Delete', 'a', 11],
    ])
  })

  it('bounds the send, and passes the caller signal on to the fallback', async () => {
    const { sendWebhookBatch, WEBHOOK_SEND_TIMEOUT_MS } = await import('./webhooks/webhook')
    const { signal } = new AbortController()

    await sendWebhookBatch([event('ObjectRemoved:Delete', 'a', 10)], { signal })
    await sendWebhookBatch([event('ObjectRemoved:Delete', 'b', 10)])

    expect(produce.mock.calls.map(([, options]) => options)).toEqual([
      { signal, sendTimeout: WEBHOOK_SEND_TIMEOUT_MS },
      { sendTimeout: WEBHOOK_SEND_TIMEOUT_MS },
    ])
  })

  it('resolves only once the queue has taken the batch', async () => {
    const { sendWebhookBatch } = await import('./webhooks/webhook')
    let taken = () => {}
    produce.mockReturnValue(
      new Promise<void>((resolve) => {
        taken = resolve
      })
    )
    let resolved = false

    const sending = sendWebhookBatch([event('ObjectRemoved:Delete', 'a', 10)]).then(() => {
      resolved = true
    })
    await new Promise((resolve) => setImmediate(resolve))
    expect(resolved).toBe(false)

    taken()
    await sending
    expect(resolved).toBe(true)
  })

  it('sends nothing for an empty batch', async () => {
    const { sendWebhookBatch } = await import('./webhooks/webhook')

    await sendWebhookBatch([])

    expect(produce).not.toHaveBeenCalled()
  })

  it('logs the send failure for each webhook of a failed batch, and does not throw', async () => {
    const { sendWebhookBatch } = await import('./webhooks/webhook')
    produce.mockRejectedValue(new Error('queue unavailable'))

    await expect(
      sendWebhookBatch([
        event('ObjectRemoved:Delete', 'a', 10),
        event('ObjectRemoved:Delete', 'b', 10),
      ])
    ).resolves.toBeUndefined()

    expect(logError).toHaveBeenCalledTimes(2)
    expect(logError).toHaveBeenCalledWith(
      expect.objectContaining({ error: expect.any(Error) }),
      'error sending webhook: ObjectRemoved:Delete'
    )
  })

  it('never enqueues when webhooks are disabled', async () => {
    getConfig.mockReturnValue({
      region: 'local',
      storageBackendType: 's3',
      storageS3Bucket: 'test-storage',
      storageS3MaxSockets: 10,
      storageS3ClientTimeout: 1234,
      storageS3CopyClientTimeout: 5678,
      webhooksEnabled: false,
    })
    const { sendWebhookBatch } = await import('./webhooks/webhook')

    await sendWebhookBatch([
      event('ObjectRemoved:Delete', 'a', 10),
      event('ObjectRemoved:Delete', 'b', 10),
    ])

    expect(produce).not.toHaveBeenCalled()
  })
})
