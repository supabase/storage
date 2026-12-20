import { createHmac } from 'node:crypto'
import { createServer } from 'node:http'
import { createRequire } from 'node:module'
import type { AddressInfo } from 'node:net'

const state = vi.hoisted(() => ({
  url: '',
  apiKey: undefined as string | undefined,
  signingSecret: undefined as string | undefined,
  webhooksEnabled: true,
  tenantWebhook: undefined as
    | {
        url: string
        secret?: string
        buckets?: string[]
        prefixes?: string[]
        events?: string[]
      }
    | undefined,
  queueSend: vi.fn(async () => {}),
  queueBatchSend: vi.fn(async () => {}),
}))

vi.mock('../../../config', () => ({
  getConfig: () => ({
    region: 'test',
    webhooksEnabled: state.webhooksEnabled,
    webhookQueuePullInterval: 500,
    webhookURL: state.url,
    webhookApiKey: state.apiKey,
    webhookSigningSecret: state.signingSecret,
    webhookMaxConnections: 2,
    webhookQueueMaxFreeSockets: 1,
    pgQueueConcurrentTasksPerQueue: 1,
  }),
}))
vi.mock('@internal/database', () => ({
  getTenantConfig: vi.fn(),
  getTenantWebhook: vi.fn(async () => state.tenantWebhook),
}))
vi.mock('@internal/monitoring', () => ({
  logger: { debug: vi.fn(), error: vi.fn(), info: vi.fn() },
  logSchema: { event: vi.fn() },
}))
// Minimal stand-ins: enough class surface for QueueHandler, without pulling base.ts's
// storage/database import graph (or the full queue registry) into the unit test.
vi.mock('../base', () => ({
  storageEvent: (opts: { type: string }) =>
    class {
      static readonly eventType = opts.type
      static send = state.queueSend
      static batchSend = state.queueBatchSend
      constructor(readonly data: unknown) {}
    },
}))
vi.mock('../queue', () => ({ getStorageQueue: vi.fn() }))
vi.mock('../registry', () => ({
  QUEUES: { webhooks: 'webhooks' },
  defaultRetry: (name: string) => ({
    maxAttempts: 21,
    backoffMs: 5_000,
    deadLetter: `${name}-dead-letter`,
  }),
}))

it.each(['native', 'watt'])('delivers a webhook with %s fetch', async (runtime) => {
  const requests: string[] = []
  const server = createServer((request, response) => {
    let body = ''
    request.setEncoding('utf8')
    request.on('data', (chunk) => {
      body += chunk
    })
    request.on('end', () => {
      requests.push(body)
      response.writeHead(204).end()
    })
  })
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  state.url = `http://127.0.0.1:${(server.address() as AddressInfo).port}`

  try {
    if (runtime === 'watt') {
      // Watt installs the Undici globals resolved from its own runtime package.
      const runtimeRequire = createRequire(require.resolve('@platformatic/runtime'))
      const wattUndici = runtimeRequire('undici') as typeof import('undici')
      vi.stubGlobal('fetch', wattUndici.fetch)
      vi.stubGlobal('Headers', wattUndici.Headers)
    }
    vi.resetModules()
    const { WebhookHandler } = await import('./webhook')
    const event = {
      $version: '1',
      type: 'ObjectCreated:Put',
      region: 'test',
      applyTime: 0,
      payload: { bucketId: 'bucket', name: 'object' },
    }
    await new WebhookHandler().handle({
      queue: 'webhooks',
      message: {
        id: 'job',
        data: { event, tenant: { ref: 'tenant', host: 'localhost' }, region: 'test' },
        headers: {},
        timestamp: 0,
        attempt: 1,
      },
      signal: new AbortController().signal,
      heartbeat: async () => {},
    })

    expect(requests).toHaveLength(1)
    expect(JSON.parse(requests[0])).toMatchObject({ type: 'Webhook', event })
  } finally {
    vi.unstubAllGlobals()
    server.closeAllConnections()
    await new Promise<void>((resolve) => server.close(() => resolve()))
  }
})

it(
  'delivers signed Standard Webhooks payloads per tenant without leaking operator bearer keys',
  async () => {
  const captured: Array<{ body: string; headers: Record<string, string | string[] | undefined> }> =
    []
  const server = createServer((request, response) => {
    let body = ''
    request.setEncoding('utf8')
    request.on('data', (chunk) => {
      body += chunk
    })
    request.on('end', () => {
      captured.push({ body, headers: request.headers })
      response.writeHead(204).end()
    })
  })
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))

  const rawSecret = Buffer.from('tenant-webhook-secret-32-bytes!!')
  const tenantSecret = `whsec_${rawSecret.toString('base64')}`
  const prevUrl = state.url
  const prevKey = state.apiKey

  state.url = ''
  state.apiKey = 'operator-internal-secret'
  state.tenantWebhook = {
    url: `http://127.0.0.1:${(server.address() as AddressInfo).port}/hook`,
    secret: tenantSecret,
    buckets: ['uploads'],
    prefixes: ['users/'],
    events: ['v1.storage.object.created'],
  }

  try {
    vi.resetModules()
    const { WebhookHandler } = await import('./webhook')
    const handler = new WebhookHandler()

    await handler.handle({
      queue: 'webhooks',
      message: {
        id: 'job-signed-1',
        data: {
          event: {
            $version: 'v1',
            type: 'ObjectCreated:Post',
            region: 'local',
            applyTime: 1700000001,
            payload: {
              bucketId: 'uploads',
              name: 'users/42/avatar.png',
              version: 'v-1',
              uploadType: 'standard',
              owner: 'user-42',
              metadata: { size: 512, mimetype: 'image/png', eTag: '"etag-1"' },
            },
          },
          tenant: { ref: 'tenant-1', host: 'localhost' },
          region: 'local',
        },
        headers: {},
        timestamp: 0,
        attempt: 1,
      },
      signal: new AbortController().signal,
      heartbeat: async () => {},
    })

    // Non-matching bucket should be skipped without delivering
    await handler.handle({
      queue: 'webhooks',
      message: {
        id: 'job-filtered-2',
        data: {
          event: {
            $version: 'v1',
            type: 'ObjectCreated:Post',
            region: 'local',
            applyTime: 1700000002,
            payload: {
              bucketId: 'other-bucket',
              name: 'users/42/avatar.png',
            },
          },
          tenant: { ref: 'tenant-1', host: 'localhost' },
          region: 'local',
        },
        headers: {},
        timestamp: 0,
        attempt: 1,
      },
      signal: new AbortController().signal,
      heartbeat: async () => {},
    })

    expect(captured).toHaveLength(1)
    const [{ body, headers }] = captured
    expect(headers.authorization).toBeUndefined()
    expect(headers['webhook-id']).toBe('msg_job-signed-1')
    expect(headers['webhook-timestamp']).toEqual(expect.any(String))

    const expectedSig = createHmac('sha256', rawSecret)
      .update(`${headers['webhook-id']}.${headers['webhook-timestamp']}.${body}`)
      .digest('base64')
    expect(headers['webhook-signature']).toBe(`v1,${expectedSig}`)

    expect(JSON.parse(body)).toMatchObject({
      id: 'msg_job-signed-1',
      type: 'v1.storage.object.created',
      data: {
        bucket_id: 'uploads',
        name: 'users/42/avatar.png',
        version: 'v-1',
        upload_type: 'standard',
        size: 512,
        mimetype: 'image/png',
        etag: '"etag-1"',
        owner: 'user-42',
        action: 'ObjectCreated:Post',
      },
    })
  } finally {
    state.url = prevUrl
    state.apiKey = prevKey
    state.tenantWebhook = undefined
    server.closeAllConnections()
    await new Promise<void>((resolve) => server.close(() => resolve()))
  }
})

it(
  'handles global signing secrets, unsigned tenant webhooks, delivery errors, and batch sends',
  async () => {
  const captured: Array<{ headers: Record<string, string | string[] | undefined> }> = []
  let statusCode = 204
  const server = createServer((request, response) => {
    request.resume()
    request.on('end', () => {
      captured.push({ headers: request.headers })
      response.writeHead(statusCode).end(statusCode >= 400 ? 'fail' : '')
    })
  })
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  const portUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`

  try {
    state.url = ''
    state.tenantWebhook = undefined
    vi.resetModules()
    const mod = await import('./webhook')
    const handler = new mod.WebhookHandler()

    // Skips cleanly when neither global nor tenant webhook is configured
    await handler.handle({
      queue: 'webhooks',
      message: {
        id: 'job-skip',
        data: {
          event: {
            $version: '1',
            type: 'ObjectCreated:Put',
            region: 'test',
            applyTime: 0,
            payload: { bucketId: 'b', name: 'k' },
          },
          tenant: { ref: 't', host: 'localhost' },
          region: 'test',
        },
        headers: {},
        timestamp: 0,
        attempt: 1,
      },
      signal: new AbortController().signal,
      heartbeat: async () => {},
    })
    expect(captured).toHaveLength(0)

    // Global URL with bearer + signing secret and unsigned tenant webhook
    state.url = portUrl
    state.apiKey = 'global-key'
    state.signingSecret = 'global-secret'
    state.tenantWebhook = { url: `${portUrl}/tenant` }

    await handler.handle({
      queue: 'webhooks',
      message: {
        id: 'job-both',
        data: {
          event: {
            $version: '1',
            type: 'ObjectCreated:Put',
            region: 'test',
            applyTime: 0,
            payload: { bucketId: 'b', name: 'k', reqId: 'req-1', sbReqId: 'sb-1' },
          },
          tenant: { ref: 't', host: 'localhost' },
          region: 'test',
        },
        headers: {},
        timestamp: 0,
        attempt: 1,
      },
      signal: new AbortController().signal,
      heartbeat: async () => {},
    })

    expect(captured).toHaveLength(2)
    expect(captured[0].headers.authorization).toBe('Bearer global-key')
    expect(captured[0].headers['webhook-signature']).toEqual(expect.stringMatching(/^v1,/))
    expect(captured[1].headers['webhook-id']).toBe('msg_job-both')
    expect(captured[1].headers['webhook-signature']).toBeUndefined()

    // Throws normalized error on HTTP 500
    state.tenantWebhook = undefined
    statusCode = 500
    await expect(
      handler.handle({
        queue: 'webhooks',
        message: {
          id: 'job-err',
          data: {
            event: {
              $version: '1',
              type: 'ObjectCreated:Put',
              region: 'test',
              applyTime: 0,
              payload: { bucketId: 'b', name: 'k' },
            },
            tenant: { ref: 't', host: 'localhost' },
            region: 'test',
          },
          headers: {},
          timestamp: 0,
          attempt: 1,
        },
        signal: new AbortController().signal,
        heartbeat: async () => {},
      })
    ).rejects.toThrow(/status code 500/)

    // sendWebhook and sendWebhookBatch send and swallow errors safely
    const basePayload = {
      bucketId: 'b',
      name: 'k',
      version: null,
      bytesChanged: 0,
      objectsChanged: 0,
      tenant: { ref: 't', host: 'localhost' },
    }
    state.queueSend.mockResolvedValueOnce(undefined)
    await mod.sendWebhook('ObjectCreated:Put', '1', basePayload, 10)
    expect(state.queueSend).toHaveBeenCalledTimes(1)

    state.queueSend.mockRejectedValueOnce(new DOMException('timed out', 'TimeoutError'))
    await mod.sendWebhook('ObjectCreated:Put', '1', basePayload, 10)

    const ac = new AbortController()
    await mod.sendWebhookBatch([], { signal: ac.signal })
    await mod.sendWebhookBatch(
      [
        {
          eventType: 'ObjectRemoved:Delete',
          version: '1',
          payload: basePayload,
          applyTime: 11,
        },
      ],
      { signal: ac.signal }
    )
    expect(state.queueBatchSend).toHaveBeenCalledTimes(1)

    state.queueBatchSend.mockRejectedValueOnce(new Error('queue down'))
    await mod.sendWebhookBatch([
      {
        eventType: 'ObjectRemoved:Delete',
        version: '1',
        payload: basePayload,
        applyTime: 12,
      },
    ])

    state.webhooksEnabled = false
    vi.resetModules()
    const disabledMod = await import('./webhook')
    await disabledMod.sendWebhook('ObjectCreated:Put', '1', basePayload, 13)
    expect(state.queueSend).toHaveBeenCalledTimes(2)
  } finally {
    state.url = ''
    state.apiKey = undefined
    state.signingSecret = undefined
    state.webhooksEnabled = true
    state.tenantWebhook = undefined
    state.queueSend.mockReset()
    state.queueBatchSend.mockReset()
    server.closeAllConnections()
    await new Promise<void>((resolve) => server.close(() => resolve()))
  }
})
