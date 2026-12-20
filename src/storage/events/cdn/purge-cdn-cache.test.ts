import type { StorageJob } from '@internal/queue'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { PurgeCdnCachePayload } from './purge-cdn-cache'

// Minimal stand-in for `storageEvent`: enough class surface for QueueHandler, without
// pulling base.ts's storage/database import graph into the unit test.
vi.mock('../base', () => ({
  storageEvent: (opts: {
    type: string
    disableKeys?: () => string[]
    idempotencyKey?: (data: unknown) => string
  }) =>
    class {
      static readonly eventType = opts.type
      static readonly disableKeys = opts.disableKeys
      static readonly idempotencyKey = opts.idempotencyKey
      static send = vi.fn()
      static batchSend = vi.fn()
      constructor(readonly data: unknown) {}
    },
}))

type CdnConfig = {
  cdnPurgeEndpointURL?: string
  cdnPurgeEndpointKey?: string
  cdnActivePurgeEnabled?: boolean
}

async function importPurgeCdnCache(config: CdnConfig = {}) {
  vi.resetModules()

  const configModule = await import('../../../config')
  configModule.getConfig({ reload: true })
  configModule.mergeConfig(config)

  return import('./purge-cdn-cache')
}

function makeCtx(
  headers: Record<string, string> = {},
  data: Partial<PurgeCdnCachePayload> = {}
): StorageJob<PurgeCdnCachePayload> {
  return {
    queue: 'cdn-purge-cache',
    message: {
      id: 'test-purge-cdn-cache',
      data: {
        tenant: { ref: 'tenant-ref', host: 'tenant-host' },
        sbReqId: 'sb-req-1',
        purgeOptions: {
          type: 'bucket',
          bucket: 'bucket-id',
          tenant: 'tenant-ref',
        },
        region: 'local',
        ...data,
      },
      headers,
      timestamp: 0,
      attempt: 1,
    },
    signal: new AbortController().signal,
    heartbeat: async () => {},
  }
}

describe('purgeObjectCache', () => {
  afterEach(() => {
    vi.resetModules()
  })

  it('sends an object-version purge when given a versionId', async () => {
    const { PurgeCdnCache, purgeObjectCache, PURGE_SEND_TIMEOUT_MS } = await importPurgeCdnCache({
      cdnActivePurgeEnabled: true,
    })
    const sendSpy = vi.mocked(PurgeCdnCache.send).mockResolvedValue(undefined)

    await purgeObjectCache({
      tenant: { ref: 'tenant-ref', host: 'tenant-host' },
      bucketId: 'bucket-id',
      name: 'folder/image.png',
      sbReqId: 'sb-req-1',
      versionId: 'version-123',
    })

    expect(sendSpy).toHaveBeenCalledWith(
      {
        tenant: { ref: 'tenant-ref', host: 'tenant-host' },
        sbReqId: 'sb-req-1',
        purgeId: expect.any(String),
        purgeOptions: {
          type: 'object-version',
          tenant: 'tenant-ref',
          bucket: 'bucket-id',
          objectName: 'folder/image.png',
          versionId: 'version-123',
        },
      },
      { sendTimeout: PURGE_SEND_TIMEOUT_MS }
    )
  })

  it('sends a plain object purge when no versionId is given', async () => {
    const { PurgeCdnCache, purgeObjectCache, PURGE_SEND_TIMEOUT_MS } = await importPurgeCdnCache({
      cdnActivePurgeEnabled: true,
    })
    const sendSpy = vi.mocked(PurgeCdnCache.send).mockResolvedValue(undefined)

    await purgeObjectCache({
      tenant: { ref: 'tenant-ref', host: 'tenant-host' },
      bucketId: 'bucket-id',
      name: 'folder/image.png',
    })

    expect(sendSpy).toHaveBeenCalledWith(
      {
        tenant: { ref: 'tenant-ref', host: 'tenant-host' },
        sbReqId: undefined,
        purgeId: expect.any(String),
        purgeOptions: {
          type: 'object',
          tenant: 'tenant-ref',
          bucket: 'bucket-id',
          objectName: 'folder/image.png',
        },
      },
      { sendTimeout: PURGE_SEND_TIMEOUT_MS }
    )
  })

  it('forwards its signal to the send, as the batch form does', async () => {
    const { PurgeCdnCache, purgeObjectCache, purgeObjectCacheBatch, PURGE_SEND_TIMEOUT_MS } =
      await importPurgeCdnCache({ cdnActivePurgeEnabled: true })
    const sendSpy = vi.mocked(PurgeCdnCache.send).mockResolvedValue(undefined)
    const batchSpy = vi.mocked(PurgeCdnCache.batchSend).mockResolvedValue(undefined)
    const object = {
      tenant: { ref: 'tenant-ref', host: 'tenant-host' },
      bucketId: 'bucket-id',
      name: 'folder/image.png',
    }
    const { signal } = new AbortController()

    await purgeObjectCache(object, { signal })
    await purgeObjectCacheBatch([object], { signal })

    const expected = { signal, sendTimeout: PURGE_SEND_TIMEOUT_MS }
    expect(sendSpy).toHaveBeenCalledExactlyOnceWith(expect.anything(), expected)
    expect(batchSpy).toHaveBeenCalledExactlyOnceWith([expect.anything()], expected)
  })

  it('bounds the send of a batch even when the caller passes no options', async () => {
    const { PurgeCdnCache, purgeObjectCacheBatch, PURGE_SEND_TIMEOUT_MS } =
      await importPurgeCdnCache({ cdnActivePurgeEnabled: true })
    const batchSpy = vi.mocked(PurgeCdnCache.batchSend).mockResolvedValue(undefined)

    await purgeObjectCacheBatch([
      { tenant: { ref: 'tenant-ref', host: 'tenant-host' }, bucketId: 'bucket-id', name: 'a.png' },
    ])

    expect(batchSpy).toHaveBeenCalledExactlyOnceWith([expect.anything()], {
      sendTimeout: PURGE_SEND_TIMEOUT_MS,
    })
  })
})

describe('purge enqueue failures', () => {
  const tenant = { ref: 'tenant-ref', host: 'tenant-host' }

  afterEach(() => {
    vi.resetModules()
    vi.restoreAllMocks()
  })

  const failureLogs = (spy: { mock: { calls: unknown[][] } }) =>
    spy.mock.calls
      .filter(([, message]) => message === 'Failed to purge object cache')
      .map(([log]) => log as { metadata: string })

  it('logs which object a failed purge was for, so it can be redone by hand', async () => {
    const { PurgeCdnCache, purgeObjectCache } = await importPurgeCdnCache({
      cdnActivePurgeEnabled: true,
    })
    vi.mocked(PurgeCdnCache.send).mockRejectedValue(new Error('queue down'))
    const { logger } = await import('@internal/monitoring')
    const errorSpy = vi.spyOn(logger, 'error').mockImplementation(() => {})

    await purgeObjectCache({ tenant, bucketId: 'bucket-id', name: 'a.png', versionId: 'v1' })

    expect(failureLogs(errorSpy)).toHaveLength(1)
    const [log] = failureLogs(errorSpy)
    expect(JSON.parse(log.metadata)).toEqual({
      bucket: 'bucket-id',
      name: 'a.png',
      versionId: 'v1',
    })
  })

  it('logs every object of a failed batch with its own details', async () => {
    const { PurgeCdnCache, purgeObjectCacheBatch } = await importPurgeCdnCache({
      cdnActivePurgeEnabled: true,
    })
    vi.mocked(PurgeCdnCache.batchSend).mockRejectedValue(new Error('queue down'))
    const { logger } = await import('@internal/monitoring')
    const errorSpy = vi.spyOn(logger, 'error').mockImplementation(() => {})

    await purgeObjectCacheBatch([
      { tenant, bucketId: 'bucket-id', name: 'a.png' },
      { tenant, bucketId: 'bucket-id', name: 'b.png' },
    ])

    expect(failureLogs(errorSpy).map((log) => JSON.parse(log.metadata).name)).toEqual([
      'a.png',
      'b.png',
    ])
  })
})

describe('PurgeCdnCache idempotency key', () => {
  const object = {
    tenant: { ref: 'tenant-ref', host: 'tenant-host' },
    bucketId: 'bucket-id',
    name: 'folder/image.png',
  }

  afterEach(() => {
    vi.resetModules()
  })

  it('keys every per-object purge by its own purge id, so a purge in flight never drops the next one', async () => {
    const { PurgeCdnCache, purgeObjectCache } = await importPurgeCdnCache({
      cdnActivePurgeEnabled: true,
    })
    const sendSpy = vi.mocked(PurgeCdnCache.send).mockResolvedValue(undefined)
    const keyOf = (PurgeCdnCache as unknown as { idempotencyKey: (data: unknown) => string })
      .idempotencyKey

    await purgeObjectCache(object)
    await purgeObjectCache(object)

    const [first, second] = sendSpy.mock.calls.map(([payload]) => payload)
    expect(first.purgeId).toEqual(expect.any(String))
    expect(keyOf(first)).toBe(first.purgeId)
    expect(keyOf(second)).toBe(second.purgeId)
    expect(keyOf(first)).not.toEqual(keyOf(second))
  })

  it('keeps the dedupe key of a bucket purge, which carries no purge id', async () => {
    const { PurgeCdnCache } = await importPurgeCdnCache()
    const keyOf = (PurgeCdnCache as unknown as { idempotencyKey: (data: unknown) => string })
      .idempotencyKey

    expect(
      keyOf({
        tenant: object.tenant,
        purgeOptions: { type: 'bucket', bucket: 'bucket-id', tenant: 'tenant-ref' },
      })
    ).toBe('bucket/tenant-ref/bucket-id')
  })
})

describe('PurgeCdnCache tenant gating', () => {
  afterEach(() => {
    vi.resetModules()
  })

  it('declares no disable keys, so a tenant cannot disable purges and the produce path skips the tenant-config lookup', async () => {
    const { PurgeCdnCache } = await importPurgeCdnCache()

    expect((PurgeCdnCache as unknown as { disableKeys?: () => string[] }).disableKeys?.()).toEqual(
      []
    )
  })
})

describe('active purge disabled', () => {
  const object = {
    tenant: { ref: 'tenant-ref', host: 'tenant-host' },
    bucketId: 'bucket-id',
    name: 'folder/image.png',
  }

  afterEach(() => {
    vi.resetModules()
  })

  it('does not purge a single object', async () => {
    const { PurgeCdnCache, purgeObjectCache } = await importPurgeCdnCache({
      cdnActivePurgeEnabled: false,
    })

    await purgeObjectCache(object)

    expect(PurgeCdnCache.send).not.toHaveBeenCalled()
  })

  it('does not purge a batch of objects', async () => {
    const { PurgeCdnCache, purgeObjectCacheBatch } = await importPurgeCdnCache({
      cdnActivePurgeEnabled: false,
    })

    await purgeObjectCacheBatch([object])

    expect(PurgeCdnCache.batchSend).not.toHaveBeenCalled()
  })
})

describe('PurgeCdnCacheHandler.handle', () => {
  const cdnPurgeEndpointURL = 'https://cdn.example.com/stub/cache'
  const cdnPurgeEndpointKey = 'test-key'

  afterEach(() => {
    vi.resetModules()
  })

  it('purges the CDN cache end-to-end when CDN_PURGE_ENDPOINT_URL is configured', async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(new Response(null, { status: 204 }))
    vi.stubGlobal('fetch', fetchMock)

    const { PurgeCdnCacheHandler } = await importPurgeCdnCache({
      cdnPurgeEndpointURL,
      cdnPurgeEndpointKey,
    })

    await expect(new PurgeCdnCacheHandler().handle(makeCtx())).resolves.toBeUndefined()

    expect(fetchMock).toHaveBeenCalledTimes(1)
    const [input, init] = fetchMock.mock.calls[0]
    const requestInit = init as RequestInit
    expect(input.toString()).toBe(`${cdnPurgeEndpointURL}/purge`)
    expect((requestInit.headers as Headers).get('authorization')).toBe(
      `Bearer ${cdnPurgeEndpointKey}`
    )
    expect(JSON.parse(requestInit.body as string)).toEqual({
      type: 'bucket',
      tenant: { ref: 'tenant-ref' },
      bucketId: 'bucket-id',
    })
  })

  it('returns early without attempting a request when CDN_PURGE_ENDPOINT_URL is not set', async () => {
    const fetchMock = vi.fn<typeof fetch>()
    vi.stubGlobal('fetch', fetchMock)

    const { PurgeCdnCacheHandler } = await importPurgeCdnCache({
      cdnPurgeEndpointURL: undefined,
    })

    await expect(new PurgeCdnCacheHandler().handle(makeCtx())).resolves.toBeUndefined()

    expect(fetchMock).not.toHaveBeenCalled()
  })

  it('fails instead of acking a purge sent by active purge, even when this node has the flag off', async () => {
    const fetchMock = vi.fn<typeof fetch>()
    vi.stubGlobal('fetch', fetchMock)

    const { PurgeCdnCacheHandler } = await importPurgeCdnCache({
      cdnPurgeEndpointURL: undefined,
      cdnActivePurgeEnabled: false,
    })

    await expect(
      new PurgeCdnCacheHandler().handle(makeCtx({}, { purgeId: 'purge-1' }))
    ).rejects.toMatchObject({ code: 'MissingParameter' })

    expect(fetchMock).not.toHaveBeenCalled()
  })

  it('fails instead of acking when active purge is enabled but CDN_PURGE_ENDPOINT_URL is not set', async () => {
    const fetchMock = vi.fn<typeof fetch>()
    vi.stubGlobal('fetch', fetchMock)

    const { PurgeCdnCacheHandler } = await importPurgeCdnCache({
      cdnPurgeEndpointURL: undefined,
      cdnActivePurgeEnabled: true,
    })

    await expect(new PurgeCdnCacheHandler().handle(makeCtx())).rejects.toMatchObject({
      code: 'MissingParameter',
    })

    expect(fetchMock).not.toHaveBeenCalled()
  })

  it('fails the same way when run in-process after a send failure, and logs it as such', async () => {
    const { PurgeCdnCacheHandler } = await importPurgeCdnCache({
      cdnPurgeEndpointURL: undefined,
      cdnActivePurgeEnabled: true,
    })
    const { logger } = await import('@internal/monitoring')
    const errorSpy = vi.spyOn(logger, 'error').mockImplementation(() => {})

    await expect(
      new PurgeCdnCacheHandler().handle(makeCtx({ 'x-sync-dispatch': '1' }))
    ).rejects.toMatchObject({ code: 'MissingParameter' })

    const [log] =
      errorSpy.mock.calls.find(([, message]) => message === '[CDN] Failed to purge cache') ?? []
    expect(JSON.parse((log as { metadata: string }).metadata)).toMatchObject({
      type: 'bucket',
      syncDispatch: true,
    })
  })

  it('logs and rethrows when the CDN cache manager throws an unexpected error, so the queue retries the job', async () => {
    const fetchMock = vi.fn<typeof fetch>().mockRejectedValue(new Error('socket hang up'))
    vi.stubGlobal('fetch', fetchMock)

    const { PurgeCdnCacheHandler } = await importPurgeCdnCache({
      cdnPurgeEndpointURL,
      cdnPurgeEndpointKey,
    })

    await expect(new PurgeCdnCacheHandler().handle(makeCtx())).rejects.toMatchObject({
      code: 'InternalError',
      message: 'Error purging cache',
      originalError: expect.objectContaining({
        message: 'socket hang up',
      }),
    })

    expect(fetchMock).toHaveBeenCalledTimes(1)
  })
})

describe('warnIfActivePurgeMisconfigured', () => {
  afterEach(() => {
    vi.resetModules()
    vi.restoreAllMocks()
  })

  const messageOf = (spy: { mock: { calls: unknown[][] } }) =>
    spy.mock.calls.map(([, message]) => message)

  it('logs an error when active purge is enabled without a purge endpoint', async () => {
    const { warnIfActivePurgeMisconfigured } = await importPurgeCdnCache({
      cdnActivePurgeEnabled: true,
      cdnPurgeEndpointURL: undefined,
    })
    const { logger } = await import('@internal/monitoring')
    const errorSpy = vi.spyOn(logger, 'error').mockImplementation(() => {})

    warnIfActivePurgeMisconfigured()

    expect(messageOf(errorSpy)).toEqual([expect.stringContaining('CDN_PURGE_ENDPOINT_URL')])
  })

  it.each([
    { cdnActivePurgeEnabled: true, cdnPurgeEndpointURL: 'https://cdn.example.com/stub/cache' },
    { cdnActivePurgeEnabled: false, cdnPurgeEndpointURL: undefined },
  ])('stays quiet when %o', async (config) => {
    const { warnIfActivePurgeMisconfigured } = await importPurgeCdnCache(config)
    const { logger } = await import('@internal/monitoring')
    const errorSpy = vi.spyOn(logger, 'error').mockImplementation(() => {})

    warnIfActivePurgeMisconfigured()

    expect(errorSpy).not.toHaveBeenCalled()
  })
})
