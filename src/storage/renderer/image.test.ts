import { createServer } from 'node:http'
import type { AddressInfo } from 'node:net'
import { ErrorCode } from '@internal/errors'
import Fastify, { type FastifyRequest } from 'fastify'
import { Readable } from 'stream'
import { blobResponse } from '../../http/plugins/blob-response'
import { errorSchema } from '../../http/schemas/error'
import { spyOnAbortSignalTimeout } from '../../test/utils/abort-signal'
import type { StorageBackendAdapter } from '../backend'

const nativeFetch = globalThis.fetch

class MockDispatcher1Wrapper {
  constructor(dispatcher: object) {
    return dispatcher
  }
}

const EXHAUSTED_RETRY_BACKOFF_MS = 50 + 100 + 200 + 400 + 800
const REQUEST_ABORTED_RESPONSE = {
  error: 'Request aborted',
  message: 'Request aborted',
  statusCode: '499',
  code: ErrorCode.Aborted,
} as const

async function readStream(stream: unknown) {
  const chunks: Buffer[] = []

  for await (const chunk of stream as AsyncIterable<Buffer | string | Uint8Array>) {
    if (typeof chunk === 'string') {
      chunks.push(Buffer.from(chunk))
      continue
    }

    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk))
  }

  return Buffer.concat(chunks).toString('utf8')
}

async function loadRendererModule(
  overrides?: {
    imgLimits?: { size: { min: number; max: number } }
    imgProxyEtagBuster?: string
    imgProxyHttpKeepAlive?: number
    imgProxyHttpMaxSockets?: number
    imgProxyRequestTimeout?: number
    imgProxyURL?: string
    responseStaleWhileRevalidate?: number
    responseStaleIfError?: number
    responseActiveContentSandboxEnabled?: boolean
  },
  options: { mockUndici?: boolean } = {}
) {
  vi.resetModules()

  if (options.mockUndici !== false) {
    class MockAgent {
      compose(...handlers: unknown[]) {
        return { __dispatcher: true, handlers }
      }
    }

    vi.doMock('undici', () => ({
      Agent: MockAgent,
      Dispatcher1Wrapper: MockDispatcher1Wrapper,
      interceptors: {
        retry: vi.fn((opts: unknown) => ({ __retryOpts: opts })),
      },
    }))
  }

  const configModule = await import('../../config')
  configModule.getConfig({ reload: true })
  configModule.mergeConfig({
    imgProxyHttpMaxSockets: 0,
    imgProxyRequestTimeout: 30,
    imgProxyURL: 'https://imgproxy.example.test/base',
    ...overrides,
  })

  return import('./image')
}

function createBackend(privateURL = 'https://origin.example/assets/cat.png?token=a b') {
  return {
    headObject: vi.fn().mockResolvedValue({
      cacheControl: 'max-age=3600',
      contentLength: 123,
      eTag: '"source-etag"',
      lastModified: new Date('2022-10-01T00:00:00.000Z'),
      mimetype: 'image/jpeg',
      size: 123,
    }),
    privateAssetUrl: vi.fn().mockResolvedValue(privateURL),
  } as unknown as StorageBackendAdapter
}

function createRequest(headers: FastifyRequest['headers'] = {}) {
  return { headers } as FastifyRequest
}

function createReply() {
  const reply = {
    header: vi.fn().mockReturnThis(),
    send: vi.fn().mockReturnThis(),
    status: vi.fn().mockReturnThis(),
  }

  return reply
}

function createRenderOptions(signal = new AbortController().signal) {
  return {
    bucket: 'bucket',
    key: 'folder/cat.png',
    signal,
    version: 'version',
  }
}

function stubSuccessfulImageFetch(headers: Record<string, string> = {}) {
  const fetchMock = vi.fn<typeof fetch>(async () => {
    return new Response('rendered-body', {
      headers: {
        'content-length': '13',
        'content-type': 'image/webp',
        ...headers,
      },
    })
  })
  vi.stubGlobal('fetch', fetchMock)
  return fetchMock
}

async function expectMappedImgproxyError(
  status: number,
  body: string,
  expected: Record<string, unknown>
) {
  vi.stubGlobal('fetch', vi.fn<typeof fetch>().mockResolvedValue(new Response(body, { status })))

  const { ImageRenderer } = await loadRendererModule()

  await expect(
    new ImageRenderer(createBackend('local:///tmp/cat.png')).getAsset(
      createRequest(),
      createRenderOptions()
    )
  ).rejects.toMatchObject(expected)
}

async function useUndiciMockAgent() {
  const actualUndici = await vi.importActual<typeof import('undici')>('undici')
  vi.stubGlobal('fetch', actualUndici.fetch)

  let mockAgent: import('undici').MockAgent | undefined

  vi.doMock('undici', async () => {
    const actual = await vi.importActual<typeof import('undici')>('undici')
    mockAgent = new actual.MockAgent()
    mockAgent.disableNetConnect()

    const Agent = vi.fn(function () {
      return mockAgent
    })

    return {
      ...actual,
      Agent,
    }
  })

  return {
    async close() {
      await mockAgent?.close()
    },
    getMockAgent() {
      if (!mockAgent) {
        throw new Error('MockAgent has not been created')
      }

      return mockAgent
    },
  }
}

afterEach(() => {
  vi.doUnmock('undici')
  vi.useRealTimers()
})

describe('ImageRenderer dimension clamping', () => {
  it.each([
    [
      'scales oversized landscape cover box proportionally (default resize)',
      { min: 1, max: 2000 },
      { width: 2500, height: 1250 },
      ['height:1000', 'width:2000', 'resizing_type:fill'],
    ],
    [
      'scales oversized portrait cover box proportionally',
      { min: 1, max: 2000 },
      { width: 1250, height: 2500, resize: 'cover' as const },
      ['height:2000', 'width:1000', 'resizing_type:fill'],
    ],
    [
      'scales oversized fill box proportionally',
      { min: 1, max: 2000 },
      { width: 2500, height: 1250, resize: 'fill' as const },
      ['height:1000', 'width:2000', 'resizing_type:force'],
    ],
    [
      'scales when both dimensions exceed max',
      { min: 1, max: 2000 },
      { width: 4000, height: 3000, resize: 'cover' as const },
      ['height:1500', 'width:2000', 'resizing_type:fill'],
    ],
    [
      'rounds scaled dimension to nearest pixel',
      { min: 1, max: 3000 },
      { width: 3840, height: 2160, resize: 'cover' as const },
      ['height:1688', 'width:3000', 'resizing_type:fill'],
    ],
    [
      'clamps extreme aspect ratio to at least 1 even when min is 0',
      { min: 0, max: 2000 },
      { width: 200000, height: 10, resize: 'cover' as const },
      ['height:1', 'width:2000', 'resizing_type:fill'],
    ],
    [
      'respects custom min floor on extreme downscale and simultaneous min/max violation',
      { min: 16, max: 2000 },
      { width: 3000, height: 8, resize: 'cover' as const },
      ['height:16', 'width:2000', 'resizing_type:fill'],
    ],
    [
      'scales undersized landscape box up proportionally to min',
      { min: 16, max: 2000 },
      { width: 8, height: 4, resize: 'cover' as const },
      ['height:16', 'width:32', 'resizing_type:fill'],
    ],
    [
      'scales undersized portrait box up proportionally to min',
      { min: 16, max: 2000 },
      { width: 4, height: 8, resize: 'cover' as const },
      ['height:32', 'width:16', 'resizing_type:fill'],
    ],
    [
      'caps proportional upscale at max',
      { min: 16, max: 2000 },
      { width: 1500, height: 8, resize: 'cover' as const },
      ['height:16', 'width:2000', 'resizing_type:fill'],
    ],
    [
      'clamps contain per-axis to preserve the non-exceeding bound',
      { min: 1, max: 2000 },
      { width: 2500, height: 1250, resize: 'contain' as const },
      ['height:1250', 'width:2000', 'resizing_type:fit'],
    ],
    [
      'clamps single-axis width and treats zero height as omitted',
      { min: 1, max: 2000 },
      { width: 2500, height: 0 },
      ['width:2000', 'resizing_type:fit'],
    ],
    ['omits both axes when both are zero', { min: 1, max: 2000 }, { width: 0, height: 0 }, []],
    [
      'leaves in-range dimensions unchanged',
      { min: 16, max: 2000 },
      { width: 400, height: 200, resize: 'cover' as const },
      ['height:200', 'width:400', 'resizing_type:fill'],
    ],
  ])('%s', async (_label, size, options, expected) => {
    const { ImageRenderer } = await loadRendererModule({ imgLimits: { size } })

    expect(ImageRenderer.applyTransformation(options)).toEqual(expected)
  })

  it('sends proportionally clamped dimensions to imgproxy and shares the representation ETag', async () => {
    const fetchMock = stubSuccessfulImageFetch()
    const { ImageRenderer } = await loadRendererModule({
      imgLimits: { size: { min: 1, max: 2000 } },
    })

    const renderWith = async (width: number, height: number) => {
      const result = await new ImageRenderer(createBackend())
        .setTransformations({ width, height, resize: 'cover' })
        .getAsset(createRequest(), createRenderOptions())
      await readStream(result.body)
      return result
    }

    const oversized = await renderWith(2500, 1250)
    const equivalent = await renderWith(2000, 1000)
    const distinct = await renderWith(2000, 1250)

    expect(fetchMock.mock.calls[0]?.[0]).toContain(
      '/public/height:1000/width:2000/resizing_type:fill/plain/'
    )
    expect(oversized.metadata.eTag).toBeDefined()
    expect(oversized.metadata.eTag).toBe(equivalent.metadata.eTag)
    expect(oversized.metadata.eTag).not.toBe(distinct.metadata.eTag)
  })

  for (const axis of ['width', 'height'] as const) {
    it.each([undefined, 'cover', 'contain', 'fill'] as const)(
      `fits ${axis}-only renders with resize=%s and matches the signed ETag`,
      async (resize) => {
        stubSuccessfulImageFetch()
        const { ImageRenderer } = await loadRendererModule()
        const withZero =
          axis === 'width' ? { width: 400, height: 0, resize } : { width: 0, height: 400, resize }
        const signed = ImageRenderer.applyTransformation(withZero, true)
        expect(signed).toEqual([`${axis}:400`, `resize:${resize}`])

        const direct = await new ImageRenderer(createBackend())
          .setTransformations(withZero)
          .getAsset(createRequest(), createRenderOptions())
        await readStream(direct.body)

        const redeemed = await new ImageRenderer(createBackend())
          .setTransformationsFromString(signed.join(','))
          .getAsset(createRequest(), createRenderOptions())
        await readStream(redeemed.body)

        const omitted = ImageRenderer.applyTransformation({ [axis]: 400, resize })
        expect(omitted).toEqual([`${axis}:400`, 'resizing_type:fit'])
        expect(direct.transformations).toEqual(omitted)
        expect(redeemed.transformations).toEqual(omitted)
        expect(redeemed.metadata.eTag).toBeDefined()
        expect(redeemed.metadata.eTag).toBe(direct.metadata.eTag)
      }
    )
  }

  it('round-trips proportionally clamped signed URLs idempotently', async () => {
    stubSuccessfulImageFetch()
    const { ImageRenderer } = await loadRendererModule({
      imgLimits: { size: { min: 1, max: 2000 } },
    })

    const coverSigned = ImageRenderer.applyTransformation(
      { width: 2500, height: 1250, resize: 'cover' },
      true
    ).join(',')
    expect(coverSigned).toBe('height:1000,width:2000,resize:cover')

    const renderer = new ImageRenderer(createBackend()).setTransformationsFromString(coverSigned)
    const result = await renderer.getAsset(createRequest(), createRenderOptions())
    expect(result.transformations).toEqual(['height:1000', 'width:2000', 'resizing_type:fill'])
    await expect(readStream(result.body)).resolves.toBe('rendered-body')
  })
})

describe('ImageRenderer gravity transformations', () => {
  const directionalGravityCases = [
    ['no', undefined, undefined, 'gravity:no'],
    ['so', 0.25, 0.75, 'gravity:so:0.25:0.75'],
    ['ea', 12, undefined, 'gravity:ea:12:0'],
    ['we', undefined, 12, 'gravity:we:0:12'],
    ['noea', -12, 4, 'gravity:noea:-12:4'],
    ['nowe', 0, 0, 'gravity:nowe:0:0'],
    ['soea', 0.25, 12, 'gravity:soea:0.25:12'],
    ['sowe', -0.25, -0.5, 'gravity:sowe:-0.25:-0.5'],
    ['ce', undefined, undefined, 'gravity:ce'],
  ] as const

  for (const [gravity, xOffset, yOffset, expected] of directionalGravityCases) {
    it(`emits directional gravity ${gravity}`, async () => {
      const { ImageRenderer } = await loadRendererModule()

      expect(
        ImageRenderer.applyTransformation({
          gravity,
          x_offset: xOffset,
          y_offset: yOffset,
        })
      ).toEqual([expected])
    })
  }

  it('emits smart gravity without coordinates and ignores supplied offsets', async () => {
    const { ImageRenderer } = await loadRendererModule()

    expect(
      ImageRenderer.applyTransformation({ gravity: 'sm', x_offset: 12, y_offset: -4 })
    ).toEqual(['gravity:sm'])
  })

  it.each([
    [0, 0],
    [0, 1],
    [1, 0],
    [1, 1],
  ])('accepts focal point boundary coordinates %s:%s', async (xOffset, yOffset) => {
    const { ImageRenderer } = await loadRendererModule()

    expect(
      ImageRenderer.applyTransformation({
        gravity: 'fp',
        x_offset: xOffset,
        y_offset: yOffset,
      })
    ).toEqual([`gravity:fp:${xOffset}:${yOffset}`])
  })

  it('rejects missing, non-finite, and out-of-range focal point coordinates', async () => {
    const { ImageRenderer } = await loadRendererModule()
    const invalidCoordinates = [
      [undefined, 0.5],
      [0.5, undefined],
      [Number.NaN, 0.5],
      [0.5, Number.POSITIVE_INFINITY],
      [-0.1, 0.5],
      [0.5, 1.1],
    ] as const

    for (const [xOffset, yOffset] of invalidCoordinates) {
      expect(() =>
        ImageRenderer.applyTransformation({
          gravity: 'fp',
          x_offset: xOffset,
          y_offset: yOffset,
        })
      ).toThrow('Focal point requires x and y coordinates within 0-1 range')
    }
  })

  describe('signed gravity transformations', () => {
    beforeEach(() => {
      stubSuccessfulImageFetch()
    })

    it.each([
      [{ gravity: 'fp', x_offset: 0.5, y_offset: 0.75 }, 'gravity:fp:0.5:0.75'],
      [{ gravity: 'no', x_offset: 12, y_offset: -4 }, 'gravity:no:12:-4'],
      [{ gravity: 'sm', x_offset: 12, y_offset: -4 }, 'gravity:sm'],
      [{ gravity: 'ce' }, 'gravity:ce'],
    ] as const)('round-trips transformation %s', async (options, expected) => {
      const { ImageRenderer } = await loadRendererModule()
      const signedTransformations = ImageRenderer.applyTransformation(options, true).join(',')
      const renderer = new ImageRenderer(createBackend()).setTransformationsFromString(
        signedTransformations
      )

      const result = await renderer.getAsset(createRequest(), createRenderOptions())

      expect(signedTransformations).toBe(expected)
      expect(result.transformations).toEqual([expected])
      await expect(readStream(result.body)).resolves.toBe('rendered-body')
    })

    it('ignores non-finite compound offsets', async () => {
      const { ImageRenderer } = await loadRendererModule()
      const renderer = new ImageRenderer(createBackend()).setTransformationsFromString(
        'gravity:no:NaN:Infinity'
      )

      const result = await renderer.getAsset(createRequest(), createRenderOptions())

      expect(result.transformations).toEqual(['gravity:no'])
      await expect(readStream(result.body)).resolves.toBe('rendered-body')
    })
  })
})

describe('ImageRenderer fetch client', () => {
  it.each([
    ['local:///tmp/cat.png', '/public/plain/local%3A%2F%2F%2Ftmp%2Fcat.png'],
    ['local:///tmp/cat@2x.png', '/public/plain/local%3A%2F%2F%2Ftmp%2Fcat%402x.png'],
    ['local:///tmp/cat@@2x.png', '/public/plain/local%3A%2F%2F%2Ftmp%2Fcat%40%402x.png'],
  ])(
    'streams %s through native fetch without exposing imgproxy delimiters',
    async (source, expectedPath) => {
      const receivedPaths: Array<string | undefined> = []
      const server = createServer((req, res) => {
        receivedPaths.push(req.url)
        res.writeHead(200, { 'content-type': 'image/webp', 'content-length': '13' })
        res.end('rendered-body')
      })
      await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
      vi.doUnmock('undici')
      vi.stubGlobal('fetch', nativeFetch)
      const fetchSpy = vi.spyOn(globalThis, 'fetch')
      try {
        const { ImageRenderer } = await loadRendererModule(
          { imgProxyURL: `http://127.0.0.1:${(server.address() as AddressInfo).port}` },
          { mockUndici: false }
        )
        const result = await new ImageRenderer(createBackend(source)).getAsset(
          createRequest(),
          createRenderOptions()
        )
        await expect(readStream(result.body)).resolves.toBe('rendered-body')
        expect(receivedPaths).toEqual([expectedPath])
      } finally {
        const init = fetchSpy.mock.calls[0]?.[1] as
          | { dispatcher?: import('undici').Dispatcher }
          | undefined
        await init?.dispatcher?.destroy()
        server.closeAllConnections()
        await new Promise<void>((resolve) => server.close(() => resolve()))
      }
    }
  )

  it.each([
    // `@` in a bucket or folder segment, not only in the file name
    [
      'local:///tmp/team@acme/cat.png',
      '/base/public/plain/local%3A%2F%2F%2Ftmp%2Fteam%40acme%2Fcat.png',
    ],
    [
      'local:///tmp/team@acme/cat@2x.png',
      '/base/public/plain/local%3A%2F%2F%2Ftmp%2Fteam%40acme%2Fcat%402x.png',
    ],
    // a space and `+` reach imgproxy encoded and decode back to the same path
    ['local:///tmp/my cat+dog.png', '/base/public/plain/local%3A%2F%2F%2Ftmp%2Fmy%20cat%2Bdog.png'],
  ])('requests local source %s from imgproxy as %s', async (source, expectedPath) => {
    const fetchMock = stubSuccessfulImageFetch()

    const { ImageRenderer } = await loadRendererModule()
    const result = await new ImageRenderer(createBackend(source)).getAsset(
      createRequest(),
      createRenderOptions()
    )

    expect(fetchMock).toHaveBeenCalledTimes(1)
    expect(new URL(String(fetchMock.mock.calls[0][0])).pathname).toBe(expectedPath)

    await expect(readStream(result.body)).resolves.toBe('rendered-body')
  })

  it('fetches the transformed image with native fetch and maps the streamed response metadata', async () => {
    const fetchMock = stubSuccessfulImageFetch({
      'last-modified': 'Wed, 12 Oct 2022 11:17:02 GMT',
    })

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend()).setTransformations({
      format: 'webp',
      width: 100,
    })

    const result = await renderer.getAsset(
      createRequest({ accept: 'image/avif,image/webp' }),
      createRenderOptions()
    )

    expect(fetchMock).toHaveBeenCalledTimes(1)

    const [url, init] = fetchMock.mock.calls[0]
    expect(url).toBe(
      'https://imgproxy.example.test/base/public/width:100/resizing_type:fit/format:webp/plain/https%3A%2F%2Forigin.example%2Fassets%2Fcat.png%3Ftoken%3Da%20b'
    )
    expect(init).toMatchObject({
      method: 'GET',
      signal: expect.any(AbortSignal),
    })
    expect(init?.headers).toBeInstanceOf(Headers)
    expect((init?.headers as Headers)?.get('accept')).toBe('image/avif,image/webp')

    await expect(readStream(result.body)).resolves.toBe('rendered-body')
    expect(result.metadata).toMatchObject({
      cacheControl: 'max-age=3600',
      contentLength: 13,
      eTag: expect.stringMatching(/^W\/"source-etag-[\w-]{16}"$/),
      httpStatusCode: 200,
      lastModified: new Date('2022-10-12T11:17:02.000Z'),
      mimetype: 'image/webp',
      size: 13,
    })
    expect(result.transformations).toEqual(['width:100', 'resizing_type:fit', 'format:webp'])
  })

  it.each([{}, { format: 'webp' as const }])(
    'sends Vary: Accept when the rendered format can follow the Accept header %j',
    async (format) => {
      stubSuccessfulImageFetch()

      const { ImageRenderer } = await loadRendererModule()
      const reply = createReply()
      await new ImageRenderer(createBackend())
        .setTransformations({ width: 100, ...format })
        .render(
          createRequest({ accept: 'image/avif,image/webp' }),
          reply as never,
          createRenderOptions()
        )

      expect(reply.status).toHaveBeenCalledWith(200)
      expect(Object.fromEntries(reply.header.mock.calls)).toMatchObject({ Vary: 'Accept' })
    }
  )

  it('strips text/html from Accept headers forwarded to imgproxy', async () => {
    const fetchMock = stubSuccessfulImageFetch()

    const { ImageRenderer } = await loadRendererModule()
    await new ImageRenderer(createBackend()).setTransformations({ width: 100 }).getAsset(
      createRequest({
        accept:
          'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8',
      }),
      createRenderOptions()
    )

    expect((fetchMock.mock.calls[0][1]?.headers as Headers)?.get('accept')).toBe(
      'application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8'
    )
  })

  it('omits Accept header when client only sends text/html', async () => {
    const fetchMock = stubSuccessfulImageFetch()

    const { ImageRenderer } = await loadRendererModule()
    await new ImageRenderer(createBackend())
      .setTransformations({ width: 100 })
      .getAsset(createRequest({ accept: 'text/html;q=0.9' }), createRenderOptions())

    expect((fetchMock.mock.calls[0][1]?.headers as Headers)?.get('accept')).toBeNull()
  })

  it('does not send Vary or forward Accept when the origin format is requested', async () => {
    const fetchMock = stubSuccessfulImageFetch()

    const { ImageRenderer } = await loadRendererModule()
    const reply = createReply()
    await new ImageRenderer(createBackend())
      .setTransformations({ width: 100, format: 'origin' })
      .render(
        createRequest({ accept: 'image/avif,image/webp' }),
        reply as never,
        createRenderOptions()
      )

    expect(reply.status).toHaveBeenCalledWith(200)
    expect((fetchMock.mock.calls[0][1]?.headers as Headers)?.get('accept')).toBeNull()
    expect(reply.header).not.toHaveBeenCalledWith('Vary', expect.anything())
  })

  it.each(['gzip', 'identity'])(
    'rejects HEAD content encoding %s without calling imgproxy',
    async (contentEncoding) => {
      const fetchMock = stubSuccessfulImageFetch()
      const backend = createBackend()
      vi.mocked(backend.headObject).mockResolvedValue({
        cacheControl: 'max-age=3600',
        contentEncoding,
        contentLength: 123,
        eTag: '"source-etag"',
        mimetype: 'image/jpeg',
        size: 123,
      })

      const { ImageRenderer } = await loadRendererModule()

      await expect(
        new ImageRenderer(backend).getAsset(createRequest(), createRenderOptions())
      ).rejects.toMatchObject({
        code: 'InvalidRequest',
        httpStatusCode: 400,
        message: 'Cannot transform a content-encoded object',
      })
      expect(fetchMock).not.toHaveBeenCalled()
    }
  )

  it.each([
    [{ cacheControl: 'max-age=60', contentEncoding: 1 }, 'max-age=60'],
    [{}, 'no-cache'],
    [{ contentEncoding: 'identity' }, 'no-cache'],
    [{ contentEncoding: ' AWS-CHUNKED, identity ' }, 'no-cache'],
  ])('uses object metadata %j without headObject', async (metadata, cacheControl) => {
    const fetchMock = stubSuccessfulImageFetch()
    const backend = createBackend()
    const { ImageRenderer } = await loadRendererModule()

    const result = await new ImageRenderer(backend).getAsset(createRequest(), {
      ...createRenderOptions(),
      object: { metadata: { eTag: '"db-etag"', ...metadata } },
    } as never)

    expect(backend.headObject).not.toHaveBeenCalled()
    expect(fetchMock).toHaveBeenCalledOnce()
    expect(result.metadata.eTag).toMatch(/^W\/"db-etag-[\w-]{16}"$/)
    expect(result.metadata.cacheControl).toBe(cacheControl)
  })

  it.each([null, { mimetype: 'image/png', size: 1 }, { eTag: '' }])(
    'falls back to headObject when object metadata has no eTag: %j',
    async (metadata) => {
      stubSuccessfulImageFetch()
      const backend = createBackend()
      const { ImageRenderer } = await loadRendererModule()

      const result = await new ImageRenderer(backend).getAsset(createRequest(), {
        ...createRenderOptions(),
        object: { metadata },
      } as never)

      expect(backend.headObject).toHaveBeenCalledTimes(1)
      expect(result.metadata.eTag).toMatch(/^W\/"source-etag-[\w-]{16}"$/)
      expect(result.metadata.cacheControl).toBe('max-age=3600')
    }
  )

  it.each(['gzip', 'identity, gzip'])(
    'rejects object metadata content encoding %s',
    async (contentEncoding) => {
      const fetchMock = stubSuccessfulImageFetch()
      const backend = createBackend()
      const { ImageRenderer } = await loadRendererModule()

      await expect(
        new ImageRenderer(backend).getAsset(createRequest(), {
          ...createRenderOptions(),
          object: { metadata: { eTag: '"db-etag"', contentEncoding } },
        } as never)
      ).rejects.toMatchObject({ httpStatusCode: 400 })
      expect(backend.headObject).not.toHaveBeenCalled()
      expect(fetchMock).not.toHaveBeenCalled()
    }
  )

  describe('If-None-Match', () => {
    type IfNoneMatchRenderOptions = {
      backend?: StorageBackendAdapter
      expires?: string
      format?: 'origin' | 'webp'
      imgProxyEtagBuster?: string
      maxResolution?: number
      object?: { metadata: Record<string, unknown> }
      signedTransformations?: string
      width?: number
    }

    async function render(
      headers: FastifyRequest['headers'],
      {
        backend = createBackend(),
        expires,
        format,
        imgProxyEtagBuster,
        maxResolution,
        object,
        signedTransformations,
        width = 100,
      }: IfNoneMatchRenderOptions = {}
    ) {
      const fetchMock = stubSuccessfulImageFetch()
      const { ImageRenderer } = await loadRendererModule(
        imgProxyEtagBuster !== undefined ? { imgProxyEtagBuster } : undefined
      )
      const reply = createReply()
      const renderer = new ImageRenderer(backend).setLimits({ maxResolution })
      if (signedTransformations !== undefined) {
        renderer.setTransformationsFromString(signedTransformations)
      } else {
        renderer.setTransformations({ width, ...(format && { format }) })
      }
      await renderer.render(createRequest(headers), reply as never, {
        ...createRenderOptions(),
        ...(expires ? { expires } : {}),
        ...(object ? { object: object as never } : {}),
      })
      return {
        backend,
        fetchMock,
        reply,
        headers: Object.fromEntries(reply.header.mock.calls),
      }
    }

    async function currentETag(accept: string, options: IfNoneMatchRenderOptions = {}) {
      const { headers } = await render({ accept }, options)
      return headers.ETag as string
    }

    async function injectRender(
      backend: StorageBackendAdapter,
      headers: FastifyRequest['headers']
    ) {
      const { ImageRenderer } = await loadRendererModule()
      const app = Fastify()
      app.get('/', (request, reply) =>
        new ImageRenderer(backend).render(request, reply, createRenderOptions())
      )
      try {
        return await app.inject({ url: '/', headers })
      } finally {
        await app.close()
      }
    }

    it.each([(e: string) => e, (e: string) => e.slice(2), (e: string) => `"stale", ${e}`])(
      'returns 304 without calling privateAssetUrl or imgproxy for the representation ETag',
      async (variant) => {
        const eTag = await currentETag('image/webp')
        const { backend, fetchMock, reply, headers } = await render({
          accept: 'image/webp',
          'if-none-match': variant(eTag),
        })

        expect(reply.status).toHaveBeenCalledWith(304)
        expect(headers).toMatchObject({
          'Cache-Control': 'max-age=3600',
          ETag: eTag,
          Vary: 'Accept',
          'X-Transformations': 'width:100,resizing_type:fit',
        })
        expect(backend.privateAssetUrl).not.toHaveBeenCalled()
        expect(fetchMock).not.toHaveBeenCalled()
      }
    )

    it.each<[string, (eTag: string) => FastifyRequest['headers'], string]>([
      [
        'raw source ETag',
        () => ({ 'if-none-match': '"source-etag"' }),
        'max-age=3600, stale-while-revalidate=30',
      ],
      [
        'stale ETag',
        () => ({ 'if-none-match': '"stale"' }),
        'max-age=3600, stale-while-revalidate=30',
      ],
      ['If-Match: * without If-None-Match', () => ({ 'if-match': '*' }), 'max-age=3600'],
      [
        'invalid If-Unmodified-Since date',
        () => ({ 'if-unmodified-since': 'not-a-date' }),
        'max-age=3600',
      ],
      [
        'numeric non-HTTP If-Unmodified-Since',
        () => ({ 'if-unmodified-since': '0' }),
        'max-age=3600',
      ],
    ])('calls imgproxy for %s', async (_label, buildHeaders, expectedCacheControl) => {
      const eTag = await currentETag('image/webp')
      const { fetchMock, reply, headers } = await render(buildHeaders(eTag))

      expect(reply.status).toHaveBeenCalledWith(200)
      expect(headers['Cache-Control']).toBe(expectedCacheControl)
      expect(fetchMock).toHaveBeenCalledTimes(1)
    })

    it.each<[string, FastifyRequest['headers']]>([
      ['If-None-Match: *', { accept: 'image/webp', 'if-none-match': '*' }],
      [
        'If-Match: * with If-None-Match: *',
        { accept: 'image/webp', 'if-match': '*', 'if-none-match': '*' },
      ],
    ])(
      'returns 304 after imgproxy confirms the representation for %s',
      async (_label, reqHeaders) => {
        const eTag = await currentETag('image/webp')
        const lastModified = 'Wed, 12 Oct 2022 11:17:02 GMT'
        const cancel = vi.fn()
        const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
          new Response(new ReadableStream({ cancel }), {
            headers: {
              'content-length': '13',
              'content-type': 'image/webp',
              'last-modified': lastModified,
            },
          })
        )
        vi.stubGlobal('fetch', fetchMock)

        const { ImageRenderer } = await loadRendererModule()
        const reply = createReply()
        await new ImageRenderer(createBackend())
          .setTransformations({ width: 100 })
          .render(createRequest(reqHeaders), reply as never, createRenderOptions())
        const headers = Object.fromEntries(reply.header.mock.calls)

        expect(reply.status).toHaveBeenCalledWith(304)
        expect(headers).toMatchObject({
          'Cache-Control': 'max-age=3600',
          ETag: eTag,
          'Last-Modified': lastModified,
          Vary: 'Accept',
          'X-Transformations': 'width:100,resizing_type:fit',
        })
        expect(fetchMock).toHaveBeenCalledTimes(1)
        expect(cancel).toHaveBeenCalledTimes(1)
      }
    )

    it('surfaces imgproxy failures for wildcard If-None-Match', async () => {
      const fetchMock = vi
        .fn<typeof fetch>()
        .mockResolvedValue(new Response('Source image type not supported', { status: 422 }))
      vi.stubGlobal('fetch', fetchMock)
      const { ImageRenderer } = await loadRendererModule()

      await expect(
        new ImageRenderer(createBackend())
          .setTransformations({ width: 100 })
          .render(
            createRequest({ accept: 'image/webp', 'if-none-match': '*' }),
            createReply() as never,
            createRenderOptions()
          )
      ).rejects.toMatchObject({
        httpStatusCode: 400,
        message: 'The source image is invalid or unsupported for rendering',
      })
      expect(fetchMock).toHaveBeenCalledTimes(1)
    })

    it.each<[string, (eTag: string) => FastifyRequest['headers'], IfNoneMatchRenderOptions?]>([
      [
        'stale If-Match with matching If-None-Match',
        (eTag) => ({ accept: 'image/webp', 'if-match': '"stale"', 'if-none-match': eTag }),
      ],
      [
        'weak If-Match matching representation ETag',
        (eTag) => ({ accept: 'image/webp', 'if-match': eTag, 'if-none-match': eTag }),
      ],
      [
        'strong If-Match matching weak representation ETag',
        (eTag) => ({ accept: 'image/webp', 'if-match': eTag.slice(2), 'if-none-match': eTag }),
      ],
      ['empty If-Match', () => ({ 'if-match': '' })],
      [
        'stale If-Unmodified-Since from headObject',
        (eTag) => ({
          accept: 'image/webp',
          'if-unmodified-since': 'Fri, 30 Sep 2022 23:59:59 GMT',
          'if-none-match': eTag,
        }),
      ],
      [
        'stale If-Unmodified-Since ignoring newer object metadata timestamp',
        (eTag) => ({
          accept: 'image/webp',
          'if-unmodified-since': 'Fri, 30 Sep 2022 23:59:59 GMT',
          'if-none-match': eTag,
        }),
        { object: { metadata: { eTag: '"db-etag"', lastModified: '2020-01-01T00:00:00.000Z' } } },
      ],
    ])(
      'rejects with 412 without calling privateAssetUrl or imgproxy for %s',
      async (_label, buildHeaders, options = {}) => {
        const eTag = await currentETag('image/webp', options)
        const backend = createBackend()
        const fetchMock = stubSuccessfulImageFetch()
        const { ImageRenderer } = await loadRendererModule()

        await expect(
          new ImageRenderer(backend)
            .setTransformations({ width: 100 })
            .render(createRequest(buildHeaders(eTag)), createReply() as never, {
              ...createRenderOptions(),
              ...(options.object ? { object: options.object as never } : {}),
            })
        ).rejects.toMatchObject({ httpStatusCode: 412, code: ErrorCode.PreconditionFailed })

        expect(backend.privateAssetUrl).not.toHaveBeenCalled()
        expect(fetchMock).not.toHaveBeenCalled()
      }
    )

    it.each<[string, (eTag: string) => FastifyRequest['headers'], IfNoneMatchRenderOptions?]>([
      [
        'If-Match: * ignoring stale If-Unmodified-Since',
        (eTag) => ({
          accept: 'image/webp',
          'if-match': '*',
          'if-unmodified-since': 'Fri, 30 Sep 2022 23:59:59 GMT',
          'if-none-match': eTag,
        }),
      ],
      [
        'passing If-Unmodified-Since using backend Last-Modified while keeping DB ETag',
        (eTag) => ({
          accept: 'image/webp',
          'if-unmodified-since': 'Sat, 01 Oct 2022 00:00:00 GMT',
          'if-none-match': eTag,
        }),
        {
          object: {
            metadata: { eTag: '"db-etag"', lastModified: '2022-10-01T00:00:02.000Z' },
          },
        },
      ],
    ])(
      'returns 304 when earlier preconditions pass (%s)',
      async (_label, buildHeaders, options = {}) => {
        const eTag = await currentETag('image/webp', options)
        const { backend, fetchMock, reply } = await render(buildHeaders(eTag), options)

        expect(reply.status).toHaveBeenCalledWith(304)
        expect(backend.privateAssetUrl).not.toHaveBeenCalled()
        expect(fetchMock).not.toHaveBeenCalled()
      }
    )

    it.each<[string, string, IfNoneMatchRenderOptions, string, IfNoneMatchRenderOptions]>([
      ['Accept avif vs webp', 'image/webp', {}, 'image/avif', {}],
      ['Accept jxl added', 'image/avif,image/webp', {}, 'image/avif,image/webp,image/jxl', {}],
      [
        'explicit format=webp with different Accept',
        'image/webp',
        { format: 'webp' },
        'image/avif,image/webp',
        { format: 'webp' },
      ],
      ['transformations differ', 'image/webp', { width: 100 }, 'image/webp', { width: 1000 }],
      [
        'source object ETag changes',
        'image/webp',
        { object: { metadata: { eTag: '"source-v1"' } } },
        'image/webp',
        { object: { metadata: { eTag: '"source-v2"' } } },
      ],
      [
        'maxResolution differs',
        'image/webp',
        { maxResolution: 100 },
        'image/webp',
        { maxResolution: 200 },
      ],
      ['imgProxyEtagBuster differs', 'image/webp', {}, 'image/webp', { imgProxyEtagBuster: '2' }],
    ])(
      'invalidates ETag and calls imgproxy when %s',
      async (_label, initialAccept, initialOptions, nextAccept, nextOptions) => {
        const eTag = await currentETag(initialAccept, initialOptions)
        const { fetchMock, reply, headers } = await render(
          { accept: nextAccept, 'if-none-match': eTag },
          nextOptions
        )

        expect(reply.status).toHaveBeenCalledWith(200)
        expect(headers.ETag).not.toBe(eTag)
        expect(fetchMock).toHaveBeenCalledTimes(1)
      }
    )

    it('omits Vary for the origin format and ignores Accept', async () => {
      const eTag = await currentETag('image/webp', { format: 'origin' })
      const { backend, fetchMock, reply, headers } = await render(
        { accept: 'image/avif', 'if-none-match': eTag },
        { format: 'origin' }
      )

      expect(reply.status).toHaveBeenCalledWith(304)
      expect(headers).not.toHaveProperty('Vary')
      expect(backend.privateAssetUrl).not.toHaveBeenCalled()
      expect(fetchMock).not.toHaveBeenCalled()
    })

    it('ignores Accept formats imgproxy does not negotiate', async () => {
      const eTag = await currentETag('image/avif,image/webp,image/jxl')
      const { fetchMock, reply } = await render({
        accept: 'image/avif,image/webp,image/jxl,image/heic',
        'if-none-match': eTag,
      })

      expect(reply.status).toHaveBeenCalledWith(304)
      expect(fetchMock).not.toHaveBeenCalled()
    })

    it('returns 304 from object metadata without headObject, privateAssetUrl, or imgproxy', async () => {
      const object = { metadata: { eTag: '"db-etag"' } }
      const eTag = await currentETag('', { object })
      const { backend, fetchMock, reply } = await render({ 'if-none-match': eTag }, { object })

      expect(reply.status).toHaveBeenCalledWith(304)
      expect(backend.headObject).not.toHaveBeenCalled()
      expect(backend.privateAssetUrl).not.toHaveBeenCalled()
      expect(fetchMock).not.toHaveBeenCalled()
    })

    it('preserves signed URL Expires and Cache-Control semantics on 304', async () => {
      const expires = 'Thu, 01 Jan 2099 00:00:00 GMT'
      const object = {
        metadata: { eTag: '"signed-etag"', cacheControl: 'public, max-age=3600, no-transform' },
      }
      const options = { expires, object, signedTransformations: 'width:100,format:origin' }
      const eTag = await currentETag('image/webp', options)
      const { backend, fetchMock, reply, headers } = await render(
        { accept: 'image/avif', 'if-none-match': eTag },
        options
      )

      expect(reply.status).toHaveBeenCalledWith(304)
      expect(headers).toMatchObject({
        'Cache-Control': 'no-transform',
        ETag: eTag,
        Expires: expires,
      })
      expect(headers).not.toHaveProperty('Vary')
      expect(backend.headObject).not.toHaveBeenCalled()
      expect(backend.privateAssetUrl).not.toHaveBeenCalled()
      expect(fetchMock).not.toHaveBeenCalled()
    })

    it('rejects content-encoded objects even when If-None-Match is present', async () => {
      const fetchMock = stubSuccessfulImageFetch()
      const backend = createBackend()
      const { ImageRenderer } = await loadRendererModule()

      await expect(
        new ImageRenderer(backend).getAsset(createRequest({ 'if-none-match': '*' }), {
          ...createRenderOptions(),
          object: { metadata: { eTag: '"db-etag"', contentEncoding: 'gzip' } },
        } as never)
      ).rejects.toMatchObject({ httpStatusCode: 400 })
      expect(backend.privateAssetUrl).not.toHaveBeenCalled()
      expect(fetchMock).not.toHaveBeenCalled()
    })

    it.each([undefined, '', '""'])(
      'omits ETag header and calls imgproxy when headObject eTag is %j',
      async (sourceETag) => {
        const fetchMock = stubSuccessfulImageFetch()
        const backend = createBackend()
        vi.mocked(backend.headObject).mockResolvedValue({
          cacheControl: 'max-age=3600',
          contentLength: 123,
          eTag: sourceETag as string,
          mimetype: 'image/jpeg',
          size: 123,
        })

        const response = await injectRender(backend, { 'if-none-match': '"stale"' })

        expect(response.statusCode).toBe(200)
        expect(response.headers).not.toHaveProperty('etag')
        expect(fetchMock).toHaveBeenCalledTimes(1)
      }
    )

    it('sends a bodyless 304 without Content-Type through Fastify', async () => {
      const fetchMock = stubSuccessfulImageFetch()
      const backend = createBackend()
      const first = await injectRender(backend, { accept: 'image/webp' })
      const eTag = first.headers.etag as string
      fetchMock.mockClear()
      vi.mocked(backend.privateAssetUrl).mockClear()

      const response = await injectRender(backend, { accept: 'image/webp', 'if-none-match': eTag })

      expect(response.statusCode).toBe(304)
      expect(response.headers).not.toHaveProperty('content-type')
      expect(response.headers.etag).toBe(eTag)
      expect(response.body).toBe('')
      expect(backend.privateAssetUrl).not.toHaveBeenCalled()
      expect(fetchMock).not.toHaveBeenCalled()
    })
  })

  it('coerces numeric string object metadata and passes through string metadata for head and info renderers', async () => {
    await loadRendererModule()
    const [{ HeadRenderer }, { InfoRenderer }] = await Promise.all([
      import('./head'),
      import('./info'),
    ])
    const object = {
      bucket_id: 'bucket',
      created_at: '2022-10-01T00:00:00.000Z',
      id: 'object-id',
      metadata: {
        cacheControl: 'max-age=3600',
        contentEncoding: 'gzip',
        contentLength: '123',
        contentRange: 'bytes 0-122/123',
        eTag: '"source-etag"',
        httpStatusCode: '206',
        lastModified: '2022-10-12T11:17:02.000Z',
        mimetype: 'image/webp',
        size: '123',
        xRobotsTag: 'noindex',
      },
      name: 'folder/cat.png',
      updated_at: '2022-10-12T11:17:02.000Z',
      user_metadata: { owner: 'test-user' },
      version: 'version',
    }

    const headAsset = await new HeadRenderer().getAsset(
      { headers: {}, query: {} } as never,
      {
        ...createRenderOptions(),
        object,
      } as never
    )
    const infoAsset = await new InfoRenderer().getAsset(
      { headers: {}, query: {} } as never,
      {
        ...createRenderOptions(),
        object,
      } as never
    )

    expect(headAsset.metadata).toMatchObject({
      contentEncoding: 'gzip',
      contentLength: 123,
      contentRange: 'bytes 0-122/123',
      httpStatusCode: 206,
      size: 123,
      xRobotsTag: 'noindex',
    })
    expect(infoAsset.body).toMatchObject({
      content_encoding: 'gzip',
      content_type: 'image/webp',
      size: 123,
    })
  })

  it('throws NoSuchKey when the head renderer has no object to render', async () => {
    await loadRendererModule()
    const { HeadRenderer } = await import('./head')

    await expect(
      new HeadRenderer().getAsset(
        { headers: {}, query: {} } as never,
        createRenderOptions() as never
      )
    ).rejects.toMatchObject({
      code: ErrorCode.NoSuchKey,
      error: 'not_found',
      httpStatusCode: 404,
      message: 'Object not found',
    })
  })

  it('drops invalid object lastModified metadata for head renderer responses', async () => {
    await loadRendererModule()
    const { HeadRenderer } = await import('./head')
    const headAsset = await new HeadRenderer().getAsset(
      { headers: {}, query: {} } as never,
      {
        ...createRenderOptions(),
        object: {
          metadata: {
            lastModified: 'not-a-date',
          },
        },
      } as never
    )

    expect(headAsset.metadata.lastModified).toBeUndefined()
  })

  it('does not emit empty Cache-Control headers when metadata has no cache control', async () => {
    await loadRendererModule()
    const [{ Renderer }, { HeadRenderer }, { InfoRenderer }] = await Promise.all([
      import('./renderer'),
      import('./head'),
      import('./info'),
    ])

    class TestRenderer extends Renderer {
      async getAsset() {
        return {
          body: Buffer.from('body'),
          metadata: {},
        }
      }
    }

    const assetReply = createReply()
    await new TestRenderer().render(createRequest(), assetReply as never, createRenderOptions())

    expect(assetReply.header).not.toHaveBeenCalledWith('Cache-Control', expect.anything())

    const headReply = createReply()
    await new HeadRenderer().render(
      { headers: {}, query: {} } as never,
      headReply as never,
      {
        ...createRenderOptions(),
        object: {
          metadata: {},
        },
      } as never
    )

    expect(headReply.header).not.toHaveBeenCalledWith('Cache-Control', expect.anything())

    const infoReply = createReply()
    await new InfoRenderer().render(
      { headers: {}, query: {} } as never,
      infoReply as never,
      {
        ...createRenderOptions(),
        object: {
          bucket_id: 'bucket',
          created_at: '2022-10-01T00:00:00.000Z',
          id: 'object-id',
          metadata: {},
          name: 'folder/cat.png',
          updated_at: '2022-10-12T11:17:02.000Z',
          user_metadata: null,
          version: 'version',
        },
      } as never
    )

    expect(infoReply.header).not.toHaveBeenCalledWith('Cache-Control', expect.anything())
  })

  it('serializes backend 404s through the shared error schema', async () => {
    await loadRendererModule()
    const { Renderer } = await import('./renderer')

    class MissingAssetRenderer extends Renderer {
      async getAsset(): Promise<never> {
        throw Object.assign(new Error('missing asset'), {
          $metadata: { httpStatusCode: 404 },
        })
      }
    }

    const app = Fastify()
    app.addSchema(errorSchema)
    app.get(
      '/missing',
      {
        schema: {
          response: {
            '4xx': { $ref: 'errorSchema#' },
          },
        },
      },
      async (request, reply) =>
        new MissingAssetRenderer().render(request, reply, createRenderOptions())
    )

    try {
      const response = await app.inject('/missing')

      expect(response.statusCode).toBe(400)
      expect(response.headers['cache-control']).toBe('no-store')
      expect(response.json()).toEqual({
        error: 'Not found',
        message: 'The resource was not found',
        statusCode: '404',
        code: ErrorCode.NoSuchKey,
      })
    } finally {
      await app.close()
    }
  })

  it('serializes caller aborts through the shared error schema', async () => {
    await loadRendererModule()
    const { Renderer } = await import('./renderer')

    class TestRenderer extends Renderer {
      async getAsset() {
        return {
          body: Buffer.from('body'),
          metadata: {},
        }
      }
    }

    const controller = new AbortController()
    controller.abort()

    const app = Fastify()
    app.addSchema(errorSchema)
    app.get(
      '/aborted',
      {
        schema: {
          response: {
            '4xx': { $ref: 'errorSchema#' },
          },
        },
      },
      async (request, reply) =>
        new TestRenderer().render(request, reply, createRenderOptions(controller.signal))
    )

    try {
      const response = await app.inject('/aborted')

      expect(response.statusCode).toBe(499)
      expect(response.json()).toEqual(REQUEST_ABORTED_RESPONSE)
    } finally {
      await app.close()
    }
  })

  it('streams Blob asset bodies instead of sending object payloads to Fastify', async () => {
    await loadRendererModule()
    const { Renderer } = await import('./renderer')

    class BlobRenderer extends Renderer {
      async getAsset() {
        return {
          body: new Blob(['blob-body']),
          metadata: {
            contentLength: 9,
            mimetype: 'text/plain',
          },
        }
      }
    }

    const app = Fastify()
    await app.register(blobResponse)
    app.get('/blob', async (request, reply) =>
      new BlobRenderer().render(request, reply, createRenderOptions())
    )

    try {
      const response = await app.inject('/blob')

      expect(response.statusCode).toBe(200)
      expect(response.headers['content-type']).toBe('text/plain')
      expect(response.body).toBe('blob-body')
    } finally {
      await app.close()
    }
  })

  it('omits nullish Cache-Control parts when only shared cache max-age applies', async () => {
    await loadRendererModule()
    const { Renderer } = await import('./renderer')

    class TestRenderer extends Renderer {
      protected sMaxAge = 60

      async getAsset() {
        return {
          body: Buffer.from('body'),
          metadata: {
            eTag: '"source-etag"',
          },
        }
      }
    }

    const reply = createReply()
    await new TestRenderer().render(
      createRequest({ 'if-none-match': '"source-etag"' }),
      reply as never,
      createRenderOptions()
    )

    expect(reply.header).toHaveBeenCalledWith('Cache-Control', 's-maxage=60')
    expect(reply.header).not.toHaveBeenCalledWith(
      'Cache-Control',
      expect.stringContaining('undefined')
    )
  })

  it('does not duplicate s-maxage already present in the object Cache-Control', async () => {
    await loadRendererModule()
    const { Renderer } = await import('./renderer')

    class TestRenderer extends Renderer {
      protected sMaxAge = 120

      async getAsset() {
        return {
          body: Buffer.from('body'),
          metadata: {
            eTag: '"current-etag"',
            cacheControl: 'public, max-age=3600, s-maxage=999',
          },
        }
      }
    }

    const reply = createReply()
    await new TestRenderer().render(
      createRequest({ 'if-none-match': '"stale-etag"' }),
      reply as never,
      createRenderOptions()
    )

    expect(reply.header).toHaveBeenCalledWith(
      'Cache-Control',
      'public, max-age=3600, s-maxage=999, stale-while-revalidate=30'
    )
  })

  it('does not add stale-while-revalidate/stale-if-error when unconfigured', async () => {
    await loadRendererModule()
    const { Renderer } = await import('./renderer')

    class TestRenderer extends Renderer {
      async getAsset() {
        return {
          body: Buffer.from('body'),
          metadata: {
            cacheControl: 'public, max-age=3600',
          },
        }
      }
    }

    const reply = createReply()
    await new TestRenderer().render(createRequest(), reply as never, createRenderOptions())

    expect(reply.header).toHaveBeenCalledWith('Cache-Control', 'public, max-age=3600')
  })

  it('adds configured stale-while-revalidate and stale-if-error alongside the object Cache-Control', async () => {
    await loadRendererModule({
      responseStaleWhileRevalidate: 120,
      responseStaleIfError: 300,
    })
    const { Renderer } = await import('./renderer')

    class TestRenderer extends Renderer {
      async getAsset() {
        return {
          body: Buffer.from('body'),
          metadata: {
            cacheControl: 'public, max-age=3600',
          },
        }
      }
    }

    const reply = createReply()
    await new TestRenderer().render(createRequest(), reply as never, createRenderOptions())

    expect(reply.header).toHaveBeenCalledWith(
      'Cache-Control',
      'public, max-age=3600, stale-while-revalidate=120, stale-if-error=300'
    )
  })

  it('configures stale-while-revalidate and stale-if-error independently', async () => {
    await loadRendererModule({
      responseStaleWhileRevalidate: 90,
    })
    const { Renderer } = await import('./renderer')

    class TestRenderer extends Renderer {
      async getAsset() {
        return {
          body: Buffer.from('body'),
          metadata: {
            cacheControl: 'public, max-age=3600',
          },
        }
      }
    }

    const reply = createReply()
    await new TestRenderer().render(createRequest(), reply as never, createRenderOptions())

    expect(reply.header).toHaveBeenCalledWith(
      'Cache-Control',
      'public, max-age=3600, stale-while-revalidate=90'
    )
  })

  it('uses the configured stale-while-revalidate instead of the default even when the etag mismatches', async () => {
    await loadRendererModule({
      responseStaleWhileRevalidate: 120,
    })
    const { Renderer } = await import('./renderer')

    class TestRenderer extends Renderer {
      async getAsset() {
        return {
          body: Buffer.from('body'),
          metadata: {
            eTag: '"current-etag"',
            cacheControl: 'public, max-age=3600',
          },
        }
      }
    }

    const reply = createReply()
    // A mismatched conditional request etag used to make the base Renderer
    // push its own hardcoded `stale-while-revalidate=30`. Once configured,
    // that default is superseded — the configured value applies uniformly
    // instead of being layered underneath it.
    await new TestRenderer().render(
      createRequest({ 'if-none-match': '"stale-etag"' }),
      reply as never,
      createRenderOptions()
    )

    expect(reply.header).toHaveBeenCalledWith(
      'Cache-Control',
      'public, max-age=3600, stale-while-revalidate=120'
    )
  })

  it('applies stale-if-error alongside the configured stale-while-revalidate on an etag mismatch', async () => {
    await loadRendererModule({
      responseStaleWhileRevalidate: 120,
      responseStaleIfError: 300,
    })
    const { Renderer } = await import('./renderer')

    class TestRenderer extends Renderer {
      async getAsset() {
        return {
          body: Buffer.from('body'),
          metadata: {
            eTag: '"current-etag"',
            cacheControl: 'public, max-age=3600',
          },
        }
      }
    }

    const reply = createReply()
    await new TestRenderer().render(
      createRequest({ 'if-none-match': '"stale-etag"' }),
      reply as never,
      createRenderOptions()
    )

    expect(reply.header).toHaveBeenCalledWith(
      'Cache-Control',
      'public, max-age=3600, stale-while-revalidate=120, stale-if-error=300'
    )
  })

  it('falls back to the default stale-while-revalidate on an etag mismatch when unconfigured', async () => {
    await loadRendererModule()
    const { Renderer } = await import('./renderer')

    class TestRenderer extends Renderer {
      async getAsset() {
        return {
          body: Buffer.from('body'),
          metadata: {
            eTag: '"current-etag"',
            cacheControl: 'public, max-age=3600',
          },
        }
      }
    }

    const reply = createReply()
    await new TestRenderer().render(
      createRequest({ 'if-none-match': '"stale-etag"' }),
      reply as never,
      createRenderOptions()
    )

    expect(reply.header).toHaveBeenCalledWith(
      'Cache-Control',
      'public, max-age=3600, stale-while-revalidate=30'
    )
  })

  it('does not duplicate a stale directive already present in the object Cache-Control', async () => {
    await loadRendererModule({
      responseStaleWhileRevalidate: 120,
      responseStaleIfError: 300,
    })
    const { Renderer } = await import('./renderer')

    class TestRenderer extends Renderer {
      async getAsset() {
        return {
          body: Buffer.from('body'),
          metadata: {
            cacheControl: 'public, max-age=3600, stale-while-revalidate=999',
          },
        }
      }
    }

    const reply = createReply()
    await new TestRenderer().render(createRequest(), reply as never, createRenderOptions())

    expect(reply.header).toHaveBeenCalledWith(
      'Cache-Control',
      'public, max-age=3600, stale-while-revalidate=999, stale-if-error=300'
    )
  })

  it('does not mistake a comma inside a quoted object Cache-Control value for a directive boundary', async () => {
    await loadRendererModule({
      responseStaleWhileRevalidate: 120,
      responseStaleIfError: 300,
    })
    const { Renderer } = await import('./renderer')

    class TestRenderer extends Renderer {
      async getAsset() {
        return {
          body: Buffer.from('body'),
          metadata: {
            cacheControl: 'private="Set-Cookie, X-Foo", stale-while-revalidate=999',
          },
        }
      }
    }

    const reply = createReply()
    await new TestRenderer().render(createRequest(), reply as never, createRenderOptions())

    expect(reply.header).toHaveBeenCalledWith(
      'Cache-Control',
      'private="Set-Cookie, X-Foo", stale-while-revalidate=999, stale-if-error=300'
    )
  })

  it('does not add stale-while-revalidate/stale-if-error to HeadRenderer or InfoRenderer responses', async () => {
    await loadRendererModule({
      responseStaleWhileRevalidate: 120,
      responseStaleIfError: 300,
    })
    const [{ HeadRenderer }, { InfoRenderer }] = await Promise.all([
      import('./head'),
      import('./info'),
    ])

    const headReply = createReply()
    await new HeadRenderer().render(
      { headers: {}, query: {} } as never,
      headReply as never,
      {
        ...createRenderOptions(),
        object: {
          metadata: {
            cacheControl: 'public, max-age=3600',
          },
        },
      } as never
    )

    expect(headReply.header).toHaveBeenCalledWith('Cache-Control', 'public, max-age=3600')

    const infoReply = createReply()
    await new InfoRenderer().render(
      { headers: {}, query: {} } as never,
      infoReply as never,
      {
        ...createRenderOptions(),
        object: {
          bucket_id: 'bucket',
          created_at: '2022-10-01T00:00:00.000Z',
          id: 'object-id',
          metadata: {
            cacheControl: 'public, max-age=3600',
          },
          name: 'folder/cat.png',
          updated_at: '2022-10-12T11:17:02.000Z',
          user_metadata: null,
          version: 'version',
        },
      } as never
    )

    expect(infoReply.header).toHaveBeenCalledWith('Cache-Control', 'public, max-age=3600')
  })

  it('does not duplicate must-revalidate already present in the object Cache-Control for HeadRenderer', async () => {
    await loadRendererModule()
    const { HeadRenderer } = await import('./head')

    const reply = createReply()
    await new HeadRenderer().render(
      { headers: { 'if-none-match': '"stale-etag"' }, query: {} } as never,
      reply as never,
      {
        ...createRenderOptions(),
        object: {
          metadata: {
            eTag: '"current-etag"',
            cacheControl: 'public, max-age=3600, must-revalidate',
          },
        },
      } as never
    )

    expect(reply.header).toHaveBeenCalledWith(
      'Cache-Control',
      'public, max-age=3600, must-revalidate'
    )
  })

  it.each([
    ['"current-etag"', 'public, max-age=3600, s-maxage=60'],
    ['W/"current-etag"', 'public, max-age=3600, s-maxage=60'],
    ['"stale", W/"current-etag"', 'public, max-age=3600, s-maxage=60'],
    ['*', 'public, max-age=3600, must-revalidate'],
  ])('sets Cache-Control for HeadRenderer with If-None-Match %s', async (ifNoneMatch, expected) => {
    await loadRendererModule()
    const { HeadRenderer } = await import('./head')

    class TestHeadRenderer extends HeadRenderer {
      protected sMaxAge = 60
    }

    const reply = createReply()
    await new TestHeadRenderer().render(
      { headers: { 'if-none-match': ifNoneMatch }, query: {} } as never,
      reply as never,
      {
        ...createRenderOptions(),
        object: {
          metadata: {
            eTag: '"current-etag"',
            cacheControl: 'public, max-age=3600',
          },
        },
      } as never
    )

    expect(reply.header).toHaveBeenCalledWith('Cache-Control', expected)
  })

  it('passes an undici dispatcher to fetch when imgproxy socket pooling is enabled', async () => {
    const agentInstances: Array<{ instance: unknown; options: unknown }> = []
    const composedHandlers: unknown[] = []
    const composedDispatcher = { __composed: true }
    class MockAgent {
      constructor(options: unknown) {
        agentInstances.push({ instance: this, options })
      }
      compose(...handlers: unknown[]) {
        composedHandlers.push(...handlers)
        return composedDispatcher
      }
    }
    const retryStub = vi.fn((opts: unknown) => ({ __retryOpts: opts }))
    vi.doMock('undici', () => ({
      Agent: MockAgent,
      Dispatcher1Wrapper: MockDispatcher1Wrapper,
      interceptors: { retry: retryStub },
    }))

    const fetchMock = stubSuccessfulImageFetch()

    const { ImageRenderer } = await loadRendererModule(
      {
        imgProxyHttpKeepAlive: 11,
        imgProxyHttpMaxSockets: 3,
        imgProxyRequestTimeout: 7,
      },
      { mockUndici: false }
    )
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))

    const result = await renderer.getAsset(createRequest(), createRenderOptions())

    expect(fetchMock).toHaveBeenCalledTimes(1)
    expect(agentInstances).toEqual([
      {
        instance: expect.any(MockAgent),
        options: {
          allowH2: false,
          bodyTimeout: 7000,
          connections: 3,
          headersTimeout: 7000,
          keepAliveMaxTimeout: 11000,
          keepAliveTimeout: 2000,
        },
      },
    ])
    expect(retryStub).toHaveBeenCalledWith(
      expect.objectContaining({
        maxRetries: 5,
        maxTimeout: 1000,
        methods: ['GET'],
        statusCodes: [408, 429, 500, 502, 503, 504],
        throwOnError: false,
        errorCodes: expect.arrayContaining([
          'ECONNRESET',
          'ETIMEDOUT',
          'UND_ERR_CONNECT_TIMEOUT',
          'UND_ERR_HEADERS_TIMEOUT',
          'UND_ERR_BODY_TIMEOUT',
        ]),
      })
    )
    expect(composedHandlers).toEqual([{ __retryOpts: expect.any(Object) }])
    const [, init] = fetchMock.mock.calls[0]
    const dispatcher = (init as RequestInit & { dispatcher?: unknown }).dispatcher
    expect(dispatcher).toBe(composedDispatcher)
    await expect(readStream(result.body)).resolves.toBe('rendered-body')
  })

  it('keeps imgproxy timeout and retry dispatcher when socket cap is disabled', async () => {
    const agentInstances: Array<{ instance: unknown; options: Record<string, unknown> }> = []
    const composedHandlers: unknown[] = []
    const composedDispatcher = { __composed: true }
    class MockAgent {
      constructor(options: Record<string, unknown>) {
        agentInstances.push({ instance: this, options })
      }
      compose(...handlers: unknown[]) {
        composedHandlers.push(...handlers)
        return composedDispatcher
      }
    }
    const retryStub = vi.fn((opts: unknown) => ({ __retryOpts: opts }))
    vi.doMock('undici', () => ({
      Agent: MockAgent,
      Dispatcher1Wrapper: MockDispatcher1Wrapper,
      interceptors: { retry: retryStub },
    }))

    const fetchMock = stubSuccessfulImageFetch()

    const { ImageRenderer } = await loadRendererModule(
      {
        imgProxyHttpKeepAlive: 13,
        imgProxyHttpMaxSockets: 0,
        imgProxyRequestTimeout: 9,
      },
      { mockUndici: false }
    )
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))

    const result = await renderer.getAsset(createRequest(), createRenderOptions())

    expect(fetchMock).toHaveBeenCalledTimes(1)
    expect(agentInstances).toEqual([
      {
        instance: expect.any(MockAgent),
        options: {
          allowH2: false,
          bodyTimeout: 9000,
          headersTimeout: 9000,
          keepAliveMaxTimeout: 13000,
          keepAliveTimeout: 2000,
        },
      },
    ])
    expect(agentInstances[0]?.options).not.toHaveProperty('connections')
    expect(retryStub).toHaveBeenCalledWith(
      expect.objectContaining({
        maxRetries: 5,
        maxTimeout: 1000,
        methods: ['GET'],
        statusCodes: [408, 429, 500, 502, 503, 504],
        throwOnError: false,
        errorCodes: expect.arrayContaining([
          'ECONNRESET',
          'ETIMEDOUT',
          'UND_ERR_CONNECT_TIMEOUT',
          'UND_ERR_HEADERS_TIMEOUT',
          'UND_ERR_BODY_TIMEOUT',
        ]),
      })
    )
    expect(composedHandlers).toEqual([{ __retryOpts: expect.any(Object) }])
    const [, init] = fetchMock.mock.calls[0]
    const dispatcher = (init as RequestInit & { dispatcher?: unknown }).dispatcher
    expect(dispatcher).toBe(composedDispatcher)
    await expect(readStream(result.body)).resolves.toBe('rendered-body')
  })

  it.each([
    [408, 'image request timed out', 408, 400, 'Image request timed out'],
    [429, 'too many image requests', 429, 400, 'Too many requests'],
    [
      500,
      "Can't download source image: https://internal.example/private.png?X-Amz-Signature=secret",
      500,
      500,
      'Internal error',
    ],
    [503, 'temporary imgproxy failure', 503, 400, 'Internal error'],
  ])(
    'maps exhausted retry response for imgproxy %i',
    async (statusCode, body, expectedStatusCode, expectedUserStatusCode, expectedMessage) => {
      const mockUndici = await useUndiciMockAgent()

      try {
        const { ImageRenderer } = await loadRendererModule(
          {
            imgProxyHttpMaxSockets: 2,
            imgProxyRequestTimeout: 1,
            imgProxyURL: 'https://imgproxy.example.test/base',
          },
          { mockUndici: false }
        )
        const mockAgent = mockUndici.getMockAgent()
        mockAgent
          .get('https://imgproxy.example.test')
          .intercept({
            method: 'GET',
            path: '/base/public/plain/local%3A%2F%2F%2Ftmp%2Fcat.png',
          })
          .reply(statusCode, body)
          .times(6)

        const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))
        vi.useFakeTimers()
        const resultPromise = renderer
          .getAsset(createRequest(), createRenderOptions())
          .catch((e) => e)

        await vi.advanceTimersByTimeAsync(EXHAUSTED_RETRY_BACKOFF_MS)
        const result = await resultPromise

        expect(result).toMatchObject({
          httpStatusCode: expectedStatusCode,
          userStatusCode: expectedUserStatusCode,
          message: expectedMessage,
        })
        mockAgent.assertNoPendingInterceptors()
      } finally {
        vi.useRealTimers()
        await mockUndici.close()
      }
    }
  )

  it.each([
    [500, "Can't download source image: Image is not compatible with heic/avif"],
    [500, "Can't download source image: Image is not compatible with future/format"],
    [
      422,
      "Can't download source image: Source image resolution is too big",
      'The source image resolution is too large to process',
    ],
    [
      422,
      "Can't download source image: Source image frame resolution is too big",
      'The source image frame resolution is too large to process',
    ],
    [
      422,
      "Can't download source image: Source image file is too big",
      'The source image file is too large to process',
    ],
    [422, "Can't download source image: Source image type not supported"],
    [500, "Can't download source image: invalid TIFF format: image dimensions are not specified"],
    [
      500,
      'glib: XML parse error: warning code=100 (3) in (null):8:23: xmlns: URI ns_sfw; is not absolute',
    ],
    [
      500,
      "source: bad seek to 3022366\nheif: Invalid input: No 'hvcC' box: No hvcC property in hvc1 type image (2.106)",
    ],
    [422, 'Invalid source image'],
    [422, 'Invalid source image \n'],
    [422, 'Broken or unsupported image'],
    [422, 'Broken or unsupported image \t'],
    [500, "Can't download source image: invalid JPEG format: missing SOF marker"],
    [500, "Can't download source image: webp: invalid format"],
    [500, "Can't download source image: Invalid box data size"],
    [500, "Can't download source image: Invalid ftyp data"],
    [500, "Can't download source image: Invalid meta data"],
    [500, "Can't download source image: Invalid ispe data"],
    [500, "Can't download source image: Dimensions data wasn't found in meta box"],
    [422, 'VipsJpeg: Invalid JPEG file structure: two SOI markers'],
    [422, 'pngload_buffer: libspng read error'],
    [422, 'pngload_source: libspng read error\n/vips/vips.go:136'],
    [422, 'tiff2vips: unable to read header'],
    [422, 'webp2vips: unable to read pixels'],
    [422, 'gif2vips: unable to read header'],
    [422, 'Broken or unsupported SVG image'],
    [422, 'SVG syntax error'],
    [422, 'Source image format is not supported: psd'],
    [
      500,
      "can't download source image: webp: invalid format\n\n/app/imagedata/factory.go:175 github.com/imgproxy/imgproxy/v4/imagedata.(*Factory).DownloadAsync",
    ],
    [
      422,
      'Invalid source image\n\n/app/imagetype/errors.go:25 github.com/imgproxy/imgproxy/v4/imagetype.newUnknownFormatError',
    ],
    [
      500,
      'bad seek to 1024\nheif: Invalid input: Unspecified: File size too small. (2.0)\n\n/app/vips/vips.go:136 github.com/imgproxy/imgproxy/v4/vips.Error',
    ],
  ])(
    'maps imgproxy source-image validation error %# (%i)',
    async (upstreamStatusCode, body, expectedMessage = 'The source image is invalid or unsupported for rendering') => {
      await expectMappedImgproxyError(upstreamStatusCode, body, {
        code: 'InvalidRequest',
        httpStatusCode: 400,
        userStatusCode: 400,
        message: expectedMessage,
      })
    }
  )

  it.each([
    [
      404,
      "Can't download source image: https://internal.example/private.png?X-Amz-Signature=secret: 404",
    ],
    [422, "Can't download source image: local:///tmp/private-source.jpg: unsupported source state"],
  ])(
    'sanitizes unrecognized imgproxy source-image error %# (%i)',
    async (upstreamStatusCode, body) => {
      await expectMappedImgproxyError(upstreamStatusCode, body, {
        code: 'InvalidRequest',
        httpStatusCode: upstreamStatusCode,
        userStatusCode: 400,
        message: 'Unable to download source image',
      })
    }
  )

  it.each([
    [404, 'Invalid URL', 404, 400, 'Invalid image request'],
    [404, 'Invalid source', 404, 400, 'Invalid image source'],
    [404, 'Invalid source \n', 404, 400, 'Invalid image source'],
    [403, 'Forbidden', 403, 400, 'Image transformation request was rejected'],
    [404, 'Not found', 404, 400, 'Not found'],
    [404, 'Source image is unreachable', 404, 400, 'Unable to download source image'],
    [404, 'Source image is unreachable \n', 404, 400, 'Unable to download source image'],
    [429, 'Too many requests', 429, 400, 'Too many requests'],
    [429, 'Too many requests \t', 429, 400, 'Too many requests'],
    [503, 'Timeout', 503, 400, 'Image request timed out'],
    [
      503,
      'Request was timed out after 20s\n\n/app/server/errors.go:88 github.com/imgproxy/imgproxy/v4/server.newRequestTimeoutError',
      503,
      400,
      'Image request timed out',
    ],
    [
      404,
      'Source is unreachable\n\n/app/fetcher/errors.go:34 github.com/imgproxy/imgproxy/v4/fetcher.newRequestError',
      404,
      400,
      'Unable to download source image',
    ],
    [422, '<html>upstream debug</html>', 422, 400, 'Invalid image request'],
    [502, '<html>upstream failure</html>', 502, 400, 'Internal error'],
    [500, 'heif: Memory allocation error', 500, 500, 'Internal error'],
    [500, 'source: bad seek to 3022366', 500, 500, 'Internal error'],
    [500, "Can't download source image: unexpected EOF", 500, 500, 'Internal error'],
    [
      500,
      "Can't download source image: Invalid meta data from upstream server",
      500,
      500,
      'Internal error',
    ],
    [500, 'VipsForeignSave: unable to write output', 500, 500, 'Internal error'],
    [404, 'Source is unreachable', 404, 400, 'Unable to download source image'],
    [504, 'Source is unreachable', 504, 400, 'Unable to download source image'],
    [422, 'Source response is incomplete', 422, 400, 'Unable to download source image'],
    [422, 'Failed to detect source image type', 422, 400, 'Unable to determine source image type'],
    [404, 'Invalid source URL', 404, 400, 'Invalid image source'],
  ])(
    'maps imgproxy production public error %# (%i)',
    async (upstreamStatusCode, body, expectedStatusCode, expectedUserStatusCode, expectedMessage) => {
      await expectMappedImgproxyError(upstreamStatusCode, body, {
        httpStatusCode: expectedStatusCode,
        userStatusCode: expectedUserStatusCode,
        message: expectedMessage,
      })
    }
  )

  it('clamps imgproxy Retry-After waits before retrying', async () => {
    const mockUndici = await useUndiciMockAgent()

    try {
      const { ImageRenderer } = await loadRendererModule(
        {
          imgProxyHttpMaxSockets: 2,
          imgProxyRequestTimeout: 1,
          imgProxyURL: 'https://imgproxy.example.test/base',
        },
        { mockUndici: false }
      )
      const mockAgent = mockUndici.getMockAgent()
      const pool = mockAgent.get('https://imgproxy.example.test')
      pool
        .intercept({
          method: 'GET',
          path: '/base/public/plain/local%3A%2F%2F%2Ftmp%2Fcat.png',
        })
        .reply(429, 'retry later', {
          headers: {
            'retry-after': '2',
          },
        })
      pool
        .intercept({
          method: 'GET',
          path: '/base/public/plain/local%3A%2F%2F%2Ftmp%2Fcat.png',
        })
        .reply(200, 'rendered-body', {
          headers: {
            'content-length': '13',
            'content-type': 'image/webp',
          },
        })

      vi.useFakeTimers()
      const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))
      let settled = false
      const resultPromise = renderer
        .getAsset(createRequest(), createRenderOptions())
        .finally(() => {
          settled = true
        })

      await vi.advanceTimersByTimeAsync(1000)
      const result = await resultPromise

      expect(settled).toBe(true)
      await expect(readStream(result.body)).resolves.toBe('rendered-body')
      mockAgent.assertNoPendingInterceptors()
    } finally {
      vi.useRealTimers()
      await mockUndici.close()
    }
  })

  it('keeps enough total budget for retry sleeps and the final imgproxy attempt', async () => {
    const mockUndici = await useUndiciMockAgent()

    try {
      const { ImageRenderer } = await loadRendererModule(
        {
          imgProxyHttpMaxSockets: 2,
          imgProxyRequestTimeout: 0.2,
          imgProxyURL: 'https://imgproxy.example.test/base',
        },
        { mockUndici: false }
      )
      const mockAgent = mockUndici.getMockAgent()
      const pool = mockAgent.get('https://imgproxy.example.test')
      const { timeoutSpy } = spyOnAbortSignalTimeout()

      for (let retry = 0; retry < 5; retry += 1) {
        pool
          .intercept({
            method: 'GET',
            path: '/base/public/plain/local%3A%2F%2F%2Ftmp%2Fcat.png',
          })
          .reply(429, 'retry later', {
            headers: {
              'retry-after': '1',
            },
          })
      }

      pool
        .intercept({
          method: 'GET',
          path: '/base/public/plain/local%3A%2F%2F%2Ftmp%2Fcat.png',
        })
        .reply(200, 'rendered-body', {
          headers: {
            'content-length': '13',
            'content-type': 'image/webp',
          },
        })

      vi.useFakeTimers()
      const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))
      const resultPromise = renderer.getAsset(createRequest(), createRenderOptions())

      await vi.advanceTimersByTimeAsync(5000)
      const result = await resultPromise

      expect(timeoutSpy).toHaveBeenCalledTimes(1)
      expect(timeoutSpy).toHaveBeenCalledWith(6200)
      await expect(readStream(result.body)).resolves.toBe('rendered-body')
      mockAgent.assertNoPendingInterceptors()
    } finally {
      vi.useRealTimers()
      await mockUndici.close()
    }
  })

  it.each([
    ['ECONNRESET', 'connection reset', 'Error'],
    ['ETIMEDOUT', 'connect timed out', 'Error'],
    ['ENOTFOUND', 'dns lookup failed', 'Error'],
    ['UND_ERR_CONNECT_TIMEOUT', 'Connect Timeout Error', 'ConnectTimeoutError'],
    ['UND_ERR_HEADERS_TIMEOUT', 'Headers Timeout Error', 'HeadersTimeoutError'],
    ['UND_ERR_BODY_TIMEOUT', 'Body Timeout Error', 'BodyTimeoutError'],
  ])(
    'retries retryable imgproxy transport error %s before returning the body',
    async (errorCode, errorMessage, errorName) => {
      const mockUndici = await useUndiciMockAgent()

      try {
        const { ImageRenderer } = await loadRendererModule(
          {
            imgProxyHttpMaxSockets: 2,
            imgProxyRequestTimeout: 1,
            imgProxyURL: 'https://imgproxy.example.test/base',
          },
          { mockUndici: false }
        )
        const mockAgent = mockUndici.getMockAgent()
        const pool = mockAgent.get('https://imgproxy.example.test')
        pool
          .intercept({
            method: 'GET',
            path: '/base/public/plain/local%3A%2F%2F%2Ftmp%2Fcat.png',
          })
          .replyWithError(
            Object.assign(new Error(errorMessage), { code: errorCode, name: errorName })
          )
        pool
          .intercept({
            method: 'GET',
            path: '/base/public/plain/local%3A%2F%2F%2Ftmp%2Fcat.png',
          })
          .reply(200, 'rendered-body', {
            headers: {
              'content-length': '13',
              'content-type': 'image/webp',
            },
          })

        const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))
        const result = await renderer.getAsset(createRequest(), createRenderOptions())

        await expect(readStream(result.body)).resolves.toBe('rendered-body')
        mockAgent.assertNoPendingInterceptors()
      } finally {
        await mockUndici.close()
      }
    }
  )

  it('only exposes renderer metadata headers from fetch responses', async () => {
    stubSuccessfulImageFetch({
      'last-modified': 'Wed, 12 Oct 2022 11:17:02 GMT',
      'set-cookie': 'session=abc',
    })

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))
    const response = await renderer.getClient().get('/public/plain/local:///tmp/cat.png')

    expect(response.headers).toEqual({
      'content-length': '13',
      'content-type': 'image/webp',
      'last-modified': 'Wed, 12 Oct 2022 11:17:02 GMT',
    })
  })

  it('skips nullish request headers when fetching imgproxy', async () => {
    const fetchMock = stubSuccessfulImageFetch()

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))
    await renderer.getClient().get('/public/plain/local:///tmp/cat.png', {
      headers: {
        accept: undefined,
        'x-null': null,
        'x-array': ['a', 'b'],
        'x-value': 'ok',
      },
    })

    const [, init] = fetchMock.mock.calls[0]
    const headers = init?.headers as Headers
    expect(headers.has('accept')).toBe(false)
    expect(headers.has('x-null')).toBe(false)
    expect(headers.get('x-array')).toBe('a, b')
    expect(headers.get('x-value')).toBe('ok')
  })

  it.each([
    [true, 'image/svg+xml', true],
    [true, 'image/webp', false],
    [false, 'image/svg+xml', false],
  ])(
    'with active content sandboxing %s, an imgproxy %s response is sandboxed: %s',
    async (responseActiveContentSandboxEnabled, contentType, sandboxed) => {
      stubSuccessfulImageFetch({ 'content-type': contentType })

      const { ImageRenderer } = await loadRendererModule({ responseActiveContentSandboxEnabled })
      const reply = createReply()
      await new ImageRenderer(createBackend('local:///tmp/cat.svg'))
        .setTransformations({ format: 'origin' })
        .render(createRequest(), reply as never, createRenderOptions())

      const headers = Object.fromEntries(reply.header.mock.calls)
      expect(headers['Content-Type']).toBe(contentType)
      expect(headers['content-security-policy']).toBe(sandboxed ? 'sandbox' : undefined)
      expect(headers['x-content-type-options']).toBe(sandboxed ? 'nosniff' : undefined)
    }
  )

  it.each([
    [true, true],
    [false, false],
  ])(
    'with active content sandboxing %s, an imgproxy response without a content type is sandboxed: %s',
    async (responseActiveContentSandboxEnabled, sandboxed) => {
      vi.stubGlobal(
        'fetch',
        vi
          .fn<typeof fetch>()
          .mockResolvedValue(
            new Response(new Uint8Array([1, 2, 3]), { headers: { 'content-length': '3' } })
          )
      )

      const { ImageRenderer } = await loadRendererModule({ responseActiveContentSandboxEnabled })
      const reply = createReply()
      await new ImageRenderer(createBackend('local:///tmp/cat.png'))
        .setTransformations({ width: 50 })
        .render(createRequest(), reply as never, createRenderOptions())

      const headers = Object.fromEntries(reply.header.mock.calls)
      expect(reply.send).toHaveBeenCalledTimes(1)
      expect(headers).not.toHaveProperty('Content-Type')
      expect(headers['content-security-policy']).toBe(sandboxed ? 'sandbox' : undefined)
      expect(headers['x-content-type-options']).toBe(sandboxed ? 'nosniff' : undefined)
    }
  )

  it('passes through successful imgproxy responses that omit content-type', async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(new Uint8Array([1, 2, 3]), {
        headers: {
          'content-length': '3',
        },
      })
    )
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png')).setTransformations({
      width: 50,
    })

    const result = await renderer.getAsset(createRequest(), createRenderOptions())

    await expect(readStream(result.body)).resolves.toBe('\u0001\u0002\u0003')
    expect(result.metadata).toMatchObject({
      contentLength: 3,
      httpStatusCode: 200,
      size: 3,
    })
    expect(result.metadata.mimetype).toBeUndefined()
    expect(result.transformations).toEqual(['width:50', 'resizing_type:fit'])
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('maps imgproxy retry resume stream failures to an actionable stream error', async () => {
    const requestRetryError = Object.assign(
      new Error('server does not support the range header and the payload was partially consumed'),
      {
        code: 'UND_ERR_REQ_RETRY',
        name: 'RequestRetryError',
      }
    )
    let sentChunk = false
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(
        new ReadableStream<Uint8Array>({
          pull(controller) {
            if (!sentChunk) {
              sentChunk = true
              controller.enqueue(new Uint8Array([1, 2, 3]))
              return
            }

            controller.error(requestRetryError)
          },
        }),
        {
          headers: {
            'content-length': '3',
            'content-type': 'image/webp',
          },
        }
      )
    )
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png')).setTransformations({
      width: 50,
    })

    const result = await renderer.getAsset(createRequest(), createRenderOptions())
    const streamError = await readStream(result.body).catch((error) => error)

    expect(streamError).toMatchObject({
      cause: expect.objectContaining({
        code: 'UND_ERR_REQ_RETRY',
        message: 'server does not support the range header and the payload was partially consumed',
        name: 'RequestRetryError',
      }),
      message: 'imgproxy connection dropped mid-response: retry resume is not supported',
    })
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('drops invalid imgproxy Last-Modified headers before rendering', async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(null, {
        headers: {
          'content-type': 'image/webp',
          'last-modified': 'not-a-date',
        },
      })
    )
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))
    const reply = createReply()

    await renderer.render(createRequest(), reply as never, createRenderOptions())

    expect(reply.header).not.toHaveBeenCalledWith('Last-Modified', expect.anything())
    expect(reply.send).toHaveBeenCalled()
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('cancels imgproxy response bodies when stream conversion fails', async () => {
    const readerError = new Error('getReader failed')
    const cancelSpy = vi.fn()
    const responseBody = new ReadableStream<Uint8Array>({
      cancel: cancelSpy,
    })
    vi.spyOn(responseBody, 'getReader').mockImplementation(() => {
      throw readerError
    })
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(new Response(responseBody))
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))

    await expect(renderer.getClient().get('/public/plain/local:///tmp/cat.png')).rejects.toBe(
      readerError
    )
    await vi.waitFor(() => expect(cancelSpy).toHaveBeenCalledOnce())

    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('omits content-length metadata and response header when imgproxy streams without it', async () => {
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(() =>
      Promise.resolve(
        new Response('rendered-body', {
          headers: {
            'content-type': 'image/webp',
          },
        })
      )
    )
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))
    const reply = createReply()

    const result = await renderer.getAsset(createRequest(), createRenderOptions())
    await expect(readStream(result.body)).resolves.toBe('rendered-body')
    expect(result.metadata.contentLength).toBeUndefined()
    expect(result.metadata.size).toBeUndefined()

    await renderer.render(createRequest(), reply as never, createRenderOptions())
    expect(reply.header).not.toHaveBeenCalledWith('Content-Length', expect.anything())
  })

  it('drops invalid imgproxy content-length while preserving the response body', async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(new Uint8Array([1, 2, 3]), {
        headers: {
          'content-length': '3 bytes',
          'content-type': 'image/webp',
        },
      })
    )
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))
    const warn = vi.fn()

    const result = await renderer.getAsset(
      { headers: {}, log: { warn } } as unknown as FastifyRequest,
      createRenderOptions()
    )

    await expect(readStream(result.body)).resolves.toBe('\u0001\u0002\u0003')
    expect(result.metadata.contentLength).toBeUndefined()
    expect(result.metadata.size).toBeUndefined()
    expect(warn).toHaveBeenCalledWith(
      expect.objectContaining({
        error: expect.objectContaining({
          message: 'Invalid content-length header value: 3 bytes',
        }),
        type: 'imgproxy',
      }),
      'imgproxy returned invalid content-length'
    )
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('destroys successful imgproxy response bodies when metadata processing throws', async () => {
    const warnError = new Error('logger failed')
    const cancelSpy = vi.fn()
    const responseBody = new ReadableStream<Uint8Array>({
      cancel: cancelSpy,
    })
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(responseBody, {
        headers: {
          'content-length': '3 bytes',
          'content-type': 'image/webp',
        },
      })
    )
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))

    await expect(
      renderer.getAsset(
        {
          headers: {},
          log: {
            warn() {
              throw warnError
            },
          },
        } as unknown as FastifyRequest,
        createRenderOptions()
      )
    ).rejects.toBe(warnError)
    await vi.waitFor(() => expect(cancelSpy).toHaveBeenCalledOnce())

    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('destroys successful imgproxy response bodies when request logging is missing', async () => {
    const cancelSpy = vi.fn()
    const responseBody = new ReadableStream<Uint8Array>({
      cancel: cancelSpy,
    })
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(responseBody, {
        headers: {
          'content-length': '3 bytes',
          'content-type': 'image/webp',
        },
      })
    )
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))

    await expect(renderer.getAsset(createRequest(), createRenderOptions())).rejects.toThrow()
    await vi.waitFor(() => expect(cancelSpy).toHaveBeenCalledOnce())

    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('ignores malformed transformation segments with missing or empty values', async () => {
    stubSuccessfulImageFetch()

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(
      createBackend('local:///tmp/cat.png')
    ).setTransformationsFromString('width:100,height,quality:80,resize:')

    const result = await renderer.getAsset(createRequest(), createRenderOptions())

    expect(result.transformations).toEqual(['width:100', 'resizing_type:fit', 'quality:80'])
    await expect(readStream(result.body)).resolves.toBe('rendered-body')
  })

  it('does not retry non-retryable imgproxy failures and returns a controlled message', async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response('invalid image request', {
        status: 400,
      })
    )
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png')).setTransformations({
      height: 50,
    })

    await expect(renderer.getAsset(createRequest(), createRenderOptions())).rejects.toMatchObject({
      httpStatusCode: 400,
      message: 'Invalid image request',
      metadata: {
        transformations: ['height:50', 'resizing_type:fit'],
      },
    })
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('returns a controlled message when imgproxy returns an empty error body', async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(new Response(null, { status: 400 }))
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))

    await expect(renderer.getAsset(createRequest(), createRenderOptions())).rejects.toMatchObject({
      httpStatusCode: 400,
      message: 'Invalid image request',
    })
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('maps imgproxy error response stream failures to an internal error without hanging', async () => {
    const streamError = new Error('imgproxy stream failed')
    const errorBody = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new TextEncoder().encode('partial error body'))
        controller.error(streamError)
      },
    })
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(errorBody, {
        status: 400,
      })
    )
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))

    await expect(renderer.getAsset(createRequest(), createRenderOptions())).rejects.toMatchObject({
      httpStatusCode: 500,
      message: 'imgproxy stream failed',
    })
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('decodes Uint8Array chunks from imgproxy error response bodies', async () => {
    const { ImageRenderer } = await loadRendererModule()

    class TestImageRenderer extends ImageRenderer {
      readRequestError(error: never) {
        return this.handleRequestError(error)
      }
    }

    const errorBody = new Readable({
      objectMode: true,
      read() {
        this.push(new TextEncoder().encode('Invalid source image'))
        this.push(null)
      },
    })
    const renderer = new TestImageRenderer(createBackend('local:///tmp/cat.png'))

    await expect(
      renderer.readRequestError({
        response: {
          data: errorBody,
          status: 400,
        },
      } as never)
    ).resolves.toMatchObject({
      httpStatusCode: 400,
      message: 'The source image is invalid or unsupported for rendering',
    })
  })

  it('maps already-errored response streams without waiting for a future error event', async () => {
    const { ImageRenderer } = await loadRendererModule()

    class TestImageRenderer extends ImageRenderer {
      readRequestError(error: never) {
        return this.handleRequestError(error)
      }
    }

    const streamError = new Error('imgproxy response failed before read')
    const errorBody = new Readable({
      read() {},
    })
    errorBody.on('error', () => {})
    errorBody.destroy(streamError)
    await new Promise((resolve) => setImmediate(resolve))

    const renderer = new TestImageRenderer(createBackend('local:///tmp/cat.png'))
    const result = await Promise.race([
      renderer.readRequestError({
        response: {
          data: errorBody,
          status: 400,
        },
      } as never),
      new Promise((resolve) => setTimeout(() => resolve('timed out'), 100)),
    ])

    expect(result).toMatchObject({
      httpStatusCode: 500,
      message: 'imgproxy response failed before read',
    })
  })

  it('bubbles caller-driven aborts without remapping them to storage errors', async () => {
    const controller = new AbortController()
    const abortError = new DOMException('caller stopped', 'AbortError')
    const fetchMock = vi.fn<typeof fetch>().mockImplementation((_url, init) => {
      const signal = init?.signal as AbortSignal
      controller.abort(abortError)
      return Promise.reject(signal.reason ?? abortError)
    })
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))

    await expect(
      renderer.getAsset(createRequest(), createRenderOptions(controller.signal))
    ).rejects.toBe(abortError)
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('maps caller-driven aborts during render to the request-aborted response', async () => {
    const controller = new AbortController()
    const abortError = new DOMException('caller stopped', 'AbortError')
    const fetchMock = vi.fn<typeof fetch>().mockImplementation((_url, init) => {
      const signal = init?.signal as AbortSignal
      controller.abort(abortError)
      return Promise.reject(signal.reason ?? abortError)
    })
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))
    const reply = createReply()

    await renderer.render(createRequest(), reply as never, createRenderOptions(controller.signal))

    expect(reply.status).toHaveBeenCalledWith(499)
    expect(reply.send).toHaveBeenCalledWith(REQUEST_ABORTED_RESPONSE)
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('maps caller aborts after fetch resolves to the request-aborted response before sending headers', async () => {
    const controller = new AbortController()
    const abortError = new DOMException('caller stopped', 'AbortError')
    const cancelError = new Error('cancel failed')
    const cancelSpy = vi.fn(() => {
      throw cancelError
    })
    const unhandledRejection = vi.fn()
    const responseBody = new ReadableStream({
      cancel: cancelSpy,
    })
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(() =>
      Promise.resolve(
        new Response(responseBody, {
          headers: {
            'content-length': '13',
            'content-type': 'image/webp',
          },
        })
      ).then((response) => {
        controller.abort(abortError)
        return response
      })
    )
    vi.stubGlobal('fetch', fetchMock)
    process.once('unhandledRejection', unhandledRejection)

    try {
      const { ImageRenderer } = await loadRendererModule()
      const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))
      const reply = createReply()

      await renderer.render(createRequest(), reply as never, createRenderOptions(controller.signal))
      await new Promise((resolve) => setImmediate(resolve))

      expect(cancelSpy).toHaveBeenCalledTimes(1)
      expect(unhandledRejection).not.toHaveBeenCalled()
      expect(reply.status).toHaveBeenCalledWith(499)
      expect(reply.status).not.toHaveBeenCalledWith(200)
      expect(reply.send).toHaveBeenCalledWith(REQUEST_ABORTED_RESPONSE)
      expect(fetchMock).toHaveBeenCalledTimes(1)
    } finally {
      process.off('unhandledRejection', unhandledRejection)
    }
  })

  it('waits for imgproxy response body cancellation before surfacing post-fetch caller aborts', async () => {
    const controller = new AbortController()
    const abortError = new DOMException('caller stopped', 'AbortError')
    let resolveCancel: (() => void) | undefined
    const cancelStarted = vi.fn()
    const cancelFinished = vi.fn()
    const responseBody = new ReadableStream({
      cancel() {
        cancelStarted()
        return new Promise<void>((resolve) => {
          resolveCancel = () => {
            cancelFinished()
            resolve()
          }
        })
      },
    })
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(() =>
      Promise.resolve(new Response(responseBody)).then((response) => {
        controller.abort(abortError)
        return response
      })
    )
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))
    let settled = false
    const resultPromise = renderer
      .getClient()
      .get('/public/plain/local:///tmp/cat.png', { signal: controller.signal })
      .catch((error: unknown) => error)
      .finally(() => {
        settled = true
      })

    await vi.waitFor(() => expect(cancelStarted).toHaveBeenCalledOnce())
    await new Promise((resolve) => setImmediate(resolve))

    expect(settled).toBe(false)
    expect(cancelFinished).not.toHaveBeenCalled()

    resolveCancel?.()

    await expect(resultPromise).resolves.toBe(abortError)
    expect(cancelFinished).toHaveBeenCalledTimes(1)
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('uses a fallback abort error when the post-fetch abort reason is undefined', async () => {
    const cancelSpy = vi.fn()
    const signal = {
      aborted: false,
      reason: undefined,
    } as AbortSignal & { aborted: boolean; reason: undefined }
    const responseBody = new ReadableStream({
      cancel: cancelSpy,
    })
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(() =>
      Promise.resolve(new Response(responseBody)).then((response) => {
        signal.aborted = true
        return response
      })
    )
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))

    await expect(
      renderer.getClient().get('/public/plain/local:///tmp/cat.png', { signal })
    ).rejects.toMatchObject({
      message: 'aborted',
      name: 'AbortError',
    })

    expect(cancelSpy).toHaveBeenCalledTimes(1)
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('errors the response stream when the web body ends after the caller aborts', async () => {
    const abortError = new Error('caller stopped')
    const signal = {
      aborted: false,
      reason: abortError,
    } as AbortSignal & { aborted: boolean }
    let bodyController: ReadableStreamDefaultController<Uint8Array> | undefined
    const responseBody = new ReadableStream<Uint8Array>({
      start(controller) {
        bodyController = controller
      },
    })
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(new Response(responseBody))
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))
    const response = await renderer.getClient().get('/public/plain/local:///tmp/cat.png', {
      signal,
    })
    const bodyRead = readStream(response.data)

    signal.aborted = true
    bodyController?.close()

    await expect(bodyRead).rejects.toBe(abortError)
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('errors the response stream when the caller aborts while the body is streaming', async () => {
    const abortError = new Error('caller stopped')
    const signal = {
      aborted: false,
      reason: abortError,
    } as AbortSignal & { aborted: boolean }
    let bodyController: ReadableStreamDefaultController<Uint8Array> | undefined
    const responseBody = new ReadableStream<Uint8Array>({
      start(controller) {
        bodyController = controller
      },
    })
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(new Response(responseBody))
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))
    const response = await renderer.getClient().get('/public/plain/local:///tmp/cat.png', {
      signal,
    })
    const bodyRead = readStream(response.data)

    bodyController?.enqueue(new TextEncoder().encode('partial body'))
    await new Promise((resolve) => setImmediate(resolve))
    signal.aborted = true
    bodyController?.error(abortError)

    await expect(bodyRead).rejects.toBe(abortError)
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('errors the response stream when a real AbortController aborts native fetch mid-body', async () => {
    const server = createServer((_request, response) => {
      response.writeHead(200, {
        'content-type': 'image/webp',
      })
      response.write('partial body')
    })

    try {
      await new Promise<void>((resolve, reject) => {
        const onError = (error: Error) => {
          reject(error)
        }
        server.once('error', onError)
        server.listen(0, '127.0.0.1', () => {
          server.off('error', onError)
          resolve()
        })
      })

      const address = server.address()
      if (!address || typeof address === 'string') {
        throw new Error('Expected imgproxy test server to listen on a TCP port')
      }

      const controller = new AbortController()
      const abortError = new DOMException('caller stopped', 'AbortError')
      const { ImageRenderer } = await loadRendererModule(
        {
          imgProxyURL: `http://127.0.0.1:${(address as AddressInfo).port}/base`,
        },
        { mockUndici: false }
      )
      const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))
      const response = await renderer.getClient().get('/public/plain/local:///tmp/cat.png', {
        signal: controller.signal,
      })
      const chunks: Buffer[] = []
      const bodyRead = (async () => {
        for await (const chunk of response.data as AsyncIterable<Buffer | Uint8Array>) {
          chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk))
          controller.abort(abortError)
        }
      })()

      await expect(bodyRead).rejects.toBe(abortError)
      expect(Buffer.concat(chunks).toString('utf8')).toBe('partial body')
    } finally {
      if (server.listening) {
        server.closeAllConnections()
        await new Promise<void>((resolve, reject) =>
          server.close((error) => (error ? reject(error) : resolve()))
        )
      }
    }
  })

  it('errors a real native fetch response stream when the total request budget expires mid-body', async () => {
    const server = createServer((_request, response) => {
      response.writeHead(200, {
        'content-type': 'image/webp',
      })
      response.write('partial body')
    })

    try {
      await new Promise<void>((resolve, reject) => {
        const onError = (error: Error) => {
          reject(error)
        }
        server.once('error', onError)
        server.listen(0, '127.0.0.1', () => {
          server.off('error', onError)
          resolve()
        })
      })

      const address = server.address()
      if (!address || typeof address === 'string') {
        throw new Error('Expected imgproxy test server to listen on a TCP port')
      }

      const { ImageRenderer } = await loadRendererModule(
        {
          imgProxyRequestTimeout: 0.01,
          imgProxyURL: `http://127.0.0.1:${(address as AddressInfo).port}/base`,
        },
        { mockUndici: false }
      )
      const timeoutController = new AbortController()
      const timeoutSpy = vi.spyOn(AbortSignal, 'timeout').mockReturnValue(timeoutController.signal)
      const timeoutError = new DOMException('timeout', 'TimeoutError')
      const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))
      const response = await renderer.getClient().get('/public/plain/local:///tmp/cat.png')
      const chunks: Buffer[] = []
      const bodyRead = (async () => {
        for await (const chunk of response.data as AsyncIterable<Buffer | Uint8Array>) {
          chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk))
        }
      })()

      await vi.waitFor(() => expect(Buffer.concat(chunks).toString('utf8')).toBe('partial body'))
      timeoutController.abort(timeoutError)

      await expect(bodyRead).rejects.toMatchObject({ name: 'TimeoutError' })
      expect(Buffer.concat(chunks).toString('utf8')).toBe('partial body')
      expect(timeoutSpy).toHaveBeenCalledTimes(1)
      expect(timeoutSpy).toHaveBeenCalledWith(5060)
    } finally {
      if (server.listening) {
        server.closeAllConnections()
        await new Promise<void>((resolve, reject) =>
          server.close((error) => (error ? reject(error) : resolve()))
        )
      }
    }
  })

  it('maps post-fetch aborts with undefined reason to the request-aborted response', async () => {
    const cancelSpy = vi.fn()
    const signal = {
      aborted: false,
      reason: undefined,
    } as AbortSignal & { aborted: boolean; reason: undefined }
    const responseBody = new ReadableStream({
      cancel: cancelSpy,
    })
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(() =>
      Promise.resolve(new Response(responseBody)).then((response) => {
        signal.aborted = true
        return response
      })
    )
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))
    const reply = createReply()

    await renderer.render(createRequest(), reply as never, createRenderOptions(signal))

    expect(cancelSpy).toHaveBeenCalledTimes(1)
    expect(reply.status).toHaveBeenCalledWith(499)
    expect(reply.send).toHaveBeenCalledWith(REQUEST_ABORTED_RESPONSE)
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('destroys an asset body when the caller aborts after getAsset resolves before headers are set', async () => {
    await loadRendererModule()
    const { Renderer } = await import('./renderer')
    const controller = new AbortController()
    const abortError = new DOMException('caller stopped', 'AbortError')
    const body = new Readable({
      read() {},
    })

    class TestRenderer extends Renderer {
      async getAsset() {
        return Promise.resolve({
          body,
          metadata: {},
        }).then((asset) => {
          controller.abort(abortError)
          return asset
        })
      }
    }

    const renderer = new TestRenderer()
    const reply = createReply()

    await renderer.render(createRequest(), reply as never, createRenderOptions(controller.signal))

    expect(body.destroyed).toBe(true)
    expect(reply.status).toHaveBeenCalledWith(499)
    expect(reply.status).not.toHaveBeenCalledWith(200)
    expect(reply.send).toHaveBeenCalledWith(REQUEST_ABORTED_RESPONSE)
  })

  it('destroys an asset body when header setup fails before send', async () => {
    await loadRendererModule()
    const { Renderer } = await import('./renderer')
    const body = new Readable({
      read() {},
    })
    const headerError = new Error('header failure')

    class TestRenderer extends Renderer {
      async getAsset() {
        return {
          body,
          metadata: {},
        }
      }

      protected setHeaders(): never {
        throw headerError
      }
    }

    const renderer = new TestRenderer()
    const reply = createReply()

    await expect(
      renderer.render(createRequest(), reply as never, createRenderOptions())
    ).rejects.toBe(headerError)

    expect(body.destroyed).toBe(true)
    expect(reply.send).not.toHaveBeenCalled()
  })

  it('cancels imgproxy response bodies when header setup fails before send', async () => {
    const headerError = new Error('header failure')
    const cancelSpy = vi.fn()
    const responseBody = new ReadableStream<Uint8Array>({
      cancel: cancelSpy,
    })
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(responseBody, {
        headers: {
          'content-length': '13',
          'content-type': 'image/webp',
        },
      })
    )
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()

    class HeaderFailingImageRenderer extends ImageRenderer {
      protected setHeaders(): never {
        throw headerError
      }
    }

    const renderer = new HeaderFailingImageRenderer(createBackend('local:///tmp/cat.png'))
    const reply = createReply()

    await expect(
      renderer.render(createRequest(), reply as never, createRenderOptions())
    ).rejects.toBe(headerError)
    await vi.waitFor(() => expect(cancelSpy).toHaveBeenCalledOnce())

    expect(fetchMock).toHaveBeenCalledTimes(1)
    expect(reply.send).not.toHaveBeenCalled()
  })

  it('does not call destroy fields on plain object response bodies during cleanup', async () => {
    await loadRendererModule()
    const { Renderer } = await import('./renderer')
    const body = { destroy: vi.fn() }
    const headerError = new Error('header failure')

    class TestRenderer extends Renderer {
      async getAsset() {
        return {
          body,
          metadata: {},
        }
      }

      protected setHeaders(): never {
        throw headerError
      }
    }

    const renderer = new TestRenderer()
    const reply = createReply()

    await expect(
      renderer.render(createRequest(), reply as never, createRenderOptions())
    ).rejects.toBe(headerError)

    expect(body.destroy).not.toHaveBeenCalled()
    expect(reply.send).not.toHaveBeenCalled()
  })

  it('suppresses ReadableStream cancel rejections when header setup fails before send', async () => {
    await loadRendererModule()
    const { Renderer } = await import('./renderer')
    const headerError = new Error('header failure')
    const cancelError = new Error('cancel failed')
    const unhandledRejection = vi.fn()
    const body = new ReadableStream({
      cancel() {
        throw cancelError
      },
    })

    class TestRenderer extends Renderer {
      async getAsset() {
        return {
          body,
          metadata: {},
        }
      }

      protected setHeaders(): never {
        throw headerError
      }
    }

    process.once('unhandledRejection', unhandledRejection)

    try {
      const renderer = new TestRenderer()
      const reply = createReply()

      await expect(
        renderer.render(createRequest(), reply as never, createRenderOptions())
      ).rejects.toBe(headerError)
      await new Promise((resolve) => setImmediate(resolve))

      expect(unhandledRejection).not.toHaveBeenCalled()
      expect(reply.send).not.toHaveBeenCalled()
    } finally {
      process.off('unhandledRejection', unhandledRejection)
    }
  })

  it('maps caller aborts while reading imgproxy error bodies to the request-aborted response', async () => {
    const controller = new AbortController()
    const abortError = new DOMException('caller stopped', 'AbortError')
    let fetchSignal: AbortSignal | undefined
    const fetchMock = vi.fn<typeof fetch>().mockImplementation((_url, init) => {
      fetchSignal = init?.signal as AbortSignal
      const errorBody = new ReadableStream<Uint8Array>({
        start(bodyController) {
          fetchSignal?.addEventListener(
            'abort',
            () => {
              bodyController.error(fetchSignal?.reason)
            },
            { once: true }
          )
        },
      })

      return Promise.resolve(new Response(errorBody, { status: 400 }))
    })
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))
    const reply = createReply()

    const renderPromise = renderer.render(
      createRequest(),
      reply as never,
      createRenderOptions(controller.signal)
    )
    await vi.waitFor(() => expect(fetchSignal).toBeDefined())
    controller.abort(abortError)
    await renderPromise

    expect(reply.status).toHaveBeenCalledWith(499)
    expect(reply.send).toHaveBeenCalledWith(REQUEST_ABORTED_RESPONSE)
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('preserves a null caller abort reason while reading imgproxy error bodies', async () => {
    const { ImageRenderer } = await loadRendererModule()

    class TestImageRenderer extends ImageRenderer {
      readRequestError(error: never, signal: AbortSignal) {
        return this.handleRequestError(error, signal)
      }
    }

    const controller = new AbortController()
    const streamError = new Error('imgproxy response failed while aborted')
    const errorBody = new Readable({
      read() {},
    })
    errorBody.on('error', () => {})
    errorBody.destroy(streamError)
    await new Promise((resolve) => setImmediate(resolve))
    controller.abort(null)

    const renderer = new TestImageRenderer(createBackend('local:///tmp/cat.png'))

    await expect(
      renderer.readRequestError(
        {
          response: {
            data: errorBody,
            status: 400,
          },
        } as never,
        controller.signal
      )
    ).rejects.toBeNull()
  })

  it('maps undici-style caller abort errors during render to the request-aborted response', async () => {
    await loadRendererModule()
    const { Renderer } = await import('./renderer')

    const controller = new AbortController()
    const callerAbortReason = new DOMException('caller stopped', 'AbortError')
    const abortError = Object.assign(new Error('request aborted'), {
      code: 'UND_ERR_ABORTED',
      cause: callerAbortReason,
      name: 'RequestAbortedError',
    })

    class TestRenderer extends Renderer {
      async getAsset(): Promise<never> {
        controller.abort(callerAbortReason)
        throw abortError
      }
    }

    const renderer = new TestRenderer()
    const reply = createReply()

    await renderer.render(createRequest(), reply as never, createRenderOptions(controller.signal))

    expect(reply.status).toHaveBeenCalledWith(499)
    expect(reply.send).toHaveBeenCalledWith(REQUEST_ABORTED_RESPONSE)
  })

  it('maps nested caller abort causes during render to the request-aborted response', async () => {
    await loadRendererModule()
    const { Renderer } = await import('./renderer')

    const controller = new AbortController()
    const callerAbortReason = new DOMException('caller stopped', 'AbortError')
    const intermediateError = Object.assign(new Error('wrapped abort'), {
      cause: callerAbortReason,
    })
    const abortError = Object.assign(new Error('request aborted'), {
      cause: intermediateError,
    })

    class TestRenderer extends Renderer {
      async getAsset(): Promise<never> {
        controller.abort(callerAbortReason)
        throw abortError
      }
    }

    const renderer = new TestRenderer()
    const reply = createReply()

    await renderer.render(createRequest(), reply as never, createRenderOptions(controller.signal))

    expect(reply.status).toHaveBeenCalledWith(499)
    expect(reply.send).toHaveBeenCalledWith(REQUEST_ABORTED_RESPONSE)
  })

  it('maps storage errors wrapping caller aborts to the request-aborted response', async () => {
    await loadRendererModule()
    const [{ Renderer }, { ERRORS }] = await Promise.all([
      import('./renderer'),
      import('@internal/errors'),
    ])

    const controller = new AbortController()
    const callerAbortReason = new DOMException('caller stopped', 'AbortError')

    class TestRenderer extends Renderer {
      async getAsset(): Promise<never> {
        controller.abort(callerAbortReason)
        throw ERRORS.InternalError(callerAbortReason, 'wrapped caller abort')
      }
    }

    const renderer = new TestRenderer()
    const reply = createReply()

    await renderer.render(createRequest(), reply as never, createRenderOptions(controller.signal))

    expect(reply.status).toHaveBeenCalledWith(499)
    expect(reply.send).toHaveBeenCalledWith(REQUEST_ABORTED_RESPONSE)
  })

  it('maps nested storage original errors wrapping caller aborts to the request-aborted response', async () => {
    await loadRendererModule()
    const [{ Renderer }, { ERRORS }] = await Promise.all([
      import('./renderer'),
      import('@internal/errors'),
    ])

    const controller = new AbortController()
    const callerAbortReason = new DOMException('caller stopped', 'AbortError')
    const innerError = ERRORS.InternalError(callerAbortReason, 'wrapped caller abort')

    class TestRenderer extends Renderer {
      async getAsset(): Promise<never> {
        controller.abort(callerAbortReason)
        throw ERRORS.InternalError(innerError, 'outer wrapped caller abort')
      }
    }

    const renderer = new TestRenderer()
    const reply = createReply()

    await renderer.render(createRequest(), reply as never, createRenderOptions(controller.signal))

    expect(reply.status).toHaveBeenCalledWith(499)
    expect(reply.send).toHaveBeenCalledWith(REQUEST_ABORTED_RESPONSE)
  })

  it('maps fresh SDK AbortError instances after caller aborts to the request-aborted response', async () => {
    await loadRendererModule()
    const { Renderer } = await import('./renderer')

    const controller = new AbortController()
    const callerAbortReason = new DOMException('caller stopped', 'AbortError')
    const sdkAbortError = Object.assign(new Error('Request aborted'), {
      name: 'AbortError',
    })

    class TestRenderer extends Renderer {
      async getAsset(): Promise<never> {
        controller.abort(callerAbortReason)
        throw sdkAbortError
      }
    }

    const renderer = new TestRenderer()
    const reply = createReply()

    await renderer.render(createRequest(), reply as never, createRenderOptions(controller.signal))

    expect(reply.status).toHaveBeenCalledWith(499)
    expect(reply.send).toHaveBeenCalledWith(REQUEST_ABORTED_RESPONSE)
  })

  it('maps deep caller abort cause chains without recursive stack growth', async () => {
    await loadRendererModule()
    const { Renderer } = await import('./renderer')

    const controller = new AbortController()
    const callerAbortReason = new DOMException('caller stopped', 'AbortError')
    let abortError: unknown = callerAbortReason
    for (let i = 0; i < 10_000; i += 1) {
      abortError = { cause: abortError }
    }

    class TestRenderer extends Renderer {
      async getAsset(): Promise<never> {
        controller.abort(callerAbortReason)
        throw abortError
      }
    }

    const renderer = new TestRenderer()
    const reply = createReply()

    await renderer.render(createRequest(), reply as never, createRenderOptions(controller.signal))

    expect(reply.status).toHaveBeenCalledWith(499)
    expect(reply.send).toHaveBeenCalledWith(REQUEST_ABORTED_RESPONSE)
  })

  it('does not let throwing error cause getters poison caller abort checks', async () => {
    await loadRendererModule()
    const { Renderer } = await import('./renderer')

    const controller = new AbortController()
    const getterError = new Error('cause getter failed')
    const originalError = Object.defineProperties(new Error('request failed'), {
      cause: {
        get() {
          throw getterError
        },
      },
      originalError: {
        get() {
          throw getterError
        },
      },
    })

    class TestRenderer extends Renderer {
      async getAsset(): Promise<never> {
        controller.abort(new DOMException('caller stopped', 'AbortError'))
        throw originalError
      }
    }

    const renderer = new TestRenderer()
    const reply = createReply()

    await expect(
      renderer.render(createRequest(), reply as never, createRenderOptions(controller.signal))
    ).rejects.toBe(originalError)

    expect(reply.status).not.toHaveBeenCalledWith(499)
    expect(reply.send).not.toHaveBeenCalled()
  })

  it('does not map unrelated abort-like errors to the request-aborted response', async () => {
    await loadRendererModule()
    const { Renderer } = await import('./renderer')

    const controller = new AbortController()
    const unrelatedAbortError = Object.assign(new Error('unrelated request aborted'), {
      code: 'UND_ERR_ABORTED',
      name: 'RequestAbortedError',
    })

    class TestRenderer extends Renderer {
      async getAsset(): Promise<never> {
        controller.abort(new DOMException('caller stopped', 'AbortError'))
        throw unrelatedAbortError
      }
    }

    const renderer = new TestRenderer()
    const reply = createReply()

    await expect(
      renderer.render(createRequest(), reply as never, createRenderOptions(controller.signal))
    ).rejects.toBe(unrelatedAbortError)

    expect(reply.status).not.toHaveBeenCalledWith(499)
    expect(reply.send).not.toHaveBeenCalled()
  })

  it('does not map equal-looking abort causes to the request-aborted response', async () => {
    await loadRendererModule()
    const { Renderer } = await import('./renderer')

    const controller = new AbortController()
    const callerAbortReason = new DOMException('caller stopped', 'AbortError')
    const differentAbortReason = new DOMException('caller stopped', 'AbortError')
    const abortError = Object.assign(new Error('request aborted'), {
      cause: differentAbortReason,
      name: 'RequestAbortedError',
    })

    class TestRenderer extends Renderer {
      async getAsset(): Promise<never> {
        controller.abort(callerAbortReason)
        throw abortError
      }
    }

    const renderer = new TestRenderer()
    const reply = createReply()

    await expect(
      renderer.render(createRequest(), reply as never, createRenderOptions(controller.signal))
    ).rejects.toBe(abortError)

    expect(reply.status).not.toHaveBeenCalledWith(499)
    expect(reply.send).not.toHaveBeenCalled()
  })

  it('normalizes caller aborts without an explicit reason on the fetch path', async () => {
    const controller = new AbortController()
    let innerSignal: AbortSignal | undefined
    const fetchMock = vi.fn<typeof fetch>().mockImplementation((_url, init) => {
      innerSignal = init?.signal as AbortSignal
      controller.abort()
      return Promise.reject(innerSignal.reason)
    })
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))

    const result = await renderer
      .getAsset(createRequest(), createRenderOptions(controller.signal))
      .catch((e: unknown) => e)

    expect(result).toMatchObject({ name: 'AbortError' })
    expect(innerSignal?.reason).toBe(result)
    expect(controller.signal.aborted).toBe(true)
  })

  it.each(['', 0])(
    'preserves explicit caller abort reason %p on the fetch path',
    async (abortReason) => {
      const controller = new AbortController()
      let innerSignal: AbortSignal | undefined
      const fetchMock = vi.fn<typeof fetch>().mockImplementation((_url, init) => {
        innerSignal = init?.signal as AbortSignal
        controller.abort(abortReason)
        return Promise.reject(innerSignal.reason)
      })
      vi.stubGlobal('fetch', fetchMock)

      const { ImageRenderer } = await loadRendererModule()
      const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))

      await expect(
        renderer.getAsset(createRequest(), createRenderOptions(controller.signal))
      ).rejects.toBe(abortReason)
      expect(innerSignal?.reason).toBe(abortReason)
      expect(fetchMock).toHaveBeenCalledTimes(1)
    }
  )

  it('preserves fetch error details when abort races with a fetch failure', async () => {
    const controller = new AbortController()
    const abortError = new DOMException('caller stopped', 'AbortError')
    const fetchError = new TypeError('network failure')
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(() => {
      controller.abort(abortError)
      return Promise.reject(fetchError)
    })
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))

    const result = await renderer
      .getAsset(createRequest(), createRenderOptions(controller.signal))
      .catch((e: unknown) => e)

    expect(result).toMatchObject({
      httpStatusCode: 500,
      message: 'network failure',
    })
    const requestError = (result as { getOriginalError(): unknown }).getOriginalError()
    expect(requestError).toMatchObject({
      message: 'network failure',
      name: 'ImageRendererRequestError',
      originalError: fetchError,
    })
    expect((requestError as { cause?: unknown }).cause).toBe(abortError)
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('maps abort-raced fetch failures during render to the request-aborted response', async () => {
    const controller = new AbortController()
    const abortError = new DOMException('caller stopped', 'AbortError')
    const fetchError = new TypeError('network failure')
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(() => {
      controller.abort(abortError)
      return Promise.reject(fetchError)
    })
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))
    const reply = createReply()

    await renderer.render(createRequest(), reply as never, createRenderOptions(controller.signal))

    expect(reply.status).toHaveBeenCalledWith(499)
    expect(reply.send).toHaveBeenCalledWith(REQUEST_ABORTED_RESPONSE)
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it.each([
    [
      'headers',
      'HeadersTimeoutError',
      'UND_ERR_HEADERS_TIMEOUT',
      'Headers Timeout Error',
      'imgproxy headers timeout of 1000ms exceeded',
    ],
    [
      'body',
      'BodyTimeoutError',
      'UND_ERR_BODY_TIMEOUT',
      'Body Timeout Error',
      'imgproxy body timeout of 1000ms exceeded',
    ],
  ])(
    'maps native fetch wrapped undici %s timeout errors to the imgproxy timeout message',
    async (_timeoutType, errorName, errorCode, errorMessage, expectedMessage) => {
      const mockUndici = await useUndiciMockAgent()

      try {
        const { ImageRenderer } = await loadRendererModule(
          {
            imgProxyHttpMaxSockets: 2,
            imgProxyRequestTimeout: 1,
            imgProxyURL: 'https://imgproxy.example.test/base',
          },
          { mockUndici: false }
        )
        const mockAgent = mockUndici.getMockAgent()
        mockAgent
          .get('https://imgproxy.example.test')
          .intercept({
            method: 'GET',
            path: '/base/public/width:50/resizing_type:fit/plain/local%3A%2F%2F%2Ftmp%2Fcat.png',
          })
          .replyWithError(
            Object.assign(new Error(errorMessage), {
              code: errorCode,
              name: errorName,
            })
          )
          .times(6)

        const renderer = new ImageRenderer(
          createBackend('local:///tmp/cat.png')
        ).setTransformations({
          width: 50,
        })
        vi.useFakeTimers()
        const resultPromise = renderer
          .getAsset(createRequest(), createRenderOptions())
          .catch((e) => e)

        await vi.advanceTimersByTimeAsync(EXHAUSTED_RETRY_BACKOFF_MS)
        const result = await resultPromise

        expect(result).toMatchObject({
          httpStatusCode: 500,
          metadata: {
            transformations: ['width:50', 'resizing_type:fit'],
          },
          message: expectedMessage,
        })
        expect((result as { getOriginalError(): unknown }).getOriginalError()).toMatchObject({
          name: 'ImageRendererRequestError',
          originalError: expect.objectContaining({
            cause: expect.objectContaining({
              code: errorCode,
              message: errorMessage,
              name: errorName,
            }),
            message: 'fetch failed',
            name: 'TypeError',
          }),
        })
        mockAgent.assertNoPendingInterceptors()
      } finally {
        vi.useRealTimers()
        await mockUndici.close()
      }
    }
  )

  it('aborts the imgproxy request when the total request budget is exceeded before headers arrive', async () => {
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(
      (_url, init) =>
        new Promise<Response>((_resolve, reject) => {
          const signal = init?.signal as AbortSignal
          if (signal.aborted) {
            reject(signal.reason)
            return
          }
          signal.addEventListener('abort', () => reject(signal.reason), { once: true })
        })
    )
    vi.stubGlobal('fetch', fetchMock)

    // total budget = request attempts + retry sleeps = 0.01s * 6 + 1000ms * 5 = 5060ms
    const { ImageRenderer } = await loadRendererModule({
      imgProxyRequestTimeout: 0.01,
    })
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))
    const timeoutController = new AbortController()
    const timeoutSpy = vi.spyOn(AbortSignal, 'timeout').mockReturnValue(timeoutController.signal)

    const resultPromise = renderer.getAsset(createRequest(), createRenderOptions())

    timeoutController.abort(new DOMException('timeout', 'TimeoutError'))

    await expect(resultPromise).rejects.toMatchObject({
      httpStatusCode: 500,
      message: 'imgproxy total request timeout of 5060ms exceeded',
    })
    expect(timeoutSpy).toHaveBeenCalledTimes(1)
    expect(timeoutSpy).toHaveBeenCalledWith(5060)
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('errors the response stream when the total request budget is exceeded after headers arrive', async () => {
    let bodyController: ReadableStreamDefaultController<Uint8Array> | undefined
    const responseBody = new ReadableStream<Uint8Array>({
      start(controller) {
        bodyController = controller
      },
    })
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(new Response(responseBody))
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule({
      imgProxyRequestTimeout: 0.01,
    })
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))
    const timeoutController = new AbortController()
    const timeoutSpy = vi.spyOn(AbortSignal, 'timeout').mockReturnValue(timeoutController.signal)

    const response = await renderer.getClient().get('/public/plain/local:///tmp/cat.png')
    const bodyRead = readStream(response.data)

    timeoutController.abort(new DOMException('timeout', 'TimeoutError'))
    bodyController?.close()

    await expect(bodyRead).rejects.toMatchObject({ name: 'TimeoutError' })
    expect(timeoutSpy).toHaveBeenCalledTimes(1)
    expect(timeoutSpy).toHaveBeenCalledWith(5060)
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('preserves caller abort detection when the total request budget is also configured', async () => {
    const controller = new AbortController()
    const abortError = new DOMException('caller stopped', 'AbortError')
    const fetchMock = vi.fn<typeof fetch>().mockImplementation((_url, init) => {
      const signal = init?.signal as AbortSignal
      controller.abort(abortError)
      return Promise.reject(signal.reason ?? abortError)
    })
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule({
      imgProxyRequestTimeout: 0.01,
    })
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))

    await expect(
      renderer.getAsset(createRequest(), createRenderOptions(controller.signal))
    ).rejects.toBe(abortError)
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('maps native fetch wrapped undici retry resume failures to an imgproxy range message', async () => {
    const requestRetryError = Object.assign(
      new Error('server does not support the range header and the payload was partially consumed'),
      {
        code: 'UND_ERR_REQ_RETRY',
        name: 'RequestRetryError',
      }
    )
    const fetchError = Object.assign(new TypeError('fetch failed'), {
      cause: requestRetryError,
    })
    const fetchMock = vi.fn<typeof fetch>().mockRejectedValue(fetchError)
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png')).setTransformations({
      width: 50,
    })

    const result = await renderer.getAsset(createRequest(), createRenderOptions()).catch((e) => e)

    expect(result).toMatchObject({
      httpStatusCode: 500,
      metadata: {
        transformations: ['width:50', 'resizing_type:fit'],
      },
      message: 'imgproxy connection dropped mid-response: retry resume is not supported',
    })
    expect((result as { getOriginalError(): unknown }).getOriginalError()).toMatchObject({
      name: 'ImageRendererRequestError',
      originalError: expect.objectContaining({
        cause: requestRetryError,
        message: 'fetch failed',
        name: 'TypeError',
      }),
    })
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('maps fetch network failures with transformation metadata', async () => {
    const fetchMock = vi.fn<typeof fetch>().mockRejectedValue(new TypeError('network failure'))
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png')).setTransformations({
      width: 50,
    })

    await expect(renderer.getAsset(createRequest(), createRenderOptions())).rejects.toMatchObject({
      httpStatusCode: 500,
      metadata: {
        transformations: ['width:50', 'resizing_type:fit'],
      },
      message: 'network failure',
    })
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it.each([
    ['plain fetch failure', 'plain fetch failure'],
    [null, 'Unknown request error'],
  ])('maps non-Error fetch failures from %s', async (thrown, message) => {
    const fetchMock = vi.fn<typeof fetch>().mockRejectedValue(thrown)
    vi.stubGlobal('fetch', fetchMock)

    const { ImageRenderer } = await loadRendererModule()
    const renderer = new ImageRenderer(createBackend('local:///tmp/cat.png'))

    await expect(renderer.getAsset(createRequest(), createRenderOptions())).rejects.toMatchObject({
      httpStatusCode: 500,
      message,
    })
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })
})
