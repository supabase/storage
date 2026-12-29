import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises'
import { createServer, type OutgoingHttpHeaders, type Server } from 'node:http'
import { type AddressInfo } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Readable } from 'node:stream'
import { brotliCompressSync, gzipSync, zstdCompressSync } from 'node:zlib'
import { S3Client } from '@aws-sdk/client-s3'
import { GATEWAY_ENCODING_HEADER } from '@internal/http/content-encoding'
import { FileBackend } from '@storage/backend/file'
import { S3Backend } from '@storage/backend/s3'
import fastify, { FastifyInstance, FastifyReply, FastifyRequest } from 'fastify'
import { getConfig, mergeConfig } from '../../config'
import { setErrorHandler } from '../../http/error-handler'
import getPublicObject from '../../http/routes/object/getPublicObject'
import { errorSchema } from '../../http/schemas/error'
import { AssetRenderer } from './asset'
import { HeadRenderer } from './head'
import { AssetResponse, Renderer, RenderOptions } from './renderer'

vi.mock('fs-xattr', () => ({ getAttributeSync: () => undefined }))

class TestRenderer extends Renderer {
  async getAsset(): Promise<AssetResponse> {
    return { metadata: {} as AssetResponse['metadata'] }
  }

  contentDisposition(download?: string) {
    const headers: Record<string, string> = {}
    const response = {
      header(name: string, value: string) {
        headers[name.toLowerCase()] = value
        return this
      },
    } as unknown as FastifyReply

    this.handleDownload(response, download)
    return headers['content-disposition']
  }

  signedHeaders(cacheControl: string) {
    const headers: Record<string, string> = {}
    const response = {
      status() {
        return this
      },
      header(name: string, value: string) {
        headers[name.toLowerCase()] = value
        return this
      },
    } as unknown as FastifyReply

    this.setHeaders(
      {} as FastifyRequest,
      response,
      { metadata: { cacheControl } } as AssetResponse,
      { expires: 'Thu, 01 Jan 2099 00:00:00 GMT' } as RenderOptions
    )
    return headers
  }
}

describe('Renderer signed-URL Cache-Control', () => {
  it.each([
    ['public, max-age=86400, no-transform', 'no-transform'],
    ['public, max-age=86400', undefined],
  ])('stored %j sends %j', (cacheControl, expected) => {
    expect(new TestRenderer().signedHeaders(cacheControl)['cache-control']).toBe(expected)
  })
})

// RFC 8187 attr-char: the only characters allowed unencoded in an ext-value.
const RFC8187_EXT_VALUE = /^UTF-8''(?:[A-Za-z0-9!#$&+\-.^_`|~]|%[0-9A-F]{2})*$/

// RFC 6266 `filename` is a token or a quoted-string (RFC 9110 tchar / qdtext).
const CONTENT_DISPOSITION =
  /^attachment; filename=(?:([!#$%&'*+\-.^_`|~0-9A-Za-z]+)|"((?:[^"\\]|\\.)*)"); filename\*=(\S+)$/

function parseContentDisposition(header: string) {
  const match = CONTENT_DISPOSITION.exec(header)
  const hasControlCharacter = [...header].some((c) => c < ' ' || c === '\x7f')
  if (!match || hasControlCharacter) {
    throw new Error(`malformed Content-Disposition: ${header}`)
  }

  const [, token, quoted, extValue] = match
  return {
    filename: token ?? quoted.replace(/\\(.)/g, '$1'),
    extValue,
    decodedFilename: decodeURIComponent(extValue.slice("UTF-8''".length)),
  }
}

describe('Renderer download Content-Disposition', () => {
  const renderer = new TestRenderer()

  it('does not set Content-Disposition when download is not requested', () => {
    expect(renderer.contentDisposition(undefined)).toBeUndefined()
  })

  it('keeps the existing header for a name that is already a valid token', () => {
    expect(renderer.contentDisposition('report.pdf')).toBe(
      "attachment; filename=report.pdf; filename*=UTF-8''report.pdf"
    )
  })

  it('keeps a bare attachment disposition for an empty download name', () => {
    expect(renderer.contentDisposition('')).toBe('attachment;')
  })

  it.each([
    ['report.pdf', 'report.pdf'],
    ['my file.pdf', 'my file.pdf'],
    ["John's Resume.pdf", "John's Resume.pdf"],
    ['report(1).pdf', 'report(1).pdf'],
    ['a*b.txt', 'a*b.txt'],
    ['a"b\\c.txt', 'a_b_c.txt'],
    ['a\x7fb.txt', 'a_b.txt'],
    ['😀.png', '_.png'],
  ])('encodes the name %j so both parameters decode correctly', (download, fallback) => {
    const header = renderer.contentDisposition(download)
    const parsed = parseContentDisposition(header)

    expect(parsed.extValue).toMatch(RFC8187_EXT_VALUE)
    expect(parsed.decodedFilename).toBe(download)
    expect(parsed.filename).toBe(fallback)
  })

  it('percent-encodes non-ASCII names in filename* and uses an ASCII fallback in filename', () => {
    const header = renderer.contentDisposition('naïve café.txt')
    const parsed = parseContentDisposition(header)

    expect(parsed.extValue).toMatch(RFC8187_EXT_VALUE)
    expect(parsed.decodedFilename).toBe('naïve café.txt')
    expect(parsed.filename).toBe('na_ve caf_.txt')
  })

  it('keeps control characters out of the header value', () => {
    const header = renderer.contentDisposition('evil\r\nSet-Cookie: a=b.txt')

    expect(header).not.toMatch(/[\r\n]/)
    const parsed = parseContentDisposition(header)
    expect(parsed.extValue).toMatch(RFC8187_EXT_VALUE)
    expect(parsed.decodedFilename).toBe('evil\r\nSet-Cookie: a=b.txt')
  })
})

describe('AssetRenderer public download preconditions', () => {
  let app: FastifyInstance
  let directory: string
  let backend: FileBackend
  let objectMetadata: Record<string, unknown> | undefined

  beforeEach(async () => {
    objectMetadata = undefined
    directory = await mkdtemp(join(tmpdir(), 'storage-download-preconditions-'))
    backend = new FileBackend()
    backend.filePath = directory
    backend.etagAlgorithm = 'md5'
    const key = 'tenant/bucket/object.txt'
    const { storageS3Bucket } = getConfig()
    await mkdir(join(directory, storageS3Bucket, 'tenant/bucket'), { recursive: true })
    await writeFile(join(directory, storageS3Bucket, key), 'current object bytes')

    const renderer = new AssetRenderer(backend)
    const storage = {
      asSuperUser: () => storage,
      findBucket: async () => ({ id: 'bucket', public: true }),
      from: () => ({
        findObject: async () => ({ id: 'object', version: undefined, metadata: objectMetadata }),
      }),
      location: { getKeyLocation: () => key },
      renderer: () => renderer,
    }
    app = fastify()
    app.addSchema(errorSchema)
    setErrorHandler(app)
    app.decorateRequest('storage')
    app.decorateRequest('tenantId', 'tenant')
    app.decorateRequest('signals')
    app.addHook('onRequest', async (request) => {
      request.storage = storage as never
      request.signals = { disconnect: new AbortController() } as never
    })
    await app.register(getPublicObject, { prefix: '/object' })
  })

  afterEach(async () => {
    await app?.close()
    if (directory) await rm(directory, { recursive: true, force: true })
  })

  it.each([
    ['If-Match', 'if-match', '"stale-etag"'],
    ['If-Unmodified-Since', 'if-unmodified-since', 'Sat, 01 Jan 2000 00:00:00 GMT'],
  ])('checks %s before range and cache', async (_name, header, value) => {
    const original = await app.inject('/object/public/bucket/object.txt')
    const response = await app.inject({
      url: '/object/public/bucket/object.txt',
      headers: {
        range: 'bytes=0-6',
        'if-none-match': original.headers.etag as string,
        [header]: value,
      },
    })

    expect(response.statusCode).toBe(412)
    expect(response.json()).toMatchObject({ code: 'PreconditionFailed' })
  })

  it.each([undefined, 'bytes=0-6'])('rejects weak If-Match with range %s', async (range) => {
    const original = await app.inject('/object/public/bucket/object.txt')
    const response = await app.inject({
      url: '/object/public/bucket/object.txt',
      headers: {
        'if-match': `W/${original.headers.etag}`,
        ...(range ? { range } : {}),
      },
    })

    expect(response.statusCode).toBe(412)
    expect(response.json()).toMatchObject({ code: 'PreconditionFailed' })
  })

  it('uses weak comparison for If-None-Match', async () => {
    const original = await app.inject('/object/public/bucket/object.txt')
    const response = await app.inject({
      url: '/object/public/bucket/object.txt',
      headers: { 'if-none-match': `W/${original.headers.etag}` },
    })

    expect(response.statusCode).toBe(304)
    expect(response.body).toBe('')
  })

  it.each([
    [412, 'PreconditionFailed', { 'if-match': '"stale-etag"' }],
    [416, 'InvalidRange', { range: 'bytes=999-1000' }],
  ])('maps an S3 backend %i to %s', async (status, code, headers) => {
    vi.spyOn(backend, 'getObject').mockRejectedValue({
      name: code,
      $metadata: { httpStatusCode: status },
    })

    const response = await app.inject({ url: '/object/public/bucket/object.txt', headers })

    expect(response.statusCode).toBe(status)
    expect(response.json()).toMatchObject({ statusCode: `${status}`, code })
    expect(response.headers['content-range']).toBeUndefined()
  })

  it.each([
    ['the stored size', undefined, { size: 20 }, 'bytes */20'],
    ['a stored size of zero', undefined, { size: 0 }, 'bytes */0'],
    ['the upstream size over the stored one', '21', { size: 20 }, 'bytes */21'],
    ['nothing for an invalid stored size', undefined, { size: -1 }, undefined],
  ])('reports %s on an S3 backend 416', async (_name, ActualObjectSize, metadata, expected) => {
    objectMetadata = metadata
    vi.spyOn(backend, 'getObject').mockRejectedValue({
      name: 'InvalidRange',
      $metadata: { httpStatusCode: 416 },
      ActualObjectSize,
    })

    const response = await app.inject({
      url: '/object/public/bucket/object.txt',
      headers: { range: 'bytes=999-1000' },
    })

    expect(response.statusCode).toBe(416)
    expect(response.headers['content-range']).toBe(expected)
    expect(response.json()).toEqual({
      statusCode: '416',
      code: 'InvalidRange',
      error: 'invalid_range',
      message: 'invalid range provided',
    })
  })

  it('reports the file size on a file backend 416', async () => {
    const response = await app.inject({
      url: '/object/public/bucket/object.txt',
      headers: { range: 'bytes=20-' },
    })

    expect(response.statusCode).toBe(416)
    expect(response.headers['content-range']).toBe('bytes */20')
    expect(response.json()).toMatchObject({ statusCode: '416', code: 'InvalidRange' })
  })

  it('serves the requested range when If-Match matches, ignoring an older date', async () => {
    const original = await app.inject('/object/public/bucket/object.txt')
    expect(original.statusCode).toBe(200)
    expect(original.body).toBe('current object bytes')

    const response = await app.inject({
      url: '/object/public/bucket/object.txt',
      headers: {
        range: 'bytes=0-6',
        'if-match': original.headers.etag as string,
        'if-unmodified-since': 'Sat, 01 Jan 2000 00:00:00 GMT',
      },
    })

    expect(response.statusCode).toBe(206)
    expect(response.body).toBe('current')
  })

  it('preserves If-None-Match revalidation', async () => {
    const original = await app.inject('/object/public/bucket/object.txt')
    const response = await app.inject({
      url: '/object/public/bucket/object.txt',
      headers: { 'if-none-match': original.headers.etag as string },
    })

    expect(response.statusCode).toBe(304)
    expect(response.body).toBe('')
  })
})

describe('AssetRenderer S3 backend 304s', () => {
  let upstream: Server
  let upstreamHeaders: OutgoingHttpHeaders
  let notModifiedOmitsCacheControl: boolean
  let backend: S3Backend
  let app: FastifyInstance

  // A renderer that adds s-maxage for shared caches on revalidation
  class SharedCacheRenderer extends AssetRenderer {
    protected sMaxAge = 60
  }

  beforeEach(async () => {
    upstreamHeaders = {
      'cache-control': 'max-age=3600',
      etag: '"stored"',
      'last-modified': 'Wed, 01 Oct 2025 12:00:00 GMT',
    }
    notModifiedOmitsCacheControl = false
    // Answers like S3: a 304 carries the validators and freshness, but no body
    upstream = createServer((request, response) => {
      const ifNoneMatch = request.headers['if-none-match']
      if (ifNoneMatch === '*' || ifNoneMatch === upstreamHeaders.etag) {
        const { 'cache-control': cacheControl, ...validators } = upstreamHeaders
        response.writeHead(304, notModifiedOmitsCacheControl ? validators : upstreamHeaders).end()
        return
      }
      response
        .writeHead(200, { ...upstreamHeaders, 'content-type': 'text/plain', 'content-length': 5 })
        .end('hello')
    })
    await new Promise<void>((resolve) => upstream.listen(0, '127.0.0.1', resolve))
    const { port } = upstream.address() as AddressInfo
    const clientConfig = {
      endpoint: `http://127.0.0.1:${port}`,
      region: 'us-east-1',
      forcePathStyle: true,
    }
    backend = new S3Backend(clientConfig)
    // Signs with fixed credentials, so the test does not depend on the environment
    backend.client = new S3Client({
      ...clientConfig,
      credentials: { accessKeyId: 'access-key', secretAccessKey: 'secret-key' },
    })

    const render =
      (renderer: AssetRenderer, expires?: string) =>
      (request: FastifyRequest, reply: FastifyReply) =>
        renderer.render(request, reply, {
          bucket: 'bucket',
          key: 'object.txt',
          version: undefined,
          expires,
        })
    app = fastify()
    app.get('/object', render(new AssetRenderer(backend)))
    app.get('/signed', render(new AssetRenderer(backend), 'Thu, 01 Jan 2099 00:00:00 GMT'))
    app.get('/shared-cache', render(new SharedCacheRenderer(backend)))
  })

  afterEach(async () => {
    await app?.close()
    backend?.client.destroy()
    await new Promise((resolve) => upstream?.close(resolve))
  })

  const freshness = (headers: Record<string, unknown>) => ({
    etag: headers.etag,
    'last-modified': headers['last-modified'],
    'cache-control': headers['cache-control'],
    expires: headers.expires,
  })

  it.each([
    { name: 'a matching ETag', url: '/object', ifNoneMatch: '"stored"' },
    { name: 'a wildcard', url: '/object', ifNoneMatch: '*' },
    { name: 'a signed URL', url: '/signed', ifNoneMatch: '"stored"' },
  ])('keeps the 200 validators and freshness on a 304 for $name', async (testCase) => {
    const full = await app.inject({ url: testCase.url })
    const notModified = await app.inject({
      url: testCase.url,
      headers: { 'if-none-match': testCase.ifNoneMatch },
    })

    expect(full.statusCode).toBe(200)
    expect(notModified.statusCode).toBe(304)
    expect(notModified.body).toBe('')
    expect(notModified.headers.etag).toBe('"stored"')
    expect(freshness(notModified.headers)).toEqual(freshness(full.headers))
    expect(notModified.headers.vary).toBe(GATEWAY_ENCODING_HEADER)
  })

  it.each([
    { name: 'its stored value', url: '/object', omitOn304: false, cacheControl: 'max-age=3600' },
    {
      name: 'its stored value and s-maxage',
      url: '/shared-cache',
      omitOn304: false,
      cacheControl: 'max-age=3600, s-maxage=60',
    },
    { name: 'none when the upstream 304 leaves it out', url: '/object', omitOn304: true },
    {
      name: 'none when the upstream 304 leaves it out, even with s-maxage',
      url: '/shared-cache',
      omitOn304: true,
    },
    {
      name: 'none for an object stored without one',
      url: '/object',
      omitOn304: false,
      storedWithoutCacheControl: true,
    },
  ])('sends Cache-Control on a 304 as $name', async (testCase) => {
    notModifiedOmitsCacheControl = testCase.omitOn304
    if (testCase.storedWithoutCacheControl) {
      delete upstreamHeaders['cache-control']
    }

    const notModified = await app.inject({
      url: testCase.url,
      headers: { 'if-none-match': '"stored"' },
    })

    expect(notModified.statusCode).toBe(304)
    expect(notModified.headers.etag).toBe('"stored"')
    expect(notModified.headers['cache-control']).toBe(testCase.cacheControl)
  })
})

describe('Renderer opaque content encoding', () => {
  let app: FastifyInstance
  let renderer: TestRenderer
  const plaintext = Buffer.from('stored object bytes '.repeat(32))
  const options = { bucket: 'bucket', key: 'object', version: undefined }

  beforeEach(() => {
    app = fastify()
    renderer = new TestRenderer()
    app.get('/object', (request, reply) => renderer.render(request, reply, options))
  })

  afterEach(async () => {
    await app.close()
  })

  for (const [encoding, compress] of [
    ['gzip', gzipSync],
    ['br', brotliCompressSync],
    ['zstd', zstdCompressSync],
  ] as const) {
    it.each([undefined, 'unknown', 'opaque-v1'])(
      `${encoding} with marker %s preserves bytes and metadata`,
      async (marker) => {
        const body = compress(plaintext)
        vi.spyOn(renderer, 'getAsset').mockResolvedValue({
          body,
          metadata: {
            contentEncoding: encoding,
            contentLength: body.length,
            eTag: '"stored"',
            cacheControl: 'public, max-age=3600, no-transform',
          },
        })
        const response = await app.inject({
          url: '/object',
          headers: marker ? { [GATEWAY_ENCODING_HEADER]: marker } : {},
        })
        const opaque = marker === 'opaque-v1'
        expect(response.rawPayload).toEqual(body)
        expect(response.headers[opaque ? 'sb-content-encoding' : 'content-encoding']).toBe(encoding)
        expect(
          response.headers[opaque ? 'content-encoding' : 'sb-content-encoding']
        ).toBeUndefined()
        expect(response.headers['content-length']).toBe(String(body.length))
        expect(response.headers.etag).toBe('"stored"')
        expect(response.headers['cache-control']).toContain('no-transform')
        expect(response.headers.vary).toContain(GATEWAY_ENCODING_HEADER)
      }
    )
  }

  it.each(['range', 'head', 'not-modified'] as const)(
    'preserves marked %s responses',
    async (kind) => {
      const full = gzipSync(plaintext)
      const body = kind === 'range' ? full.subarray(0, 8) : kind === 'head' ? full : undefined
      vi.spyOn(renderer, 'getAsset').mockResolvedValue({
        body,
        metadata: {
          contentEncoding: 'gzip',
          contentLength: body?.length,
          httpStatusCode: kind === 'range' ? 206 : kind === 'not-modified' ? 304 : 200,
          contentRange: kind === 'range' ? `bytes 0-7/${full.length}` : undefined,
          eTag: '"stored"',
          cacheControl: 'max-age=3600, no-transform',
        },
      })
      const response = await app.inject({
        url: '/object',
        method: kind === 'head' ? 'HEAD' : 'GET',
        headers: { [GATEWAY_ENCODING_HEADER]: 'opaque-v1' },
      })
      expect(response.statusCode).toBe(kind === 'range' ? 206 : kind === 'not-modified' ? 304 : 200)
      expect(response.rawPayload).toEqual(kind === 'range' ? body : Buffer.alloc(0))
      expect(response.headers['sb-content-encoding']).toBe('gzip')
      expect(response.headers['content-encoding']).toBeUndefined()
      expect(response.headers.etag).toBe('"stored"')
      expect(response.headers.vary).toContain(GATEWAY_ENCODING_HEADER)
      if (kind === 'range')
        expect(response.headers['content-range']).toBe(`bytes 0-7/${full.length}`)
      if (kind === 'head') expect(response.headers['content-length']).toBe(String(full.length))
    }
  )

  it('appends the protocol to an existing Vary value', async () => {
    vi.spyOn(renderer, 'getAsset').mockResolvedValue({
      body: plaintext,
      metadata: { contentEncoding: 'gzip', vary: 'Accept' },
    })
    const response = await app.inject('/object')
    expect(response.headers.vary).toBe(`Accept, ${GATEWAY_ENCODING_HEADER}`)
  })

  it('includes Vary when the backend throws a 304', async () => {
    vi.spyOn(renderer, 'getAsset').mockRejectedValue({ $metadata: { httpStatusCode: 304 } })
    const response = await app.inject('/object')
    expect(response.statusCode).toBe(304)
    expect(response.headers.vary).toContain(GATEWAY_ENCODING_HEADER)
  })

  it('does not mark ordinary objects', async () => {
    vi.spyOn(renderer, 'getAsset').mockResolvedValue({
      body: plaintext,
      metadata: { contentLength: plaintext.length },
    })
    const response = await app.inject({
      url: '/object',
      headers: { [GATEWAY_ENCODING_HEADER]: 'opaque-v1' },
    })
    expect(response.rawPayload).toEqual(plaintext)
    expect(response.headers['content-encoding']).toBeUndefined()
    expect(response.headers['sb-content-encoding']).toBeUndefined()
  })
})

describe('Renderer active content sandbox', () => {
  const { responseActiveContentSandboxEnabled } = getConfig()
  const svg = Buffer.from('<svg xmlns="http://www.w3.org/2000/svg"/>')
  const options = { bucket: 'bucket', key: 'object', version: undefined }
  let app: FastifyInstance
  let renderer: TestRenderer

  type Query = { download?: string; type?: string; stored?: string }
  // what a route passes as the stored type: metadata is jsonb, so not always a string
  let storedType: unknown

  beforeEach(() => {
    app = fastify()
    renderer = new TestRenderer()
    app.get('/object', (request, reply) =>
      renderer.render(request, reply, {
        ...options,
        download: (request.query as Query).download,
        mimetype: storedType ?? (request.query as Query).stored,
      })
    )
    app.head('/head', (request, reply) =>
      new HeadRenderer().render(request, reply, {
        ...options,
        object: {
          name: options.key,
          metadata: { mimetype: (request.query as Query).type },
        } as RenderOptions['object'],
      })
    )
  })

  afterEach(async () => {
    storedType = undefined
    mergeConfig({ responseActiveContentSandboxEnabled })
    await app.close()
  })

  function get(mimetype: string | undefined, url = '/object') {
    // a stream, like the storage backends return: Fastify sends its content type as is
    vi.spyOn(renderer, 'getAsset').mockResolvedValue({
      body: Readable.from([svg]),
      metadata: { mimetype, contentLength: svg.length },
    })
    return app.inject(url)
  }

  const activeTypes = [
    'image/svg+xml',
    'application/xhtml+xml',
    'text/xml',
    'application/xml',
    'application/atom+xml',
    'Application/XHTML+XML',
    'IMAGE/SVG+XML',
    'image/svg+xml; charset=utf-8',
    'application/xml;charset=UTF-8',
    '*/*',
    'not-a-media-type',
  ]
  const inertTypes = [
    'image/png',
    'application/pdf',
    'video/mp4',
    'text/plain',
    'application/json',
    'application/octet-stream',
  ]

  // the two ways a 304 reaches the renderer: the S3 backend throws it, the file backend returns it
  const notModified = [
    [
      'thrown by the backend',
      () =>
        vi.spyOn(renderer, 'getAsset').mockRejectedValue({ $metadata: { httpStatusCode: 304 } }),
    ],
    [
      'returned without a content type',
      () =>
        vi.spyOn(renderer, 'getAsset').mockResolvedValue({
          metadata: { httpStatusCode: 304, eTag: '"stored"' },
        }),
    ],
  ] as const

  describe('when disabled', () => {
    beforeEach(() => {
      mergeConfig({ responseActiveContentSandboxEnabled: false })
    })

    it.each(notModified)('adds nothing to a 304 %s', async (_name, mock) => {
      mock()
      const response = await app.inject('/object?stored=image/svg%2Bxml')

      expect(response.statusCode).toBe(304)
      expect(response.headers['content-security-policy']).toBeUndefined()
      expect(response.headers['x-content-type-options']).toBeUndefined()
    })

    it('adds nothing to a body sent without a content type', async () => {
      const response = await get(undefined)

      expect(response.statusCode).toBe(200)
      expect(response.headers['content-security-policy']).toBeUndefined()
      expect(response.headers['x-content-type-options']).toBeUndefined()
    })

    it.each([...activeTypes, ...inertTypes])('serves %j without extra headers', async (type) => {
      const response = await get(type)

      expect(response.statusCode).toBe(200)
      expect(response.headers['content-type']).toBe(type)
      expect(response.headers['content-security-policy']).toBeUndefined()
      expect(response.headers['x-content-type-options']).toBeUndefined()
    })

    it('still rewrites text/html to text/plain', async () => {
      const response = await get('text/html; charset=utf-8')

      expect(response.headers['content-type']).toBe('text/plain')
      expect(response.headers['content-security-policy']).toBeUndefined()
      expect(response.headers['x-content-type-options']).toBeUndefined()
    })
  })

  describe('when enabled', () => {
    beforeEach(() => {
      mergeConfig({ responseActiveContentSandboxEnabled: true })
    })

    it.each(activeTypes)('sandboxes %j and keeps its content type', async (type) => {
      const response = await get(type)

      expect(response.statusCode).toBe(200)
      expect(response.rawPayload).toEqual(svg)
      expect(response.headers['content-type']).toBe(type)
      expect(response.headers['content-security-policy']).toBe('sandbox')
      expect(response.headers['x-content-type-options']).toBe('nosniff')
      expect(response.headers['content-disposition']).toBeUndefined()
    })

    it.each(['text/html', 'TEXT/HTML', 'text/html; charset=utf-8'])(
      'sandboxes %j on top of the text/plain rewrite',
      async (type) => {
        const response = await get(type)

        expect(response.headers['content-type']).toBe('text/plain')
        expect(response.headers['content-security-policy']).toBe('sandbox')
        expect(response.headers['x-content-type-options']).toBe('nosniff')
      }
    )

    it.each(inertTypes)('leaves %j untouched', async (type) => {
      const response = await get(type)

      expect(response.statusCode).toBe(200)
      expect(response.headers['content-type']).toBe(type)
      expect(response.headers['content-security-policy']).toBeUndefined()
      expect(response.headers['x-content-type-options']).toBeUndefined()
    })

    it.each([
      ['/object?download', 'attachment;'],
      ['/object?download=logo.svg', "attachment; filename=logo.svg; filename*=UTF-8''logo.svg"],
    ])('keeps the headers on %s', async (url, disposition) => {
      const response = await get('image/svg+xml', url)

      expect(response.headers['content-disposition']).toBe(disposition)
      expect(response.headers['content-type']).toBe('image/svg+xml')
      expect(response.headers['content-security-policy']).toBe('sandbox')
      expect(response.headers['x-content-type-options']).toBe('nosniff')
    })

    it('leaves a downloaded inert type untouched', async () => {
      const response = await get('image/png', '/object?download=logo.png')

      expect(response.headers['content-disposition']).toContain('attachment')
      expect(response.headers['content-security-policy']).toBeUndefined()
      expect(response.headers['x-content-type-options']).toBeUndefined()
    })

    it('sends the same headers on HEAD', async () => {
      const active = await app.inject({ method: 'HEAD', url: '/head?type=image/svg%2Bxml' })
      expect(active.statusCode).toBe(200)
      expect(active.headers['content-type']).toBe('image/svg+xml')
      expect(active.headers['content-security-policy']).toBe('sandbox')
      expect(active.headers['x-content-type-options']).toBe('nosniff')

      const inert = await app.inject({ method: 'HEAD', url: '/head?type=image/png' })
      expect(inert.statusCode).toBe(200)
      expect(inert.headers['content-security-policy']).toBeUndefined()
      expect(inert.headers['x-content-type-options']).toBeUndefined()
    })

    it.each(notModified)('sandboxes a 304 %s for a stored active type', async (_name, mock) => {
      mock()
      const response = await app.inject('/object?stored=image/svg%2Bxml')

      expect(response.statusCode).toBe(304)
      expect(response.rawPayload).toHaveLength(0)
      expect(response.headers['content-security-policy']).toBe('sandbox')
      expect(response.headers['x-content-type-options']).toBe('nosniff')
    })

    it.each(notModified)(
      'leaves a 304 %s for a stored inert type untouched',
      async (_name, mock) => {
        mock()
        const response = await app.inject('/object?stored=image/png')

        expect(response.statusCode).toBe(304)
        expect(response.headers['content-security-policy']).toBeUndefined()
        expect(response.headers['x-content-type-options']).toBeUndefined()
      }
    )

    it.each(notModified)('adds nothing to a 304 %s when no type is known', async (_name, mock) => {
      mock()
      const response = await app.inject('/object')

      expect(response.statusCode).toBe(304)
      expect(response.headers['content-security-policy']).toBeUndefined()
      expect(response.headers['x-content-type-options']).toBeUndefined()
    })

    describe.each([
      { kind: 'a number', stored: 5 },
      { kind: 'zero', stored: 0 },
      { kind: 'a boolean', stored: true },
      { kind: 'false', stored: false },
      { kind: 'an array', stored: ['image/svg+xml'] },
      { kind: 'an object', stored: { type: 'image/svg+xml' } },
    ])('when the stored type is $kind', ({ stored }) => {
      it.each(notModified)('answers a 304 %s', async (_name, mock) => {
        storedType = stored
        mock()
        const response = await app.inject('/object')

        expect(response.statusCode).toBe(304)
        expect(response.headers['content-security-policy']).toBeUndefined()
        expect(response.headers['x-content-type-options']).toBeUndefined()
      })
    })

    it('prefers the type the response carries over the stored one', async () => {
      const response = await get('image/png', '/object?stored=image/svg%2Bxml')

      expect(response.headers['content-type']).toBe('image/png')
      expect(response.headers['content-security-policy']).toBeUndefined()
      expect(response.headers['x-content-type-options']).toBeUndefined()
    })

    it.each([undefined, ''])('sandboxes a body sent with the content type %j', async (type) => {
      // the stored type is not trusted to describe a body that goes out untyped
      const response = await get(type, '/object?stored=image/png')

      expect(response.statusCode).toBe(200)
      expect(response.rawPayload).toEqual(svg)
      expect(response.headers['content-type']).toBeUndefined()
      expect(response.headers['content-security-policy']).toBe('sandbox')
      expect(response.headers['x-content-type-options']).toBe('nosniff')
    })
  })

  describe('public object route', () => {
    let routeApp: FastifyInstance

    beforeEach(async () => {
      const backend = {
        getObject: vi.fn().mockRejectedValue({ $metadata: { httpStatusCode: 304 } }),
      }
      const storage = {
        asSuperUser: () => storage,
        findBucket: async () => ({ id: 'bucket', public: true }),
        from: () => ({
          findObject: async (name: string) => ({
            id: 'object',
            version: undefined,
            metadata: { mimetype: name.endsWith('.svg') ? 'image/svg+xml' : 'image/png' },
          }),
        }),
        location: { getKeyLocation: () => 'tenant/bucket/object' },
        renderer: () => new AssetRenderer(backend as never),
      }
      routeApp = fastify()
      routeApp.addSchema(errorSchema)
      setErrorHandler(routeApp)
      routeApp.decorateRequest('storage')
      routeApp.decorateRequest('tenantId', 'tenant')
      routeApp.decorateRequest('signals')
      routeApp.addHook('onRequest', async (request) => {
        request.storage = storage as never
        request.signals = { disconnect: new AbortController() } as never
      })
      await routeApp.register(getPublicObject, { prefix: '/object' })
    })

    afterEach(async () => {
      await routeApp.close()
    })

    it.each([
      [true, 'logo.svg', 'sandbox', 'nosniff'],
      [true, 'photo.png', undefined, undefined],
      [false, 'logo.svg', undefined, undefined],
    ])('enabled %s: a backend 304 for %s carries %s, %s', async (enabled, name, csp, nosniff) => {
      mergeConfig({ responseActiveContentSandboxEnabled: enabled })
      const response = await routeApp.inject({
        url: `/object/public/bucket/${name}`,
        headers: { 'if-none-match': '"etag"' },
      })

      expect(response.statusCode).toBe(304)
      expect(response.headers['content-security-policy']).toBe(csp)
      expect(response.headers['x-content-type-options']).toBe(nosniff)
    })
  })
})
