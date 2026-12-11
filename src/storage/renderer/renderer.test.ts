import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises'
import { createServer, type OutgoingHttpHeaders, type Server } from 'node:http'
import { type AddressInfo } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { brotliCompressSync, gzipSync, zstdCompressSync } from 'node:zlib'
import { GATEWAY_ENCODING_HEADER } from '@internal/http/content-encoding'
import { FileBackend } from '@storage/backend/file'
import { S3Backend } from '@storage/backend/s3'
import fastify, { FastifyInstance, FastifyReply, FastifyRequest } from 'fastify'
import { getConfig } from '../../config'
import { setErrorHandler } from '../../http/error-handler'
import getPublicObject from '../../http/routes/object/getPublicObject'
import { errorSchema } from '../../http/schemas/error'
import { AssetRenderer } from './asset'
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

  beforeEach(async () => {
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
      from: () => ({ findObject: async () => ({ id: 'object', version: undefined }) }),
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
    backend = new S3Backend({
      endpoint: `http://127.0.0.1:${port}`,
      region: 'us-east-1',
      forcePathStyle: true,
      accessKey: 'access-key',
      secretKey: 'secret-key',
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
