import { createServer, type Server } from 'node:http'
import { type AddressInfo } from 'node:net'
import { S3Client, S3ServiceException } from '@aws-sdk/client-s3'
import { ERRORS, StorageBackendError } from '@internal/errors'
import {
  EDGE_CACHE_CONTROL_HEADER,
  GATEWAY_EDGE_CACHE_HEADER,
  withoutWeakPrefix,
} from '@internal/http/edge-cache'
import { S3Backend } from '@storage/backend/s3'
import { AssetRenderer } from '@storage/renderer/asset'
import { HeadRenderer } from '@storage/renderer/head'
import { InfoRenderer } from '@storage/renderer/info'
import { Renderer } from '@storage/renderer/renderer'
import fastify, { FastifyInstance, FastifyReply, FastifyRequest } from 'fastify'
import { DatabaseError } from 'pg'
import { getConfig, mergeConfig } from '../../config'
import { setErrorHandler } from '../../http/error-handler'

const GATEWAY_VALUE = 'max-age=86400, stale-while-revalidate=3600'
const EDGE_VALUE = `public, ${GATEWAY_VALUE}`
const fromGateway = { [GATEWAY_EDGE_CACHE_HEADER]: GATEWAY_VALUE }

const { responseEdgeCacheEnabled } = getConfig()

beforeEach(() => {
  mergeConfig({ responseEdgeCacheEnabled: true })
})

afterEach(() => {
  mergeConfig({ responseEdgeCacheEnabled })
})

describe('withoutWeakPrefix', () => {
  it.each([
    ['"a"', '"a"'],
    ['W/"a"', '"a"'],
    ['W/"a", "b",W/"c"', '"a", "b","c"'],
    ['"x,W/", W/"y"', '"x,W/", "y"'],
    ['*', '*'],
    [undefined, undefined],
  ])('turns %j into %j', (value, expected) => {
    expect(withoutWeakPrefix(value)).toBe(expected)
  })
})

describe('edge cache header', () => {
  let upstream: Server
  let backend: S3Backend
  let app: FastifyInstance
  let upstreamStatus: number

  class SharedCacheRenderer extends AssetRenderer {
    protected sMaxAge = 31536000
  }

  beforeEach(async () => {
    upstreamStatus = 200
    // Compares ETags strongly, so a weak one only matches once its prefix is removed
    upstream = createServer((request, response) => {
      const headers = { etag: '"stored"', 'cache-control': 'no-cache' }
      if (upstreamStatus !== 200) {
        response.writeHead(upstreamStatus).end()
      } else if (request.headers['if-none-match'] === '"stored"') {
        response.writeHead(304, headers).end()
      } else {
        response.writeHead(200, { ...headers, 'content-length': 5 }).end('hello')
      }
    })
    await new Promise<void>((resolve) => upstream.listen(0, '127.0.0.1', resolve))
    const { port } = upstream.address() as AddressInfo
    const clientConfig = {
      endpoint: `http://127.0.0.1:${port}`,
      region: 'us-east-1',
      forcePathStyle: true,
    }
    backend = new S3Backend(clientConfig)
    backend.client = new S3Client({
      ...clientConfig,
      maxAttempts: 1,
      credentials: { accessKeyId: 'access-key', secretAccessKey: 'secret-key' },
    })

    const render =
      (renderer: Renderer, expires?: string) => (request: FastifyRequest, reply: FastifyReply) =>
        renderer.render(request, reply, {
          bucket: 'bucket',
          key: 'object.txt',
          version: undefined,
          expires,
          object: { id: 'id', name: 'object.txt', metadata: { eTag: '"stored"' } } as never,
        })
    app = fastify({ exposeHeadRoutes: false })
    setErrorHandler(app)
    app.get('/object', render(new SharedCacheRenderer(backend)))
    app.get('/signed', render(new SharedCacheRenderer(backend), 'Thu, 01 Jan 2099 00:00:00 GMT'))
    app.get('/info', render(new InfoRenderer()))
    app.head('/object', render(new HeadRenderer()))
    app.get('/head-renderer', render(new HeadRenderer()))
  })

  afterEach(async () => {
    await app.close()
    backend.client.destroy()
    await new Promise((resolve) => upstream.close(resolve))
  })

  it.each(['/object', '/signed'])('is sent on a 200 and a 304 for %s', async (url) => {
    const full = await app.inject({ url, headers: fromGateway })
    const unchanged = await app.inject({
      url,
      headers: { ...fromGateway, 'if-none-match': 'W/"stored"' },
    })

    expect(full.statusCode).toBe(200)
    expect(full.headers[EDGE_CACHE_CONTROL_HEADER]).toBe(EDGE_VALUE)
    expect(unchanged.statusCode).toBe(304)
    expect(unchanged.headers[EDGE_CACHE_CONTROL_HEADER]).toBe(EDGE_VALUE)
  })

  it('leaves Cache-Control as stored, without s-maxage', async () => {
    const response = await app.inject({
      url: '/object',
      headers: { ...fromGateway, 'if-none-match': '"stored"' },
    })
    expect(response.headers['cache-control']).toBe('no-cache')
  })

  it.each([
    ['the gateway did not ask for it', undefined, true],
    ['the setting is off', GATEWAY_VALUE, false],
    ['the value is empty', '', true],
    ['max-age is 0', 'max-age=0, stale-while-revalidate=60', true],
    ['max-age is not a whole number', 'max-age=1.5, stale-while-revalidate=60', true],
    ['max-age is too long', 'max-age=100000000, stale-while-revalidate=60', true],
    ['a value is missing', 'max-age=60', true],
    ['there are extra directives', `${GATEWAY_VALUE}, no-store`, true],
  ])('changes nothing when %s', async (_name, value, enabled) => {
    mergeConfig({ responseEdgeCacheEnabled: enabled })
    const headers: Record<string, string> =
      value === undefined ? {} : { [GATEWAY_EDGE_CACHE_HEADER]: value }
    const response = await app.inject({
      url: '/object',
      headers: { ...headers, 'if-none-match': '"stored"' },
    })
    expect(response.headers[EDGE_CACHE_CONTROL_HEADER]).toBeUndefined()
    expect(response.headers['cache-control']).toBe('no-cache, s-maxage=31536000')
  })

  it.each([
    ['GET', '/info'],
    ['HEAD', '/object'],
    ['GET', '/head-renderer'],
  ] as const)('is never sent for metadata: %s %s', async (method, url) => {
    const response = await app.inject({ method, url, headers: fromGateway })
    expect(response.statusCode).toBe(200)
    expect(response.headers[EDGE_CACHE_CONTROL_HEADER]).toBeUndefined()
  })

  it('keeps a missing object a 400, so the edge drops its copy', async () => {
    upstreamStatus = 404
    const response = await app.inject({
      url: '/object',
      headers: { ...fromGateway, 'if-none-match': '"stored"' },
    })
    expect(response.statusCode).toBe(400)
    expect(response.headers[EDGE_CACHE_CONTROL_HEADER]).toBeUndefined()
  })
})

describe('errors while the edge rechecks a copy', () => {
  const s3Error = (httpStatusCode: number) =>
    new S3ServiceException({
      name: 'SlowDown',
      $fault: 'server',
      message: 'Please reduce your request rate.',
      $metadata: { httpStatusCode },
    })
  const slowDatabase = () =>
    new DatabaseError('sorry, too many clients already', 0, 'error') as unknown as Error

  async function statusFor(error: Error, headers: Record<string, string>) {
    const app = fastify()
    setErrorHandler(app)
    app.get('/', async (_request, reply) => {
      reply.header(EDGE_CACHE_CONTROL_HEADER, EDGE_VALUE)
      throw error
    })
    try {
      const response = await app.inject({ url: '/', headers })
      expect(response.headers[EDGE_CACHE_CONTROL_HEADER]).toBeUndefined()
      return response.statusCode
    } finally {
      await app.close()
    }
  }

  it.each<[string, () => Error, number, number]>([
    ['database overload', slowDatabase, 429, 503],
    ['rate limit', () => Object.assign(new Error('slow'), { statusCode: 429 }), 429, 503],
    ['S3 503', () => StorageBackendError.fromError(s3Error(503)), 400, 503],
    ['lock timeout', () => ERRORS.LockTimeout(), 400, 503],
    ['image service busy', () => ERRORS.ImageProcessingError(429, 'busy'), 400, 503],
    ['image service timeout', () => ERRORS.ImageProcessingError(408, 'timeout'), 400, 503],
    ['database timeout', () => ERRORS.DatabaseTimeout(), 544, 544],
    ['missing object', () => ERRORS.NoSuchKey('key'), 400, 400],
    ['access denied', () => ERRORS.AccessDenied('no'), 400, 400],
    ['invalid image', () => ERRORS.ImageProcessingError(422, 'invalid'), 400, 400],
  ])('%s', async (_name, makeError, usual, onRecheck) => {
    const conditional = { 'if-none-match': '"stored"' }

    expect(await statusFor(makeError(), { ...fromGateway, ...conditional })).toBe(onRecheck)
    // Not a recheck, or not from the gateway: clients keep getting today's status
    expect(await statusFor(makeError(), fromGateway)).toBe(usual)
    expect(await statusFor(makeError(), conditional)).toBe(usual)
  })
})
