import { HeadRenderer } from '@storage/renderer/head'
import { InfoRenderer } from '@storage/renderer/info'
import fastify from 'fastify'
import { onTestFinished } from 'vitest'
import { setErrorHandler } from '../../error-handler'
import { withFiniteAjv } from '../../finite'
import { errorSchema } from '../../schemas/error'
import { authenticatedRoutes, publicRoutes } from './getObjectInfo'

function buildApp(
  metadata: Record<string, unknown> | null,
  options: { isPublic?: boolean; isAuthenticated?: boolean } = {}
) {
  const { isPublic = true, isAuthenticated = true } = options
  const object = {
    id: 'eaa8bdb5-2e00-4767-b5a9-d2502efe2196',
    name: 'page.txt',
    bucket_id: 'bucket',
    version: 'object-version',
    metadata,
  }
  const storage = {
    asSuperUser: () => storage,
    findBucket: async () => ({ id: 'bucket', public: isPublic }),
    from: () => ({ findObject: async () => object }),
    db: { hasMigration: async () => false },
    location: { getKeyLocation: () => 'tenant/bucket/page.txt' },
    renderer: (type?: string) => (type === 'info' ? new InfoRenderer() : new HeadRenderer()),
  }

  const app = fastify(withFiniteAjv({}))
  onTestFinished(() => app.close())
  app.addSchema(errorSchema)
  setErrorHandler(app)
  app.decorateRequest('storage')
  app.decorateRequest('tenantId', 'tenant')
  app.decorateRequest('isAuthenticated', isAuthenticated)
  app.addHook('preHandler', async (request) => {
    request.storage = storage as never
  })
  app.register(publicRoutes, { prefix: '/object' })
  app.register(authenticatedRoutes, { prefix: '/object' })
  return app
}

const HEAD_ROUTES = [
  '/object/public/bucket/page.txt',
  '/object/authenticated/bucket/page.txt',
  '/object/bucket/page.txt',
] as const

describe.each(HEAD_ROUTES)('HEAD %s X-Robots-Tag', (url) => {
  it.each([
    [{ xRobotsTag: 'all' }, 'all'],
    [{ xRobotsTag: 'max-snippet: 10, notranslate' }, 'max-snippet: 10, notranslate'],
    [{ xRobotsTag: 'archive.org_bot: noindex' }, 'archive.org_bot: noindex'],
    [{ xRobotsTag: '*: nofollow' }, '*: nofollow'],
    [{}, 'none'],
    [{ xRobotsTag: 'invalidrule' }, 'none'],
    [{ xRobotsTag: 'bot\r\n: noindex' }, 'none'],
    [{ xRobotsTag: 123 }, 'none'],
    [null, 'none'],
  ])('stored metadata %j sends %j', async (metadata, expected) => {
    const response = await buildApp(metadata).inject({
      method: 'HEAD',
      url,
      headers: { authorization: 'Bearer route-test' },
    })

    expect(response.statusCode).toBe(200)
    expect(response.headers['x-robots-tag']).toBe(expected)
  })
})

describe.each(HEAD_ROUTES)('HEAD %s download', (url) => {
  it.each([
    ['?download=report.pdf', "attachment; filename=report.pdf; filename*=UTF-8''report.pdf"],
    ['?download', 'attachment;'],
    ['?download=', 'attachment;'],
    [
      '?download=na%C3%AFve%20caf%C3%A9.txt',
      'attachment; filename="na_ve caf_.txt"; filename*=UTF-8\'\'na%C3%AFve%20caf%C3%A9.txt',
    ],
    ['', undefined],
  ])('query %j returns Content-Disposition %j', async (query, expected) => {
    const response = await buildApp({ xRobotsTag: 'all' }).inject({
      method: 'HEAD',
      url: `${url}${query}`,
      headers: { authorization: 'Bearer route-test' },
    })

    expect(response.statusCode).toBe(200)
    expect(response.body).toBe('')
    expect(response.headers['content-disposition']).toBe(expected)
    expect(response.headers['x-robots-tag']).toBe('all')
  })

  it('rejects duplicate download query parameters', async () => {
    const response = await buildApp({}).inject({
      method: 'HEAD',
      url: `${url}?download=a.pdf&download=b.pdf`,
      headers: { authorization: 'Bearer route-test' },
    })

    expect(response.statusCode).toBe(400)
    expect(response.headers['content-disposition']).toBeUndefined()
  })
})

describe('HEAD download rejection on private buckets', () => {
  it.each(['/object/public/bucket/page.txt', '/object/bucket/page.txt'])(
    'does not send Content-Disposition when unauthenticated HEAD %s is rejected',
    async (url) => {
      const response = await buildApp({}, { isPublic: false, isAuthenticated: false }).inject({
        method: 'HEAD',
        url: `${url}?download=report.pdf`,
      })

      expect(response.statusCode).toBe(400)
      expect(response.headers['content-disposition']).toBeUndefined()
    }
  )
})

describe('object info routes ignore download', () => {
  it.each([
    ['GET', '/object/info/public/bucket/page.txt?download=report.pdf'],
    ['GET', '/object/info/authenticated/bucket/page.txt?download=report.pdf'],
    ['GET', '/object/info/bucket/page.txt?download=report.pdf'],
    ['HEAD', '/object/info/authenticated/bucket/page.txt?download=report.pdf'],
    ['HEAD', '/object/info/bucket/page.txt?download=report.pdf'],
  ] as const)('%s %s omits Content-Disposition', async (method, url) => {
    const response = await buildApp({}).inject({
      method,
      url,
      headers: { authorization: 'Bearer route-test' },
    })

    expect(response.statusCode).toBe(200)
    expect(response.headers['content-disposition']).toBeUndefined()
  })
})
