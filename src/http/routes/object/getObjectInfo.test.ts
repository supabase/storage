import { HeadRenderer } from '@storage/renderer/head'
import fastify from 'fastify'
import { onTestFinished } from 'vitest'
import { withFiniteAjv } from '../../finite'
import { errorSchema } from '../../schemas/error'
import { authenticatedRoutes, publicRoutes } from './getObjectInfo'

function buildApp(metadata: Record<string, unknown> | null) {
  const object = {
    id: 'eaa8bdb5-2e00-4767-b5a9-d2502efe2196',
    name: 'page.txt',
    bucket_id: 'bucket',
    version: 'object-version',
    metadata,
  }
  const storage = {
    asSuperUser: () => storage,
    findBucket: async () => ({ id: 'bucket', public: true }),
    from: () => ({ findObject: async () => object }),
    db: { hasMigration: async () => false },
    location: { getKeyLocation: () => 'tenant/bucket/page.txt' },
    renderer: () => new HeadRenderer(),
  }

  const app = fastify(withFiniteAjv({}))
  onTestFinished(() => app.close())
  app.addSchema(errorSchema)
  app.decorateRequest('storage')
  app.decorateRequest('tenantId', 'tenant')
  app.decorateRequest('isAuthenticated', true)
  app.addHook('preHandler', async (request) => {
    request.storage = storage as never
  })
  app.register(publicRoutes, { prefix: '/object' })
  app.register(authenticatedRoutes, { prefix: '/object' })
  return app
}

describe.each([
  '/object/public/bucket/page.txt',
  '/object/authenticated/bucket/page.txt',
  '/object/bucket/page.txt',
])('HEAD %s X-Robots-Tag', (url) => {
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
