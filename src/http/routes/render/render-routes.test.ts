import fastify, { type FastifyInstance, type InjectOptions } from 'fastify'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { setErrorHandler } from '../../error-handler'
import { withFiniteAjv } from '../../finite'
import { authSchema } from '../../schemas/auth'
import { errorSchema } from '../../schemas/error'
import { publicRoutes as getObjectInfoPublicRoutes } from '../object/getObjectInfo'
import getSignedURL from '../object/getSignedURL'
import renderAuthenticatedImage from './renderAuthenticatedImage'
import renderPublicImage from './renderPublicImage'
import renderSignedImage from './renderSignedImage'

type RoutePlugin = (fastify: FastifyInstance) => Promise<void>

async function createRouteTestHarness(plugins: {
  renderPublic: RoutePlugin
  renderAuthenticated?: RoutePlugin
  renderSigned?: RoutePlugin
  signUrl: RoutePlugin
  objectInfoPublic: RoutePlugin
}) {
  const obj = { id: 'object', version: 'v1', metadata: {} }
  const signObjectUrl = vi.fn(async () => '/object/sign/bucket/cat.png?token=signed')
  const renderer = {
    setLimits: vi.fn(() => renderer),
    setTransformations: vi.fn(() => renderer),
    setTransformationsFromString: vi.fn(() => renderer),
    render: vi.fn((_req, reply, _options: { object: typeof obj }) => reply.send('ok')),
  }
  const storage = {
    asSuperUser: () => storage,
    db: { hasMigration: async () => false },
    findBucket: async () => ({ id: 'bucket', public: true }),
    from: () => ({
      findObject: async () => obj,
      signObjectUrl,
      verifyObjectSignature: async () => ({
        url: 'bucket/cat.png',
        transformations: '',
        format: undefined,
        exp: Math.floor(Date.now() / 1000) + 60,
        versionId: undefined,
      }),
    }),
    location: { getKeyLocation: () => 'tenant/bucket/cat.png' },
    renderer: () => renderer,
  }

  const app = fastify(withFiniteAjv({}))
  app.addSchema(authSchema)
  app.addSchema(errorSchema)
  setErrorHandler(app)
  app.decorateRequest('storage')
  app.decorateRequest('tenantId', 'tenant')
  app.decorateRequest('signals')
  app.addHook('onRequest', async (request) => {
    request.storage = storage as never
    request.signals = { disconnect: new AbortController() } as never
  })

  await app.register(plugins.renderPublic, { prefix: '/render/image' })
  if (plugins.renderSigned) {
    await app.register(plugins.renderSigned, { prefix: '/render/image' })
  }
  if (plugins.renderAuthenticated) {
    await app.register(plugins.renderAuthenticated, { prefix: '/render/image' })
  }
  await app.register(plugins.signUrl, { prefix: '/object' })
  await app.register(plugins.objectInfoPublic, { prefix: '/object' })

  return { app, obj, renderer, signObjectUrl }
}

const signRequest = (transform: Record<string, unknown>): InjectOptions => ({
  method: 'POST',
  url: '/object/sign/bucket/cat.png',
  headers: { authorization: 'Bearer test' },
  payload: { expiresIn: 60, transform },
})

describe('image render routes', () => {
  let harness: Awaited<ReturnType<typeof createRouteTestHarness>>

  beforeEach(async () => {
    harness = await createRouteTestHarness({
      renderPublic: renderPublicImage,
      renderAuthenticated: renderAuthenticatedImage,
      renderSigned: renderSignedImage,
      signUrl: getSignedURL,
      objectInfoPublic: getObjectInfoPublicRoutes,
    })
  })

  afterEach(async () => {
    await harness.app.close()
    vi.clearAllMocks()
  })

  it.each([
    ['public', '/render/image/public/bucket/cat.png'],
    ['authenticated', '/render/image/authenticated/bucket/cat.png'],
    ['signed', '/render/image/sign/bucket/cat.png?token=t'],
  ])('%s route passes the DB row to the renderer as object', async (_name, url) => {
    const response = await harness.app.inject(url)

    expect(response.statusCode).toBe(200)
    expect(harness.renderer.render).toHaveBeenCalledOnce()
    expect(harness.renderer.render.mock.calls[0]?.[2].object).toBe(harness.obj)
  })

  it.each<[string, InjectOptions, string]>([
    [
      'public oversized width',
      { method: 'GET', url: '/render/image/public/bucket/cat.png?width=2001' },
      'querystring/width must be <= 2000',
    ],
    [
      'authenticated oversized height with zero width',
      { method: 'GET', url: '/render/image/authenticated/bucket/cat.png?width=0&height=2001' },
      'querystring/height must be <= 2000',
    ],
    [
      'public negative width',
      { method: 'GET', url: '/render/image/public/bucket/cat.png?width=-1' },
      'querystring/width must be >= 0',
    ],
    [
      'signed URL oversized width',
      signRequest({ width: 2001 }),
      'body/transform/width must be <= 2000',
    ],
    [
      'signed URL negative height',
      signRequest({ height: -1 }),
      'body/transform/height must be >= 0',
    ],
  ])('rejects %s before entering the handler', async (_name, request, expectedMessage) => {
    const response = await harness.app.inject(request)

    expect(response.statusCode).toBe(400)
    expect(response.json()).toMatchObject({ code: 'InvalidRequest', message: expectedMessage })
    expect(harness.renderer.render).not.toHaveBeenCalled()
    expect(harness.signObjectUrl).not.toHaveBeenCalled()
  })

  it('accepts zero dimensions as omitted axes on render and sign routes', async () => {
    const renderRes = await harness.app.inject(
      '/render/image/public/bucket/cat.png?width=0&height=100'
    )
    expect(renderRes.statusCode).toBe(200)
    expect(harness.renderer.setTransformations).toHaveBeenCalledWith(
      expect.objectContaining({ width: 0, height: 100 })
    )

    const signRes = await harness.app.inject(signRequest({ width: 0, height: 100 }))
    expect(signRes.statusCode).toBe(200)
    expect(harness.signObjectUrl).toHaveBeenCalledOnce()
  })

  it('keeps object info and HEAD routes compatible for out-of-range positive dimensions', async () => {
    expect(
      (await harness.app.inject('/object/info/public/bucket/cat.png?width=2500&height=1250'))
        .statusCode
    ).toBe(200)
    expect(
      (
        await harness.app.inject({
          method: 'HEAD',
          url: '/object/public/bucket/cat.png?width=2500',
        })
      ).statusCode
    ).toBe(200)
    expect(harness.renderer.render).toHaveBeenCalledTimes(2)

    expect(
      (await harness.app.inject('/object/info/public/bucket/cat.png?width=-1')).statusCode
    ).toBe(400)
    expect(
      (await harness.app.inject('/object/info/public/bucket/cat.png?format=avif%0Amalicious'))
        .statusCode
    ).toBe(400)
  })
})

describe('image render routes with custom min/max limits', () => {
  afterEach(() => {
    vi.unstubAllEnvs()
    vi.resetModules()
  })

  it('enforces custom min/max on render and sign while keeping 0 and object info compatible', async () => {
    vi.stubEnv('IMAGE_TRANSFORMATION_LIMIT_MIN_SIZE', '16')
    vi.stubEnv('IMAGE_TRANSFORMATION_LIMIT_MAX_SIZE', '2400')
    vi.resetModules()

    const { getConfig, setEnvPaths } = await import('../../../config')
    setEnvPaths([])
    getConfig({ reload: true })

    const [{ default: renderPublic }, { default: signUrl }, { publicRoutes: objectInfoPublic }] =
      await Promise.all([
        import('./renderPublicImage'),
        import('../object/getSignedURL'),
        import('../object/getObjectInfo'),
      ])

    const custom = await createRouteTestHarness({ renderPublic, signUrl, objectInfoPublic })

    try {
      expect(
        (await custom.app.inject('/render/image/public/bucket/cat.png?width=0&height=16'))
          .statusCode
      ).toBe(200)
      expect(
        (await custom.app.inject('/render/image/public/bucket/cat.png?width=2400')).statusCode
      ).toBe(200)

      const belowMin = await custom.app.inject(
        '/render/image/public/bucket/cat.png?width=0&height=15'
      )
      expect(belowMin.statusCode).toBe(400)
      expect(belowMin.json().message).toContain('querystring/height must be >= 16')

      const aboveMax = await custom.app.inject('/render/image/public/bucket/cat.png?width=2401')
      expect(aboveMax.statusCode).toBe(400)
      expect(aboveMax.json().message).toBe('querystring/width must be <= 2400')

      const signBelowMin = await custom.app.inject(signRequest({ width: 15 }))
      expect(signBelowMin.statusCode).toBe(400)
      expect(signBelowMin.json().message).toContain('body/transform/width must be >= 16')
      expect(custom.signObjectUrl).not.toHaveBeenCalled()

      expect(
        (await custom.app.inject('/object/info/public/bucket/cat.png?width=15&height=2401'))
          .statusCode
      ).toBe(200)
      expect(
        (await custom.app.inject({ method: 'HEAD', url: '/object/public/bucket/cat.png?width=15' }))
          .statusCode
      ).toBe(200)
    } finally {
      await custom.app.close()
    }
  })
})
