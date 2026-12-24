import { HeadRenderer } from '@storage/renderer'
import { InfoRenderer } from '@storage/renderer/info'
import fastify, { FastifyInstance } from 'fastify'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { setErrorHandler } from '../../error-handler'
import { withFiniteAjv } from '../../finite'
import { authSchema } from '../../schemas/auth'
import { errorSchema } from '../../schemas/error'
import { publicRoutes as getObjectInfoPublicRoutes } from '../object/getObjectInfo'
import getSignedURL from '../object/getSignedURL'
import getSignedURLs from '../object/getSignedURLs'
import renderAuthenticatedImage from './renderAuthenticatedImage'
import renderPublicImage from './renderPublicImage'
import renderSignedImage from './renderSignedImage'

describe('image render routes', () => {
  let app: FastifyInstance
  const obj = { id: 'object', version: 'v1', metadata: {} }
  const signObjectUrl = vi.fn(async () => '/object/sign/bucket/cat.png?token=signed')
  const signObjectUrls = vi.fn(async () => [
    {
      error: null,
      path: 'cat.png',
      signedURL: '/render/image/sign/bucket/cat.png?token=bulk',
    },
  ])
  const renderer = {
    setLimits: vi.fn(() => renderer),
    setTransformations: vi.fn(() => renderer),
    setTransformationsFromString: vi.fn(() => renderer),
    render: vi.fn((_req, reply, _options: { object: typeof obj }) => reply.send('ok')),
  }

  beforeEach(async () => {
    const storage = {
      asSuperUser: () => storage,
      db: { hasMigration: async () => false },
      findBucket: async () => ({ id: 'bucket', public: true }),
      from: () => ({
        findObject: async () => obj,
        signObjectUrl,
        signObjectUrls,
        verifyObjectSignature: async () => ({
          url: 'bucket/cat.png',
          transformations: '',
          format: undefined,
          exp: Math.floor(Date.now() / 1000) + 60,
          versionId: undefined,
        }),
      }),
      location: { getKeyLocation: () => 'tenant/bucket/cat.png' },
      renderer: (type?: string) => {
        if (type === 'head') return new HeadRenderer()
        if (type === 'info') return new InfoRenderer()
        return renderer
      },
    }
    app = fastify(withFiniteAjv({}))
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
    await app.register(renderPublicImage, { prefix: '/render/image' })
    await app.register(renderSignedImage, { prefix: '/render/image' })
    await app.register(renderAuthenticatedImage, { prefix: '/render/image' })
    await app.register(getSignedURL, { prefix: '/object' })
    await app.register(getSignedURLs, { prefix: '/object' })
    await app.register(getObjectInfoPublicRoutes, { prefix: '/object' })
  })

  afterEach(async () => {
    await app.close()
    vi.clearAllMocks()
  })

  it.each([
    ['public', '/render/image/public/bucket/cat.png'],
    ['authenticated', '/render/image/authenticated/bucket/cat.png'],
    ['signed', '/render/image/sign/bucket/cat.png?token=t'],
  ])('%s route passes the DB row to the renderer as object', async (_name, url) => {
    const response = await app.inject(url)

    expect(response.statusCode).toBe(200)
    expect(renderer.render).toHaveBeenCalledOnce()
    expect(renderer.render.mock.calls[0]?.[2].object).toBe(obj)
  })

  it.each([
    {
      query: 'width=2500&height=1250',
      transform: { width: 2500, height: 1250 },
      signTransform: { width: 2500, height: 1250, resize: 'cover' },
      expectedHeader: 'height:1000,width:2000,resizing_type:fill',
      expectedSignedTransform: 'height:1000,width:2000,resize:cover',
    },
    {
      query: 'width=400&resize=fill',
      transform: { width: 400, resize: 'fill' },
      expectedHeader: 'width:400,resizing_type:fit',
      expectedSignedTransform: 'width:400,resize:fill',
    },
    {
      query: 'height=400&resize=fill',
      transform: { height: 400, resize: 'fill' },
      expectedHeader: 'height:400,resizing_type:fit',
      expectedSignedTransform: 'height:400,resize:fill',
    },
    {
      query: 'width=400',
      transform: { width: 400 },
      expectedHeader: 'width:400,resizing_type:fit',
      expectedSignedTransform: 'width:400,resize:undefined',
    },
    {
      query: 'width=0&height=400&resize=cover',
      transform: { width: 0, height: 400, resize: 'cover' },
      expectedHeader: 'height:400,resizing_type:fit',
      expectedSignedTransform: 'height:400,resize:cover',
    },
  ])(
    'keeps $query consistent across render, info, HEAD, and sign routes',
    async ({
      query,
      transform,
      signTransform = transform,
      expectedHeader,
      expectedSignedTransform,
    }) => {
      const renderRes = await app.inject(`/render/image/public/bucket/cat.png?${query}`)
      expect(renderRes.statusCode).toBe(200)
      expect(renderer.setTransformations).toHaveBeenCalledWith(expect.objectContaining(transform))

      const infoRes = await app.inject(`/object/info/public/bucket/cat.png?${query}`)
      expect(infoRes.statusCode).toBe(200)
      expect(infoRes.headers['x-transformations']).toBe(expectedHeader)

      const headRes = await app.inject({
        method: 'HEAD',
        url: `/object/public/bucket/cat.png?${query}`,
      })
      expect(headRes.statusCode).toBe(200)
      expect(headRes.headers['x-transformations']).toBe(expectedHeader)

      const signRes = await app.inject({
        method: 'POST',
        url: '/object/sign/bucket/cat.png',
        headers: { authorization: 'Bearer test' },
        payload: { expiresIn: 60, transform: signTransform },
      })
      expect(signRes.statusCode).toBe(200)
      expect(signObjectUrl).toHaveBeenCalledWith(
        'cat.png',
        60,
        { transformations: expectedSignedTransform, format: '' },
        undefined
      )
    }
  )
  it('passes image transformations to bulk signed URLs', async () => {
    const response = await app.inject({
      method: 'POST',
      url: '/object/sign/bucket',
      headers: { authorization: 'Bearer <redacted>' },
      payload: {
        expiresIn: 60,
        paths: ['cat.png'],
        transform: { width: 400, height: 300, resize: 'cover', format: 'webp' },
      },
    })

    expect(response.statusCode).toBe(200)
    expect(signObjectUrls).toHaveBeenCalledWith(['cat.png'], 60, {
      transformations: 'height:300,width:400,resize:cover,format:webp',
      format: 'webp',
    })
  })
})
