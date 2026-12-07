import { isImageTransformationEnabled } from '@storage/limits'
import { ImageRenderer } from '@storage/renderer'
import fastify from 'fastify'
import { onTestFinished, vi } from 'vitest'
import { withFiniteAjv } from '../../finite'
import { authSchema } from '../../schemas/auth'
import { errorSchema } from '../../schemas/error'
import getSignedURLs from './getSignedURLs'

vi.mock('@storage/limits', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@storage/limits')>()),
  isImageTransformationEnabled: vi.fn(),
}))

async function createApp(enabled = true) {
  vi.mocked(isImageTransformationEnabled).mockResolvedValue(enabled)
  const signObjectUrls = vi.fn().mockResolvedValue([])
  const app = fastify(withFiniteAjv({}))
  onTestFinished(() => app.close())
  app.addSchema(authSchema)
  app.addSchema(errorSchema)
  app.decorateRequest('storage')
  app.addHook('preHandler', async (request) => {
    request.storage = { from: () => ({ signObjectUrls }) } as never
  })
  app.register(getSignedURLs)
  await app.ready()
  return { app, signObjectUrls }
}

const headers = { authorization: 'Bearer route-test' }

describe('batch signed image URLs', () => {
  it('uses the same signed transformations as the single-object route', async () => {
    const { app, signObjectUrls } = await createApp()
    const transform = {
      width: 100,
      height: 200,
      resize: 'contain' as const,
      format: 'origin' as const,
    }
    const response = await app.inject({
      method: 'POST',
      url: '/sign/avatars',
      headers,
      payload: { expiresIn: 60, paths: ['cat.png'], transform },
    })
    expect(response.statusCode).toBe(200)
    expect(signObjectUrls).toHaveBeenCalledWith(['cat.png'], 60, {
      transformations: ImageRenderer.applyTransformation(transform, true).join(','),
      format: 'origin',
    })
  })

  it('preserves ordinary signing when transformations are disabled', async () => {
    const { app, signObjectUrls } = await createApp(false)
    const response = await app.inject({
      method: 'POST',
      url: '/sign/avatars',
      headers,
      payload: { expiresIn: 60, paths: ['cat.png'], transform: { width: 100 } },
    })
    expect(response.statusCode).toBe(200)
    expect(signObjectUrls).toHaveBeenCalledWith(['cat.png'], 60, undefined)
  })

  it.each([undefined, {}, { format: 'origin' }])(
    'preserves single-object defaults for %j',
    async (transform) => {
      const { app, signObjectUrls } = await createApp()
      const response = await app.inject({
        method: 'POST',
        url: '/sign/avatars',
        headers,
        payload: { expiresIn: 60, paths: ['cat.png'], ...(transform ? { transform } : {}) },
      })
      expect(response.statusCode).toBe(200)
      expect(signObjectUrls).toHaveBeenCalledWith(['cat.png'], 60, {
        transformations: '',
        format: transform?.format || '',
      })
    }
  )

  it('rejects invalid transformation options before signing', async () => {
    const { app, signObjectUrls } = await createApp()
    const response = await app.inject({
      method: 'POST',
      url: '/sign/avatars',
      headers,
      payload: { expiresIn: 60, paths: ['cat.png'], transform: { quality: 5 } },
    })
    expect(response.statusCode).toBe(400)
    expect(signObjectUrls).not.toHaveBeenCalled()
  })
})
