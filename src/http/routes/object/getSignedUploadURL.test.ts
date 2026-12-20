import fastify from 'fastify'
import { onTestFinished, vi } from 'vitest'
import { setErrorHandler } from '../../error-handler'
import { withFiniteAjv } from '../../finite'
import { signals } from '../../plugins/signals'
import { authSchema } from '../../schemas/auth'
import { errorSchema } from '../../schemas/error'
import getSignedUploadURL from './getSignedUploadURL'
import uploadSignedObject from './uploadSignedObject'

async function createApp() {
  const signUploadObjectUrl = vi.fn().mockResolvedValue({
    url: '/object/upload/sign/avatars/cat.png?token=signed-jwt',
    token: 'signed-jwt',
  })
  const verifyObjectSignature = vi.fn().mockResolvedValue({
    owner: 'owner-1',
    upsert: true,
    maxSize: 512,
    contentType: 'image/png',
  })
  const uploadFromRequest = vi.fn().mockResolvedValue({
    objectMetadata: { httpStatusCode: 200 },
    path: 'avatars/cat.png',
    version: 'v1',
  })

  const storageFrom = vi.fn(() => ({
    signUploadObjectUrl,
    verifyObjectSignature,
    uploadFromRequest,
  }))

  const app = fastify(withFiniteAjv({}))
  onTestFinished(() => app.close())
  app.addSchema(authSchema)
  app.addSchema(errorSchema)
  setErrorHandler(app)
  app.addContentTypeParser('*', (_request, _payload, done) => done(null))
  app.register(signals)
  app.decorateRequest('owner', undefined)
  app.decorateRequest('storage')
  app.addHook('preHandler', async (request) => {
    request.owner = 'owner-1'
    request.storage = {
      from: storageFrom,
      asSuperUser: () => ({ from: storageFrom }),
    } as never
  })
  app.register(getSignedUploadURL, { prefix: '/object' })
  app.register(uploadSignedObject, { prefix: '/object' })
  await app.ready()
  return { app, signUploadObjectUrl, verifyObjectSignature, uploadFromRequest }
}

describe('getSignedUploadURL and uploadSignedObject constraints', () => {
  it('passes x-upload-max-size and x-upload-content-type to signUploadObjectUrl', async () => {
    const { app, signUploadObjectUrl } = await createApp()
    const res = await app.inject({
      method: 'POST',
      url: '/object/upload/sign/avatars/cat.png',
      headers: {
        authorization: 'Bearer test',
        'x-upsert': 'true',
        'x-upload-max-size': ' 1024 ',
        'x-upload-content-type': 'image/png',
      },
    })

    expect(res.statusCode).toBe(200)
    expect(signUploadObjectUrl).toHaveBeenCalledWith(
      'cat.png',
      'avatars/cat.png',
      expect.any(Number),
      'owner-1',
      expect.objectContaining({
        upsert: true,
        maxSize: 1024,
        contentType: 'image/png',
      })
    )
  })

  it.each([
    { headers: { 'x-upload-max-size': '-5' } },
    { headers: { 'x-upload-max-size': 'abc' } },
    { headers: { 'x-upload-max-size': '9007199254740992' } },
    { headers: { 'x-upload-content-type': '   ' } },
  ])('rejects invalid upload constraint headers %o', async ({ headers }) => {
    const { app, signUploadObjectUrl } = await createApp()
    const res = await app.inject({
      method: 'POST',
      url: '/object/upload/sign/avatars/cat.png',
      headers: { authorization: 'Bearer test', ...headers },
    })

    expect(res.statusCode).toBe(400)
    expect(signUploadObjectUrl).not.toHaveBeenCalled()
  })

  it('forwards verified maxSize and contentType from token into uploadFromRequest', async () => {
    const { app, verifyObjectSignature, uploadFromRequest } = await createApp()
    const res = await app.inject({
      method: 'PUT',
      url: '/object/upload/sign/avatars/cat.png?token=signed-jwt',
      headers: { 'content-type': 'image/png' },
      payload: Buffer.from('png-bytes'),
    })

    expect(res.statusCode).toBe(200)
    expect(verifyObjectSignature).toHaveBeenCalledWith('signed-jwt', 'cat.png', expect.any(String))
    expect(uploadFromRequest).toHaveBeenCalledWith(
      expect.anything(),
      expect.objectContaining({
        owner: 'owner-1',
        objectName: 'cat.png',
        isUpsert: true,
        maxSize: 512,
        allowedMimeTypes: ['image/png'],
      })
    )
  })
})
