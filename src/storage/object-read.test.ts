import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Readable } from 'node:stream'
import { text } from 'node:stream/consumers'
import { ERRORS, ErrorCode } from '@internal/errors'
import { FileBackend } from '@storage/backend'
import { S3ProtocolHandler } from '@storage/protocols/s3/s3-handler'
import fastify, { FastifyInstance } from 'fastify'
import { getConfig } from '../config'
import { setErrorHandler } from '../http/error-handler'
import getObject from '../http/routes/object/getObject'
import getPublicObject from '../http/routes/object/getPublicObject'
import getSignedObject from '../http/routes/object/getSignedObject'
import { AssetRenderer } from './renderer/asset'

vi.mock('fs-xattr', () => ({
  getAttributeSync: () => undefined,
  setAttributeSync: () => undefined,
  removeAttributeSync: () => undefined,
}))

const KEY = 'tenant/bucket/object.txt'

describe('reading an object while it is replaced', () => {
  let root: string
  let backend: FileBackend
  let app: FastifyInstance
  let current: { version: string; metadata: Record<string, unknown> } | undefined
  let afterLookup: (() => Promise<void>) | undefined

  // The row is read first and the content second. `afterLookup` runs between the two.
  const findObject = vi.fn(async () => {
    const row = current
    if (!row) throw ERRORS.NoSuchKey('object.txt')
    const hook = afterLookup
    afterLookup = undefined
    await hook?.()
    return row
  })
  const { storageS3Bucket } = getConfig()

  async function write(version: string, body: string, xRobotsTag: string) {
    await backend.uploadObject(
      storageS3Bucket,
      KEY,
      version,
      Readable.from(body),
      'text/plain',
      'no-cache'
    )
    const previous = current
    current = { version, metadata: { mimetype: 'text/plain', size: body.length, xRobotsTag } }
    if (previous) await backend.deleteObject(storageS3Bucket, KEY, previous.version)
  }

  function storage() {
    const bucket = {
      findObject,
      verifyObjectSignature: async () => ({ url: 'bucket/object.txt', exp: 4_000_000_000 }),
    }
    const instance = {
      backend,
      from: () => bucket,
      asSuperUser: () => instance,
      findBucket: async () => ({ id: 'bucket', public: true }),
      location: { getKeyLocation: () => KEY, getRootLocation: () => storageS3Bucket },
      renderer: () => new AssetRenderer(backend),
    }
    return instance
  }

  beforeEach(async () => {
    root = await mkdtemp(join(tmpdir(), 'storage-object-read-'))
    vi.stubEnv('STORAGE_FILE_BACKEND_PATH', root)
    getConfig({ reload: true })
    backend = new FileBackend()
    current = undefined
    afterLookup = undefined
    findObject.mockClear()
    await write('v1', 'old', 'noindex')

    app = fastify()
    setErrorHandler(app)
    app.addSchema({ $id: 'authSchema', type: 'object', properties: {} })
    app.addSchema({ $id: 'errorSchema', type: 'object', additionalProperties: true })
    app.decorateRequest('storage')
    app.decorateRequest('signals')
    app.decorateRequest('tenantId', 'tenant')
    app.decorateRequest('isAuthenticated', true)
    app.addHook('onRequest', async (request) => {
      request.storage = storage() as never
      request.signals = { disconnect: new AbortController() } as never
    })
    await app.register(getPublicObject, { prefix: '/object' })
    await app.register(getSignedObject, { prefix: '/object' })
    await app.register(getObject, { prefix: '/object' })
  })

  afterEach(async () => {
    await app.close()
    vi.unstubAllEnvs()
    getConfig({ reload: true })
    await rm(root, { recursive: true, force: true })
  })

  describe.each([
    ['public', '/object/public/bucket/object.txt'],
    ['authenticated', '/object/authenticated/bucket/object.txt'],
    ['signed', '/object/sign/bucket/object.txt?token=token'],
  ])('%s download', (_name, url) => {
    it('serves the new content with its own headers', async () => {
      afterLookup = () => write('v2', 'new content', 'all')

      const response = await app.inject({ url, headers: { authorization: 'Bearer token' } })

      expect(response.statusCode).toBe(200)
      expect(response.body).toBe('new content')
      expect(response.headers['content-length']).toBe('11')
      expect(response.headers['x-robots-tag']).toBe('all')
    })

    it('reports a missing object when it was deleted instead', async () => {
      afterLookup = async () => {
        current = undefined
        await backend.deleteObject(storageS3Bucket, KEY, 'v1')
      }

      const response = await app.inject({ url, headers: { authorization: 'Bearer token' } })

      expect(response.json()).toMatchObject({ code: ErrorCode.NoSuchKey })
    })

    it('looks the object up once when its content is there', async () => {
      const response = await app.inject({ url, headers: { authorization: 'Bearer token' } })

      expect(response.body).toBe('old')
      expect(findObject).toHaveBeenCalledOnce()
    })
  })

  describe('S3 GetObject', () => {
    const command = { Bucket: 'bucket', Key: 'object.txt' }
    const handler = () => new S3ProtocolHandler(storage() as never, 'tenant')

    it('serves the new content', async () => {
      afterLookup = () => write('v2', 'new content', 'all')

      const response = await handler().getObject(command)

      expect(response.statusCode).toBe(200)
      expect(await text(response.responseBody as Readable)).toBe('new content')
    })

    it('reports a missing object when it was deleted instead', async () => {
      afterLookup = async () => {
        current = undefined
        await backend.deleteObject(storageS3Bucket, KEY, 'v1')
      }

      await expect(handler().getObject(command)).rejects.toMatchObject({
        code: ErrorCode.NoSuchKey,
      })
    })
  })

  it('keeps the original error when the row still points at the missing content', async () => {
    await backend.deleteObject(storageS3Bucket, KEY, 'v1')

    await expect(
      new S3ProtocolHandler(storage() as never, 'tenant').getObject({
        Bucket: 'bucket',
        Key: 'object.txt',
      })
    ).rejects.toMatchObject({ code: 'ENOENT' })
    expect(findObject).toHaveBeenCalledTimes(2)
  })
})
