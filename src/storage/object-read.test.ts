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

type StoredRow = {
  version: string
  metadata: Record<string, unknown>
  user_metadata?: Record<string, unknown>
}

function s3NoSuchKeyError() {
  return Object.assign(new Error('The specified key does not exist.'), {
    name: 'NoSuchKey',
    $metadata: { httpStatusCode: 404 },
  })
}

describe('reading an object while it is replaced', () => {
  let root: string
  let fileBackend: FileBackend
  let app: FastifyInstance
  let current: StoredRow | undefined
  let bucketPublic: boolean
  let callerCanRead: boolean
  let disconnect: AbortController
  let afterLookup: (() => Promise<void>) | undefined
  let lookupCount: number

  const lookup = async (asSuperUser: boolean) => {
    lookupCount += 1
    if (!asSuperUser && !callerCanRead) {
      throw ERRORS.NoSuchKey('object.txt')
    }
    const row = current
    if (!row) throw ERRORS.NoSuchKey('object.txt')
    const hook = afterLookup
    afterLookup = undefined
    await hook?.()
    return row
  }

  const lookupBucket = async (
    id: string,
    _columns?: string,
    filters?: { isPublic?: boolean; dontErrorOnEmpty?: boolean }
  ) => {
    if (filters?.isPublic && !bucketPublic) {
      throw ERRORS.NoSuchBucket(id)
    }
    return { id, public: bucketPublic }
  }

  const findBucket = vi.fn(lookupBucket)
  const findObject = vi.fn(() => lookup(false))
  const findObjectAsSuperUser = vi.fn(() => lookup(true))
  const { storageS3Bucket } = getConfig()

  async function write(
    version: string,
    body: string,
    xRobotsTag: string,
    extra?: { userMetadata?: Record<string, unknown>; expires?: string }
  ) {
    await fileBackend.uploadObject(
      storageS3Bucket,
      KEY,
      version,
      Readable.from(body),
      'text/plain',
      'no-cache'
    )
    const previous = current
    current = {
      version,
      metadata: {
        mimetype: 'text/plain',
        size: body.length,
        xRobotsTag,
        ...(extra?.expires ? { expires: extra.expires } : {}),
      },
      user_metadata: extra?.userMetadata,
    }
    if (previous) await fileBackend.deleteObject(storageS3Bucket, KEY, previous.version)
  }

  function storage(asSuperUser = false) {
    const bucket = {
      findObject: asSuperUser ? findObjectAsSuperUser : findObject,
      verifyObjectSignature: async () => ({ url: 'bucket/object.txt', exp: 4_000_000_000 }),
    }
    const instance = {
      backend: fileBackend,
      from: () => bucket,
      asSuperUser: () => (asSuperUser ? instance : storage(true)),
      findBucket,
      location: { getKeyLocation: () => KEY, getRootLocation: () => storageS3Bucket },
      renderer: () => new AssetRenderer(fileBackend),
    }
    return instance
  }

  const getS3Object = (overrides?: { Range?: string }, options?: { signal?: AbortSignal }) =>
    new S3ProtocolHandler(storage() as never, 'tenant').getObject(
      { Bucket: 'bucket', Key: 'object.txt', ...overrides },
      options
    )

  beforeEach(async () => {
    root = await mkdtemp(join(tmpdir(), 'storage-object-read-'))
    vi.stubEnv('STORAGE_FILE_BACKEND_PATH', root)
    getConfig({ reload: true })
    fileBackend = new FileBackend()
    current = undefined
    bucketPublic = true
    callerCanRead = true
    disconnect = new AbortController()
    afterLookup = undefined
    lookupCount = 0
    await write('v1', 'old', 'noindex', {
      userMetadata: { owner: 'v1' },
      expires: 'Wed, 01 Jan 2025 00:00:00 GMT',
    })

    app = fastify()
    setErrorHandler(app)
    app.addSchema({ $id: 'authSchema', type: 'object', properties: {} })
    app.addSchema({ $id: 'errorSchema', type: 'object', additionalProperties: true })
    app.decorateRequest('storage')
    app.decorateRequest('signals')
    app.decorateRequest('tenantId', 'tenant')
    app.decorateRequest('isAuthenticated', false)
    app.addHook('onRequest', async (request) => {
      request.storage = storage() as never
      request.signals = { disconnect } as never
      request.isAuthenticated = Boolean(request.headers.authorization)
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
    ['public', '/object/public/bucket/object.txt', {}, true],
    ['unprefixed public', '/object/bucket/object.txt', {}, true],
    [
      'authenticated',
      '/object/authenticated/bucket/object.txt',
      { authorization: 'Bearer token' },
      false,
    ],
    ['signed', '/object/sign/bucket/object.txt?token=token', {}, false],
  ])('%s download', (_name, url, headers, isPublic) => {
    beforeEach(() => {
      bucketPublic = isPublic
    })

    it('serves the new content with its own headers', async () => {
      afterLookup = () => write('v2', 'new content', 'all')

      const response = await app.inject({ url, headers })

      expect(response.statusCode).toBe(200)
      expect(response.body).toBe('new content')
      expect(response.headers['content-length']).toBe('11')
      expect(response.headers['x-robots-tag']).toBe('all')
    })

    it('reports a missing object when it was deleted instead', async () => {
      afterLookup = async () => {
        current = undefined
        await fileBackend.deleteObject(storageS3Bucket, KEY, 'v1')
      }

      const response = await app.inject({ url, headers })

      expect(response.json()).toMatchObject({ code: ErrorCode.NoSuchKey })
      expect(response.headers['cache-control']).toBe('no-store')
    })

    it('looks the object up once when its content is there', async () => {
      const response = await app.inject({ url, headers })

      expect(response.body).toBe('old')
      expect(lookupCount).toBe(1)
    })
  })

  describe('access control on retry', () => {
    it.each([
      ['public route', '/object/public/bucket/object.txt'],
      ['unprefixed route', '/object/bucket/object.txt'],
    ])(
      'rejects an anonymous %s when the bucket turns private before the replacement',
      async (_name, url) => {
        const getObjectSpy = vi.spyOn(fileBackend, 'getObject')
        afterLookup = async () => {
          bucketPublic = false
          await write('v2', 'private secret', 'noindex')
        }

        const response = await app.inject({ url })

        expect(response.json()).toMatchObject({ code: ErrorCode.NoSuchBucket })
        expect(response.body).not.toContain('private secret')
        expect(getObjectSpy).toHaveBeenCalledTimes(1)
      }
    )

    it('enforces caller RLS when a public bucket turns private before the replacement', async () => {
      const getObjectSpy = vi.spyOn(fileBackend, 'getObject')
      afterLookup = async () => {
        bucketPublic = false
        callerCanRead = false
        await write('v2', 'private secret', 'noindex')
      }

      const response = await app.inject({
        url: '/object/authenticated/bucket/object.txt',
        headers: { authorization: 'Bearer token' },
      })

      expect(response.json()).toMatchObject({ code: ErrorCode.NoSuchKey })
      expect(response.body).not.toContain('private secret')
      expect(findObject).toHaveBeenCalledTimes(1)
      expect(getObjectSpy).toHaveBeenCalledTimes(1)
    })

    it('uses caller RLS on retry for private buckets', async () => {
      bucketPublic = false
      const getObjectSpy = vi.spyOn(fileBackend, 'getObject')
      afterLookup = async () => {
        callerCanRead = false
        await write('v2', 'restricted', 'noindex')
      }

      const response = await app.inject({
        url: '/object/authenticated/bucket/object.txt',
        headers: { authorization: 'Bearer token' },
      })

      expect(response.json()).toMatchObject({ code: ErrorCode.NoSuchKey })
      expect(findObject).toHaveBeenCalledTimes(2)
      expect(findObjectAsSuperUser).not.toHaveBeenCalled()
      expect(getObjectSpy).toHaveBeenCalledTimes(1)
    })
  })

  describe('cancellation on retry', () => {
    it('skips re-lookup on REST download when disconnected during the missing read', async () => {
      afterLookup = () => write('v2', 'new content', 'all')
      const realGetObject = fileBackend.getObject.bind(fileBackend)
      const getObjectSpy = vi
        .spyOn(fileBackend, 'getObject')
        .mockImplementationOnce(async (b, k, version, headers) => {
          disconnect.abort()
          return realGetObject(b, k, version, headers)
        })

      const response = await app.inject({ url: '/object/public/bucket/object.txt' })

      expect(response.statusCode).toBe(499)
      expect(response.json()).toMatchObject({ code: ErrorCode.Aborted })
      expect(lookupCount).toBe(1)
      expect(getObjectSpy).toHaveBeenCalledTimes(1)
    })

    it('skips the second backend read on REST download when disconnected during re-lookup', async () => {
      const getObjectSpy = vi.spyOn(fileBackend, 'getObject')
      afterLookup = async () => {
        await write('v2', 'new content', 'all')
        findObjectAsSuperUser.mockImplementationOnce(async () => {
          disconnect.abort()
          return lookup(true)
        })
      }

      const response = await app.inject({ url: '/object/public/bucket/object.txt' })

      expect(response.statusCode).toBe(499)
      expect(response.json()).toMatchObject({ code: ErrorCode.Aborted })
      expect(lookupCount).toBe(2)
      expect(getObjectSpy).toHaveBeenCalledTimes(1)
    })

    it('skips the retry object lookup when disconnected during bucket lookup', async () => {
      const getObjectSpy = vi.spyOn(fileBackend, 'getObject')
      afterLookup = async () => {
        await write('v2', 'new content', 'all')
        findBucket.mockImplementationOnce(async (id, columns, filters) => {
          disconnect.abort()
          return lookupBucket(id, columns, filters)
        })
      }

      const response = await app.inject({
        url: '/object/authenticated/bucket/object.txt',
        headers: { authorization: 'Bearer token' },
      })

      expect(response.statusCode).toBe(499)
      expect(response.json()).toMatchObject({ code: ErrorCode.Aborted })
      expect(findBucket).toHaveBeenCalledTimes(2)
      expect(lookupCount).toBe(1)
      expect(getObjectSpy).toHaveBeenCalledTimes(1)
    })

    it('stops retrying S3 GetObject when aborted during the missing read', async () => {
      const controller = new AbortController()
      const getObjectSpy = vi.spyOn(fileBackend, 'getObject').mockImplementationOnce(async () => {
        controller.abort()
        throw s3NoSuchKeyError()
      })
      afterLookup = () => write('v2', 'new content', 'all')

      await expect(getS3Object(undefined, { signal: controller.signal })).rejects.toMatchObject({
        name: 'AbortError',
      })
      expect(lookupCount).toBe(1)
      expect(getObjectSpy).toHaveBeenCalledTimes(1)
    })
  })

  describe('S3 GetObject', () => {
    it('serves the new content with its refreshed user metadata and expires', async () => {
      afterLookup = () =>
        write('v2', 'new content', 'all', {
          userMetadata: { owner: 'v2' },
          expires: 'Thu, 01 Jan 2026 00:00:00 GMT',
        })

      const response = await getS3Object()

      expect(response.statusCode).toBe(200)
      expect(await text(response.responseBody as Readable)).toBe('new content')
      expect(response.headers['x-amz-meta-owner']).toBe('v2')
      expect(response.headers.expires).toBe('Thu, 01 Jan 2026 00:00:00 GMT')
    })

    it('retries on an unwrapped S3 NoSuchKey and uses the replacement size on 416', async () => {
      afterLookup = () => write('v2', 'new content', 'all')
      const getObjectSpy = vi
        .spyOn(fileBackend, 'getObject')
        .mockRejectedValueOnce(s3NoSuchKeyError())
        .mockRejectedValueOnce(
          Object.assign(new Error('InvalidRange'), {
            name: 'InvalidRange',
            $metadata: { httpStatusCode: 416 },
          })
        )

      await expect(getS3Object({ Range: 'bytes=50-60' })).rejects.toMatchObject({
        code: ErrorCode.InvalidRange,
        metadata: { objectSize: 11 },
      })
      expect(getObjectSpy).toHaveBeenCalledTimes(2)
    })

    it('reports a missing object when it was deleted instead', async () => {
      afterLookup = async () => {
        current = undefined
        await fileBackend.deleteObject(storageS3Bucket, KEY, 'v1')
      }

      await expect(getS3Object()).rejects.toMatchObject({
        code: ErrorCode.NoSuchKey,
      })
    })
  })

  it('retries a REST download on an unwrapped S3 NoSuchKey', async () => {
    afterLookup = () => write('v2', 'new content', 'all')
    const realGetObject = fileBackend.getObject.bind(fileBackend)
    const getObjectSpy = vi
      .spyOn(fileBackend, 'getObject')
      .mockRejectedValueOnce(s3NoSuchKeyError())
      .mockImplementationOnce(realGetObject)

    const response = await app.inject({ url: '/object/public/bucket/object.txt' })

    expect(response.statusCode).toBe(200)
    expect(response.body).toBe('new content')
    expect(response.headers['x-robots-tag']).toBe('all')
    expect(getObjectSpy).toHaveBeenCalledTimes(2)
  })

  it('keeps the REST error response when the object was deleted before the S3 read', async () => {
    afterLookup = async () => {
      current = undefined
    }
    vi.spyOn(fileBackend, 'getObject').mockRejectedValueOnce(s3NoSuchKeyError())

    const response = await app.inject({ url: '/object/public/bucket/object.txt' })

    expect(lookupCount).toBe(2)
    expect(response.statusCode).toBe(400)
    expect(response.headers['cache-control']).toBe('no-store')
    expect(response.json()).toEqual({
      error: 'Not found',
      message: 'The resource was not found',
      statusCode: '404',
      code: ErrorCode.NoSuchKey,
    })
  })

  it('stops after one retry when a second overwrite removes the replacement too', async () => {
    afterLookup = () => write('v2', 'second', 'all')
    const origGetObject = fileBackend.getObject.bind(fileBackend)
    const getObjectSpy = vi
      .spyOn(fileBackend, 'getObject')
      .mockImplementation(async (b, k, version, headers) => {
        if (version === 'v2') {
          await write('v3', 'third', 'all')
        }
        return origGetObject(b, k, version, headers)
      })

    await expect(getS3Object()).rejects.toMatchObject({ code: 'ENOENT' })
    expect(lookupCount).toBe(2)
    expect(getObjectSpy).toHaveBeenCalledTimes(2)
  })

  it('keeps the original error when the row still points at the missing content', async () => {
    await fileBackend.deleteObject(storageS3Bucket, KEY, 'v1')
    const getObjectSpy = vi.spyOn(fileBackend, 'getObject')

    await expect(getS3Object()).rejects.toMatchObject({ code: 'ENOENT' })
    expect(lookupCount).toBe(2)
    expect(getObjectSpy).toHaveBeenCalledTimes(1)
  })
})
