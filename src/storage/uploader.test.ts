import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { type ClientRequest, request as httpRequest } from 'node:http'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Readable } from 'node:stream'
import { text } from 'node:stream/consumers'
import { gzipSync } from 'node:zlib'
import {
  SIGNED_URL_SCOPE_DOWNLOAD,
  SIGNED_URL_SCOPE_UPLOAD,
  signJWT,
  verifyJWT,
} from '@internal/auth'
import { ERRORS, ErrorCode } from '@internal/errors'
import { logger, logSchema } from '@internal/monitoring'
import { Upload } from '@tus/server'
import fastify from 'fastify'
import FormData from 'form-data'
import { onTestFinished } from 'vitest'
import { getConfig, mergeConfig } from '../config'
import { setErrorHandler } from '../http/error-handler'
import createObject from '../http/routes/object/createObject'
import getSignedObject from '../http/routes/object/getSignedObject'
import uploadSignedObject from '../http/routes/object/uploadSignedObject'
import { onCreate, onUploadFinish } from '../http/routes/tus/lifecycle'
import { authSchema, errorSchema } from '../http/schemas'
import { FileBackend } from './backend/file'
import type { Database } from './database'
import {
  ObjectAdminDelete,
  ObjectCreatedCopyEvent,
  ObjectCreatedMove,
  ObjectCreatedPostEvent,
  ObjectCreatedPutEvent,
  ObjectRemovedMove,
} from './events'
import { TenantLocation } from './locator'
import { S3ProtocolHandler } from './protocols/s3/s3-handler'
import { FileStore } from './protocols/tus/file-store'
import { UploadId } from './protocols/tus/upload-id'
import { AssetRenderer } from './renderer/asset'
import type { S3MultipartUpload } from './schemas'
import { Storage } from './storage'
import { checkCommittedVersion, cleanupUncommittedObject, Uploader } from './uploader'

type SavedObject = Parameters<Database['upsertObject']>[0] & { id: string }

async function createFixture(allowedMimeTypes: string[] | null, fileSizeLimit = 1024) {
  const config = getConfig()
  const directory = await mkdtemp(join(tmpdir(), 'storage-mime-test-'))
  mergeConfig({ storageFilePath: directory })
  const backend = new FileBackend()
  const location = new TenantLocation(config.storageS3Bucket)
  let saved: SavedObject | undefined
  const db = {
    tenantId: 'mime-tenant',
    reqId: 'mime-request',
    tenant: () => ({ ref: 'mime-tenant', host: 'localhost' }),
    asCaller: (): Database => database,
    asSuperUser: (): Database => database,
    findBucketById: async () => ({
      id: 'mime-bucket',
      file_size_limit: fileSizeLimit,
      allowed_mime_types: allowedMimeTypes,
    }),
    testPermission: vi.fn().mockResolvedValue(undefined),
    connection: { setAbortSignal: vi.fn() },
    withTransaction: async (fn: (transaction: Database) => Promise<unknown>) => fn(database),
    waitObjectLock: vi.fn().mockResolvedValue(true),
    findObject: vi.fn().mockResolvedValue(undefined),
    hasMigration: vi.fn().mockResolvedValue(false),
    upsertObject: async (data: Parameters<Database['upsertObject']>[0]) => {
      saved = { id: randomUUID(), ...data }
      return saved
    },
    createMultipartUpload: vi.fn().mockResolvedValue(undefined),
  }
  const database = db as unknown as Database
  vi.spyOn(ObjectCreatedPostEvent, 'sendWebhook').mockResolvedValue(undefined)
  const storage = new Storage(backend, database, location)
  const app = fastify()
  onTestFinished(async () => {
    try {
      await app.close()
    } finally {
      mergeConfig(config)
      await rm(directory, { recursive: true, force: true })
    }
  })
  app.addSchema(authSchema)
  app.addSchema(errorSchema)
  setErrorHandler(app)
  app.addContentTypeParser('*', (_request, _payload, done) => done(null))
  app.addHook('onRequest', async (request) => {
    request.storage = storage
    request.tenantId = 'mime-tenant'
    request.signals = {
      body: new AbortController(),
      disconnect: new AbortController(),
    } as typeof request.signals
  })
  await app.register(createObject, { prefix: '/object' })
  await app.register(uploadSignedObject, { prefix: '/object' })
  await app.register(getSignedObject, { prefix: '/object' })
  app.get('/download', (request, reply) => {
    if (!saved) {
      throw new Error('No uploaded object')
    }
    return new AssetRenderer(backend).render(request, reply, {
      bucket: config.storageS3Bucket,
      key: location.getKeyLocation({
        tenantId: 'mime-tenant',
        bucketId: 'mime-bucket',
        objectName: saved.name,
      }),
      version: saved.version,
    })
  })

  return {
    app,
    backend,
    directory,
    db,
    storage,
    get saved() {
      return saved
    },
    upload(
      kind: 'binary' | 'multipart',
      contentType: string,
      bytes: Buffer,
      contentEncoding?: string
    ) {
      const form = new FormData()
      form.append('contentType', contentType)
      if (contentEncoding) form.append('contentEncoding', contentEncoding)
      form.append('file', bytes, { filename: 'sample.txt', contentType: 'text/plain' })
      return app.inject({
        method: 'POST',
        url: '/object/mime-bucket/sample.txt',
        headers: {
          authorization: 'Bearer test',
          ...(kind === 'binary' ? { 'content-type': contentType } : form.getHeaders()),
          ...(kind === 'binary' && contentEncoding ? { 'content-encoding': contentEncoding } : {}),
        },
        payload: kind === 'binary' ? bytes : form,
      })
    },
  }
}

async function expectExpiresOnReads(
  handler: S3ProtocolHandler,
  key: { Bucket: string; Key: string },
  expected: string | undefined
) {
  const head = await handler.dbHeadObject(key)
  const get = await handler.getObject(key)
  expect(head.headers.expires).toBe(expected ?? '')
  expect(get.headers.expires).toBe(expected)
}

describe.each(['binary', 'multipart'] as const)('%s MIME upload handling', (kind) => {
  it('preserves original parameters and non-UTF-8 bytes through upload and download', async () => {
    const fixture = await createFixture(['TEXT/PLAIN;charset=UTF-8'])
    const contentType = 'Text/Plain; charset=iso-8859-1; note="a,b;c"'
    const bytes = Buffer.from([0x63, 0x61, 0x66, 0xe9])
    const uploaded = await fixture.upload(kind, contentType, bytes)
    expect(uploaded.statusCode, uploaded.body).toBe(200)
    expect(fixture.saved?.metadata?.mimetype).toBe(contentType)
    const downloaded = await fixture.app.inject({ method: 'GET', url: '/download' })
    expect(downloaded.statusCode, downloaded.body).toBe(200)
    expect(downloaded.headers['content-type']).toBe(contentType)
    expect(downloaded.rawPayload).toEqual(bytes)
  })

  it('keeps HTML downloads as plain text after case-insensitive allow-list matching', async () => {
    const fixture = await createFixture(['text/html'])
    const contentType = 'Text/HTML; charset=UTF-8'
    const uploaded = await fixture.upload(kind, contentType, Buffer.from('<p>hello</p>'))
    expect(uploaded.statusCode, uploaded.body).toBe(200)
    expect(fixture.saved?.metadata?.mimetype).toBe(contentType)
    const downloaded = await fixture.app.inject({ method: 'GET', url: '/download' })
    expect(downloaded.statusCode, downloaded.body).toBe(200)
    expect(downloaded.headers['content-type']).toBe('text/plain')
    expect(downloaded.body).toBe('<p>hello</p>')
  })

  it.each(['image/png;foo=x, application/pdf', 'image/png/extra'])(
    'rejects %j before uploading bytes',
    async (contentType) => {
      const fixture = await createFixture(['image/png'])
      const upload = vi.spyOn(fixture.backend, 'uploadObject')
      const response = await fixture.upload(kind, contentType, Buffer.from('example'))
      expect(response.statusCode, response.body).toBe(400)
      expect(response.json().code).toBe(ErrorCode.InvalidMimeType)
      expect(upload).not.toHaveBeenCalled()
      expect(fixture.saved).toBeUndefined()
    }
  )
})

describe.each(['binary', 'multipart'] as const)('%s Content-Encoding upload', (kind) => {
  it('rejects invalid encoding before writing an object', async () => {
    const fixture = await createFixture(null)
    const upload = vi.spyOn(fixture.backend, 'uploadObject')
    const response = await fixture.upload(kind, 'text/plain', Buffer.from('payload'), 'gzip;')
    expect(response.statusCode).toBe(400)
    expect(response.json().code).toBe(ErrorCode.InvalidParameter)
    expect(upload).not.toHaveBeenCalled()
  })

  it('keeps compressed bytes and encoding across metadata, GET, and ranged GET', async () => {
    const fixture = await createFixture(null)
    const bytes = gzipSync(Buffer.from('large logical payload'.repeat(20)))
    const rls = vi.fn()
    fixture.db.testPermission.mockImplementation((fn) => fn({ createObject: rls }))

    const uploaded = await fixture.upload(kind, 'application/octet-stream', bytes, ', gzip,,')
    expect(uploaded.statusCode, uploaded.body).toBe(200)
    expect(fixture.saved?.metadata?.contentEncoding).toBe('gzip')
    expect(rls.mock.calls[0][0].metadata.contentEncoding).toBe('gzip')

    const downloaded = await fixture.app.inject({ method: 'GET', url: '/download' })
    expect(downloaded.statusCode, downloaded.body).toBe(200)
    expect(downloaded.headers['content-encoding']).toBe('gzip')
    expect(downloaded.headers['content-length']).toBe(String(bytes.length))
    expect(downloaded.rawPayload).toEqual(bytes)

    const ranged = await fixture.app.inject({
      method: 'GET',
      url: '/download',
      headers: { range: 'bytes=0-9' },
    })
    expect(ranged.statusCode, ranged.body).toBe(206)
    expect(ranged.headers['content-encoding']).toBe('gzip')
    expect(ranged.headers['content-range']).toBe(`bytes 0-9/${bytes.length}`)
    expect(ranged.rawPayload).toEqual(bytes.subarray(0, 10))
  })
})

describe('multipart part headers', () => {
  it.each(['__proto__', 'constructor'])(
    'accepts an unrelated %s header without losing the upload',
    async (header) => {
      const fixture = await createFixture(null)
      const response = await fixture.app.inject({
        method: 'POST',
        url: '/object/mime-bucket/sample.txt',
        headers: {
          authorization: 'Bearer test',
          'content-type': 'multipart/form-data; boundary=boundary',
        },
        payload: Buffer.from(
          `--boundary\r\nContent-Disposition: form-data; name="file"; filename="sample.txt"\r\n${header}: value\r\nContent-Type: text/plain\r\n\r\nhello\r\n--boundary--\r\n`
        ),
      })

      expect(response.statusCode, response.body).toBe(200)
      const download = await fixture.app.inject('/download')
      expect(download.statusCode).toBe(200)
      expect(download.rawPayload.toString()).toBe('hello')
    }
  )
})

describe('multipart Content-Encoding fields', () => {
  it.each([
    { label: 'duplicate values', values: ['gzip', 'gzip'] },
    { label: 'a file field', values: [Buffer.from('gzip')] },
  ])('rejects $label before writing an object', async ({ values }) => {
    const fixture = await createFixture(null)
    const upload = vi.spyOn(fixture.backend, 'uploadObject')
    const form = new FormData()
    for (const value of values) {
      form.append(
        'contentEncoding',
        value,
        Buffer.isBuffer(value) ? { filename: 'encoding.txt' } : undefined
      )
    }
    form.append('file', gzipSync('payload'), {
      filename: 'sample.gz',
      contentType: 'application/octet-stream',
    })

    const response = await fixture.app.inject({
      method: 'POST',
      url: '/object/mime-bucket/sample.txt',
      headers: { authorization: 'Bearer test', ...form.getHeaders() },
      payload: form,
    })

    expect(response.statusCode, response.body).toBe(400)
    expect(response.json().code).toBe(ErrorCode.InvalidParameter)
    expect(upload).not.toHaveBeenCalled()
  })
})

describe('signed Content-Encoding download', () => {
  it('preserves encoded bytes, no-transform, and expiry', async () => {
    const fixture = await createFixture(null)
    const bytes = gzipSync('signed compressed payload')
    const path = 'mime-bucket/sample.txt'
    const secret = getConfig().jwtSecret
    const uploadToken = await signJWT({ url: path, scope: SIGNED_URL_SCOPE_UPLOAD }, secret, 100)
    const uploaded = await fixture.app.inject({
      method: 'PUT',
      url: `/object/upload/sign/${path}?token=${uploadToken}`,
      headers: {
        'content-type': 'application/octet-stream',
        'content-encoding': 'gzip',
        'cache-control': 'max-age=86400, no-transform',
      },
      payload: bytes,
    })
    expect(uploaded.statusCode, uploaded.body).toBe(200)

    fixture.db.findObject.mockResolvedValue(fixture.saved)
    const token = await signJWT({ url: path, scope: SIGNED_URL_SCOPE_DOWNLOAD }, secret, 100)
    const response = await fixture.app.inject(`/object/sign/${path}?token=${token}`)
    const { exp } = await verifyJWT(token, secret)
    expect(response.statusCode, response.body).toBe(200)
    expect(response.headers['content-encoding']).toBe('gzip')
    expect(response.headers['cache-control']).toBe('no-transform')
    expect(response.headers['expires']).toBe(new Date(exp! * 1000).toUTCString())
    expect(response.rawPayload).toEqual(bytes)
  })
})

describe('S3 multipart MIME handling', () => {
  it('rejects invalid Content-Encoding before initiating an upload', async () => {
    const fixture = await createFixture(null)
    const initiate = vi.spyOn(fixture.backend, 'createMultiPartUpload')
    await expect(
      new S3ProtocolHandler(fixture.storage, 'mime-tenant').createMultiPartUpload({
        Bucket: 'mime-bucket',
        Key: 'sample.txt',
        ContentEncoding: 'gzip;',
      })
    ).rejects.toMatchObject({ code: ErrorCode.InvalidParameter })
    expect(initiate).not.toHaveBeenCalled()
    expect(fixture.db.createMultipartUpload).not.toHaveBeenCalled()
  })

  it('preserves MIME parameters and normalized encoding in backend, permission, and upload metadata', async () => {
    const fixture = await createFixture(['text/*'])
    const contentType = 'Text/Plain; charset=iso-8859-1; note="a,b;c"'
    const permission = vi.fn()
    fixture.db.testPermission.mockImplementation((fn) => fn({ upsertObject: permission }))
    const initiate = vi
      .spyOn(fixture.backend, 'createMultiPartUpload')
      .mockResolvedValue('upload-id')
    const handler = new S3ProtocolHandler(fixture.storage, 'mime-tenant')
    await handler.createMultiPartUpload({
      Bucket: 'mime-bucket',
      Key: 'sample.txt',
      ContentType: contentType,
      ContentEncoding: 'aws-chunked, gzip',
    })
    expect(initiate.mock.calls[0][3]).toBe(contentType)
    expect(initiate.mock.calls[0][6]).toBe('gzip')
    const metadata = {
      mimetype: contentType,
      contentEncoding: 'gzip',
    }
    expect(permission).toHaveBeenCalledWith(expect.objectContaining({ metadata }), {
      currentVersion: true,
    })
    expect(fixture.db.createMultipartUpload.mock.calls[0][7]).toEqual(metadata)
  })

  it('persists Expires across multipart initiation, completion, and object reads', async () => {
    const fixture = await createFixture(null)
    const expires = new Date('2030-01-01T00:00:00Z')
    let multipartRow: S3MultipartUpload | undefined
    const permission = vi.fn().mockResolvedValue(undefined)
    fixture.db.testPermission.mockImplementation((fn) => fn({ upsertObject: permission }))
    fixture.db.createMultipartUpload.mockImplementation(
      async (uploadId, bucketId, key, version, signature, owner, userMetadata, metadata) => {
        multipartRow = {
          id: uploadId,
          bucket_id: bucketId,
          key,
          version,
          created_at: '2026-01-01T00:00:00.000Z',
          in_progress_size: 0,
          upload_signature: signature,
          owner_id: owner,
          user_metadata: userMetadata ?? null,
          metadata: metadata ?? null,
        }
        return multipartRow
      }
    )
    Object.assign(fixture.db, {
      findMultipartUpload: vi.fn(async () => multipartRow),
      updateMultipartUploadProgress: vi.fn(
        async (_uploadId: string, progress: number, signature: string) => {
          if (multipartRow) {
            multipartRow.in_progress_size = progress
            multipartRow.upload_signature = signature
          }
        }
      ),
      insertUploadPart: vi.fn().mockResolvedValue(undefined),
      deleteMultipartUpload: vi.fn().mockResolvedValue(undefined),
    })

    const handler = new S3ProtocolHandler(fixture.storage, 'mime-tenant')
    const created = await handler.createMultiPartUpload({
      Bucket: 'mime-bucket',
      Key: 'multipart.txt',
      ContentType: 'text/plain',
      Expires: expires,
    })
    const uploadId = created.responseBody.InitiateMultipartUploadResult.UploadId

    expect(multipartRow?.metadata).toEqual({
      mimetype: 'text/plain',
      contentEncoding: undefined,
      expires: expires.toUTCString(),
    })

    const part = await handler.uploadPart(
      {
        Bucket: 'mime-bucket',
        Key: 'multipart.txt',
        UploadId: uploadId,
        PartNumber: 1,
        Body: Readable.from('multipart payload'),
        ContentLength: Buffer.byteLength('multipart payload'),
      },
      {}
    )

    await handler.completeMultiPartUpload({
      Bucket: 'mime-bucket',
      Key: 'multipart.txt',
      UploadId: uploadId,
      MultipartUpload: { Parts: [{ PartNumber: 1, ETag: part.headers.etag }] },
    })
    fixture.db.findObject.mockResolvedValue(fixture.saved)

    expect(fixture.saved?.metadata?.expires).toBe(expires.toUTCString())
    const expectedPermissionArg = expect.objectContaining({
      metadata: expect.objectContaining({ expires: expires.toUTCString() }),
    })
    expect(permission).toHaveBeenCalledTimes(4)
    for (let call = 1; call <= 4; call++) {
      expect(permission).toHaveBeenNthCalledWith(call, expectedPermissionArg, {
        currentVersion: true,
      })
    }

    await expectExpiresOnReads(
      handler,
      { Bucket: 'mime-bucket', Key: 'multipart.txt' },
      expires.toUTCString()
    )
  })

  it('omits malformed Expires on multipart initiation and ignores invalid stored multipart expires on completion', async () => {
    const fixture = await createFixture(null)
    const initiate = vi
      .spyOn(fixture.backend, 'createMultiPartUpload')
      .mockResolvedValue('upload-id')
    const handler = new S3ProtocolHandler(fixture.storage, 'mime-tenant')

    await handler.createMultiPartUpload({
      Bucket: 'mime-bucket',
      Key: 'multipart.txt',
      ContentType: 'text/plain',
      Expires: new Date('bad date'),
    })
    expect(initiate).toHaveBeenCalledOnce()
    expect(fixture.db.createMultipartUpload.mock.calls[0][7]).toEqual({
      mimetype: 'text/plain',
      contentEncoding: undefined,
    })
    expect(fixture.db.createMultipartUpload.mock.calls[0][7]).not.toHaveProperty('expires')

    vi.spyOn(fixture.backend, 'completeMultipartUpload').mockResolvedValue({
      version: 'v1',
      ETag: '"etag"',
    })
    vi.spyOn(fixture.backend, 'headObject').mockResolvedValue({
      cacheControl: 'no-cache',
      contentLength: 5,
      size: 5,
      mimetype: 'text/plain',
      eTag: '"etag"',
      lastModified: new Date('2026-01-01T00:00:00Z'),
    })
    Object.assign(fixture.db, {
      findMultipartUpload: vi.fn().mockResolvedValue({
        id: 'upload-id',
        bucket_id: 'mime-bucket',
        key: 'multipart.txt',
        version: 'v1',
        user_metadata: null,
        metadata: { mimetype: 'text/plain', expires: 'a\r\nx-injected: 1' },
      }),
      deleteMultipartUpload: vi.fn().mockResolvedValue(undefined),
    })

    await handler.completeMultiPartUpload({
      Bucket: 'mime-bucket',
      Key: 'multipart.txt',
      UploadId: 'upload-id',
      MultipartUpload: { Parts: [{ PartNumber: 1, ETag: '"part-etag"' }] },
    })
    expect(fixture.saved?.metadata?.expires).toBeUndefined()
  })

  it('rejects a combined value before initiating the upload', async () => {
    const fixture = await createFixture(['image/png'])
    const initiate = vi.spyOn(fixture.backend, 'createMultiPartUpload')
    const handler = new S3ProtocolHandler(fixture.storage, 'mime-tenant')
    await expect(
      handler.createMultiPartUpload({
        Bucket: 'mime-bucket',
        Key: 'sample.png',
        ContentType: 'image/png;foo=x, application/pdf',
      })
    ).rejects.toMatchObject({ code: ErrorCode.InvalidMimeType })
    expect(initiate).not.toHaveBeenCalled()
  })
})

describe('S3 Content-Encoding upload', () => {
  it('persists encoding through PutObject', async () => {
    const fixture = await createFixture(null)
    const bytes = gzipSync(Buffer.from('object payload'))
    const handler = new S3ProtocolHandler(fixture.storage, 'mime-tenant')
    await handler.putObject(
      {
        Bucket: 'mime-bucket',
        Key: 'sample.txt',
        Body: Readable.from(bytes),
        ContentType: 'application/octet-stream',
        CacheControl: 'no-cache',
        ContentEncoding: 'aws-chunked, gzip',
        ContentLength: bytes.length,
      },
      { isTruncated: () => false }
    )

    expect(fixture.saved?.metadata?.contentEncoding).toBe('gzip')
  })
})

describe('S3 Expires upload', () => {
  const key = { Bucket: 'mime-bucket', Key: 'sample.txt' }

  async function upload(expires?: Date) {
    const fixture = await createFixture(null)
    const rls = vi.fn()
    fixture.db.testPermission.mockImplementation((fn) => fn({ upsertObject: rls }))
    const handler = new S3ProtocolHandler(fixture.storage, 'mime-tenant')
    await handler.putObject(
      {
        ...key,
        Body: Readable.from('object payload'),
        ContentType: 'text/plain',
        Expires: expires,
      },
      { isTruncated: () => false }
    )
    fixture.db.findObject.mockResolvedValue(fixture.saved)
    return { fixture, handler, backend: fixture.backend, rls }
  }

  it('persists Expires into RLS probes and returns it on HeadObject and GetObject unless overridden', async () => {
    const expires = new Date('2030-01-01T00:00:00Z')
    const { fixture, handler, rls } = await upload(expires)
    const head = await handler.dbHeadObject(key)
    const rangedHead = await handler.dbHeadObject({ ...key, Range: 'bytes=0-5' })
    const notModifiedHead = await handler.dbHeadObject({
      ...key,
      IfNoneMatch: fixture.saved?.metadata?.eTag as string,
    })
    const get = await handler.getObject(key)
    const override = new Date('2030-01-04T00:00:00Z')
    const overridden = await handler.getObject({ ...key, ResponseExpires: override })

    const expectedPermissionArg = expect.objectContaining({
      metadata: expect.objectContaining({ expires: expires.toUTCString() }),
    })
    expect(rls).toHaveBeenCalledTimes(2)
    expect(rls).toHaveBeenNthCalledWith(1, expectedPermissionArg, { currentVersion: true })
    expect(rls).toHaveBeenNthCalledWith(2, expectedPermissionArg, { currentVersion: true })
    expect(head.headers.expires).toBe(expires.toUTCString())
    expect(rangedHead.statusCode).toBe(206)
    expect(rangedHead.headers.expires).toBe(expires.toUTCString())
    expect(notModifiedHead.statusCode).toBe(304)
    expect(notModifiedHead.headers.expires).toBe(expires.toUTCString())
    expect(get.headers.expires).toBe(expires.toUTCString())
    expect(overridden.headers.expires).toBe(override.toUTCString())
  })

  it('honors stored Expires and ResponseExpires on both file-backend and S3-backend 304s', async () => {
    const expires = new Date('2030-01-01T00:00:00Z')
    const { fixture, handler, backend } = await upload(expires)
    const override = new Date('2028-02-03T00:00:00Z')
    const storedEtag = fixture.saved?.metadata?.eTag as string

    const file304 = await handler.getObject({ ...key, IfNoneMatch: storedEtag })
    const file304Overridden = await handler.getObject({
      ...key,
      IfNoneMatch: storedEtag,
      ResponseExpires: override,
    })
    expect(file304.statusCode).toBe(304)
    expect(file304.headers.expires).toBe(expires.toUTCString())
    expect(file304Overridden.statusCode).toBe(304)
    expect(file304Overridden.headers.expires).toBe(override.toUTCString())

    vi.spyOn(backend, 'getObject').mockRejectedValue({
      $metadata: { httpStatusCode: 304 },
      $response: { headers: { etag: '"stored"' } },
    })
    const s3304 = await handler.getObject({ ...key, IfNoneMatch: '"stored"' })
    const s3304Overridden = await handler.getObject({
      ...key,
      IfNoneMatch: '"stored"',
      ResponseExpires: override,
    })

    expect(s3304.statusCode).toBe(304)
    expect(s3304.headers.expires).toBe(expires.toUTCString())
    expect(s3304Overridden.statusCode).toBe(304)
    expect(s3304Overridden.headers.expires).toBe(override.toUTCString())
  })

  it('clears stored Expires when overwritten without an Expires header', async () => {
    const { fixture, handler } = await upload(new Date('2030-01-01T00:00:00Z'))
    vi.spyOn(ObjectCreatedPutEvent, 'sendWebhook').mockResolvedValue(undefined)
    vi.spyOn(ObjectAdminDelete, 'send').mockResolvedValue(undefined)

    await handler.putObject(
      {
        ...key,
        Body: Readable.from('replacement payload'),
        ContentType: 'text/plain',
      },
      { isTruncated: () => false }
    )
    fixture.db.findObject.mockResolvedValue(fixture.saved)

    expect(fixture.saved?.metadata?.expires).toBeUndefined()
    await expectExpiresOnReads(handler, key, undefined)
  })

  it('omits a malformed Expires date', async () => {
    const { fixture, handler } = await upload(new Date('bad date'))
    expect(fixture.saved?.metadata?.expires).toBeUndefined()
    await expectExpiresOnReads(handler, key, undefined)
  })

  it('ignores invalid stored metadata.expires on HeadObject and GetObject', async () => {
    const { fixture, handler } = await upload(undefined)
    fixture.db.findObject.mockResolvedValue({
      ...fixture.saved,
      metadata: { ...fixture.saved?.metadata, expires: 'a\r\nx-injected: 1' },
    })

    await expectExpiresOnReads(handler, key, undefined)
  })
})

describe('copy and move Expires', () => {
  const initialExpires = new Date('2030-01-01T00:00:00Z')
  const updatedExpires = new Date('2031-06-15T00:00:00Z')

  async function seedWithExpires() {
    const fixture = await createFixture(null)
    const objects = new Map<string, SavedObject>()
    const originalUpsert = fixture.db.upsertObject
    fixture.db.upsertObject = async (data) => {
      const row = await originalUpsert(data)
      objects.set(`${data.bucket_id}/${data.name}`, row)
      return row
    }
    fixture.db.findObject.mockImplementation(async (bucketId: string, name: string) =>
      objects.get(`${bucketId}/${name}`)
    )
    Object.assign(fixture.db, {
      findBucketsById: async (ids: string[]) =>
        ids.map((id) => ({ id, versioning_status: 'DISABLED' })),
      waitObjectLocks: vi.fn().mockResolvedValue(true),
      updateObject: async (
        bucketId: string,
        name: string,
        data: Partial<SavedObject>
      ): Promise<SavedObject> => {
        const previous = objects.get(`${bucketId}/${name}`)!
        objects.delete(`${bucketId}/${name}`)
        const updated = { ...previous, ...data } as SavedObject
        objects.set(`${updated.bucket_id}/${updated.name}`, updated)
        return updated
      },
    })
    const copyWebhook = vi.spyOn(ObjectCreatedCopyEvent, 'sendWebhook').mockResolvedValue(undefined)
    const moveWebhook = vi.spyOn(ObjectCreatedMove, 'sendWebhook').mockResolvedValue(undefined)
    vi.spyOn(ObjectRemovedMove, 'sendWebhook').mockResolvedValue(undefined)
    vi.spyOn(ObjectAdminDelete, 'send').mockResolvedValue(undefined)

    const handler = new S3ProtocolHandler(fixture.storage, 'mime-tenant')
    await handler.putObject(
      {
        Bucket: 'mime-bucket',
        Key: 'sample.txt',
        Body: Readable.from('copy payload'),
        ContentType: 'text/plain',
        Expires: initialExpires,
      },
      { isTruncated: () => false }
    )
    return { fixture, handler, objects, copyWebhook, moveWebhook }
  }

  it.each([
    {
      label: 'S3 COPY preserves source Expires even when request provides one',
      directive: 'COPY' as const,
      destinationKey: 'copy.txt',
      expires: updatedExpires,
      expected: initialExpires.toUTCString(),
    },
    {
      label: 'S3 REPLACE without Expires clears it',
      directive: 'REPLACE' as const,
      destinationKey: 'copy.txt',
      expires: undefined,
      expected: undefined,
    },
    {
      label: 'S3 self-copy REPLACE without Expires clears it in place',
      directive: 'REPLACE' as const,
      destinationKey: 'sample.txt',
      expires: undefined,
      expected: undefined,
    },
    {
      label: 'S3 REPLACE with a valid Expires updates it',
      directive: 'REPLACE' as const,
      destinationKey: 'copy.txt',
      expires: updatedExpires,
      expected: updatedExpires.toUTCString(),
    },
    {
      label: 'S3 REPLACE with a malformed Expires clears it',
      directive: 'REPLACE' as const,
      destinationKey: 'copy.txt',
      expires: new Date('bad date'),
      expected: undefined,
    },
  ])('$label', async ({ directive, destinationKey, expires, expected }) => {
    const { handler, objects, copyWebhook } = await seedWithExpires()

    await handler.copyObject({
      Bucket: 'mime-bucket',
      Key: destinationKey,
      CopySource: 'mime-bucket/sample.txt',
      MetadataDirective: directive,
      ContentType: 'text/plain',
      Expires: expires,
    })

    const saved = objects.get(`mime-bucket/${destinationKey}`)
    expect(saved?.metadata?.expires).toBe(expected)
    expect(copyWebhook).toHaveBeenCalledOnce()
    expect(copyWebhook.mock.calls[0][0].metadata?.expires).toBe(expected)

    await expectExpiresOnReads(handler, { Bucket: 'mime-bucket', Key: destinationKey }, expected)
  })

  it('S3 COPY strips header-invalid stored Expires from row, RLS probes, and copy webhook', async () => {
    const { fixture, handler, objects, copyWebhook } = await seedWithExpires()
    const seeded = objects.get('mime-bucket/sample.txt')!
    seeded.metadata = { ...seeded.metadata, expires: 'a\r\nx-injected: 1' }
    const rlsUpsert = vi.fn().mockResolvedValue(undefined)
    fixture.db.testPermission.mockImplementation((fn) => fn({ upsertObject: rlsUpsert }))

    await handler.copyObject({
      Bucket: 'mime-bucket',
      Key: 'copy-invalid.txt',
      CopySource: 'mime-bucket/sample.txt',
      MetadataDirective: 'COPY',
    })

    expect(objects.get('mime-bucket/copy-invalid.txt')?.metadata?.expires).toBeUndefined()
    expect(copyWebhook).toHaveBeenCalledOnce()
    expect(copyWebhook.mock.calls[0][0].metadata?.expires).toBeUndefined()
    expect(rlsUpsert).toHaveBeenCalledTimes(2)
    for (let call = 1; call <= 2; call++) {
      expect(rlsUpsert.mock.calls[call - 1][0].metadata?.expires).toBeUndefined()
    }
  })

  it('REST copy preserves source Expires when preserveUnspecifiedFileMetadata is set', async () => {
    const { fixture, handler, objects } = await seedWithExpires()

    await fixture.storage.from('mime-bucket').copyObject({
      sourceKey: 'sample.txt',
      destinationBucket: 'mime-bucket',
      destinationKey: 'rest-copy.txt',
      upsert: true,
      copyMetadata: false,
      preserveUnspecifiedFileMetadata: true,
      metadata: { mimetype: 'text/plain' },
      uploadType: 'standard',
    })

    expect(objects.get('mime-bucket/rest-copy.txt')?.metadata?.expires).toBe(
      initialExpires.toUTCString()
    )
    await expectExpiresOnReads(
      handler,
      { Bucket: 'mime-bucket', Key: 'rest-copy.txt' },
      initialExpires.toUTCString()
    )
  })

  it.each(['DISABLED', 'ENABLED'] as const)(
    'moveObject preserves source Expires and xRobotsTag (versioning: %s)',
    async (versioningStatus) => {
      const { fixture, handler, objects, moveWebhook } = await seedWithExpires()
      const seeded = objects.get('mime-bucket/sample.txt')!
      seeded.metadata = { ...seeded.metadata, xRobotsTag: 'noindex, nofollow' }
      const rlsUpsert = vi.fn().mockResolvedValue(undefined)
      Object.assign(fixture.db, {
        findBucketsById: async (ids: string[]) =>
          ids.map((id) => ({ id, versioning_status: versioningStatus })),
        deleteObject: async (bucketId: string, name: string) => {
          const deleted = objects.get(`${bucketId}/${name}`)
          objects.delete(`${bucketId}/${name}`)
          return { deleted, promoted: undefined }
        },
      })
      fixture.db.testPermission.mockImplementation((fn) =>
        fn({
          ...fixture.db,
          upsertObject: rlsUpsert,
          createObject: vi.fn().mockResolvedValue(undefined),
          updateObject: vi.fn().mockResolvedValue(undefined),
          deleteObject: vi.fn(async (bucketId: string, name: string) => ({
            deleted: objects.get(`${bucketId}/${name}`),
            promoted: undefined,
          })),
        })
      )

      await fixture.storage
        .from('mime-bucket')
        .moveObject('sample.txt', 'mime-bucket', 'moved.txt', 'standard')

      expect(objects.get('mime-bucket/moved.txt')?.metadata).toMatchObject({
        expires: initialExpires.toUTCString(),
        xRobotsTag: 'noindex, nofollow',
      })
      expect(moveWebhook).toHaveBeenCalledOnce()
      expect(moveWebhook.mock.calls[0][0].metadata).toMatchObject({
        expires: initialExpires.toUTCString(),
        xRobotsTag: 'noindex, nofollow',
      })
      if (versioningStatus === 'ENABLED') {
        expect(rlsUpsert).toHaveBeenLastCalledWith(
          expect.objectContaining({
            metadata: expect.objectContaining({
              expires: initialExpires.toUTCString(),
              xRobotsTag: 'noindex, nofollow',
            }),
          }),
          expect.objectContaining({ currentVersion: true })
        )
      }
      await expectExpiresOnReads(
        handler,
        { Bucket: 'mime-bucket', Key: 'moved.txt' },
        initialExpires.toUTCString()
      )
    }
  )
})

describe('copy Content-Encoding', () => {
  const rest = (contentEncoding?: string) => (storage: Storage) =>
    storage.from('mime-bucket').copyObject({
      sourceKey: 'sample.txt',
      destinationBucket: 'mime-bucket',
      destinationKey: 'copy.txt',
      upsert: true,
      copyMetadata: false,
      preserveUnspecifiedFileMetadata: true,
      metadata: { contentEncoding },
      uploadType: 'standard',
    })
  const s3 = (ContentEncoding?: string) => (storage: Storage) =>
    new S3ProtocolHandler(storage, 'mime-tenant').copyObject({
      Bucket: 'mime-bucket',
      Key: 'copy.txt',
      CopySource: 'mime-bucket/sample.txt',
      MetadataDirective: 'REPLACE',
      ContentEncoding,
    })

  it.each([
    ['S3 REPLACE without the header clears it', s3(), undefined],
    ['S3 REPLACE sets the header', s3('br'), 'br'],
    ['REST empty value clears the source encoding', rest(''), undefined],
    ['REST omitted value preserves the source encoding', rest(), 'gzip'],
    ['REST value is validated', rest(' br '), 'br'],
  ])('%s', async (_name, copy, expected) => {
    const fixture = await createFixture(null)
    const bytes = gzipSync('copy payload')
    const uploaded = await fixture.upload('binary', 'application/octet-stream', bytes, 'gzip')
    expect(uploaded.statusCode).toBe(200)
    fixture.db.findObject.mockResolvedValueOnce(fixture.saved)
    vi.spyOn(ObjectCreatedCopyEvent, 'sendWebhook').mockResolvedValue(undefined)

    await copy(fixture.storage)

    expect(fixture.saved?.metadata?.contentEncoding).toBe(expected)
    const downloaded = await fixture.app.inject('/download')
    expect(downloaded.statusCode).toBe(200)
    expect(downloaded.headers['content-encoding']).toBe(expected)
    expect(downloaded.rawPayload).toEqual(bytes)
  })
})

describe('TUS MIME handling', () => {
  it('removes metadata.contentEncoding when no stored coding remains', async () => {
    const fixture = await createFixture(null)
    const { metadata } = await onCreate(
      { runtime: { node: { req: { upload: { storage: fixture.storage } } } } } as never,
      new Upload({
        id: new UploadId({
          tenant: 'mime-tenant',
          bucket: 'mime-bucket',
          objectName: 'sample.txt',
          version: randomUUID(),
        }).toString(),
        offset: 0,
        metadata: { contentEncoding: 'identity, aws-chunked' },
      })
    )
    expect(metadata).not.toHaveProperty('contentEncoding')
  })

  it('persists encoding through completion', async () => {
    const fixture = await createFixture(null)
    const id = new UploadId({
      tenant: 'mime-tenant',
      bucket: 'mime-bucket',
      objectName: 'sample.txt',
      version: randomUUID(),
    }).toString()
    const request = {
      runtime: {
        node: { req: { upload: { storage: fixture.storage, tenantId: 'mime-tenant' } } },
      },
    } as never

    const bytes = gzipSync('resumable payload')
    const upload = new Upload({
      id,
      size: bytes.length,
      offset: 0,
      metadata: { contentEncoding: 'gzip' },
    })
    const { metadata } = await onCreate(request, upload)
    upload.metadata = metadata
    const store = new FileStore({
      directory: join(fixture.directory, getConfig().storageS3Bucket),
    })
    await store.create(upload)
    await store.write(Readable.from(bytes), id, 0)
    await onUploadFinish(request, await store.getUpload(id), store)

    expect(fixture.saved?.metadata?.contentEncoding).toBe('gzip')
    const downloaded = await fixture.app.inject('/download')
    expect(downloaded.statusCode).toBe(200)
    expect(downloaded.headers['content-encoding']).toBe('gzip')
    expect(downloaded.rawPayload).toEqual(bytes)
  })

  it.each([
    {
      contentType: 'Text/Plain; charset=iso-8859-1; note="a,b;c"',
      allowedMimeTypes: ['text/*'],
      valid: true,
    },
    {
      contentType: 'text/plain;foo=x, application/pdf',
      allowedMimeTypes: ['text/*'],
      valid: false,
    },
    { contentType: 'text/plain', allowedMimeTypes: [], valid: true },
    { contentType: 'text/plain', allowedMimeTypes: null, valid: true },
    { contentType: 'text/plain', allowedMimeTypes: ['image/png'], valid: false },
  ])(
    'validates $contentType against $allowedMimeTypes',
    async ({ contentType, allowedMimeTypes, valid }) => {
      const fixture = await createFixture(allowedMimeTypes)
      const result = onCreate(
        { runtime: { node: { req: { upload: { storage: fixture.storage } } } } } as never,
        {
          id: new UploadId({
            tenant: 'mime-tenant',
            bucket: 'mime-bucket',
            objectName: 'sample.txt',
            version: randomUUID(),
          }).toString(),
          metadata: { contentType },
        } as never
      )
      if (valid) {
        await expect(result).resolves.toMatchObject({ metadata: { contentType } })
      } else {
        await expect(result).rejects.toMatchObject({ code: ErrorCode.InvalidMimeType })
      }
    }
  )
})

describe('multipart fields after the file', () => {
  it('keeps streaming file bytes while ignoring a delayed encoding field', async () => {
    const fixture = await createFixture(null)
    let request: ClientRequest | undefined
    try {
      const bytes = gzipSync('delayed multipart payload'.repeat(20))
      const form = new FormData()
      form.append('contentEncoding', 'gzip')
      form.append('file', bytes, { filename: 'a.gz', contentType: 'application/octet-stream' })
      form.append('contentEncoding', 'br')
      const payload = form.getBuffer()
      const splitAt = payload.indexOf(bytes) + Math.floor(bytes.length / 2)
      const uploadObject = fixture.backend.uploadObject.bind(fixture.backend)
      vi.spyOn(fixture.backend, 'uploadObject').mockImplementationOnce((...args) => {
        // Deliver the remaining file bytes and trailing field only after the iterator exits.
        request?.end(payload.subarray(splitAt))
        return uploadObject(...args)
      })

      const address = await fixture.app.listen({ port: 0, host: '127.0.0.1' })
      const response = await new Promise<{ statusCode?: number; body: string }>(
        (resolve, reject) => {
          request = httpRequest(
            `${address}/object/mime-bucket/sample.txt`,
            {
              method: 'POST',
              headers: {
                authorization: 'Bearer test',
                ...form.getHeaders(),
                'content-length': payload.length,
              },
            },
            (res) => {
              text(res).then((body) => resolve({ statusCode: res.statusCode, body }), reject)
            }
          )
          request.on('error', reject)
          request.setTimeout(2000, () => request?.destroy(new Error('Upload stalled')))
          request.write(payload.subarray(0, splitAt))
        }
      )

      expect(response.statusCode, response.body).toBe(200)
      expect(fixture.saved?.metadata?.contentEncoding).toBe('gzip')
      const downloaded = await fixture.app.inject('/download')
      expect(downloaded.statusCode).toBe(200)
      expect(downloaded.headers['content-encoding']).toBe('gzip')
      expect(downloaded.rawPayload).toEqual(bytes)
    } finally {
      request?.destroy()
    }
  })

  it('keeps the first cacheControl', async () => {
    const fixture = await createFixture(null)
    const form = new FormData()
    form.append('cacheControl', '7200')
    form.append('file', Buffer.from('payload'), { filename: 'a.txt', contentType: 'text/plain' })
    form.append('cacheControl', '3600')
    const response = await fixture.app.inject({
      method: 'POST',
      url: '/object/mime-bucket/sample.txt',
      headers: { authorization: 'Bearer test', ...form.getHeaders() },
      payload: form.getBuffer(),
    })
    expect(response.statusCode, response.body).toBe(200)
    expect(fixture.saved?.metadata?.cacheControl).toBe('max-age=7200')
  })

  it.each([undefined, 'gzip'])(
    'ignores a trailing contentEncoding (earlier value: %s)',
    async (contentEncoding) => {
      const fixture = await createFixture(null)
      const form = new FormData()
      if (contentEncoding) form.append('contentEncoding', contentEncoding)
      form.append('file', gzipSync('payload'), { filename: 'a.gz', contentType: 'text/plain' })
      form.append('contentEncoding', 'br')
      const response = await fixture.app.inject({
        method: 'POST',
        url: '/object/mime-bucket/sample.txt',
        headers: { authorization: 'Bearer test', ...form.getHeaders() },
        payload: form.getBuffer(),
      })
      expect(response.statusCode, response.body).toBe(200)
      expect(fixture.saved?.metadata?.contentEncoding).toBe(contentEncoding)
    }
  )

  it.each(['binary', 'multipart'] as const)(
    'enforces requiredMimeTypes and maxSize constraints on %s signed uploads',
    async (kind) => {
      const fixture = await createFixture(['image/*'])
      const { token } = await fixture.storage
        .from('mime-bucket')
        .signUploadObjectUrl('signed.png', 'mime-bucket/signed.png', 60, 'owner-1', {
          upsert: true,
          maxSize: 16,
          contentType: 'image/png',
        })

      const makeSignedPayload = (ct: string, bytes: Buffer) => {
        if (kind === 'binary') {
          return {
            headers: { 'content-type': ct },
            payload: bytes,
          }
        }
        const form = new FormData()
        form.append('file', bytes, { filename: 'signed.png', contentType: ct })
        return {
          headers: form.getHeaders(),
          payload: form,
        }
      }

      const wrongMime = makeSignedPayload('image/jpeg', Buffer.from('tiny'))
      const wrongMimeRes = await fixture.app.inject({
        method: 'PUT',
        url: `/object/upload/sign/mime-bucket/signed.png?token=${token}`,
        ...wrongMime,
      })
      expect(wrongMimeRes.statusCode, wrongMimeRes.body).toBe(400)
      expect(wrongMimeRes.json().code).toBe(ErrorCode.InvalidMimeType)

      const tooLarge = makeSignedPayload('image/png', Buffer.alloc(32, 1))
      const tooLargeRes = await fixture.app.inject({
        method: 'PUT',
        url: `/object/upload/sign/mime-bucket/signed.png?token=${token}`,
        ...tooLarge,
      })
      expect(tooLargeRes.statusCode, tooLargeRes.body).toBe(400)
      expect(tooLargeRes.json().code).toBe(ErrorCode.EntityTooLarge)

      const valid = makeSignedPayload('image/png', Buffer.from('ok-png'))
      const validRes = await fixture.app.inject({
        method: 'PUT',
        url: `/object/upload/sign/mime-bucket/signed.png?token=${token}`,
        ...valid,
      })
      expect(validRes.statusCode, validRes.body).toBe(200)
    }
  )
})

describe('multipart RLS file size preflight', () => {
  const largeMetadata = JSON.stringify({ note: 'x'.repeat(90_000), utf8: 'é'.repeat(1_000) })
  const largeMetadataBytes = Buffer.byteLength(largeMetadata, 'utf8')
  const largeJsonMetadata = JSON.stringify({ source: 'json-part', note: 'x'.repeat(10_000) })

  function installPermission(
    db: Awaited<ReturnType<typeof createFixture>>['db'],
    onCheck: (contentLength: number | undefined) => void
  ) {
    const probed: Array<number | undefined> = []
    const check = async (payload: { metadata?: Record<string, unknown> }) => {
      const contentLength =
        typeof payload.metadata?.contentLength === 'number'
          ? payload.metadata.contentLength
          : undefined
      probed.push(contentLength)
      onCheck(contentLength)
    }
    db.testPermission.mockImplementation((fn) =>
      fn({ createObject: check, upsertObject: check } as never)
    )
    return probed
  }

  function installSizePolicy(
    db: Awaited<ReturnType<typeof createFixture>>['db'],
    predicate: (contentLength: number | undefined) => boolean
  ) {
    return installPermission(db, (len) => {
      if (!predicate(len)) {
        throw ERRORS.AccessDenied('new row violates row-level security policy')
      }
    })
  }

  function makePatternBuffer(length: number) {
    const buf = Buffer.alloc(length)
    for (let i = 0; i < length; i++) {
      buf[i] = (i * 31 + 7) & 0xff
    }
    return buf
  }

  function buildMultipartPayload(
    fileBytes: Buffer,
    options?: { metadata?: string; metadataContentType?: string; cacheControl?: string }
  ) {
    const form = new FormData()
    if (options?.cacheControl) {
      form.append('cacheControl', options.cacheControl)
    }
    if (options?.metadata !== undefined) {
      form.append(
        'metadata',
        options.metadata,
        options.metadataContentType ? { contentType: options.metadataContentType } : undefined
      )
    }
    form.append('file', fileBytes, {
      filename: 'sample.bin',
      contentType: 'application/octet-stream',
    })
    return { form, payload: form.getBuffer() }
  }

  async function postMultipart(
    fixture: Awaited<ReturnType<typeof createFixture>>,
    fileBytes: Buffer,
    options?: { metadata?: string; metadataContentType?: string; cacheControl?: string }
  ) {
    const { form, payload } = buildMultipartPayload(fileBytes, options)
    const response = await fixture.app.inject({
      method: 'POST',
      url: '/object/mime-bucket/sample.bin',
      headers: {
        authorization: 'Bearer test',
        ...form.getHeaders(),
        'content-length': String(payload.length),
      },
      payload,
    })
    return { response, payload }
  }

  async function sendRawRequest(
    fixture: Awaited<ReturnType<typeof createFixture>>,
    headers: Record<string, string | number>,
    write: (req: ClientRequest) => void
  ) {
    const address = await fixture.app.listen({ port: 0, host: '127.0.0.1' })
    let req: ClientRequest | undefined
    try {
      return await new Promise<{ statusCode?: number; body: string }>((resolve, reject) => {
        req = httpRequest(
          `${address}/object/mime-bucket/sample.bin`,
          { method: 'POST', headers: { authorization: 'Bearer test', ...headers } },
          (res) => {
            text(res).then((body) => resolve({ statusCode: res.statusCode, body }), reject)
          }
        )
        req.on('error', reject)
        write(req)
      })
    } finally {
      req?.destroy()
    }
  }

  it.each([
    {
      label: '900 B file under > 0 AND <= 1000',
      fileSize: 900,
      options: { cacheControl: '3600' },
      predicate: (len: number | undefined) => len !== undefined && len > 0 && len <= 1000,
      expectedRetry: () => 1,
    },
    {
      label: '99,900 B file under BETWEEN 90,000 AND 100,000',
      fileSize: 99_900,
      options: { cacheControl: '3600' },
      predicate: (len: number | undefined) => len !== undefined && len >= 90_000 && len <= 100_000,
      expectedRetry: (payloadLen: number) => payloadLen - 8 * 1024,
    },
    {
      label: '99,900 B file with large UTF-8 string metadata under <= 100,000',
      fileSize: 99_900,
      options: { metadata: largeMetadata },
      predicate: (len: number | undefined) => len !== undefined && len <= 100_000,
      expectedRetry: (payloadLen: number) => payloadLen - largeMetadataBytes - 8 * 1024,
    },
    {
      label: '900 B file with 10 KB application/json metadata under <= 1000',
      fileSize: 900,
      options: { metadata: largeJsonMetadata, metadataContentType: 'application/json' },
      predicate: (len: number | undefined) => len !== undefined && len <= 1000,
      expectedRetry: () => 1,
    },
  ])(
    'retries preflight with a lower bound and succeeds for $label',
    async ({ fileSize, options, predicate, expectedRetry }) => {
      const fixture = await createFixture(null, 1_000_000)
      const probed = installSizePolicy(fixture.db, predicate)
      const bytes = makePatternBuffer(fileSize)

      const { response, payload } = await postMultipart(fixture, bytes, options)

      expect(response.statusCode, response.body).toBe(200)
      expect(probed).toEqual([payload.length, expectedRetry(payload.length), fileSize])
      expect(fixture.saved?.metadata?.size).toBe(fileSize)

      const download = await fixture.app.inject('/download')
      expect(download.statusCode).toBe(200)
      expect(download.rawPayload).toEqual(bytes)
    }
  )

  it('rejects a slightly oversized file at final authorization and cleans up backend bytes', async () => {
    const fixture = await createFixture(null, 10_000)
    const probed = installSizePolicy(fixture.db, (len) => len !== undefined && len <= 1000)
    const cleanupSpy = vi.spyOn(ObjectAdminDelete, 'send').mockResolvedValue(undefined)

    const { response, payload } = await postMultipart(fixture, makePatternBuffer(1001), {
      cacheControl: '3600',
    })

    expect(response.statusCode, response.body).toBe(400)
    expect(response.json().message).toBe('new row violates row-level security policy')
    expect(probed).toEqual([payload.length, 1, 1001])
    expect(cleanupSpy).toHaveBeenCalledOnce()
    expect(fixture.saved).toBeUndefined()
  })

  it('makes only one preflight probe when the initial check passes', async () => {
    const fixture = await createFixture(null, 10_000)
    const probed = installSizePolicy(fixture.db, (len) => len !== undefined && len <= 10_000)

    const { response, payload } = await postMultipart(fixture, makePatternBuffer(900), {
      cacheControl: '3600',
    })

    expect(response.statusCode, response.body).toBe(200)
    expect(probed).toEqual([payload.length, 900])
  })

  it('rejects a far-oversized multipart upload before calling the backend', async () => {
    const fixture = await createFixture(null, 1_000_000)
    const probed = installSizePolicy(fixture.db, (len) => len !== undefined && len <= 100_000)
    const uploadSpy = vi.spyOn(fixture.backend, 'uploadObject')

    const { response, payload } = await postMultipart(fixture, makePatternBuffer(200_000), {
      cacheControl: '3600',
    })

    expect(response.statusCode, response.body).toBe(400)
    expect(probed).toEqual([payload.length, payload.length - 8 * 1024])
    expect(uploadSpy).not.toHaveBeenCalled()
    expect(fixture.saved).toBeUndefined()
  })

  it('rejects a stalled denied multipart request without reading the body', async () => {
    const fixture = await createFixture(null, 10_000)
    installSizePolicy(fixture.db, () => false)
    const uploadSpy = vi.spyOn(fixture.backend, 'uploadObject')
    const { form, payload } = buildMultipartPayload(makePatternBuffer(900), {
      cacheControl: '3600',
    })
    const prefixEnd =
      payload.indexOf(Buffer.from('\r\n\r\n', 'utf8'), payload.indexOf('sample.bin')) + 4

    const response = await sendRawRequest(
      fixture,
      { ...form.getHeaders(), 'content-length': payload.length },
      (req) => req.write(payload.subarray(0, prefixEnd + 10))
    )

    expect(response.statusCode, response.body).toBe(400)
    expect(uploadSpy).not.toHaveBeenCalled()
  })

  it('does not retry for chunked multipart, binary uploads, or non-AccessDenied errors', async () => {
    // 1. Chunked multipart without Content-Length probes once (undefined).
    {
      const fixture = await createFixture(null, 10_000)
      const probed = installSizePolicy(fixture.db, (len) => len !== undefined && len <= 1000)
      const uploadSpy = vi.spyOn(fixture.backend, 'uploadObject')
      const { form, payload } = buildMultipartPayload(makePatternBuffer(900), {
        cacheControl: '3600',
      })

      const response = await sendRawRequest(
        fixture,
        { ...form.getHeaders(), 'transfer-encoding': 'chunked' },
        (req) => req.end(payload)
      )

      expect(response.statusCode, response.body).toBe(400)
      expect(probed).toEqual([undefined])
      expect(uploadSpy).not.toHaveBeenCalled()
    }

    // 2. Binary upload probes once even on AccessDenied.
    {
      const fixture = await createFixture(null, 10_000)
      const probed = installSizePolicy(fixture.db, () => false)
      const uploadSpy = vi.spyOn(fixture.backend, 'uploadObject')

      const response = await fixture.app.inject({
        method: 'POST',
        url: '/object/mime-bucket/sample.bin',
        headers: {
          authorization: 'Bearer test',
          'content-type': 'application/octet-stream',
          'content-length': '1200',
        },
        payload: makePatternBuffer(1200),
      })

      expect(response.statusCode, response.body).toBe(400)
      expect(probed).toEqual([1200])
      expect(uploadSpy).not.toHaveBeenCalled()
    }

    // 3. Non-AccessDenied error (KeyAlreadyExists) probes once.
    {
      const fixture = await createFixture(null, 10_000)
      const probed = installPermission(fixture.db, () => {
        throw ERRORS.KeyAlreadyExists('sample.bin')
      })
      const uploadSpy = vi.spyOn(fixture.backend, 'uploadObject')

      const { response, payload } = await postMultipart(fixture, makePatternBuffer(900), {
        cacheControl: '3600',
      })

      expect(response.statusCode, response.body).toBe(400)
      expect(response.json().code).toBe(ErrorCode.KeyAlreadyExists)
      expect(probed).toEqual([payload.length])
      expect(uploadSpy).not.toHaveBeenCalled()
    }
  })
})

describe('checkCommittedVersion', () => {
  function createLookupDb(txOverrides?: {
    waitObjectLock?: ReturnType<typeof vi.fn>
    findObject?: ReturnType<typeof vi.fn>
  }) {
    const tx = {
      waitObjectLock: txOverrides?.waitObjectLock ?? vi.fn().mockResolvedValue(true),
      findObject: txOverrides?.findObject ?? vi.fn().mockResolvedValue(undefined),
    }
    const superUserDb = {
      connection: { setAbortSignal: vi.fn() },
      withTransaction: vi.fn(async (fn: (db: typeof tx) => Promise<boolean>) => fn(tx)),
    }
    const db = {
      tenantId: 'tenant-1',
      sbReqId: 'sb-req-1',
      tenant: () => ({ ref: 'tenant-1', host: 'localhost' }),
      asSuperUser: vi.fn(() => superUserDb),
    } as unknown as Database
    return { db, superUserDb, tx }
  }

  it('waits for the object lock inside a READ COMMITTED transaction before checking whether the version committed', async () => {
    const { db, superUserDb, tx } = createLookupDb({
      findObject: vi.fn().mockResolvedValueOnce({ id: 'obj-1' }).mockResolvedValueOnce(undefined),
    })

    await expect(checkCommittedVersion(db, 'bucket', 'object.txt', 'v1')).resolves.toBe('committed')
    expect(superUserDb.withTransaction).toHaveBeenCalledTimes(1)
    expect(superUserDb.withTransaction).toHaveBeenCalledWith(expect.any(Function), {
      isolation: 'read committed',
    })
    expect(tx.waitObjectLock).toHaveBeenCalledWith('bucket', 'object.txt', undefined, {
      timeout: 5000,
    })
    expect(tx.findObject).toHaveBeenCalledWith(
      'bucket',
      'object.txt',
      'id',
      { dontErrorOnEmpty: true },
      'v1'
    )
    expect(tx.waitObjectLock.mock.invocationCallOrder[0]).toBeLessThan(
      tx.findObject.mock.invocationCallOrder[0]
    )

    await expect(checkCommittedVersion(db, 'bucket', 'object.txt', 'v2')).resolves.toBe(
      'uncommitted'
    )
  })

  it('reports unknown and keeps content when waiting for the object lock times out', async () => {
    const lockTimeout = ERRORS.LockTimeout()
    const { db, tx } = createLookupDb({
      waitObjectLock: vi.fn().mockRejectedValue(lockTimeout),
    })
    const logSpy = vi.spyOn(logSchema, 'error').mockImplementation(() => undefined)
    const deleteSpy = vi.spyOn(ObjectAdminDelete, 'send').mockResolvedValue(undefined)

    await expect(checkCommittedVersion(db, 'bucket', 'object.txt', 'v1')).resolves.toBe('unknown')
    await cleanupUncommittedObject(db, 'bucket', 'object.txt', 'v1', { verifyCommit: true })
    expect(tx.findObject).not.toHaveBeenCalled()
    expect(deleteSpy).not.toHaveBeenCalled()
    expect(logSpy).toHaveBeenCalledWith(
      logger,
      'Could not verify whether a version is committed, keeping its content',
      expect.objectContaining({
        type: 'storage',
        error: lockTimeout,
        project: 'tenant-1',
        sbReqId: 'sb-req-1',
      })
    )
  })

  it('detaches an aborted request signal on a distinct superuser connection without mutating the caller connection', async () => {
    const callerSetAbortSignal = vi.fn()
    let superUserSignal = AbortSignal.abort(new Error('client disconnected'))
    const superUserSetAbortSignal = vi.fn((signal: AbortSignal) => {
      superUserSignal = signal
    })
    const { db, superUserDb, tx } = createLookupDb({
      waitObjectLock: vi.fn(async () => {
        superUserSignal.throwIfAborted()
        return true
      }),
    })
    Object.assign(superUserDb, { connection: { setAbortSignal: superUserSetAbortSignal } })
    superUserDb.withTransaction.mockImplementation(async (fn) => {
      superUserSignal.throwIfAborted()
      return fn(tx)
    })
    Object.assign(db, { connection: { setAbortSignal: callerSetAbortSignal } })

    await expect(checkCommittedVersion(db, 'bucket', 'object.txt', 'v1')).resolves.toBe(
      'uncommitted'
    )
    expect(callerSetAbortSignal).not.toHaveBeenCalled()
    expect(superUserSetAbortSignal).toHaveBeenCalledExactlyOnceWith(expect.any(AbortSignal))
    expect(superUserSignal.aborted).toBe(false)
  })
})

describe('commit-state cleanup scoping', () => {
  const objectMetadata = {
    eTag: 'etag',
    mimetype: 'text/plain',
    cacheControl: 'no-cache',
    lastModified: new Date(),
    contentLength: 4,
    httpStatusCode: 200,
    size: 4,
  }
  const operations = [
    {
      name: 'upload',
      key: 'object.txt',
      event: ObjectCreatedPostEvent,
      run: ({ uploader }: ReturnType<typeof createUploadHarness>) =>
        uploader.upload({
          bucketId: 'bucket',
          objectName: 'object.txt',
          uploadType: 'standard',
          file: {
            body: Readable.from(['body']),
            mimeType: 'text/plain',
            cacheControl: 'no-cache',
            isTruncated: () => false,
          },
        }),
    },
    {
      name: 'copyObject',
      key: 'dest.txt',
      event: ObjectCreatedCopyEvent,
      run: ({ storage }: ReturnType<typeof createUploadHarness>) =>
        storage.from('bucket').copyObject({
          sourceKey: 'source.txt',
          destinationBucket: 'bucket',
          destinationKey: 'dest.txt',
          upsert: true,
          uploadType: 'standard',
        }),
    },
  ] as const

  function createUploadHarness({
    writeTx,
    commitError,
    committedRow,
  }: {
    writeTx?: Record<string, unknown>
    commitError?: Error
    committedRow?: object
  } = {}) {
    const cleanupLookupTx = {
      waitObjectLock: vi.fn().mockResolvedValue(true),
      findObject: vi.fn().mockResolvedValue(committedRow),
    }
    let txCalls = 0
    const superUserDb = {
      connection: { setAbortSignal: vi.fn() },
      withTransaction: vi.fn(async (fn: (tx: unknown) => Promise<unknown>) => {
        txCalls += 1
        if (txCalls === 1) {
          const result = await fn({
            hasMigration: vi.fn().mockResolvedValue(false),
            waitObjectLock: vi.fn().mockResolvedValue(true),
            findObject: vi.fn().mockResolvedValue(undefined),
            upsertObject: vi.fn().mockResolvedValue({ id: 'obj-1' }),
            ...writeTx,
            asCaller: () => db,
          })
          if (commitError) {
            throw commitError
          }
          return result
        }
        return fn(cleanupLookupTx)
      }),
    }
    const db = {
      tenantId: 'tenant-1',
      reqId: 'req-1',
      sbReqId: 'sb-req-1',
      tenant: () => ({ ref: 'tenant-1', host: 'localhost' }),
      connection: { setAbortSignal: vi.fn() },
      hasMigration: vi.fn().mockResolvedValue(false),
      findObject: vi
        .fn()
        .mockResolvedValue({ bucket_id: 'bucket', metadata: objectMetadata, version: 'src-v1' }),
      testPermission: vi.fn(async () => undefined),
      asSuperUser: vi.fn(() => superUserDb),
    } as unknown as Database
    const backend = {
      uploadObject: vi.fn().mockResolvedValue(objectMetadata),
      copyObject: vi.fn().mockResolvedValue({
        httpStatusCode: 200,
        eTag: 'etag',
        lastModified: new Date(),
      }),
      headObject: vi.fn().mockResolvedValue(objectMetadata),
    }
    const location = new TenantLocation('test-bucket')
    return {
      superUserDb,
      cleanupLookupTx,
      uploader: new Uploader(backend as never, db, location),
      storage: new Storage(backend as never, db, location),
    }
  }

  describe.each(operations)('$name', ({ key, event, run }) => {
    it('cleans up immediately without locking on pre-commit failure', async () => {
      const deleteSpy = vi.spyOn(ObjectAdminDelete, 'send').mockResolvedValue(undefined)
      const harness = createUploadHarness({
        writeTx: { waitObjectLock: vi.fn().mockRejectedValue(ERRORS.LockTimeout()) },
      })

      await expect(run(harness)).rejects.toMatchObject({ code: ErrorCode.LockTimeout })
      expect(harness.superUserDb.withTransaction).toHaveBeenCalledTimes(1)
      expect(harness.cleanupLookupTx.waitObjectLock).not.toHaveBeenCalled()
      expect(deleteSpy).toHaveBeenCalledOnce()
    })

    it('verifies under the lock on commit failure and keeps committed bytes on post-commit error', async () => {
      const deleteSpy = vi.spyOn(ObjectAdminDelete, 'send').mockResolvedValue(undefined)
      const commitError = new Error('Connection terminated unexpectedly')
      const onCommit = createUploadHarness({ commitError, committedRow: { id: 'obj-1' } })

      await expect(run(onCommit)).rejects.toBe(commitError)
      expect(onCommit.superUserDb.withTransaction).toHaveBeenCalledTimes(2)
      expect(onCommit.superUserDb.withTransaction).toHaveBeenNthCalledWith(
        2,
        expect.any(Function),
        { isolation: 'read committed' }
      )
      expect(onCommit.cleanupLookupTx.waitObjectLock).toHaveBeenCalledWith(
        'bucket',
        key,
        undefined,
        { timeout: 5000 }
      )
      expect(onCommit.cleanupLookupTx.findObject).toHaveBeenCalledOnce()
      expect(deleteSpy).not.toHaveBeenCalled()

      const notifyError = new Error('queue unavailable')
      vi.spyOn(event, 'notify').mockRejectedValueOnce(notifyError)
      const postCommit = createUploadHarness()

      await expect(run(postCommit)).rejects.toBe(notifyError)
      expect(postCommit.superUserDb.withTransaction).toHaveBeenCalledTimes(1)
      expect(postCommit.cleanupLookupTx.waitObjectLock).not.toHaveBeenCalled()
      expect(deleteSpy).not.toHaveBeenCalled()
    })
  })
})
