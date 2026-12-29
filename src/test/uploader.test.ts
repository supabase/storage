import { randomUUID } from 'node:crypto'
import { buffer } from 'node:stream/consumers'
import { once } from 'events'
import { type FastifyInstance, FastifyRequest } from 'fastify'
import FormData from 'form-data'
import { PassThrough, Readable } from 'stream'
import buildApp from '../app'
import { getConfig } from '../config'
import { PgTransaction } from '../internal/database'
import { ERRORS, ErrorCode, isStorageError, StorageBackendError } from '../internal/errors'
import { hashStringToInt } from '../internal/hashing'
import { logger, logSchema } from '../internal/monitoring'
import * as monitoringMetrics from '../internal/monitoring/metrics'
import { withOptionalVersion } from '../storage/backend'
import { replacedContent, StoragePgDB } from '../storage/database'
import { ObjectAdminDelete, ObjectCreatedPostEvent, ObjectCreatedPutEvent } from '../storage/events'
import { TenantLocation } from '../storage/locator'
import { createUploadBodyProxy, fileUploadFromRequest, Uploader } from '../storage/uploader'
import { spyOnSend } from './common'
import { useStorage } from './utils/storage'

type UploaderBackend = ConstructorParameters<typeof Uploader>[0]
type UploaderDatabase = ConstructorParameters<typeof Uploader>[1]
type CompleteUploadResult = Awaited<ReturnType<Uploader['completeUpload']>>

function createUploader(
  backend: Partial<UploaderBackend> & Pick<UploaderBackend, 'uploadObject'>,
  db: Partial<UploaderDatabase> &
    Pick<UploaderDatabase, 'tenantId' | 'reqId' | 'tenant' | 'testPermission'>
) {
  return new Uploader(
    backend as UploaderBackend,
    db as UploaderDatabase,
    new TenantLocation('test-bucket')
  )
}

function createUploaderDb(overrides: Partial<UploaderDatabase> = {}) {
  const db = {
    tenantId: 'stub-tenant',
    reqId: 'req-1',
    sbReqId: 'sb-req-1',
    tenant: () => ({ ref: 'stub-tenant', host: 'stub-tenant.local' }),
    testPermission: vi.fn(async () => undefined),
    hasMigration: vi.fn().mockResolvedValue(false),
    ...overrides,
  } as Partial<UploaderDatabase> &
    Pick<UploaderDatabase, 'tenantId' | 'reqId' | 'tenant' | 'testPermission'>

  return db
}

function createCompleteUploadDb(
  transactionDb: Partial<UploaderDatabase>,
  overrides: Partial<UploaderDatabase> = {},
  committedVersionLookup: { findObject?: ReturnType<typeof vi.fn> } = {}
) {
  const permissionDb = {
    createObject: vi.fn().mockResolvedValue(undefined),
    upsertObject: vi.fn().mockResolvedValue(undefined),
  }
  const lookupDb = {
    waitObjectLock: vi.fn().mockResolvedValue(true),
    findObject: vi.fn().mockResolvedValue(undefined),
    ...committedVersionLookup,
  }
  // The caller probe reuses the superuser transaction. The committed-version
  // lookup opens a separate superuser transaction after the write fails.
  let transactionCalls = 0
  const superUserDb = {
    withTransaction: vi.fn(async (fn: (db: unknown) => unknown) => {
      transactionCalls += 1
      return fn(transactionCalls === 1 ? { ...transactionDb, asCaller: () => db } : lookupDb)
    }),
  }
  const db = createUploaderDb({
    connection: { setAbortSignal: vi.fn() } as never,
    asSuperUser: vi.fn().mockReturnValue(superUserDb) as never,
    withTransaction: vi.fn(() => {
      throw new Error('Completion must reuse the superuser transaction')
    }),
    testPermission: vi.fn(async (fn) => fn(permissionDb as never)),
    ...overrides,
  })

  return { db, permissionDb, superUserDb }
}

describe('fileUploadFromRequest', () => {
  const expectNoRawListeners = (raw: Readable) => {
    expect(raw.listenerCount('aborted')).toBe(0)
    expect(raw.listenerCount('close')).toBe(0)
    expect(raw.listenerCount('end')).toBe(0)
    expect(raw.listenerCount('error')).toBe(0)
  }
  test('keeps multipart/form-data file size undefined even when the request content-length exceeds 5GB', async () => {
    const file = Readable.from(['payload']) as Readable & { truncated: boolean }
    file.truncated = false

    const requestParts = vi.fn(() =>
      (async function* () {
        yield {
          type: 'file',
          fieldname: 'file',
          file,
          fields: {
            cacheControl: { type: 'field', value: '3600' },
            contentType: { type: 'field', value: 'image/png' },
            metadata: { type: 'field', value: '{"source":"multipart"}' },
          },
          mimetype: 'application/octet-stream',
        }
      })()
    )

    const upload = await fileUploadFromRequest(
      {
        headers: {
          'content-type': 'multipart/form-data; boundary=abc123',
          'content-length': String(5 * 1024 * 1024 * 1024 + 512),
        },
        parts: requestParts,
        tenantId: 'stub-tenant',
      } as unknown as FastifyRequest,
      {
        objectName: 'test.txt',
        fileSizeLimit: 150,
      }
    )

    expect(requestParts).toHaveBeenCalledWith({ limits: { fileSize: 150 } })
    expect(upload.body).toBe(file)
    expect(upload.contentLength).toBeUndefined()
    expect(upload.declaredContentLength).toBe(5 * 1024 * 1024 * 1024 + 512)
    expect(upload.minContentLength).toBe(
      5 * 1024 * 1024 * 1024 + 512 - 8 * 1024 - Buffer.byteLength('{"source":"multipart"}', 'utf8')
    )
    expect(upload.mimeType).toBe('image/png')
    expect(upload.cacheControl).toBe('max-age=3600')
    expect(upload.userMetadata).toEqual({ source: 'multipart' })
    expect(upload.isTruncated()).toBe(false)

    file.truncated = true
    expect(upload.isTruncated()).toBe(true)
  })

  test('prefers x-amz-decoded-content-length for aws-chunked truncation checks', async () => {
    const upload = await fileUploadFromRequest(
      {
        headers: {
          'content-type': 'application/octet-stream',
          'content-length': '177',
          'x-amz-decoded-content-length': '123',
        },
        raw: Readable.from(['payload']),
        streamingSignatureV4: {} as FastifyRequest['streamingSignatureV4'],
        tenantId: 'stub-tenant',
      } as unknown as FastifyRequest,
      {
        objectName: 'test.txt',
        fileSizeLimit: 150,
      }
    )

    expect(upload.contentLength).toBeUndefined()
    expect(upload.declaredContentLength).toBe(123)
    expect(upload.minContentLength).toBeUndefined()
    expect(upload.isTruncated()).toBe(false)
  })

  test('ignores x-amz-decoded-content-length outside aws-chunked S3 uploads and rejects oversized bodies', async () => {
    try {
      await fileUploadFromRequest(
        {
          headers: {
            'content-type': 'application/octet-stream',
            'content-length': '177',
            'x-amz-decoded-content-length': '123',
          },
          raw: Readable.from(['payload']),
          tenantId: 'stub-tenant',
        } as unknown as FastifyRequest,
        {
          objectName: 'test.txt',
          fileSizeLimit: 150,
        }
      )
      throw new Error('Expected fileUploadFromRequest to throw')
    } catch (error) {
      expect(isStorageError(ErrorCode.EntityTooLarge, error)).toBe(true)
    }
  })

  describe('unknown-size binary uploads', () => {
    const readAll = async (stream: Readable) => {
      let total = 0
      for await (const chunk of stream) {
        total += chunk.length
      }
      return total
    }

    const uploadWithoutContentLength = (chunks: Buffer[]) =>
      fileUploadFromRequest(
        {
          headers: { 'content-type': 'application/octet-stream' },
          raw: Readable.from(chunks),
          tenantId: 'stub-tenant',
        } as unknown as FastifyRequest,
        { objectName: 'test.txt', fileSizeLimit: 150, bodyProxy: 'limit' }
      )

    test('errors the body stream once the streamed bytes exceed the limit', async () => {
      const upload = await uploadWithoutContentLength([Buffer.alloc(100), Buffer.alloc(51)])

      await expect(readAll(upload.body)).rejects.toSatisfy((error) =>
        isStorageError(ErrorCode.EntityTooLarge, error)
      )
    })

    test('does not count streamed bytes unless bodyProxy is limit', async () => {
      const upload = await fileUploadFromRequest(
        {
          headers: { 'content-type': 'application/octet-stream' },
          raw: Readable.from([Buffer.alloc(200)]),
          tenantId: 'stub-tenant',
        } as unknown as FastifyRequest,
        { objectName: 'test.txt', fileSizeLimit: 150 }
      )

      await expect(readAll(upload.body)).resolves.toBe(200)
    })

    test('allows a streamed body that is exactly the limit', async () => {
      const upload = await uploadWithoutContentLength([Buffer.alloc(100), Buffer.alloc(50)])

      await expect(readAll(upload.body)).resolves.toBe(150)
    })
  })

  test('rejects known-size binary uploads that already exceed the size limit', async () => {
    const raw = new PassThrough()

    try {
      await fileUploadFromRequest(
        {
          headers: {
            'content-type': 'application/octet-stream',
            'content-length': '177',
          },
          raw,
          tenantId: 'stub-tenant',
        } as unknown as FastifyRequest,
        {
          objectName: 'test.txt',
          fileSizeLimit: 150,
        }
      )
      throw new Error('Expected fileUploadFromRequest to throw')
    } catch (error) {
      expect(isStorageError(ErrorCode.EntityTooLarge, error)).toBe(true)
      expectNoRawListeners(raw)
      expect(raw.readableFlowing).not.toBe(true)
    }
  })

  test('wraps binary request bodies so downstream stream failures do not destroy the raw request', async () => {
    const raw = new PassThrough()
    const upload = await fileUploadFromRequest(
      {
        headers: {
          'content-type': 'application/octet-stream',
          'content-length': '7',
        },
        raw,
        tenantId: 'stub-tenant',
      } as unknown as FastifyRequest,
      {
        objectName: 'test.txt',
        fileSizeLimit: 150,
      }
    )

    expect(upload.body).not.toBe(raw)
    expect(upload.contentLength).toBeUndefined()
    expect(upload.declaredContentLength).toBe(7)

    const proxyError = once(upload.body, 'error')
    upload.body.destroy(new Error('downstream failed'))

    const [error] = await proxyError
    expect((error as Error).message).toBe('downstream failed')
    expect(raw.destroyed).toBe(false)
  })

  test('cleans up raw request listeners after a successful proxied upload stream completes', async () => {
    const raw = new PassThrough()
    const upload = await fileUploadFromRequest(
      {
        headers: {
          'content-type': 'application/octet-stream',
          'content-length': '7',
        },
        raw,
        tenantId: 'stub-tenant',
      } as unknown as FastifyRequest,
      {
        objectName: 'test.txt',
        fileSizeLimit: 150,
      }
    )

    const proxyClosed = once(upload.body, 'close')
    upload.body.resume()
    raw.end('payload')
    await proxyClosed

    expectNoRawListeners(raw)
  })

  test('propagates raw request stream errors to the upload body proxy', async () => {
    const raw = new PassThrough()
    const upload = await fileUploadFromRequest(
      {
        headers: {
          'content-type': 'application/octet-stream',
          'content-length': '7',
        },
        raw,
        tenantId: 'stub-tenant',
      } as unknown as FastifyRequest,
      {
        objectName: 'test.txt',
        fileSizeLimit: 150,
      }
    )

    const proxyError = once(upload.body, 'error')
    const requestError = new Error('request stream failed')
    raw.destroy(requestError)

    const [error] = await proxyError
    expect(error).toBe(requestError)
    expect(upload.body.destroyed).toBe(true)
  })

  test('destroys the upload body proxy when the raw request closes without EOF', async () => {
    const raw = new PassThrough()
    const upload = await fileUploadFromRequest(
      {
        headers: {
          'content-type': 'application/octet-stream',
          'content-length': '7',
        },
        raw,
        tenantId: 'stub-tenant',
      } as unknown as FastifyRequest,
      {
        objectName: 'test.txt',
        fileSizeLimit: 150,
      }
    )

    const proxyError = once(upload.body, 'error')
    raw.destroy()

    const [error] = await proxyError
    expect((error as Error).message).toBe('Request stream closed before upload could complete')
    expect(upload.body.destroyed).toBe(true)
  })

  test('rejects binary uploads when the raw request stream is already closed', async () => {
    const raw = new PassThrough()
    raw.destroy()

    try {
      await fileUploadFromRequest(
        {
          headers: {
            'content-type': 'application/octet-stream',
            'content-length': '7',
          },
          raw,
          tenantId: 'stub-tenant',
        } as unknown as FastifyRequest,
        {
          objectName: 'test.txt',
          fileSizeLimit: 150,
        }
      )
      throw new Error('Expected fileUploadFromRequest to throw')
    } catch (error) {
      expect(isStorageError(ErrorCode.InvalidRequest, error)).toBe(true)
      expect((error as Error).message).toBe('Request stream closed before upload could begin')
    }
  })

  test('returns raw request body unwrapped when bodyProxy is none', async () => {
    const raw = new PassThrough()
    const upload = await fileUploadFromRequest(
      {
        headers: {
          'content-type': 'application/octet-stream',
          'content-length': '7',
        },
        raw,
        tenantId: 'stub-tenant',
      } as unknown as FastifyRequest,
      {
        objectName: 'test.txt',
        fileSizeLimit: 150,
        bodyProxy: 'none',
      }
    )

    try {
      expect(upload.body).toBe(raw)
      expect(upload.declaredContentLength).toBe(7)
      expectNoRawListeners(raw)
      expect(raw.readableFlowing).not.toBe(true)
    } finally {
      raw.destroy()
    }
  })

  describe('createUploadBodyProxy', () => {
    test('streams data through a custom Transform and cleans up raw listeners', async () => {
      const raw = new PassThrough()
      const customTransform = new PassThrough()
      const originalDestroy = customTransform.destroy
      const proxy = createUploadBodyProxy(raw as unknown as FastifyRequest['raw'], customTransform)

      try {
        expect(proxy).toBe(customTransform)
        expect(proxy.destroy).toBe(originalDestroy)
        const payload = Buffer.from('proxied payload')
        raw.end(payload)
        expect(await buffer(proxy)).toEqual(payload)
        expectNoRawListeners(raw)
      } finally {
        raw.destroy()
      }
    })

    test('isolates raw on downstream failure and cleans up listeners', async () => {
      const raw = new PassThrough()
      const customTransform = new PassThrough()
      const proxy = createUploadBodyProxy(raw as unknown as FastifyRequest['raw'], customTransform)

      try {
        const proxyError = once(proxy, 'error')
        proxy.destroy(new Error('downstream failed'))

        const [error] = await proxyError
        expect((error as Error).message).toBe('downstream failed')
        expect(raw.destroyed).toBe(false)
        expectNoRawListeners(raw)
      } finally {
        raw.destroy()
      }
    })

    test('propagates premature raw close to a custom Transform', async () => {
      const raw = new PassThrough()
      const customTransform = new PassThrough()
      const proxy = createUploadBodyProxy(raw as unknown as FastifyRequest['raw'], customTransform)

      try {
        const proxyError = once(proxy, 'error')
        raw.destroy()

        const [error] = await proxyError
        expect((error as Error).message).toBe('Request stream closed before upload could complete')
        expect(proxy.destroyed).toBe(true)
        expectNoRawListeners(raw)
      } finally {
        raw.destroy()
      }
    })
  })

  test('marks proxied upload failures to close the client connection after the response', async () => {
    const raw = new PassThrough()
    const file = await fileUploadFromRequest(
      {
        headers: {
          'content-type': 'application/octet-stream',
          'content-length': '7',
        },
        raw,
        tenantId: 'stub-tenant',
      } as unknown as FastifyRequest,
      {
        objectName: 'test.txt',
        fileSizeLimit: 150,
      }
    )

    spyOnSend(ObjectAdminDelete).mockResolvedValue(undefined)

    const uploader = createUploader(
      {
        uploadObject: vi.fn(async (_bucket, _key, _version, body: Readable) => {
          body.destroy(new Error('stream pipeline failed'))
          throw StorageBackendError.fromError(new Error('socket hang up'))
        }),
      },
      {
        tenantId: 'stub-tenant',
        reqId: 'req-1',
        tenant: () => ({ ref: 'stub-tenant', host: 'stub-tenant.local' }),
        testPermission: vi.fn().mockResolvedValue(undefined),
        hasMigration: vi.fn().mockResolvedValue(false),
      }
    )

    try {
      await uploader.upload({
        bucketId: 'bucket',
        objectName: 'test.txt',
        file,
        uploadType: 'standard',
      })
      throw new Error('Expected upload to throw')
    } catch (error) {
      expect(error).toBeInstanceOf(StorageBackendError)
      expect((error as StorageBackendError).shouldCloseConnection()).toBe(true)
      expect((error as StorageBackendError).message).toBe('socket hang up')
    }
  })

  test('keeps declared request size for permission checks but omits backend size for request-backed uploads', async () => {
    const capturedWrites: Array<{ metadata?: { contentLength?: number } }> = []
    const backend = {
      uploadObject: vi.fn().mockResolvedValue({
        httpStatusCode: 200,
        cacheControl: 'no-cache',
        eTag: '"etag"',
        mimetype: 'text/plain',
        contentLength: 7,
        lastModified: new Date(),
        size: 7,
        contentRange: undefined,
      }),
    }
    const uploader = createUploader(backend, {
      tenantId: 'stub-tenant',
      reqId: 'req-1',
      tenant: () => ({ ref: 'stub-tenant', host: 'stub-tenant.local' }),
      hasMigration: vi.fn().mockResolvedValue(false),
      testPermission: vi.fn(async (fn) =>
        fn({
          createObject: vi.fn(async (payload: { metadata?: { contentLength?: number } }) => {
            capturedWrites.push(payload)
          }),
          upsertObject: vi.fn(async (payload: { metadata?: { contentLength?: number } }) => {
            capturedWrites.push(payload)
          }),
        })
      ),
    })
    vi.spyOn(uploader, 'completeUpload').mockResolvedValue({
      metadata: { eTag: '"etag"' },
      obj: { id: 'obj-id' },
    } as CompleteUploadResult)

    await uploader.upload({
      bucketId: 'bucket',
      objectName: 'test.txt',
      uploadType: 'standard',
      file: {
        body: Readable.from(['payload']),
        mimeType: 'text/plain',
        cacheControl: 'no-cache',
        declaredContentLength: 7,
        isTruncated: () => false,
      },
    })

    expect(capturedWrites[0]?.metadata?.contentLength).toBe(7)
    expect(backend.uploadObject).toHaveBeenCalledTimes(1)
    expect(backend.uploadObject.mock.calls[0][7]).toBeUndefined()
  })
})

describe('completeUpload replays', () => {
  const objectMetadata = {
    eTag: 'etag',
    mimetype: 'text/plain',
    cacheControl: 'no-cache',
    lastModified: new Date(),
    contentLength: 1,
    httpStatusCode: 200,
    size: 1,
  }
  const request = {
    version: 'version-1',
    bucketId: 'bucket',
    objectName: 'test.txt',
    owner: undefined,
    objectMetadata,
    uploadType: 'resumable' as const,
    isUpsert: false,
    userMetadata: undefined,
  }

  afterEach(() => vi.restoreAllMocks())

  test('treats a repeated completion of the committed version as already done', async () => {
    const deleteSpy = spyOnSend(ObjectAdminDelete).mockResolvedValue(undefined)
    const sendWebhookSpy = vi
      .spyOn(ObjectCreatedPostEvent, 'sendWebhook')
      .mockResolvedValue(undefined)
    const transactionDb = {
      waitObjectLock: vi.fn().mockResolvedValue(undefined),
      findObject: vi.fn().mockResolvedValue({
        id: 'object-id',
        version: 'version-1',
        is_delete_marker: false,
        is_versioned: true,
      }),
      upsertObject: vi.fn(),
    }
    const { db } = createCompleteUploadDb(transactionDb)
    const uploader = createUploader({ uploadObject: vi.fn() }, db)

    await expect(uploader.completeUpload(request)).resolves.toMatchObject({
      obj: { id: 'object-id', version: 'version-1' },
      isNew: false,
    })
    expect(transactionDb.upsertObject).not.toHaveBeenCalled()
    expect(sendWebhookSpy).not.toHaveBeenCalled()
    expect(deleteSpy).not.toHaveBeenCalled()
  })

  test('keeps the content of an already committed version when the completion fails', async () => {
    const deleteSpy = spyOnSend(ObjectAdminDelete).mockResolvedValue(undefined)
    const committedLookup = vi.fn().mockResolvedValue({ id: 'object-id' })
    const { db } = createCompleteUploadDb(
      { waitObjectLock: vi.fn().mockRejectedValue(new Error('lock timeout')) },
      {},
      { findObject: committedLookup }
    )
    const uploader = createUploader({ uploadObject: vi.fn() }, db)

    await expect(uploader.completeUpload(request)).rejects.toThrow('lock timeout')
    expect(committedLookup).toHaveBeenCalledWith(
      'bucket',
      'test.txt',
      'id',
      { dontErrorOnEmpty: true },
      'version-1'
    )
    expect(deleteSpy).not.toHaveBeenCalled()
  })

  test('removes the content of a version that never committed when the completion fails', async () => {
    const deleteSpy = spyOnSend(ObjectAdminDelete).mockResolvedValue(undefined)
    const { db } = createCompleteUploadDb(
      { waitObjectLock: vi.fn().mockRejectedValue(new Error('lock timeout')) },
      {},
      { findObject: vi.fn().mockResolvedValue(undefined) }
    )
    const uploader = createUploader({ uploadObject: vi.fn() }, db)

    await expect(uploader.completeUpload(request)).rejects.toThrow('lock timeout')
    expect(deleteSpy).toHaveBeenCalledOnce()
    expect(deleteSpy).toHaveBeenCalledWith(
      expect.objectContaining({ bucketId: 'bucket', name: 'test.txt', version: 'version-1' })
    )
  })

  test('keeps the content when it cannot tell whether the version committed', async () => {
    const deleteSpy = spyOnSend(ObjectAdminDelete).mockResolvedValue(undefined)
    const { db } = createCompleteUploadDb(
      { waitObjectLock: vi.fn().mockRejectedValue(new Error('lock timeout')) },
      {},
      { findObject: vi.fn().mockRejectedValue(new Error('connection lost')) }
    )
    const uploader = createUploader({ uploadObject: vi.fn() }, db)

    await expect(uploader.completeUpload(request)).rejects.toThrow('lock timeout')
    expect(deleteSpy).not.toHaveBeenCalled()
  })

  test('surfaces the completion error when removing the uncommitted content also fails', async () => {
    const cleanupError = new Error('Backend did not confirm deletion of 2 of 2 keys')
    const deleteSpy = spyOnSend(ObjectAdminDelete).mockRejectedValue(cleanupError)
    const logSpy = vi.spyOn(logSchema, 'error').mockImplementation(() => undefined)
    const { db } = createCompleteUploadDb(
      { waitObjectLock: vi.fn().mockRejectedValue(new Error('lock timeout')) },
      {},
      { findObject: vi.fn().mockResolvedValue(undefined) }
    )
    const uploader = createUploader({ uploadObject: vi.fn() }, db)

    await expect(uploader.completeUpload(request)).rejects.toThrow('lock timeout')
    expect(deleteSpy).toHaveBeenCalledOnce()
    expect(logSpy).toHaveBeenCalledWith(
      logger,
      'Failed to queue uncommitted object bytes for deletion',
      expect.objectContaining({
        type: 'event',
        error: cleanupError,
        project: 'stub-tenant',
        reqId: 'req-1',
        sbReqId: 'sb-req-1',
      })
    )
  })
})

describe('upload cleanup failures', () => {
  afterEach(() => vi.restoreAllMocks())

  test('surfaces the backend upload error when removing the partial content also fails', async () => {
    // e.g. a key the backend rejects as too long: deleting it is rejected too
    const uploadError = StorageBackendError.fromError(new Error('Your key is too long.'))
    const cleanupError = new Error('Backend did not confirm deletion of 2 of 2 keys')
    const deleteSpy = spyOnSend(ObjectAdminDelete).mockRejectedValue(cleanupError)
    const logSpy = vi.spyOn(logSchema, 'error').mockImplementation(() => undefined)
    const uploader = createUploader(
      { uploadObject: vi.fn().mockRejectedValue(uploadError) },
      createUploaderDb()
    )

    await expect(
      uploader.upload({
        bucketId: 'bucket',
        objectName: 'test.txt',
        uploadType: 'standard',
        file: {
          body: Readable.from(['payload']),
          mimeType: 'text/plain',
          cacheControl: 'no-cache',
          isTruncated: () => false,
        },
      })
    ).rejects.toBe(uploadError)
    expect(deleteSpy).toHaveBeenCalledOnce()
    expect(logSpy).toHaveBeenCalledWith(
      logger,
      'Failed to queue uncommitted object bytes for deletion',
      expect.objectContaining({
        type: 'event',
        error: cleanupError,
        project: 'stub-tenant',
        reqId: 'req-1',
        sbReqId: 'sb-req-1',
      })
    )
  })
})

describe('Uploader metrics', () => {
  function createNonUpsertPermissionCheck({
    currentRow,
    insertProbe = Promise.resolve(undefined),
    hasVersioning = true,
  }: {
    currentRow?: { is_delete_marker: boolean }
    insertProbe?: Promise<unknown>
    hasVersioning?: boolean
  }) {
    insertProbe.catch(() => {})
    const findObject = vi.fn().mockResolvedValue(currentRow)
    const createObject = vi.fn(() => insertProbe)
    const upsertObject = vi.fn().mockResolvedValue(undefined)
    const db = createUploaderDb({
      hasMigration: vi.fn().mockResolvedValue(hasVersioning),
      asSuperUser: vi.fn().mockReturnValue({ findObject }),
      testPermission: vi.fn(async (fn) => fn({ createObject, upsertObject } as never)),
    })
    const uploader = createUploader({ uploadObject: vi.fn() }, db)
    const canUpload = () =>
      uploader.canUpload({
        bucketId: 'bucket',
        objectName: 'object.txt',
        owner: undefined,
        isUpsert: false,
        userMetadata: undefined,
        metadata: undefined,
      })

    return { canUpload, findObject, createObject, upsertObject }
  }

  test('non-upsert permission checks run only the insert probe for a new key', async () => {
    const { canUpload, findObject, createObject, upsertObject } = createNonUpsertPermissionCheck({})

    await expect(canUpload()).resolves.toBeUndefined()

    expect(createObject).toHaveBeenCalledTimes(1)
    expect(findObject).not.toHaveBeenCalled()
    expect(upsertObject).not.toHaveBeenCalled()
  })

  test('non-upsert permission checks use the real versioned write for a current delete marker', async () => {
    const { canUpload, findObject, upsertObject } = createNonUpsertPermissionCheck({
      currentRow: { is_delete_marker: true },
      insertProbe: Promise.reject(ERRORS.KeyAlreadyExists('object.txt')),
    })

    await expect(canUpload()).resolves.toBeUndefined()

    expect(findObject).toHaveBeenCalledTimes(1)
    expect(upsertObject).toHaveBeenCalledWith(
      expect.objectContaining({ bucket_id: 'bucket', name: 'object.txt' }),
      { currentVersion: true }
    )
  })

  test.each([
    { name: 'a live current row', currentRow: { is_delete_marker: false }, hasVersioning: true },
    { name: 'no versioning', currentRow: undefined, hasVersioning: false },
  ])('non-upsert permission checks keep KeyAlreadyExists with $name', async (setup) => {
    const { canUpload, upsertObject } = createNonUpsertPermissionCheck({
      ...setup,
      insertProbe: Promise.reject(ERRORS.KeyAlreadyExists('object.txt')),
    })

    await expect(canUpload()).rejects.toMatchObject({ code: ErrorCode.KeyAlreadyExists })
    expect(upsertObject).not.toHaveBeenCalled()
  })

  test('non-upsert permission checks do not look up the row after a policy rejection', async () => {
    const { canUpload, findObject, upsertObject } = createNonUpsertPermissionCheck({
      insertProbe: Promise.reject(ERRORS.AccessDenied('upload')),
    })

    await expect(canUpload()).rejects.toMatchObject({ code: ErrorCode.AccessDenied })

    expect(findObject).not.toHaveBeenCalled()
    expect(upsertObject).not.toHaveBeenCalled()
  })

  test('prepareUpload records upload start attributes without tenant id labels', async () => {
    const recordSpy = vi.spyOn(monitoringMetrics, 'recordUploadStarted')
    const uploader = createUploader(
      {
        uploadObject: vi.fn(),
      },
      createUploaderDb()
    )

    await uploader.prepareUpload({
      bucketId: 'bucket',
      objectName: 'test.txt',
      owner: undefined,
      isUpsert: false,
      userMetadata: undefined,
      metadata: undefined,
      uploadType: 'standard',
    })

    expect(recordSpy).toHaveBeenCalledWith('standard')
  })

  test('completeUpload records upload success attributes without tenant id labels', async () => {
    const recordSpy = vi.spyOn(monitoringMetrics, 'recordUploadSuccess')
    vi.spyOn(ObjectCreatedPostEvent, 'sendWebhook').mockResolvedValue(undefined)
    const transactionDb = {
      waitObjectLock: vi.fn().mockResolvedValue(undefined),
      findObject: vi.fn().mockResolvedValue(undefined),
      upsertObject: vi.fn().mockResolvedValue({ id: 'object-id' }),
    }
    const { db } = createCompleteUploadDb(transactionDb)
    const uploader = createUploader(
      {
        uploadObject: vi.fn(),
      },
      db
    )

    await uploader.completeUpload({
      version: 'version-1',
      bucketId: 'bucket',
      objectName: 'test.txt',
      owner: undefined,
      objectMetadata: {
        eTag: '"etag"',
        mimetype: 'text/plain',
        cacheControl: 'max-age=3600',
        lastModified: new Date(),
        contentLength: 7,
        httpStatusCode: 200,
        size: 7,
      },
      uploadType: 'standard',
      isUpsert: false,
      userMetadata: undefined,
    })

    expect(recordSpy).toHaveBeenCalledWith('standard')
  })
})

describe('Upload completion conflicts', () => {
  const store = useStorage()
  const { serviceKeyAsync, storageS3Bucket, storageBackendType, tenantId } = getConfig()
  const objectName = 'same.txt'
  const contents = ['first upload', 'second upload']
  let app: FastifyInstance
  let bucketId: string
  let versions: string[]
  let authorization: string

  beforeEach(async () => {
    bucketId = `upload-race-${randomUUID()}`
    versions = []
    authorization = `Bearer ${await serviceKeyAsync}`
    await store.database.createBucket({ id: bucketId, name: bucketId, public: false })
    vi.spyOn(ObjectCreatedPostEvent, 'sendWebhook').mockResolvedValue(undefined)
    vi.spyOn(ObjectCreatedPutEvent, 'sendWebhook').mockResolvedValue(undefined)
    // ObjectAdminDelete runs inline: the sync queue installed by vitest-setup.
    app = buildApp()
    await app.ready()
  })

  afterEach(async () => {
    await app.close()
    await store.database.deleteObjects(bucketId, [objectName], 'name')
    await store.database.deleteBucket(bucketId)
    const key = store.storage.location.getKeyLocation({ tenantId, bucketId, objectName })
    if (versions.length > 0) {
      await store.adapter.deleteObjects(
        storageS3Bucket,
        versions.map((version) => withOptionalVersion(key, version))
      )
    }
  })

  describe.each(['binary', 'multipart'])('%s POST uploads', (format) => {
    test.each([
      { upsert: 'false', statuses: [200, 400] },
      { upsert: undefined, statuses: [200, 400] },
      { upsert: 'true', statuses: [200, 200] },
    ])('resolves concurrent uploads with x-upsert=$upsert', async ({ upsert, statuses }) => {
      const release = Promise.withResolvers<void>()
      const completeUpload = Uploader.prototype.completeUpload
      vi.spyOn(Uploader.prototype, 'completeUpload').mockImplementation(async function (
        this: Uploader,
        options
      ) {
        versions.push(options.version)
        await release.promise // permissions and byte uploads
        return completeUpload.call(this, options)
      })
      const deleteSpy = spyOnSend(ObjectAdminDelete)

      const upload = (content: string, request: number) => {
        const metadata = JSON.stringify({ request })
        const headers = {
          authorization,
          ...(upsert === undefined ? {} : { 'x-upsert': upsert }),
        }
        if (format === 'multipart') {
          const form = new FormData()
          form.append('metadata', metadata)
          form.append('file', Buffer.from(content), {
            filename: objectName,
            contentType: 'text/plain',
          })
          return app.inject({
            method: 'POST',
            url: `/object/${bucketId}/${objectName}`,
            headers: { ...headers, ...form.getHeaders() },
            payload: form,
          })
        }
        return app.inject({
          method: 'POST',
          url: `/object/${bucketId}/${objectName}`,
          headers: {
            ...headers,
            'content-type': 'text/plain',
            'x-metadata': Buffer.from(metadata).toString('base64'),
          },
          payload: content,
        })
      }
      const responsesPromise = Promise.all(contents.map(upload))

      try {
        await vi.waitFor(() => expect(versions).toHaveLength(2), { timeout: 5000 })
        release.resolve()
        const responses = await responsesPromise
        expect(responses.map((response) => response.statusCode).sort()).toEqual(statuses)

        const current = await store.database.findObject(
          bucketId,
          objectName,
          'id, version, user_metadata'
        )
        const winner = current.user_metadata?.request
        if (winner !== 0 && winner !== 1) throw new Error('Missing winning request metadata')
        expect(responses[winner].statusCode).toBe(200)

        if (upsert !== 'true') {
          const sequentialDuplicate = await upload(contents[1 - winner], 1 - winner)
          expect(sequentialDuplicate.statusCode).toBe(400)
          expect(sequentialDuplicate.json()).toEqual({
            statusCode: '409',
            code: ErrorCode.KeyAlreadyExists,
            error: 'Duplicate',
            message: 'The resource already exists',
          })
          expect(responses[1 - winner].json()).toEqual(sequentialDuplicate.json())
        }

        const discardedVersion = versions.find((version) => version !== current.version)
        expect(discardedVersion).toBeDefined()
        expect(deleteSpy).toHaveBeenCalledExactlyOnceWith(
          expect.objectContaining({ bucketId, name: objectName, version: discardedVersion })
        )
        const key = store.storage.location.getKeyLocation({ tenantId, bucketId, objectName })
        await expect(
          store.adapter.headObject(storageS3Bucket, key, discardedVersion)
        ).rejects.toMatchObject(
          storageBackendType === 'file' ? { code: 'ENOENT' } : { httpStatusCode: 404 }
        )

        const download = await app.inject({
          method: 'GET',
          url: `/object/${bucketId}/${objectName}`,
          headers: { authorization },
        })
        expect(download.statusCode).toBe(200)
        expect(download.body).toBe(contents[winner])
      } finally {
        release.resolve()
        await responsesPromise
      }
    })
  })

  test('allows a non-upsert completion retry of the current upload version', async () => {
    const deleteSpy = spyOnSend(ObjectAdminDelete)
    const uploaded = await store.uploader.upload({
      bucketId,
      objectName,
      isUpsert: false,
      uploadType: 'resumable',
      file: {
        body: Readable.from([contents[0]]),
        mimeType: 'text/plain',
        cacheControl: 'no-cache',
        isTruncated: () => false,
      },
    })
    const version = uploaded.obj.version
    expect(version).toBeTypeOf('string')
    if (!version) throw new Error('Missing uploaded version')
    versions.push(version)

    const retried = await store.uploader.completeUpload({
      bucketId,
      objectName,
      version,
      isUpsert: false,
      uploadType: 'resumable',
      objectMetadata: uploaded.metadata,
    })
    expect(retried.obj.id).toBe(uploaded.obj.id)
    expect(retried.obj.version).toBe(version)
    expect(deleteSpy).not.toHaveBeenCalled()

    const download = await app.inject({
      method: 'GET',
      url: `/object/${bucketId}/${objectName}`,
      headers: { authorization },
    })
    expect(download.statusCode).toBe(200)
    expect(download.body).toBe(contents[0])
  })

  test('completeUpload allows a non-upsert upload over a current delete marker', async () => {
    const sendWebhookSpy = vi
      .spyOn(ObjectCreatedPostEvent, 'sendWebhook')
      .mockResolvedValue(undefined)
    const transactionDb = {
      waitObjectLock: vi.fn().mockResolvedValue(undefined),
      findObject: vi.fn().mockResolvedValue({
        id: 'marker-id',
        version: 'marker-version',
        is_delete_marker: true,
        is_versioned: true,
      }),
      upsertObject: vi.fn().mockResolvedValue({ id: 'new-object-id', is_versioned: true }),
    }
    const { db } = createCompleteUploadDb(transactionDb)
    const uploader = createUploader({ uploadObject: vi.fn() }, db)

    try {
      await expect(
        uploader.completeUpload({
          version: 'new-version',
          bucketId: 'bucket',
          objectName: 'deleted.txt',
          owner: undefined,
          objectMetadata: {
            eTag: 'etag',
            mimetype: 'text/plain',
            cacheControl: 'no-cache',
            lastModified: new Date(),
            contentLength: 1,
            httpStatusCode: 200,
            size: 1,
          },
          uploadType: 'standard',
          isUpsert: false,
          userMetadata: undefined,
        })
      ).resolves.toMatchObject({ obj: { id: 'new-object-id' } })
      expect(transactionDb.upsertObject).toHaveBeenCalledOnce()
    } finally {
      sendWebhookSpy.mockRestore()
    }
  })

  test('completeUpload checks final caller permissions within the superuser transaction', async () => {
    const sendWebhookSpy = vi
      .spyOn(ObjectCreatedPostEvent, 'sendWebhook')
      .mockResolvedValue(undefined)
    const transactionDb = {
      waitObjectLock: vi.fn().mockResolvedValue(undefined),
      findObject: vi.fn().mockResolvedValue(undefined),
      upsertObject: vi.fn().mockResolvedValue({ id: 'new-object-id' }),
    }
    const { db, permissionDb } = createCompleteUploadDb(transactionDb)
    const uploader = createUploader({ uploadObject: vi.fn() }, db)

    try {
      await uploader.completeUpload({
        version: 'new-version',
        bucketId: 'bucket',
        objectName: 'test.txt',
        owner: undefined,
        objectMetadata: {
          eTag: 'etag',
          mimetype: 'text/plain',
          cacheControl: 'no-cache',
          lastModified: new Date(),
          contentLength: 1,
          httpStatusCode: 200,
          size: 1,
        },
        uploadType: 'standard',
        isUpsert: false,
        userMetadata: undefined,
      })

      expect(db.withTransaction).not.toHaveBeenCalled()
      expect(db.testPermission).toHaveBeenCalledOnce()
      expect(permissionDb.createObject).toHaveBeenCalledWith(
        expect.objectContaining({
          bucket_id: 'bucket',
          name: 'test.txt',
          metadata: expect.objectContaining({ size: 1, contentLength: 1 }),
        })
      )
      expect(permissionDb.upsertObject).not.toHaveBeenCalled()
      expect(transactionDb.upsertObject).toHaveBeenCalledOnce()
    } finally {
      sendWebhookSpy.mockRestore()
    }
  })

  test.each([
    ['nothing replaced (fresh insert)', undefined, 0],
    [
      'a real-content row replaced in place (frees its bytes)',
      { id: 'old-object-id', version: 'old-version', isDeleteMarker: false },
      1,
    ],
    [
      'a null-version delete marker replaced (frees nothing, markers own no bytes)',
      { id: 'old-object-id', version: 'old-version', isDeleteMarker: true },
      0,
    ],
  ] as const)(
    'completeUpload backend cleanup follows %s write semantics',
    async (_mode, replaced, expectedDeletes) => {
      const deleteSpy = spyOnSend(ObjectAdminDelete).mockResolvedValue(undefined)
      const sendWebhookSpy = vi
        .spyOn(ObjectCreatedPostEvent, 'sendWebhook')
        .mockResolvedValue(undefined)
      const transactionDb = {
        waitObjectLock: vi.fn().mockResolvedValue(undefined),
        findBucketById: vi.fn().mockResolvedValue({ versioning_status: 'ENABLED' }),
        findObject: vi.fn().mockResolvedValue({
          id: 'old-object-id',
          version: 'old-version',
          metadata: {},
          is_delete_marker: false,
          is_versioned: true,
        }),
        // The write reports the row it replaced in place, if any.
        upsertObject: vi.fn().mockResolvedValue({
          id: 'new-object-id',
          version: 'new-version',
          is_versioned: true,
          replaced,
        }),
      }
      const { db } = createCompleteUploadDb(transactionDb, {
        hasMigration: vi.fn().mockResolvedValue(true),
      })
      const uploader = createUploader({ uploadObject: vi.fn() }, db)

      try {
        await uploader.completeUpload({
          version: 'new-version',
          bucketId: 'bucket',
          objectName: 'test.txt',
          owner: undefined,
          objectMetadata: {
            eTag: 'etag',
            mimetype: 'text/plain',
            cacheControl: 'no-cache',
            lastModified: new Date(),
            contentLength: 1,
            httpStatusCode: 200,
            size: 1,
          },
          uploadType: 'standard',
          isUpsert: true,
          userMetadata: undefined,
        })

        // Status lock before row locks, and the status is passed to the write.
        expect(transactionDb.findBucketById).toHaveBeenCalledWith('bucket', 'versioning_status', {
          forShare: true,
        })
        expect(transactionDb.upsertObject).toHaveBeenCalledWith(expect.anything(), {
          versioningStatus: 'ENABLED',
        })
        expect(deleteSpy).toHaveBeenCalledTimes(expectedDeletes)
        if (expectedDeletes > 0) {
          expect(deleteSpy).toHaveBeenCalledWith(
            expect.objectContaining({ version: 'old-version' })
          )
        }
      } finally {
        deleteSpy.mockRestore()
        sendWebhookSpy.mockRestore()
      }
    }
  )

  test.each([
    ['nothing replaced (archives the previous version, frees nothing)', undefined, 1, 1],
    [
      'a real-content row replaced in place (frees its bytes)',
      {
        id: 'old-object-id',
        version: 'old-version',
        isDeleteMarker: false,
        metadata: { size: 50 },
      },
      1 - 50,
      0,
    ],
    [
      'a null-version delete marker replaced (frees nothing, markers own no bytes)',
      { id: 'old-object-id', version: 'old-version', isDeleteMarker: true },
      1,
      1,
    ],
  ] as const)(
    'completeUpload reports bytesChanged and objectsChanged as the true delta when %s',
    async (_mode, replaced, expectedBytesChanged, expectedObjectsChanged) => {
      const deleteSpy = spyOnSend(ObjectAdminDelete).mockResolvedValue(undefined)
      const putSpy = vi.spyOn(ObjectCreatedPutEvent, 'sendWebhook').mockResolvedValue(undefined)
      const postSpy = vi.spyOn(ObjectCreatedPostEvent, 'sendWebhook').mockResolvedValue(undefined)
      const transactionDb = {
        waitObjectLock: vi.fn().mockResolvedValue(undefined),
        findBucketById: vi.fn().mockResolvedValue({ versioning_status: 'ENABLED' }),
        findObject: vi.fn().mockResolvedValue({
          id: 'old-object-id',
          version: 'old-version',
          metadata: {},
          is_delete_marker: false,
          is_versioned: true,
        }),
        upsertObject: vi.fn().mockResolvedValue({
          id: 'new-object-id',
          version: 'new-version',
          is_versioned: true,
          replaced,
        }),
      }
      const { db } = createCompleteUploadDb(transactionDb, {
        hasMigration: vi.fn().mockResolvedValue(true),
      })
      const uploader = createUploader({ uploadObject: vi.fn() }, db)

      try {
        await uploader.completeUpload({
          version: 'new-version',
          bucketId: 'bucket',
          objectName: 'test.txt',
          owner: undefined,
          objectMetadata: {
            eTag: 'etag',
            mimetype: 'text/plain',
            cacheControl: 'no-cache',
            lastModified: new Date(),
            contentLength: 1,
            httpStatusCode: 200,
            size: 1,
          },
          uploadType: 'standard',
          isUpsert: true,
          userMetadata: undefined,
        })

        expect(postSpy).not.toHaveBeenCalled()
        const expectedReplaced = replacedContent({ version: 'new-version', replaced } as never)
        expect(putSpy).toHaveBeenCalledWith(
          expect.objectContaining({
            bytesChanged: expectedBytesChanged,
            objectsChanged: expectedObjectsChanged,
            ...(expectedReplaced
              ? {
                  replacedObject: {
                    version: expectedReplaced.version,
                    metadata: expectedReplaced.metadata,
                  },
                }
              : {}),
          }),
          expect.any(Number)
        )
      } finally {
        deleteSpy.mockRestore()
        putSpy.mockRestore()
        postSpy.mockRestore()
      }
    }
  )

  test('completeUpload reports bytesChanged as the full new size when the replaced row is missing metadata', async () => {
    const deleteSpy = spyOnSend(ObjectAdminDelete).mockResolvedValue(undefined)
    const putSpy = vi.spyOn(ObjectCreatedPutEvent, 'sendWebhook').mockResolvedValue(undefined)
    const transactionDb = {
      waitObjectLock: vi.fn().mockResolvedValue(undefined),
      findBucketById: vi.fn().mockResolvedValue({ versioning_status: 'DISABLED' }),
      findObject: vi.fn().mockResolvedValue({
        id: 'old-object-id',
        version: 'old-version',
        metadata: null,
        is_delete_marker: false,
        is_versioned: false,
      }),
      upsertObject: vi.fn().mockResolvedValue({
        id: 'new-object-id',
        version: 'new-version',
        is_versioned: false,
        replaced: {
          id: 'old-object-id',
          version: 'old-version',
          isDeleteMarker: false,
          metadata: null,
        },
      }),
    }
    const { db } = createCompleteUploadDb(transactionDb, {
      hasMigration: vi.fn().mockResolvedValue(true),
    })
    const uploader = createUploader({ uploadObject: vi.fn() }, db)

    try {
      await uploader.completeUpload({
        version: 'new-version',
        bucketId: 'bucket',
        objectName: 'test.txt',
        owner: undefined,
        objectMetadata: {
          eTag: 'etag',
          mimetype: 'text/plain',
          cacheControl: 'no-cache',
          lastModified: new Date(),
          contentLength: 1,
          httpStatusCode: 200,
          size: 1,
        },
        uploadType: 'standard',
        isUpsert: true,
        userMetadata: undefined,
      })

      expect(putSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          bytesChanged: 1,
          // The replaced row still counts as an object even though it has no size
          objectsChanged: 0,
          replacedObject: { version: 'old-version', metadata: null },
        }),
        expect.any(Number)
      )
    } finally {
      deleteSpy.mockRestore()
      putSpy.mockRestore()
    }
  })

  test('completeUpload deletes the archived null-version content replaced while suspended', async () => {
    const deleteSpy = spyOnSend(ObjectAdminDelete).mockResolvedValue(undefined)
    const sendWebhookSpy = vi
      .spyOn(ObjectCreatedPutEvent, 'sendWebhook')
      .mockResolvedValue(undefined)
    const transactionDb = {
      waitObjectLock: vi.fn().mockResolvedValue(undefined),
      findBucketById: vi.fn().mockResolvedValue({ versioning_status: 'SUSPENDED' }),
      findObject: vi.fn().mockResolvedValue({
        id: 'enabled-current-id',
        version: 'enabled-current-version',
        is_delete_marker: false,
        is_versioned: true,
      }),
      // The archived null-version row was resurrected in place by the write.
      upsertObject: vi.fn().mockResolvedValue({
        id: 'null-version-id',
        version: 'new-version',
        is_versioned: false,
        replaced: {
          id: 'null-version-id',
          version: 'old-null-version',
          isDeleteMarker: false,
          metadata: { size: 30 },
        },
      }),
    }
    const { db } = createCompleteUploadDb(transactionDb, {
      hasMigration: vi.fn().mockResolvedValue(true),
    })
    const uploader = createUploader({ uploadObject: vi.fn() }, db)

    try {
      await uploader.completeUpload({
        version: 'new-version',
        bucketId: 'bucket',
        objectName: 'test.txt',
        owner: undefined,
        objectMetadata: {
          eTag: 'etag',
          mimetype: 'text/plain',
          cacheControl: 'no-cache',
          lastModified: new Date(),
          contentLength: 1,
          httpStatusCode: 200,
          size: 1,
        },
        uploadType: 'standard',
        isUpsert: true,
        userMetadata: undefined,
      })

      // A single locked read of the current row: the replaced row comes back
      // from the write itself.
      expect(transactionDb.findObject).toHaveBeenCalledTimes(1)
      expect(deleteSpy).toHaveBeenCalledWith(
        expect.objectContaining({ version: 'old-null-version' })
      )
      // bytesChanged nets the resurrected row's size against the new upload's,
      // and replacedObject exposes that row so the math is independently verifiable.
      expect(sendWebhookSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          bytesChanged: 1 - 30,
          objectsChanged: 0,
          replacedObject: { version: 'old-null-version', metadata: { size: 30 } },
        }),
        expect.any(Number)
      )
    } finally {
      deleteSpy.mockRestore()
      sendWebhookSpy.mockRestore()
    }
  })

  test('captures committedAt before the transaction promise resolves, not after', async () => {
    let now = 1_700_000_000_000
    const dateNowSpy = vi.spyOn(Date, 'now').mockImplementation(() => now++)

    const deleteSpy = vi.spyOn(ObjectAdminDelete, 'send').mockResolvedValue(undefined)
    const putSpy = vi.spyOn(ObjectCreatedPutEvent, 'sendWebhook').mockResolvedValue(undefined)
    const transactionDb = {
      waitObjectLock: vi.fn().mockResolvedValue(undefined),
      findBucketById: vi.fn().mockResolvedValue({ versioning_status: 'ENABLED' }),
      findObject: vi.fn().mockResolvedValue({
        id: 'old-object-id',
        version: 'old-version',
        metadata: {},
        is_delete_marker: false,
        is_versioned: true,
      }),
      upsertObject: vi.fn().mockResolvedValue({
        id: 'new-object-id',
        version: 'new-version',
        is_versioned: true,
      }),
    }
    const { db, superUserDb } = createCompleteUploadDb(transactionDb, {
      hasMigration: vi.fn().mockResolvedValue(true),
    })

    let competingWriteApplyTime: number | undefined
    const realWithTransaction = superUserDb.withTransaction.getMockImplementation()!
    superUserDb.withTransaction.mockImplementation(async (fn: (db: unknown) => unknown) => {
      const result = await realWithTransaction(fn)
      competingWriteApplyTime = Date.now()
      return result
    })
    const uploader = createUploader({ uploadObject: vi.fn() }, db)

    try {
      await uploader.completeUpload({
        version: 'new-version',
        bucketId: 'bucket',
        objectName: 'test.txt',
        owner: undefined,
        objectMetadata: {
          eTag: 'etag',
          mimetype: 'text/plain',
          cacheControl: 'no-cache',
          lastModified: new Date(),
          contentLength: 1,
          httpStatusCode: 200,
          size: 1,
        },
        uploadType: 'standard',
        isUpsert: true,
        userMetadata: undefined,
      })

      const [, appliedAt] = putSpy.mock.calls[0] as [unknown, number]
      expect(appliedAt).toBeLessThan(competingWriteApplyTime!)
    } finally {
      deleteSpy.mockRestore()
      putSpy.mockRestore()
      dateNowSpy.mockRestore()
    }
  })

  describe('commit-in-progress cleanup race', () => {
    const uploadText = (body: string, isUpsert: boolean) =>
      store.uploader.upload({
        bucketId,
        objectName,
        isUpsert,
        uploadType: 'standard',
        file: {
          body: Readable.from([body]),
          mimeType: 'text/plain',
          cacheControl: 'no-cache',
          isTruncated: () => false,
        },
      })

    async function runUpsertWithInFlightCommit({
      releaseOnCleanupLockWait,
    }: {
      releaseOnCleanupLockWait: boolean
    }) {
      const initial = await uploadText('v1-content', false)
      if (initial.obj.version) {
        versions.push(initial.obj.version)
      }

      const deleteSpy = spyOnSend(ObjectAdminDelete)
      const allowCommit = Promise.withResolvers<void>()
      const commitInterceptedReady = Promise.withResolvers<void>()
      let targetVersion: string | undefined
      let targetTx: PgTransaction | undefined
      let commitIntercepted = false
      let realCommit: Promise<void> | undefined

      const originalUpsert = StoragePgDB.prototype.upsertObject
      vi.spyOn(StoragePgDB.prototype, 'upsertObject').mockImplementation(async function (
        this: StoragePgDB,
        data,
        options
      ) {
        if (!options?.currentVersion && data.bucket_id === bucketId && data.name === objectName) {
          targetVersion = data.version ?? undefined
          if (targetVersion) {
            versions.push(targetVersion)
          }
        }
        return originalUpsert.call(this, data, options)
      })

      const originalQuery = PgTransaction.prototype.query
      vi.spyOn(PgTransaction.prototype, 'query').mockImplementation(function (
        this: PgTransaction,
        statement,
        options
      ) {
        if (
          targetVersion &&
          typeof statement !== 'string' &&
          statement.text.includes('INSERT INTO storage.objects') &&
          statement.values?.includes(targetVersion)
        ) {
          targetTx = this
        }
        return originalQuery.call(this, statement, options)
      })

      const originalCommit = PgTransaction.prototype.commit
      vi.spyOn(PgTransaction.prototype, 'commit').mockImplementation(async function (
        this: PgTransaction
      ) {
        if (this === targetTx && !commitIntercepted) {
          commitIntercepted = true
          this.rollback = async () => {}
          realCommit = allowCommit.promise.then(() => originalCommit.call(this))
          commitInterceptedReady.resolve()
          throw new Error('Connection terminated unexpectedly')
        }
        return originalCommit.call(this)
      })

      const uploadPromise = uploadText('v2-content', true)
      let uploadSettled = false
      const settled = uploadPromise
        .catch(() => undefined)
        .then(() => {
          uploadSettled = true
        })

      let waitedForLock = false
      try {
        if (releaseOnCleanupLockWait) {
          await commitInterceptedReady.promise
          const lockHash = hashStringToInt(`${bucketId}/${objectName}`)

          const waitForBlockedCleanup = expect
            .poll(
              async () => {
                if (uploadSettled) {
                  return true
                }
                const result = await store.database.connection.query<{ waiting: boolean }>(
                  `SELECT EXISTS (
                    SELECT 1 FROM pg_locks
                    WHERE locktype = 'advisory' AND classid = 0 AND objid = $1::oid
                      AND objsubid = 1 AND NOT granted
                  ) AS waiting`,
                  [lockHash]
                )
                if (result.rows[0].waiting) {
                  waitedForLock = true
                  return true
                }
                return false
              },
              { timeout: 4000, interval: 10 }
            )
            .toBe(true)

          await Promise.race([waitForBlockedCleanup, settled])
          allowCommit.resolve()
        }

        await expect(uploadPromise).rejects.toThrow('Connection terminated unexpectedly')
      } finally {
        allowCommit.resolve()
        await realCommit
      }

      expect(commitIntercepted).toBe(true)
      if (releaseOnCleanupLockWait) {
        expect(waitedForLock).toBe(true)
      }
      expect(deleteSpy).not.toHaveBeenCalled()

      const download = await app.inject({
        method: 'GET',
        url: `/object/${bucketId}/${objectName}`,
        headers: { authorization },
      })
      expect(download.statusCode).toBe(200)
      expect(download.body).toBe('v2-content')
    }

    test('keeps upserted content when the commit finishes while cleanup waits for the object lock', async () => {
      const logSpy = vi.spyOn(logSchema, 'error').mockImplementation(() => undefined)
      const setupSpy = vi.spyOn(PgTransaction.prototype, 'runSetupQuery')
      await runUpsertWithInFlightCommit({ releaseOnCleanupLockWait: true })
      expect(logSpy).not.toHaveBeenCalled()
      expect(setupSpy).toHaveBeenCalledWith('BEGIN ISOLATION LEVEL READ COMMITTED')
    })

    test('keeps upserted content when the commit outlasts the cleanup lock timeout', async () => {
      const logSpy = vi.spyOn(logSchema, 'error').mockImplementation(() => undefined)
      await runUpsertWithInFlightCommit({ releaseOnCleanupLockWait: false })
      expect(logSpy).toHaveBeenCalledWith(
        logger,
        'Could not verify whether a version is committed, keeping its content',
        expect.objectContaining({
          type: 'storage',
          error: expect.objectContaining({ code: ErrorCode.LockTimeout }),
        })
      )
    }, 15_000)
  })
})

describe('Streamed upload size limit', () => {
  const store = useStorage()
  const { serviceKeyAsync, storageS3Bucket, tenantId } = getConfig()
  const limit = 1000
  let app: FastifyInstance
  let bucketId: string
  let authorization: string
  const objectNames: string[] = []

  // A stream payload is sent without a Content-Length header (chunked body)
  const chunkedBody = (bytes: number) => Readable.from([Buffer.alloc(bytes, 0xff)])

  beforeEach(async () => {
    bucketId = `stream-limit-${randomUUID()}`
    authorization = `Bearer ${await serviceKeyAsync}`
    await store.database.createBucket({
      id: bucketId,
      name: bucketId,
      public: false,
      file_size_limit: limit,
    })
    vi.spyOn(ObjectCreatedPostEvent, 'sendWebhook').mockResolvedValue(undefined)
    vi.spyOn(ObjectCreatedPutEvent, 'sendWebhook').mockResolvedValue(undefined)
    // ObjectAdminDelete runs inline: the sync queue installed by vitest-setup.
    app = buildApp()
    await app.ready()
  })

  afterEach(async () => {
    await app.close()
    const names = objectNames.splice(0)
    const keys: string[] = []
    for (const objectName of names) {
      const stored = await store.database
        .asSuperUser()
        .findObject(bucketId, objectName, 'version', { dontErrorOnEmpty: true })
      if (stored) {
        const key = store.storage.location.getKeyLocation({ tenantId, bucketId, objectName })
        keys.push(withOptionalVersion(key, stored.version))
      }
    }
    await store.database.deleteObjects(bucketId, names, 'name')
    await store.database.deleteBucket(bucketId)
    if (keys.length > 0) {
      await store.adapter.deleteObjects(storageS3Bucket, keys)
    }
  })

  const upload = (objectName: string, bytes: number) => {
    objectNames.push(objectName)
    return app.inject({
      method: 'POST',
      url: `/object/${bucketId}/${objectName}`,
      headers: { authorization, 'content-type': 'application/octet-stream' },
      payload: chunkedBody(bytes),
    })
  }

  const signedUploadUrl = async (objectName: string) => {
    objectNames.push(objectName)
    const signed = await app.inject({
      method: 'POST',
      url: `/object/upload/sign/${bucketId}/${objectName}`,
      headers: { authorization },
    })
    return signed.json().url as string
  }

  const multipartBody = (bytes: number) => {
    const form = new FormData()
    form.append('file', Buffer.alloc(bytes, 0xff), {
      filename: 'a.bin',
      contentType: 'application/octet-stream',
    })
    return form
  }

  test('rejects a chunked binary upload larger than the bucket limit', async () => {
    const response = await upload('too-large.bin', limit * 10)

    expect(response.json()).toMatchObject({ code: ErrorCode.EntityTooLarge })
    expect(response.statusCode).toBe(400)
    const stored = await store.database
      .asSuperUser()
      .findObject(bucketId, 'too-large.bin', 'id', { dontErrorOnEmpty: true })
    expect(stored).toBeUndefined()
  })

  test('rejects a chunked binary upload that is one byte over the bucket limit', async () => {
    const response = await upload('one-over.bin', limit + 1)

    expect(response.json()).toMatchObject({ code: ErrorCode.EntityTooLarge })
  })

  test('rejects a chunked binary signed upload larger than the bucket limit', async () => {
    const url = await signedUploadUrl('signed-too-large.bin')

    const response = await app.inject({
      method: 'PUT',
      url,
      headers: { 'content-type': 'application/octet-stream' },
      payload: chunkedBody(limit * 10),
    })

    expect(response.json()).toMatchObject({ code: ErrorCode.EntityTooLarge })
    expect(response.statusCode).toBe(400)
  })

  test('accepts a chunked binary signed upload that is exactly the bucket limit', async () => {
    const url = await signedUploadUrl('signed-at-limit.bin')

    const response = await app.inject({
      method: 'PUT',
      url,
      headers: { 'content-type': 'application/octet-stream' },
      payload: chunkedBody(limit),
    })

    expect(response.statusCode).toBe(200)
  })

  test('rejects a chunked binary update larger than the bucket limit', async () => {
    const objectName = 'update-too-large.bin'
    expect((await upload(objectName, limit)).statusCode).toBe(200)

    const response = await app.inject({
      method: 'PUT',
      url: `/object/${bucketId}/${objectName}`,
      headers: { authorization, 'content-type': 'application/octet-stream' },
      payload: chunkedBody(limit * 10),
    })

    expect(response.json()).toMatchObject({ code: ErrorCode.EntityTooLarge })
  })

  test('rejects a multipart upload without Content-Length larger than the bucket limit', async () => {
    objectNames.push('multipart-too-large.bin')
    const form = multipartBody(limit * 10)

    const response = await app.inject({
      method: 'POST',
      url: `/object/${bucketId}/multipart-too-large.bin`,
      headers: { authorization, ...form.getHeaders() },
      payload: form,
    })

    expect(response.json()).toMatchObject({ code: ErrorCode.EntityTooLarge })
    expect(response.statusCode).toBe(400)
  })

  test('rejects a multipart signed upload without Content-Length larger than the bucket limit', async () => {
    const url = await signedUploadUrl('signed-multipart-too-large.bin')
    const form = multipartBody(limit * 10)

    const response = await app.inject({
      method: 'PUT',
      url,
      headers: form.getHeaders(),
      payload: form,
    })

    expect(response.json()).toMatchObject({ code: ErrorCode.EntityTooLarge })
    expect(response.statusCode).toBe(400)
  })

  test('rejects a binary upload whose declared Content-Length exceeds the bucket limit', async () => {
    objectNames.push('declared-too-large.bin')

    const response = await app.inject({
      method: 'POST',
      url: `/object/${bucketId}/declared-too-large.bin`,
      headers: {
        authorization,
        'content-type': 'application/octet-stream',
        'content-length': String(limit * 10),
      },
      payload: Buffer.alloc(limit * 10, 0xff),
    })

    expect(response.json()).toMatchObject({ code: ErrorCode.EntityTooLarge })
  })

  test('accepts a chunked binary upload that is exactly the bucket limit', async () => {
    const response = await upload('at-limit.bin', limit)

    expect(response.statusCode).toBe(200)
  })
})
