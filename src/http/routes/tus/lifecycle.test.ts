import { ERRORS } from '@internal/errors'
import { logSchema } from '@internal/monitoring'
import { ObjectAdminDelete, ObjectCreatedPostEvent } from '@storage/events'
import { UploadId } from '@storage/protocols/tus'
import { Uploader } from '@storage/uploader'
import { type DataStore, ERRORS as TUS_ERRORS, Upload } from '@tus/server'
import { getConfig } from '../../../config'
import {
  findUploadBucket,
  type MultiPartRequest,
  onIncomingRequest,
  onResponseError,
  onUploadFinish,
  onUploadHead,
} from './lifecycle'

const uploadId = new UploadId({
  tenant: 'tenant-123',
  bucket: 'bucket',
  objectName: 'object.txt',
  version: 'version-123',
}).toString()
const relativeUploadId = uploadId.slice('tenant-123/'.length)

function createRawTusRequest({
  headers = {},
  method = 'POST',
  sbReqId = 'sb-req-123',
}: {
  headers?: Record<string, string>
  method?: string
  sbReqId?: string
} = {}) {
  const reqLog = {
    error: vi.fn(),
    warn: vi.fn(),
  }
  const metadata = {
    cacheControl: 'no-cache',
    contentLength: 10,
    size: 10,
    mimetype: 'text/plain',
    eTag: 'etag',
  }
  const findObject = vi.fn().mockResolvedValue(undefined)
  const waitObjectLock = vi.fn().mockResolvedValue(true)
  const upsertObject = vi.fn().mockResolvedValue({ id: 'object-123' })
  const testPermission = vi.fn().mockResolvedValue(undefined)
  const findBucket = vi.fn()
  const setAbortSignal = vi.fn()
  const superUserDb = {
    connection: { setAbortSignal: vi.fn() },
    findObject,
    withTransaction: vi.fn((fn: (tx: unknown) => unknown) =>
      fn({ findObject, waitObjectLock, upsertObject, asCaller: () => ({ testPermission }) })
    ),
  }

  const request = {
    headers,
    log: reqLog,
    method,
    upload: {
      isUpsert: false,
      owner: 'owner-123',
      storage: {
        asSuperUser: () => ({ findBucket }),
        backend: { headObject: vi.fn().mockResolvedValue(metadata) },
        db: {
          connection: { setAbortSignal },
          findObject,
          hasMigration: vi.fn().mockResolvedValue(false),
          asSuperUser: () => superUserDb,
          tenant: () => ({ ref: 'tenant-123', host: 'localhost' }),
          tenantId: 'tenant-123',
          reqId: 'req-123',
          sbReqId,
        },
        location: { getKeyLocation: vi.fn().mockReturnValue('tenant-123/bucket/object.txt') },
      },
      tenantId: 'tenant-123',
      reqId: 'req-123',
      sbReqId,
    },
    url: `/upload/resumable/${Buffer.from(relativeUploadId).toString('base64url')}`,
  } as unknown as MultiPartRequest

  return {
    rawReq: {
      method,
      runtime: {
        name: 'node',
        node: {
          req: request,
        },
      },
    } as unknown as Parameters<typeof onIncomingRequest>[0],
    reqLog,
    metadata,
    findBucket,
    findObject,
    waitObjectLock,
    superUserDb,
    setAbortSignal,
    request,
  }
}

describe('tus lifecycle logging', () => {
  it.each([
    {
      name: 'lock timeout',
      error: ERRORS.LockTimeout(),
      response: { status_code: 503, body: 'acquiring lock timeout' },
    },
    { name: 'request abort', error: TUS_ERRORS.ABORTED, response: undefined },
    { name: 'file write failure', error: TUS_ERRORS.FILE_WRITE_ERROR, response: undefined },
  ])('preserves the original idle timeout after a $name', ({ error, response }) => {
    const { rawReq, request } = createRawTusRequest()
    const idleTimeout = ERRORS.TusError('TUS request body idle timeout - no bytes received', 408)
    request.executionError = idleTimeout

    expect(onResponseError(rawReq, error)).toEqual(response)
    expect(request.executionError).toBe(idleTimeout)
  })

  it('records a renderable response error when no earlier error exists', () => {
    const { rawReq, request } = createRawTusRequest()
    const error = ERRORS.LockTimeout()

    expect(onResponseError(rawReq, error)).toEqual({
      status_code: 503,
      body: 'acquiring lock timeout',
    })
    expect(request.executionError).toBe(error)
  })

  it('records a plain TUS response error when no earlier error exists', () => {
    const { rawReq, request } = createRawTusRequest()

    expect(onResponseError(rawReq, TUS_ERRORS.ABORTED)).toBeUndefined()
    expect(request.executionError).toMatchObject({
      code: 'TusError',
      httpStatusCode: 400,
      message: TUS_ERRORS.ABORTED.body,
      metadata: TUS_ERRORS.ABORTED,
    })
  })

  it('logs upload metadata parse failures with sbReqId through logSchema', async () => {
    const warningSpy = vi.spyOn(logSchema, 'warning').mockImplementation(() => undefined)
    const { rawReq, reqLog } = createRawTusRequest({
      headers: {
        'upload-metadata': 'contentType invalid',
      },
    })

    await expect(onIncomingRequest(rawReq, uploadId, {} as DataStore)).rejects.toThrow(Error)

    expect(warningSpy).toHaveBeenCalledWith(reqLog, 'Failed to parse upload metadata', {
      type: 'tus',
      tenantId: 'tenant-123',
      project: 'tenant-123',
      reqId: 'req-123',
      error: expect.any(Error),
      sbReqId: 'sb-req-123',
    })
    expect(reqLog.warn).not.toHaveBeenCalled()
  })

  it('logs user metadata parse failures with sbReqId through logSchema', async () => {
    const warningSpy = vi.spyOn(logSchema, 'warning').mockImplementation(() => undefined)
    const canUploadSpy = vi.spyOn(Uploader.prototype, 'canUpload').mockResolvedValue(undefined)
    const { rawReq, reqLog } = createRawTusRequest({
      headers: {
        'upload-metadata': 'contentType aW1hZ2UvcG5n,metadata e2ludmFsaWQtanNvbg==',
      },
    })

    await onIncomingRequest(rawReq, uploadId, {} as DataStore)

    expect(canUploadSpy).toHaveBeenCalledOnce()
    expect(warningSpy).toHaveBeenCalledWith(reqLog, 'Failed to parse user metadata', {
      type: 'tus',
      tenantId: 'tenant-123',
      project: 'tenant-123',
      reqId: 'req-123',
      error: expect.any(Error),
      sbReqId: 'sb-req-123',
    })
    expect(reqLog.warn).not.toHaveBeenCalled()
  })

  it('passes the validated content encoding to canUpload on create', async () => {
    const canUploadSpy = vi.spyOn(Uploader.prototype, 'canUpload').mockResolvedValue(undefined)
    const { rawReq } = createRawTusRequest({
      headers: {
        'upload-metadata': `contentEncoding ${Buffer.from('gzip, aws-chunked').toString('base64')}`,
      },
    })

    await onIncomingRequest(rawReq, uploadId, {} as DataStore)

    expect(canUploadSpy).toHaveBeenCalledWith(
      expect.objectContaining({ metadata: expect.objectContaining({ contentEncoding: 'gzip' }) })
    )
  })

  it('passes the stored content encoding to canUpload on patch', async () => {
    const canUploadSpy = vi.spyOn(Uploader.prototype, 'canUpload').mockResolvedValue(undefined)
    const { rawReq } = createRawTusRequest({ method: 'PATCH' })
    const datastore = {
      getUpload: vi.fn().mockResolvedValue({ metadata: { contentEncoding: 'br' }, size: 3 }),
    } as unknown as DataStore

    await onIncomingRequest(rawReq, uploadId, datastore)

    expect(canUploadSpy).toHaveBeenCalledWith(
      expect.objectContaining({ metadata: expect.objectContaining({ contentEncoding: 'br' }) })
    )
  })
})

describe('tus upload completion', () => {
  const finishedUpload = (wasCompleted?: boolean) =>
    Object.assign(new Upload({ id: uploadId, size: 10, offset: 10 }), { wasCompleted })
  const createDatastore = () => ({
    removeFinishedUpload: vi.fn<(id: string) => Promise<void>>().mockResolvedValue(undefined),
    markCleanupPending: vi.fn<(id: string) => Promise<void>>().mockResolvedValue(undefined),
  })

  const versionHeaders = { 'Tus-Complete': '1', 'Supabase-Object-Version-Id': 'version-123' }
  const completionHeaders = { ...versionHeaders, 'Supabase-Object-Id': 'object-123' }

  it('omits the object ID header when the upload returns no ID', async () => {
    const { rawReq, metadata } = createRawTusRequest()
    vi.spyOn(Uploader.prototype, 'completeUpload').mockResolvedValue({
      obj: { name: 'object.txt', id: undefined },
      isNew: true,
      metadata,
    })
    const result = await onUploadFinish(rawReq, finishedUpload(), createDatastore())
    expect(result.headers).toStrictEqual(versionHeaders)
  })

  it('keeps the upload when a row references the version', async () => {
    const { rawReq, findObject } = createRawTusRequest({ method: 'PATCH' })
    const error = ERRORS.DatabaseTimeout(new Error('commit acknowledgement lost'))
    vi.spyOn(Uploader.prototype, 'completeUpload').mockRejectedValue(error)
    findObject.mockResolvedValue({ id: 'object-123' })
    const datastore = createDatastore()

    await expect(onUploadFinish(rawReq, finishedUpload(), datastore)).rejects.toBe(error)

    expect(datastore.removeFinishedUpload).not.toHaveBeenCalled()
    expect(datastore.markCleanupPending).not.toHaveBeenCalled()
  })

  it('keeps the upload and marks deferred cleanup when the committed-version lookup fails', async () => {
    const { rawReq, findObject } = createRawTusRequest({ method: 'PATCH' })
    const error = ERRORS.DatabaseTimeout(new Error('row write timed out'))
    vi.spyOn(Uploader.prototype, 'completeUpload').mockRejectedValue(error)
    findObject.mockRejectedValue(new Error('db unreachable'))
    const sendCleanup = vi.spyOn(ObjectAdminDelete, 'send').mockResolvedValue(undefined)
    const datastore = createDatastore()

    await expect(onUploadFinish(rawReq, finishedUpload(), datastore)).rejects.toBe(error)

    expect(datastore.removeFinishedUpload).not.toHaveBeenCalled()
    expect(datastore.markCleanupPending).toHaveBeenCalledExactlyOnceWith(uploadId)
    expect(sendCleanup).not.toHaveBeenCalled()
  })

  it('keeps the original error and logs when marking deferred cleanup fails after a lock timeout', async () => {
    const { rawReq, reqLog, findObject, waitObjectLock } = createRawTusRequest({ method: 'PATCH' })
    const error = ERRORS.DatabaseTimeout(new Error('commit acknowledgement lost'))
    vi.spyOn(Uploader.prototype, 'completeUpload').mockRejectedValue(error)
    waitObjectLock.mockRejectedValue(ERRORS.LockTimeout())
    const sendCleanup = vi.spyOn(ObjectAdminDelete, 'send').mockResolvedValue(undefined)
    const datastore = createDatastore()
    const markError = new Error('sidecar write failed')
    datastore.markCleanupPending.mockRejectedValueOnce(markError)

    await expect(onUploadFinish(rawReq, finishedUpload(), datastore)).rejects.toBe(error)

    expect(findObject).not.toHaveBeenCalled()
    expect(datastore.removeFinishedUpload).not.toHaveBeenCalled()
    expect(datastore.markCleanupPending).toHaveBeenCalledExactlyOnceWith(uploadId)
    expect(reqLog.error).toHaveBeenCalledWith(
      expect.objectContaining({ type: 'tus', error: markError }),
      'Failed to mark an uncertain TUS upload for deferred cleanup'
    )
    expect(sendCleanup).not.toHaveBeenCalled()
  })

  it('checks committed version only once when completeUpload fails on the object lock', async () => {
    const { rawReq, findObject, waitObjectLock, superUserDb } = createRawTusRequest({
      method: 'PATCH',
    })
    waitObjectLock.mockRejectedValueOnce(ERRORS.LockTimeout()).mockResolvedValueOnce(true)
    const sendCleanup = vi.spyOn(ObjectAdminDelete, 'send').mockResolvedValue(undefined)
    const datastore = createDatastore()

    await expect(onUploadFinish(rawReq, finishedUpload(), datastore)).rejects.toMatchObject({
      status_code: 503,
    })

    expect(superUserDb.withTransaction).toHaveBeenCalledTimes(2)
    expect(superUserDb.withTransaction).toHaveBeenNthCalledWith(2, expect.any(Function), {
      isolation: 'read committed',
    })
    expect(findObject).toHaveBeenCalledTimes(1)
    expect(datastore.removeFinishedUpload).toHaveBeenCalledExactlyOnceWith(uploadId)
    expect(sendCleanup).not.toHaveBeenCalled()
  })

  it('removes a failed POST upload directly on pre-commit lock timeout without marking deferred cleanup', async () => {
    const { rawReq, findObject, waitObjectLock, superUserDb } = createRawTusRequest({
      method: 'POST',
    })
    waitObjectLock.mockRejectedValue(ERRORS.LockTimeout())
    const sendCleanup = vi.spyOn(ObjectAdminDelete, 'send').mockResolvedValue(undefined)
    const datastore = createDatastore()

    await expect(onUploadFinish(rawReq, finishedUpload(), datastore)).rejects.toMatchObject({
      status_code: 503,
    })

    expect(superUserDb.withTransaction).toHaveBeenCalledTimes(1)
    expect(findObject).not.toHaveBeenCalled()
    expect(datastore.removeFinishedUpload).toHaveBeenCalledExactlyOnceWith(uploadId)
    expect(datastore.markCleanupPending).not.toHaveBeenCalled()
    expect(sendCleanup).not.toHaveBeenCalled()
  })

  it.each([
    { status: 'committed', failCheck: false },
    { status: 'unknown', failCheck: true },
  ])(
    'keeps the upload without marking deferred cleanup when a POST fails during COMMIT ($status)',
    async ({ failCheck }) => {
      const { rawReq, findObject, waitObjectLock, superUserDb } = createRawTusRequest({
        method: 'POST',
      })
      const commitError = new Error('Connection terminated unexpectedly')
      const baseTx = superUserDb.withTransaction.getMockImplementation()!
      superUserDb.withTransaction.mockImplementationOnce(async (fn) => {
        await baseTx(fn)
        throw commitError
      })
      if (failCheck) {
        waitObjectLock.mockResolvedValueOnce(true).mockRejectedValueOnce(ERRORS.LockTimeout())
      } else {
        findObject.mockResolvedValueOnce(undefined).mockResolvedValueOnce({ id: 'object-123' })
      }
      const datastore = createDatastore()

      await expect(onUploadFinish(rawReq, finishedUpload(), datastore)).rejects.toBe(commitError)

      expect(superUserDb.withTransaction).toHaveBeenCalledTimes(2)
      expect(datastore.removeFinishedUpload).not.toHaveBeenCalled()
      expect(datastore.markCleanupPending).not.toHaveBeenCalled()
    }
  )

  it.each(['POST', 'PATCH'])(
    'skips uncommitted cleanup when %s finalization fails after COMMIT',
    async (method) => {
      const { rawReq, superUserDb } = createRawTusRequest({ method })
      const notifyError = new Error('notify failed')
      vi.spyOn(ObjectCreatedPostEvent, 'notify').mockRejectedValueOnce(notifyError)
      const datastore = createDatastore()

      await expect(onUploadFinish(rawReq, finishedUpload(), datastore)).rejects.toBe(notifyError)

      expect(superUserDb.withTransaction).toHaveBeenCalledTimes(1)
      expect(datastore.removeFinishedUpload).not.toHaveBeenCalled()
      expect(datastore.markCleanupPending).not.toHaveBeenCalled()
    }
  )

  it('detaches cancellation before backend HEAD and removes the uncommitted upload on failure', async () => {
    const { rawReq, request, findObject, setAbortSignal } = createRawTusRequest({
      method: 'PATCH',
    })
    let activeSignal = AbortSignal.abort(new Error('client disconnected'))
    setAbortSignal.mockImplementation((signal: AbortSignal) => {
      activeSignal = signal
    })
    findObject.mockImplementation(async () => {
      if (activeSignal.aborted) {
        throw activeSignal.reason
      }
      return undefined
    })
    const error = new Error('simulated backend HEAD failure')
    const head = vi.mocked(request.upload.storage.backend.headObject).mockRejectedValue(error)
    const datastore = createDatastore()

    await expect(onUploadFinish(rawReq, finishedUpload(), datastore)).rejects.toBe(error)

    expect(setAbortSignal).toHaveBeenCalledExactlyOnceWith(expect.any(AbortSignal))
    expect(setAbortSignal).toHaveBeenCalledBefore(head)
    expect(activeSignal.aborted).toBe(false)
    expect(findObject).toHaveBeenCalledWith(
      'bucket',
      'object.txt',
      'id',
      { dontErrorOnEmpty: true },
      'version-123'
    )
    expect(datastore.removeFinishedUpload).toHaveBeenCalledExactlyOnceWith(uploadId)
  })

  it('queues durable cleanup and keeps the finalization error when the upload cannot be removed', async () => {
    const { rawReq, reqLog } = createRawTusRequest()
    const error = ERRORS.DatabaseTimeout(new Error('row write timed out'))
    vi.spyOn(Uploader.prototype, 'completeUpload').mockRejectedValue(error)
    const sendCleanup = vi.spyOn(ObjectAdminDelete, 'send').mockResolvedValue(undefined)
    const datastore = createDatastore()
    datastore.removeFinishedUpload.mockRejectedValue(new Error('simulated delete failure'))

    await expect(onUploadFinish(rawReq, finishedUpload(), datastore)).rejects.toBe(error)

    expect(reqLog.error).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({ type: 'tus', error: expect.any(Error) }),
      'Failed to remove a TUS upload after its finalization failed'
    )
    expect(sendCleanup).toHaveBeenCalledExactlyOnceWith({
      name: 'object.txt',
      bucketId: 'bucket',
      tenant: { ref: 'tenant-123', host: 'localhost' },
      version: 'version-123',
      reqId: 'req-123',
      sbReqId: 'sb-req-123',
    })
  })

  it('answers a replayed empty final PATCH idempotently when the version is committed', async () => {
    const { rawReq, request, findObject } = createRawTusRequest({ method: 'PATCH' })
    findObject.mockResolvedValue({ id: 'object-123' })
    const completeUpload = vi.spyOn(Uploader.prototype, 'completeUpload')
    const datastore = createDatastore()

    const result = await onUploadFinish(rawReq, finishedUpload(true), datastore)

    expect(result.headers).toEqual(completionHeaders)
    expect(findObject).toHaveBeenCalledWith(
      'bucket',
      'object.txt',
      'id',
      { dontErrorOnEmpty: true, excludeDeleteMarkers: true },
      'version-123'
    )
    expect(request.upload.storage.backend.headObject).not.toHaveBeenCalled()
    expect(completeUpload).not.toHaveBeenCalled()
    expect(datastore.removeFinishedUpload).not.toHaveBeenCalled()
  })

  it('returns 423 on a replayed empty final PATCH before the version commits', async () => {
    const { rawReq, request } = createRawTusRequest({ method: 'PATCH' })
    const completeUpload = vi.spyOn(Uploader.prototype, 'completeUpload')
    const datastore = createDatastore()

    await expect(onUploadFinish(rawReq, finishedUpload(true), datastore)).rejects.toMatchObject({
      status_code: 423,
    })

    expect(request.upload.storage.backend.headObject).not.toHaveBeenCalled()
    expect(completeUpload).not.toHaveBeenCalled()
    expect(datastore.removeFinishedUpload).not.toHaveBeenCalled()
  })

  it.each([
    { method: 'PATCH', wasCompleted: false },
    { method: 'PATCH', wasCompleted: undefined },
    { method: 'POST', wasCompleted: undefined },
  ])('finalizes $method with wasCompleted=$wasCompleted', async ({ method, wasCompleted }) => {
    const { rawReq, metadata } = createRawTusRequest({ method })
    const completeUpload = vi.spyOn(Uploader.prototype, 'completeUpload').mockResolvedValue({
      obj: { name: 'object.txt', id: 'object-123' },
      isNew: true,
      metadata,
    })

    const result = await onUploadFinish(rawReq, finishedUpload(wasCompleted), createDatastore())

    expect(completeUpload).toHaveBeenCalledOnce()
    expect(result.headers).toEqual(completionHeaders)
  })
})

describe('tus head completion', () => {
  const createHeadStore = (finished = true, cleanupPending = false) => ({
    hasFinishedUpload: vi.fn<(id: string) => Promise<boolean>>().mockResolvedValue(finished),
    isCleanupPending: vi.fn<(id: string) => Promise<boolean>>().mockResolvedValue(cleanupPending),
    removeFinishedUpload: vi.fn<(id: string) => Promise<void>>().mockResolvedValue(undefined),
  })
  const completedHeadResponse = (length: number) =>
    new Response(null, {
      headers: { 'Upload-Length': String(length), 'Upload-Offset': String(length) },
    })

  it.each([0, 10])('returns object ID and version on completed HEAD for %i bytes', async (size) => {
    const { rawReq, findObject } = createRawTusRequest({ method: 'HEAD' })
    findObject.mockResolvedValue({ id: 'object-123', name: 'object.txt' })
    const headStore = createHeadStore()
    const response = completedHeadResponse(size)

    await onUploadHead(rawReq, response, headStore)

    expect(findObject).toHaveBeenCalledWith(
      'bucket',
      'object.txt',
      'id',
      { dontErrorOnEmpty: true, excludeDeleteMarkers: true },
      'version-123'
    )
    expect(headStore.hasFinishedUpload).not.toHaveBeenCalled()
    expect(response.headers.get('Supabase-Object-Id')).toBe('object-123')
    expect(response.headers.get('Supabase-Object-Version-Id')).toBe('version-123')
  })

  it.each([
    { isSigned: true, role: undefined, lookups: 1 },
    { isSigned: false, role: getConfig().dbServiceRole, lookups: 1 },
    { isSigned: false, role: getConfig().dbAuthenticatedRole, lookups: 2 },
  ])(
    'retries zero-length HEAD before commit (signed=$isSigned, role=$role)',
    async ({ isSigned, role, lookups }) => {
      const { rawReq, request, findObject } = createRawTusRequest({ method: 'HEAD' })
      request.upload.isSigned = isSigned
      request.upload.storage.db.role = role
      const headStore = createHeadStore(true)
      const response = completedHeadResponse(0)

      await expect(onUploadHead(rawReq, response, headStore)).rejects.toMatchObject({
        httpStatusCode: 423,
      })
      expect(findObject).toHaveBeenCalledTimes(lookups)
      expect(headStore.hasFinishedUpload).toHaveBeenCalledExactlyOnceWith(uploadId)
      expect(headStore.isCleanupPending).toHaveBeenCalledExactlyOnceWith(uploadId)
      expect(headStore.removeFinishedUpload).not.toHaveBeenCalled()
    }
  )

  it('removes a cleanup-pending upload and answers 404 on HEAD once confirmed uncommitted under the lock', async () => {
    const { rawReq, waitObjectLock, superUserDb } = createRawTusRequest({ method: 'HEAD' })
    const headStore = createHeadStore(true, true)

    await expect(onUploadHead(rawReq, completedHeadResponse(10), headStore)).rejects.toBe(
      TUS_ERRORS.FILE_NOT_FOUND
    )

    expect(superUserDb.withTransaction).toHaveBeenCalledWith(expect.any(Function), {
      isolation: 'read committed',
    })
    expect(waitObjectLock).toHaveBeenCalledWith('bucket', 'object.txt', undefined, {
      timeout: 5000,
    })
    expect(headStore.removeFinishedUpload).toHaveBeenCalledExactlyOnceWith(uploadId)
  })

  it('returns 423 and keeps a cleanup-pending upload while the object lock still times out', async () => {
    const { rawReq, waitObjectLock } = createRawTusRequest({ method: 'HEAD' })
    waitObjectLock.mockRejectedValue(ERRORS.LockTimeout())
    const headStore = createHeadStore(true, true)

    await expect(onUploadHead(rawReq, completedHeadResponse(10), headStore)).rejects.toMatchObject({
      httpStatusCode: 423,
    })
    expect(headStore.removeFinishedUpload).not.toHaveBeenCalled()
  })

  it.each([
    { name: 'visible to caller', callerResult: { id: 'object-123' }, hasHeaders: true },
    { name: 'hidden by RLS', callerResult: undefined, hasHeaders: false },
    {
      name: 'denied SELECT by RLS',
      callerError: ERRORS.AccessDenied('permission denied for table objects'),
      hasHeaders: false,
    },
    {
      name: 'transient caller lookup failure',
      callerError: ERRORS.DatabaseTimeout(new Error('lookup timed out')),
      hasHeaders: false,
      expectLog: true,
    },
  ])(
    'completes HEAD with 200 when a cleanup-pending upload commits while waiting on the lock ($name)',
    async ({ callerResult, callerError, hasHeaders, expectLog }) => {
      const errorSpy = vi.spyOn(logSchema, 'error').mockImplementation(() => undefined)
      const { rawReq, reqLog, request, findObject } = createRawTusRequest({ method: 'HEAD' })
      request.upload.storage.db.role = getConfig().dbAuthenticatedRole
      const callerFindObject = vi.fn().mockResolvedValueOnce(undefined)
      if (callerError) {
        callerFindObject.mockRejectedValueOnce(callerError)
      } else {
        callerFindObject.mockResolvedValueOnce(callerResult)
      }
      request.upload.storage.db.findObject = callerFindObject
      // Superuser checks: initial non-service lookup (uncommitted), then locked lookup (committed).
      findObject.mockResolvedValueOnce(undefined).mockResolvedValueOnce({ id: 'object-123' })
      const headStore = createHeadStore(true, true)
      const response = completedHeadResponse(10)

      await expect(onUploadHead(rawReq, response, headStore)).resolves.toBeUndefined()

      expect(callerFindObject).toHaveBeenCalledTimes(2)
      expect(findObject).toHaveBeenCalledTimes(2)
      expect(headStore.removeFinishedUpload).not.toHaveBeenCalled()
      if (expectLog) {
        expect(errorSpy).toHaveBeenCalledWith(
          reqLog,
          'Failed to look up a committed TUS upload',
          expect.objectContaining({ type: 'tus', error: callerError })
        )
      } else {
        expect(errorSpy).not.toHaveBeenCalled()
      }
      if (hasHeaders) {
        expect(response.headers.get('Supabase-Object-Id')).toBe('object-123')
        expect(response.headers.get('Supabase-Object-Version-Id')).toBe('version-123')
      } else {
        expect(response.headers.has('Supabase-Object-Id')).toBe(false)
        expect(response.headers.has('Supabase-Object-Version-Id')).toBe(false)
      }
    }
  )

  it('queues durable cleanup and returns 423 when removing a cleanup-pending upload fails on HEAD', async () => {
    const { rawReq, reqLog } = createRawTusRequest({ method: 'HEAD' })
    const sendCleanup = vi.spyOn(ObjectAdminDelete, 'send').mockResolvedValue(undefined)
    const headStore = createHeadStore(true, true)
    const deleteError = new Error('s3 delete failed')
    headStore.removeFinishedUpload.mockRejectedValue(deleteError)

    await expect(onUploadHead(rawReq, completedHeadResponse(10), headStore)).rejects.toMatchObject({
      httpStatusCode: 423,
    })

    expect(reqLog.error).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({ type: 'tus', error: deleteError }),
      'Failed to remove a TUS upload after its finalization failed'
    )
    expect(sendCleanup).toHaveBeenCalledExactlyOnceWith({
      name: 'object.txt',
      bucketId: 'bucket',
      tenant: { ref: 'tenant-123', host: 'localhost' },
      version: 'version-123',
      reqId: 'req-123',
      sbReqId: 'sb-req-123',
    })
  })

  it('logs and returns 423 when checking cleanupPending fails on uncommitted HEAD', async () => {
    const errorSpy = vi.spyOn(logSchema, 'error').mockImplementation(() => undefined)
    const { rawReq, reqLog } = createRawTusRequest({ method: 'HEAD' })
    const error = new Error('info head failed')
    const headStore = createHeadStore(true, false)
    headStore.isCleanupPending.mockRejectedValue(error)

    await expect(onUploadHead(rawReq, completedHeadResponse(10), headStore)).rejects.toMatchObject({
      httpStatusCode: 423,
    })
    expect(errorSpy).toHaveBeenCalledWith(
      reqLog,
      'Failed to check whether a TUS upload cleanup is pending',
      expect.objectContaining({ type: 'tus', error })
    )
  })

  it('answers 404 on HEAD when the version is uncommitted and the store has no finished upload', async () => {
    const { rawReq } = createRawTusRequest({ method: 'HEAD' })
    const headStore = createHeadStore(false)

    await expect(onUploadHead(rawReq, completedHeadResponse(10), headStore)).rejects.toBe(
      TUS_ERRORS.FILE_NOT_FOUND
    )
    expect(headStore.hasFinishedUpload).toHaveBeenCalledExactlyOnceWith(uploadId)
  })

  it('logs and retries with 423 when the store probe fails on uncommitted HEAD', async () => {
    const errorSpy = vi.spyOn(logSchema, 'error').mockImplementation(() => undefined)
    const { rawReq, reqLog } = createRawTusRequest({ method: 'HEAD' })
    const error = new Error('s3 head failed')
    const headStore = createHeadStore()
    headStore.hasFinishedUpload.mockRejectedValue(error)

    await expect(onUploadHead(rawReq, completedHeadResponse(10), headStore)).rejects.toMatchObject({
      httpStatusCode: 423,
    })
    expect(errorSpy).toHaveBeenCalledWith(
      reqLog,
      'Failed to check whether a TUS upload is finished',
      {
        type: 'tus',
        error,
        tenantId: 'tenant-123',
        project: 'tenant-123',
        reqId: 'req-123',
        sbReqId: 'sb-req-123',
        metadata: JSON.stringify({
          bucketId: 'bucket',
          objectName: 'object.txt',
          version: 'version-123',
        }),
      }
    )
  })

  it('omits completion headers when the committed version is hidden by RLS', async () => {
    const { rawReq, findObject } = createRawTusRequest({ method: 'HEAD' })
    findObject.mockResolvedValueOnce(undefined).mockResolvedValueOnce({ id: 'hidden' })
    const headStore = createHeadStore()
    const response = completedHeadResponse(10)

    await onUploadHead(rawReq, response, headStore)

    expect(headStore.hasFinishedUpload).not.toHaveBeenCalled()
    expect(response.headers.has('Supabase-Object-Id')).toBe(false)
    expect(response.headers.has('Supabase-Object-Version-Id')).toBe(false)
  })

  it('omits completion headers when the caller lacks SELECT permission', async () => {
    const { rawReq, findObject } = createRawTusRequest({ method: 'HEAD' })
    findObject
      .mockRejectedValueOnce(ERRORS.AccessDenied('permission denied for table objects'))
      .mockResolvedValueOnce({ id: 'hidden' })
    const headStore = createHeadStore()
    const response = completedHeadResponse(10)

    await expect(onUploadHead(rawReq, response, headStore)).resolves.toBeUndefined()
    expect(headStore.hasFinishedUpload).not.toHaveBeenCalled()
    expect(response.headers.has('Supabase-Object-Id')).toBe(false)
    expect(response.headers.has('Supabase-Object-Version-Id')).toBe(false)
  })

  it('logs and returns 423 when the privileged version lookup fails', async () => {
    const errorSpy = vi.spyOn(logSchema, 'error').mockImplementation(() => undefined)
    const { rawReq, reqLog, findObject } = createRawTusRequest({ method: 'HEAD' })
    const error = ERRORS.DatabaseTimeout(new Error('lookup timed out'))
    findObject.mockResolvedValueOnce(undefined).mockRejectedValueOnce(error)
    const headStore = createHeadStore(false)

    await expect(onUploadHead(rawReq, completedHeadResponse(10), headStore)).rejects.toMatchObject({
      httpStatusCode: 423,
    })
    expect(headStore.hasFinishedUpload).not.toHaveBeenCalled()
    expect(errorSpy).toHaveBeenCalledWith(
      reqLog,
      'Failed to look up a committed TUS upload',
      expect.objectContaining({ error })
    )
  })

  it('propagates other failures from the caller lookup', async () => {
    const { rawReq, findObject } = createRawTusRequest({ method: 'HEAD' })
    const error = ERRORS.DatabaseTimeout(new Error('lookup timed out'))
    findObject.mockRejectedValue(error)
    const response = completedHeadResponse(10)

    await expect(onUploadHead(rawReq, response, createHeadStore())).rejects.toBe(error)
  })

  it.each<{ status: number; headers: Record<string, string> }>([
    { status: 200, headers: { 'Upload-Length': '10', 'Upload-Offset': '5' } },
    { status: 200, headers: { 'Upload-Defer-Length': '1', 'Upload-Offset': '0' } },
    { status: 404, headers: { 'Upload-Length': '10', 'Upload-Offset': '10' } },
  ])('does not look up an ID for HEAD $status with $headers', async ({ status, headers }) => {
    const { rawReq, findObject } = createRawTusRequest({ method: 'HEAD' })
    const headStore = createHeadStore()
    const response = new Response(null, { status, headers })

    await onUploadHead(rawReq, response, headStore)

    expect(findObject).not.toHaveBeenCalled()
    expect(headStore.hasFinishedUpload).not.toHaveBeenCalled()
    expect(response.headers.has('Supabase-Object-Id')).toBe(false)
    expect(response.headers.has('Supabase-Object-Version-Id')).toBe(false)
  })
})

describe('tus upload bucket lookup', () => {
  it('fetches again when requested for a different bucket id', async () => {
    const { request, findBucket } = createRawTusRequest()
    findBucket
      .mockResolvedValueOnce({ id: 'bucket-a', file_size_limit: 10, allowed_mime_types: null })
      .mockResolvedValueOnce({
        id: 'bucket-b',
        file_size_limit: 20,
        allowed_mime_types: ['image/png'],
      })

    const bucketA = await findUploadBucket(request, 'bucket-a')
    const bucketB = await findUploadBucket(request, 'bucket-b')

    expect(bucketA.id).toBe('bucket-a')
    expect(bucketB.id).toBe('bucket-b')
    expect(request.upload.bucket).toBe(bucketB)
    expect(findBucket).toHaveBeenCalledTimes(2)
  })

  it('does not cache failed bucket lookups', async () => {
    const { request, findBucket } = createRawTusRequest()
    const missingError = ERRORS.NoSuchBucket('bucket')
    findBucket.mockRejectedValueOnce(missingError).mockResolvedValueOnce({
      id: 'bucket',
      file_size_limit: 1024,
      allowed_mime_types: null,
    })

    await expect(findUploadBucket(request, 'bucket')).rejects.toBe(missingError)
    expect(request.upload.bucket).toBeUndefined()

    const bucket = await findUploadBucket(request, 'bucket')
    expect(bucket.id).toBe('bucket')
    expect(findBucket).toHaveBeenCalledTimes(2)
  })
})
