import { getEventListeners } from 'node:events'
import * as fsp from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { Readable } from 'node:stream'
import { decrypt, encrypt } from '@internal/auth'
import { ERRORS } from '@internal/errors'
import { removePath } from '@internal/fs'
import { withOptionalVersion } from '@storage/backend/adapter'
import { FileBackend } from '@storage/backend/file'
import { TenantLocation } from '@storage/locator'
import { S3ProtocolHandler } from '@storage/protocols/s3/s3-handler'
import { Storage } from '@storage/storage'
import { expect, onTestFinished, vi } from 'vitest'
import * as config from '../../config'

type UploadPartRow = { upload_id: string; part_number: number; size: number; etag: string }

export function createMultipartDb(bucketLimit: number | null, uploadId = 'test-upload-id') {
  const multipart = {
    id: uploadId,
    bucket_id: 'bucket',
    key: 'object.txt',
    version: 'v1',
    in_progress_size: 0,
    upload_signature: encrypt('progress:0'),
  }
  const permissionDb = { upsertObject: vi.fn().mockResolvedValue({}) }

  let disposed = false
  let activeAbortSignal: AbortSignal | undefined
  const assertActive = () => {
    if (disposed) throw new Error('Database connection disposed')
    if (activeAbortSignal?.aborted) throw ERRORS.Aborted('Database query aborted')
  }
  const guard = <A extends unknown[], R>(fn: (...args: A) => R) =>
    vi.fn((...args: A): R => {
      assertActive()
      return fn(...args)
    })

  const connection = {
    dispose: vi.fn(() => {
      disposed = true
    }),
    getAbortSignal: vi.fn<() => AbortSignal | undefined>(() => activeAbortSignal),
    setAbortSignal: vi.fn<(signal: AbortSignal) => void>((next) => {
      activeAbortSignal = next
    }),
  }

  const db = {
    tenantId: 'tenant-id',
    reqId: 'req-1',
    sbReqId: 'sb-req-1',
    tenant: () => ({ ref: 'tenant-id', host: 'localhost' }),
    connection,
    asCaller: vi.fn().mockReturnThis(),
    asSuperUser: vi.fn(() => {
      if (disposed) throw new Error('Database connection disposed')
      return db
    }),
    withTransaction: vi.fn(),
    testPermission: guard((callback: (permDb: typeof permissionDb) => unknown) =>
      callback(permissionDb)
    ),
    hasMigration: vi.fn(
      async (migration: string) => migration === 's3-multipart-uploads-parts-index'
    ),
    waitObjectLock: vi.fn().mockResolvedValue(true),
    findBucketById: guard(async () => ({ file_size_limit: bucketLimit })),
    findMultipartUpload: guard(async () => ({ ...multipart })),
    findObject: vi.fn().mockResolvedValue(undefined),
    upsertObject: vi.fn(async (data) => ({ id: 'object-id', ...data })),
    updateMultipartUploadProgress: guard(async (_id: string, size: number, signature: string) => {
      multipart.in_progress_size = size
      multipart.upload_signature = signature
    }),
    insertUploadPart: guard(async (_part: UploadPartRow): Promise<unknown> => ({})),
    findUploadPart: guard(
      async (
        _uploadId: string,
        _partNumber: number
      ): Promise<{ id: string; size: number } | undefined> => undefined
    ),
    replaceUploadPart: guard(
      async (_part: UploadPartRow): Promise<Array<{ id: string; size: number }>> => []
    ),
    deleteMultipartUpload: vi.fn().mockResolvedValue(undefined),
  }
  db.withTransaction.mockImplementation((callback) => {
    assertActive()
    return callback(db)
  })
  return { db, multipart, permissionDb, isDisposed: () => disposed }
}

export async function createFileUpload(bucketLimit: number | null) {
  const tmpDir = await fsp.mkdtemp(path.join(os.tmpdir(), 'storage-multipart-limit-'))
  const { storageS3Bucket, storageFilePath } = config.getConfig()
  onTestFinished(async () => {
    config.mergeConfig({ storageFilePath })
    await removePath(tmpDir)
  })
  config.mergeConfig({ storageFilePath: tmpDir })
  const backend = new FileBackend()
  const location = new TenantLocation(storageS3Bucket)
  const keyLocation = location.getKeyLocation({
    tenantId: 'tenant-id',
    bucketId: 'bucket',
    objectName: 'object.txt',
  })
  const uploadId = (await backend.createMultiPartUpload(
    storageS3Bucket,
    keyLocation,
    'v1',
    'text/plain',
    'no-cache'
  )) as string
  const { db, multipart, isDisposed } = createMultipartDb(bucketLimit, uploadId)
  const storage = new Storage(backend, db as never, location)
  const handler = new S3ProtocolHandler(storage, db.tenantId)
  const target = { Bucket: multipart.bucket_id, Key: multipart.key, UploadId: uploadId }
  const uploadPart = (PartNumber: number, body: string, ContentLength = Buffer.byteLength(body)) =>
    handler.uploadPart({ ...target, PartNumber, ContentLength, Body: Readable.from(body) }, {})
  const partPath = path.join(
    tmpDir,
    'multiparts',
    uploadId,
    storageS3Bucket,
    withOptionalVersion(keyLocation, 'v1'),
    'part-1'
  )
  return {
    backend,
    db,
    multipart,
    storage,
    handler,
    target,
    uploadPart,
    partPath,
    keyLocation,
    storageS3Bucket,
    uploadId,
    isDisposed,
  }
}

type MultipartTestDb = ReturnType<typeof createMultipartDb>['db']
type FileUploadFixture = Awaited<ReturnType<typeof createFileUpload>>

export function hookMultipartStage(
  db: MultipartTestDb,
  stage: 'before reservation' | 'during reservation',
  onStage: () => Promise<void> | void
) {
  if (stage === 'before reservation') {
    const original = db.testPermission.getMockImplementation()!
    db.testPermission.mockImplementationOnce(async (callback) => {
      await onStage()
      return original(callback)
    })
  } else {
    const original = db.updateMultipartUploadProgress.getMockImplementation()!
    db.updateMultipartUploadProgress.mockImplementationOnce(async (id, size, signature) => {
      await original(id, size, signature)
      await onStage()
    })
  }
}

export async function expectNoPartCommitted(
  upload: Pick<FileUploadFixture, 'db' | 'multipart' | 'partPath'>,
  expected: {
    progressUpdates: readonly number[]
    backendUploadPart?: ReturnType<typeof vi.spyOn>
    body?: Readable
    signal?: AbortSignal
  }
) {
  const { db, multipart, partPath } = upload
  const { progressUpdates, backendUploadPart, body, signal } = expected
  expect(db.updateMultipartUploadProgress.mock.calls.map(([, size]) => size)).toEqual(
    progressUpdates
  )
  expect(multipart.in_progress_size).toBe(0)
  expect(decrypt(multipart.upload_signature)).toBe('progress:0')
  if (backendUploadPart) expect(backendUploadPart).not.toHaveBeenCalled()
  expect(db.replaceUploadPart).not.toHaveBeenCalled()
  expect(db.insertUploadPart).not.toHaveBeenCalled()
  await expect(fsp.stat(partPath)).rejects.toMatchObject({ code: 'ENOENT' })
  expect(
    (await fsp.readdir(path.dirname(partPath))).filter((name) => name.endsWith('.tmp'))
  ).toEqual([])
  if (body) {
    for (const event of ['aborted', 'close', 'end', 'error'] as const) {
      expect(body.listenerCount(event)).toBe(0)
    }
  }
  if (signal) expect(getEventListeners(signal, 'abort')).toHaveLength(0)
}
