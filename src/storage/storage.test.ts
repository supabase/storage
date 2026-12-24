import {
  SIGNED_URL_SCOPE_DOWNLOAD,
  SIGNED_URL_SCOPE_UPLOAD,
  type SignedUrlScope,
} from '@internal/auth'
import * as database from '@internal/database'
import { ErrorCode } from '@internal/errors'
import { setQueueForTesting } from '@internal/queue'
import { decodeJwt, SignJWT } from 'jose'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { StorageBackendAdapter } from './backend'
import { Database } from './database'
import { ObjectAdminDeleteAllBefore } from './events'
import { StorageObjectLocator } from './locator'
import { Storage } from './storage'

function createStorage(dbOverrides: Partial<Database> = {}) {
  const deleteObject = vi.fn()
  const testPermission = vi.fn()
  const db = {
    tenantId: 'tenant-id',
    reqId: 'req-id',
    sbReqId: 'sb-req-id',
    tenant: vi.fn(() => ({ ref: 'tenant-id', host: 'localhost' })),
    findBucketById: vi.fn().mockResolvedValue({ name: 'bucket' }),
    testPermission,
    countObjectsInBucket: vi.fn().mockResolvedValue(1),
    listObjects: vi.fn().mockResolvedValue([{ id: 'object-id', name: 'visible.txt' }]),
    deleteObject,
    ...dbOverrides,
  } as unknown as Database
  const storage = new Storage({} as StorageBackendAdapter, db, {} as StorageObjectLocator)

  return {
    db,
    deleteObject,
    storage,
    testPermission,
  }
}

function stubQueue() {
  const produce = vi.fn().mockResolvedValue(undefined)
  setQueueForTesting({ produce })
  return produce
}

describe('Storage.emptyBucket', () => {
  it('enqueues deletion without probing object or bucket permissions', async () => {
    const produce = stubQueue()
    const { deleteObject, storage, testPermission } = createStorage()

    await storage.emptyBucket('bucket')

    expect(testPermission).not.toHaveBeenCalled()
    expect(deleteObject).not.toHaveBeenCalled()
    expect(produce).toHaveBeenCalledOnce()
    expect(produce.mock.calls[0][0]).toBeInstanceOf(ObjectAdminDeleteAllBefore)
  })

  it('does not enqueue when the bucket is already empty', async () => {
    const produce = stubQueue()
    const { storage } = createStorage({
      listObjects: vi.fn().mockResolvedValue([]),
    })

    await storage.emptyBucket('bucket')

    expect(produce).not.toHaveBeenCalled()
  })
})

describe('ObjectStorage.verifyObjectSignature', () => {
  const testSecret = 'super-secret-signing-key-for-tests'

  async function signToken(payload: Record<string, unknown>) {
    return new SignJWT(payload)
      .setProtectedHeader({ alg: 'HS256' })
      .sign(new TextEncoder().encode(testSecret))
  }

  beforeEach(() => {
    vi.spyOn(database, 'getJwtSecret').mockResolvedValue({
      secret: testSecret,
      urlSigningKey: testSecret,
      jwks: { keys: [] },
      urlSigningJwks: { keys: [] },
    })
  })

  it.each<readonly [SignedUrlScope, Record<string, unknown>]>([
    [SIGNED_URL_SCOPE_DOWNLOAD, { url: 'bucket/file.txt', scope: SIGNED_URL_SCOPE_DOWNLOAD }],
    [
      SIGNED_URL_SCOPE_UPLOAD,
      {
        url: 'bucket/file.txt',
        owner: 'owner-id',
        upsert: false,
        scope: SIGNED_URL_SCOPE_UPLOAD,
      },
    ],
  ])('rejects a validly signed %s token without an exp claim', async (scope, payload) => {
    const token = await signToken(payload)
    const { storage } = createStorage()

    await expect(
      storage.from('bucket').verifyObjectSignature(token, 'file.txt', scope)
    ).rejects.toMatchObject({
      code: ErrorCode.InvalidSignature,
      httpStatusCode: 400,
    })
  })

  it('rejects a validly signed token whose exp overflows ms timestamps', async () => {
    const token = await signToken({
      url: 'bucket/file.txt',
      scope: SIGNED_URL_SCOPE_DOWNLOAD,
      exp: Number.MAX_VALUE,
    })
    const { storage } = createStorage()

    await expect(
      storage.from('bucket').verifyObjectSignature(token, 'file.txt', SIGNED_URL_SCOPE_DOWNLOAD)
    ).rejects.toMatchObject({
      code: ErrorCode.InvalidSignature,
      httpStatusCode: 400,
    })
  })

  it('accepts a validly signed token with a future numeric exp', async () => {
    const exp = Math.floor(Date.now() / 1000) + 300
    const token = await signToken({
      url: 'bucket/file.txt',
      scope: SIGNED_URL_SCOPE_DOWNLOAD,
      exp,
    })
    const { storage } = createStorage()

    await expect(
      storage.from('bucket').verifyObjectSignature(token, 'file.txt', SIGNED_URL_SCOPE_DOWNLOAD)
    ).resolves.toMatchObject({
      url: 'bucket/file.txt',
      scope: SIGNED_URL_SCOPE_DOWNLOAD,
      exp,
    })
  })

  it('rejects upload tokens with invalid maxSize or contentType claim types', async () => {
    const exp = Math.floor(Date.now() / 1000) + 300
    const { storage } = createStorage()

    const badMaxSizeToken = await signToken({
      url: 'bucket/file.txt',
      scope: SIGNED_URL_SCOPE_UPLOAD,
      maxSize: -1,
      exp,
    })
    await expect(
      storage
        .from('bucket')
        .verifyObjectSignature(badMaxSizeToken, 'file.txt', SIGNED_URL_SCOPE_UPLOAD)
    ).rejects.toMatchObject({
      code: ErrorCode.InvalidSignature,
      httpStatusCode: 400,
    })

    const badContentTypeToken = await signToken({
      url: 'bucket/file.txt',
      scope: SIGNED_URL_SCOPE_UPLOAD,
      contentType: 123,
      exp,
    })
    await expect(
      storage
        .from('bucket')
        .verifyObjectSignature(badContentTypeToken, 'file.txt', SIGNED_URL_SCOPE_UPLOAD)
    ).rejects.toMatchObject({
      code: ErrorCode.InvalidSignature,
      httpStatusCode: 400,
    })
  })
})

describe('ObjectStorage.signUploadObjectUrl', () => {
  const testSecret = 'super-secret-signing-key-for-tests'

  beforeEach(() => {
    vi.spyOn(database, 'getJwtSecret').mockResolvedValue({
      secret: testSecret,
      urlSigningKey: testSecret,
      jwks: { keys: [] },
      urlSigningJwks: { keys: [] },
    })
  })

  it('embeds normalized contentType and maxSize claims and rejects invalid maxSize', async () => {
    const canUpload = vi.fn().mockResolvedValue(undefined)
    const { storage } = createStorage()
    const bucketStorage = storage.from('bucket')
    ;(bucketStorage as unknown as { uploader: { canUpload: typeof canUpload } }).uploader = {
      canUpload,
    }

    const signed = await bucketStorage.signUploadObjectUrl('cat.png', 'bucket/cat.png', 60, 'o-1', {
      maxSize: 2048,
      contentType: 'IMAGE/PNG',
    })
    const decoded = decodeJwt(signed.token)
    expect(decoded.maxSize).toBe(2048)
    expect(decoded.contentType).toBe('image/png')
    expect(canUpload).toHaveBeenCalledWith(
      expect.objectContaining({
        metadata: { mimetype: 'image/png' },
      })
    )

    canUpload.mockClear()
    const wildcardSigned = await bucketStorage.signUploadObjectUrl(
      'cat.png',
      'bucket/cat.png',
      60,
      'o-1',
      {
        maxSize: 2048,
        contentType: 'IMAGE/*',
      }
    )
    expect(decodeJwt(wildcardSigned.token).contentType).toBe('image/*')
    expect(canUpload).toHaveBeenCalledWith(
      expect.objectContaining({
        metadata: undefined,
      })
    )

    await expect(
      bucketStorage.signUploadObjectUrl('cat.png', 'bucket/cat.png', 60, 'o-1', { maxSize: -1 })
    ).rejects.toMatchObject({ httpStatusCode: 400 })
  })
})
