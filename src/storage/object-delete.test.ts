import { ERRORS, ErrorCode } from '@internal/errors'
import { setQueueForTesting } from '@internal/queue'
import { describe, expect, it, vi } from 'vitest'
import { mergeConfig } from '../config'
import { spyOnWebhooks } from '../test/utils/webhooks'
import { StorageBackendAdapter } from './backend'
import { Database } from './database'
import { ObjectAdminDeleteBatch, ObjectPromoted, ObjectRemoved, PurgeCdnCache } from './events'
import {
  MAX_KEYS_PER_S3_DELETE,
  MAX_OBJECTS_PER_DELETE_BATCH,
  MAX_OBJECTS_PER_REQUEST,
} from './limits'
import { StorageObjectLocator } from './locator'
import { ObjectStorage } from './object'
import type { Obj } from './schemas'

/** Stub the storage queue (v1: `vi.spyOn(ObjectAdminDeleteBatch, 'send')`). */
function stubProduce(error?: Error) {
  const produce = vi.fn()
  if (error) produce.mockRejectedValue(error)
  else produce.mockResolvedValue(undefined)
  setQueueForTesting({ produce })
  return produce
}

/** The one cleanup retry produced: an `ObjectAdminDeleteBatch` carrying `payload` (plus the
 * `region`/`$version` the message constructor stamps). */
function expectRetried(produce: ReturnType<typeof stubProduce>, payload: unknown) {
  expect(produce).toHaveBeenCalledOnce()
  const [message] = produce.mock.calls[0]
  expect(message).toBeInstanceOf(ObjectAdminDeleteBatch)
  expect(message.data).toEqual(payload)
}
const stamped = { region: expect.any(String), $version: 'v1' }

function purgesOf(produce: ReturnType<typeof stubProduce>) {
  return produce.mock.calls
    .flatMap(([input]) => input)
    .filter((message) => message instanceof PurgeCdnCache)
    .map((message) => message.data.purgeOptions)
}

function createObjectStorage({
  versioningStatus = 'ENABLED',
  findObject = vi.fn().mockResolvedValue({
    id: 'object-id',
    version: 'version-1',
  }),
  deleteObject = vi.fn().mockResolvedValue({
    deleted: {
      name: 'private/file.txt',
      version: 'version-1',
    },
  }),
  superUserDeleteObject = vi.fn().mockResolvedValue({
    deleted: {
      name: 'private/file.txt',
      version: 'version-1',
    },
  }),
  probeSuperUserDeleteObject = vi.fn().mockResolvedValue({
    deleted: {
      name: 'missing.txt',
      version: 'marker-version',
      is_delete_marker: true,
    },
  }),
  deleteObjectVersions = vi.fn(async (_bucketId: string, targets: unknown[]) => ({
    deleted: targets,
    promoted: [],
  })),
}: {
  versioningStatus?: string
  findObject?: ReturnType<typeof vi.fn>
  deleteObject?: ReturnType<typeof vi.fn>
  superUserDeleteObject?: ReturnType<typeof vi.fn>
  probeSuperUserDeleteObject?: ReturnType<typeof vi.fn>
  deleteObjectVersions?: ReturnType<typeof vi.fn>
} = {}) {
  const backend = {
    deleteObjectsDetailed: vi.fn(async (_bucket: string, keys: string[]) =>
      keys.map((key) => ({ key, outcome: 'DELETED' as 'DELETED' | 'FAILED' | 'UNKNOWN' }))
    ),
  } as unknown as StorageBackendAdapter
  const superUserDb = {
    waitObjectLock: vi.fn().mockResolvedValue(true),
    hasMigration: vi.fn().mockResolvedValue(true),
    findBucketById: vi.fn().mockResolvedValue({ versioning_status: versioningStatus }),
    findObject,
    deleteObject: superUserDeleteObject,
    withTransaction: vi.fn((fn: (db: unknown) => unknown) => fn(superUserDb)),
  }
  // The marker probe materializes the candidate as superuser, then asks the
  // caller's role which candidates it may delete.
  const permissionDb = {
    deleteObject,
    deleteObjectVersions,
    asSuperUser: vi.fn(() => ({ deleteObject: probeSuperUserDeleteObject })),
  }
  const scopedDb = {
    asSuperUser: vi.fn(() => superUserDb),
    testPermission: vi.fn((fn) => fn(permissionDb)),
  }
  const db = {
    tenantId: 'tenant-id',
    reqId: 'req-id',
    sbReqId: 'sb-req-id',
    tenant: vi.fn(() => ({ ref: 'tenant-id' })),
    withTransaction: vi.fn((fn) => fn(scopedDb)),
  } as unknown as Database
  const location = {
    getRootLocation: vi.fn(() => 'root-bucket'),
    getKeyLocation: vi.fn(({ tenantId, bucketId, objectName, version }) =>
      [tenantId, bucketId, objectName, version].filter(Boolean).join('/')
    ),
  } as unknown as StorageObjectLocator
  const storage = new ObjectStorage(backend, db, location, 'bucket')

  return {
    backend,
    db,
    deleteObject,
    deleteObjectVersions,
    findObject,
    location,
    probeSuperUserDeleteObject,
    storage,
    waitObjectLock: superUserDb.waitObjectLock,
  }
}

beforeEach(() => {
  // Purges are off unless a test turns them on, so the others never reach the queue.
  mergeConfig({ cdnActivePurgeEnabled: false })
})

describe('ObjectStorage.deleteObject', () => {
  afterEach(() => {
    vi.restoreAllMocks()
  })

  it.each([
    {
      version: 'version-1',
      versioningStatus: 'ENABLED',
      keys: [
        'tenant-id/bucket/private/file.txt/version-1',
        'tenant-id/bucket/private/file.txt/version-1.info',
      ],
    },
    { version: null, versioningStatus: 'DISABLED', keys: ['tenant-id/bucket/private/file.txt'] },
  ])(
    'retries the exact committed version when backend cleanup fails (version=$version)',
    async ({ version, versioningStatus, keys }) => {
      const row = { name: 'private/file.txt', version }
      const { backend, db, storage } = createObjectStorage({
        versioningStatus,
        findObject: vi.fn().mockResolvedValue({ id: 'object-id', version }),
        deleteObject: vi.fn().mockResolvedValue({ deleted: row }),
        superUserDeleteObject: vi.fn().mockResolvedValue({ deleted: row }),
      })
      const sendWebhook = spyOnWebhooks(ObjectRemoved).stub()
      const retry = stubProduce(new Error('queue down'))
      vi.mocked(backend.deleteObjectsDetailed).mockRejectedValue(new Error('backend down'))
      const transact = vi.mocked(db.withTransaction).getMockImplementation()!
      vi.mocked(db.withTransaction).mockImplementation(async (fn) => {
        const result = await transact(fn)
        expect(backend.deleteObjectsDetailed).not.toHaveBeenCalled()
        expect(retry).not.toHaveBeenCalled()
        expect(sendWebhook).not.toHaveBeenCalled()
        return result
      })

      // Cleanup failure is reported after the metadata deletion commits.
      await expect(storage.deleteObject(row.name)).rejects.toThrow('queue down')
      expect(backend.deleteObjectsDetailed).toHaveBeenCalledExactlyOnceWith('root-bucket', keys)
      expectRetried(retry, {
        tenant: { ref: 'tenant-id' },
        bucketId: 'bucket',
        objects: [row],
        reqId: 'req-id',
        sbReqId: 'sb-req-id',
        ...stamped,
      })
      expect(sendWebhook).toHaveBeenCalledOnce()
    }
  )

  it('retries the deleted version when only its TUS sidecar fails to delete', async () => {
    const { backend, storage } = createObjectStorage()
    spyOnWebhooks(ObjectRemoved).stub()
    const retry = stubProduce()
    vi.mocked(backend.deleteObjectsDetailed).mockImplementation(async (_bucket, keys) =>
      keys.map((key) => ({ key, outcome: key.endsWith('.info') ? 'FAILED' : 'DELETED' }))
    )

    await storage.deleteObject('private/file.txt', 'version-1')

    expectRetried(
      retry,
      expect.objectContaining({ objects: [{ name: 'private/file.txt', version: 'version-1' }] })
    )
  })

  it('retries the replaced physical version when SUSPENDED marker cleanup fails', async () => {
    const original = { id: 'old-id', name: 'private/file.txt', version: 'old-version' }
    const marker = {
      ...original,
      version: 'marker-version',
      is_delete_marker: true,
      replaced: { id: original.id, version: original.version, isDeleteMarker: false },
    }
    const { backend, storage } = createObjectStorage({
      versioningStatus: 'SUSPENDED',
      findObject: vi.fn().mockResolvedValue(original),
      deleteObject: vi.fn().mockResolvedValue({ deleted: original }),
      superUserDeleteObject: vi.fn().mockResolvedValue({ deleted: marker }),
    })
    const sendWebhook = spyOnWebhooks(ObjectRemoved).stub()
    const retry = stubProduce(new Error('queue down'))
    vi.mocked(backend.deleteObjectsDetailed).mockRejectedValue(new Error('backend down'))

    await expect(storage.deleteObject(original.name)).rejects.toThrow('queue down')

    expect(backend.deleteObjectsDetailed).toHaveBeenCalledExactlyOnceWith('root-bucket', [
      'tenant-id/bucket/private/file.txt/old-version',
      'tenant-id/bucket/private/file.txt/old-version.info',
    ])
    expectRetried(
      retry,
      expect.objectContaining({ objects: [{ name: original.name, version: original.version }] })
    )
    expect(sendWebhook).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({ name: original.name, version: original.version }),
      expect.any(Number)
    )
  })

  it('throws AccessDenied when the object exists but scoped delete is blocked by RLS', async () => {
    const { backend, deleteObject, findObject, storage } = createObjectStorage({
      deleteObject: vi.fn().mockResolvedValue({ deleted: undefined }),
    })

    await expect(storage.deleteObject('private/file.txt')).rejects.toMatchObject({
      code: ErrorCode.AccessDenied,
      httpStatusCode: 403,
      message: 'Access denied',
    })

    expect(findObject).toHaveBeenCalledWith(
      'bucket',
      'private/file.txt',
      'id,version,metadata,is_delete_marker,is_versioned,archived_at',
      {
        forUpdate: true,
        dontErrorOnEmpty: true,
      },
      undefined
    )
    expect(deleteObject).toHaveBeenCalledWith('bucket', 'private/file.txt', 'version-1', {
      skipPromotion: true,
      versioningStatus: 'ENABLED',
    })
    expect(backend.deleteObjectsDetailed).not.toHaveBeenCalled()
  })

  it('keeps true missing objects as NoSuchKey before attempting scoped delete', async () => {
    const { backend, deleteObject, storage } = createObjectStorage({
      findObject: vi.fn().mockRejectedValue(ERRORS.NoSuchKey('missing.txt')),
    })

    await expect(storage.deleteObject('missing.txt')).rejects.toMatchObject({
      code: ErrorCode.NoSuchKey,
      httpStatusCode: 404,
    })

    expect(deleteObject).not.toHaveBeenCalled()
    expect(backend.deleteObjectsDetailed).not.toHaveBeenCalled()
  })

  it('deletes and emits the explicitly removed version', async () => {
    const sendWebhook = spyOnWebhooks(ObjectRemoved).stub()
    const { backend, storage } = createObjectStorage()

    await storage.deleteObject('private/file.txt', 'version-1')

    expect(backend.deleteObjectsDetailed).toHaveBeenCalledExactlyOnceWith('root-bucket', [
      'tenant-id/bucket/private/file.txt/version-1',
      'tenant-id/bucket/private/file.txt/version-1.info',
    ])
    expect(sendWebhook).toHaveBeenCalledWith(
      expect.objectContaining({
        name: 'private/file.txt',
        version: 'version-1',
      }),
      expect.any(Number)
    )
  })

  it('authorizes legacy rows with a null version as an unversioned delete', async () => {
    const deleteObject = vi.fn().mockResolvedValue({
      deleted: {
        name: 'private/legacy.txt',
        version: null,
      },
    })
    const { storage } = createObjectStorage({
      findObject: vi.fn().mockResolvedValue({
        id: 'legacy-object-id',
        version: null,
      }),
      deleteObject,
    })

    await storage.deleteObject('private/legacy.txt')

    expect(deleteObject).toHaveBeenCalledWith('bucket', 'private/legacy.txt', null, {
      skipPromotion: true,
      versioningStatus: 'ENABLED',
    })
  })

  it('allows a versioned delete to create a marker for an absent key when the caller may delete it', async () => {
    const marker = {
      name: 'missing.txt',
      version: 'marker-version',
      metadata: null,
      is_delete_marker: true,
      is_versioned: true,
    }
    const deleteObject = vi.fn()
    const probeSuperUserDeleteObject = vi.fn().mockResolvedValue({ deleted: marker })
    const deleteObjectVersions = vi.fn().mockResolvedValue({ deleted: [marker], promoted: [] })
    const superUserDeleteObject = vi.fn().mockResolvedValue({ deleted: marker })
    const sendWebhook = spyOnWebhooks(ObjectRemoved).stub()
    const { backend, storage } = createObjectStorage({
      findObject: vi.fn().mockResolvedValue(undefined),
      deleteObject,
      superUserDeleteObject,
      probeSuperUserDeleteObject,
      deleteObjectVersions,
    })

    await storage.deleteObject('missing.txt')

    // The probe materializes the marker as superuser and asks the caller's
    // DELETE policy about it; the user-role delete probe is never used.
    expect(deleteObject).not.toHaveBeenCalled()
    expect(probeSuperUserDeleteObject).toHaveBeenCalledWith('bucket', 'missing.txt', undefined, {
      versioningStatus: 'ENABLED',
    })
    expect(deleteObjectVersions).toHaveBeenCalledWith(
      'bucket',
      [{ name: 'missing.txt', version: 'marker-version' }],
      { skipPromotion: true }
    )
    expect(superUserDeleteObject).toHaveBeenCalledWith('bucket', 'missing.txt', undefined, {
      versioningStatus: 'ENABLED',
    })
    expect(backend.deleteObjectsDetailed).not.toHaveBeenCalled()
    expect(sendWebhook).toHaveBeenCalledWith(
      expect.objectContaining({ name: 'missing.txt', version: 'marker-version' }),
      expect.any(Number)
    )
  })

  it('reports NoSuchKey when the caller may not delete the marker of an absent key', async () => {
    const deleteObject = vi.fn()
    const superUserDeleteObject = vi.fn()
    const { backend, storage } = createObjectStorage({
      findObject: vi.fn().mockResolvedValue(undefined),
      deleteObject,
      superUserDeleteObject,
      deleteObjectVersions: vi.fn().mockResolvedValue({ deleted: [], promoted: [] }),
    })

    await expect(storage.deleteObject('missing.txt')).rejects.toMatchObject({
      code: ErrorCode.NoSuchKey,
    })
    expect(superUserDeleteObject).not.toHaveBeenCalled()
    expect(backend.deleteObjectsDetailed).not.toHaveBeenCalled()
  })

  it('locks only the version when deleting a non-current version', async () => {
    spyOnWebhooks(ObjectRemoved).stub()
    const findObject = vi.fn().mockResolvedValue({
      id: 'object-id',
      version: 'v1',
      archived_at: '2026-01-01T00:00:00Z',
    })
    const { storage, waitObjectLock } = createObjectStorage({ findObject })

    await storage.deleteObject('private/file.txt', 'v1')

    expect(findObject).toHaveBeenNthCalledWith(
      1,
      'bucket',
      'private/file.txt',
      'archived_at',
      { dontErrorOnEmpty: true },
      'v1'
    )
    expect(waitObjectLock).toHaveBeenCalledWith('bucket', 'private/file.txt', 'v1', {
      timeout: 5000,
    })
    expect(findObject.mock.invocationCallOrder[0]).toBeLessThan(
      waitObjectLock.mock.invocationCallOrder[0]
    )
    expect(waitObjectLock.mock.invocationCallOrder[0]).toBeLessThan(
      findObject.mock.invocationCallOrder[1]
    )
    expect(findObject).toHaveBeenNthCalledWith(
      2,
      'bucket',
      'private/file.txt',
      'id,version,metadata,is_delete_marker,is_versioned,archived_at',
      { forUpdate: true, dontErrorOnEmpty: true },
      'v1'
    )
  })

  it('locks the key when deleting the current version', async () => {
    spyOnWebhooks(ObjectRemoved).stub()
    const { storage, waitObjectLock } = createObjectStorage({
      findObject: vi.fn().mockResolvedValue({ id: 'object-id', version: 'v2', archived_at: null }),
    })

    await storage.deleteObject('private/file.txt', 'v2')

    expect(waitObjectLock).toHaveBeenCalledWith('bucket', 'private/file.txt', undefined, {
      timeout: 5000,
    })
  })

  it('narrows the purge to just that version when the explicit versionId named an already-noncurrent row', async () => {
    spyOnWebhooks(ObjectRemoved).stub()
    mergeConfig({ cdnActivePurgeEnabled: true })
    const produce = stubProduce()
    const { storage } = createObjectStorage({
      findObject: vi.fn().mockResolvedValue({
        id: 'object-id',
        version: 'v1',
        archived_at: '2026-01-01T00:00:00Z',
      }),
      superUserDeleteObject: vi.fn().mockResolvedValue({
        deleted: {
          name: 'private/file.txt',
          version: 'v1',
          archived_at: '2026-01-01T00:00:00Z',
        },
      }),
    })

    await storage.deleteObject('private/file.txt', 'v1')

    expect(purgesOf(produce)).toEqual([
      {
        type: 'object-version',
        tenant: 'tenant-id',
        bucket: 'bucket',
        objectName: 'private/file.txt',
        versionId: 'v1',
      },
    ])
  })

  it('keeps the broad asset purge when the explicit versionId named the current row', async () => {
    spyOnWebhooks(ObjectRemoved).stub()
    mergeConfig({ cdnActivePurgeEnabled: true })
    const produce = stubProduce()
    const { storage } = createObjectStorage({
      findObject: vi.fn().mockResolvedValue({ id: 'object-id', version: 'v2', archived_at: null }),
      superUserDeleteObject: vi.fn().mockResolvedValue({
        deleted: { name: 'private/file.txt', version: 'v2', archived_at: null },
      }),
    })

    await storage.deleteObject('private/file.txt', 'v2')

    expect(purgesOf(produce)).toEqual([
      {
        type: 'object',
        tenant: 'tenant-id',
        bucket: 'bucket',
        objectName: 'private/file.txt',
      },
    ])
  })

  it('rejects with ResourceLocked when the version changes state before it is locked', async () => {
    const { deleteObject, storage } = createObjectStorage({
      findObject: vi.fn().mockResolvedValueOnce({ archived_at: null }).mockResolvedValueOnce({
        id: 'object-id',
        version: 'v2',
        archived_at: '2026-01-01T00:00:00Z',
      }),
    })

    await expect(storage.deleteObject('private/file.txt', 'v2')).rejects.toMatchObject({
      code: ErrorCode.ResourceLocked,
    })
    expect(deleteObject).not.toHaveBeenCalled()
  })

  it('reports a missing version before taking any lock', async () => {
    const { deleteObject, storage, waitObjectLock } = createObjectStorage({
      findObject: vi.fn().mockResolvedValue(undefined),
    })

    await expect(storage.deleteObject('private/file.txt', 'v9')).rejects.toMatchObject({
      code: ErrorCode.NoSuchKey,
    })
    expect(waitObjectLock).not.toHaveBeenCalled()
    expect(deleteObject).not.toHaveBeenCalled()
  })

  it('locks an absent key before authorizing its delete marker', async () => {
    const { findObject, probeSuperUserDeleteObject, storage, waitObjectLock } = createObjectStorage(
      {
        findObject: vi.fn().mockResolvedValue(undefined),
      }
    )

    await storage.deleteObject('missing.txt')

    expect(waitObjectLock).toHaveBeenCalledWith('bucket', 'missing.txt', undefined, {
      timeout: 5000,
    })
    expect(waitObjectLock.mock.invocationCallOrder[0]).toBeLessThan(
      findObject.mock.invocationCallOrder[0]
    )
    expect(findObject.mock.invocationCallOrder[0]).toBeLessThan(
      probeSuperUserDeleteObject.mock.invocationCallOrder[0]
    )
  })

  it("doesn't let a slow backend cleanup make this delete outrank a write that commits during it", async () => {
    // A monotonic counter in place of the real clock to prove call order
    let now = 1_700_000_000_000
    const dateNowSpy = vi.spyOn(Date, 'now').mockImplementation(() => now++)

    const sendWebhook = spyOnWebhooks(ObjectRemoved).stub()
    const { backend, storage } = createObjectStorage()

    let competingWriteApplyTime: number | undefined
    vi.mocked(backend.deleteObjectsDetailed).mockImplementation((_bucket, keys) => {
      competingWriteApplyTime = Date.now()
      return Promise.resolve(keys.map((key) => ({ key, outcome: 'DELETED' as const })))
    })

    try {
      await storage.deleteObject('private/file.txt')

      const [, appliedAt] = sendWebhook.mock.calls[0] as [unknown, number]
      expect(appliedAt).toBeLessThan(competingWriteApplyTime!)
    } finally {
      dateNowSpy.mockRestore()
    }
  })

  it('orders the promoted webhook strictly after its paired removal for the same key', async () => {
    const sendRemoved = spyOnWebhooks(ObjectRemoved).stub()
    const sendPromoted = spyOnWebhooks(ObjectPromoted).stub()
    const row = { name: 'private/file.txt', version: 'v2' }
    const promotedRow = { name: 'private/file.txt', version: 'v1', metadata: { size: 1 } }
    const { storage } = createObjectStorage({
      superUserDeleteObject: vi.fn().mockResolvedValue({ deleted: row, promoted: promotedRow }),
    })

    await storage.deleteObject(row.name)

    const [, removedApplyTime] = sendRemoved.mock.calls[0] as [unknown, number]
    const [, promotedApplyTime] = sendPromoted.mock.calls[0] as [unknown, number]
    // Both describe the same key at the same commit
    // the promoted row must win regardless of which webhook delivery lands last.
    expect(promotedApplyTime).toBe(removedApplyTime + 1)
  })
})

describe('ObjectStorage.deleteObjects', () => {
  const TARGET_COLUMNS = 'name,version,metadata,is_delete_marker,is_versioned,archived_at'

  type TargetRows = Obj[] | ((targets: { names: string[]; versions: unknown[] }) => Obj[])

  function createBulkDeleteFixture({
    versioningStatus = 'ENABLED',
    rows = [],
    permissionDeleteObjects = vi.fn().mockResolvedValue([]),
    permissionDeleteObjectVersions = vi.fn().mockResolvedValue({ deleted: [], promoted: [] }),
    probeSuperUserDeleteObjects = vi.fn(async (_bucketId: string, names: string[]) =>
      names.map((name) => ({ name, version: `marker-${name}`, is_delete_marker: true }) as Obj)
    ),
    superUserDeleteObjects = vi.fn().mockResolvedValue([]),
    superUserDeleteObjectVersions = vi.fn().mockResolvedValue({ deleted: [], promoted: [] }),
  }: {
    versioningStatus?: string
    rows?: TargetRows
    permissionDeleteObjects?: ReturnType<typeof vi.fn>
    permissionDeleteObjectVersions?: ReturnType<typeof vi.fn>
    probeSuperUserDeleteObjects?: ReturnType<typeof vi.fn>
    superUserDeleteObjects?: ReturnType<typeof vi.fn>
    superUserDeleteObjectVersions?: ReturnType<typeof vi.fn>
  } = {}) {
    const backend = {
      deleteObjectsDetailed: vi.fn(async (_bucket: string, keys: string[]) =>
        keys.map((key) => ({ key, outcome: 'DELETED' as 'DELETED' | 'FAILED' | 'UNKNOWN' }))
      ),
    } as unknown as StorageBackendAdapter
    // The marker probe materializes candidates as superuser, then asks the
    // caller's role (deleteObjectVersions) which of them it may delete.
    const permissionDb = {
      deleteObjects: permissionDeleteObjects,
      deleteObjectVersions: permissionDeleteObjectVersions,
      asSuperUser: vi.fn(() => ({ deleteObjects: probeSuperUserDeleteObjects })),
    }
    const superUserDb = {
      tenantId: 'tenant-id',
      tenant: vi.fn(() => ({ ref: 'tenant-id', host: 'localhost' })),
      hasMigration: vi.fn().mockResolvedValue(true),
      waitObjectLocks: vi.fn().mockResolvedValue(true),
      findBucketById: vi
        .fn()
        .mockResolvedValue({ id: 'bucket', versioning_status: versioningStatus }),
      findObjectTargets: vi.fn(
        async (_bucketId: string, targets: { names: string[]; versions: unknown[] }) =>
          typeof rows === 'function' ? rows(targets) : rows
      ),
      deleteObjects: superUserDeleteObjects,
      deleteObjectVersions: superUserDeleteObjectVersions,
      withTransaction: vi.fn((fn: (db: unknown) => unknown) => fn(superUserDb)),
    }
    const testPermission = vi.fn((fn: (db: unknown) => unknown) => fn(permissionDb))
    const scopedDb = {
      tenantId: 'tenant-id',
      tenant: vi.fn(() => ({ ref: 'tenant-id' })),
      testPermission,
      asSuperUser: vi.fn(() => superUserDb),
    }
    const db = {
      tenantId: 'tenant-id',
      reqId: 'req-id',
      sbReqId: 'sb-req-id',
      tenant: superUserDb.tenant,
      withTransaction: vi.fn((fn: (db: unknown) => unknown) => fn(scopedDb)),
    } as unknown as Database
    const location = {
      getRootLocation: vi.fn(() => 'root-bucket'),
      getKeyLocation: vi.fn(({ tenantId, bucketId, objectName, version }) =>
        [tenantId, bucketId, objectName, version].filter(Boolean).join('/')
      ),
    } as unknown as StorageObjectLocator
    const storage = new ObjectStorage(backend, db, location, 'bucket')

    return {
      backend,
      db,
      permissionDb,
      probeSuperUserDeleteObjects,
      storage,
      superUserDb,
      testPermission,
    }
  }

  it.each([
    { name: 'rejected', fail: () => Promise.reject(new Error('backend down')) },
    {
      name: 'a FAILED key outcome',
      fail: () => Promise.resolve([{ key: 'k', outcome: 'FAILED' as const }]),
    },
  ])('reports failed cleanup of committed content ($name)', async ({ fail }) => {
    const original = { name: 'a.txt', version: 'old-version', metadata: { size: 4 } } as Obj
    const marker = {
      ...original,
      version: 'marker',
      is_delete_marker: true,
      replaced: { id: 'old-id', version: 'old-version', isDeleteMarker: false },
    } as Obj
    const { backend, storage } = createBulkDeleteFixture({
      versioningStatus: 'SUSPENDED',
      rows: [original],
      permissionDeleteObjects: vi.fn().mockResolvedValue([original]),
      superUserDeleteObjects: vi.fn().mockResolvedValue([marker]),
    })
    const sendWebhook = spyOnWebhooks(ObjectRemoved).stub()
    const retry = stubProduce(new Error('queue down'))
    vi.mocked(backend.deleteObjectsDetailed).mockImplementation(fail)

    await expect(storage.deleteObjects(['a.txt'])).rejects.toThrow('queue down')
    expectRetried(retry, {
      tenant: { ref: 'tenant-id', host: 'localhost' },
      bucketId: 'bucket',
      objects: [{ name: 'a.txt', version: 'old-version' }],
      reqId: 'req-id',
      sbReqId: 'sb-req-id',
      ...stamped,
    })
    expect(sendWebhook).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        tenant: { ref: 'tenant-id', host: 'localhost' },
        name: 'a.txt',
        version: 'old-version',
      }),
      expect.any(Number)
    )
  })

  it('cleans only committed batches when a later batch fails to commit', async () => {
    const rowsFor = (names: string[]) =>
      names.map((name) => ({ name, version: `v-${name}` }) as Obj)
    const { backend, db, storage } = createBulkDeleteFixture({
      versioningStatus: 'DISABLED',
      rows: ({ names }) => rowsFor(names),
      permissionDeleteObjects: vi.fn((_bucketId, names: string[]) => rowsFor(names)),
      superUserDeleteObjects: vi.fn((_bucketId, names: string[]) => rowsFor(names)),
    })
    const sendWebhook = spyOnWebhooks(ObjectRemoved).stub()
    const retry = stubProduce()
    const transact = vi.mocked(db.withTransaction).getMockImplementation()!
    let batches = 0
    vi.mocked(db.withTransaction).mockImplementation(async (fn) => {
      const result = await transact(fn)
      if (++batches === 2) throw new Error('commit failed')
      return result
    })
    const names = Array.from({ length: MAX_OBJECTS_PER_DELETE_BATCH + 1 }, (_, i) => `key-${i}`)

    await expect(storage.deleteObjects(names)).rejects.toThrow('commit failed')

    expect(backend.deleteObjectsDetailed).toHaveBeenCalledOnce()
    expect(vi.mocked(backend.deleteObjectsDetailed).mock.calls[0][1]).toHaveLength(
      MAX_KEYS_PER_S3_DELETE
    )
    expect(sendWebhook).toHaveBeenCalledTimes(MAX_OBJECTS_PER_DELETE_BATCH)
    expect(retry).not.toHaveBeenCalled()
  })

  it('keeps versioned-object backend deletes within the S3 key limit', async () => {
    const sendWebhook = spyOnWebhooks(ObjectRemoved).stub()
    const rowsFor = (names: string[]) =>
      names.map((name) => ({ name, version: `version-${name}`, metadata: {} }) as Obj)
    const deleteObjects = vi.fn((_bucketId: string, names: string[]) => rowsFor(names))
    const { backend, storage, superUserDb, testPermission } = createBulkDeleteFixture({
      rows: (targets) => rowsFor(targets.names),
      permissionDeleteObjects: deleteObjects,
      superUserDeleteObjects: deleteObjects,
    })
    const objectNames = [...Array(MAX_OBJECTS_PER_REQUEST).keys()].map((i) => `object-${i}`)
    const batches = Math.ceil(MAX_OBJECTS_PER_REQUEST / MAX_OBJECTS_PER_DELETE_BATCH)

    const results = await storage.deleteObjects(objectNames)

    expect(results).toHaveLength(MAX_OBJECTS_PER_REQUEST)
    expect(superUserDb.waitObjectLocks).toHaveBeenCalledTimes(batches)
    for (const [keys] of superUserDb.waitObjectLocks.mock.calls) {
      expect(keys).toHaveLength(MAX_OBJECTS_PER_DELETE_BATCH)
    }
    expect(superUserDb.findObjectTargets).toHaveBeenCalledTimes(batches)
    expect(superUserDb.findObjectTargets).toHaveBeenCalledWith(
      'bucket',
      { names: expect.any(Array), versions: [] },
      TARGET_COLUMNS,
      { forUpdate: true }
    )
    expect(superUserDb.findObjectTargets.mock.invocationCallOrder[0]).toBeLessThan(
      testPermission.mock.invocationCallOrder[0]
    )
    expect(deleteObjects).toHaveBeenCalledTimes(2 * batches)
    expect(backend.deleteObjectsDetailed).toHaveBeenCalledTimes(batches)
    for (const [, keys] of vi.mocked(backend.deleteObjectsDetailed).mock.calls) {
      expect(keys).toHaveLength(MAX_KEYS_PER_S3_DELETE)
    }
    expect(sendWebhook).toHaveBeenCalledTimes(MAX_OBJECTS_PER_REQUEST)
  })

  it('takes the advisory locks, then the bucket status lock, then the row locks', async () => {
    spyOnWebhooks(ObjectRemoved).stub()
    const { storage, superUserDb } = createBulkDeleteFixture()

    await storage.deleteObjects(['b.txt', { path: 'a.txt', versionId: 'v1' }, 'a.txt', 'b.txt'])

    expect(superUserDb.waitObjectLocks).toHaveBeenCalledWith(
      [
        { bucketId: 'bucket', objectName: 'b.txt' },
        { bucketId: 'bucket', objectName: 'a.txt' },
      ],
      { timeout: 5000 }
    )
    expect(superUserDb.findBucketById).toHaveBeenCalledWith('bucket', 'id,versioning_status', {
      forShare: true,
      dontErrorOnEmpty: true,
    })
    expect(superUserDb.findObjectTargets).toHaveBeenCalledWith(
      'bucket',
      { names: ['b.txt', 'a.txt'], versions: [{ name: 'a.txt', version: 'v1' }] },
      TARGET_COLUMNS,
      { forUpdate: true }
    )
    const [locks, status, targets] = [
      superUserDb.waitObjectLocks,
      superUserDb.findBucketById,
      superUserDb.findObjectTargets,
    ].map((mock) => mock.mock.invocationCallOrder[0])
    expect(locks).toBeLessThan(status)
    expect(status).toBeLessThan(targets)
  })

  it('emits the hidden content version rather than the newly written delete marker', async () => {
    const sendWebhook = spyOnWebhooks(ObjectRemoved).stub()
    const original = {
      name: 'private/file.txt',
      version: 'content-version',
      metadata: { size: 4 },
      is_versioned: true,
      archived_at: null,
    } as Obj
    const marker = {
      name: original.name,
      version: 'marker-version',
      metadata: null,
      is_delete_marker: true,
      is_versioned: true,
    } as Obj
    const { storage } = createBulkDeleteFixture({
      rows: [original],
      permissionDeleteObjects: vi.fn().mockResolvedValue([original]),
      superUserDeleteObjects: vi.fn().mockResolvedValue([marker]),
    })

    await expect(storage.deleteObjects([original.name])).resolves.toEqual([marker])
    expect(sendWebhook).toHaveBeenCalledWith(
      expect.objectContaining({
        name: original.name,
        version: original.version,
        metadata: original.metadata,
      }),
      expect.any(Number)
    )
  })

  it('authorizes and writes delete markers for missing names in a bulk delete', async () => {
    spyOnWebhooks(ObjectRemoved).stub()
    const existing = {
      name: 'existing.txt',
      version: 'content-version',
      metadata: { size: 4 },
      is_versioned: true,
      archived_at: null,
    } as Obj
    const markers = ['existing.txt', 'missing.txt'].map(
      (name) =>
        ({
          name,
          version: `marker-${name}`,
          metadata: null,
          is_delete_marker: true,
          is_versioned: true,
        }) as Obj
    )
    const permissionDeleteObjects = vi.fn().mockResolvedValue([existing])
    const probeSuperUserDeleteObjects = vi.fn().mockResolvedValue([markers[1]])
    const permissionDeleteObjectVersions = vi.fn().mockResolvedValue({
      deleted: [markers[1]],
      promoted: [],
    })
    const superUserDeleteObjects = vi.fn().mockResolvedValue(markers)
    const { storage } = createBulkDeleteFixture({
      rows: [existing],
      permissionDeleteObjects,
      permissionDeleteObjectVersions,
      probeSuperUserDeleteObjects,
      superUserDeleteObjects,
    })

    await expect(storage.deleteObjects(['existing.txt', 'missing.txt'])).resolves.toEqual(markers)

    expect(permissionDeleteObjects).toHaveBeenCalledWith('bucket', ['existing.txt'], 'name', {
      skipDeleteMarkers: true,
    })
    expect(probeSuperUserDeleteObjects).toHaveBeenCalledWith('bucket', ['missing.txt'], 'name', {
      versioningStatus: 'ENABLED',
    })
    expect(permissionDeleteObjectVersions).toHaveBeenCalledWith(
      'bucket',
      [{ name: 'missing.txt', version: 'marker-missing.txt' }],
      { skipPromotion: true }
    )
    expect(superUserDeleteObjects).toHaveBeenCalledWith(
      'bucket',
      ['existing.txt', 'missing.txt'],
      'name',
      { versioningStatus: 'ENABLED' }
    )
  })

  it('drops only the missing name whose marker the caller may not delete', async () => {
    spyOnWebhooks(ObjectRemoved).stub()
    const existing = {
      name: 'existing.txt',
      version: 'content-version',
      metadata: { size: 4 },
      archived_at: null,
    } as Obj
    const allowedMarker = {
      name: 'allowed.txt',
      version: 'marker-allowed.txt',
      is_delete_marker: true,
    } as Obj
    const permissionDeleteObjects = vi.fn().mockResolvedValue([existing])
    // The caller's DELETE policy filters the materialized candidates: only
    // allowed.txt survives, denied.txt is dropped without an error.
    const permissionDeleteObjectVersions = vi.fn().mockResolvedValue({
      deleted: [allowedMarker],
      promoted: [],
    })
    const superUserDeleteObjects = vi.fn().mockResolvedValue([existing, allowedMarker])
    const { probeSuperUserDeleteObjects, storage } = createBulkDeleteFixture({
      rows: [existing],
      permissionDeleteObjects,
      permissionDeleteObjectVersions,
      superUserDeleteObjects,
    })

    await expect(
      storage.deleteObjects(['existing.txt', 'denied.txt', 'allowed.txt'])
    ).resolves.toEqual([existing, allowedMarker])

    expect(probeSuperUserDeleteObjects).toHaveBeenCalledTimes(1)
    expect(probeSuperUserDeleteObjects).toHaveBeenCalledWith(
      'bucket',
      ['denied.txt', 'allowed.txt'],
      'name',
      { versioningStatus: 'ENABLED' }
    )
    expect(permissionDeleteObjectVersions).toHaveBeenCalledWith(
      'bucket',
      [
        { name: 'denied.txt', version: 'marker-denied.txt' },
        { name: 'allowed.txt', version: 'marker-allowed.txt' },
      ],
      { skipPromotion: true }
    )
    expect(superUserDeleteObjects).toHaveBeenCalledWith(
      'bucket',
      ['existing.txt', 'allowed.txt'],
      'name',
      { versioningStatus: 'ENABLED' }
    )
  })

  it('authorizes all missing names in a constant number of probe statements', async () => {
    spyOnWebhooks(ObjectRemoved).stub()
    const markers = ['a.txt', 'b.txt'].map(
      (name) => ({ name, version: `marker-${name}`, is_delete_marker: true }) as Obj
    )
    const permissionDeleteObjects = vi.fn()
    const permissionDeleteObjectVersions = vi.fn().mockResolvedValue({
      deleted: markers,
      promoted: [],
    })
    const superUserDeleteObjects = vi.fn().mockResolvedValue(markers)
    const { probeSuperUserDeleteObjects, storage } = createBulkDeleteFixture({
      permissionDeleteObjects,
      permissionDeleteObjectVersions,
      superUserDeleteObjects,
    })

    await expect(storage.deleteObjects(['a.txt', 'b.txt'])).resolves.toEqual(markers)

    // No existing rows: the caller-role deleteObjects probe never runs; the
    // marker probe is one candidate write plus one filtered delete.
    expect(permissionDeleteObjects).not.toHaveBeenCalled()
    expect(probeSuperUserDeleteObjects).toHaveBeenCalledTimes(1)
    expect(permissionDeleteObjectVersions).toHaveBeenCalledTimes(1)
  })

  it('rethrows failures from the delete-marker probe', async () => {
    const { storage } = createBulkDeleteFixture({
      probeSuperUserDeleteObjects: vi.fn().mockRejectedValue(new Error('connection lost')),
    })

    await expect(storage.deleteObjects(['missing.txt'])).rejects.toThrow('connection lost')
  })

  it('skips delete-marker probes for missing names on a DISABLED bucket', async () => {
    spyOnWebhooks(ObjectRemoved).stub()
    const existing = { name: 'existing.txt', version: 'v1', metadata: {}, archived_at: null } as Obj
    const permissionDeleteObjects = vi.fn().mockResolvedValue([existing])
    const superUserDeleteObjects = vi.fn().mockResolvedValue([existing])
    const { storage } = createBulkDeleteFixture({
      versioningStatus: 'DISABLED',
      rows: [existing],
      permissionDeleteObjects,
      superUserDeleteObjects,
    })

    await expect(storage.deleteObjects(['existing.txt', 'missing.txt'])).resolves.toEqual([
      existing,
    ])
    expect(permissionDeleteObjects).toHaveBeenCalledTimes(1)
    expect(superUserDeleteObjects).toHaveBeenCalledWith('bucket', ['existing.txt'], 'name', {
      versioningStatus: 'DISABLED',
    })
  })

  it('hard-deletes exact versions and removes their backend content', async () => {
    spyOnWebhooks(ObjectRemoved).stub()
    mergeConfig({ cdnActivePurgeEnabled: true })
    const produce = stubProduce()
    const archived = {
      name: 'a.txt',
      version: 'v1',
      metadata: {},
      archived_at: '2026-01-01T00:00:00Z',
    } as Obj
    const current = { name: 'a.txt', version: 'v2', metadata: {}, archived_at: null } as Obj
    const permissionDeleteObjectVersions = vi.fn().mockResolvedValue({
      deleted: [archived],
      promoted: [],
    })
    const superUserDeleteObjectVersions = vi.fn().mockResolvedValue({
      deleted: [archived],
      promoted: [],
    })
    const { backend, storage, superUserDb } = createBulkDeleteFixture({
      rows: [archived, current],
      permissionDeleteObjectVersions,
      superUserDeleteObjectVersions,
    })

    await expect(storage.deleteObjects([{ path: 'a.txt', versionId: 'v1' }])).resolves.toEqual([
      archived,
    ])

    expect(superUserDb.deleteObjects).not.toHaveBeenCalled()
    expect(permissionDeleteObjectVersions).toHaveBeenCalledWith(
      'bucket',
      [{ name: 'a.txt', version: 'v1' }],
      { skipPromotion: true }
    )
    expect(superUserDeleteObjectVersions).toHaveBeenCalledWith('bucket', [
      { name: 'a.txt', version: 'v1' },
    ])
    expect(backend.deleteObjectsDetailed).toHaveBeenCalledWith('root-bucket', [
      'tenant-id/bucket/a.txt/v1',
      'tenant-id/bucket/a.txt/v1.info',
    ])
    // The deleted row was already noncurrent - the purge narrows to just its
    // own version's cache entry instead of the whole asset tag.
    expect(purgesOf(produce)).toEqual([
      {
        type: 'object-version',
        tenant: 'tenant-id',
        bucket: 'bucket',
        objectName: 'a.txt',
        versionId: 'v1',
      },
    ])
  })

  it('promotes the row left behind by an explicit version delete and emits ObjectPromoted', async () => {
    const sendWebhook = spyOnWebhooks(ObjectRemoved).stub()
    const sendPromotedWebhook = spyOnWebhooks(ObjectPromoted).stub()
    mergeConfig({ cdnActivePurgeEnabled: true })
    const produce = stubProduce()
    const current = {
      name: 'a.txt',
      version: 'v2',
      metadata: { size: 2 },
      archived_at: null,
    } as Obj
    const promoted = {
      name: 'a.txt',
      version: 'v1',
      metadata: { size: 1 },
      archived_at: null,
    } as Obj
    const permissionDeleteObjectVersions = vi.fn().mockResolvedValue({
      deleted: [current],
      promoted: [],
    })
    const superUserDeleteObjectVersions = vi.fn().mockResolvedValue({
      deleted: [current],
      promoted: [promoted],
    })
    const { storage } = createBulkDeleteFixture({
      rows: [current],
      permissionDeleteObjectVersions,
      superUserDeleteObjectVersions,
    })

    await storage.deleteObjects([{ path: 'a.txt', versionId: 'v2' }])

    // deleteObjectVersions resolves the next-current row itself
    // this layer just has to dispatch it as ObjectPromoted once that transaction commits.
    expect(sendPromotedWebhook).toHaveBeenCalledWith(
      expect.objectContaining({
        name: 'a.txt',
        bucketId: 'bucket',
        version: 'v1',
        metadata: { size: 1 },
        bytesChanged: 0,
        objectsChanged: 0,
      }),
      expect.any(Number)
    )

    // Both describe the same key at the same commit
    // the promoted row must win regardless of which webhook delivery lands last.
    const [, removedApplyTime] = sendWebhook.mock.calls[0] as [unknown, number]
    const [, promotedApplyTime] = sendPromotedWebhook.mock.calls[0] as [unknown, number]
    expect(promotedApplyTime).toBe(removedApplyTime + 1)

    // The caller named v2 explicitly, but it was still the current row
    // the purge must stay broad, not narrow to just v2's cache entry.

    const broad = { type: 'object', tenant: 'tenant-id', bucket: 'bucket', objectName: 'a.txt' }
    expect(purgesOf(produce)).toEqual([broad, broad])
  })

  it("doesn't let a slow backend cleanup make this delete outrank a write that commits during it", async () => {
    let now = 1_700_000_000_000
    const dateNowSpy = vi.spyOn(Date, 'now').mockImplementation(() => now++)

    const sendWebhook = spyOnWebhooks(ObjectRemoved).stub()
    const rowsFor = (names: string[]) =>
      names.map((name) => ({ name, version: `v-${name}` }) as Obj)
    const { backend, storage } = createBulkDeleteFixture({
      versioningStatus: 'DISABLED',
      rows: ({ names }) => rowsFor(names),
      permissionDeleteObjects: vi.fn((_bucketId, names: string[]) => rowsFor(names)),
      superUserDeleteObjects: vi.fn((_bucketId, names: string[]) => rowsFor(names)),
    })

    let competingWriteApplyTime: number | undefined
    vi.mocked(backend.deleteObjectsDetailed).mockImplementation((_bucket, keys) => {
      // Stands in for an unrelated write that commits to this same key
      // while the backend cleanup below is still in flight.
      competingWriteApplyTime = Date.now()
      return Promise.resolve(keys.map((key) => ({ key, outcome: 'DELETED' as const })))
    })

    try {
      await storage.deleteObjects(['a.txt'])

      const [, appliedAt] = sendWebhook.mock.calls[0] as [unknown, number]
      expect(appliedAt).toBeLessThan(competingWriteApplyTime!)
    } finally {
      dateNowSpy.mockRestore()
    }
  })

  it('sends no webhook if the transaction fails to commit after its callback resolves', async () => {
    const sendWebhook = spyOnWebhooks(ObjectRemoved).stub()
    const archived = {
      name: 'a.txt',
      version: 'v1',
      metadata: {},
      archived_at: '2026-01-01T00:00:00Z',
    } as Obj
    const permissionDeleteObjectVersions = vi.fn().mockResolvedValue({
      deleted: [archived],
      promoted: [],
    })
    const superUserDeleteObjectVersions = vi.fn().mockResolvedValue({
      deleted: [archived],
      promoted: [],
    })
    const { storage, superUserDb } = createBulkDeleteFixture({
      rows: [archived],
      permissionDeleteObjectVersions,
      superUserDeleteObjectVersions,
    })

    superUserDb.withTransaction = vi.fn(async (fn: (db: unknown) => unknown) => {
      await fn(superUserDb)
      throw new Error('commit failed')
    })

    await expect(storage.deleteObjects([{ path: 'a.txt', versionId: 'v1' }])).rejects.toThrow(
      'commit failed'
    )

    expect(sendWebhook).not.toHaveBeenCalled()
  })
})
