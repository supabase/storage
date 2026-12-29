import { ErrorCode } from '@internal/errors'
import { logger, logSchema } from '@internal/monitoring'
import { setQueueForTesting } from '@internal/queue'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { StorageBackendAdapter } from './backend'
import { Database } from './database'
import { ObjectAdminDelete } from './events'
import { StorageObjectLocator } from './locator'
import { ObjectStorage } from './object'

function createVersionedMove(
  deleteResult: object | undefined,
  sourceVersion: string | null = 'source-version'
) {
  const stopAfterAuthorization = new Error('stop after authorization')
  setQueueForTesting({ produce: vi.fn().mockResolvedValue(undefined) })
  const permissionObject = {
    id: 'source-id',
    version: sourceVersion,
    metadata: { size: 4 },
    user_metadata: null,
  }
  const permissionDb = {
    findObject: vi.fn().mockResolvedValue(permissionObject),
    upsertObject: vi.fn().mockResolvedValue({ id: 'destination-id' }),
    deleteObject: vi.fn().mockResolvedValue({ deleted: deleteResult }),
    updateObject: vi.fn(),
    waitObjectLocks: vi.fn().mockResolvedValue(true),
    asSuperUser: vi.fn(),
  }
  const superUserDb = {
    findBucketsById: vi.fn(async (bucketIds: string[]) =>
      bucketIds.map((id) => ({ id, versioning_status: 'ENABLED' }))
    ),
    findObject: vi.fn(async (_bucketId: string, objectName: string, columns: string) =>
      columns === 'is_delete_marker'
        ? objectName === 'existing.txt'
          ? permissionObject
          : undefined
        : permissionObject
    ),
    withTransaction: vi.fn(),
  }
  permissionDb.asSuperUser.mockReturnValue(superUserDb)
  const db = {
    tenantId: 'tenant-id',
    tenant: vi.fn(() => ({ ref: 'tenant-id' })),
    asSuperUser: vi.fn(() => superUserDb),
    testPermission: vi.fn((fn) => fn(permissionDb)),
  } as unknown as Database
  const location = {
    getRootLocation: vi.fn(() => 'root-bucket'),
    getKeyLocation: vi.fn(
      ({ bucketId, objectName }: { bucketId: string; objectName: string }) =>
        `${bucketId}/${objectName}`
    ),
  } as unknown as StorageObjectLocator
  const backend = {
    copyObject: vi.fn().mockRejectedValue(stopAfterAuthorization),
  } as unknown as StorageBackendAdapter
  const storage = new ObjectStorage(backend, db, location, 'source-bucket')
  return { permissionDb, storage, stopAfterAuthorization, superUserDb }
}

describe('ObjectStorage.moveObject versioned authorization', () => {
  afterEach(() => vi.restoreAllMocks())

  it('checks destination INSERT and source DELETE instead of source UPDATE', async () => {
    const logSpy = vi.spyOn(logSchema, 'error')
    const { permissionDb, storage, stopAfterAuthorization, superUserDb } = createVersionedMove({
      id: 'source-id',
    })

    await expect(
      storage.moveObject('file.txt', 'destination-bucket', 'new.txt', 'standard', 'owner-id')
    ).rejects.toBe(stopAfterAuthorization)

    expect(permissionDb.upsertObject).toHaveBeenCalledWith(
      expect.objectContaining({ bucket_id: 'destination-bucket', name: 'new.txt' }),
      { versioningStatus: 'ENABLED', currentVersion: true }
    )
    expect(permissionDb.deleteObject).toHaveBeenCalledWith(
      'source-bucket',
      'file.txt',
      'source-version',
      { skipPromotion: true, versioningStatus: 'ENABLED', owner: 'owner-id' }
    )
    expect(permissionDb.updateObject).not.toHaveBeenCalled()
    expect(superUserDb.withTransaction).not.toHaveBeenCalled()
    expect(logSpy).not.toHaveBeenCalled()
  })

  it('authorizes before the backend copy under advisory locks, without status locks', async () => {
    const { permissionDb, storage, stopAfterAuthorization, superUserDb } = createVersionedMove({
      id: 'source-id',
    })

    await expect(
      storage.moveObject('file.txt', 'destination-bucket', 'new.txt', 'standard', 'owner-id')
    ).rejects.toBe(stopAfterAuthorization)

    expect(permissionDb.waitObjectLocks).toHaveBeenCalledWith(
      [
        { bucketId: 'source-bucket', objectName: 'file.txt' },
        { bucketId: 'destination-bucket', objectName: 'new.txt' },
      ],
      { timeout: 5000 }
    )
    expect(superUserDb.findBucketsById).toHaveBeenCalledWith(
      ['source-bucket', 'destination-bucket'],
      'id,versioning_status',
      { forShare: false }
    )
  })

  it('rejects the move when source DELETE is denied by RLS', async () => {
    const { storage } = createVersionedMove(undefined)

    await expect(
      storage.moveObject('file.txt', 'destination-bucket', 'new.txt', 'standard', 'owner-id')
    ).rejects.toMatchObject({ code: ErrorCode.AccessDenied })
  })

  it('targets a legacy null-version row in the source DELETE permission check', async () => {
    const { permissionDb, storage, stopAfterAuthorization } = createVersionedMove(
      { id: 'source-id' },
      null
    )

    await expect(
      storage.moveObject('file.txt', 'destination-bucket', 'new.txt', 'standard', 'owner-id')
    ).rejects.toBe(stopAfterAuthorization)

    expect(permissionDb.deleteObject).toHaveBeenCalledWith('source-bucket', 'file.txt', null, {
      skipPromotion: true,
      versioningStatus: 'ENABLED',
      owner: 'owner-id',
    })
  })

  it('uses the existing update permission check for a same-path move without a version', async () => {
    const { permissionDb, storage } = createVersionedMove({ id: 'source-id' })

    await expect(
      storage.moveObject('file.txt', 'source-bucket', 'file.txt', 'standard', 'owner-id')
    ).resolves.toEqual({
      destObject: {
        id: 'source-id',
        name: 'file.txt',
        bucket_id: 'source-bucket',
        version: 'source-version',
        metadata: { size: 4 },
        user_metadata: null,
      },
    })

    expect(permissionDb.findObject).toHaveBeenCalledWith(
      'source-bucket',
      'file.txt',
      'id, version, metadata, user_metadata',
      { excludeDeleteMarkers: true },
      undefined
    )
    expect(permissionDb.updateObject).toHaveBeenCalledOnce()
    expect(permissionDb.upsertObject).not.toHaveBeenCalled()
    expect(permissionDb.deleteObject).not.toHaveBeenCalled()
  })

  it('omits metadata columns from the pre-copy source read on unversioned non-noop moves', async () => {
    const { permissionDb, storage, stopAfterAuthorization, superUserDb } = createVersionedMove({
      id: 'source-id',
    })
    superUserDb.findBucketsById.mockImplementation(async (bucketIds: string[]) =>
      bucketIds.map((id) => ({ id, versioning_status: 'DISABLED' }))
    )

    await expect(
      storage.moveObject('file.txt', 'destination-bucket', 'new.txt', 'standard', 'owner-id')
    ).rejects.toBe(stopAfterAuthorization)

    expect(permissionDb.findObject).toHaveBeenCalledWith(
      'source-bucket',
      'file.txt',
      'id, version',
      { excludeDeleteMarkers: true },
      undefined
    )
    expect(permissionDb.updateObject).toHaveBeenCalledOnce()
  })

  it('rejects a versioned move when a distinct destination already exists', async () => {
    const { storage } = createVersionedMove({ id: 'source-id' })

    await expect(
      storage.moveObject('source.txt', 'destination-bucket', 'existing.txt', 'standard', 'owner-id')
    ).rejects.toMatchObject({ code: ErrorCode.KeyAlreadyExists })
  })

  function createVersionedMoveExecution({
    destinationStatus = 'SUSPENDED',
    commitError,
    committedRow,
  }: {
    destinationStatus?: 'ENABLED' | 'SUSPENDED'
    commitError?: Error
    committedRow?: object
  } = {}) {
    const adminDelete = vi.fn().mockResolvedValue(undefined)
    setQueueForTesting({ produce: adminDelete })
    const sourceObject = {
      id: 'source-id',
      version: 'source-version',
      metadata: { size: 4 },
      user_metadata: null,
    }
    const permissionDb = {
      findObject: vi.fn().mockResolvedValue(sourceObject),
      upsertObject: vi.fn().mockResolvedValue({ id: 'destination-id' }),
      deleteObject: vi.fn().mockResolvedValue({ deleted: sourceObject }),
      waitObjectLocks: vi.fn().mockResolvedValue(true),
      asSuperUser: vi.fn(),
    }
    const preflightSuperUserDb = {
      findBucketsById: vi.fn(async (bucketIds: string[]) =>
        bucketIds.map((id) => ({ id, versioning_status: 'ENABLED' }))
      ),
      findObject: vi.fn().mockResolvedValue(undefined),
    }
    permissionDb.asSuperUser.mockReturnValue(preflightSuperUserDb)
    const lockedSuperUserDb = {
      findBucketsById: vi.fn(async (bucketIds: string[]) =>
        bucketIds.map((id) => ({
          id,
          versioning_status: id === 'source-bucket' ? 'ENABLED' : destinationStatus,
        }))
      ),
      waitObjectLocks: vi.fn().mockResolvedValue(true),
      findObject: vi.fn().mockResolvedValueOnce(sourceObject).mockResolvedValueOnce(undefined),
      asCaller: () => db,
      deleteObject: vi.fn().mockResolvedValue({ deleted: sourceObject }),
      upsertObject: vi.fn().mockResolvedValue({ id: 'destination-id' }),
    }
    const committedVersionDb = {
      waitObjectLock: vi.fn().mockResolvedValue(true),
      findObject: vi.fn().mockResolvedValue(committedRow),
    }
    let transactionCalls = 0
    // The move writes in one superuser transaction; checkCommittedVersion runs its
    // locked lookup in a second superuser transaction after an ambiguous commit.
    const superUserDb = {
      findObject: vi.fn().mockResolvedValue(sourceObject),
      withTransaction: vi.fn(async (fn: (db: unknown) => Promise<unknown>) => {
        transactionCalls += 1
        if (transactionCalls === 1) {
          const result = await fn(lockedSuperUserDb)
          if (commitError) {
            throw commitError
          }
          return result
        }
        return fn(committedVersionDb)
      }),
    }
    const db = {
      tenantId: 'tenant-id',
      tenant: vi.fn(() => ({ ref: 'tenant-id' })),
      asSuperUser: vi.fn(() => superUserDb),
      testPermission: vi.fn((fn) => fn(permissionDb)),
    } as unknown as Database
    const backend = {
      copyObject: vi.fn().mockResolvedValue(undefined),
      headObject: vi.fn().mockResolvedValue({ size: 4 }),
    } as unknown as StorageBackendAdapter
    const location = {
      getRootLocation: vi.fn(() => 'root-bucket'),
      getKeyLocation: vi.fn(({ bucketId, objectName }) => `${bucketId}/${objectName}`),
    } as unknown as StorageObjectLocator
    const storage = new ObjectStorage(backend, db, location, 'source-bucket')
    return { adminDelete, committedVersionDb, lockedSuperUserDb, superUserDb, storage }
  }

  it('rejects execution when ENABLED changes to SUSPENDED after authorization', async () => {
    const { adminDelete, committedVersionDb, lockedSuperUserDb, superUserDb, storage } =
      createVersionedMoveExecution()

    await expect(
      storage.moveObject('source.txt', 'destination-bucket', 'destination.txt', 'standard')
    ).rejects.toMatchObject({ code: ErrorCode.ResourceLocked })
    expect(lockedSuperUserDb.waitObjectLocks).toHaveBeenCalledTimes(1)
    expect(lockedSuperUserDb.waitObjectLocks).toHaveBeenCalledWith(
      [
        { bucketId: 'source-bucket', objectName: 'source.txt' },
        { bucketId: 'destination-bucket', objectName: 'destination.txt' },
      ],
      { timeout: 5000 }
    )
    expect(lockedSuperUserDb.findBucketsById).toHaveBeenCalledWith(
      ['source-bucket', 'destination-bucket'],
      'id,versioning_status',
      { forShare: true }
    )
    expect(lockedSuperUserDb.waitObjectLocks.mock.invocationCallOrder[0]).toBeLessThan(
      lockedSuperUserDb.findBucketsById.mock.invocationCallOrder[0]
    )
    // ResourceLocked threw before any write or COMMIT was attempted, so cleanup
    // removes the copied bytes directly without re-locking the destination.
    expect(superUserDb.withTransaction).toHaveBeenCalledTimes(1)
    expect(committedVersionDb.waitObjectLock).not.toHaveBeenCalled()
    expect(committedVersionDb.findObject).not.toHaveBeenCalled()
    // The rejected transaction must reach the surrounding catch, which cleans
    // up the destination bytes copied before the transaction started.
    expect(adminDelete).toHaveBeenCalledOnce()
    const [cleanup] = adminDelete.mock.calls[0]
    expect(cleanup).toBeInstanceOf(ObjectAdminDelete)
    expect(cleanup.data).toEqual(
      expect.objectContaining({ name: 'destination.txt', bucketId: 'destination-bucket' })
    )
  })

  it('verifies the destination under the object lock when committing the move fails', async () => {
    const commitError = new Error('Connection terminated unexpectedly')
    const { adminDelete, committedVersionDb, superUserDb, storage } = createVersionedMoveExecution({
      destinationStatus: 'ENABLED',
      commitError,
      committedRow: { id: 'destination-id' },
    })

    await expect(
      storage.moveObject('source.txt', 'destination-bucket', 'destination.txt', 'standard')
    ).rejects.toBe(commitError)

    expect(superUserDb.withTransaction).toHaveBeenCalledTimes(2)
    expect(superUserDb.withTransaction).toHaveBeenNthCalledWith(2, expect.any(Function), {
      isolation: 'read committed',
    })
    expect(committedVersionDb.waitObjectLock).toHaveBeenCalledWith(
      'destination-bucket',
      'destination.txt',
      undefined,
      { timeout: 5000 }
    )
    expect(committedVersionDb.waitObjectLock.mock.invocationCallOrder[0]).toBeLessThan(
      committedVersionDb.findObject.mock.invocationCallOrder[0]
    )
    expect(adminDelete).not.toHaveBeenCalled()
  })

  it('surfaces the move error when cleaning up the copied destination also fails', async () => {
    const { adminDelete, storage } = createVersionedMoveExecution()
    const cleanupError = new Error('Backend did not confirm deletion of 2 of 2 keys')
    adminDelete.mockRejectedValue(cleanupError)
    const logSpy = vi.spyOn(logSchema, 'error').mockImplementation(() => undefined)

    await expect(
      storage.moveObject('source.txt', 'destination-bucket', 'destination.txt', 'standard')
    ).rejects.toMatchObject({ code: ErrorCode.ResourceLocked })
    expect(adminDelete).toHaveBeenCalledOnce()
    expect(logSpy).toHaveBeenCalledWith(
      logger,
      'Failed to queue uncommitted object bytes for deletion',
      expect.objectContaining({
        type: 'event',
        error: cleanupError,
        project: 'tenant-id',
      })
    )
  })
})
