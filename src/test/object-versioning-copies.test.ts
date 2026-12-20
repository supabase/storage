import { randomUUID } from 'node:crypto'
import { Readable } from 'node:stream'
import { mergeConfig } from '../config'
import { logger, logSchema } from '../internal/monitoring'
import { ObjectAdminDelete, ObjectCreatedCopyEvent, PurgeCdnCache } from '../storage/events'
import { spyOnSend } from './common'
import { useStorage, withDeleteEnabled } from './utils/storage'

describe('object versioning - copyObject', () => {
  const tHelper = useStorage()
  let bucketId: string
  let sourceName: string
  let destName: string

  beforeEach(async () => {
    mergeConfig({ cdnActivePurgeEnabled: true })
    bucketId = `versioning-copies-${randomUUID()}`
    sourceName = `copy-src-${randomUUID()}.txt`
    destName = `copy-dst-${randomUUID()}.txt`
    await tHelper.database.createBucket({
      id: bucketId,
      name: bucketId,
      versioning_status: 'ENABLED',
    })
  })

  afterEach(async () => {
    await withDeleteEnabled(tHelper.database.connection, async (transaction) => {
      await transaction.query('DELETE FROM storage.objects WHERE bucket_id = $1', [bucketId])
      await transaction.query('DELETE FROM storage.buckets WHERE id = $1', [bucketId])
    })
  })

  async function upload(objectName: string, isUpsert: boolean, content: string) {
    const upload = await tHelper.uploader.upload({
      bucketId,
      objectName,
      uploadType: 'standard',
      isUpsert,
      file: {
        body: Readable.from(Buffer.from(content)),
        mimeType: 'text/plain',
        cacheControl: 'no-cache',
        isTruncated: () => false,
      },
    })
    return upload.obj.version as string
  }

  it('ENABLED: copying onto a destination with existing history reports the full new size, nothing replaced', async () => {
    const content = 'source content'
    await upload(sourceName, false, content)
    await upload(destName, false, 'destination v1')
    await upload(destName, true, 'destination v2')

    const createdSpy = vi.spyOn(ObjectCreatedCopyEvent, 'sendWebhook')
    const purgeSpy = spyOnSend(PurgeCdnCache).mockResolvedValue(undefined)
    try {
      await tHelper.storage.from(bucketId).copyObject({
        sourceKey: sourceName,
        destinationBucket: bucketId,
        destinationKey: destName,
        upsert: true,
        uploadType: 'standard',
      })

      // ENABLED never reuses a row in place - the destination's prior
      // current version is archived, not replaced, so there's nothing to net out.
      expect(createdSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          bytesChanged: content.length,
          objectsChanged: 1,
        }),
        expect.any(Number)
      )
      const sent = createdSpy.mock.calls[0][0] as unknown as { replacedObject?: unknown }
      expect(sent.replacedObject).toBeUndefined()

      // The destination key had a live object before this copy - even though
      // ENABLED archived rather than replaced it in place, Smart CDN V2 was
      // still serving its bytes at this key and must be purged.
      expect(purgeSpy).toHaveBeenCalled()
    } finally {
      createdSpy.mockRestore()
    }
  })

  it('ENABLED: copying onto a brand new destination triggers no purge', async () => {
    await upload(sourceName, false, 'source content')

    const purgeSpy = spyOnSend(PurgeCdnCache).mockResolvedValue(undefined)
    await tHelper.storage.from(bucketId).copyObject({
      sourceKey: sourceName,
      destinationBucket: bucketId,
      destinationKey: destName,
      upsert: true,
      uploadType: 'standard',
    })

    // Nothing was ever cached at a key that never had an object, so there's
    // nothing for the CDN to invalidate.
    expect(purgeSpy).not.toHaveBeenCalled()
  })

  it('SUSPENDED: copying onto a destination overwrites its own null-version row in place', async () => {
    await tHelper.database.updateBucket(bucketId, { versioning_status: 'SUSPENDED' })
    const content = 'new source content'
    await upload(sourceName, false, content)
    const overwrittenContent = 'overwritten destination content'
    await upload(destName, false, overwrittenContent)

    const createdSpy = vi.spyOn(ObjectCreatedCopyEvent, 'sendWebhook')
    const purgeSpy = spyOnSend(PurgeCdnCache).mockResolvedValue(undefined)
    try {
      await tHelper.storage.from(bucketId).copyObject({
        sourceKey: sourceName,
        destinationBucket: bucketId,
        destinationKey: destName,
        upsert: true,
        uploadType: 'standard',
      })

      expect(createdSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          metadata: expect.objectContaining({ size: content.length }),
          bytesChanged: content.length - overwrittenContent.length,
          objectsChanged: 0,
          replacedObject: expect.objectContaining({
            metadata: expect.objectContaining({ size: overwrittenContent.length }),
          }),
        }),
        expect.any(Number)
      )
      expect(purgeSpy).toHaveBeenCalled()
    } finally {
      createdSpy.mockRestore()
    }
  })

  it('surfaces the copy error when cleaning up the copied destination also fails', async () => {
    await upload(sourceName, false, 'source content')

    const copyError = new Error('backend lost the copied object')
    const cleanupError = new Error('Backend did not confirm deletion of 2 of 2 keys')
    const headSpy = vi.spyOn(tHelper.adapter, 'headObject').mockRejectedValue(copyError)
    const adminDeleteSpy = spyOnSend(ObjectAdminDelete).mockRejectedValue(cleanupError)
    const logSpy = vi.spyOn(logSchema, 'error').mockImplementation(() => undefined)

    try {
      await expect(
        tHelper.storage.from(bucketId).copyObject({
          sourceKey: sourceName,
          destinationBucket: bucketId,
          destinationKey: destName,
          upsert: false,
          uploadType: 'standard',
        })
      ).rejects.toBe(copyError)
      expect(adminDeleteSpy).toHaveBeenCalledWith(
        expect.objectContaining({ bucketId, name: destName })
      )
      expect(logSpy).toHaveBeenCalledWith(
        logger,
        'Failed to queue uncommitted object bytes for deletion',
        expect.objectContaining({
          type: 'event',
          error: cleanupError,
        })
      )
    } finally {
      headSpy.mockRestore()
      adminDeleteSpy.mockRestore()
      logSpy.mockRestore()
    }
  })

  it('SUSPENDED: copying onto a delete marker purges the archived null-version row it replaces', async () => {
    // A bucket that starts out unversioned, so the destination has a null-version row.
    const suspendedBucketId = `versioning-copies-suspended-${randomUUID()}`
    await tHelper.database.createBucket({ id: suspendedBucketId, name: suspendedBucketId })
    const adminDeleteSpy = spyOnSend(ObjectAdminDelete).mockResolvedValue(undefined)
    const purgeSpy = spyOnSend(PurgeCdnCache).mockResolvedValue(undefined)

    try {
      const source = await tHelper.uploader.upload({
        bucketId: suspendedBucketId,
        objectName: sourceName,
        uploadType: 'standard',
        isUpsert: false,
        file: {
          body: Readable.from(Buffer.from('source content')),
          mimeType: 'text/plain',
          cacheControl: 'no-cache',
          isTruncated: () => false,
        },
      })
      expect(source.obj.version).toBeDefined()
      await tHelper.database.upsertObject({
        bucket_id: suspendedBucketId,
        name: destName,
        metadata: { size: 1 },
        user_metadata: null,
        version: 'disabled-v1',
      })
      await tHelper.database.updateBucket(suspendedBucketId, { versioning_status: 'ENABLED' })
      // A delete marker becomes current and the null-version row is archived behind it.
      await tHelper.storage.from(suspendedBucketId).deleteObject(destName)
      await tHelper.database.updateBucket(suspendedBucketId, { versioning_status: 'SUSPENDED' })
      purgeSpy.mockClear()

      await tHelper.storage.from(suspendedBucketId).copyObject({
        sourceKey: sourceName,
        destinationBucket: suspendedBucketId,
        destinationKey: destName,
        upsert: true,
        uploadType: 'standard',
      })

      // The current row was a delete marker, so this is no overwrite of a live object; the
      // purge is owed because the copy replaced the archived null-version row.
      expect(purgeSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          purgeOptions: expect.objectContaining({ type: 'object', objectName: destName }),
        })
      )
    } finally {
      adminDeleteSpy.mockRestore()
      await withDeleteEnabled(tHelper.database.connection, async (transaction) => {
        await transaction.query('DELETE FROM storage.objects WHERE bucket_id = $1', [
          suspendedBucketId,
        ])
        await transaction.query('DELETE FROM storage.buckets WHERE id = $1', [suspendedBucketId])
      })
    }
  })

  it('SUSPENDED: copying onto a brand new destination triggers no purge', async () => {
    await tHelper.database.updateBucket(bucketId, { versioning_status: 'SUSPENDED' })
    await upload(sourceName, false, 'new source content')

    const purgeSpy = spyOnSend(PurgeCdnCache).mockResolvedValue(undefined)
    await tHelper.storage.from(bucketId).copyObject({
      sourceKey: sourceName,
      destinationBucket: bucketId,
      destinationKey: destName,
      upsert: true,
      uploadType: 'standard',
    })

    expect(purgeSpy).not.toHaveBeenCalled()
  })

  it("doesn't let a slow admin-delete send make this copy outrank a write that commits during it", async () => {
    await tHelper.database.updateBucket(bucketId, { versioning_status: 'SUSPENDED' })
    await upload(sourceName, false, 'new source content')
    await upload(destName, false, 'overwritten destination content')

    let now = 1_700_000_000_000
    const dateNowSpy = vi.spyOn(Date, 'now').mockImplementation(() => now++)

    let competingWriteApplyTime: number | undefined
    const adminDeleteSpy = vi.spyOn(ObjectAdminDelete, 'send').mockImplementation(async () => {
      competingWriteApplyTime = Date.now()
      return undefined
    })
    const createdSpy = vi.spyOn(ObjectCreatedCopyEvent, 'sendWebhook')

    try {
      await tHelper.storage.from(bucketId).copyObject({
        sourceKey: sourceName,
        destinationBucket: bucketId,
        destinationKey: destName,
        upsert: true,
        uploadType: 'standard',
      })

      const [, appliedAt] = createdSpy.mock.calls[0] as [unknown, number]
      expect(appliedAt).toBeLessThan(competingWriteApplyTime!)
    } finally {
      adminDeleteSpy.mockRestore()
      createdSpy.mockRestore()
      dateNowSpy.mockRestore()
    }
  })
})
