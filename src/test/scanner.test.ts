import { createConcurrencyLimiter } from '@internal/concurrency'
import { eachParallel } from '@internal/testing/generators/array'
import { withOptionalVersion } from '@storage/backend'
import { randomUUID } from 'crypto'
import { Readable } from 'stream'
import { getConfig } from '../config'
import { useStorage } from './utils/storage'

const { storageS3Bucket, tenantId } = getConfig()

describe('ObjectScanner', () => {
  const storage = useStorage()

  it('Will list orphaned objects', async () => {
    const bucketId = `test-${randomUUID()}`
    const bucket = await storage.storage.createBucket({
      id: bucketId,
      name: bucketId,
    })

    const maxUploads = 20

    // Create uploads
    const result = await eachParallel(maxUploads, async (i) => {
      const upload = await storage.uploader.upload({
        bucketId: bucket.id,
        objectName: randomUUID() + `-test-${i}.text`,
        uploadType: 'standard',
        file: {
          body: Readable.from(Buffer.from('test')),
          mimeType: 'text/plain',
          cacheControl: 'no-cache',
          isTruncated: () => false,
        },
      })

      return { name: upload.obj.name, version: upload.obj.version }
    })

    const numToDelete = 5
    const objectsToDelete = result.slice(0, numToDelete)
    await storage.database.deleteObjects(
      bucket.id,
      objectsToDelete.map((o) => o.name),
      'name'
    )

    const s3ToDelete = result.slice(5, 5 + numToDelete)
    await storage.adapter.deleteObjects(
      storageS3Bucket,
      s3ToDelete.map((o) => `${tenantId}/${bucket.id}/${o.name}/${o.version}`)
    )

    const objectsAfterDel = await storage.database.listObjects(bucket.id, 'name', 10000)
    expect(objectsAfterDel).toHaveLength(maxUploads - numToDelete)

    const orphaned = storage.scanner.listOrphaned(bucket.id, {
      signal: new AbortController().signal,
    })

    const deleted = { s3OrphanedKeys: [] as object[], dbOrphanedKeys: [] as object[] }
    for await (const result of orphaned) {
      if (result.type === 'dbOrphans') {
        deleted.dbOrphanedKeys = [...deleted.dbOrphanedKeys, ...result.value]
      }

      if (result.type === 's3Orphans') {
        deleted.s3OrphanedKeys = [...deleted.s3OrphanedKeys, ...result.value]
      }
    }
    expect(deleted.s3OrphanedKeys).toHaveLength(numToDelete)
    expect(deleted.dbOrphanedKeys).toHaveLength(numToDelete)
  })

  it('Will delete S3 objects, if no records exists in the database', async () => {
    const bucketId = `test-${randomUUID()}`
    const bucket = await storage.storage.createBucket({
      id: bucketId,
      name: bucketId,
    })
    const options = {
      deleteDbKeys: false,
      deleteS3Keys: true,
      signal: new AbortController().signal,
    }

    const maxUploads = 300

    // Create uploads
    const uploadObject = async (i: number) => {
      const upload = await storage.uploader.upload({
        bucketId: bucket.id,
        objectName: randomUUID() + `-test-${i}.text`,
        uploadType: 'standard',
        file: {
          body: Readable.from(Buffer.from('test')),
          mimeType: 'text/plain',
          cacheControl: 'no-cache',
          isTruncated: () => false,
        },
      })

      return { name: upload.obj.name, version: upload.obj.version }
    }
    const limit = createConcurrencyLimiter(10)
    const result = await eachParallel(maxUploads, (i) => limit(() => uploadObject(i)))

    const numToDelete = 10
    const objectsToDelete = result.slice(0, numToDelete)
    await storage.database.deleteObjects(
      bucket.id,
      objectsToDelete.map((o) => o.name),
      'name'
    )

    const objectsAfterDel = await storage.database.listObjects(bucket.id, 'name', 10000)
    expect(objectsAfterDel).toHaveLength(maxUploads - numToDelete)

    const orphaned = storage.scanner.deleteOrphans(bucket.id, options)

    const deleted = { dbOrphans: [] as object[], s3Orphans: [] as object[] }
    for await (const result of orphaned) {
      if (result.type === 'dbOrphans') {
        deleted.dbOrphans = [...deleted.dbOrphans, ...result.value]
      }

      if (result.type === 's3Orphans') {
        deleted.s3Orphans = [...deleted.s3Orphans, ...result.value]
      }
    }
    expect(deleted.s3Orphans).toHaveLength(numToDelete)
    expect(deleted.dbOrphans).toHaveLength(0)

    // Compare number of items in the bucket
    const s3ObjectAll = []
    let nextToken = ''

    do {
      const s3Objects = await storage.adapter.list(storageS3Bucket, {
        prefix: `${tenantId}/${bucket.id}`,
        nextToken,
      })
      s3ObjectAll.push(...s3Objects.keys)
      nextToken = s3Objects.nextToken ?? ''
    } while (nextToken)

    // Check s3 files are deleted
    expect(s3ObjectAll).toHaveLength(maxUploads - numToDelete)
    // Compare the keys names
    expect(s3ObjectAll.map((o) => o.name)).not.toEqual(
      expect.arrayContaining(objectsToDelete.map((o) => withOptionalVersion(o.name, o.version)))
    )

    // Check files are backed-up
    const backupFiles = await storage.adapter.list(storageS3Bucket, {
      prefix: `__internal/${tenantId}/${bucket.id}`,
    })

    expect(backupFiles.keys).toHaveLength(numToDelete)
  }, 30000)

  it('Keeps objects stored without a version and still deletes their orphans', async () => {
    const bucketId = `test-${randomUUID()}`
    await storage.storage.createBucket({ id: bucketId, name: bucketId })

    const live = ['root.txt', 'folder/nested.txt', 'folder/deep/nested.txt']
    const archived = 'folder/archived.txt'
    const orphan = 'folder/orphan.txt'
    const prefix = `${tenantId}/${bucketId}`

    // Uploads made before versions existed: bytes at the plain name, version is null.
    for (const name of [...live, archived, orphan]) {
      await storage.adapter.uploadObject(
        storageS3Bucket,
        `${prefix}/${name}`,
        undefined,
        Readable.from(Buffer.from('test')),
        'text/plain',
        'no-cache'
      )
    }
    await storage.database.connection.query({
      text: `
        INSERT INTO storage.objects (bucket_id, name, version, archived_at)
        SELECT $1, name, NULL, CASE WHEN name = $3 THEN now() END
        FROM unnest($2::text[]) AS name
      `,
      values: [bucketId, [...live, archived], archived],
    })

    const deleted: object[] = []
    for await (const result of storage.scanner.deleteOrphans(bucketId, {
      deleteS3Keys: true,
      signal: new AbortController().signal,
    })) {
      deleted.push(...result.value)
    }

    expect(deleted).toEqual([{ name: 'folder', version: 'orphan.txt', size: 4 }])

    const remaining = await storage.adapter.list(storageS3Bucket, { prefix })
    expect(remaining.keys.map((key) => key.name).sort()).toEqual([...live, archived].sort())
  })
})
