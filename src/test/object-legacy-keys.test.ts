import { randomUUID } from 'node:crypto'
import { Readable } from 'node:stream'
import { useStorage, withDeleteEnabled } from './utils/storage'

// Keys with more `..` segments than folders were accepted before the S3 relative
// path rule was enforced. Existing rows must stay readable; new writes are rejected.
describe('objects stored under legacy key validation', () => {
  const tHelper = useStorage()
  const legacyKey = 'videos/../../video1.wmv'
  let bucketId: string

  beforeEach(async () => {
    bucketId = `legacy-keys-${randomUUID()}`
    await tHelper.database.createBucket({ id: bucketId, name: bucketId })
    await tHelper.database.connection.query(
      `INSERT INTO storage.objects (bucket_id, name, version, metadata)
       VALUES ($1, $2, $3, $4::jsonb)`,
      [bucketId, legacyKey, randomUUID(), JSON.stringify({ size: 4, mimetype: 'video/x-ms-wmv' })]
    )
  })

  afterEach(async () => {
    await withDeleteEnabled(tHelper.database.connection, async (transaction) => {
      await transaction.query('DELETE FROM storage.objects WHERE bucket_id = $1', [bucketId])
      await transaction.query('DELETE FROM storage.buckets WHERE id = $1', [bucketId])
    })
  })

  it('finds an existing object whose key fails the relative path rule', async () => {
    const obj = await tHelper.storage.from(bucketId).findObject(legacyKey, 'id,name,version')

    expect(obj).toMatchObject({ name: legacyKey })
  })

  it('rejects a new upload to a key that fails the relative path rule', async () => {
    await expect(
      tHelper.storage.from(bucketId).uploadNewObject({
        objectName: legacyKey,
        uploadType: 'standard',
        isUpsert: true,
        file: {
          body: Readable.from(Buffer.from('data')),
          mimeType: 'video/x-ms-wmv',
          cacheControl: 'no-cache',
          isTruncated: () => false,
        },
      })
    ).rejects.toMatchObject({ code: 'InvalidKey' })
  })

  it('rejects copying an object to a key that fails the relative path rule', async () => {
    await expect(
      tHelper.storage.from(bucketId).copyObject({
        sourceKey: 'videos/video1.wmv',
        destinationBucket: bucketId,
        destinationKey: legacyKey,
        upsert: true,
        uploadType: 'standard',
      })
    ).rejects.toMatchObject({ code: 'InvalidKey' })
  })
})
