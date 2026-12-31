import { randomUUID } from 'node:crypto'
import { Readable } from 'node:stream'
import {
  ObjectAdminDeleteAllBefore,
  ObjectAdminDeleteAllBeforeHandler,
  QUEUES,
} from '../storage/events'
import * as eventsBase from '../storage/events/base'
import type { BucketVersioningStatus } from '../storage/schemas'
import { Storage } from '../storage/storage'
import { useStorage, withDeleteEnabled } from './utils/storage'

describe('emptying a bucket that is still being written to', () => {
  const helper = useStorage()
  let bucketId: string
  let sourceBucketId: string

  beforeEach(() => {
    bucketId = `delete-all-before-${randomUUID()}`
    sourceBucketId = `${bucketId}-source`
  })

  afterEach(async () => {
    vi.restoreAllMocks()
    for (const bucket of [bucketId, sourceBucketId]) {
      const objects = await helper.database.listObjects(bucket, 'id,name,version', 100)
      for (const { name, version } of objects) {
        await helper.adapter.deleteObject(root(), key(bucket, name), version)
      }
      await withDeleteEnabled(helper.database.connection, async (trx) => {
        await trx.query('DELETE FROM storage.objects WHERE bucket_id=$1', [bucket])
        await trx.query('DELETE FROM storage.buckets WHERE id=$1', [bucket])
      })
    }
  })

  const root = () => helper.storage.location.getRootLocation()
  const key = (bucket: string, objectName: string) =>
    helper.storage.location.getKeyLocation({
      tenantId: helper.database.tenantId,
      bucketId: bucket,
      objectName,
    })

  async function createBucket(id: string, status: BucketVersioningStatus = 'DISABLED') {
    await helper.database.createBucket({
      id,
      name: id,
      versioning_status: status === 'DISABLED' ? 'DISABLED' : 'ENABLED',
    })
    if (status === 'SUSPENDED') {
      await helper.database.updateBucket(id, { versioning_status: 'SUSPENDED' })
    }
  }

  function upload(bucket: string, objectName: string, body: string) {
    return helper.uploader.upload({
      bucketId: bucket,
      objectName,
      uploadType: 'standard',
      isUpsert: true,
      file: {
        body: Readable.from(body),
        mimeType: 'text/plain',
        cacheControl: 'no-cache',
        isTruncated: () => false,
      },
    })
  }

  async function waitForRequestTime() {
    const { rows } = await helper.database.connection.query<{ latest: Date }>(
      'SELECT max(updated_at) AS latest FROM storage.objects WHERE bucket_id = ANY($1)',
      [[bucketId, sourceBucketId]]
    )
    const before = new Date(rows[0].latest.getTime() + 1)
    await helper.database.connection.query('SELECT pg_sleep_until($1)', [before.toISOString()])
    return before
  }

  async function runJob(before: Date, afterListing?: () => Promise<unknown>) {
    const createStorage = eventsBase.createStorage
    vi.spyOn(eventsBase, 'createStorage').mockImplementation(async (payload) => {
      const storage = await createStorage(payload)
      if (afterListing) {
        const listObjects = storage.db.listObjects.bind(storage.db)
        vi.spyOn(storage.db, 'listObjects').mockImplementationOnce(async (...args) => {
          const objects = await listObjects(...args)
          await afterListing()
          return objects
        })
      }
      return new Storage(helper.adapter, storage.db, storage.location)
    })

    await new ObjectAdminDeleteAllBeforeHandler().handle({
      queue: QUEUES.objectAdminDeleteAllBefore,
      message: {
        id: 'delete-all-before-test',
        data: new ObjectAdminDeleteAllBefore({
          tenant: helper.database.tenant(),
          bucketId,
          before: before.toISOString(),
        }).data,
        headers: {},
        timestamp: 0,
        attempt: 1,
      },
      signal: new AbortController().signal,
      heartbeat: async () => {},
    })
  }

  async function remaining() {
    const objects = await helper.database.listObjects(bucketId, 'name,version', 100)
    return Promise.all(
      objects.map(async ({ name, version }) => {
        const { body } = await helper.adapter.getObject(root(), key(bucketId, name), version)
        const chunks: Buffer[] = []
        for await (const chunk of body as AsyncIterable<Buffer>) chunks.push(Buffer.from(chunk))
        return { name, body: Buffer.concat(chunks).toString() }
      })
    )
  }

  it.each(['DISABLED', 'SUSPENDED', 'ENABLED'] as const)(
    'keeps a file overwritten after the request and deletes the rest (%s)',
    async (status) => {
      await createBucket(bucketId, status)
      await upload(bucketId, 'overwritten.txt', 'old')
      await upload(bucketId, 'untouched.txt', 'old')
      const before = await waitForRequestTime()
      await upload(bucketId, 'overwritten.txt', 'new')

      await runJob(before)

      await expect(remaining()).resolves.toEqual([{ name: 'overwritten.txt', body: 'new' }])
    }
  )

  it('deletes an old version that became current after the request', async () => {
    await createBucket(bucketId, 'ENABLED')
    await upload(bucketId, 'promoted.txt', 'old')
    const { obj } = await upload(bucketId, 'promoted.txt', 'newer')
    const before = await waitForRequestTime()
    await helper.storage.from(bucketId).deleteObject('promoted.txt', obj.version)

    await runJob(before)

    await expect(remaining()).resolves.toEqual([])
  })

  it('keeps a file moved in from another bucket after the request', async () => {
    await createBucket(bucketId)
    await createBucket(sourceBucketId)
    await upload(bucketId, 'untouched.txt', 'old')
    await upload(sourceBucketId, 'moved.txt', 'moved')
    const before = await waitForRequestTime()
    await helper.storage
      .from(sourceBucketId)
      .moveObject('moved.txt', bucketId, 'moved.txt', 'standard')

    await runJob(before)

    await expect(remaining()).resolves.toEqual([{ name: 'moved.txt', body: 'moved' }])
  })

  it('keeps a file overwritten between the listing and the delete', async () => {
    await createBucket(bucketId)
    await upload(bucketId, 'overwritten.txt', 'old')
    await upload(bucketId, 'untouched.txt', 'old')
    const before = await waitForRequestTime()

    await runJob(before, () => upload(bucketId, 'overwritten.txt', 'new'))

    await expect(remaining()).resolves.toEqual([{ name: 'overwritten.txt', body: 'new' }])
  })
})
