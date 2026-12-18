import { randomUUID } from 'node:crypto'
import { CreateBucketCommand, DeleteBucketCommand, ListPartsCommand } from '@aws-sdk/client-s3'
import { isMissingBackendMultipartUpload, withOptionalVersion } from '@storage/backend'
import { S3Backend } from '@storage/backend/s3/adapter'
import {
  abortLifecycleMultipartUploads,
  type LifecycleMultipartUploadTarget,
} from '@storage/lifecycle/multipart-abort'
import { TenantLocation } from '@storage/locator'
import { onTestFinished } from 'vitest'
import { getConfig } from '../config'

describe('S3 multipart abort lifecycle helper', () => {
  const rootBucket = `multipart-abort-${randomUUID()}`
  const tenantId = `tenant-${randomUUID()}`
  const bucketId = 'uploads'
  let backend: S3Backend
  let location: TenantLocation
  let created = false

  beforeAll(async () => {
    const config = getConfig()
    backend = new S3Backend({
      endpoint: config.storageS3Endpoint,
      region: config.storageS3Region,
      forcePathStyle: config.storageS3ForcePathStyle,
    })
    location = new TenantLocation(rootBucket)
    await backend.client.send(new CreateBucketCommand({ Bucket: rootBucket }))
    created = true
  })

  afterAll(async () => {
    try {
      if (created) {
        await backend.client.send(new DeleteBucketCommand({ Bucket: rootBucket }))
      }
    } finally {
      backend?.client.destroy()
      await backend?.close()
    }
  })

  function keyLocation(key: string) {
    return location.getKeyLocation({ tenantId, bucketId, objectName: key })
  }

  async function startUpload(folder: string) {
    const key = `${folder}/${randomUUID()}.bin`
    const version = randomUUID()
    const objectKey = keyLocation(key)
    const uploadId = await backend.createMultiPartUpload(
      rootBucket,
      objectKey,
      version,
      'application/octet-stream',
      'no-cache'
    )
    if (!uploadId) {
      throw new Error('Expected backend.createMultiPartUpload to return an upload ID')
    }
    onTestFinished(async () => {
      try {
        await backend.abortMultipartUpload(rootBucket, objectKey, uploadId, version)
      } catch (error) {
        if (!isMissingBackendMultipartUpload(error)) throw error
      }
    })

    const part = Buffer.from('part-payload')
    await backend.uploadPart(rootBucket, objectKey, version, uploadId, 1, part, part.length)
    return { bucketId, key, uploadId, version }
  }

  function listParts({ key, uploadId, version }: LifecycleMultipartUploadTarget) {
    return backend.client.send(
      new ListPartsCommand({
        Bucket: rootBucket,
        Key: withOptionalVersion(keyLocation(key), version),
        UploadId: uploadId,
      })
    )
  }

  function abort(uploads: LifecycleMultipartUploadTarget[], signal = new AbortController().signal) {
    return abortLifecycleMultipartUploads({
      storage: { backend, location },
      tenantId,
      uploads,
      signal,
    })
  }

  it('aborts an active upload and treats already-aborted or unknown uploads as aborted via live NoSuchUpload', async () => {
    const target = await startUpload('folder')
    expect((await listParts(target)).Parts).toHaveLength(1)

    await expect(abort([target])).resolves.toEqual({
      aborted: [target],
      failed: [],
      cancelled: [],
    })
    await expect(listParts(target)).rejects.toSatisfy(isMissingBackendMultipartUpload)

    const unknown = {
      bucketId,
      key: `missing/${randomUUID()}.bin`,
      uploadId: `nonexistent-${randomUUID()}`,
      version: randomUUID(),
    }
    await expect(abort([target, unknown])).resolves.toEqual({
      aborted: [target, unknown],
      failed: [],
      cancelled: [],
    })
  })

  it('leaves a live upload intact when called with an already-aborted signal', async () => {
    const target = await startUpload('cancelled')
    const signal = AbortSignal.abort(new DOMException('lease expiring', 'AbortError'))

    await expect(abort([target], signal)).resolves.toEqual({
      aborted: [],
      failed: [],
      cancelled: [target],
      error: 'lease expiring',
    })

    const listed = await listParts(target)
    expect(listed.Parts).toHaveLength(1)
  })
})
