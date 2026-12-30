import {
  CompleteMultipartUploadCommand,
  CopyObjectCommand,
  CreateBucketCommand,
  CreateMultipartUploadCommand,
  PutBucketVersioningCommand,
  PutObjectCommand,
  type S3Client,
  UploadPartCommand,
} from '@aws-sdk/client-s3'
import { createPresignedPost } from '@aws-sdk/s3-presigned-post'
import { describeAcceptance } from '../support/config'
import { createAcceptanceHeaders, createRestClient } from '../support/http'
import { requireServiceKey, uniqueBucketName, uniqueObjectKey } from '../support/resources'
import { abortMultipartUploads, createAcceptanceS3Client } from '../support/s3'
import { checkpointUsageBytes } from '../support/usage-ledger'
import { isUuid } from '../support/validation'
import { getInfo, purgeVersionedBucket } from '../support/versioning'

const STATUSES = ['Disabled', 'Enabled', 'Suspended'] as const
type Status = (typeof STATUSES)[number]
type Write = (client: S3Client, bucket: string, key: string) => Promise<string | undefined>

async function createBucket(client: S3Client, bucket: string, status: Status) {
  await client.send(new CreateBucketCommand({ Bucket: bucket }))
  // A bucket can only be suspended after versioning was enabled.
  for (const step of status === 'Suspended' ? ['Enabled', 'Suspended'] : [status]) {
    if (step !== 'Disabled') {
      await client.send(
        new PutBucketVersioningCommand({
          Bucket: bucket,
          VersioningConfiguration: { Status: step as 'Enabled' | 'Suspended' },
        })
      )
    }
  }
}

async function cleanupBuckets(client: S3Client, buckets: string[]) {
  const rest = createRestClient()
  const token = requireServiceKey()
  for (const bucket of buckets) {
    // An upload left open by a failed CompleteMultipartUpload blocks deleting the bucket.
    await abortMultipartUploads(client, bucket).catch(() => undefined)
    await purgeVersionedBucket(rest, token, bucket, () =>
      checkpointUsageBytes(`before purgeVersionedBucket(${bucket})`)
    )
  }
  client.destroy()
}

const put: Write = async (client, bucket, key) => {
  const response = await client.send(new PutObjectCommand({ Bucket: bucket, Key: key, Body: 'b' }))
  return response.VersionId
}

const completeMultipart: Write = async (client, bucket, key) => {
  const { UploadId } = await client.send(
    new CreateMultipartUploadCommand({ Bucket: bucket, Key: key })
  )
  const part = await client.send(
    new UploadPartCommand({ Bucket: bucket, Key: key, UploadId, PartNumber: 1, Body: 'b' })
  )
  const response = await client.send(
    new CompleteMultipartUploadCommand({
      Bucket: bucket,
      Key: key,
      UploadId,
      MultipartUpload: { Parts: [{ PartNumber: 1, ETag: part.ETag }] },
    })
  )
  return response.VersionId
}

const copy: Write = async (client, bucket, key) => {
  const source = uniqueObjectKey('s3vercopysrc')
  await client.send(new PutObjectCommand({ Bucket: bucket, Key: source, Body: 'src' }))
  const response = await client.send(
    new CopyObjectCommand({ Bucket: bucket, Key: key, CopySource: `${bucket}/${source}` })
  )
  return response.VersionId
}

const postObject: Write = async (client, bucket, key) => {
  const post = await createPresignedPost(client, { Bucket: bucket, Key: key, Expires: 300 })
  const form = new FormData()
  for (const [field, value] of Object.entries(post.fields)) {
    form.set(field, value)
  }
  form.set('file', new Blob(['b']), key)
  const response = await fetch(post.url, {
    body: form,
    headers: createAcceptanceHeaders(),
    method: 'POST',
  })
  await response.body?.cancel()
  expect(response.status).toBe(204)
  return response.headers.get('x-amz-version-id') ?? undefined
}

const WRITES = [
  ['PutObject', put],
  ['CompleteMultipartUpload', completeMultipart],
  ['CopyObject', copy],
  ['POST object', postObject],
] as const

describeAcceptance(
  'S3 object versioning: x-amz-version-id on writes',
  {
    destructive: true,
    profiles: ['full'],
    requires: ['versioning'],
  },
  () => {
    it.each(
      STATUSES.flatMap((status) => WRITES.map(([name, write]) => [name, status, write] as const))
    )('%s with bucket versioning %s', async (name, status, write) => {
      const client = createAcceptanceS3Client()
      const bucket = uniqueBucketName('s3verwrite')
      const key = uniqueObjectKey('s3verwrite')

      try {
        await createBucket(client, bucket, status)
        const first = await write(client, bucket, key)
        const second = await write(client, bucket, key)

        if (status === 'Enabled') {
          expect(isUuid(first ?? '')).toBe(true)
          expect(isUuid(second ?? '')).toBe(true)
          expect(second).not.toBe(first)
          const info = await getInfo(createRestClient(), requireServiceKey(), bucket, key)
          expect(info.json?.version).toBe(second)
        } else {
          // S3 names the null version only on CopyObject into a suspended bucket.
          const expected = status === 'Suspended' && name === 'CopyObject' ? 'null' : undefined
          expect(first).toBe(expected)
          expect(second).toBe(expected)
        }
      } finally {
        await cleanupBuckets(client, [bucket])
      }
    })

    it.each(
      STATUSES.flatMap((source) => STATUSES.map((destination) => [source, destination] as const))
    )(
      'CopyObject from a bucket with versioning %s into one with %s names the destination version',
      async (sourceStatus, destinationStatus) => {
        const client = createAcceptanceS3Client()
        const source = uniqueBucketName('s3vercopysrc')
        const destination = uniqueBucketName('s3vercopydst')
        const sourceKey = uniqueObjectKey('s3vercopysrc')
        const key = uniqueObjectKey('s3vercopydst')

        try {
          await createBucket(client, source, sourceStatus)
          await createBucket(client, destination, destinationStatus)
          await client.send(new PutObjectCommand({ Bucket: source, Key: sourceKey, Body: 'src' }))
          const response = await client.send(
            new CopyObjectCommand({
              Bucket: destination,
              Key: key,
              CopySource: `${source}/${sourceKey}`,
            })
          )

          if (destinationStatus === 'Enabled') {
            expect(isUuid(response.VersionId ?? '')).toBe(true)
            const info = await getInfo(createRestClient(), requireServiceKey(), destination, key)
            expect(info.json?.version).toBe(response.VersionId)
          } else {
            expect(response.VersionId).toBe(destinationStatus === 'Suspended' ? 'null' : undefined)
          }
        } finally {
          await cleanupBuckets(client, [source, destination])
        }
      }
    )
  }
)
