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
import { requireServiceKey, uniqueBucketName } from '../support/resources'
import { createAcceptanceS3Client } from '../support/s3'
import { checkpointUsageBytes } from '../support/usage-ledger'
import { getInfo, purgeVersionedBucket } from '../support/versioning'

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/
const STATUSES = ['Disabled', 'Enabled', 'Suspended'] as const
type Status = (typeof STATUSES)[number]
type Write = (client: S3Client, bucket: string, key: string) => Promise<string | undefined>

async function createBucket(client: S3Client, kind: string, status: Status) {
  const bucket = uniqueBucketName(kind)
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
  return bucket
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
  await client.send(new PutObjectCommand({ Bucket: bucket, Key: 'source.txt', Body: 'src' }))
  const response = await client.send(
    new CopyObjectCommand({ Bucket: bucket, Key: key, CopySource: `${bucket}/source.txt` })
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
      const rest = createRestClient()
      const token = requireServiceKey()
      const bucket = await createBucket(client, 's3verwrite', status)

      try {
        const first = await write(client, bucket, 'obj.txt')
        const second = await write(client, bucket, 'obj.txt')

        if (status === 'Enabled') {
          expect(first).toMatch(UUID)
          expect(second).toMatch(UUID)
          expect(second).not.toBe(first)
          const info = await getInfo(rest, token, bucket, 'obj.txt')
          expect(info.json?.version).toBe(second)
        } else {
          // S3 names the null version only on CopyObject into a suspended bucket.
          const expected = status === 'Suspended' && name === 'CopyObject' ? 'null' : undefined
          expect(first).toBe(expected)
          expect(second).toBe(expected)
        }
      } finally {
        await purgeVersionedBucket(rest, token, bucket, () =>
          checkpointUsageBytes(`before purgeVersionedBucket(${bucket})`)
        )
        client.destroy()
      }
    })

    it.each(
      STATUSES.flatMap((source) => STATUSES.map((destination) => [source, destination] as const))
    )(
      'CopyObject from a bucket with versioning %s into one with %s names the destination version',
      async (sourceStatus, destinationStatus) => {
        const client = createAcceptanceS3Client()
        const rest = createRestClient()
        const token = requireServiceKey()
        const source = await createBucket(client, 's3vercopysrc', sourceStatus)
        const destination = await createBucket(client, 's3vercopydst', destinationStatus)

        try {
          await client.send(new PutObjectCommand({ Bucket: source, Key: 'src.txt', Body: 'src' }))
          const response = await client.send(
            new CopyObjectCommand({
              Bucket: destination,
              Key: 'obj.txt',
              CopySource: `${source}/src.txt`,
            })
          )

          if (destinationStatus === 'Enabled') {
            expect(response.VersionId).toMatch(UUID)
            const info = await getInfo(rest, token, destination, 'obj.txt')
            expect(info.json?.version).toBe(response.VersionId)
          } else {
            expect(response.VersionId).toBe(destinationStatus === 'Suspended' ? 'null' : undefined)
          }
        } finally {
          for (const bucket of [source, destination]) {
            await purgeVersionedBucket(rest, token, bucket, () =>
              checkpointUsageBytes(`before purgeVersionedBucket(${bucket})`)
            )
          }
          client.destroy()
        }
      }
    )
  }
)
