import { Readable } from 'node:stream'
import { setTimeout as sleep } from 'node:timers/promises'
import { gzipSync } from 'node:zlib'
import {
  AbortMultipartUploadCommand,
  CompleteMultipartUploadCommand,
  CopyObjectCommand,
  CreateBucketCommand,
  CreateMultipartUploadCommand,
  DeleteBucketCommand,
  DeleteBucketCorsCommand,
  DeleteObjectCommand,
  DeleteObjectsCommand,
  DeleteObjectTaggingCommand,
  GetBucketLocationCommand,
  GetBucketVersioningCommand,
  GetObjectAttributesCommand,
  GetObjectCommand,
  HeadBucketCommand,
  HeadObjectCommand,
  ListBucketsCommand,
  ListMultipartUploadsCommand,
  ListObjectsCommand,
  ListObjectsV2Command,
  ListObjectsV2CommandOutput,
  ListPartsCommand,
  PutObjectCommand,
  PutObjectTaggingCommand,
  paginateListBuckets,
  S3Client,
  S3ServiceException,
  UploadPartCommand,
  UploadPartCopyCommand,
} from '@aws-sdk/client-s3'
import { Upload } from '@aws-sdk/lib-storage'
import { createPresignedPost } from '@aws-sdk/s3-presigned-post'
import { getSignedUrl } from '@aws-sdk/s3-request-presigner'
import { wait } from '@internal/concurrency'
import { getPostgresConnection, getServiceKeyUser, type TenantConnection } from '@internal/database'
import { DBMigration } from '@internal/database/migrations'
import { ERRORS } from '@internal/errors'
import { StoragePgDB } from '@storage/database'
import { Uploader } from '@storage/uploader'
import { createHmac, randomUUID } from 'crypto'
import { FastifyInstance } from 'fastify'
import { fetch as undiciFetch } from 'undici'
import { onTestFinished, vi } from 'vitest'
import app from '../app'
import { getConfig, mergeConfig } from '../config'
import { createStorageBackend, type ObjectMetadata } from '../storage/backend'
import type { ObjectRemovedEvent } from '../storage/events'
import { ObjectCreatedCopyEvent, ObjectCreatedPostEvent, ObjectRemoved } from '../storage/events'
import { TenantLocation } from '../storage/locator'
import { EMPTY_SHA256_HASH } from '../storage/protocols/s3'
import { createSignedS3Request, formatAwsDate, sha256Hex } from './utils/signature-v4'
import { spyOnWebhooks } from './utils/webhooks'

interface ObjectCreatedEvent {
  name: string
  version: string
  bucketId: string
  metadata: ObjectMetadata
  uploadType: 'standard' | 'resumable' | 's3'
  tenant: { ref: string; host?: string }
  reqId: string
  sbReqId?: string
}

const {
  anonKeyAsync,
  s3ProtocolAccessKeySecret,
  s3ProtocolAccessKeyId,
  storageS3Region,
  tenantId,
  serviceKeyAsync,
} = getConfig()
const STREAMING_PAYLOAD_ALGORITHM = 'STREAMING-AWS4-HMAC-SHA256-PAYLOAD'
const STREAMING_TRAILER_PAYLOAD_ALGORITHM = 'STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER'

// Node 24's built-in fetch can duplicate Content-Length through npm Undici's dispatcher.
// Keep byte-exact payload requests on npm Undici; FormData requests stay on native fetch.
async function createBucket(client: S3Client, name?: string, publicRead = true) {
  let bucketName: string
  if (!name) {
    bucketName = `TestBucket-${randomUUID()}`
  } else {
    bucketName = `${name}-${randomUUID()}`
  }

  const createBucketRequest = new CreateBucketCommand({
    Bucket: bucketName,
    ACL: publicRead ? 'public-read' : undefined,
  })

  await client.send(createBucketRequest)

  return bucketName
}

async function uploadFile(
  client: S3Client,
  bucketName: string,
  key: string,
  mb: number,
  headers?: Record<string, string>
) {
  const uploader = new Upload({
    client,
    params: {
      Bucket: bucketName,
      Key: key,
      ContentType: 'image/jpg',
      Body: Buffer.alloc(1024 * mb),
      Metadata: headers,
    },
  })

  return await uploader.done()
}

function hmacSha256(key: string | Buffer, value: string) {
  return createHmac('sha256', key).update(value).digest()
}

function deriveSigningKey(secretKey: string, shortDate: string, region: string, service: string) {
  const dateKey = hmacSha256(`AWS4${secretKey}`, shortDate)
  const regionKey = hmacSha256(dateKey, region)
  const serviceKey = hmacSha256(regionKey, service)
  return hmacSha256(serviceKey, 'aws4_request')
}

function createSignedChunk(
  payload: Buffer,
  previousSignature: string,
  options: {
    longDate: string
    shortDate: string
    region: string
    service: string
    secretKey: string
  }
) {
  const signingKey = deriveSigningKey(
    options.secretKey,
    options.shortDate,
    options.region,
    options.service
  )
  const scope = `${options.shortDate}/${options.region}/${options.service}/aws4_request`
  const chunkHash = sha256Hex(payload)
  const stringToSign = [
    'AWS4-HMAC-SHA256-PAYLOAD',
    options.longDate,
    scope,
    previousSignature,
    EMPTY_SHA256_HASH,
    chunkHash,
  ].join('\n')
  const signature = createHmac('sha256', signingKey).update(stringToSign).digest('hex')

  return {
    signature,
    encoded: Buffer.concat([
      Buffer.from(`${payload.length.toString(16)};chunk-signature=${signature}\r\n`),
      payload,
      Buffer.from('\r\n'),
    ]),
  }
}

async function sendAwsChunkedRequest(options: {
  baseUrl: string
  path: string
  payload: Buffer
  query?: Record<string, string>
  contentEncoding?: string
  declaredDecodedLength?: number
  omitDecodedLength?: boolean
}) {
  const signedRequest = await createSignedS3Request({
    baseUrl: options.baseUrl,
    path: options.path,
    method: 'PUT',
    query: options.query,
    contentSha: STREAMING_PAYLOAD_ALGORITHM,
    headers: {
      'content-encoding': options.contentEncoding ?? 'aws-chunked',
      ...(options.omitDecodedLength
        ? {}
        : {
            'x-amz-decoded-content-length': String(
              options.declaredDecodedLength ?? options.payload.length
            ),
          }),
    },
  })
  const chunk = createSignedChunk(options.payload, signedRequest.signature, {
    longDate: signedRequest.longDate,
    shortDate: signedRequest.shortDate,
    region: storageS3Region,
    service: signedRequest.service,
    secretKey: s3ProtocolAccessKeySecret!,
  })
  const endChunk = createSignedChunk(Buffer.alloc(0), chunk.signature, {
    longDate: signedRequest.longDate,
    shortDate: signedRequest.shortDate,
    region: storageS3Region,
    service: signedRequest.service,
    secretKey: s3ProtocolAccessKeySecret!,
  })
  const encodedBody = Buffer.concat([chunk.encoded, endChunk.encoded])

  const response = await undiciFetch(signedRequest.requestUrl, {
    method: 'PUT',
    headers: {
      ...signedRequest.headers,
      'content-length': encodedBody.length.toString(),
    },
    body: encodedBody,
  })

  return {
    status: response.status,
    data: await response.text(),
  }
}

async function sendAwsChunkedTrailerModeWithoutTrailerRequest(options: {
  baseUrl: string
  path: string
  payload: Buffer
}) {
  const signedRequest = await createSignedS3Request({
    baseUrl: options.baseUrl,
    path: options.path,
    method: 'PUT',
    contentSha: STREAMING_TRAILER_PAYLOAD_ALGORITHM,
    headers: {
      'content-encoding': 'aws-chunked',
      'x-amz-decoded-content-length': options.payload.length.toString(),
      'x-amz-trailer': 'x-amz-checksum-crc32',
    },
  })
  const chunk = createSignedChunk(options.payload, signedRequest.signature, {
    longDate: signedRequest.longDate,
    shortDate: signedRequest.shortDate,
    region: storageS3Region,
    service: signedRequest.service,
    secretKey: s3ProtocolAccessKeySecret!,
  })
  const endChunk = createSignedChunk(Buffer.alloc(0), chunk.signature, {
    longDate: signedRequest.longDate,
    shortDate: signedRequest.shortDate,
    region: storageS3Region,
    service: signedRequest.service,
    secretKey: s3ProtocolAccessKeySecret!,
  })
  const encodedBody = Buffer.concat([chunk.encoded, endChunk.encoded])

  const response = await undiciFetch(signedRequest.requestUrl, {
    method: 'PUT',
    headers: {
      ...signedRequest.headers,
      'content-length': encodedBody.length.toString(),
    },
    body: encodedBody,
  })

  return {
    status: response.status,
    data: await response.text(),
  }
}

async function sendSignedS3Request(options: {
  baseUrl: string
  path: string
  method: 'POST' | 'PUT' | 'GET' | 'DELETE'
  body?: string
  query?: Record<string, string>
  headers?: Record<string, string>
}) {
  const payload = options.body || ''
  const signedRequest = await createSignedS3Request({
    ...options,
    body: payload,
    includeContentLength: true,
  })

  const response = await undiciFetch(signedRequest.requestUrl, {
    method: options.method,
    headers: signedRequest.headers,
    body: payload,
  })

  return {
    status: response.status,
    data: await response.text(),
  }
}

async function expectMultipartUploadToRemainPending(
  client: S3Client,
  options: {
    bucket: string
    key: string
    uploadId: string
    partETag: string
  }
) {
  try {
    await client.send(
      new HeadObjectCommand({
        Bucket: options.bucket,
        Key: options.key,
      })
    )
    throw new Error('Should not reach here')
  } catch (e) {
    expect((e as Error).message).not.toBe('Should not reach here')
    expect((e as S3ServiceException).$metadata.httpStatusCode).toBe(404)
  }

  const listPartsResp = await client.send(
    new ListPartsCommand({
      Bucket: options.bucket,
      Key: options.key,
      UploadId: options.uploadId,
    })
  )

  expect(listPartsResp.Parts).toHaveLength(1)
  expect(listPartsResp.Parts?.[0].PartNumber).toBe(1)
  expect(listPartsResp.Parts?.[0].ETag).toBe(options.partETag)
}

describe('S3 Protocol', () => {
  describe('Bucket', () => {
    let testApp: FastifyInstance
    let client: S3Client
    let baseUrl: string

    beforeAll(async () => {
      testApp = app()
      const listener = await testApp.listen()
      baseUrl = listener.replace('[::1]', 'localhost')
      client = new S3Client({
        endpoint: `${baseUrl}/s3`,
        forcePathStyle: true,
        region: storageS3Region,
        credentials: {
          accessKeyId: s3ProtocolAccessKeyId!,
          secretAccessKey: s3ProtocolAccessKeySecret!,
        },
      })
    })

    afterEach(() => {
      getConfig({ reload: true })
    })

    afterAll(async () => {
      client.destroy()
      await testApp.close()
    })

    it('reads requested object attributes through the S3 SDK', async () => {
      const bucket = await createBucket(client)
      await client.send(
        new PutObjectCommand({ Bucket: bucket, Key: 'attributes.txt', Body: 'hello' })
      )
      const head = await client.send(
        new HeadObjectCommand({ Bucket: bucket, Key: 'attributes.txt' })
      )
      const attributes = await client.send(
        new GetObjectAttributesCommand({
          Bucket: bucket,
          Key: 'attributes.txt',
          ObjectAttributes: ['ObjectSize', 'ETag'],
        })
      )
      expect(attributes.ObjectSize).toBe(5)
      expect(attributes.ETag).toBe(head.ETag?.replaceAll('"', ''))
      expect(attributes.LastModified).toBeInstanceOf(Date)
      expect(attributes.StorageClass).toBeUndefined()
      await client.send(new PutObjectCommand({ Bucket: bucket, Key: 'empty.txt', Body: '' }))
      const empty = await client.send(
        new GetObjectAttributesCommand({
          Bucket: bucket,
          Key: 'empty.txt',
          ObjectAttributes: ['ObjectSize'],
        })
      )
      expect(empty.ObjectSize).toBe(0)
      const signedUrl = await getSignedUrl(
        client,
        new GetObjectAttributesCommand({
          Bucket: bucket,
          Key: 'attributes.txt',
          ObjectAttributes: ['ObjectSize'],
        }),
        { expiresIn: 100 }
      )
      const presigned = await undiciFetch(signedUrl)
      expect(presigned.status).toBe(200)
      expect(await presigned.text()).toContain('<ObjectSize>5</ObjectSize>')
      await expect(
        client.send(
          new GetObjectAttributesCommand({
            Bucket: bucket,
            Key: 'attributes.txt',
            VersionId: 'null',
            ObjectAttributes: ['ObjectSize'],
          })
        )
      ).rejects.toMatchObject({ name: 'NotSupported' })
      await expect(
        client.send(
          new GetObjectAttributesCommand({
            Bucket: bucket,
            Key: 'missing',
            ObjectAttributes: ['ObjectSize'],
          })
        )
      ).rejects.toMatchObject({ name: 'NoSuchKey' })
    })

    it('reads the current version and hides a current delete marker', async () => {
      mergeConfig({ storageVersioningEnabled: true })
      const bucket = `VersionedBucket-${randomUUID()}`
      const created = await testApp.inject({
        method: 'POST',
        url: '/bucket',
        headers: { authorization: `Bearer ${await serviceKeyAsync}` },
        payload: { name: bucket, versioning_status: 'ENABLED' },
      })
      expect(created.statusCode).toBe(200)
      const key = 'attributes.txt'
      await client.send(new PutObjectCommand({ Bucket: bucket, Key: key, Body: 'first' }))
      const first = await client.send(
        new GetObjectAttributesCommand({
          Bucket: bucket,
          Key: key,
          ObjectAttributes: ['ObjectSize'],
        })
      )
      await client.send(new PutObjectCommand({ Bucket: bucket, Key: key, Body: 'second version' }))
      const second = await client.send(
        new GetObjectAttributesCommand({
          Bucket: bucket,
          Key: key,
          ObjectAttributes: ['ObjectSize'],
        })
      )
      expect(first.ObjectSize).toBe(5)
      expect(first.VersionId).toBeTruthy()
      expect(second.ObjectSize).toBe(14)
      expect(second.VersionId).toBeTruthy()
      expect(second.VersionId).not.toBe(first.VersionId)
      await expect(
        client.send(
          new GetObjectAttributesCommand({
            Bucket: bucket,
            Key: key,
            VersionId: first.VersionId,
            ObjectAttributes: ['ObjectSize'],
          })
        )
      ).rejects.toMatchObject({ name: 'NotSupported' })
      await client.send(new DeleteObjectCommand({ Bucket: bucket, Key: key }))
      await expect(
        client.send(
          new GetObjectAttributesCommand({
            Bucket: bucket,
            Key: key,
            ObjectAttributes: ['ObjectSize'],
          })
        )
      ).rejects.toMatchObject({ name: 'NoSuchKey' })
    })

    it('applies RLS to GetObjectAttributes', async () => {
      const bucketName = await createBucket(client, 'attributes-rls', false)
      const allowedKey = `allowed/${randomUUID()}.jpg`
      const deniedKey = `denied/${randomUUID()}.jpg`
      const policyName = `s3_attributes_${randomUUID().replaceAll('-', '_')}`
      const adminUser = await getServiceKeyUser(tenantId)
      const db = await getPostgresConnection({
        tenantId,
        user: adminUser,
        superUser: adminUser,
        host: 'localhost',
      })
      const anonKey = await anonKeyAsync
      const anonClient = new S3Client({
        endpoint: `${baseUrl}/s3`,
        forcePathStyle: true,
        region: storageS3Region,
        credentials: { accessKeyId: tenantId, secretAccessKey: anonKey, sessionToken: anonKey },
      })

      try {
        await Promise.all([
          uploadFile(client, bucketName, allowedKey, 1),
          uploadFile(client, bucketName, deniedKey, 1),
        ])
        await db.query(`
          CREATE POLICY "${policyName}" ON storage.objects AS PERMISSIVE FOR SELECT TO "anon"
          USING (bucket_id = '${bucketName}' AND name = '${allowedKey}')
        `)

        const input = { Bucket: bucketName, ObjectAttributes: ['ObjectSize' as const] }
        const allowed = await anonClient.send(
          new GetObjectAttributesCommand({ ...input, Key: allowedKey })
        )
        expect(allowed.ObjectSize).toBe(1024)
        await expect(
          anonClient.send(new GetObjectAttributesCommand({ ...input, Key: deniedKey }))
        ).rejects.toMatchObject({ name: 'NoSuchKey' })
      } finally {
        anonClient.destroy()
        await db.query(`DROP POLICY IF EXISTS "${policyName}" ON storage.objects`)
        db.dispose()
        await client
          .send(
            new DeleteObjectsCommand({
              Bucket: bucketName,
              Delete: { Objects: [{ Key: allowedKey }, { Key: deniedKey }] },
            })
          )
          .catch(() => undefined)
        await client.send(new DeleteBucketCommand({ Bucket: bucketName })).catch(() => undefined)
      }
    })

    describe('CreateBucketCommand', () => {
      it('creates a bucket', async () => {
        const createBucketRequest = new CreateBucketCommand({
          Bucket: `SomeBucket-${randomUUID()}`,
          ACL: 'public-read',
        })

        const { Location } = await client.send(createBucketRequest)

        expect(Location).toBeTruthy()
      })

      it('honors an ACL hoisted into a presigned url query', async () => {
        const bucketName = `SomeBucket-${randomUUID()}`
        const signedUrl = await getSignedUrl(
          client,
          new CreateBucketCommand({ Bucket: bucketName, ACL: 'public-read' }),
          { expiresIn: 100 }
        )
        expect(new URL(signedUrl).searchParams.get('x-amz-acl')).toBe('public-read')

        const resp = await undiciFetch(signedUrl, { method: 'PUT' })
        expect(resp.status).toBe(200)

        const bucket = await testApp.inject({
          method: 'GET',
          url: `/bucket/${bucketName}`,
          headers: { authorization: `Bearer ${process.env.SERVICE_KEY}` },
        })
        expect(bucket.json().public).toBe(true)
      })

      it('can get bucket versioning', async () => {
        const bucket = await createBucket(client)
        const bucketVersioningCommand = new GetBucketVersioningCommand({
          Bucket: bucket,
        })

        const resp = await client.send(bucketVersioningCommand)
        expect(resp.Status).toBeUndefined()
        expect(resp.MFADelete).toBeUndefined()
      })

      it('reports Enabled status for a bucket with versioning enabled', async () => {
        mergeConfig({ storageVersioningEnabled: true })
        const bucketName = `VersionedBucket-${randomUUID()}`
        const createResponse = await testApp.inject({
          method: 'POST',
          url: '/bucket',
          headers: { authorization: `Bearer ${await serviceKeyAsync}` },
          payload: {
            name: bucketName,
            versioning_status: 'ENABLED',
          },
        })
        expect(createResponse.statusCode).toBe(200)

        const bucketVersioningCommand = new GetBucketVersioningCommand({
          Bucket: bucketName,
        })

        const resp = await client.send(bucketVersioningCommand)
        expect(resp.Status).toEqual('Enabled')
        expect(resp.MFADelete).toBeUndefined()

        const suspendResponse = await testApp.inject({
          method: 'PUT',
          url: `/bucket/${bucketName}`,
          headers: { authorization: `Bearer ${await serviceKeyAsync}` },
          payload: { versioning_status: 'SUSPENDED' },
        })
        expect(suspendResponse.statusCode).toBe(200)

        const suspended = await client.send(bucketVersioningCommand)
        expect(suspended.Status).toEqual('Suspended')
        expect(suspended.MFADelete).toBeUndefined()
      })

      it('returns not found from S3 GET and HEAD when the current row is a delete marker', async () => {
        mergeConfig({ storageVersioningEnabled: true })
        const bucketName = `marker-bucket-${randomUUID()}`
        const objectName = `marker-${randomUUID()}.txt`
        const createResponse = await testApp.inject({
          method: 'POST',
          url: '/bucket',
          headers: { authorization: `Bearer ${await serviceKeyAsync}` },
          payload: { name: bucketName, versioning_status: 'ENABLED' },
        })
        expect(createResponse.statusCode).toBe(200)

        await client.send(
          new PutObjectCommand({
            Bucket: bucketName,
            Key: objectName,
            Body: Buffer.from('content'),
          })
        )
        await client.send(new DeleteObjectCommand({ Bucket: bucketName, Key: objectName }))

        await expect(
          client.send(new GetObjectCommand({ Bucket: bucketName, Key: objectName }))
        ).rejects.toMatchObject({
          name: 'NoSuchKey',
          $metadata: expect.objectContaining({ httpStatusCode: 404 }),
        })
        // S3 HEAD responses have no XML error body from which the AWS SDK can
        // recover NoSuchKey, so the SDK exposes its generic NotFound name.
        await expect(
          client.send(new HeadObjectCommand({ Bucket: bucketName, Key: objectName }))
        ).rejects.toMatchObject({
          name: 'NotFound',
          $metadata: expect.objectContaining({ httpStatusCode: 404 }),
        })
      })

      it('can get bucket location', async () => {
        const bucket = await createBucket(client)
        const getBucketLocationCommand = new GetBucketLocationCommand({
          Bucket: bucket,
        })
        const expectedLocation = storageS3Region === 'us-east-1' ? '' : storageS3Region

        const resp = await client.send(getBucketLocationCommand)
        expect(resp.LocationConstraint).toBe(expectedLocation || undefined)

        const signedUrl = await getSignedUrl(client, getBucketLocationCommand, { expiresIn: 100 })
        const rawResponse = await fetch(signedUrl, {
          headers: { accept: 'application/xml' },
        })
        const rawBody = (await rawResponse.text()).replace(/^<\?xml[^>]*\?>/, '')

        expect(rawResponse.status).toBe(200)
        const locationTag = '<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/"'
        expect(rawBody).toBe(
          expectedLocation
            ? `${locationTag}>${expectedLocation}</LocationConstraint>`
            : `${locationTag}/>`
        )
      })
    })

    describe('DeleteBucketCommand', () => {
      it('can delete an empty bucket', async () => {
        const bucketName = await createBucket(client)
        const deleteBucketRequest = new DeleteBucketCommand({
          Bucket: bucketName,
        })

        const resp = await client.send(deleteBucketRequest)
        expect(resp.$metadata.httpStatusCode).toBe(204)
      })

      it('cannot delete a non empty bucket', async () => {
        const bucketName = await createBucket(client)
        await uploadFile(client, bucketName, 'test-1.jpg', 1)
        const deleteBucketRequest = new DeleteBucketCommand({
          Bucket: bucketName,
        })

        try {
          await client.send(deleteBucketRequest)
          throw new Error('Should not reach here')
        } catch (e) {
          expect((e as Error).message).not.toBe('Should not reach here')
          expect((e as S3ServiceException).$metadata.httpStatusCode).toBe(409)
          expect((e as S3ServiceException).name).toBe('BucketNotEmpty')
          expect((e as S3ServiceException).message).toBe(
            'The bucket you tried to delete is not empty'
          )
        }
      })
    })

    describe('HeadBucketCommand', () => {
      it('return bucket information when exists', async () => {
        const bucketName = await createBucket(client)
        const headBucketRequest = new HeadBucketCommand({
          Bucket: bucketName,
        })

        const resp = await client.send(headBucketRequest)
        expect(resp.$metadata.httpStatusCode).toBe(200)
        expect(resp.BucketRegion).toBe(storageS3Region)
      })

      it('will return bucket not found error', async () => {
        const headBucketRequest = new HeadBucketCommand({
          Bucket: 'dont-exist-bucket',
        })

        try {
          await client.send(headBucketRequest)
          throw new Error('Should not reach here')
        } catch (e) {
          expect((e as S3ServiceException).$metadata.httpStatusCode).toBe(404)
        }
      })
    })

    describe('ListBucketsCommand', () => {
      it('can list buckets', async () => {
        await createBucket(client)
        const listBuckets = new ListBucketsCommand({})

        const resp = await client.send(listBuckets)
        expect(resp.Buckets?.length || 0).toBeGreaterThan(0)
      })

      it('matches bucket prefixes literally and case-sensitively', async () => {
        const base = `list-prefix-${randomUUID()}`
        const prefix = `${base}_`
        const matching = [`${prefix}a`, `${prefix}b`]
        const nonMatching = [`${base}xc`, `${prefix.toUpperCase()}d`]
        await Promise.all(
          [...matching, ...nonMatching].map((Bucket) =>
            client.send(new CreateBucketCommand({ Bucket }))
          )
        )

        const resp = await client.send(new ListBucketsCommand({ Prefix: prefix }))

        expect(resp.Buckets?.map((bucket) => bucket.Name).sort()).toEqual(matching)
        expect(resp.Prefix).toBe(prefix)
      })

      it('pages buckets in name order with max-buckets and continuation-token', async () => {
        const prefix = `list-page-${randomUUID()}-`
        const names = ['a-c', 'ab', 'B', 'a', 'b', 'c', 'd'].map((suffix) => `${prefix}${suffix}`)
        await Promise.all(names.map((Bucket) => client.send(new CreateBucketCommand({ Bucket }))))

        const fullList = await client.send(new ListBucketsCommand({ Prefix: prefix }))
        const orderedNames = fullList.Buckets?.map((bucket) => bucket.Name) ?? []
        expect([...orderedNames].sort()).toEqual([...names].sort())

        const pages: (string | undefined)[][] = []
        for await (const page of paginateListBuckets({ client, pageSize: 2 }, { Prefix: prefix })) {
          pages.push(page.Buckets?.map((bucket) => bucket.Name) ?? [])
        }

        expect(pages).toEqual([
          orderedNames.slice(0, 2),
          orderedNames.slice(2, 4),
          orderedNames.slice(4, 6),
          orderedNames.slice(6),
        ])
      })

      it('starts from the beginning when the continuation token is empty', async () => {
        const prefix = `list-empty-token-${randomUUID()}-`
        const names = [`${prefix}a`, `${prefix}b`]
        await Promise.all(names.map((Bucket) => client.send(new CreateBucketCommand({ Bucket }))))

        const { requestUrl, headers } = await createSignedS3Request({
          baseUrl,
          path: '/s3/',
          method: 'GET',
          query: { prefix, 'continuation-token': '' },
        })
        expect(requestUrl.searchParams.get('continuation-token')).toBe('')

        const response = await undiciFetch(requestUrl, { headers })
        const body = await response.text()
        expect(response.status).toBe(200)
        for (const name of names) {
          expect(body).toContain(`<Name>${name}</Name>`)
        }
        expect(body).not.toContain('<ContinuationToken>')
      })

      it.each([
        { name: 'the storage region', bucketRegion: storageS3Region },
        { name: 'the storage region in uppercase', bucketRegion: storageS3Region.toUpperCase() },
      ])(
        'returns the region for each bucket when bucket-region is $name',
        async ({ bucketRegion }) => {
          const prefix = `list-region-${randomUUID()}-`
          const names = [`${prefix}a`, `${prefix}b`]
          await Promise.all(names.map((Bucket) => client.send(new CreateBucketCommand({ Bucket }))))

          const listed = await client.send(
            new ListBucketsCommand({ Prefix: prefix, BucketRegion: bucketRegion })
          )
          expect(listed.Buckets?.map(({ Name, BucketRegion }) => ({ Name, BucketRegion }))).toEqual(
            names.map((Name) => ({ Name, BucketRegion: storageS3Region }))
          )

          const plain = await client.send(new ListBucketsCommand({}))
          expect(plain.Buckets?.some(({ BucketRegion }) => BucketRegion !== undefined)).toBe(false)
        }
      )

      it('rejects a bucket-region for another region', async () => {
        try {
          await client.send(new ListBucketsCommand({ BucketRegion: `not-${storageS3Region}` }))
          throw new Error('Should not reach here')
        } catch (e) {
          expect((e as S3ServiceException).$metadata.httpStatusCode).toBe(400)
          expect((e as S3ServiceException).name).toBe('InvalidArgument')
          expect((e as S3ServiceException).message).toBe(
            'Requests with bucket-region specified must be made to the corresponding regional endpoint'
          )
        }
      })

      it.each([
        { name: 'a NUL prefix', input: { Prefix: 'logs\u0000' } },
        { name: 'max-buckets 0', input: { MaxBuckets: 0 } },
        { name: 'an invalid continuation token', input: { ContinuationToken: 'not-a-token' } },
      ])('rejects $name', async ({ input }) => {
        await expect(client.send(new ListBucketsCommand(input))).rejects.toMatchObject({
          $metadata: { httpStatusCode: 400 },
        })
      })
    })

    describe('ListObjectCommand', () => {
      it('list empty bucket', async () => {
        const bucket = await createBucket(client)
        const listBuckets = new ListObjectsCommand({
          Bucket: bucket,
        })

        const resp = await client.send(listBuckets)
        expect(resp.Contents?.length).toBe(undefined)
      })

      it('list all keys', async () => {
        const bucket = await createBucket(client)
        const listBuckets = new ListObjectsCommand({
          Bucket: bucket,
        })

        await Promise.all([
          uploadFile(client, bucket, 'test-1.jpg', 1),
          uploadFile(client, bucket, 'prefix-1/test-1.jpg', 1),
          uploadFile(client, bucket, 'prefix-3/test-1.jpg', 1),
        ])

        const resp = await client.send(listBuckets)
        expect(resp.Contents?.length).toBe(3)
      })

      it('list all keys with pagination', async () => {
        const bucket = await createBucket(client)
        const listObjects = new ListObjectsCommand({
          Bucket: bucket,
          Delimiter: '/',
          MaxKeys: 1,
        })

        await Promise.all([
          uploadFile(client, bucket, 'test-1.jpg', 1),
          uploadFile(client, bucket, 'prefix-1/test-1.jpg', 1),
          uploadFile(client, bucket, 'prefix-3/test-1.jpg', 1),
          uploadFile(client, bucket, 'prefix-4/test-1.jpg', 1),
        ])

        const resp = await client.send(listObjects)
        expect(resp.CommonPrefixes?.length).toBe(1)
        expect(resp.IsTruncated).toBe(true)

        const listObjects2 = new ListObjectsCommand({
          Bucket: bucket,
          Delimiter: '/',
          MaxKeys: 3,
          Marker: resp.NextMarker,
        })
        const resp2 = await client.send(listObjects2)
        expect(resp2.Marker).toBe(resp.NextMarker)
        expect(resp2.CommonPrefixes?.length).toBe(2)
        expect(resp2.Contents?.length).toBe(1)
      })

      it('skips the common prefix containing the Marker', async () => {
        const bucket = await createBucket(client)
        const marker = 'photos/2024/jan/01.jpg'
        await Promise.all([
          uploadFile(client, bucket, marker, 1),
          uploadFile(client, bucket, 'photos/2024/sep/01.jpg', 1),
          uploadFile(client, bucket, 'photos/2025/jan/01.jpg', 1),
          uploadFile(client, bucket, 'photos/index.jpg', 1),
        ])

        const input = { Bucket: bucket, Prefix: 'photos/', Delimiter: '/', MaxKeys: 1 }
        const first = await client.send(new ListObjectsCommand({ ...input, Marker: marker }))
        expect(first.Marker).toBe(marker)
        expect(first.CommonPrefixes).toEqual([{ Prefix: 'photos/2025/' }])
        expect(first.IsTruncated).toBe(true)
        expect(first.NextMarker).toBe('photos/2025/')

        const next = await client.send(
          new ListObjectsCommand({ ...input, Marker: first.NextMarker })
        )
        expect(next.Contents?.map((object) => object.Key)).toEqual(['photos/index.jpg'])
        expect(next.IsTruncated).toBe(false)
      })

      it.each([
        ['U+D7FF', '\uD7FF'],
        ['U+10FFFF', '\u{10FFFF}'],
      ])(
        'lists keys past a Marker containing Unicode boundary delimiter %s',
        async (_label, delimiter) => {
          const bucket = await createBucket(client)
          await uploadFile(client, bucket, 'z.txt', 1)

          const marker = `a${delimiter}leaf`
          const resp = await client.send(
            new ListObjectsCommand({
              Bucket: bucket,
              Delimiter: delimiter,
              Marker: marker,
            })
          )
          expect(resp.Marker).toBe(marker)
          expect(resp.Contents?.map((object) => object.Key)).toEqual(['z.txt'])
          expect(resp.CommonPrefixes).toBeUndefined()
          expect(resp.IsTruncated).toBe(false)
        }
      )

      it('omits NextMarker when truncated without a delimiter', async () => {
        const bucket = await createBucket(client)

        await Promise.all([
          uploadFile(client, bucket, 'a.jpg', 1),
          uploadFile(client, bucket, 'b.jpg', 1),
          uploadFile(client, bucket, 'c.jpg', 1),
        ])

        const truncated = await client.send(new ListObjectsCommand({ Bucket: bucket, MaxKeys: 2 }))
        expect(truncated.IsTruncated).toBe(true)
        // Per the S3 spec, NextMarker is only returned when the Delimiter
        // request parameter is specified.
        expect(truncated.NextMarker).toBeUndefined()
      })

      it('omits NextMarker when the response is not truncated', async () => {
        const bucket = await createBucket(client)

        await uploadFile(client, bucket, 'only.jpg', 1)

        const resp = await client.send(new ListObjectsCommand({ Bucket: bucket }))
        expect(resp.IsTruncated).toBe(false)
        expect(resp.NextMarker).toBeUndefined()
      })

      it('sets NextMarker when truncated with a delimiter', async () => {
        const bucket = await createBucket(client)

        await Promise.all([
          uploadFile(client, bucket, 'p1/test-1.jpg', 1),
          uploadFile(client, bucket, 'p2/test-1.jpg', 1),
          uploadFile(client, bucket, 'p3/test-1.jpg', 1),
        ])

        const resp = await client.send(
          new ListObjectsCommand({ Bucket: bucket, Delimiter: '/', MaxKeys: 1 })
        )
        expect(resp.IsTruncated).toBe(true)
        expect(resp.NextMarker).toBeDefined()

        const next = await client.send(
          new ListObjectsCommand({
            Bucket: bucket,
            Delimiter: '/',
            MaxKeys: 10,
            Marker: resp.NextMarker,
          })
        )
        expect(next.CommonPrefixes?.length).toBeGreaterThan(0)
      })
    })

    describe('ListObjectsV2Command', () => {
      it('list empty bucket', async () => {
        const bucket = await createBucket(client)
        const listBuckets = new ListObjectsV2Command({
          Bucket: bucket,
        })

        const resp = await client.send(listBuckets)
        expect(resp.Contents?.length).toBe(undefined)
      })

      it('list all keys', async () => {
        const bucket = await createBucket(client)
        const listBuckets = new ListObjectsV2Command({
          Bucket: bucket,
        })

        await Promise.all([
          uploadFile(client, bucket, 'test-1.jpg', 1),
          uploadFile(client, bucket, 'prefix-1/test-1.jpg', 1),
          uploadFile(client, bucket, 'prefix-3/test-1.jpg', 1),
        ])

        const resp = await client.send(listBuckets)
        expect(resp.Contents?.length).toBe(3)
      })

      it('list objects with aws specific uri encoding', async () => {
        const bucket = await createBucket(client)
        const testObject1 = 'test (1).jpg'
        const testObject2 = `prefix-1/test-1!'(123)*.jpg`

        await Promise.all([testObject1, testObject2].map((v) => uploadFile(client, bucket, v, 1)))

        const resp = await client.send(
          new ListObjectsV2Command({
            Bucket: bucket,
          })
        )
        expect(resp.Contents?.length).toBe(2)

        const resp2 = await client.send(
          new ListObjectsV2Command({
            Bucket: bucket,
            Prefix: 'test (',
          })
        )
        expect(resp2.Contents?.length).toBe(1)
        expect(resp2.Contents).toEqual([
          expect.objectContaining({
            Key: testObject1,
          }),
        ])

        const resp3 = await client.send(
          new ListObjectsV2Command({
            Bucket: bucket,
            Prefix: `prefix-1/test-1!'(123)*`,
          })
        )
        expect(resp3.Contents?.length).toBe(1)
        expect(resp3.Contents).toEqual([
          expect.objectContaining({
            Key: testObject2,
          }),
        ])

        const encoded = await client.send(
          new ListObjectsV2Command({
            Bucket: bucket,
            Prefix: `prefix-1/test-1!'(`,
            Delimiter: '/',
            StartAfter: `prefix-1/test-1!'`,
            EncodingType: 'url',
          })
        )
        expect(encoded.Prefix).toBe('prefix-1%2Ftest-1%21%27%28')
        expect(encoded.Delimiter).toBe('%2F')
        expect(encoded.StartAfter).toBe('prefix-1%2Ftest-1%21%27')
        expect(encoded.Contents).toEqual([
          expect.objectContaining({
            Key: 'prefix-1%2Ftest-1%21%27%28123%29%2A.jpg',
          }),
        ])
      })

      it('list keys and common prefixes', async () => {
        const bucket = await createBucket(client)
        const listBuckets = new ListObjectsV2Command({
          Bucket: bucket,
          Delimiter: '/',
        })

        await Promise.all([
          uploadFile(client, bucket, 'test-1.jpg', 1),
          uploadFile(client, bucket, 'prefix-1/test-1.jpg', 1),
          uploadFile(client, bucket, 'prefix-3/test-1.jpg', 1),
        ])

        const resp = await client.send(listBuckets)
        expect(resp.Contents?.length).toBe(1)
        expect(resp.CommonPrefixes?.length).toBe(2)
        expect(resp.KeyCount).toBe(3)
      })

      it('paginate keys and common prefixes', async () => {
        const bucket = await createBucket(client)
        const listBucketsPage1 = new ListObjectsV2Command({
          Bucket: bucket,
          Delimiter: '/',
          MaxKeys: 1,
        })

        await Promise.all([
          uploadFile(client, bucket, 'test-1.jpg', 1),
          uploadFile(client, bucket, 'prefix-1/test-1.jpg', 1),
          uploadFile(client, bucket, 'prefix-3/test-1.jpg', 1),
        ])

        const objectsPage1 = await client.send(listBucketsPage1)
        expect(objectsPage1.Contents?.length).toBe(undefined)
        expect(objectsPage1.CommonPrefixes?.length).toBe(1)
        expect(objectsPage1.CommonPrefixes?.[0].Prefix).toBe('prefix-1/')

        const listBucketsPage2 = new ListObjectsV2Command({
          Bucket: bucket,
          Delimiter: '/',
          MaxKeys: 1,
          ContinuationToken: objectsPage1.NextContinuationToken,
        })

        const objectsPage2 = await client.send(listBucketsPage2)

        expect(objectsPage2.Contents?.length).toBe(undefined)
        expect(objectsPage2.CommonPrefixes?.length).toBe(1)
        expect(objectsPage2.CommonPrefixes?.[0].Prefix).toBe('prefix-3/')

        const listBucketsPage3 = new ListObjectsV2Command({
          Bucket: bucket,
          Delimiter: '/',
          MaxKeys: 1,
          ContinuationToken: objectsPage2.NextContinuationToken,
        })

        const objectsPage3 = await client.send(listBucketsPage3)

        expect(objectsPage3.Contents?.length).toBe(1)
        expect(objectsPage3.CommonPrefixes?.length).toBe(undefined)
        expect(objectsPage3.Contents?.[0].Key).toBe('test-1.jpg')
      })

      it('paginate keys and common prefixes using StartAfter', async () => {
        const bucket = await createBucket(client)
        const listBucketsPage1 = new ListObjectsV2Command({
          Bucket: bucket,
          Delimiter: '/',
          MaxKeys: 1,
          StartAfter: 'prefix-1/test-1.jpg',
        })

        await Promise.all([
          uploadFile(client, bucket, 'test-1.jpg', 1),
          uploadFile(client, bucket, 'prefix-1/test-1.jpg', 1),
          uploadFile(client, bucket, 'prefix-1/test-2.jpg', 1),
          uploadFile(client, bucket, 'prefix-3/test-1.jpg', 1),
        ])

        const objectsPage1 = await client.send(listBucketsPage1)
        expect(objectsPage1.Contents?.length).toBe(undefined)
        expect(objectsPage1.CommonPrefixes?.length).toBe(1)
        expect(objectsPage1.CommonPrefixes?.[0].Prefix).toBe('prefix-3/')
        expect(objectsPage1.StartAfter).toBe('prefix-1/test-1.jpg')
        expect(objectsPage1.IsTruncated).toBe(true)

        const listBucketsPage2 = new ListObjectsV2Command({
          Bucket: bucket,
          Delimiter: '/',
          MaxKeys: 1,
          StartAfter: 'prefix-1/test-1.jpg',
          ContinuationToken: objectsPage1.NextContinuationToken,
        })

        const objectsPage2 = await client.send(listBucketsPage2)

        expect(objectsPage2.Contents?.length).toBe(1)
        expect(objectsPage2.Contents?.[0].Key).toBe('test-1.jpg')
        expect(objectsPage2.CommonPrefixes?.length).toBe(undefined)

        const listBucketsPage3 = new ListObjectsV2Command({
          Bucket: bucket,
          Delimiter: '/',
          MaxKeys: 1,
          ContinuationToken: objectsPage2.NextContinuationToken,
          StartAfter: 'prefix-3/test-1.jpg',
        })

        const objectsPage3 = await client.send(listBucketsPage3)

        expect(objectsPage3.Contents?.length).toBe(1)
        expect(objectsPage3.CommonPrefixes?.length).toBe(undefined)
        expect(objectsPage3.Contents?.[0].Key).toBe('test-1.jpg')
        expect(objectsPage3.IsTruncated).toBe(false)
      })

      it.each([
        ['U+D7FF', '\uD7FF'],
        ['U+10FFFF', '\u{10FFFF}'],
      ])(
        'lists keys past a StartAfter containing Unicode boundary delimiter %s',
        async (_label, delimiter) => {
          const bucket = await createBucket(client)
          await uploadFile(client, bucket, 'z.txt', 1)

          const startAfter = `a${delimiter}leaf`
          const resp = await client.send(
            new ListObjectsV2Command({
              Bucket: bucket,
              Delimiter: delimiter,
              StartAfter: startAfter,
            })
          )
          expect(resp.StartAfter).toBe(startAfter)
          expect(resp.Contents?.map((object) => object.Key)).toEqual(['z.txt'])
          expect(resp.CommonPrefixes).toBeUndefined()
          expect(resp.IsTruncated).toBe(false)
        }
      )

      it('accepts the legacy default sort order and rejects unsupported S3 token fields', async () => {
        const bucket = await createBucket(client)

        const legacyToken = Buffer.from('o:asc').toString('base64')
        const legacyResponse = await client.send(
          new ListObjectsV2Command({ Bucket: bucket, ContinuationToken: legacyToken })
        )
        expect(legacyResponse.$metadata.httpStatusCode).toBe(200)

        for (const tokenPart of [
          'o:desc',
          'c:created_at',
          'a:1970-01-01T00:00:00.000Z',
          'v:version-id',
          'r:infinity',
          'n:include',
          'd:include',
          'e:true',
        ]) {
          const tamperedToken = Buffer.from(tokenPart).toString('base64')

          try {
            await client.send(
              new ListObjectsV2Command({
                Bucket: bucket,
                ContinuationToken: tamperedToken,
              })
            )
            throw new Error('Should not reach here')
          } catch (e) {
            expect((e as Error).message).not.toBe('Should not reach here')
            expect((e as S3ServiceException).$metadata.httpStatusCode).toBe(400)
          }
        }
      })

      it('lists an entity-heavy first page without XML expansion failure', async () => {
        const bucket = await createBucket(client)
        const minEntityExpansions = 2000
        const pageSize = 10
        const entityRefsPerKey = Math.ceil(minEntityExpansions / pageSize)
        const entityRun = '&'.repeat(entityRefsPerKey)
        const names = Array.from({ length: pageSize + 1 }, (_, i) => {
          return `key-${String(i).padStart(2, '0')}-${entityRun}.txt`
        })

        for (let i = 0; i < names.length; i += pageSize) {
          await Promise.all(
            names.slice(i, i + pageSize).map((name) =>
              client.send(
                new PutObjectCommand({
                  Bucket: bucket,
                  Key: name,
                  Body: Buffer.alloc(1),
                  ContentType: 'text/plain',
                })
              )
            )
          )
        }

        const page1 = await client.send(
          new ListObjectsV2Command({
            Bucket: bucket,
            MaxKeys: pageSize,
          })
        )

        expect(page1.Contents).toHaveLength(pageSize)
        expect(page1.IsTruncated).toBe(true)
        expect(page1.NextContinuationToken).toBeTruthy()
        expect(page1.Contents?.map((entry) => entry.Key)).toEqual(names.slice(0, pageSize))

        const page2 = await client.send(
          new ListObjectsV2Command({
            Bucket: bucket,
            ContinuationToken: page1.NextContinuationToken,
            MaxKeys: pageSize,
          })
        )

        expect(page2.Contents).toHaveLength(1)
        expect(page2.IsTruncated).toBe(false)
        expect(page2.Contents?.map((entry) => entry.Key)).toEqual(names.slice(pageSize))
      }, 60000)
    })

    for (const urlEncode of [true, false]) {
      const enc = urlEncode ? 'url' : undefined
      it(`paginate objects in folder with prefix, Encoding=${enc}`, async () => {
        const bucket = await createBucket(client)
        const prefixPath = 'this/is/the/path/'

        await Promise.all(
          new Array(11)
            .fill(1)
            .map((_, i) => uploadFile(client, bucket, prefixPath + `a-video-file-${i}.mp4`, 1))
        )

        const seenTokens = new Set()

        let continuationToken: string | undefined = undefined
        let isTruncated = true
        let totalCount = 0
        let totalPages = 0

        while (isTruncated) {
          const resp: ListObjectsV2CommandOutput = await client.send(
            new ListObjectsV2Command({
              Bucket: bucket,
              Prefix: prefixPath,
              MaxKeys: 3,
              ContinuationToken: continuationToken,
              EncodingType: enc,
              Delimiter: '/',
            })
          )

          isTruncated = resp.IsTruncated ?? false
          totalCount += resp.Contents?.length ?? 0
          totalPages++

          if (isTruncated) {
            expect(resp.Contents?.length ?? 0).toBeGreaterThan(0)
            expect(resp.NextContinuationToken).toBeTruthy()
          }

          expect(seenTokens.has(resp.NextContinuationToken)).toBe(false)
          seenTokens.add(resp.NextContinuationToken)

          continuationToken = resp.NextContinuationToken
        }
        expect(totalCount).toBe(11)
        expect(totalPages).toBe(4)
      })
    }

    describe('MultiPart Form Data Upload', () => {
      // Hand-signs a POST policy with the server's S3 credentials, returning the
      // form fields a client would submit. Lets us craft conditions the AWS SDK
      // won't generate on its own
      function signPostPolicy(policy: Record<string, unknown>, longDate = formatAwsDate()) {
        const shortDate = longDate.slice(0, 8)
        const policyB64 = Buffer.from(JSON.stringify(policy)).toString('base64')
        const hmac = (key: Buffer | string, data: string) =>
          createHmac('sha256', key).update(data, 'utf-8').digest()
        const kDate = hmac('AWS4' + s3ProtocolAccessKeySecret!, shortDate)
        const kRegion = hmac(kDate, storageS3Region)
        const kService = hmac(kRegion, 's3')
        const kSigning = hmac(kService, 'aws4_request')
        const signature = hmac(kSigning, policyB64).toString('hex')
        const credential = `${s3ProtocolAccessKeyId}/${shortDate}/${storageS3Region}/s3/aws4_request`
        return { policyB64, signature, credential, longDate }
      }

      it('can upload using multipart/form-data', async () => {
        const webhookSpy = vi
          .spyOn(ObjectCreatedPostEvent, 'sendWebhook')
          .mockResolvedValue(undefined)

        const bucketName = await createBucket(client)
        const signedURL = await createPresignedPost(client, {
          Bucket: bucketName,
          Key: 'test.jpg',
          Expires: 5000,
          Fields: {
            'Content-Type': 'image/jpg',
            'X-Amz-Meta-Custom': 'meta-field',
          },
        })

        const formData = new FormData()
        Object.keys(signedURL.fields).forEach((key) => {
          formData.set(key, signedURL.fields[key])
        })

        const data = Buffer.alloc(1024)
        formData.set('file', new Blob([data]), 'test.jpg')

        const resp = await fetch(signedURL.url, { method: 'POST', body: formData })

        expect(resp.status).toBe(204)

        // Verify webhook was called with correct data
        expect(webhookSpy).toHaveBeenCalledTimes(1)
        const webhookCall = webhookSpy.mock.calls[0][0] as unknown as ObjectCreatedEvent
        expect(webhookCall).toMatchObject({
          tenant: expect.objectContaining({ ref: tenantId }),
          name: 'test.jpg',
          version: expect.any(String),
          bucketId: bucketName,
          reqId: expect.any(String),
          metadata: expect.any(Object),
          uploadType: 's3',
        })
        expect(webhookCall.metadata).toBeDefined()
        expect(webhookCall.metadata).toHaveProperty('size')
      })

      it('stores the Content-Encoding field of a multipart/form-data upload', async () => {
        const bucketName = await createBucket(client)
        const signedURL = await createPresignedPost(client, {
          Bucket: bucketName,
          Key: 'test.gz',
          Expires: 5000,
          Fields: {
            'Content-Type': 'application/octet-stream',
            'Content-Encoding': 'gzip',
          },
        })

        const formData = new FormData()
        Object.keys(signedURL.fields).forEach((key) => {
          formData.set(key, signedURL.fields[key])
        })
        formData.set('file', new Blob([gzipSync('payload')]), 'test.gz')

        const resp = await fetch(signedURL.url, { method: 'POST', body: formData })

        expect(resp.status).toBe(204)
        const head = await client.send(
          new HeadObjectCommand({ Bucket: bucketName, Key: 'test.gz' })
        )
        expect(head.ContentEncoding).toBe('gzip')
      })

      describe('success_action_status', () => {
        const uploadWithStatus = async (bucketName: string, status: string) => {
          const signedURL = await createPresignedPost(client, {
            Bucket: bucketName,
            Key: 'folder/test.jpg',
            Expires: 5000,
            Fields: { success_action_status: status },
          })

          const formData = new FormData()
          Object.keys(signedURL.fields).forEach((key) => {
            formData.set(key, signedURL.fields[key])
          })
          formData.set('file', new Blob([Buffer.alloc(16)]), 'test.jpg')

          return fetch(signedURL.url, { method: 'POST', body: formData })
        }

        it.each([
          ['200', 200],
          ['204', 204],
          ['202', 204],
        ])('replies to %s with status %d and an empty body', async (status, expected) => {
          const bucketName = await createBucket(client)

          const resp = await uploadWithStatus(bucketName, status)

          expect(resp.status).toBe(expected)
          expect(resp.headers.get('etag')).toBeTruthy()
          expect(await resp.text()).toBe('')
        })

        it('answers 201 with a PostResponse document', async () => {
          const bucketName = await createBucket(client)

          const resp = await uploadWithStatus(bucketName, '201')

          expect(resp.status).toBe(201)
          expect(resp.headers.get('content-type')).toContain('application/xml')
          const head = await client.send(
            new HeadObjectCommand({ Bucket: bucketName, Key: 'folder/test.jpg' })
          )
          expect(resp.headers.get('etag')).toBe(head.ETag)
          const body = await resp.text()
          expect(body).toContain('<PostResponse')
          expect(body).toContain(`<Location>${bucketName}/folder/test.jpg</Location>`)
          expect(body).toContain(`<Bucket>${bucketName}</Bucket>`)
          expect(body).toContain('<Key>folder/test.jpg</Key>')
          expect(body).toContain(`<ETag>${head.ETag}</ETag>`)
        })
      })

      it('prevent uploading files larger than the maxFileSize limit', async () => {
        mergeConfig({
          uploadFileSizeLimit: 1024,
        })
        const bucketName = await createBucket(client)
        const signedURL = await createPresignedPost(client, {
          Bucket: bucketName,
          Key: 'test.jpg',
          Expires: 5000,
          Fields: {
            'Content-Type': 'image/jpg',
          },
        })

        const formData = new FormData()
        Object.keys(signedURL.fields).forEach((key) => {
          formData.set(key, signedURL.fields[key])
        })

        const data = Buffer.alloc(1024 * 2)
        formData.set('file', new Blob([data]), 'test.jpg')

        const resp = await fetch(signedURL.url, { method: 'POST', body: formData })

        expect(resp.status).toBe(413)
        expect(resp.statusText).toBe('Payload Too Large')
      })

      describe('with a signed content-length-range', () => {
        const uploadSized = async (
          bucketName: string,
          size: number,
          [min, max]: [number, number] = [10, 100]
        ) => {
          const signedURL = await createPresignedPost(client, {
            Bucket: bucketName,
            Key: 'sized.bin',
            Expires: 5000,
            Conditions: [['content-length-range', min, max]],
          })

          const formData = new FormData()
          Object.keys(signedURL.fields).forEach((key) => {
            formData.set(key, signedURL.fields[key])
          })
          formData.set('file', new Blob([Buffer.alloc(size)]), 'sized.bin')

          return fetch(signedURL.url, { method: 'POST', body: formData })
        }

        it('accepts a file within the range', async () => {
          const bucketName = await createBucket(client)

          const resp = await uploadSized(bucketName, 50)

          expect(resp.status).toBe(204)
        })

        it.each([10, 100])('accepts a file of exactly %d bytes', async (size) => {
          const bucketName = await createBucket(client)

          const resp = await uploadSized(bucketName, size)

          expect(resp.status).toBe(204)
        })

        it('keeps the tenant limit when the range allows more', async () => {
          mergeConfig({ uploadFileSizeLimit: 1024 })
          const bucketName = await createBucket(client)

          const resp = await uploadSized(bucketName, 2048, [0, 4096])

          expect(resp.status).toBe(413)
        })

        it('keeps the bucket limit when the range allows more', async () => {
          const bucketName = await createBucket(client)
          const update = await testApp.inject({
            method: 'PUT',
            url: `/bucket/${bucketName}`,
            headers: { authorization: `Bearer ${process.env.SERVICE_KEY}` },
            payload: { file_size_limit: 1024 },
          })
          expect(update.statusCode, update.body).toBe(200)

          const resp = await uploadSized(bucketName, 2048, [0, 4096])

          expect(resp.status).toBe(413)
        })

        it('rejects a file larger than the range', async () => {
          const bucketName = await createBucket(client)

          const resp = await uploadSized(bucketName, 101)

          expect(resp.status).toBe(413)
          await expect(
            client.send(new HeadObjectCommand({ Bucket: bucketName, Key: 'sized.bin' }))
          ).rejects.toThrow()
        })

        it('rejects a file smaller than the range without storing it', async () => {
          const bucketName = await createBucket(client)

          const resp = await uploadSized(bucketName, 9)

          expect(resp.status).toBe(400)
          expect(await resp.text()).toContain('EntityTooSmall')
          await expect(
            client.send(new HeadObjectCommand({ Bucket: bucketName, Key: 'sized.bin' }))
          ).rejects.toThrow()
        })
      })

      it('rejects a presigned POST replayed against a different bucket', async () => {
        const signedBucket = await createBucket(client)
        const otherBucket = await createBucket(client)

        const signedURL = await createPresignedPost(client, {
          Bucket: signedBucket,
          Key: 'allowed/test.jpg',
          Expires: 5000,
          Fields: { 'Content-Type': 'image/jpg' },
        })

        const formData = new FormData()
        Object.keys(signedURL.fields).forEach((key) => {
          formData.set(key, signedURL.fields[key])
        })
        formData.set('file', new Blob([Buffer.alloc(16)]), 'object.txt')

        const otherUrl = signedURL.url.replace(`/s3/${signedBucket}`, `/s3/${otherBucket}`)
        const resp = await fetch(otherUrl, { method: 'POST', body: formData })

        expect(resp.status).toBe(403)
      })

      it('rejects a presigned POST whose key violates the signed starts-with condition', async () => {
        const bucketName = await createBucket(client)

        const signedURL = await createPresignedPost(client, {
          Bucket: bucketName,
          // ${filename} produces a `["starts-with", "$key", "allowed/"]` condition
          // biome-ignore lint/suspicious/noTemplateCurlyInString: AWS POST uses a literal ${filename} token
          Key: 'allowed/${filename}',
          Expires: 5000,
          Fields: { 'Content-Type': 'image/jpg' },
        })

        const formData = new FormData()
        Object.keys(signedURL.fields).forEach((key) => {
          formData.set(key, signedURL.fields[key])
        })
        formData.set('key', 'outside/object.txt')
        formData.set('file', new Blob([Buffer.alloc(16)]), 'object.txt')

        const resp = await fetch(signedURL.url, { method: 'POST', body: formData })

        expect(resp.status).toBe(403)
      })

      it('rejects a presigned POST whose Content-Type list violates the signed starts-with condition', async () => {
        const bucketName = await createBucket(client)

        const signedURL = await createPresignedPost(client, {
          Bucket: bucketName,
          Key: 'test.jpg',
          Expires: 5000,
          Conditions: [['starts-with', '$Content-Type', 'image/']],
        })

        const formData = new FormData()
        Object.keys(signedURL.fields).forEach((key) => {
          formData.set(key, signedURL.fields[key])
        })
        formData.set('Content-Type', 'image/png,text/html')
        formData.set('file', new Blob([Buffer.alloc(16)]), 'test.jpg')

        const resp = await fetch(signedURL.url, { method: 'POST', body: formData })

        expect(resp.status).toBe(403)
        expect(await resp.text()).toContain('does not start with')
      })

      it('rejects an expired policy even with a far-future X-Amz-Date', async () => {
        const bucketName = await createBucket(client)

        const { policyB64, signature, credential, longDate } = signPostPolicy(
          {
            expiration: '2020-01-01T00:00:00Z',
            conditions: [{ bucket: bucketName }, ['starts-with', '$key', '']],
          },
          '99991231T235959Z'
        )

        const formData = new FormData()
        formData.set('key', 'some-key.txt')
        formData.set('Policy', policyB64)
        formData.set('X-Amz-Algorithm', 'AWS4-HMAC-SHA256')
        formData.set('X-Amz-Credential', credential)
        formData.set('X-Amz-Date', longDate)
        formData.set('X-Amz-Signature', signature)
        formData.set('file', new Blob([Buffer.alloc(16)]), 'some-key.txt')

        const resp = await fetch(`${baseUrl}/s3/${bucketName}`, { method: 'POST', body: formData })

        expect(resp.status).toBe(400)
        expect(await resp.text()).toContain('<Code>ExpiredToken</Code>')
      })

      it('rejects a key that violates an "eq" key condition', async () => {
        const bucketName = await createBucket(client)

        const { policyB64, signature, credential, longDate } = signPostPolicy({
          expiration: '2099-01-01T00:00:00Z',
          conditions: [{ bucket: bucketName }, ['eq', '$key', 'allowed/exact.txt']],
        })

        const formData = new FormData()
        formData.set('key', 'allowed/different.txt')
        formData.set('Policy', policyB64)
        formData.set('X-Amz-Algorithm', 'AWS4-HMAC-SHA256')
        formData.set('X-Amz-Credential', credential)
        formData.set('X-Amz-Date', longDate)
        formData.set('X-Amz-Signature', signature)
        formData.set('file', new Blob([Buffer.alloc(16)]), 'object.txt')

        const resp = await fetch(`${baseUrl}/s3/${bucketName}`, { method: 'POST', body: formData })

        expect(resp.status).toBe(403)
        const body = await resp.text()
        expect(body).toContain('<Code>AccessDenied</Code>')
        expect(body).toContain('Policy condition failed: "key" does not match')
      })

      it('accepts (and ignores) a field Storage does not act on, when covered by a condition', async () => {
        const bucketName = await createBucket(client)

        // `acl` is a valid AWS POST field that Storage does not implement. As long
        // as it is covered by a condition (the SDK adds one for every Fields
        // entry) it is accepted and ignored, matching AWS-compatible behavior.
        const signedURL = await createPresignedPost(client, {
          Bucket: bucketName,
          Key: 'test.jpg',
          Expires: 5000,
          Fields: { acl: 'public-read' },
        })

        const formData = new FormData()
        Object.keys(signedURL.fields).forEach((key) => {
          formData.set(key, signedURL.fields[key])
        })
        formData.set('file', new Blob([Buffer.alloc(16)]), 'test.jpg')

        const resp = await fetch(signedURL.url, { method: 'POST', body: formData })

        expect(resp.status).toBe(204)
      })

      it('rejects a submitted field that is not covered by any policy condition', async () => {
        const bucketName = await createBucket(client)

        const signedURL = await createPresignedPost(client, {
          Bucket: bucketName,
          Key: 'test.jpg',
          Expires: 5000,
          Fields: { 'Content-Type': 'image/jpg' },
        })

        const formData = new FormData()
        Object.keys(signedURL.fields).forEach((key) => {
          formData.set(key, signedURL.fields[key])
        })
        // An extra field the signed policy never constrained with a condition.
        formData.set('x-amz-meta-extra', 'value')
        formData.set('file', new Blob([Buffer.alloc(16)]), 'test.jpg')

        const resp = await fetch(signedURL.url, { method: 'POST', body: formData })

        expect(resp.status).toBe(403)
      })

      it('allows an uncovered x-ignore- field (AWS exemption)', async () => {
        // AWS exempts fields prefixed with `x-ignore-` from the "every field must
        // be covered by a condition" rule, so an uncovered x-ignore-* field must
        // NOT be rejected (contrast the x-amz-meta-* case above).
        const bucketName = await createBucket(client)

        const signedURL = await createPresignedPost(client, {
          Bucket: bucketName,
          Key: 'test.jpg',
          Expires: 5000,
          Fields: { 'Content-Type': 'image/jpg' },
        })

        const formData = new FormData()
        Object.keys(signedURL.fields).forEach((key) => {
          formData.set(key, signedURL.fields[key])
        })
        formData.set('x-ignore-toolkit-field', 'anything')
        formData.set('file', new Blob([Buffer.alloc(16)]), 'test.jpg')

        const resp = await fetch(signedURL.url, { method: 'POST', body: formData })

        expect(resp.status).toBe(204)
      })
    })

    const startMultipartUpload = async (Bucket: string, Key: string, Body: string) => {
      const { UploadId } = await client.send(new CreateMultipartUploadCommand({ Bucket, Key }))
      expect(UploadId).toBeTruthy()
      const { ETag } = await client.send(
        new UploadPartCommand({ Bucket, Key, UploadId, PartNumber: 1, Body })
      )
      expect(ETag).toBeTruthy()
      const complete = (IfNoneMatch?: string) =>
        client.send(
          new CompleteMultipartUploadCommand({
            Bucket,
            Key,
            UploadId,
            IfNoneMatch,
            MultipartUpload: { Parts: [{ PartNumber: 1, ETag }] },
          })
        )
      return { UploadId, complete }
    }

    describe('MultiPartUpload', () => {
      it('preserves Content-Encoding after completing S3 multipart upload', async () => {
        const bucket = await createBucket(client)
        const key = 'multipart-compressed-object.gz'
        const bytes = gzipSync(Buffer.from('multipart payload'.repeat(100)))

        const created = await client.send(
          new CreateMultipartUploadCommand({
            Bucket: bucket,
            Key: key,
            ContentType: 'application/octet-stream',
            ContentEncoding: 'gzip',
          })
        )
        const part = await client.send(
          new UploadPartCommand({
            Bucket: bucket,
            Key: key,
            UploadId: created.UploadId,
            PartNumber: 1,
            Body: bytes,
            ContentLength: bytes.length,
          })
        )
        await client.send(
          new CompleteMultipartUploadCommand({
            Bucket: bucket,
            Key: key,
            UploadId: created.UploadId,
            MultipartUpload: { Parts: [{ PartNumber: 1, ETag: part.ETag }] },
          })
        )

        const head = await client.send(new HeadObjectCommand({ Bucket: bucket, Key: key }))
        expect(head.ContentEncoding).toBe('gzip')
        expect(head.ContentLength).toBe(bytes.length)
        const downloaded = await client.send(new GetObjectCommand({ Bucket: bucket, Key: key }))
        expect(downloaded.ContentEncoding).toBe('gzip')
        expect(Buffer.from((await downloaded.Body?.transformToByteArray()) ?? [])).toEqual(bytes)
      })

      it('creates a multi part upload', async () => {
        const bucketName = await createBucket(client)
        const createMultiPartUpload = new CreateMultipartUploadCommand({
          Bucket: bucketName,
          Key: 'test-1.jpg',
          ContentType: 'image/jpg',
          CacheControl: 'max-age=2000',
        })
        const resp = await client.send(createMultiPartUpload)
        expect(resp.UploadId).toBeTruthy()
      })

      it('creates a multi part upload for a json object', async () => {
        const bucketName = await createBucket(client)
        const createMultiPartUpload = new CreateMultipartUploadCommand({
          Bucket: bucketName,
          Key: 'test-1.json',
          ContentType: 'application/json',
          CacheControl: 'max-age=2000',
        })

        const resp = await client.send(createMultiPartUpload)
        expect(resp.UploadId).toBeTruthy()
      })

      it('creates a multi part upload for an empty json request with a percent-encoded uploads query name', async () => {
        const bucketName = await createBucket(client)
        const key = 'test-encoded-uploads-query.json'
        let uploadId: string | undefined

        try {
          const signedRequest = await createSignedS3Request({
            baseUrl,
            method: 'POST',
            path: `/s3/${bucketName}/${key}`,
            query: {
              uploads: '',
            },
            headers: {
              'content-type': 'application/json',
            },
            body: '',
            includeContentLength: true,
          })
          signedRequest.requestUrl.search = '?up%6Co%61ds'

          const response = await undiciFetch(signedRequest.requestUrl, {
            method: 'POST',
            headers: signedRequest.headers,
            body: '',
          })
          const data = await response.text()

          expect(response.status).toBe(200)
          expect(data).toContain('<InitiateMultipartUploadResult')
          uploadId = data.match(/<UploadId>([^<]+)<\/UploadId>/)?.[1]
          expect(uploadId).toBeTruthy()
        } finally {
          if (uploadId) {
            await client.send(
              new AbortMultipartUploadCommand({
                Bucket: bucketName,
                Key: key,
                UploadId: uploadId,
              })
            )
          }
        }
      })

      it('rejects an empty json multipart post without uploads query', async () => {
        const bucketName = await createBucket(client)
        const key = 'test-empty-json-without-uploads-query.json'

        const emptyJsonPostResp = await sendSignedS3Request({
          baseUrl,
          method: 'POST',
          path: `/s3/${bucketName}/${key}`,
          headers: {
            'content-type': 'application/json',
          },
        })

        expect(emptyJsonPostResp.status).toBe(400)
        expect(emptyJsonPostResp.data).toContain('<Error>')
        expect(emptyJsonPostResp.data).toContain('<Code>InvalidRequest</Code>')
        expect(emptyJsonPostResp.data).toContain(
          "<Message>Body cannot be empty when content-type is set to 'application/json'</Message>"
        )
      })

      it('upload a part', async () => {
        const bucketName = await createBucket(client)
        const createMultiPartUpload = new CreateMultipartUploadCommand({
          Bucket: bucketName,
          Key: 'test-1.jpg',
          ContentType: 'image/jpg',
          CacheControl: 'max-age=2000',
        })
        const resp = await client.send(createMultiPartUpload)
        expect(resp.UploadId).toBeTruthy()

        const data = Buffer.alloc(1024 * 5)

        const uploadPart = new UploadPartCommand({
          Bucket: bucketName,
          Key: 'test-1.jpg',
          ContentLength: data.length,
          UploadId: resp.UploadId,
          Body: data,
          PartNumber: 1,
        })

        const partResp = await client.send(uploadPart)
        expect(partResp.ETag).toBeTruthy()
      })

      it('answers an upload part without Content-Length with 411', async () => {
        const bucketName = await createBucket(client)
        const resp = await client.send(
          new CreateMultipartUploadCommand({ Bucket: bucketName, Key: 'test-1.jpg' })
        )

        const signedRequest = await createSignedS3Request({
          baseUrl,
          path: `/s3/${bucketName}/test-1.jpg`,
          method: 'PUT',
          query: { partNumber: '1', uploadId: resp.UploadId! },
          contentSha: 'UNSIGNED-PAYLOAD',
        })
        const response = await undiciFetch(signedRequest.requestUrl, {
          method: 'PUT',
          headers: signedRequest.headers,
          body: Readable.from([Buffer.from('hello')]),
          duplex: 'half',
        })

        expect(response.status).toBe(411)
        expect(await response.text()).toContain('<Code>MissingContentLength</Code>')
      })

      it('completes a multipart upload', async () => {
        const webhookSpy = vi
          .spyOn(ObjectCreatedPostEvent, 'sendWebhook')
          .mockResolvedValue(undefined)

        const bucketName = await createBucket(client)
        const createMultiPartUpload = new CreateMultipartUploadCommand({
          Bucket: bucketName,
          Key: 'test-1.jpg',
          ContentType: 'image/jpg',
          CacheControl: 'max-age=2000',
        })
        const resp = await client.send(createMultiPartUpload)
        expect(resp.UploadId).toBeTruthy()

        const data = Buffer.alloc(1024 * 5)
        const uploadPart = new UploadPartCommand({
          Bucket: bucketName,
          Key: 'test-1.jpg',
          ContentLength: data.length,
          UploadId: resp.UploadId,
          Body: data,
          PartNumber: 1,
        })

        const part1 = await client.send(uploadPart)

        const completeMultiPartUpload = new CompleteMultipartUploadCommand({
          Bucket: bucketName,
          Key: 'test-1.jpg',
          UploadId: resp.UploadId,
          MultipartUpload: {
            Parts: [
              {
                PartNumber: 1,
                ETag: part1.ETag,
              },
            ],
          },
        })

        const completeResp = await client.send(completeMultiPartUpload)
        expect(completeResp.$metadata.httpStatusCode).toBe(200)
        expect(completeResp.Key).toEqual('test-1.jpg')

        // Verify webhook was called with correct data
        expect(webhookSpy).toHaveBeenCalledTimes(1)
        const webhookCall = webhookSpy.mock.calls[0][0] as unknown as ObjectCreatedEvent
        expect(webhookCall).toMatchObject({
          tenant: expect.objectContaining({ ref: tenantId }),
          name: 'test-1.jpg',
          version: expect.any(String),
          bucketId: bucketName,
          reqId: expect.any(String),
          metadata: expect.any(Object),
          uploadType: 's3',
        })
        expect(webhookCall.metadata).toBeDefined()
        expect(webhookCall.metadata).toHaveProperty('size')
      })

      it('does not complete multipart upload on malformed xml body', async () => {
        const bucketName = await createBucket(client)
        const key = 'test-explicit-parts.xml'
        const createMultiPartUpload = new CreateMultipartUploadCommand({
          Bucket: bucketName,
          Key: key,
          ContentType: 'application/xml',
          CacheControl: 'max-age=2000',
        })
        const resp = await client.send(createMultiPartUpload)
        expect(resp.UploadId).toBeTruthy()

        const part1Body = Buffer.alloc(1024 * 5, 'a')

        const part1 = await client.send(
          new UploadPartCommand({
            Bucket: bucketName,
            Key: key,
            ContentLength: part1Body.length,
            UploadId: resp.UploadId,
            Body: part1Body,
            PartNumber: 1,
          })
        )

        const malformedCompleteResp = await sendSignedS3Request({
          baseUrl,
          method: 'POST',
          path: `/s3/${bucketName}/${key}`,
          query: {
            uploadId: resp.UploadId!,
          },
          headers: {
            'Content-Type': 'application/xml',
          },
          body: '<CompleteMultipartUpload><Part></CompleteMultipartUpload>',
        })

        expect(malformedCompleteResp.status).toBe(400)
        expect(malformedCompleteResp.data).toContain('<Error>')
        expect(malformedCompleteResp.data).toContain('<Code>MalformedXML</Code>')
        expect(malformedCompleteResp.data).toContain('<Message>Invalid XML payload:')

        await expectMultipartUploadToRemainPending(client, {
          bucket: bucketName,
          key,
          uploadId: resp.UploadId!,
          partETag: part1.ETag!,
        })

        const completeResp = await client.send(
          new CompleteMultipartUploadCommand({
            Bucket: bucketName,
            Key: key,
            UploadId: resp.UploadId,
            MultipartUpload: {
              Parts: [
                {
                  PartNumber: 1,
                  ETag: part1.ETag,
                },
              ],
            },
          })
        )

        expect(completeResp.$metadata.httpStatusCode).toBe(200)

        const getResp = await client.send(
          new GetObjectCommand({
            Bucket: bucketName,
            Key: key,
          })
        )

        const data = await getResp.Body?.transformToByteArray()
        expect(Buffer.from(data || [])).toEqual(part1Body)
        expect(part1.ETag).toBeTruthy()
      })

      it('rejects invalid multipart part numbers through route validation', async () => {
        const bucketName = await createBucket(client)
        const key = 'test-non-decimal-part-number.bin'
        const createResp = await client.send(
          new CreateMultipartUploadCommand({
            Bucket: bucketName,
            Key: key,
            ContentType: 'application/octet-stream',
          })
        )
        expect(createResp.UploadId).toBeTruthy()
        onTestFinished(async () => {
          await client.send(
            new AbortMultipartUploadCommand({
              Bucket: bucketName,
              Key: key,
              UploadId: createResp.UploadId,
            })
          )
        })

        const partBody = Buffer.alloc(1024 * 5, 'p')
        const part = await client.send(
          new UploadPartCommand({
            Bucket: bucketName,
            Key: key,
            ContentLength: partBody.length,
            UploadId: createResp.UploadId,
            Body: partBody,
            PartNumber: 1,
          })
        )

        const malformedPartNumbers = [
          '<PartNumber>   </PartNumber>',
          '<PartNumber/>',
          '<PartNumber>Infinity</PartNumber>',
          `<PartNumber>${'9'.repeat(400)}</PartNumber>`,
        ]

        for (const partNumber of malformedPartNumbers) {
          const completeResp = await sendSignedS3Request({
            baseUrl,
            method: 'POST',
            path: `/s3/${bucketName}/${key}`,
            query: {
              uploadId: createResp.UploadId!,
            },
            headers: {
              'Content-Type': 'application/xml',
            },
            body: `<CompleteMultipartUpload><Part>${partNumber}<ETag>${part.ETag}</ETag></Part></CompleteMultipartUpload>`,
          })

          expect(completeResp.status).toBe(400)
          expect(completeResp.data).toContain('<Code>InvalidRequest</Code>')
          expect(completeResp.data).toContain('PartNumber')
        }

        await expectMultipartUploadToRemainPending(client, {
          bucket: bucketName,
          key,
          uploadId: createResp.UploadId!,
          partETag: part.ETag!,
        })
      })

      it('does not complete multipart upload on malformed json body', async () => {
        const bucketName = await createBucket(client)
        const key = 'test-invalid-json-complete.bin'
        const createMultiPartUpload = new CreateMultipartUploadCommand({
          Bucket: bucketName,
          Key: key,
          ContentType: 'application/octet-stream',
          CacheControl: 'max-age=2000',
        })
        const resp = await client.send(createMultiPartUpload)
        expect(resp.UploadId).toBeTruthy()

        const part1Body = Buffer.alloc(1024 * 5, 'b')

        const part1 = await client.send(
          new UploadPartCommand({
            Bucket: bucketName,
            Key: key,
            ContentLength: part1Body.length,
            UploadId: resp.UploadId,
            Body: part1Body,
            PartNumber: 1,
          })
        )

        const malformedCompleteResp = await sendSignedS3Request({
          baseUrl,
          method: 'POST',
          path: `/s3/${bucketName}/${key}`,
          query: {
            uploadId: resp.UploadId!,
          },
          headers: {
            'content-type': 'application/json',
          },
          body: '{"Parts":',
        })

        expect(malformedCompleteResp.status).toBe(400)
        expect(malformedCompleteResp.data).toContain('<Error>')
        expect(malformedCompleteResp.data).toContain('<Code>InvalidRequest</Code>')
        expect(malformedCompleteResp.data).toContain(
          "<Message>Body is not valid JSON but content-type is set to 'application/json'</Message>"
        )

        await expectMultipartUploadToRemainPending(client, {
          bucket: bucketName,
          key,
          uploadId: resp.UploadId!,
          partETag: part1.ETag!,
        })

        const completeResp = await client.send(
          new CompleteMultipartUploadCommand({
            Bucket: bucketName,
            Key: key,
            UploadId: resp.UploadId,
            MultipartUpload: {
              Parts: [
                {
                  PartNumber: 1,
                  ETag: part1.ETag,
                },
              ],
            },
          })
        )

        expect(completeResp.$metadata.httpStatusCode).toBe(200)

        const getResp = await client.send(
          new GetObjectCommand({
            Bucket: bucketName,
            Key: key,
          })
        )

        const data = await getResp.Body?.transformToByteArray()
        expect(Buffer.from(data || [])).toEqual(part1Body)
        expect(part1.ETag).toBeTruthy()
      })

      it('does not complete multipart upload on empty json body', async () => {
        const bucketName = await createBucket(client)
        const key = 'test-empty-json-complete.bin'
        const createMultiPartUpload = new CreateMultipartUploadCommand({
          Bucket: bucketName,
          Key: key,
          ContentType: 'application/octet-stream',
          CacheControl: 'max-age=2000',
        })
        const resp = await client.send(createMultiPartUpload)
        expect(resp.UploadId).toBeTruthy()

        const part1Body = Buffer.alloc(1024 * 5, 'c')

        const part1 = await client.send(
          new UploadPartCommand({
            Bucket: bucketName,
            Key: key,
            ContentLength: part1Body.length,
            UploadId: resp.UploadId,
            Body: part1Body,
            PartNumber: 1,
          })
        )

        const emptyJsonCompleteResp = await sendSignedS3Request({
          baseUrl,
          method: 'POST',
          path: `/s3/${bucketName}/${key}`,
          query: {
            uploadId: resp.UploadId!,
          },
          headers: {
            'content-type': 'application/json',
          },
        })

        expect(emptyJsonCompleteResp.status).toBe(400)
        expect(emptyJsonCompleteResp.data).toContain('<Error>')
        expect(emptyJsonCompleteResp.data).toContain('<Code>InvalidRequest</Code>')
        expect(emptyJsonCompleteResp.data).toContain(
          "<Message>Body cannot be empty when content-type is set to 'application/json'</Message>"
        )

        await expectMultipartUploadToRemainPending(client, {
          bucket: bucketName,
          key,
          uploadId: resp.UploadId!,
          partETag: part1.ETag!,
        })

        const completeResp = await client.send(
          new CompleteMultipartUploadCommand({
            Bucket: bucketName,
            Key: key,
            UploadId: resp.UploadId,
            MultipartUpload: {
              Parts: [
                {
                  PartNumber: 1,
                  ETag: part1.ETag,
                },
              ],
            },
          })
        )

        expect(completeResp.$metadata.httpStatusCode).toBe(200)

        const getResp = await client.send(
          new GetObjectCommand({
            Bucket: bucketName,
            Key: key,
          })
        )

        const data = await getResp.Body?.transformToByteArray()
        expect(Buffer.from(data || [])).toEqual(part1Body)
        expect(part1.ETag).toBeTruthy()
      })

      it('aborts a multipart upload', async () => {
        const bucketName = await createBucket(client)
        const createMultiPartUpload = new CreateMultipartUploadCommand({
          Bucket: bucketName,
          Key: 'test-1.jpg',
          ContentType: 'image/jpg',
          CacheControl: 'max-age=2000',
        })
        const resp = await client.send(createMultiPartUpload)
        expect(resp.UploadId).toBeTruthy()

        const data = Buffer.alloc(1024 * 5)
        const uploadPart = new UploadPartCommand({
          Bucket: bucketName,
          Key: 'test-1.jpg',
          ContentLength: data.length,
          UploadId: resp.UploadId,
          Body: data,
          PartNumber: 1,
        })

        await client.send(uploadPart)

        const completeMultiPartUpload = new AbortMultipartUploadCommand({
          Bucket: bucketName,
          Key: 'test-1.jpg',
          UploadId: resp.UploadId,
        })

        const completeResp = await client.send(completeMultiPartUpload)
        expect(completeResp.$metadata.httpStatusCode).toBe(204)
      })

      it('upload a file using putObject', async () => {
        const webhookSpy = vi
          .spyOn(ObjectCreatedPostEvent, 'sendWebhook')
          .mockResolvedValue(undefined)

        const bucketName = await createBucket(client)

        const putObject = new PutObjectCommand({
          Bucket: bucketName,
          Key: 'test-1-put-object.jpg',
          Body: Buffer.alloc(1024 * 12),
        })

        const resp = await client.send(putObject)
        expect(resp.$metadata.httpStatusCode).toEqual(200)

        // Verify webhook was called with correct data
        expect(webhookSpy).toHaveBeenCalledTimes(1)
        const webhookCall = webhookSpy.mock.calls[0][0] as unknown as ObjectCreatedEvent
        expect(webhookCall).toMatchObject({
          tenant: expect.objectContaining({ ref: tenantId }),
          name: 'test-1-put-object.jpg',
          version: expect.any(String),
          bucketId: bucketName,
          reqId: expect.any(String),
          metadata: expect.any(Object),
          uploadType: 's3',
        })
        expect(webhookCall.metadata).toBeDefined()
        expect(webhookCall.metadata).toHaveProperty('size')
      })

      it('preserves upload-time Content-Encoding and no-transform through S3 reads and ranges', async () => {
        const bucket = await createBucket(client)
        const key = 'compressed-object.gz'
        const bytes = gzipSync(Buffer.from('compressed object payload'.repeat(100)))

        await client.send(
          new PutObjectCommand({
            Bucket: bucket,
            Key: key,
            Body: bytes,
            ContentType: 'application/octet-stream',
            ContentEncoding: 'gzip',
            CacheControl: 'no-transform',
          })
        )

        const head = await client.send(new HeadObjectCommand({ Bucket: bucket, Key: key }))
        expect(head.ContentEncoding).toBe('gzip')
        expect(head.CacheControl).toBe('no-transform')
        expect(head.ContentLength).toBe(bytes.length)

        const full = await client.send(new GetObjectCommand({ Bucket: bucket, Key: key }))
        expect(full.ContentEncoding).toBe('gzip')
        expect(Buffer.from((await full.Body?.transformToByteArray()) ?? [])).toEqual(bytes)

        const ranged = await client.send(
          new GetObjectCommand({ Bucket: bucket, Key: key, Range: 'bytes=0-9' })
        )
        expect(ranged.$metadata.httpStatusCode).toBe(206)
        expect(ranged.ContentEncoding).toBe('gzip')
        expect(Buffer.from((await ranged.Body?.transformToByteArray()) ?? [])).toEqual(
          bytes.subarray(0, 10)
        )
      })

      it('strips aws-chunked while retaining gzip after streaming signature decoding', async () => {
        const upload = vi.spyOn(Uploader.prototype, 'upload')
        const bucket = await createBucket(client)
        const key = 'streamed-compressed-object.gz'
        const bytes = gzipSync(Buffer.from('streamed compressed payload'.repeat(100)))

        const put = await sendAwsChunkedRequest({
          baseUrl,
          path: `/s3/${bucket}/${key}`,
          payload: bytes,
          contentEncoding: 'aws-chunked,gzip',
        })
        expect(put.status, put.data).toBe(200)

        // Assert before the provider can normalize the header itself.
        expect(upload).toHaveBeenCalledWith(
          expect.objectContaining({
            file: expect.objectContaining({ contentEncoding: 'gzip' }),
          })
        )

        const head = await client.send(new HeadObjectCommand({ Bucket: bucket, Key: key }))
        expect(head.ContentEncoding).toBe('gzip')
        expect(head.ContentLength).toBe(bytes.length)
      })

      it('upload a broken JSON body using putObject ', async () => {
        const bucketName = await createBucket(client)

        const putObject = new PutObjectCommand({
          Bucket: bucketName,
          Key: 'test-1-put-object.jpg',
          ContentType: 'application/json',
          Body: '{"hello": "world"', // (no-closing tag)
        })

        const resp = await client.send(putObject)
        expect(resp.$metadata.httpStatusCode).toEqual(200)
      })

      it('upload a file using putObject with custom metadata', async () => {
        const bucketName = await createBucket(client)

        const putObject = new PutObjectCommand({
          Bucket: bucketName,
          Key: 'test-1-put-object.jpg',
          Body: Buffer.alloc(1024 * 12),
          Metadata: {
            nice: '1111',
            test2: 'test3',
          },
        })

        const resp = await client.send(putObject)
        expect(resp.$metadata.httpStatusCode).toEqual(200)

        const getObject = new HeadObjectCommand({
          Bucket: bucketName,
          Key: 'test-1-put-object.jpg',
        })

        const headResp = await client.send(getObject)
        expect(headResp.Metadata?.nice).toEqual('1111')
        expect(headResp.Metadata?.test2).toEqual('test3')
      })

      it('it will not allow to upload a file using putObject when exceeding maxFileSize', async () => {
        const bucketName = await createBucket(client)

        mergeConfig({
          uploadFileSizeLimit: 1024 * 10,
        })

        const putObject = new PutObjectCommand({
          Bucket: bucketName,
          Key: 'test-1-put-object.jpg',
          Body: Buffer.alloc(1024 * 12),
        })

        try {
          await client.send(putObject)
          throw new Error('Should not reach here')
        } catch (e) {
          expect((e as Error).message).not.toEqual('Should not reach here')
          expect((e as S3ServiceException).$metadata.httpStatusCode).toEqual(413)
          expect((e as S3ServiceException).message).toEqual(
            'The object exceeded the maximum allowed size'
          )
          expect((e as S3ServiceException).name).toEqual('EntityTooLarge')
        }
      })

      it.each([
        [122, 'EntityTooLarge'],
        [123, null],
        [124, 'EntityTooSmall'],
        [200, 'EntityTooLarge'],
        [undefined, 'MissingContentLength'],
      ])(
        'validates aws-chunked putObject decoded length %s against the body',
        async (declaredDecodedLength, errorCode) => {
          const bucketName = await createBucket(client)
          const key = 'test-aws-chunked-put-object.jpg'
          const payload = Buffer.alloc(123, 1)

          mergeConfig({
            uploadFileSizeLimit: 150,
          })

          const response = await sendAwsChunkedRequest({
            baseUrl,
            path: `/s3/${bucketName}/${key}`,
            payload,
            declaredDecodedLength,
            omitDecodedLength: declaredDecodedLength === undefined,
          })

          if (errorCode) {
            const statusByCode: Record<string, number> = {
              EntityTooLarge: 413,
              MissingContentLength: 411,
            }
            expect(response.status).toBe(statusByCode[errorCode] ?? 400)
            expect(response.data).toContain(`<Code>${errorCode}</Code>`)
            await expect(
              client.send(new HeadObjectCommand({ Bucket: bucketName, Key: key }))
            ).rejects.toMatchObject({ $metadata: { httpStatusCode: 404 } })
            return
          }

          expect(response.status).toBe(200)

          const headObject = await client.send(
            new HeadObjectCommand({
              Bucket: bucketName,
              Key: key,
            })
          )

          expect(headObject.ContentLength).toBe(payload.length)
        }
      )

      it('rejects trailer-mode aws-chunked putObject bodies without a trailer block', async () => {
        const bucketName = await createBucket(client)
        const key = 'test-aws-chunked-put-object-empty-trailer.jpg'
        const payload = Buffer.alloc(123, 1)

        mergeConfig({
          uploadFileSizeLimit: 150,
        })

        const response = await sendAwsChunkedTrailerModeWithoutTrailerRequest({
          baseUrl,
          path: `/s3/${bucketName}/${key}`,
          payload,
        })

        expect(response.status).toBeGreaterThanOrEqual(400)

        try {
          await client.send(
            new HeadObjectCommand({
              Bucket: bucketName,
              Key: key,
            })
          )
          throw new Error('Should not reach here')
        } catch (e) {
          expect((e as Error).message).not.toEqual('Should not reach here')
          expect((e as S3ServiceException).$metadata.httpStatusCode).toEqual(404)
        }
      })

      it('will not allow uploading a file that exceeded the maxFileSize', async () => {
        const bucketName = await createBucket(client)

        mergeConfig({
          uploadFileSizeLimit: 1024 * 10,
        })

        const uploader = new Upload({
          client,
          leavePartsOnError: true,

          params: {
            Bucket: bucketName,
            Key: 'test-1.jpg',
            ContentType: 'image/jpg',
            Body: Buffer.alloc(1024 * 12),
          },
        })

        try {
          await uploader.done()
          throw new Error('Should not reach here')
        } catch (e) {
          expect((e as Error).message).not.toEqual('Should not reach here')
          expect((e as S3ServiceException).$metadata.httpStatusCode).toEqual(413)
          expect((e as S3ServiceException).message).toEqual(
            'The object exceeded the maximum allowed size'
          )
          expect((e as S3ServiceException).name).toEqual('EntityTooLarge')
        }
      })

      it('will not allow uploading a part that exceeded the maxFileSize', async () => {
        const bucketName = await createBucket(client, 'try-test-1')

        mergeConfig({
          uploadFileSizeLimit: 1024 * 10,
        })

        const createMultiPartUpload = new CreateMultipartUploadCommand({
          Bucket: bucketName,
          Key: 'test-1.jpg',
          ContentType: 'image/jpg',
          CacheControl: 'max-age=2000',
        })
        const resp = await client.send(createMultiPartUpload)
        expect(resp.UploadId).toBeTruthy()

        const readable = Readable.from(
          (async function* () {
            const buffer = Buffer.alloc(1024 * 12)
            const chunkSize = 1024 * 3
            for (let i = 0; i < buffer.length; i += chunkSize) {
              await sleep(500)
              yield buffer.subarray(i, i + chunkSize)
            }
          })(),
          { objectMode: false }
        )

        const uploadPart = new UploadPartCommand({
          Bucket: bucketName,
          Key: 'test-1.jpg',
          UploadId: resp.UploadId,
          Body: readable,
          PartNumber: 1,
          ContentLength: 1024 * 12,
        })

        try {
          await client.send(uploadPart)
          throw new Error('Should not reach here')
        } catch (e) {
          expect((e as Error).message).not.toEqual('Should not reach here')
          expect((e as S3ServiceException).$metadata.httpStatusCode).toEqual(413)
          expect((e as S3ServiceException).message).toEqual(
            'The object exceeded the maximum allowed size'
          )
          expect((e as S3ServiceException).name).toEqual('EntityTooLarge')
        }
      })

      it.each([123, 124])(
        'validates aws-chunked uploadPart decoded length %s against the body',
        async (decodedContentLength) => {
          const bucketName = await createBucket(client, 'chunked-part')
          const payload = Buffer.alloc(123, 2)

          mergeConfig({
            uploadFileSizeLimit: 150,
          })

          const multipart = await client.send(
            new CreateMultipartUploadCommand({
              Bucket: bucketName,
              Key: 'test-aws-chunked-upload-part.jpg',
              ContentType: 'image/jpg',
              CacheControl: 'max-age=2000',
            })
          )

          const request = {
            baseUrl,
            path: `/s3/${bucketName}/test-aws-chunked-upload-part.jpg`,
            payload,
            query: {
              uploadId: multipart.UploadId!,
              partNumber: '1',
            },
          }
          const response = await sendAwsChunkedRequest({
            ...request,
            declaredDecodedLength: decodedContentLength,
          })

          if (decodedContentLength === payload.length) {
            expect(response.status).toBe(200)
          } else {
            expect(response.status).toBe(400)
            expect(response.data).toContain('<Code>EntityTooSmall</Code>')
          }

          const listedParts = await client.send(
            new ListPartsCommand({
              Bucket: bucketName,
              Key: 'test-aws-chunked-upload-part.jpg',
              UploadId: multipart.UploadId,
            })
          )

          expect(listedParts.Parts ?? []).toEqual(
            decodedContentLength === payload.length
              ? [expect.objectContaining({ PartNumber: 1, Size: payload.length })]
              : []
          )

          if (decodedContentLength > payload.length) {
            const retry = await sendAwsChunkedRequest(request)
            expect(retry.status).toBe(200)
          }
        }
      )

      it('answers an aws-chunked upload part without a decoded length with 411', async () => {
        const bucketName = await createBucket(client, 'chunked-part')
        const key = 'test-aws-chunked-upload-part.jpg'
        const multipart = await client.send(
          new CreateMultipartUploadCommand({ Bucket: bucketName, Key: key })
        )

        const response = await sendAwsChunkedRequest({
          baseUrl,
          path: `/s3/${bucketName}/${key}`,
          payload: Buffer.alloc(123, 2),
          query: { uploadId: multipart.UploadId!, partNumber: '1' },
          omitDecodedLength: true,
        })

        expect(response.status).toBe(411)
        expect(response.data).toContain('<Code>MissingContentLength</Code>')

        const listedParts = await client.send(
          new ListPartsCommand({ Bucket: bucketName, Key: key, UploadId: multipart.UploadId })
        )
        expect(listedParts.Parts ?? []).toEqual([])
      })

      it('upload a file using multipart upload', async () => {
        const webhookSpy = vi
          .spyOn(ObjectCreatedPostEvent, 'sendWebhook')
          .mockResolvedValue(undefined)

        const bucketName = await createBucket(client)

        const uploader = new Upload({
          client,
          params: {
            Bucket: bucketName,
            Key: 'test-1.jpg',
            ContentType: 'image/jpg',
            Body: Buffer.alloc(1024 * 12),
          },
        })

        const resp = await uploader.done()

        expect(resp.$metadata).toBeTruthy()

        // Verify webhook was called with correct data
        expect(webhookSpy).toHaveBeenCalledTimes(1)
        const webhookCall = webhookSpy.mock.calls[0][0] as unknown as ObjectCreatedEvent
        expect(webhookCall).toMatchObject({
          tenant: expect.objectContaining({ ref: tenantId }),
          name: 'test-1.jpg',
          version: expect.any(String),
          bucketId: bucketName,
          reqId: expect.any(String),
          metadata: expect.any(Object),
          uploadType: 's3',
        })
        expect(webhookCall.metadata).toBeDefined()
        expect(webhookCall.metadata).toHaveProperty('size')
      })

      it('does not mutate in_progress_size when canUpload (RLS) fails', async () => {
        /*
        Calling shouldAllowPartUpload mutates the in_progress_size so we have to ensure
        canUpload is called beforehand or else it can cause issues for valid uploads.

        This test sets the fileSizeLimit to 10kb and each part at 5kb. It simulates
        first request successful, second failed, third passes. If the in_progress_size
        was mutated on the second request it would be at 10kb causing the third to fail.
        */
        const bucketName = await createBucket(client)
        const key = 'rls-ordering-test.jpg'
        const partSize = 1024 * 5

        mergeConfig({ uploadFileSizeLimit: partSize * 2 })

        const createResp = await client.send(
          new CreateMultipartUploadCommand({
            Bucket: bucketName,
            Key: key,
            ContentType: 'image/jpg',
          })
        )
        expect(createResp.UploadId).toBeTruthy()
        const uploadId = createResp.UploadId

        const part1Resp = await client.send(
          new UploadPartCommand({
            Bucket: bucketName,
            Key: key,
            UploadId: uploadId,
            PartNumber: 1,
            Body: Buffer.alloc(partSize),
            ContentLength: partSize,
          })
        )
        expect(part1Resp.ETag).toBeTruthy()

        vi.spyOn(Uploader.prototype, 'canUpload').mockRejectedValueOnce(
          ERRORS.AccessDenied('upload')
        )

        try {
          await client.send(
            new UploadPartCommand({
              Bucket: bucketName,
              Key: key,
              UploadId: uploadId,
              PartNumber: 2,
              Body: Buffer.alloc(partSize),
              ContentLength: partSize,
            })
          )
          throw new Error('Should not reach here')
        } catch (e) {
          expect((e as Error).message).not.toEqual('Should not reach here')
        }

        const part2Resp = await client.send(
          new UploadPartCommand({
            Bucket: bucketName,
            Key: key,
            UploadId: uploadId,
            PartNumber: 2,
            Body: Buffer.alloc(partSize),
            ContentLength: partSize,
          })
        )
        expect(part2Resp.ETag).toBeTruthy()
      })

      it('rejects completing a multipart upload that exceeds a lowered file size limit', async () => {
        const Bucket = await createBucket(client)
        const Key = 'oversized-complete.bin'
        mergeConfig({ uploadFileSizeLimit: 10 })
        const { UploadId, complete } = await startMultipartUpload(Bucket, Key, 'hello')

        mergeConfig({ uploadFileSizeLimit: 4 })
        await expect(complete()).rejects.toMatchObject({
          name: 'EntityTooLarge',
          $metadata: { httpStatusCode: 413 },
        })
        await expect(client.send(new HeadObjectCommand({ Bucket, Key }))).rejects.toMatchObject({
          $metadata: { httpStatusCode: 404 },
        })
        const { Uploads } = await client.send(new ListMultipartUploadsCommand({ Bucket }))
        expect(Uploads ?? []).not.toContainEqual(expect.objectContaining({ UploadId }))
      })

      it('counts a re-uploaded part once toward the file size limit', async () => {
        const bucketName = await createBucket(client)
        const key = `replaced-part-${randomUUID()}.bin`
        const partSize = 1024 * 5

        mergeConfig({ uploadFileSizeLimit: partSize + partSize / 2 })

        const { UploadId } = await client.send(
          new CreateMultipartUploadCommand({ Bucket: bucketName, Key: key })
        )
        let completed = false
        onTestFinished(async () => {
          if (!completed) {
            await client
              .send(new AbortMultipartUploadCommand({ Bucket: bucketName, Key: key, UploadId }))
              .catch(() => undefined)
          }
        })

        const uploadPart = (partNumber: number, fill: number, size = partSize) =>
          client.send(
            new UploadPartCommand({
              Bucket: bucketName,
              Key: key,
              UploadId,
              PartNumber: partNumber,
              Body: Buffer.alloc(size, fill),
              ContentLength: size,
            })
          )

        await uploadPart(1, 1)
        const replaced = await uploadPart(1, 2)
        expect(replaced.ETag).toBeTruthy()

        const part2 = await uploadPart(2, 3, partSize / 2)
        expect(part2.ETag).toBeTruthy()

        await expect(uploadPart(3, 4, 1)).rejects.toMatchObject({ name: 'EntityTooLarge' })

        await client.send(
          new CompleteMultipartUploadCommand({
            Bucket: bucketName,
            Key: key,
            UploadId,
            MultipartUpload: { Parts: [{ PartNumber: 1, ETag: replaced.ETag }] },
          })
        )
        completed = true

        const object = await client.send(new GetObjectCommand({ Bucket: bucketName, Key: key }))
        expect(Buffer.from(await object.Body!.transformToByteArray())).toEqual(
          Buffer.alloc(partSize, 2)
        )
      })

      it('counts a re-copied part once toward the file size limit', async () => {
        const bucketName = await createBucket(client)
        const sourceKey = `replaced-copy-source-${randomUUID()}.bin`
        const key = `replaced-copy-${randomUUID()}.bin`
        const partSize = 1024 * 5

        await client.send(
          new PutObjectCommand({
            Bucket: bucketName,
            Key: sourceKey,
            Body: Buffer.alloc(partSize, 1),
          })
        )

        mergeConfig({ uploadFileSizeLimit: partSize + partSize / 2 })

        const { UploadId } = await client.send(
          new CreateMultipartUploadCommand({ Bucket: bucketName, Key: key })
        )
        onTestFinished(async () => {
          await client.send(
            new AbortMultipartUploadCommand({ Bucket: bucketName, Key: key, UploadId })
          )
        })

        const copyPart = (partNumber: number, copySourceRange?: string) =>
          client.send(
            new UploadPartCopyCommand({
              Bucket: bucketName,
              Key: key,
              UploadId,
              PartNumber: partNumber,
              CopySource: `${bucketName}/${sourceKey}`,
              CopySourceRange: copySourceRange,
            })
          )

        await copyPart(1)
        const replaced = await copyPart(1)
        expect(replaced.CopyPartResult?.ETag).toBeTruthy()

        const part2 = await copyPart(2, `bytes=0-${partSize / 2 - 1}`)
        expect(part2.CopyPartResult?.ETag).toBeTruthy()

        await expect(copyPart(3, 'bytes=0-0')).rejects.toMatchObject({ name: 'EntityTooLarge' })
      })
    })

    describe('Conditional writes', () => {
      const preconditionFailed = {
        name: 'PreconditionFailed',
        $metadata: { httpStatusCode: 412 },
      }

      const readBody = async (Bucket: string, Key: string) => {
        const object = await client.send(new GetObjectCommand({ Bucket, Key }))
        return object.Body?.transformToString()
      }

      const createOnlyPut = (Bucket: string, Key: string, Body: string) =>
        client.send(new PutObjectCommand({ Bucket, Key, Body, IfNoneMatch: '*' }))

      it('puts with If-None-Match: * only while the key has no object', async () => {
        const bucket = await createBucket(client)
        const key = 'state.tflock'

        const created = await createOnlyPut(bucket, key, 'owner=A')
        await expect(createOnlyPut(bucket, key, 'owner=B')).rejects.toMatchObject(
          preconditionFailed
        )

        const current = await client.send(new HeadObjectCommand({ Bucket: bucket, Key: key }))
        expect(current.ETag).toBe(created.ETag)
        expect(await readBody(bucket, key)).toBe('owner=A')
      })

      it('lets exactly one of several concurrent create-only puts win', async () => {
        const bucket = await createBucket(client)
        const key = 'race.tflock'
        const writers = Array.from({ length: 8 }, (_, i) => `writer-${i}`)

        const results = await Promise.allSettled(
          writers.map((body) => createOnlyPut(bucket, key, body))
        )

        const winners = results.flatMap((result, i) =>
          result.status === 'fulfilled' ? [writers[i]] : []
        )
        expect(winners).toHaveLength(1)
        for (const result of results) {
          if (result.status === 'rejected') {
            expect(result.reason).toMatchObject(preconditionFailed)
          }
        }
        expect(await readBody(bucket, key)).toBe(winners[0])
      })

      it('treats a current delete marker as no object', async () => {
        mergeConfig({ storageVersioningEnabled: true })
        const bucket = `CreateOnlyVersioned-${randomUUID()}`
        const created = await testApp.inject({
          method: 'POST',
          url: '/bucket',
          headers: { authorization: `Bearer ${await serviceKeyAsync}` },
          payload: { name: bucket, versioning_status: 'ENABLED' },
        })
        expect(created.statusCode).toBe(200)
        const key = 'object.txt'

        await createOnlyPut(bucket, key, 'first')
        await client.send(new DeleteObjectCommand({ Bucket: bucket, Key: key }))
        await createOnlyPut(bucket, key, 'second')
        await expect(createOnlyPut(bucket, key, 'third')).rejects.toMatchObject(preconditionFailed)

        expect(await readBody(bucket, key)).toBe('second')
      })

      it('rejects If-None-Match values other than * without writing', async () => {
        const bucket = await createBucket(client)
        const key = 'object.txt'
        const created = await client.send(
          new PutObjectCommand({ Bucket: bucket, Key: key, Body: 'first' })
        )

        await expect(
          client.send(
            new PutObjectCommand({
              Bucket: bucket,
              Key: key,
              Body: 'second',
              IfNoneMatch: created.ETag,
            })
          )
        ).rejects.toMatchObject({ name: 'InvalidArgument', $metadata: { httpStatusCode: 400 } })

        expect(await readBody(bucket, key)).toBe('first')
      })

      it('keeps a multipart upload open when its create-only completion is rejected', async () => {
        const bucket = await createBucket(client)
        const key = 'object.bin'
        const first = await startMultipartUpload(bucket, key, 'first')
        const second = await startMultipartUpload(bucket, key, 'second')

        await first.complete('*')
        await expect(second.complete('*')).rejects.toMatchObject(preconditionFailed)
        expect(await readBody(bucket, key)).toBe('first')

        // Rejected before its parts were assembled, so it can still complete unconditionally
        await second.complete()
        expect(await readBody(bucket, key)).toBe('second')
      })

      it('removes a multipart upload whose create-only completion loses the key after assembly', async () => {
        const bucket = await createBucket(client)
        const key = 'object.bin'
        const loser = await startMultipartUpload(bucket, key, 'loser')

        // Another create-only write takes the key once the loser's parts are assembled
        const completeUpload = Uploader.prototype.completeUpload
        vi.spyOn(Uploader.prototype, 'completeUpload').mockImplementationOnce(async function (
          this: Uploader,
          options
        ) {
          await createOnlyPut(bucket, key, 'winner')
          return completeUpload.call(this, options)
        })

        await expect(loser.complete('*')).rejects.toMatchObject(preconditionFailed)
        expect(await readBody(bucket, key)).toBe('winner')

        const noSuchUpload = { name: 'NoSuchUpload', $metadata: { httpStatusCode: 404 } }
        await expect(
          client.send(new ListPartsCommand({ Bucket: bucket, Key: key, UploadId: loser.UploadId }))
        ).rejects.toMatchObject(noSuchUpload)
        await expect(loser.complete()).rejects.toMatchObject(noSuchUpload)
      })
    })

    describe('GetObject', () => {
      it('can get an existing object', async () => {
        const bucketName = await createBucket(client)
        const key = 'test-1.jpg'
        await uploadFile(client, bucketName, key, 1)

        const getObject = new GetObjectCommand({
          Bucket: bucketName,
          Key: key,
        })

        const resp = await client.send(getObject)
        const data = await resp.Body?.transformToByteArray()
        expect(data).toBeTruthy()
        expect(resp.ETag).toBeTruthy()
      })

      it('will return an error when object does not exist', async () => {
        const bucketName = await createBucket(client)
        const key = 'test-1.jpg'

        const getObject = new GetObjectCommand({
          Bucket: bucketName,
          Key: key,
        })

        try {
          await client.send(getObject)
        } catch (e) {
          expect((e as S3ServiceException).$metadata.httpStatusCode).toEqual(404)
          expect((e as S3ServiceException).message).toEqual('Object not found')
          expect((e as S3ServiceException).name).toEqual('NoSuchKey')
        }
      })

      it('can get an object using range requests', async () => {
        const bucketName = await createBucket(client)
        const key = 'test-1.jpg'
        await uploadFile(client, bucketName, key, 1)

        const getObject = new GetObjectCommand({
          Bucket: bucketName,
          Key: key,
          Range: 'bytes=0-100',
        })

        const resp = await client.send(getObject)
        const data = await resp.Body?.transformToByteArray()
        expect(resp.$metadata.httpStatusCode).toEqual(206)
        expect(data).toBeTruthy()
        expect(resp.ETag).toBeTruthy()
      })

      it('reads a single part with partNumber', async () => {
        const Bucket = await createBucket(client)
        const Key = 'two-parts.bin'
        const parts = [Buffer.alloc(5 * 1024 * 1024, 1), Buffer.alloc(1024, 2)]
        const { UploadId } = await client.send(new CreateMultipartUploadCommand({ Bucket, Key }))
        const Parts: { PartNumber: number; ETag?: string }[] = []
        for (const [index, Body] of parts.entries()) {
          const PartNumber = index + 1
          const { ETag } = await client.send(
            new UploadPartCommand({ Bucket, Key, UploadId, PartNumber, Body })
          )
          Parts.push({ PartNumber, ETag })
        }
        await client.send(
          new CompleteMultipartUploadCommand({ Bucket, Key, UploadId, MultipartUpload: { Parts } })
        )

        // RustFS ignores partNumber on HeadObject, so the unit tests cover it
        for (const [index, body] of parts.entries()) {
          const part = await client.send(
            new GetObjectCommand({ Bucket, Key, PartNumber: index + 1 })
          )
          expect(part.$metadata.httpStatusCode).toBe(206)
          expect(part.ContentLength).toBe(body.length)
          expect(part.PartsCount).toBe(parts.length)
          const received = Buffer.from((await part.Body?.transformToByteArray()) ?? [])
          expect(received.equals(body)).toBe(true)
        }

        await expect(
          client.send(new GetObjectCommand({ Bucket, Key, PartNumber: 3 }))
        ).rejects.toThrow()
      })

      it('accepts partNumber=1 for an object uploaded in one part', async () => {
        const Bucket = await createBucket(client)
        const Key = 'one-part.bin'
        await client.send(new PutObjectCommand({ Bucket, Key, Body: Buffer.from('content') }))

        const part = await client.send(new GetObjectCommand({ Bucket, Key, PartNumber: 1 }))
        expect(await part.Body?.transformToString()).toBe('content')
        const head = await client.send(new HeadObjectCommand({ Bucket, Key, PartNumber: 1 }))
        expect(head.ContentLength).toBe(7)
      })

      it('rejects a read with 412 when If-Match does not match the current ETag', async () => {
        const bucketName = await createBucket(client)
        const key = 'test-1.jpg'
        await uploadFile(client, bucketName, key, 1)

        const head = await client.send(new HeadObjectCommand({ Bucket: bucketName, Key: key }))

        const matching = await client.send(
          new GetObjectCommand({ Bucket: bucketName, Key: key, IfMatch: head.ETag })
        )
        await matching.Body?.transformToByteArray()
        expect(matching.$metadata.httpStatusCode).toEqual(200)

        await expect(
          client.send(
            new GetObjectCommand({
              Bucket: bucketName,
              Key: key,
              IfMatch: '"not-the-current-etag"',
              Range: 'bytes=0-100',
            })
          )
        ).rejects.toMatchObject({ name: 'PreconditionFailed', $metadata: { httpStatusCode: 412 } })
      })

      it('returns 304 with the ETag and no error document when If-None-Match matches', async () => {
        const bucketName = await createBucket(client)
        const key = 'test-1.jpg'
        await uploadFile(client, bucketName, key, 1)

        const head = await client.send(new HeadObjectCommand({ Bucket: bucketName, Key: key }))

        const error = (await client
          .send(new GetObjectCommand({ Bucket: bucketName, Key: key, IfNoneMatch: head.ETag }))
          .catch((e) => e)) as S3ServiceException

        expect(error.$metadata.httpStatusCode).toBe(304)
        expect(error.$response?.headers.etag).toBe(head.ETag)
        expect(error.$response?.headers['content-type'] ?? '').not.toMatch(/xml/)
      })

      it('rejects a read with 412 when the object changed after If-Unmodified-Since', async () => {
        const bucketName = await createBucket(client)
        const key = 'test-1.jpg'
        await uploadFile(client, bucketName, key, 1)

        const head = await client.send(new HeadObjectCommand({ Bucket: bucketName, Key: key }))
        const lastModified = head.LastModified as Date

        const unchanged = await client.send(
          new GetObjectCommand({
            Bucket: bucketName,
            Key: key,
            IfUnmodifiedSince: new Date(lastModified.getTime() + 60_000),
          })
        )
        await unchanged.Body?.transformToByteArray()
        expect(unchanged.$metadata.httpStatusCode).toEqual(200)

        await expect(
          client.send(
            new GetObjectCommand({
              Bucket: bucketName,
              Key: key,
              IfUnmodifiedSince: new Date(lastModified.getTime() - 60_000),
            })
          )
        ).rejects.toMatchObject({ name: 'PreconditionFailed', $metadata: { httpStatusCode: 412 } })
      })

      it('reports the rejected range and the object size on a 416', async () => {
        const bucketName = await createBucket(client)
        const key = 'test-get-range.txt'
        await client.send(
          new PutObjectCommand({ Bucket: bucketName, Key: key, Body: Buffer.from('0123456789a') })
        )

        const error = await client
          .send(new GetObjectCommand({ Bucket: bucketName, Key: key, Range: 'bytes=11-' }))
          .catch((e) => e)

        expect(error).toMatchObject({
          $metadata: { httpStatusCode: 416 },
          Code: 'InvalidRange',
          RangeRequested: 'bytes=11-',
          ActualObjectSize: '11',
        })
        expect(error.$response?.headers).not.toHaveProperty('content-range')
      })

      it('honors the Range header on GetObject', async () => {
        const bucketName = await createBucket(client)
        const key = 'test-get-range.txt'
        const emptyKey = 'test-get-range-empty.txt'
        onTestFinished(async () => {
          await client.send(
            new DeleteObjectsCommand({
              Bucket: bucketName,
              Delete: { Objects: [{ Key: key }, { Key: emptyKey }] },
            })
          )
          await client.send(new DeleteBucketCommand({ Bucket: bucketName }))
        })

        const payload = Buffer.from('0123456789a')
        await client.send(
          new PutObjectCommand({
            Bucket: bucketName,
            Key: key,
            Body: payload,
            ContentType: 'text/plain',
          })
        )

        const slice = await client.send(
          new GetObjectCommand({ Bucket: bucketName, Key: key, Range: 'bytes=0-1' })
        )
        expect(slice.$metadata.httpStatusCode).toBe(206)
        expect(slice.ContentRange).toBe('bytes 0-1/11')
        expect(await slice.Body?.transformToString()).toBe('01')

        const suffix = await client.send(
          new GetObjectCommand({ Bucket: bucketName, Key: key, Range: 'bytes=-3' })
        )
        expect(suffix.$metadata.httpStatusCode).toBe(206)
        expect(suffix.ContentRange).toBe('bytes 8-10/11')
        expect(await suffix.Body?.transformToString()).toBe('89a')

        const int64End = await client.send(
          new GetObjectCommand({
            Bucket: bucketName,
            Key: key,
            Range: 'bytes=0-9223372036854775807',
          })
        )
        expect(int64End.$metadata.httpStatusCode).toBe(206)
        expect(int64End.ContentRange).toBe('bytes 0-10/11')
        expect(await int64End.Body?.transformToString()).toBe('0123456789a')

        for (const range of [
          'Bytes=0-1',
          'items=0-5',
          'bytes=0-1,4-5',
          'bytes=5-1',
          'bytes=-',
          'bytes=0-9223372036854775808',
        ]) {
          const ignored = await client.send(
            new GetObjectCommand({ Bucket: bucketName, Key: key, Range: range })
          )
          expect(ignored.$metadata.httpStatusCode, range).toBe(200)
          expect(ignored.ContentLength, range).toBe(11)
          expect(ignored.ContentRange, range).toBeUndefined()
          expect(await ignored.Body?.transformToString(), range).toBe('0123456789a')
        }

        for (const range of ['bytes=100-200', 'bytes=-0']) {
          await expect(
            client.send(new GetObjectCommand({ Bucket: bucketName, Key: key, Range: range }))
          ).rejects.toMatchObject({
            $metadata: { httpStatusCode: 416 },
            Code: 'InvalidRange',
          })
        }

        await client.send(
          new PutObjectCommand({
            Bucket: bucketName,
            Key: emptyKey,
            Body: Buffer.alloc(0),
            ContentType: 'text/plain',
          })
        )

        const emptySuffix = await client.send(
          new GetObjectCommand({ Bucket: bucketName, Key: emptyKey, Range: 'bytes=-5' })
        )
        expect(emptySuffix.$metadata.httpStatusCode).toBe(200)
        expect(emptySuffix.ContentLength).toBe(0)
        expect(emptySuffix.ContentRange).toBeUndefined()
        expect(await emptySuffix.Body?.transformToString()).toBe('')

        for (const range of ['bytes=0-1', 'bytes=-0']) {
          await expect(
            client.send(new GetObjectCommand({ Bucket: bucketName, Key: emptyKey, Range: range }))
          ).rejects.toMatchObject({
            $metadata: { httpStatusCode: 416 },
            Code: 'InvalidRange',
          })
        }
      })
    })

    describe('HeadObjectCommand', () => {
      it('rejects a head with 412 when If-Match does not match ETag', async () => {
        const bucketName = await createBucket(client)
        const key = 'test-head-if-match.jpg'
        await uploadFile(client, bucketName, key, 1)

        const head = await client.send(new HeadObjectCommand({ Bucket: bucketName, Key: key }))

        const matching = await client.send(
          new HeadObjectCommand({ Bucket: bucketName, Key: key, IfMatch: head.ETag })
        )
        expect(matching.$metadata.httpStatusCode).toEqual(200)
        expect(matching.ETag).toEqual(head.ETag)

        await expect(
          client.send(
            new HeadObjectCommand({
              Bucket: bucketName,
              Key: key,
              IfMatch: '"not-the-current-etag"',
            })
          )
        ).rejects.toMatchObject({ $metadata: { httpStatusCode: 412 } })
      })

      it('returns 304 with the ETag when If-None-Match matches', async () => {
        const bucketName = await createBucket(client)
        const key = 'test-head-if-none-match.jpg'
        await uploadFile(client, bucketName, key, 1)

        const head = await client.send(new HeadObjectCommand({ Bucket: bucketName, Key: key }))

        const error = (await client
          .send(new HeadObjectCommand({ Bucket: bucketName, Key: key, IfNoneMatch: head.ETag }))
          .catch((e) => e)) as S3ServiceException

        expect(error.$metadata.httpStatusCode).toBe(304)
        expect(error.$response?.headers.etag).toBe(head.ETag)
        expect(error.$response?.headers['content-type'] ?? '').not.toMatch(/xml/)

        const nonMatching = await client.send(
          new HeadObjectCommand({ Bucket: bucketName, Key: key, IfNoneMatch: '"different-etag"' })
        )
        expect(nonMatching.$metadata.httpStatusCode).toBe(200)
      })

      it('evaluates If-Modified-Since and If-Unmodified-Since precedence', async () => {
        const bucketName = await createBucket(client)
        const key = 'test-head-dates.jpg'
        await uploadFile(client, bucketName, key, 1)

        const head = await client.send(new HeadObjectCommand({ Bucket: bucketName, Key: key }))
        const lastModified = head.LastModified as Date

        const notModified = (await client
          .send(
            new HeadObjectCommand({
              Bucket: bucketName,
              Key: key,
              IfModifiedSince: new Date(lastModified.getTime() + 60_000),
            })
          )
          .catch((e) => e)) as S3ServiceException
        expect(notModified.$metadata.httpStatusCode).toBe(304)

        const modified = await client.send(
          new HeadObjectCommand({
            Bucket: bucketName,
            Key: key,
            IfModifiedSince: new Date(lastModified.getTime() - 60_000),
          })
        )
        expect(modified.$metadata.httpStatusCode).toBe(200)

        // If-None-Match takes precedence over If-Modified-Since
        const noneMatchOverrides = await client.send(
          new HeadObjectCommand({
            Bucket: bucketName,
            Key: key,
            IfNoneMatch: '"different-etag"',
            IfModifiedSince: new Date(lastModified.getTime() + 60_000),
          })
        )
        expect(noneMatchOverrides.$metadata.httpStatusCode).toBe(200)

        const unchanged = await client.send(
          new HeadObjectCommand({
            Bucket: bucketName,
            Key: key,
            IfUnmodifiedSince: new Date(lastModified.getTime() + 60_000),
          })
        )
        expect(unchanged.$metadata.httpStatusCode).toBe(200)

        await expect(
          client.send(
            new HeadObjectCommand({
              Bucket: bucketName,
              Key: key,
              IfUnmodifiedSince: new Date(lastModified.getTime() - 60_000),
            })
          )
        ).rejects.toMatchObject({ $metadata: { httpStatusCode: 412 } })

        // If-Match takes precedence over If-Unmodified-Since
        const matchOverrides = await client.send(
          new HeadObjectCommand({
            Bucket: bucketName,
            Key: key,
            IfMatch: head.ETag,
            IfUnmodifiedSince: new Date(lastModified.getTime() - 60_000),
          })
        )
        expect(matchOverrides.$metadata.httpStatusCode).toBe(200)
      })

      it('accepts the Last-Modified from GetObject as If-Unmodified-Since', async () => {
        const bucketName = await createBucket(client)
        const key = 'test-head-get-last-modified.jpg'
        await uploadFile(client, bucketName, key, 1)

        const get = await client.send(new GetObjectCommand({ Bucket: bucketName, Key: key }))
        await get.Body?.transformToByteArray()
        const fromGetObject = get.LastModified as Date

        // Updating the row moves updated_at and leaves the stored object alone. Wait first, so
        // updated_at lands in a later second than the Last-Modified GetObject reported.
        const adminUser = await getServiceKeyUser(tenantId)
        const db = await getPostgresConnection({
          tenantId,
          user: adminUser,
          superUser: adminUser,
          host: 'localhost',
        })
        try {
          await new Promise((resolve) => setTimeout(resolve, 1100))
          await db.query(`
            UPDATE storage.objects SET last_accessed_at = now()
            WHERE bucket_id = '${bucketName}' AND name = '${key}'
          `)
        } finally {
          db.dispose()
        }

        const head = await client.send(new HeadObjectCommand({ Bucket: bucketName, Key: key }))
        expect((head.LastModified as Date).getTime()).toBeGreaterThan(fromGetObject.getTime())

        const unchanged = await client.send(
          new HeadObjectCommand({ Bucket: bucketName, Key: key, IfUnmodifiedSince: fromGetObject })
        )
        expect(unchanged.$metadata.httpStatusCode).toBe(200)

        await expect(
          client.send(
            new HeadObjectCommand({
              Bucket: bucketName,
              Key: key,
              IfUnmodifiedSince: new Date(fromGetObject.getTime() - 60_000),
            })
          )
        ).rejects.toMatchObject({ $metadata: { httpStatusCode: 412 } })
      })

      it('honors the Range header on HeadObject', async () => {
        const bucketName = await createBucket(client)
        const key = 'test-head-range.txt'
        const payload = Buffer.from('0123456789a')
        await client.send(
          new PutObjectCommand({
            Bucket: bucketName,
            Key: key,
            Body: payload,
            ContentType: 'text/plain',
          })
        )

        const slice = await client.send(
          new HeadObjectCommand({ Bucket: bucketName, Key: key, Range: 'bytes=0-1' })
        )
        expect(slice.$metadata.httpStatusCode).toBe(206)
        expect(slice.ContentLength).toBe(2)
        expect(slice.ContentRange).toBe('bytes 0-1/11')

        const suffix = await client.send(
          new HeadObjectCommand({ Bucket: bucketName, Key: key, Range: 'bytes=-3' })
        )
        expect(suffix.$metadata.httpStatusCode).toBe(206)
        expect(suffix.ContentLength).toBe(3)
        expect(suffix.ContentRange).toBe('bytes 8-10/11')

        const int64End = await client.send(
          new HeadObjectCommand({
            Bucket: bucketName,
            Key: key,
            Range: 'bytes=0-9223372036854775807',
          })
        )
        expect(int64End.$metadata.httpStatusCode).toBe(206)
        expect(int64End.ContentLength).toBe(11)
        expect(int64End.ContentRange).toBe('bytes 0-10/11')

        const ignored = await client.send(
          new HeadObjectCommand({ Bucket: bucketName, Key: key, Range: 'bytes=5-1' })
        )
        expect(ignored.$metadata.httpStatusCode).toBe(200)
        expect(ignored.ContentLength).toBe(11)
        expect(ignored.ContentRange).toBeUndefined()

        await expect(
          client.send(
            new HeadObjectCommand({ Bucket: bucketName, Key: key, Range: 'bytes=100-200' })
          )
        ).rejects.toMatchObject({ $metadata: { httpStatusCode: 416 } })

        const emptyKey = 'test-head-range-empty.txt'
        await client.send(
          new PutObjectCommand({
            Bucket: bucketName,
            Key: emptyKey,
            Body: Buffer.alloc(0),
            ContentType: 'text/plain',
          })
        )

        const emptySuffix = await client.send(
          new HeadObjectCommand({ Bucket: bucketName, Key: emptyKey, Range: 'bytes=-5' })
        )
        expect(emptySuffix.$metadata.httpStatusCode).toBe(200)
        expect(emptySuffix.ContentLength).toBe(0)
        expect(emptySuffix.ContentRange).toBeUndefined()

        await expect(
          client.send(
            new HeadObjectCommand({ Bucket: bucketName, Key: emptyKey, Range: 'bytes=0-1' })
          )
        ).rejects.toMatchObject({ $metadata: { httpStatusCode: 416 } })
      })
    })

    describe('DeleteObjectCommand', () => {
      it('can delete an existing object', async () => {
        const webhookSpy = spyOnWebhooks(ObjectRemoved).stub()

        const bucketName = await createBucket(client)
        const key = 'test-1.jpg'
        await uploadFile(client, bucketName, key, 1)

        const deleteObject = new DeleteObjectCommand({
          Bucket: bucketName,
          Key: key,
        })

        const deleteResp = await client.send(deleteObject)
        expect(deleteResp.$metadata.httpStatusCode).toEqual(204)

        const getObject = new GetObjectCommand({
          Bucket: bucketName,
          Key: key,
        })

        try {
          await client.send(getObject)
        } catch (e) {
          expect((e as S3ServiceException).$metadata.httpStatusCode).toEqual(404)
        }

        // Verify webhook was called with correct data
        expect(webhookSpy).toHaveBeenCalledTimes(1)
        const webhookCall = webhookSpy.mock.calls[0][0] as Omit<ObjectRemovedEvent, '$version'>
        expect(webhookCall).toMatchObject({
          tenant: expect.objectContaining({ ref: tenantId }),
          name: key,
          version: expect.any(String),
          bucketId: bucketName,
          reqId: expect.any(String),
          metadata: expect.any(Object),
        })
        expect(webhookCall.metadata).toBeDefined()
        expect(webhookCall.metadata).toHaveProperty('size')
      })

      it('can delete non-existing object', async () => {
        const bucketName = await createBucket(client)

        const deleteObject = new DeleteObjectCommand({
          Bucket: bucketName,
          Key: crypto.randomUUID() + '.jpg',
        })

        const deleteResp = await client.send(deleteObject)
        expect(deleteResp.$metadata.httpStatusCode).toEqual(204)
      })

      it('does not treat a missing bucket as an idempotent object delete', async () => {
        const deleteObject = new DeleteObjectCommand({
          Bucket: `missing-bucket-${randomUUID()}`,
          Key: crypto.randomUUID() + '.jpg',
        })

        try {
          await client.send(deleteObject)
          throw new Error('Should not reach here')
        } catch (e) {
          expect((e as Error).message).not.toBe('Should not reach here')
          expect((e as S3ServiceException).$metadata.httpStatusCode).toEqual(404)
          expect((e as S3ServiceException).name).toEqual('NoSuchBucket')
        }
      })
    })

    describe('Backend errors', () => {
      it('returns the backend S3 error code', async () => {
        const bucketName = await createBucket(client)
        // A valid key whose backend path (tenant/bucket/key/version) exceeds S3's 1024-byte limit
        const key = 'a'.repeat(1000)

        const error = await client
          .send(new PutObjectCommand({ Bucket: bucketName, Key: key, Body: 'hello' }))
          .catch((e: unknown) => e)

        expect(error).toBeInstanceOf(S3ServiceException)
        expect((error as S3ServiceException).$metadata.httpStatusCode).toBe(400)
        expect((error as S3ServiceException).name).toBe('KeyTooLongError')
        expect((error as S3ServiceException).message).toBe('KeyTooLongError')
      })
    })

    describe('Unsupported subresources', () => {
      const notImplemented = {
        name: 'NotImplemented',
        $metadata: expect.objectContaining({ httpStatusCode: 501 }),
      }

      it.each([
        {
          name: 'PutObjectTagging',
          send: (bucket: string) =>
            client.send(
              new PutObjectTaggingCommand({
                Bucket: bucket,
                Key: 'a.txt',
                Tagging: { TagSet: [{ Key: 'env', Value: 'prod' }] },
              })
            ),
        },
        {
          name: 'DeleteObjectTagging',
          send: (bucket: string) =>
            client.send(new DeleteObjectTaggingCommand({ Bucket: bucket, Key: 'a.txt' })),
        },
      ])('rejects $name without modifying the object', async ({ send }) => {
        const bucketName = await createBucket(client)
        await client.send(new PutObjectCommand({ Bucket: bucketName, Key: 'a.txt', Body: 'hello' }))

        await expect(send(bucketName)).rejects.toMatchObject(notImplemented)

        const object = await client.send(new GetObjectCommand({ Bucket: bucketName, Key: 'a.txt' }))
        expect(await object.Body?.transformToString()).toBe('hello')
      })

      it('rejects DeleteBucketCors without deleting the bucket', async () => {
        const bucketName = await createBucket(client)

        await expect(
          client.send(new DeleteBucketCorsCommand({ Bucket: bucketName }))
        ).rejects.toMatchObject(notImplemented)

        const head = await client.send(new HeadBucketCommand({ Bucket: bucketName }))
        expect(head.$metadata.httpStatusCode).toBe(200)
      })
    })

    describe('DeleteObjectsCommand', () => {
      it('can delete a single object', async () => {
        const webhookSpy = spyOnWebhooks(ObjectRemoved).stub()

        const bucketName = await createBucket(client)
        await Promise.all([uploadFile(client, bucketName, 'test-1.jpg', 1)])

        const deleteObjectsCommand = new DeleteObjectsCommand({
          Bucket: bucketName,
          Delete: {
            Objects: [
              {
                Key: 'test-1.jpg',
              },
            ],
          },
        })

        const deleteResp = await client.send(deleteObjectsCommand)

        expect(deleteResp.Deleted).toEqual([
          {
            Key: 'test-1.jpg',
          },
        ])

        const listObjectsCommand = new ListObjectsV2Command({
          Bucket: bucketName,
        })

        const resp = await client.send(listObjectsCommand)
        expect(resp.Contents).toBe(undefined)

        // Verify webhook was called with correct data
        expect(webhookSpy).toHaveBeenCalledTimes(1)
        const webhookCall = webhookSpy.mock.calls[0][0] as Omit<ObjectRemovedEvent, '$version'>
        expect(webhookCall).toMatchObject({
          tenant: expect.objectContaining({ ref: tenantId }),
          name: 'test-1.jpg',
          version: expect.any(String),
          bucketId: bucketName,
          reqId: expect.any(String),
          metadata: expect.any(Object),
        })
        expect(webhookCall.metadata).toBeDefined()
        expect(webhookCall.metadata).toHaveProperty('size')
      })

      it('preserves whitespace-only, numeric-looking, and boolean-looking keys in bulk deletes', async () => {
        spyOnWebhooks(ObjectRemoved).stub()
        const numericReferenceKeys = ['0', '1']
        const keys = [
          '   ',
          ' file ',
          '007',
          '1e3',
          '0x10',
          '12345678901234567890',
          'true',
          'FALSE',
          ...numericReferenceKeys,
        ]

        const bucketName = await createBucket(client)
        await Promise.all(
          keys.map((Key) =>
            client.send(
              new PutObjectCommand({
                Bucket: bucketName,
                Key,
                Body: 'x',
              })
            )
          )
        )

        const entityDeleteResp = await sendSignedS3Request({
          baseUrl,
          method: 'POST',
          path: `/s3/${bucketName}`,
          query: { delete: '' },
          headers: { 'Content-Type': 'application/xml' },
          body: '<Delete><Object><Key>&#48;</Key></Object><Object><Key>&#x31;</Key></Object></Delete>',
        })

        expect(entityDeleteResp.status).toBe(200)
        expect(entityDeleteResp.data).toContain('<Key>0</Key>')
        expect(entityDeleteResp.data).toContain('<Key>1</Key>')

        const remainingKeys = keys.filter((key) => !numericReferenceKeys.includes(key))
        const remainingResp = await client.send(new ListObjectsV2Command({ Bucket: bucketName }))
        expect(remainingResp.Contents?.map(({ Key }) => Key).sort()).toEqual(
          remainingKeys.toSorted()
        )

        const deleteResp = await client.send(
          new DeleteObjectsCommand({
            Bucket: bucketName,
            Delete: {
              Objects: remainingKeys.map((Key) => ({ Key })),
            },
          })
        )

        expect(deleteResp.Deleted).toEqual(remainingKeys.map((Key) => ({ Key })))

        const listResp = await client.send(
          new ListObjectsV2Command({
            Bucket: bucketName,
          })
        )
        expect(listResp.Contents).toBeUndefined()
      })

      it('can delete multiple objects', async () => {
        const webhookSpy = spyOnWebhooks(ObjectRemoved).stub()

        const bucketName = await createBucket(client)
        await Promise.all([
          uploadFile(client, bucketName, 'test-1.jpg', 1),
          uploadFile(client, bucketName, 'test-2.jpg', 1),
          uploadFile(client, bucketName, 'test-3.jpg', 1),
        ])

        const deleteObjectsCommand = new DeleteObjectsCommand({
          Bucket: bucketName,
          Delete: {
            Objects: [
              {
                Key: 'test-1.jpg',
              },
              {
                Key: 'test-2.jpg',
              },
              {
                Key: 'test-3.jpg',
              },
            ],
          },
        })

        const deleteResp = await client.send(deleteObjectsCommand)

        expect(deleteResp.Deleted).toEqual([
          {
            Key: 'test-1.jpg',
          },
          {
            Key: 'test-2.jpg',
          },
          {
            Key: 'test-3.jpg',
          },
        ])

        const listObjectsCommand = new ListObjectsV2Command({
          Bucket: bucketName,
        })

        const resp = await client.send(listObjectsCommand)
        expect(resp.Contents).toBe(undefined)

        // Verify webhook was called 3 times (once per object)
        expect(webhookSpy).toHaveBeenCalledTimes(3)
        const deletedKeys = webhookSpy.mock.calls.map((call) => call[0].name).sort()
        expect(deletedKeys).toEqual(['test-1.jpg', 'test-2.jpg', 'test-3.jpg'])

        // Verify all calls have the required fields with metadata
        webhookSpy.mock.calls.forEach((call) => {
          const webhookCall = call[0] as Omit<ObjectRemovedEvent, '$version'>
          expect(webhookCall).toMatchObject({
            tenant: expect.objectContaining({ ref: tenantId }),
            name: expect.toBeOneOf(['test-1.jpg', 'test-2.jpg', 'test-3.jpg']),
            version: expect.any(String),
            bucketId: bucketName,
            reqId: expect.any(String),
            metadata: expect.any(Object),
          })
          expect(webhookCall.metadata).toBeDefined()
          expect(webhookCall.metadata).toHaveProperty('size')
        })
      })

      it('try to delete multiple objects that dont exist', async () => {
        const bucketName = await createBucket(client)

        await uploadFile(client, bucketName, 'test-1.jpg', 1)

        const deleteObjectsCommand = new DeleteObjectsCommand({
          Bucket: bucketName,
          Delete: {
            Objects: [
              {
                Key: 'test-1.jpg',
              },
              {
                Key: 'test-2.jpg',
              },
              {
                Key: 'test-3.jpg',
              },
            ],
          },
        })

        const deleteResp = await client.send(deleteObjectsCommand)
        expect(deleteResp.Deleted).toEqual([
          {
            Key: 'test-1.jpg',
          },
          {
            Key: 'test-2.jpg',
          },
          {
            Key: 'test-3.jpg',
          },
        ])
        expect(deleteResp.Errors ?? []).toEqual([])

        const listObjectsCommand = new ListObjectsV2Command({
          Bucket: bucketName,
        })

        const resp = await client.send(listObjectsCommand)
        expect(resp.Contents).toBe(undefined)
      })

      it('does not treat a missing bucket as a successful bulk delete', async () => {
        const deleteObjectsCommand = new DeleteObjectsCommand({
          Bucket: `missing-bucket-${randomUUID()}`,
          Delete: {
            Objects: [{ Key: 'test-1.jpg' }],
          },
        })

        try {
          await client.send(deleteObjectsCommand)
          throw new Error('Should not reach here')
        } catch (e) {
          expect((e as Error).message).not.toBe('Should not reach here')
          expect((e as S3ServiceException).$metadata.httpStatusCode).toEqual(404)
          expect((e as S3ServiceException).name).toEqual('NoSuchBucket')
        }
      })

      it('returns AccessDenied for existing objects blocked by RLS', async () => {
        const bucketName = await createBucket(client, 'delete-permission', false)
        const allowedKey = 'allowed/delete-me.jpg'
        const deniedKey = 'denied/keep-me.jpg'
        const missingKey = 'missing/not-there.jpg'
        const policyName = `s3_delete_objects_${randomUUID().replaceAll('-', '_')}`
        const adminUser = await getServiceKeyUser(tenantId)
        const connection = await getPostgresConnection({
          tenantId,
          user: adminUser,
          superUser: adminUser,
          host: 'localhost',
        })
        const db = connection
        const anonKey = await anonKeyAsync
        const anonClient = new S3Client({
          endpoint: `${baseUrl}/s3`,
          forcePathStyle: true,
          region: storageS3Region,
          credentials: {
            accessKeyId: tenantId,
            secretAccessKey: anonKey,
            sessionToken: anonKey,
          },
        })

        try {
          await Promise.all([
            uploadFile(client, bucketName, allowedKey, 1),
            uploadFile(client, bucketName, deniedKey, 1),
          ])

          await db.query(`
            CREATE POLICY "${policyName}_select"
            ON storage.objects
            AS PERMISSIVE
            FOR SELECT
            TO "anon"
            USING (bucket_id = '${bucketName}' AND name = '${allowedKey}')
          `)
          await db.query(`
            CREATE POLICY "${policyName}_delete"
            ON storage.objects
            AS PERMISSIVE
            FOR DELETE
            TO "anon"
            USING (bucket_id = '${bucketName}' AND name = '${allowedKey}')
          `)

          const deleteResp = await anonClient.send(
            new DeleteObjectsCommand({
              Bucket: bucketName,
              Delete: {
                Objects: [{ Key: allowedKey }, { Key: missingKey }, { Key: deniedKey }],
              },
            })
          )

          expect(deleteResp.Deleted).toEqual([{ Key: allowedKey }, { Key: missingKey }])
          expect(deleteResp.Errors).toEqual([
            {
              Key: deniedKey,
              Code: 'AccessDenied',
              Message: 'Access Denied',
            },
          ])

          const allowedListResp = await client.send(
            new ListObjectsV2Command({
              Bucket: bucketName,
              Prefix: allowedKey,
            })
          )
          expect(allowedListResp.Contents).toBe(undefined)

          const deniedListResp = await client.send(
            new ListObjectsV2Command({
              Bucket: bucketName,
              Prefix: deniedKey,
            })
          )
          expect(deniedListResp.Contents?.map((object) => object.Key)).toEqual([deniedKey])
        } finally {
          anonClient.destroy()
          await db.query(`DROP POLICY IF EXISTS "${policyName}_select" ON storage.objects`)
          await db.query(`DROP POLICY IF EXISTS "${policyName}_delete" ON storage.objects`)
          connection.dispose()
          await client
            .send(
              new DeleteObjectsCommand({
                Bucket: bucketName,
                Delete: {
                  Objects: [{ Key: allowedKey }, { Key: deniedKey }],
                },
              })
            )
            .catch(() => undefined)
          await client.send(new DeleteBucketCommand({ Bucket: bucketName })).catch(() => undefined)
        }
      })
    })

    describe('CopyObjectCommand', () => {
      it.each([
        [undefined, 200],
        ['COPY', 200],
        ['REPLACE', 200],
        ['UNKNOWN', 400],
        ['copy', 400],
        ['replace', 400],
        ['', 400],
        ['COPY,REPLACE', 400],
      ] as const)('validates metadata directive %j with status %i', async (directive, status) => {
        const bucketName = await createBucket(client)
        onTestFinished(async () => {
          await client.send(
            new DeleteObjectsCommand({
              Bucket: bucketName,
              Delete: { Objects: [{ Key: 'source.txt' }, { Key: 'copied.txt' }] },
            })
          )
          await client.send(new DeleteBucketCommand({ Bucket: bucketName }))
        })

        await client.send(
          new PutObjectCommand({
            Bucket: bucketName,
            Key: 'source.txt',
            Body: 'metadata directive',
            ContentType: 'text/plain',
            CacheControl: 'max-age=60',
            Metadata: { origin: 'source' },
          })
        )

        const signedRequest = await createSignedS3Request({
          baseUrl,
          path: `/s3/${bucketName}/copied.txt`,
          method: 'PUT',
          headers: {
            'x-amz-copy-source': `${bucketName}/source.txt`,
            'content-type': 'application/json',
            'cache-control': 'max-age=200',
            'x-amz-meta-origin': 'replacement',
            ...(directive === undefined ? {} : { 'x-amz-metadata-directive': directive }),
          },
        })
        const response = await fetch(signedRequest.requestUrl, {
          method: 'PUT',
          headers: signedRequest.headers,
        })

        expect(response.status).toBe(status)
        if (status === 400) {
          expect(await response.text()).toContain('<Code>InvalidRequest</Code>')
          await expect(
            client.send(new HeadObjectCommand({ Bucket: bucketName, Key: 'copied.txt' }))
          ).rejects.toMatchObject({ $metadata: { httpStatusCode: 404 } })
          return
        }

        expect(await response.text()).toContain('<CopyObjectResult ')
        const copied = await client.send(
          new HeadObjectCommand({ Bucket: bucketName, Key: 'copied.txt' })
        )
        const replace = directive === 'REPLACE'
        expect(copied.ContentType).toBe(replace ? 'application/json' : 'text/plain')
        expect(copied.CacheControl).toBe(replace ? 'max-age=200' : 'max-age=60')
        expect(copied.Metadata).toEqual({ origin: replace ? 'replacement' : 'source' })
      })

      it('will copy an object in the same bucket', async () => {
        const webhookSpy = vi
          .spyOn(ObjectCreatedCopyEvent, 'sendWebhook')
          .mockResolvedValue(undefined)

        const bucketName = await createBucket(client)
        await uploadFile(client, bucketName, 'test-copy-1.jpg', 1)

        const copyObjectCommand = new CopyObjectCommand({
          Bucket: bucketName,
          Key: 'test-copied-2.jpg',
          CopySource: `${bucketName}/test-copy-1.jpg`,
        })

        const resp = await client.send(copyObjectCommand)
        expect(resp.CopyObjectResult?.ETag).toBeTruthy()

        // Verify webhook was called with correct data
        expect(webhookSpy).toHaveBeenCalledTimes(1)
        const webhookCall = webhookSpy.mock.calls[0][0] as unknown as ObjectCreatedEvent
        expect(webhookCall).toMatchObject({
          tenant: expect.objectContaining({ ref: tenantId }),
          name: 'test-copied-2.jpg',
          version: expect.any(String),
          bucketId: bucketName,
          reqId: expect.any(String),
          metadata: expect.any(Object),
          uploadType: 's3',
        })
        expect(webhookCall.metadata).toBeDefined()
        expect(webhookCall.metadata).toHaveProperty('size')
      })

      it('will copy an object in a different bucket', async () => {
        const bucketName1 = await createBucket(client)
        const bucketName2 = await createBucket(client)
        await uploadFile(client, bucketName1, 'test-copy-1.jpg', 1)

        const copyObjectCommand = new CopyObjectCommand({
          Bucket: bucketName2,
          Key: 'test-copied-2.jpg',
          CopySource: `${bucketName1}/test-copy-1.jpg`,
        })

        const resp = await client.send(copyObjectCommand)
        expect(resp.CopyObjectResult?.ETag).toBeTruthy()
      })

      it('will copy an object overwriting the metadata', async () => {
        const bucketName = await createBucket(client)
        await uploadFile(client, bucketName, 'test-copy-1.jpg', 1)

        const copyObjectCommand = new CopyObjectCommand({
          Bucket: bucketName,
          Key: 'test-copied-2.png',
          CopySource: `${bucketName}/test-copy-1.jpg`,
          ContentType: 'image/png',
          CacheControl: 'max-age=2009',
          Metadata: {
            color: 'blue',
          },
          MetadataDirective: 'REPLACE',
        })

        const resp = await client.send(copyObjectCommand)
        expect(resp.CopyObjectResult?.ETag).toBeTruthy()

        const headObjectCommand = new HeadObjectCommand({
          Bucket: bucketName,
          Key: 'test-copied-2.png',
        })

        const headObj = await client.send(headObjectCommand)
        expect(headObj.ContentType).toBe('image/png')
        expect(headObj.CacheControl).toBe('max-age=2009')
        expect(headObj.Metadata).toMatchObject({ color: 'blue' })
      })

      it('will not preserve omitted metadata when replacing it', async () => {
        const bucketName = await createBucket(client)
        await uploadFile(client, bucketName, 'test-copy-1.jpg', 1)

        await client.send(
          new CopyObjectCommand({
            Bucket: bucketName,
            Key: 'test-copied-2.jpg',
            CopySource: `${bucketName}/test-copy-1.jpg`,
            CacheControl: 'max-age=2009',
            MetadataDirective: 'REPLACE',
          })
        )

        const copiedObject = await client.send(
          new GetObjectCommand({
            Bucket: bucketName,
            Key: 'test-copied-2.jpg',
          })
        )
        await copiedObject.Body?.transformToByteArray()

        expect(copiedObject.CacheControl).toBe('max-age=2009')
        expect(copiedObject.ContentType).toBe(
          getConfig().storageBackendType === 'file'
            ? 'application/octet-stream'
            : 'binary/octet-stream'
        )
      })

      it('will allow copying an object in the same path, just altering its metadata', async () => {
        const bucketName = await createBucket(client)
        const fileName = 'test-copy-1.jpg'

        await uploadFile(client, bucketName, fileName, 1)

        const copyObjectCommand = new CopyObjectCommand({
          Bucket: bucketName,
          Key: fileName,
          CopySource: `${bucketName}/${fileName}`,
          ContentType: 'image/png',
          CacheControl: 'max-age=2009',
          MetadataDirective: 'REPLACE',
        })

        const resp = await client.send(copyObjectCommand)
        expect(resp.CopyObjectResult?.ETag).toBeTruthy()

        const headObjectCommand = new HeadObjectCommand({
          Bucket: bucketName,
          Key: fileName,
        })

        const headObj = await client.send(headObjectCommand)
        expect(headObj.ContentType).toBe('image/png')
        expect(headObj.CacheControl).toBe('max-age=2009')
      })

      it('will not be able to copy an object that doesnt exist', async () => {
        const bucketName1 = await createBucket(client)
        await uploadFile(client, bucketName1, 'test-copy-1.jpg', 1)

        const copyObjectCommand = new CopyObjectCommand({
          Bucket: bucketName1,
          Key: 'test-copied-2.jpg',
          CopySource: `${bucketName1}/test-doesnt-exist.jpg`,
        })

        try {
          await client.send(copyObjectCommand)
          throw new Error('Should not reach here')
        } catch (e) {
          expect((e as Error).message).not.toEqual('Should not reach here')
          expect((e as S3ServiceException).$metadata.httpStatusCode).toEqual(404)
          expect((e as S3ServiceException).message).toEqual('Object not found')
        }
      })

      it.each(['/', '%2F'])('copies an encoded source with %s separators', async (separator) => {
        const bucketName = await createBucket(client)
        const sourceKey = 'folder/my file+1?.txt'
        const destKey = 'copied.txt'
        const payload = Buffer.from('encoded-copy-source')

        await client.send(
          new PutObjectCommand({
            Bucket: bucketName,
            Key: sourceKey,
            Body: payload,
            ContentType: 'text/plain',
          })
        )

        const signedRequest = await createSignedS3Request({
          baseUrl,
          path: `/s3/${bucketName}/${destKey}`,
          method: 'PUT',
          headers: {
            'x-amz-copy-source': `${bucketName}${separator}folder${separator}my%20file%2B1%3F.txt`,
          },
        })

        const response = await fetch(signedRequest.requestUrl, {
          method: 'PUT',
          headers: signedRequest.headers,
        })

        expect(response.status).toBe(200)

        const copiedObject = await client.send(
          new GetObjectCommand({
            Bucket: bucketName,
            Key: destKey,
          })
        )
        const copiedBytes = await copiedObject.Body?.transformToByteArray()

        expect(Buffer.from(copiedBytes || [])).toEqual(payload)
      })
    })

    describe('ListMultipartUploads', () => {
      it('will list multipart uploads', async () => {
        const bucketName = await createBucket(client)
        const createMultiPartUpload = (key: string) =>
          new CreateMultipartUploadCommand({
            Bucket: bucketName,
            Key: key,
            ContentType: 'image/jpg',
            CacheControl: 'max-age=2000',
          })

        await Promise.all([
          client.send(createMultiPartUpload('test-1.jpg')),
          client.send(createMultiPartUpload('test-2.jpg')),
          client.send(createMultiPartUpload('test-3.jpg')),
          client.send(createMultiPartUpload('nested/test-4.jpg')),
        ])

        const listMultipartUploads = new ListMultipartUploadsCommand({
          Bucket: bucketName,
        })

        const resp = await client.send(listMultipartUploads)
        expect(resp.Uploads?.length).toBe(4)
        expect(resp.Uploads?.[0].Key).toBe('nested/test-4.jpg')
        expect(resp.Uploads?.[1].Key).toBe('test-1.jpg')
        expect(resp.Uploads?.[2].Key).toBe('test-2.jpg')
        expect(resp.Uploads?.[3].Key).toBe('test-3.jpg')
      })

      it('will list multipart uploads with delimiter', async () => {
        const bucketName = await createBucket(client)
        const createMultiPartUpload = (key: string) =>
          new CreateMultipartUploadCommand({
            Bucket: bucketName,
            Key: key,
            ContentType: 'image/jpg',
            CacheControl: 'max-age=2000',
          })

        await Promise.all([
          client.send(createMultiPartUpload('test-1.jpg')),
          client.send(createMultiPartUpload('test-2.jpg')),
          client.send(createMultiPartUpload('test-3.jpg')),
          client.send(createMultiPartUpload('nested/test-4.jpg')),
        ])

        const listMultipartUploads = new ListMultipartUploadsCommand({
          Bucket: bucketName,
          Delimiter: '/',
        })

        const resp = await client.send(listMultipartUploads)
        expect(resp.Uploads?.length).toBe(3)
        expect(resp.CommonPrefixes?.length).toBe(1)
        expect(resp.Uploads?.[0].Key).toBe('test-1.jpg')
        expect(resp.Uploads?.[1].Key).toBe('test-2.jpg')
        expect(resp.Uploads?.[2].Key).toBe('test-3.jpg')
        expect(resp.CommonPrefixes?.[0].Prefix).toBe('nested/')

        const encodedPrefix = `encoded !'()*/`
        await Promise.all([
          client.send(createMultiPartUpload(`${encodedPrefix}file.txt`)),
          client.send(createMultiPartUpload(`${encodedPrefix}folder/file.txt`)),
        ])

        const encoded = await client.send(
          new ListMultipartUploadsCommand({
            Bucket: bucketName,
            Prefix: encodedPrefix,
            Delimiter: '/',
            EncodingType: 'url',
          })
        )
        expect(encoded.Prefix).toBe('encoded%20%21%27%28%29%2A%2F')
        expect(encoded.Delimiter).toBe('%2F')
        expect(encoded.Uploads?.[0].Key).toBe('encoded%20%21%27%28%29%2A%2Ffile.txt')
        expect(encoded.CommonPrefixes?.[0].Prefix).toBe('encoded%20%21%27%28%29%2A%2Ffolder%2F')
      })

      it('treats % as a literal character in multipart prefix filtering with delimiter', async () => {
        const bucketName = await createBucket(client)
        const createMultiPartUpload = (key: string) =>
          new CreateMultipartUploadCommand({
            Bucket: bucketName,
            Key: key,
            ContentType: 'image/jpg',
            CacheControl: 'max-age=2000',
          })

        await Promise.all([
          client.send(createMultiPartUpload(`percent-${randomUUID()}.jpg`)),
          client.send(createMultiPartUpload(`percent-${randomUUID()}.jpg`)),
        ])

        const listMultipartUploads = new ListMultipartUploadsCommand({
          Bucket: bucketName,
          Delimiter: '/',
          Prefix: '%',
        })

        const resp = await client.send(listMultipartUploads)
        expect(resp.Uploads).toBeUndefined()
        expect(resp.CommonPrefixes).toBeUndefined()
      })

      it('treats _ as a literal character in multipart prefix filtering with delimiter', async () => {
        const bucketName = await createBucket(client)
        const runId = randomUUID()
        const literalMatchKey = `wild_${runId}/hit.jpg`
        const wildcardOnlyMatchKey = `wildX${runId}/miss.jpg`
        const createMultiPartUpload = (key: string) =>
          new CreateMultipartUploadCommand({
            Bucket: bucketName,
            Key: key,
            ContentType: 'image/jpg',
            CacheControl: 'max-age=2000',
          })

        await Promise.all([
          client.send(createMultiPartUpload(literalMatchKey)),
          client.send(createMultiPartUpload(wildcardOnlyMatchKey)),
        ])

        const listMultipartUploads = new ListMultipartUploadsCommand({
          Bucket: bucketName,
          Delimiter: '/',
          Prefix: `wild_${runId}/`,
        })

        const resp = await client.send(listMultipartUploads)
        expect(resp.CommonPrefixes).toBeUndefined()
        expect(resp.Uploads?.length).toBe(1)
        expect(resp.Uploads?.[0].Key).toBe(literalMatchKey)
      })

      it.each([undefined, '/'])(
        'matches multipart upload prefixes case-sensitively with delimiter %s',
        async (delimiter) => {
          const bucketName = await createBucket(client)
          const runId = randomUUID()
          const prefix = `Case-${runId}/`
          const matchingKey = `${prefix}hit.jpg`
          const differentlyCasedKey = `${prefix.toLowerCase()}miss.jpg`
          const createMultiPartUpload = (key: string) =>
            new CreateMultipartUploadCommand({
              Bucket: bucketName,
              Key: key,
              ContentType: 'image/jpg',
              CacheControl: 'max-age=2000',
            })

          await Promise.all([
            client.send(createMultiPartUpload(matchingKey)),
            client.send(createMultiPartUpload(differentlyCasedKey)),
          ])

          const resp = await client.send(
            new ListMultipartUploadsCommand({
              Bucket: bucketName,
              Prefix: prefix,
              Delimiter: delimiter,
            })
          )

          expect(resp.Uploads?.map((upload) => upload.Key)).toEqual([matchingKey])
          expect(resp.CommonPrefixes).toBeUndefined()
        }
      )
    })

    it('will list multipart uploads with delimiter and pagination', async () => {
      const bucketName = await createBucket(client)
      const createMultiPartUpload = (key: string) =>
        new CreateMultipartUploadCommand({
          Bucket: bucketName,
          Key: key,
          ContentType: 'image/jpg',
          CacheControl: 'max-age=2000',
        })

      await Promise.all([
        client.send(createMultiPartUpload('test-1.jpg')),
        client.send(createMultiPartUpload('test-2.jpg')),
        client.send(createMultiPartUpload('test-3.jpg')),
        client.send(createMultiPartUpload('nested/test-4.jpg')),
      ])

      const listMultipartUploads1 = new ListMultipartUploadsCommand({
        Bucket: bucketName,
        Delimiter: '/',
        MaxUploads: 1,
      })

      const page1 = await client.send(listMultipartUploads1)
      expect(page1.Uploads?.length).toBe(undefined)
      expect(page1.CommonPrefixes?.length).toBe(1)
      expect(page1.CommonPrefixes?.[0].Prefix).toBe('nested/')

      const listMultipartUploads2 = new ListMultipartUploadsCommand({
        Bucket: bucketName,
        Delimiter: '/',
        MaxUploads: 1,
        KeyMarker: page1.NextKeyMarker,
      })

      const page2 = await client.send(listMultipartUploads2)
      expect(page2.CommonPrefixes?.length).toBe(undefined)
      expect(page2.Uploads?.length).toBe(1)
      expect(page2.Uploads?.[0].Key).toBe('test-1.jpg')

      const listMultipartUploads3 = new ListMultipartUploadsCommand({
        Bucket: bucketName,
        Delimiter: '/',
        MaxUploads: 1,
        KeyMarker: page2.NextKeyMarker,
      })

      const page3 = await client.send(listMultipartUploads3)
      expect(page3.CommonPrefixes?.length).toBe(undefined)
      expect(page3.Uploads?.length).toBe(1)
      expect(page3.Uploads?.[0].Key).toBe('test-2.jpg')

      const listMultipartUploads4 = new ListMultipartUploadsCommand({
        Bucket: bucketName,
        Delimiter: '/',
        MaxUploads: 1,
        KeyMarker: page3.NextKeyMarker,
      })

      const page4 = await client.send(listMultipartUploads4)
      expect(page4.CommonPrefixes?.length).toBe(undefined)
      expect(page4.Uploads?.length).toBe(1)
      expect(page4.Uploads?.[0].Key).toBe('test-3.jpg')
    })

    describe('ListParts', () => {
      it('cannot list parts for an upload that doesnt exists', async () => {
        const listParts = new ListPartsCommand({
          Bucket: 'no-bucket',
          Key: 'test-1.jpg',
          UploadId: 'test-upload-id',
        })

        try {
          await client.send(listParts)
          throw new Error('Should not reach here')
        } catch (e) {
          expect((e as Error).message).not.toBe('Should not reach here')
          expect((e as S3ServiceException).$metadata.httpStatusCode).toBe(404)
          expect((e as S3ServiceException).message).toBe('Upload not found')
        }
      })

      it('will list parts of a multipart upload', async () => {
        const bucket = await createBucket(client)
        const createMultiPartUpload = new CreateMultipartUploadCommand({
          Bucket: bucket,
          Key: 'test-1.jpg',
          ContentType: 'image/jpg',
          CacheControl: 'max-age=2000',
        })
        const resp = await client.send(createMultiPartUpload)
        expect(resp.UploadId).toBeTruthy()

        const data = Buffer.alloc(1024 * 5)
        const uploadPart = (partNumber: number) =>
          new UploadPartCommand({
            Bucket: bucket,
            Key: 'test-1.jpg',
            ContentLength: data.length,
            UploadId: resp.UploadId,
            Body: data,
            PartNumber: partNumber,
          })

        await Promise.all([
          client.send(uploadPart(1)),
          client.send(uploadPart(2)),
          client.send(uploadPart(3)),
        ])

        const listParts = new ListPartsCommand({
          Bucket: bucket,
          Key: 'test-1.jpg',
          UploadId: resp.UploadId,
        })

        const parts = await client.send(listParts)
        expect(parts.Parts?.length).toBe(3)
        expect(parts.Parts?.map((part) => part.Size)).toEqual([
          data.length,
          data.length,
          data.length,
        ])
      })

      it('will list parts of a multipart upload with pagination', async () => {
        const bucket = await createBucket(client)
        const createMultiPartUpload = new CreateMultipartUploadCommand({
          Bucket: bucket,
          Key: 'test-1.jpg',
          ContentType: 'image/jpg',
          CacheControl: 'max-age=2000',
        })
        const resp = await client.send(createMultiPartUpload)
        expect(resp.UploadId).toBeTruthy()

        const data = Buffer.alloc(1024 * 5)
        const uploadPart = (partNumber: number) =>
          new UploadPartCommand({
            Bucket: bucket,
            Key: 'test-1.jpg',
            ContentLength: data.length,
            UploadId: resp.UploadId,
            Body: data,
            PartNumber: partNumber,
          })

        await Promise.all([
          client.send(uploadPart(1)),
          client.send(uploadPart(2)),
          client.send(uploadPart(3)),
        ])

        const listParts1 = new ListPartsCommand({
          Bucket: bucket,
          Key: 'test-1.jpg',
          UploadId: resp.UploadId,
          MaxParts: 1,
        })

        const parts1 = await client.send(listParts1)
        expect(parts1.Parts?.length).toBe(1)
        expect(parts1.Parts?.[0].PartNumber).toBe(1)

        const listParts2 = new ListPartsCommand({
          Bucket: bucket,
          Key: 'test-1.jpg',
          UploadId: resp.UploadId,
          MaxParts: 1,
          PartNumberMarker: parts1.NextPartNumberMarker,
        })

        const parts2 = await client.send(listParts2)
        expect(parts2.Parts?.length).toBe(1)
        expect(parts2.Parts?.[0].PartNumber).toBe(2)

        const listParts3 = new ListPartsCommand({
          Bucket: bucket,
          Key: 'test-1.jpg',
          UploadId: resp.UploadId,
          MaxParts: 1,
          PartNumberMarker: parts2.NextPartNumberMarker,
        })

        const parts3 = await client.send(listParts3)
        expect(parts3.Parts?.length).toBe(1)
        expect(parts3.Parts?.[0].PartNumber).toBe(3)
      })

      it('lists only the latest upload of a re-uploaded part number', async () => {
        const bucket = await createBucket(client)
        const key = 'test-1.jpg'
        const resp = await client.send(
          new CreateMultipartUploadCommand({
            Bucket: bucket,
            Key: key,
            ContentType: 'image/jpg',
          })
        )
        expect(resp.UploadId).toBeTruthy()

        const uploadPart = (partNumber: number, fill: string) => {
          const data = Buffer.alloc(1024 * 5, fill)
          return new UploadPartCommand({
            Bucket: bucket,
            Key: key,
            ContentLength: data.length,
            UploadId: resp.UploadId,
            Body: data,
            PartNumber: partNumber,
          })
        }

        await client.send(uploadPart(1, 'a'))
        const reuploaded = await client.send(uploadPart(1, 'b'))
        await client.send(uploadPart(2, 'c'))

        const parts = await client.send(
          new ListPartsCommand({
            Bucket: bucket,
            Key: key,
            UploadId: resp.UploadId,
            MaxParts: 2,
          })
        )

        expect(parts.Parts?.map((part) => part.PartNumber)).toEqual([1, 2])
        expect(parts.Parts?.[0].ETag).toBe(reuploaded.ETag)
        expect(parts.IsTruncated).toBe(false)
      })

      it('completes with the latest upload of a re-uploaded part number when no part list is sent', async () => {
        const bucket = await createBucket(client)
        const key = 'test-1.jpg'
        const resp = await client.send(
          new CreateMultipartUploadCommand({
            Bucket: bucket,
            Key: key,
            ContentType: 'image/jpg',
          })
        )
        expect(resp.UploadId).toBeTruthy()

        const uploadPart = (fill: string) => {
          const data = Buffer.alloc(1024, fill)
          return new UploadPartCommand({
            Bucket: bucket,
            Key: key,
            ContentLength: data.length,
            UploadId: resp.UploadId,
            Body: data,
            PartNumber: 1,
          })
        }

        await client.send(uploadPart('a'))
        await client.send(uploadPart('b'))

        await client.send(
          new CompleteMultipartUploadCommand({
            Bucket: bucket,
            Key: key,
            UploadId: resp.UploadId,
          })
        )

        const getResp = await client.send(new GetObjectCommand({ Bucket: bucket, Key: key }))
        const data = await getResp.Body?.transformToByteArray()
        expect(Buffer.from(data ?? []).equals(Buffer.alloc(1024, 'b'))).toBe(true)
      })
    })

    describe('UploadPartCopyCommand', () => {
      it('returns CopyPartResult as the raw XML root', async () => {
        const bucket = await createBucket(client)
        const sourceKey = `source-${randomUUID()}.txt`
        const targetKey = `copy-${randomUUID()}.txt`

        await client.send(
          new PutObjectCommand({
            Bucket: bucket,
            Key: sourceKey,
            Body: 'source',
            ContentType: 'text/plain',
          })
        )

        const multipart = await client.send(
          new CreateMultipartUploadCommand({
            Bucket: bucket,
            Key: targetKey,
            ContentType: 'text/plain',
          })
        )
        onTestFinished(async () => {
          await client.send(
            new AbortMultipartUploadCommand({
              Bucket: bucket,
              Key: targetKey,
              UploadId: multipart.UploadId,
            })
          )
        })

        const signedRequest = await createSignedS3Request({
          baseUrl,
          path: `/s3/${bucket}/${targetKey}`,
          method: 'PUT',
          query: {
            partNumber: '1',
            uploadId: multipart.UploadId!,
          },
          headers: {
            'x-amz-copy-source': `${bucket}/${sourceKey}`,
          },
        })

        const response = await fetch(signedRequest.requestUrl, {
          method: 'PUT',
          headers: signedRequest.headers,
        })
        const body = await response.text()

        expect(response.status).toBe(200)
        expect(response.headers.get('content-type')).toContain('application/xml')
        expect(body).toContain('?><CopyPartResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">')
        expect(body).not.toContain('<responseBody>')
      })

      it('copies inclusive source ranges without dropping boundary bytes', async () => {
        const bucket = await createBucket(client)

        const sourceKey = `source-${randomUUID()}.txt`
        const payload = Buffer.from('0123456789')

        await client.send(
          new PutObjectCommand({
            Bucket: bucket,
            Key: sourceKey,
            Body: payload,
            ContentType: 'text/plain',
          })
        )

        const rangeCases: Array<[string, Buffer]> = [
          ['bytes=0-0', Buffer.from('0')],
          ['bytes=9-9', Buffer.from('9')],
          ['bytes=0-9', payload],
          ['bytes=2-5', Buffer.from('2345')],
        ]

        for (const [copySourceRange, expected] of rangeCases) {
          const targetKey = `range-copy-${randomUUID()}.txt`
          const multipart = await client.send(
            new CreateMultipartUploadCommand({
              Bucket: bucket,
              Key: targetKey,
              ContentType: 'text/plain',
            })
          )

          const copiedPart = await client.send(
            new UploadPartCopyCommand({
              Bucket: bucket,
              Key: targetKey,
              UploadId: multipart.UploadId,
              PartNumber: 1,
              CopySource: `${bucket}/${sourceKey}`,
              CopySourceRange: copySourceRange,
            })
          )

          expect(copiedPart.CopyPartResult?.ETag).toBeTruthy()

          await client.send(
            new CompleteMultipartUploadCommand({
              Bucket: bucket,
              Key: targetKey,
              UploadId: multipart.UploadId,
              MultipartUpload: {
                Parts: [
                  {
                    PartNumber: 1,
                    ETag: copiedPart.CopyPartResult?.ETag,
                  },
                ],
              },
            })
          )

          const copiedObject = await client.send(
            new GetObjectCommand({
              Bucket: bucket,
              Key: targetKey,
            })
          )
          const copiedBytes = await copiedObject.Body?.transformToByteArray()

          expect(copiedObject.ContentLength).toBe(expected.length)
          expect(Buffer.from(copiedBytes || [])).toEqual(expected)
        }
      })

      it('accounts source ranges inclusively when enforcing max file size', async () => {
        const bucket = await createBucket(client)
        const sourceKey = `source-${randomUUID()}.txt`
        const targetKey = `range-copy-limit-${randomUUID()}.txt`

        await client.send(
          new PutObjectCommand({
            Bucket: bucket,
            Key: sourceKey,
            Body: Buffer.from('0123456789'),
            ContentType: 'text/plain',
          })
        )

        mergeConfig({
          uploadFileSizeLimit: 1,
        })

        const multipart = await client.send(
          new CreateMultipartUploadCommand({
            Bucket: bucket,
            Key: targetKey,
            ContentType: 'text/plain',
          })
        )

        try {
          await client.send(
            new UploadPartCopyCommand({
              Bucket: bucket,
              Key: targetKey,
              UploadId: multipart.UploadId,
              PartNumber: 1,
              CopySource: `${bucket}/${sourceKey}`,
              CopySourceRange: 'bytes=0-1',
            })
          )
          throw new Error('Should not reach here')
        } catch (e) {
          expect((e as Error).message).not.toEqual('Should not reach here')
          expect((e as S3ServiceException).$metadata.httpStatusCode).toEqual(413)
          expect((e as S3ServiceException).message).toEqual(
            'The object exceeded the maximum allowed size'
          )
          expect((e as S3ServiceException).name).toEqual('EntityTooLarge')
        }
      })

      it('will copy a part from an existing object and upload it as a part', async () => {
        const bucket = await createBucket(client)

        const sourceKey = `${randomUUID()}.jpg`
        const newKey = `new-${randomUUID()}.jpg`

        await uploadFile(client, bucket, sourceKey, 12)

        const createMultiPartUpload = new CreateMultipartUploadCommand({
          Bucket: bucket,
          Key: newKey,
          ContentType: 'image/jpg',
          CacheControl: 'max-age=2000',
        })
        const resp = await client.send(createMultiPartUpload)
        expect(resp.UploadId).toBeTruthy()

        const copySource = `${bucket}/${sourceKey}`
        const copySourceRange = `bytes=0-${1024 * 4}`
        const signedRequest = await createSignedS3Request({
          baseUrl,
          path: `/s3/${bucket}/${newKey}`,
          method: 'PUT',
          query: {
            partNumber: '1',
            uploadId: resp.UploadId!,
          },
          headers: {
            'x-amz-copy-source': copySource,
            'x-amz-copy-source-range': copySourceRange,
          },
        })
        const rawResponse = await fetch(signedRequest.requestUrl, {
          method: 'PUT',
          headers: {
            ...signedRequest.headers,
            accept: 'application/xml',
          },
        })
        const rawBody = (await rawResponse.text()).replace(/^<\?xml[^>]*\?>/, '')

        expect(rawResponse.status).toBe(200)
        expect(rawBody).toMatch(/^<CopyPartResult(?:\s[^>]*)?>/)
        expect(rawBody).toContain('<ETag>')
        expect(rawBody).toContain('<LastModified>')
        expect(rawBody).toMatch(/<\/CopyPartResult>$/)

        const listPartsCmd = new ListPartsCommand({
          Bucket: bucket,
          Key: newKey,
          UploadId: resp.UploadId,
        })

        const parts = await client.send(listPartsCmd)
        expect(parts.Parts?.length).toBe(1)
        expect(parts.Parts?.[0].Size).toBe(1024 * 4 + 1)
      })

      it.each(['/', '%2F'])('copies a part with %s source separators', async (separator) => {
        const bucket = await createBucket(client)
        const sourceKey = 'folder/my file+1?.txt'
        const targetKey = `copy-${randomUUID()}.txt`
        const payload = Buffer.from('encoded-part-copy-source')

        await client.send(
          new PutObjectCommand({
            Bucket: bucket,
            Key: sourceKey,
            Body: payload,
            ContentType: 'text/plain',
          })
        )

        const multipart = await client.send(
          new CreateMultipartUploadCommand({
            Bucket: bucket,
            Key: targetKey,
            ContentType: 'text/plain',
          })
        )
        onTestFinished(async () => {
          await client
            .send(
              new AbortMultipartUploadCommand({
                Bucket: bucket,
                Key: targetKey,
                UploadId: multipart.UploadId,
              })
            )
            .catch(() => undefined)
        })

        const signedRequest = await createSignedS3Request({
          baseUrl,
          path: `/s3/${bucket}/${targetKey}`,
          method: 'PUT',
          query: {
            partNumber: '1',
            uploadId: multipart.UploadId!,
          },
          headers: {
            'x-amz-copy-source': `${bucket}${separator}folder${separator}my%20file%2B1%3F.txt`,
          },
        })

        const response = await fetch(signedRequest.requestUrl, {
          method: 'PUT',
          headers: signedRequest.headers,
        })

        expect(response.status).toBe(200)

        const parts = await client.send(
          new ListPartsCommand({
            Bucket: bucket,
            Key: targetKey,
            UploadId: multipart.UploadId,
          })
        )
        expect(parts.Parts).toHaveLength(1)
        expect(parts.Parts?.[0].Size).toBe(payload.length)

        await client.send(
          new CompleteMultipartUploadCommand({
            Bucket: bucket,
            Key: targetKey,
            UploadId: multipart.UploadId,
            MultipartUpload: {
              Parts: [
                {
                  PartNumber: 1,
                  ETag: parts.Parts?.[0].ETag,
                },
              ],
            },
          })
        )

        const copiedObject = await client.send(
          new GetObjectCommand({
            Bucket: bucket,
            Key: targetKey,
          })
        )
        const copiedBytes = await copiedObject.Body?.transformToByteArray()

        expect(Buffer.from(copiedBytes || [])).toEqual(payload)
      })

      async function setupPartCopy(body: string) {
        const bucket = await createBucket(client)
        const sourceKey = `source-${randomUUID()}.txt`
        const targetKey = `copy-${randomUUID()}.txt`

        const put = await client.send(
          new PutObjectCommand({
            Bucket: bucket,
            Key: sourceKey,
            Body: body,
            ContentType: 'text/plain',
          })
        )
        const multipart = await client.send(
          new CreateMultipartUploadCommand({
            Bucket: bucket,
            Key: targetKey,
            ContentType: 'text/plain',
          })
        )
        const uploadId = multipart.UploadId!
        onTestFinished(async () => {
          await client
            .send(
              new AbortMultipartUploadCommand({
                Bucket: bucket,
                Key: targetKey,
                UploadId: uploadId,
              })
            )
            .catch(() => undefined)
        })

        const sendPartCopy = async (partNumber: number, headers: Record<string, string> = {}) => {
          const signed = await createSignedS3Request({
            baseUrl,
            path: `/s3/${bucket}/${targetKey}`,
            method: 'PUT',
            query: { partNumber: String(partNumber), uploadId },
            headers: {
              'x-amz-copy-source': `${bucket}/${sourceKey}`,
              ...headers,
            },
          })
          const response = await fetch(signed.requestUrl, {
            method: 'PUT',
            headers: signed.headers,
          })
          return { status: response.status, body: await response.text() }
        }

        const listParts = async () =>
          (
            await client.send(
              new ListPartsCommand({ Bucket: bucket, Key: targetKey, UploadId: uploadId })
            )
          ).Parts ?? []

        return {
          bucket,
          sourceKey,
          uploadId,
          sourceETag: put.ETag!,
          sendPartCopy,
          listParts,
        }
      }

      it('enforces copy-source preconditions over HTTP and ignores invalid date headers', async () => {
        const { sourceETag, sendPartCopy, listParts } = await setupPartCopy('source-body')

        const mismatched = await sendPartCopy(1, { 'x-amz-copy-source-if-match': '"stale-etag"' })
        expect(mismatched.status).toBe(412)
        expect(mismatched.body).toContain('<Code>PreconditionFailed</Code>')
        expect(await listParts()).toHaveLength(0)

        const matched = await sendPartCopy(1, { 'x-amz-copy-source-if-match': sourceETag })
        expect(matched.status).toBe(200)
        const initialParts = await listParts()
        expect(initialParts).toHaveLength(1)

        const failedReplace = await sendPartCopy(1, {
          'x-amz-copy-source-if-modified-since': new Date(Date.now() + 60_000).toUTCString(),
        })
        expect(failedReplace.status).toBe(412)
        expect(failedReplace.body).toContain('<Code>PreconditionFailed</Code>')
        const preservedParts = await listParts()
        expect(preservedParts).toHaveLength(1)
        expect(preservedParts[0].ETag).toBe(initialParts[0].ETag)

        const invalidDate = await sendPartCopy(2, {
          'x-amz-copy-source-if-modified-since': 'not-a-date',
          'x-amz-copy-source-if-unmodified-since': '0',
        })
        expect(invalidDate.status).toBe(200)
        expect(await listParts()).toHaveLength(2)
      })

      it('returns 404 NoSuchKey and releases progress when backend source bytes vanish', async () => {
        const { bucket, sourceKey, uploadId, sendPartCopy } = await setupPartCopy('vanishing-body')

        const adminUser = await getServiceKeyUser(tenantId)
        const connection = await getPostgresConnection({
          tenantId,
          user: adminUser,
          superUser: adminUser,
          host: 'localhost',
        })
        const { storageBackendType, storageS3Bucket } = getConfig()
        const backend = createStorageBackend(storageBackendType)
        try {
          const db = new StoragePgDB(connection, { tenantId, host: 'localhost' })
          const sourceRow = await db.findObject(bucket, sourceKey, 'version')
          const location = new TenantLocation(storageS3Bucket)
          await backend.deleteObject(
            storageS3Bucket,
            location.getKeyLocation({ bucketId: bucket, objectName: sourceKey, tenantId }),
            sourceRow.version
          )

          for (const headers of [undefined, { 'x-amz-copy-source-if-match': '*' }]) {
            const response = await sendPartCopy(1, headers)
            expect(response.status).toBe(404)
            expect(response.body).toContain('<Code>NoSuchKey</Code>')

            const upload = await db.findMultipartUpload(uploadId, 'in_progress_size')
            expect(Number(upload.in_progress_size)).toBe(0)
          }
        } finally {
          await backend.close()
          connection.dispose()
        }
      })
    })

    describe('Session token authentication', () => {
      function sessionTokenClient(secretAccessKey: string, sessionToken: string) {
        return new S3Client({
          endpoint: `${baseUrl}/s3`,
          forcePathStyle: true,
          region: storageS3Region,
          credentials: {
            accessKeyId: tenantId,
            secretAccessKey,
            sessionToken,
          },
        })
      }

      it.each([
        { name: 'tenantId', secret: () => tenantId },
        { name: 'anon key', secret: (anonKey: string) => anonKey },
      ])('authenticates a request signed with the $name as secret', async ({ secret }) => {
        const anonKey = await anonKeyAsync
        const sessionClient = sessionTokenClient(secret(anonKey), anonKey)

        try {
          const resp = await sessionClient.send(new ListBucketsCommand({}))
          expect(resp.$metadata.httpStatusCode).toBe(200)
        } finally {
          sessionClient.destroy()
        }
      })

      it('rejects a request signed with an unknown secret', async () => {
        const anonKey = await anonKeyAsync
        const sessionClient = sessionTokenClient('unknown-secret', anonKey)

        try {
          await sessionClient.send(new ListBucketsCommand({}))
          throw new Error('Should not reach here')
        } catch (e) {
          expect((e as Error).message).not.toBe('Should not reach here')
          expect((e as S3ServiceException).$metadata.httpStatusCode).toBe(403)
          expect((e as S3ServiceException).name).toBe('SignatureDoesNotMatch')
        } finally {
          sessionClient.destroy()
        }
      })

      it('rejects a valid signature when the session token is not a valid JWT', async () => {
        const sessionClient = sessionTokenClient(tenantId, 'not-a-jwt')

        try {
          await sessionClient.send(new ListBucketsCommand({}))
          throw new Error('Should not reach here')
        } catch (e) {
          expect((e as Error).message).not.toBe('Should not reach here')
          expect((e as S3ServiceException).$metadata.httpStatusCode).toBe(403)
          expect((e as S3ServiceException).name).toBe('AccessDenied')
        } finally {
          sessionClient.destroy()
        }
      })
    })

    describe('S3 Presigned URL', () => {
      it('can call a simple method with presigned url', async () => {
        const bucket = await createBucket(client)
        const bucketVersioningCommand = new GetBucketVersioningCommand({
          Bucket: bucket,
        })
        const signedUrl = await getSignedUrl(client, bucketVersioningCommand, { expiresIn: 100 })
        const resp = await fetch(signedUrl)

        expect(resp.ok).toBeTruthy()
      })

      it('cannot request a presigned url if expired', async () => {
        const bucket = await createBucket(client)
        const bucketVersioningCommand = new GetBucketVersioningCommand({
          Bucket: bucket,
        })
        const signedUrl = await getSignedUrl(client, bucketVersioningCommand, { expiresIn: 1 })
        await wait(1500)
        const resp = await fetch(signedUrl)

        expect(resp.ok).toBeFalsy()
        expect(resp.status).toBe(400)
      })

      it('doesnt crash when invalid headers returned', async () => {
        const bucket = await createBucket(client)
        const key = 'test-1.jpg'
        await uploadFile(client, bucket, key, 2, {
          'invalid-header-r': Buffer.alloc(1024 * 9, 'a').toString(),
        })

        const headObj = new HeadObjectCommand({
          Bucket: bucket,
          Key: key,
        })

        const r = await client.send(headObj)

        expect(r.$metadata.httpStatusCode).toBe(200)
        expect(r.MissingMeta).toBe(1)
      })

      it('can upload with presigned URL', async () => {
        const bucket = await createBucket(client)
        const key = 'test-1.jpg'
        const body = Buffer.alloc(1024 * 2)

        const uploadUrl = await getSignedUrl(
          client,
          new PutObjectCommand({
            Bucket: bucket,
            Key: key,
            Body: body,
          }),
          { expiresIn: 100 }
        )

        const resp = await undiciFetch(uploadUrl, {
          method: 'PUT',
          body,
          headers: {
            'Content-Length': body.length.toString(),
          },
        })

        expect(resp.ok).toBeTruthy()
      })

      it.each(['alpha,beta', ''])('keeps presigned metadata value %j', async (value) => {
        const bucket = await createBucket(client)
        const key = 'test-meta.jpg'
        const body = Buffer.alloc(1024)
        onTestFinished(async () => {
          await client.send(new DeleteObjectCommand({ Bucket: bucket, Key: key }))
          await client.send(new DeleteBucketCommand({ Bucket: bucket }))
        })

        const uploadUrl = await getSignedUrl(
          client,
          new PutObjectCommand({ Bucket: bucket, Key: key, Body: body, Metadata: { foo: value } }),
          { expiresIn: 100 }
        )
        expect(new URL(uploadUrl).searchParams.get('x-amz-meta-foo')).toBe(value)

        const resp = await undiciFetch(uploadUrl, {
          method: 'PUT',
          body,
          headers: { 'Content-Length': body.length.toString() },
        })
        expect(resp.status).toBe(200)

        const head = await client.send(new HeadObjectCommand({ Bucket: bucket, Key: key }))
        expect(head.Metadata).toEqual({ foo: value })
      })

      it('rejects repeated presigned metadata query values before writing an object', async () => {
        const bucket = await createBucket(client)
        const key = 'test-meta-repeated.jpg'
        const body = Buffer.alloc(1024)
        onTestFinished(async () => {
          await client.send(new DeleteObjectCommand({ Bucket: bucket, Key: key }))
          await client.send(new DeleteBucketCommand({ Bucket: bucket }))
        })

        const uploadUrl = new URL(
          await getSignedUrl(
            client,
            new PutObjectCommand({
              Bucket: bucket,
              Key: key,
              Body: body,
              Metadata: { foo: 'alpha,beta' },
            }),
            { expiresIn: 100 }
          )
        )
        uploadUrl.searchParams.delete('x-amz-meta-foo')
        uploadUrl.searchParams.append('x-amz-meta-foo', 'alpha')
        uploadUrl.searchParams.append('x-amz-meta-foo', 'beta')

        const resp = await undiciFetch(uploadUrl, {
          method: 'PUT',
          body,
          headers: { 'Content-Length': body.length.toString() },
        })
        const error = await resp.text()
        expect(resp.status).toBe(400)
        expect(error).toContain('<Code>InvalidRequest</Code>')
        expect(error).toContain('single string value')
        await expect(
          client.send(new HeadObjectCommand({ Bucket: bucket, Key: key }))
        ).rejects.toMatchObject({ $metadata: { httpStatusCode: 404 } })
      })

      it('prefers presigned query metadata over a conflicting header', async () => {
        const bucket = await createBucket(client)
        const key = 'test-meta-conflict.jpg'
        const body = Buffer.alloc(1024)

        const uploadUrl = await getSignedUrl(
          client,
          new PutObjectCommand({ Bucket: bucket, Key: key, Body: body, Metadata: { foo: 'bar' } }),
          { expiresIn: 100 }
        )

        const resp = await undiciFetch(uploadUrl, {
          method: 'PUT',
          body,
          headers: { 'Content-Length': body.length.toString(), 'x-amz-meta-foo': 'baz' },
        })
        expect(resp.status).toBe(200)

        const head = await client.send(new HeadObjectCommand({ Bucket: bucket, Key: key }))
        expect(head.Metadata).toEqual({ foo: 'bar' })
      })

      it('routes a presigned copy url to CopyObject', async () => {
        const bucket = await createBucket(client)
        await uploadFile(client, bucket, 'source.jpg', 1)
        await uploadFile(client, bucket, 'dest.jpg', 2)

        const copyUrl = await getSignedUrl(
          client,
          new CopyObjectCommand({
            Bucket: bucket,
            Key: 'dest.jpg',
            CopySource: `${bucket}/source.jpg`,
            MetadataDirective: 'REPLACE',
            Metadata: { copied: 'yes' },
          }),
          { expiresIn: 100 }
        )
        expect(new URL(copyUrl).searchParams.get('x-amz-copy-source')).toBe(`${bucket}/source.jpg`)

        const resp = await undiciFetch(copyUrl, { method: 'PUT' })
        expect(resp.status).toBe(200)

        const head = await client.send(new HeadObjectCommand({ Bucket: bucket, Key: 'dest.jpg' }))
        expect(head.ContentLength).toBe(1024)
        expect(head.Metadata).toEqual({ copied: 'yes' })
      })

      it('rejects a presigned PutObject request whose hoisted x-amz-meta- query value was tampered with', async () => {
        const bucket = await createBucket(client)
        const key = 'test-meta-tamper.jpg'
        const body = Buffer.alloc(1024)

        const uploadUrl = await getSignedUrl(
          client,
          new PutObjectCommand({ Bucket: bucket, Key: key, Body: body, Metadata: { foo: 'bar' } }),
          { expiresIn: 100 }
        )
        const tamperedUrl = new URL(uploadUrl)
        expect(tamperedUrl.searchParams.get('x-amz-meta-foo')).toBe('bar')
        tamperedUrl.searchParams.set('x-amz-meta-foo', 'tampered')

        const resp = await undiciFetch(tamperedUrl, {
          method: 'PUT',
          body,
          headers: { 'Content-Length': body.length.toString() },
        })

        expect(resp.status).toBe(403)
        expect(await resp.text()).toContain('SignatureDoesNotMatch')
      })

      it('rejects a presigned PutObject request with an extra, unsigned x-amz-meta- query param appended after signing', async () => {
        const bucket = await createBucket(client)
        const key = 'test-meta-inject.jpg'
        const body = Buffer.alloc(1024)

        const uploadUrl = await getSignedUrl(
          client,
          new PutObjectCommand({ Bucket: bucket, Key: key, Body: body }),
          { expiresIn: 100 }
        )
        const tamperedUrl = new URL(uploadUrl)
        tamperedUrl.searchParams.set('x-amz-meta-injected', 'attacker-controlled')

        const resp = await undiciFetch(tamperedUrl, {
          method: 'PUT',
          body,
          headers: { 'Content-Length': body.length.toString() },
        })

        expect(resp.status).toBe(403)
        expect(await resp.text()).toContain('SignatureDoesNotMatch')
      })

      it('completes a multipart upload through presigned urls', async () => {
        const bucket = await createBucket(client)
        const key = 'presigned-mpu.jpg'
        const body = Buffer.alloc(1024, 'a')

        const createUrl = await getSignedUrl(
          client,
          new CreateMultipartUploadCommand({ Bucket: bucket, Key: key, Metadata: { foo: 'bar' } }),
          { expiresIn: 100 }
        )
        const createResp = await undiciFetch(createUrl, { method: 'POST' })
        expect(createResp.status).toBe(200)
        const uploadId = (await createResp.text()).match(/<UploadId>([^<]+)<\/UploadId>/)?.[1]
        expect(uploadId).toBeTruthy()

        const partUrl = await getSignedUrl(
          client,
          new UploadPartCommand({ Bucket: bucket, Key: key, UploadId: uploadId, PartNumber: 1 }),
          { expiresIn: 100 }
        )
        const partResp = await undiciFetch(partUrl, {
          method: 'PUT',
          body,
          headers: { 'Content-Length': body.length.toString() },
        })
        expect(partResp.status).toBe(200)

        const completeUrl = await getSignedUrl(
          client,
          new CompleteMultipartUploadCommand({ Bucket: bucket, Key: key, UploadId: uploadId }),
          { expiresIn: 100 }
        )
        const completeResp = await undiciFetch(completeUrl, {
          method: 'POST',
          headers: { 'Content-Type': 'application/xml' },
          body:
            '<CompleteMultipartUpload xmlns="http://s3.amazonaws.com/doc/2006-03-01/">' +
            `<Part><PartNumber>1</PartNumber><ETag>${partResp.headers.get('etag')}</ETag></Part>` +
            '</CompleteMultipartUpload>',
        })
        expect(completeResp.status).toBe(200)

        const head = await client.send(new HeadObjectCommand({ Bucket: bucket, Key: key }))
        expect(head.ContentLength).toBe(1024)
        expect(head.Metadata).toEqual({ foo: 'bar' })
      })

      it('can fetch an asset via presigned URL', async () => {
        const bucket = await createBucket(client)
        const key = 'test-1.jpg'

        await uploadFile(client, bucket, key, 2)

        const getUrl = await getSignedUrl(
          client,
          new GetObjectCommand({
            Bucket: bucket,
            Key: key,
          }),
          { expiresIn: 100 }
        )

        const resp = await fetch(getUrl)

        expect(resp.ok).toBeTruthy()
      })

      it('ignores an incidental non-SigV4 Authorization header on a presigned GET', async () => {
        // A presigned URL carries its signature in the query string, so an
        // unrelated Authorization header must not be parsed as an S3 signature
        // and must not override it.
        const bucket = await createBucket(client)
        const key = 'test-1.jpg'

        await uploadFile(client, bucket, key, 2)

        const getUrl = await getSignedUrl(
          client,
          new GetObjectCommand({
            Bucket: bucket,
            Key: key,
          }),
          { expiresIn: 100 }
        )

        const resp = await fetch(getUrl, {
          headers: {
            Authorization: 'Bearer not-a-sigv4-value',
          },
        })

        expect(resp.ok).toBeTruthy()
      })

      it('ignores an incidental non-SigV4 Authorization header on a presigned upload', async () => {
        const bucket = await createBucket(client)
        const key = 'test-1.jpg'
        const body = Buffer.alloc(1024 * 2)

        const uploadUrl = await getSignedUrl(
          client,
          new PutObjectCommand({
            Bucket: bucket,
            Key: key,
            Body: body,
          }),
          { expiresIn: 100 }
        )

        const resp = await undiciFetch(uploadUrl, {
          method: 'PUT',
          body,
          headers: {
            'Content-Length': body.length.toString(),
            Authorization: 'Bearer not-a-sigv4-value',
          },
        })

        expect(resp.ok).toBeTruthy()
      })

      it('rejects a non-SigV4 Authorization header when there is no query signature', async () => {
        // Counterpart to the presigned cases above: with no query-string
        // signature to fall through to, a non-SigV4 Authorization header must
        // be rejected rather than silently accepted.
        const bucket = await createBucket(client)

        const resp = await fetch(`${baseUrl}/s3/${bucket}/test-key`, {
          headers: {
            Authorization: 'Bearer not-a-sigv4-value',
          },
        })

        expect(resp.ok).toBeFalsy()
        expect(resp.status).toBe(403)
        expect(await resp.text()).toContain('AccessDenied')
      })

      it('rejects a presigned PUT carrying an unsigned x-amz-copy-source header', async () => {
        const srcBucket = await createBucket(client)
        const dstBucket = await createBucket(client)
        const secretKey = `secret-${randomUUID()}.txt`
        const targetKey = `target-${randomUUID()}.txt`

        await client.send(
          new PutObjectCommand({
            Bucket: srcBucket,
            Key: secretKey,
            Body: 'THIS-IS-THE-VICTIM-FILE',
          })
        )
        await client.send(
          new PutObjectCommand({
            Bucket: dstBucket,
            Key: targetKey,
            Body: 'PLACEHOLDER-ORIGINAL-CONTENT',
          })
        )

        const putUrl = await getSignedUrl(
          client,
          new PutObjectCommand({ Bucket: dstBucket, Key: targetKey }),
          { expiresIn: 100 }
        )

        const resp = await undiciFetch(putUrl, {
          method: 'PUT',
          headers: {
            'x-amz-copy-source': `${srcBucket}/${secretKey}`,
          },
        })

        expect(resp.status).toBe(403)
        expect(await resp.text()).toContain('AccessDenied')

        const unchanged = await client.send(
          new GetObjectCommand({ Bucket: dstBucket, Key: targetKey })
        )
        expect(await unchanged.Body?.transformToString()).toBe('PLACEHOLDER-ORIGINAL-CONTENT')
      })

      it('rejects a header-signed PUT carrying an unsigned x-amz-copy-source header', async () => {
        const srcBucket = await createBucket(client)
        const dstBucket = await createBucket(client)
        const secretKey = `secret-${randomUUID()}.txt`
        const targetKey = `target-${randomUUID()}.txt`

        await client.send(
          new PutObjectCommand({ Bucket: srcBucket, Key: secretKey, Body: 'victim-contents' })
        )

        const signedRequest = await createSignedS3Request({
          baseUrl,
          path: `/s3/${dstBucket}/${targetKey}`,
          method: 'PUT',
        })

        const resp = await fetch(signedRequest.requestUrl, {
          method: 'PUT',
          headers: {
            ...signedRequest.headers,
            'x-amz-copy-source': `${srcBucket}/${secretKey}`,
          },
        })

        expect(resp.status).toBe(403)
        expect(await resp.text()).toContain('AccessDenied')
      })

      it('rejects an UploadPart PUT carrying an unsigned x-amz-copy-source header', async () => {
        const srcBucket = await createBucket(client)
        const dstBucket = await createBucket(client)
        const secretKey = `secret-${randomUUID()}.txt`
        const targetKey = `target-${randomUUID()}.txt`

        await client.send(
          new PutObjectCommand({ Bucket: srcBucket, Key: secretKey, Body: 'victim-contents' })
        )

        const multipart = await client.send(
          new CreateMultipartUploadCommand({ Bucket: dstBucket, Key: targetKey })
        )
        onTestFinished(async () => {
          await client.send(
            new AbortMultipartUploadCommand({
              Bucket: dstBucket,
              Key: targetKey,
              UploadId: multipart.UploadId,
            })
          )
        })

        const signedRequest = await createSignedS3Request({
          baseUrl,
          path: `/s3/${dstBucket}/${targetKey}`,
          method: 'PUT',
          query: { partNumber: '1', uploadId: multipart.UploadId! },
        })

        const resp = await fetch(signedRequest.requestUrl, {
          method: 'PUT',
          headers: {
            ...signedRequest.headers,
            'x-amz-copy-source': `${srcBucket}/${secretKey}`,
          },
        })

        expect(resp.status).toBe(403)
        expect(await resp.text()).toContain('AccessDenied')
      })

      it('rejects a legitimately signed CopyObject request with an unsigned copy-source-if-none-match header', async () => {
        const bucket = await createBucket(client)
        const sourceKey = `source-${randomUUID()}.txt`
        const targetKey = `target-${randomUUID()}.txt`

        await client.send(
          new PutObjectCommand({ Bucket: bucket, Key: sourceKey, Body: 'source-contents' })
        )

        const signedRequest = await createSignedS3Request({
          baseUrl,
          path: `/s3/${bucket}/${targetKey}`,
          method: 'PUT',
          headers: {
            'x-amz-copy-source': `${bucket}/${sourceKey}`,
          },
        })

        const resp = await fetch(signedRequest.requestUrl, {
          method: 'PUT',
          headers: {
            ...signedRequest.headers,
            'x-amz-copy-source-if-none-match': '*',
          },
        })

        expect(resp.status).toBe(403)
        expect(await resp.text()).toContain('AccessDenied')
      })

      it('rejects a legitimately signed CopyObject request with an unsigned x-amz-metadata-directive header', async () => {
        const bucket = await createBucket(client)
        const sourceKey = `source-${randomUUID()}.txt`
        const targetKey = `target-${randomUUID()}.txt`

        await client.send(
          new PutObjectCommand({ Bucket: bucket, Key: sourceKey, Body: 'source-contents' })
        )

        const signedRequest = await createSignedS3Request({
          baseUrl,
          path: `/s3/${bucket}/${targetKey}`,
          method: 'PUT',
          headers: {
            'x-amz-copy-source': `${bucket}/${sourceKey}`,
          },
        })

        const resp = await fetch(signedRequest.requestUrl, {
          method: 'PUT',
          headers: {
            ...signedRequest.headers,
            'x-amz-metadata-directive': 'REPLACE',
          },
        })

        expect(resp.status).toBe(403)
        expect(await resp.text()).toContain('AccessDenied')
      })

      it('allows a legitimately signed REPLACE-directive CopyObject request with an unsigned content-type header', async () => {
        const bucket = await createBucket(client)
        const sourceKey = `source-${randomUUID()}.txt`
        const targetKey = `target-${randomUUID()}.txt`

        await client.send(
          new PutObjectCommand({
            Bucket: bucket,
            Key: sourceKey,
            Body: 'source-contents',
            ContentType: 'text/plain',
          })
        )

        const signedRequest = await createSignedS3Request({
          baseUrl,
          path: `/s3/${bucket}/${targetKey}`,
          method: 'PUT',
          headers: {
            'x-amz-copy-source': `${bucket}/${sourceKey}`,
            'x-amz-metadata-directive': 'REPLACE',
          },
        })

        const resp = await fetch(signedRequest.requestUrl, {
          method: 'PUT',
          headers: {
            ...signedRequest.headers,
            'content-type': 'text/html',
          },
        })

        expect(resp.status).toBe(200)
        const head = await client.send(new HeadObjectCommand({ Bucket: bucket, Key: targetKey }))
        expect(head.ContentType).toBe('text/html')
      })

      it('allows a legitimately signed default-directive (COPY) CopyObject request with an unsigned content-type header', async () => {
        const bucket = await createBucket(client)
        const sourceKey = `source-${randomUUID()}.txt`
        const targetKey = `target-${randomUUID()}.txt`

        await client.send(
          new PutObjectCommand({
            Bucket: bucket,
            Key: sourceKey,
            Body: 'source-contents',
            ContentType: 'text/plain',
          })
        )

        const signedRequest = await createSignedS3Request({
          baseUrl,
          path: `/s3/${bucket}/${targetKey}`,
          method: 'PUT',
          headers: {
            'x-amz-copy-source': `${bucket}/${sourceKey}`,
          },
        })

        const resp = await fetch(signedRequest.requestUrl, {
          method: 'PUT',
          headers: {
            ...signedRequest.headers,
            'content-type': 'text/html',
          },
        })

        expect(resp.status).toBe(200)
        const head = await client.send(new HeadObjectCommand({ Bucket: bucket, Key: targetKey }))
        expect(head.ContentType).toBe('text/plain')
      })

      it('rejects a legitimately signed REPLACE-directive CopyObject request with an unsigned x-amz-meta- header', async () => {
        const bucket = await createBucket(client)
        const sourceKey = `source-${randomUUID()}.txt`
        const targetKey = `target-${randomUUID()}.txt`

        await client.send(
          new PutObjectCommand({ Bucket: bucket, Key: sourceKey, Body: 'source-contents' })
        )

        const signedRequest = await createSignedS3Request({
          baseUrl,
          path: `/s3/${bucket}/${targetKey}`,
          method: 'PUT',
          headers: {
            'x-amz-copy-source': `${bucket}/${sourceKey}`,
            'x-amz-metadata-directive': 'REPLACE',
          },
        })

        const resp = await fetch(signedRequest.requestUrl, {
          method: 'PUT',
          headers: {
            ...signedRequest.headers,
            'x-amz-meta-injected': 'attacker-controlled',
          },
        })

        expect(resp.status).toBe(403)
        expect(await resp.text()).toContain('AccessDenied')
      })

      it('rejects a legitimately signed CreateBucket request with an unsigned x-amz-acl header', async () => {
        const bucket = `sbio-test-${randomUUID()}`

        const signedRequest = await createSignedS3Request({
          baseUrl,
          path: `/s3/${bucket}`,
          method: 'PUT',
        })

        const resp = await fetch(signedRequest.requestUrl, {
          method: 'PUT',
          headers: {
            ...signedRequest.headers,
            'x-amz-acl': 'public-read',
          },
        })

        expect(resp.status).toBe(403)
        expect(await resp.text()).toContain('AccessDenied')
      })

      it('allows a legitimately signed CreateBucket request with a signed x-amz-acl header', async () => {
        const bucket = `sbio-test-${randomUUID()}`

        const signedRequest = await createSignedS3Request({
          baseUrl,
          path: `/s3/${bucket}`,
          method: 'PUT',
          headers: {
            'x-amz-acl': 'public-read',
          },
        })

        const resp = await fetch(signedRequest.requestUrl, {
          method: 'PUT',
          headers: signedRequest.headers,
        })

        expect(resp.status).toBe(200)
      })

      it('rejects a legitimately signed UploadPartCopy request with an unsigned copy-source-range header', async () => {
        const bucket = await createBucket(client)
        const sourceKey = `source-${randomUUID()}.txt`
        const targetKey = `target-${randomUUID()}.txt`

        await client.send(
          new PutObjectCommand({ Bucket: bucket, Key: sourceKey, Body: '0123456789' })
        )

        const multipart = await client.send(
          new CreateMultipartUploadCommand({ Bucket: bucket, Key: targetKey })
        )
        onTestFinished(async () => {
          await client.send(
            new AbortMultipartUploadCommand({
              Bucket: bucket,
              Key: targetKey,
              UploadId: multipart.UploadId,
            })
          )
        })

        const signedRequest = await createSignedS3Request({
          baseUrl,
          path: `/s3/${bucket}/${targetKey}`,
          method: 'PUT',
          query: { partNumber: '1', uploadId: multipart.UploadId! },
          headers: {
            'x-amz-copy-source': `${bucket}/${sourceKey}`,
          },
        })

        const resp = await fetch(signedRequest.requestUrl, {
          method: 'PUT',
          headers: {
            ...signedRequest.headers,
            'x-amz-copy-source-range': 'bytes=0-3',
          },
        })

        expect(resp.status).toBe(403)
        expect(await resp.text()).toContain('AccessDenied')
      })

      it('allows an UploadPartCopy request carrying an unsigned content-type header', async () => {
        const bucket = await createBucket(client)
        const sourceKey = `source-${randomUUID()}.txt`
        const targetKey = `target-${randomUUID()}.txt`

        await client.send(
          new PutObjectCommand({ Bucket: bucket, Key: sourceKey, Body: '0123456789' })
        )

        const multipart = await client.send(
          new CreateMultipartUploadCommand({ Bucket: bucket, Key: targetKey })
        )
        onTestFinished(async () => {
          await client.send(
            new AbortMultipartUploadCommand({
              Bucket: bucket,
              Key: targetKey,
              UploadId: multipart.UploadId,
            })
          )
        })

        const signedRequest = await createSignedS3Request({
          baseUrl,
          path: `/s3/${bucket}/${targetKey}`,
          method: 'PUT',
          query: { partNumber: '1', uploadId: multipart.UploadId! },
          headers: {
            'x-amz-copy-source': `${bucket}/${sourceKey}`,
          },
        })

        const resp = await fetch(signedRequest.requestUrl, {
          method: 'PUT',
          headers: {
            ...signedRequest.headers,
            'content-type': 'text/html',
          },
        })

        expect(resp.status).toBe(200)
      })

      it('rejects a header-signed PutObject request carrying an unsigned x-amz-meta- header', async () => {
        const bucket = await createBucket(client)
        const key = `target-${randomUUID()}.txt`
        const body = 'hello-world'

        const signedRequest = await createSignedS3Request({
          baseUrl,
          path: `/s3/${bucket}/${key}`,
          method: 'PUT',
          body,
          includeContentLength: true,
        })

        const resp = await undiciFetch(signedRequest.requestUrl, {
          method: 'PUT',
          headers: {
            ...signedRequest.headers,
            'x-amz-meta-injected': 'attacker-controlled',
          },
          body,
        })

        expect(resp.status).toBe(403)
        expect(await resp.text()).toContain('AccessDenied')
        await expect(
          client.send(new HeadObjectCommand({ Bucket: bucket, Key: key }))
        ).rejects.toThrow()
      })

      it('rejects a header-signed CreateMultipartUpload request carrying an unsigned x-amz-meta- header', async () => {
        const bucket = await createBucket(client)
        const key = `target-${randomUUID()}.txt`

        const signedRequest = await createSignedS3Request({
          baseUrl,
          path: `/s3/${bucket}/${key}`,
          method: 'POST',
          query: { uploads: '' },
          body: '',
          includeContentLength: true,
        })

        const resp = await undiciFetch(signedRequest.requestUrl, {
          method: 'POST',
          headers: {
            ...signedRequest.headers,
            'x-amz-meta-injected': 'attacker-controlled',
          },
          body: '',
        })

        expect(resp.status).toBe(403)
        expect(await resp.text()).toContain('AccessDenied')
      })

      it('allows a header-signed PutObject request carrying an unsigned content-type header', async () => {
        // Real clients (e.g. the unmaintained aws-sdk-js v2) never sign
        // content-type on uploads; requiring it would break otherwise-legitimate uploads.
        const bucket = await createBucket(client)
        const key = `target-${randomUUID()}.txt`
        const body = 'hello-world'

        const signedRequest = await createSignedS3Request({
          baseUrl,
          path: `/s3/${bucket}/${key}`,
          method: 'PUT',
          body,
          includeContentLength: true,
        })

        const resp = await undiciFetch(signedRequest.requestUrl, {
          method: 'PUT',
          headers: {
            ...signedRequest.headers,
            'content-type': 'text/html',
          },
          body,
        })

        expect(resp.status).toBe(200)
        const head = await client.send(new HeadObjectCommand({ Bucket: bucket, Key: key }))
        expect(head.ContentType).toBe('text/html')
      })

      it('allows a header-signed PutObject request carrying an unsigned content-encoding header', async () => {
        const bucket = await createBucket(client)
        const key = `target-${randomUUID()}.txt`
        const body = 'hello-world'

        const signedRequest = await createSignedS3Request({
          baseUrl,
          path: `/s3/${bucket}/${key}`,
          method: 'PUT',
          body,
          includeContentLength: true,
        })

        const resp = await undiciFetch(signedRequest.requestUrl, {
          method: 'PUT',
          headers: {
            ...signedRequest.headers,
            'content-encoding': 'gzip, aws-chunked',
          },
          body,
        })

        expect(resp.status).toBe(200)
        const head = await client.send(new HeadObjectCommand({ Bucket: bucket, Key: key }))
        expect(head.ContentEncoding).toBe('gzip')
      })

      it('allows a presigned PutObject upload carrying a content-type that was never signed', async () => {
        const bucket = await createBucket(client)
        const key = `target-${randomUUID()}.png`
        const body = 'fake-png-bytes'

        const uploadUrl = await getSignedUrl(
          client,
          new PutObjectCommand({ Bucket: bucket, Key: key }),
          { expiresIn: 100 }
        )

        const resp = await undiciFetch(uploadUrl, {
          method: 'PUT',
          headers: { 'content-type': 'image/png' },
          body,
        })

        expect(resp.status).toBe(200)
        const head = await client.send(new HeadObjectCommand({ Bucket: bucket, Key: key }))
        expect(head.ContentType).toBe('image/png')
      })

      it('allows a header-signed CreateMultipartUpload request carrying an unsigned content-type header', async () => {
        const bucket = await createBucket(client)
        const key = `target-${randomUUID()}.txt`

        const signedRequest = await createSignedS3Request({
          baseUrl,
          path: `/s3/${bucket}/${key}`,
          method: 'POST',
          query: { uploads: '' },
          body: '',
          includeContentLength: true,
        })

        const resp = await undiciFetch(signedRequest.requestUrl, {
          method: 'POST',
          headers: {
            ...signedRequest.headers,
            'content-type': 'application/json',
          },
          body: '',
        })

        expect(resp.status).toBe(200)
      })

      it('allows a header-signed CreateMultipartUpload request carrying an unsigned content-encoding header', async () => {
        const bucket = await createBucket(client)
        const key = `target-${randomUUID()}.txt`

        const signedRequest = await createSignedS3Request({
          baseUrl,
          path: `/s3/${bucket}/${key}`,
          method: 'POST',
          query: { uploads: '' },
          body: '',
          includeContentLength: true,
        })

        const resp = await undiciFetch(signedRequest.requestUrl, {
          method: 'POST',
          headers: {
            ...signedRequest.headers,
            'content-encoding': 'gzip, aws-chunked',
          },
          body: '',
        })

        expect(resp.status).toBe(200)
      })

      it('rejects a header-signed UploadPart request carrying an unsigned x-amz-decoded-content-length header', async () => {
        const bucket = await createBucket(client)
        const key = `target-${randomUUID()}.txt`

        const multipart = await client.send(
          new CreateMultipartUploadCommand({ Bucket: bucket, Key: key })
        )
        onTestFinished(async () => {
          await client.send(
            new AbortMultipartUploadCommand({
              Bucket: bucket,
              Key: key,
              UploadId: multipart.UploadId,
            })
          )
        })

        const body = 'part-body'
        const signedRequest = await createSignedS3Request({
          baseUrl,
          path: `/s3/${bucket}/${key}`,
          method: 'PUT',
          query: { partNumber: '1', uploadId: multipart.UploadId! },
          body,
          includeContentLength: true,
        })

        const resp = await undiciFetch(signedRequest.requestUrl, {
          method: 'PUT',
          headers: {
            ...signedRequest.headers,
            'x-amz-decoded-content-length': '999999',
          },
          body,
        })

        expect(resp.status).toBe(403)
        expect(await resp.text()).toContain('AccessDenied')
      })

      it('supports response-content-disposition override', async () => {
        const bucket = await createBucket(client)
        const key = 'test-disposition.jpg'

        await uploadFile(client, bucket, key, 2)

        const response = await client.send(
          new GetObjectCommand({
            Bucket: bucket,
            Key: key,
            ResponseContentDisposition: 'attachment; filename="custom-name.txt"',
          })
        )

        expect(response.ContentDisposition).toBe('attachment; filename="custom-name.txt"')
      })

      it('supports response-content-disposition override via presigned URL', async () => {
        const bucket = await createBucket(client)
        const key = 'test-presigned-disposition.jpg'

        await uploadFile(client, bucket, key, 2)

        const getUrl = await getSignedUrl(
          client,
          new GetObjectCommand({
            Bucket: bucket,
            Key: key,
            ResponseContentDisposition: 'attachment; filename="presigned.pdf"',
          }),
          { expiresIn: 100 }
        )

        const resp = await fetch(getUrl)

        expect(resp.ok).toBeTruthy()
        expect(resp.headers.get('content-disposition')).toBe('attachment; filename="presigned.pdf"')
      })

      it('supports response-content-type override', async () => {
        const bucket = await createBucket(client)
        const key = 'test-content-type.jpg'

        await uploadFile(client, bucket, key, 2)

        const response = await client.send(
          new GetObjectCommand({
            Bucket: bucket,
            Key: key,
            ResponseContentType: 'text/plain',
          })
        )

        expect(response.ContentType).toBe('text/plain')
      })

      it('supports response-cache-control override', async () => {
        const bucket = await createBucket(client)
        const key = 'test-cache-control.jpg'

        await uploadFile(client, bucket, key, 2)

        const response = await client.send(
          new GetObjectCommand({
            Bucket: bucket,
            Key: key,
            ResponseCacheControl: 'no-cache, no-store',
          })
        )

        expect(response.CacheControl).toBe('no-cache, no-store')
      })

      it('supports multiple response overrides simultaneously', async () => {
        const bucket = await createBucket(client)
        const key = 'test-multiple-overrides.jpg'

        await uploadFile(client, bucket, key, 2)

        const response = await client.send(
          new GetObjectCommand({
            Bucket: bucket,
            Key: key,
            ResponseContentDisposition: 'inline; filename="test.txt"',
            ResponseContentType: 'application/octet-stream',
            ResponseCacheControl: 'max-age=0',
            ResponseContentLanguage: 'en-US',
            ResponseContentEncoding: 'gzip',
          })
        )

        expect(response.ContentDisposition).toBe('inline; filename="test.txt"')
        expect(response.ContentType).toBe('application/octet-stream')
        expect(response.CacheControl).toBe('max-age=0')
        expect(response.ContentLanguage).toBe('en-US')
        expect(response.ContentEncoding).toBe('gzip')
      })

      it('supports response-expires override', async () => {
        const bucket = await createBucket(client)
        const key = 'test-expires.jpg'

        await uploadFile(client, bucket, key, 2)

        const expiresDate = new Date('2030-01-01T00:00:00Z')

        const response = await client.send(
          new GetObjectCommand({
            Bucket: bucket,
            Key: key,
            ResponseExpires: expiresDate,
          })
        )

        expect(response.ExpiresString).toEqual(expiresDate.toUTCString())
      })

      it('supports response overrides on HeadObject', async () => {
        const bucket = await createBucket(client)
        const key = 'test-head-overrides.jpg'
        const expires = new Date('2030-01-01T00:00:00Z')

        await uploadFile(client, bucket, key, 2)

        const stored = await client.send(new HeadObjectCommand({ Bucket: bucket, Key: key }))
        const overridden = await client.send(
          new HeadObjectCommand({
            Bucket: bucket,
            Key: key,
            ResponseContentDisposition: 'inline; filename="test.txt"',
            ResponseContentType: 'application/octet-stream',
            ResponseCacheControl: 'max-age=0',
            ResponseContentLanguage: 'en-US',
            ResponseContentEncoding: 'gzip',
            ResponseExpires: expires,
          })
        )

        expect(stored.ContentType).toBe('image/jpg')
        expect(overridden.ContentDisposition).toBe('inline; filename="test.txt"')
        expect(overridden.ContentType).toBe('application/octet-stream')
        expect(overridden.CacheControl).toBe('max-age=0')
        expect(overridden.ContentLanguage).toBe('en-US')
        expect(overridden.ContentEncoding).toBe('gzip')
        expect(overridden.ExpiresString).toBe(expires.toUTCString())
        expect(overridden.ContentLength).toBe(stored.ContentLength)
        expect(overridden.ETag).toBe(stored.ETag)
      })

      it('supports response overrides on a presigned HeadObject', async () => {
        const bucket = await createBucket(client)
        const key = 'test-presigned-head-overrides.jpg'

        await uploadFile(client, bucket, key, 2)

        const headUrl = await getSignedUrl(
          client,
          new HeadObjectCommand({
            Bucket: bucket,
            Key: key,
            ResponseContentDisposition: 'attachment; filename="presigned.pdf"',
            ResponseContentType: 'application/pdf',
          }),
          { expiresIn: 100 }
        )

        const resp = await fetch(headUrl, { method: 'HEAD' })

        expect(resp.status).toBe(200)
        expect(resp.headers.get('content-disposition')).toBe('attachment; filename="presigned.pdf"')
        expect(resp.headers.get('content-type')).toBe('application/pdf')
      })

      it('rejects an invalid response-expires on HeadObject', async () => {
        const bucket = await createBucket(client)
        const key = 'test-head-expires-reject.jpg'

        await uploadFile(client, bucket, key, 2)

        // The SDK only accepts a Date, so set the raw query value before signing
        const command = new HeadObjectCommand({ Bucket: bucket, Key: key })
        command.middlewareStack.add(
          (next) => (args) => {
            const request = args.request as { query: Record<string, string> }
            request.query['response-expires'] = 'not-a-date'
            return next(args)
          },
          { step: 'build' }
        )
        const headUrl = await getSignedUrl(client, command, { expiresIn: 100 })
        const resp = await fetch(headUrl, { method: 'HEAD' })

        expect(resp.status).toBe(400)
      })

      it('rejects response-content-disposition with invalid characters', async () => {
        const bucket = await createBucket(client)
        const key = 'test-disposition-reject.jpg'

        await uploadFile(client, bucket, key, 2)

        const response = await client.send(
          new GetObjectCommand({
            Bucket: bucket,
            Key: key,
            ResponseContentDisposition: 'attachment; filename="test\n\r\0.txt"',
          })
        )
        // invalid content-disposition header removed
        expect(response.ContentDisposition).toBeUndefined()
      })

      it('rejects response-content-type with invalid characters', async () => {
        const bucket = await createBucket(client)
        const key = 'test-content-type-reject.jpg'

        await uploadFile(client, bucket, key, 2)

        const response = await client.send(
          new GetObjectCommand({
            Bucket: bucket,
            Key: key,
            ResponseContentType: 'text/html\nX-Evil: injection\r\0',
          })
        )
        // invalid content-type header rejected, default used
        expect(response.ContentType).toBe('image/jpg')
      })

      it('rejects response-cache-control with invalid characters', async () => {
        const bucket = await createBucket(client)
        const key = 'test-cache-control-reject.jpg'

        await uploadFile(client, bucket, key, 2)

        const response = await client.send(
          new GetObjectCommand({
            Bucket: bucket,
            Key: key,
            ResponseCacheControl: 'no-cache\nX-Evil: header\r\0',
          })
        )
        // invalid cache-control header rejected, default used
        expect(response.CacheControl).toBe('no-cache')
      })

      it('rejects response-content-encoding with invalid characters', async () => {
        const bucket = await createBucket(client)
        const key = 'test-content-encoding-reject.jpg'

        await uploadFile(client, bucket, key, 2)

        const response = await client.send(
          new GetObjectCommand({
            Bucket: bucket,
            Key: key,
            ResponseContentEncoding: 'gzip\nX-Evil: header\r\0',
          })
        )
        // invalid content-encoding header removed
        expect(response.ContentEncoding).toBeUndefined()
      })

      it('rejects response-content-language with invalid characters', async () => {
        const bucket = await createBucket(client)
        const key = 'test-content-language-reject.jpg'

        await uploadFile(client, bucket, key, 2)

        const response = await client.send(
          new GetObjectCommand({
            Bucket: bucket,
            Key: key,
            ResponseContentLanguage: 'en-US\nX-Evil: header\r\0',
          })
        )
        // invalid content-language header removed
        expect(response.ContentLanguage).toBeUndefined()
      })
    })
  })
})

describe('Migration compatibility', () => {
  describe('integration', () => {
    const { tenantId } = getConfig()
    let connection: TenantConnection
    let bucketId: string

    beforeAll(async () => {
      const adminUser = await getServiceKeyUser(tenantId)
      connection = await getPostgresConnection({
        tenantId,
        user: adminUser,
        superUser: adminUser,
        host: 'localhost',
      })

      bucketId = randomUUID()
      const db = new StoragePgDB(connection, { tenantId, host: 'localhost' })
      await db.createBucket({ id: bucketId, name: `migration-test-${bucketId}`, public: false })
    })

    afterAll(async () => {
      const db = new StoragePgDB(connection, { tenantId, host: 'localhost' })
      await db.deleteBucket(bucketId)
      connection.dispose()
    })

    const makeDB = (latestMigration?: keyof typeof DBMigration) =>
      new StoragePgDB(connection, { tenantId, host: 'localhost', latestMigration })

    describe('createMultipartUpload', () => {
      it('does not store metadata when latestMigration is before s3-multipart-uploads-metadata', async () => {
        const db = makeDB('fix-optimized-search-function') // migration 56
        const uploadId = randomUUID()
        try {
          const result = await db.createMultipartUpload(
            uploadId,
            bucketId,
            'test-pre-migration.txt',
            randomUUID(),
            'sig',
            undefined,
            undefined,
            {
              cacheControl: 'no-cache',
              contentLength: 0,
              size: 0,
              mimetype: 'text/plain',
              eTag: 'abc',
            }
          )
          expect(result.metadata).toBeNull()
        } finally {
          await makeDB().deleteMultipartUpload(uploadId)
        }
      })

      it('stores metadata when latestMigration is s3-multipart-uploads-metadata', async () => {
        const db = makeDB('s3-multipart-uploads-metadata') // migration 57
        const uploadId = randomUUID()
        const metadata = {
          cacheControl: 'no-cache',
          contentLength: 0,
          size: 0,
          mimetype: 'text/plain',
          eTag: 'abc',
        }
        try {
          const result = await db.createMultipartUpload(
            uploadId,
            bucketId,
            'test-post-migration.txt',
            randomUUID(),
            'sig',
            undefined,
            undefined,
            metadata
          )
          expect(result.metadata).toEqual(metadata)
        } finally {
          await makeDB().deleteMultipartUpload(uploadId)
        }
      })
    })

    describe('findMultipartUpload', () => {
      let uploadId: string

      beforeAll(async () => {
        uploadId = randomUUID()
        const db = makeDB('s3-multipart-uploads-metadata')
        await db.createMultipartUpload(
          uploadId,
          bucketId,
          'test-find.txt',
          randomUUID(),
          'sig',
          undefined,
          undefined,
          {
            cacheControl: 'no-cache',
            contentLength: 0,
            size: 0,
            mimetype: 'text/plain',
            eTag: 'abc',
          }
        )
      })

      afterAll(async () => {
        await makeDB().deleteMultipartUpload(uploadId)
      })

      it('excludes metadata from result when latestMigration is before s3-multipart-uploads-metadata', async () => {
        const db = makeDB('fix-optimized-search-function') // migration 56
        const result = await db.findMultipartUpload(uploadId, 'id,version,metadata')
        expect(result).not.toHaveProperty('metadata')
      })

      it('includes metadata in result when latestMigration is s3-multipart-uploads-metadata', async () => {
        const db = makeDB('s3-multipart-uploads-metadata') // migration 57
        const result = await db.findMultipartUpload(uploadId, 'id,version,metadata')
        expect(result).toHaveProperty('metadata')
      })
    })
  })
})
