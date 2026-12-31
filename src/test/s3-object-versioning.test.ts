import {
  CompleteMultipartUploadCommand,
  CopyObjectCommand,
  CreateBucketCommand,
  CreateMultipartUploadCommand,
  GetBucketVersioningCommand,
  GetObjectAttributesCommand,
  PutBucketVersioningCommand,
  PutObjectCommand,
  S3Client,
  S3ServiceException,
  UploadPartCommand,
} from '@aws-sdk/client-s3'
import { createPresignedPost } from '@aws-sdk/s3-presigned-post'
import { getSignedUrl } from '@aws-sdk/s3-request-presigner'
import { HttpRequest } from '@smithy/protocol-http'
import { isUuid } from '@storage/limits'
import { randomUUID } from 'crypto'
import { FastifyInstance } from 'fastify'
import app from '../app'
import { getConfig, mergeConfig } from '../config'

const { s3ProtocolAccessKeySecret, s3ProtocolAccessKeyId, storageS3Region } = getConfig()

describe('S3 object versioning', () => {
  let testApp: FastifyInstance
  let client: S3Client

  beforeAll(async () => {
    testApp = app()
    const listener = await testApp.listen()
    client = new S3Client({
      endpoint: `${listener.replace('[::1]', 'localhost')}/s3`,
      forcePathStyle: true,
      region: storageS3Region,
      credentials: {
        accessKeyId: s3ProtocolAccessKeyId!,
        secretAccessKey: s3ProtocolAccessKeySecret!,
      },
    })
  })

  beforeEach(() => {
    mergeConfig({ storageVersioningEnabled: true })
  })

  afterEach(() => {
    getConfig({ reload: true })
  })

  afterAll(async () => {
    client.destroy()
    await testApp.close()
  })

  async function createBucket(versioning?: 'Enabled' | 'Suspended') {
    const bucket = `versioning-${randomUUID()}`
    await client.send(new CreateBucketCommand({ Bucket: bucket }))
    if (versioning) {
      await client.send(
        new PutBucketVersioningCommand({
          Bucket: bucket,
          VersioningConfiguration: { Status: versioning },
        })
      )
    }
    return bucket
  }

  /** Sends a presigned request so the raw status, headers and body can be asserted. */
  async function raw(signedUrl: Promise<string>, method = 'GET') {
    const response = await fetch(await signedUrl, {
      method,
      headers: { accept: 'application/xml' },
    })
    return {
      status: response.status,
      headers: response.headers,
      body: (await response.text()).replace(/^<\?xml[^>]*\?>/, ''),
    }
  }

  async function sendError(request: Promise<unknown>) {
    return request.then(
      () => {
        throw new Error('expected the request to fail')
      },
      (e: S3ServiceException) => e
    )
  }

  describe('bucket versioning configuration', () => {
    it('reports a never-configured bucket as an empty configuration', async () => {
      const bucket = await createBucket()

      const response = await client.send(new GetBucketVersioningCommand({ Bucket: bucket }))
      expect(response.Status).toBeUndefined()
      expect(response.MFADelete).toBeUndefined()

      const rawResponse = await raw(
        getSignedUrl(client, new GetBucketVersioningCommand({ Bucket: bucket }), { expiresIn: 60 })
      )
      expect(rawResponse.body).toBe(
        '<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"/>'
      )
    })

    it('enables and suspends versioning through PutBucketVersioning', async () => {
      const bucket = await createBucket('Enabled')
      expect((await client.send(new GetBucketVersioningCommand({ Bucket: bucket }))).Status).toBe(
        'Enabled'
      )

      await client.send(
        new PutBucketVersioningCommand({
          Bucket: bucket,
          VersioningConfiguration: { Status: 'Suspended' },
        })
      )
      expect((await client.send(new GetBucketVersioningCommand({ Bucket: bucket }))).Status).toBe(
        'Suspended'
      )
    })

    it('rejects an unknown versioning status as MalformedXML', async () => {
      const bucket = await createBucket()

      const error = await sendError(
        client.send(
          new PutBucketVersioningCommand({
            Bucket: bucket,
            VersioningConfiguration: { Status: 'Disabled' as 'Enabled' },
          })
        )
      )
      expect(error.name).toBe('MalformedXML')
      expect(error.$metadata.httpStatusCode).toBe(400)
    })

    /**
     * Sends PutBucketVersioning with a hand-written body. The body is swapped
     * in before the SDK computes the checksum and signs the request.
     */
    async function putVersioningXml(bucket: string, body: string) {
      const command = new PutBucketVersioningCommand({
        Bucket: bucket,
        VersioningConfiguration: { Status: 'Enabled' },
      })
      command.middlewareStack.add(
        (next) => (args) => {
          if (HttpRequest.isInstance(args.request)) {
            args.request.body = body
          }
          return next(args)
        },
        { step: 'build', priority: 'high' }
      )
      return client.send(command)
    }

    const NS = 'xmlns="http://s3.amazonaws.com/doc/2006-03-01/"'

    it.each([
      ['text content', `<VersioningConfiguration ${NS}>garbage</VersioningConfiguration>`],
      ['an unknown element', `<VersioningConfiguration ${NS}><Foo/></VersioningConfiguration>`],
      [
        'an unknown element beside Status',
        `<VersioningConfiguration ${NS}><Status>Enabled</Status><Foo/></VersioningConfiguration>`,
      ],
      [
        'a Status padded with whitespace',
        `<VersioningConfiguration ${NS}><Status> Enabled </Status></VersioningConfiguration>`,
      ],
      [
        'an invalid MfaDelete',
        `<VersioningConfiguration ${NS}><Status>Enabled</Status><MfaDelete>garbage</MfaDelete></VersioningConfiguration>`,
      ],
      [
        'an invalid MfaDelete and no Status',
        `<VersioningConfiguration ${NS}><MfaDelete>garbage</MfaDelete></VersioningConfiguration>`,
      ],
    ])('rejects a configuration with %s as MalformedXML', async (_, xml) => {
      const bucket = await createBucket()

      const error = await sendError(putVersioningXml(bucket, xml))
      expect(error.name).toBe('MalformedXML')
      expect(error.$metadata.httpStatusCode).toBe(400)
      expect((await client.send(new GetBucketVersioningCommand({ Bucket: bucket }))).Status).toBe(
        undefined
      )
    })

    it.each([
      ['an empty configuration', `<VersioningConfiguration ${NS}/>`],
      ['an empty configuration without a namespace', '<VersioningConfiguration/>'],
      ['only whitespace', `<VersioningConfiguration ${NS}>\n  </VersioningConfiguration>`],
      [
        'only MfaDelete',
        `<VersioningConfiguration ${NS}><MfaDelete>Disabled</MfaDelete></VersioningConfiguration>`,
      ],
    ])('rejects %s as missing its Status', async (_, xml) => {
      const bucket = await createBucket()

      const error = await sendError(putVersioningXml(bucket, xml))
      expect(error.name).toBe('IllegalVersioningConfigurationException')
      expect(error.message).toBe('The Versioning element must be specified')
      expect(error.$metadata.httpStatusCode).toBe(400)
    })

    it('accepts MfaDelete Disabled beside a Status', async () => {
      const bucket = await createBucket()

      await putVersioningXml(
        bucket,
        `<VersioningConfiguration ${NS}><Status>Enabled</Status><MfaDelete>Disabled</MfaDelete></VersioningConfiguration>`
      )
      expect((await client.send(new GetBucketVersioningCommand({ Bucket: bucket }))).Status).toBe(
        'Enabled'
      )
    })

    it('accepts a configuration with whitespace between its elements', async () => {
      const bucket = await createBucket()

      await putVersioningXml(
        bucket,
        `<VersioningConfiguration ${NS}>\n  <Status>Enabled</Status>\n</VersioningConfiguration>`
      )
      expect((await client.send(new GetBucketVersioningCommand({ Bucket: bucket }))).Status).toBe(
        'Enabled'
      )
    })
  })

  describe('version ids on writes', () => {
    const STATUSES = ['Disabled', 'Enabled', 'Suspended'] as const
    type Status = (typeof STATUSES)[number]

    async function bucketWithStatus(status: Status) {
      if (status === 'Disabled') {
        return createBucket()
      }
      // A bucket can only be suspended after versioning was enabled.
      const bucket = await createBucket('Enabled')
      if (status === 'Suspended') {
        await client.send(
          new PutBucketVersioningCommand({
            Bucket: bucket,
            VersioningConfiguration: { Status: 'Suspended' },
          })
        )
      }
      return bucket
    }

    async function put(bucket: string, key: string) {
      const response = await client.send(
        new PutObjectCommand({ Bucket: bucket, Key: key, Body: 'body' })
      )
      return response.VersionId
    }

    async function completeMultipart(bucket: string, key: string) {
      const { UploadId } = await client.send(
        new CreateMultipartUploadCommand({ Bucket: bucket, Key: key })
      )
      const part = await client.send(
        new UploadPartCommand({
          Bucket: bucket,
          Key: key,
          UploadId,
          PartNumber: 1,
          Body: Buffer.from('part-1'),
        })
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

    async function copy(bucket: string, key: string, sourceBucket = bucket) {
      await client.send(
        new PutObjectCommand({ Bucket: sourceBucket, Key: 'source.txt', Body: 'src' })
      )
      const response = await client.send(
        new CopyObjectCommand({
          Bucket: bucket,
          Key: key,
          CopySource: `${sourceBucket}/source.txt`,
        })
      )
      return response.VersionId
    }

    async function postObject(bucket: string, key: string) {
      const post = await createPresignedPost(client, { Bucket: bucket, Key: key, Expires: 60 })
      const form = new FormData()
      for (const field of Object.keys(post.fields)) {
        form.set(field, post.fields[field])
      }
      form.set('file', new Blob(['body']), key)
      const response = await fetch(post.url, { method: 'POST', body: form })
      expect(response.status).toBe(204)
      return response.headers.get('x-amz-version-id') ?? undefined
    }

    async function currentVersionId(bucket: string, key: string) {
      const response = await client.send(
        new GetObjectAttributesCommand({ Bucket: bucket, Key: key, ObjectAttributes: ['ETag'] })
      )
      return response.VersionId
    }

    const writes = [
      ['PutObject', put],
      ['CompleteMultipartUpload', completeMultipart],
      ['CopyObject', copy],
      ['POST object', postObject],
    ] as const

    it.each(writes)('%s returns the id of the version it created', async (_, write) => {
      const bucket = await createBucket('Enabled')

      const first = await write(bucket, 'obj.txt')
      const second = await write(bucket, 'obj.txt')

      expect(isUuid(first ?? '')).toBe(true)
      expect(isUuid(second ?? '')).toBe(true)
      expect(second).not.toBe(first)
      expect(await currentVersionId(bucket, 'obj.txt')).toBe(second)
    })

    it.each(writes)(
      '%s on the null version returns no version id, except CopyObject into a suspended bucket',
      async (_, write) => {
        const neverVersioned = await bucketWithStatus('Disabled')
        const suspended = await bucketWithStatus('Suspended')

        // The second write overwrites the null version in place.
        for (let i = 0; i < 2; i++) {
          expect(await write(neverVersioned, 'obj.txt')).toBeUndefined()
          // S3 names the null version only on CopyObject into a suspended bucket.
          expect(await write(suspended, 'obj.txt')).toBe(write === copy ? 'null' : undefined)
        }
      }
    )

    it.each(STATUSES.flatMap((source) => STATUSES.map((destination) => [source, destination])))(
      'CopyObject from a bucket with versioning %s into one with %s returns the destination version',
      async (sourceStatus, destinationStatus) => {
        const source = await bucketWithStatus(sourceStatus)
        const destination = await bucketWithStatus(destinationStatus)

        const versionId = await copy(destination, 'obj.txt', source)

        if (destinationStatus === 'Enabled') {
          expect(isUuid(versionId ?? '')).toBe(true)
          expect(await currentVersionId(destination, 'obj.txt')).toBe(versionId)
        } else {
          expect(versionId).toBe(destinationStatus === 'Suspended' ? 'null' : undefined)
        }
      }
    )
  })
})
