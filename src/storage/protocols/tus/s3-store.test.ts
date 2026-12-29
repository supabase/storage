import fs from 'node:fs'
import { createServer, type Server } from 'node:http'
import type { AddressInfo } from 'node:net'
import { Readable } from 'node:stream'
import { HttpResponse } from '@smithy/protocol-http'
import { Upload } from '@tus/server'
import { S3Store } from './s3-store'

class TestS3Store extends S3Store {
  private readonly uploadMetadata = {
    file: new Upload({ id: 'upload-id', size: 32 * 1024 * 1024, offset: 0 }),
    'upload-id': 'multipart-id',
    'tus-version': '1.0.0',
  }

  getClient() {
    return this.client
  }

  getCache() {
    return this.cache
  }

  uploadPartsForTest(body: Buffer) {
    return this.uploadParts(this.uploadMetadata, Readable.from([body]), 1, 0)
  }

  uploadBufferForTest(body: Buffer) {
    return this.uploadPart(this.uploadMetadata, body, 1)
  }
}

function createStore(
  handle: (request: unknown, options?: unknown) => Promise<{ response: HttpResponse }>,
  maxAttempts = 1
) {
  return new TestS3Store({
    expirationPeriodInMilliseconds: 60_000,
    s3ClientConfig: {
      bucket: 'test-bucket',
      region: 'us-east-1',
      endpoint: 'http://127.0.0.1:9000',
      credentials: {
        accessKeyId: 'test',
        secretAccessKey: 'test',
      },
      maxAttempts,
      requestHandler: { handle },
    },
  })
}

describe('S3Store', () => {
  test('termination aborts the upload and removes the incomplete part and metadata', async () => {
    const store = createStore(vi.fn())
    const client = store.getClient()
    vi.spyOn(client, 'getObject').mockResolvedValue({
      Metadata: { 'upload-id': 'multipart-id', 'tus-version': '1.0.0' },
      Body: { transformToString: async () => JSON.stringify({ size: 10, offset: 0 }) },
      $metadata: {},
    } as never)
    const abort = vi
      .spyOn(client, 'abortMultipartUpload')
      .mockResolvedValue({ $metadata: {} } as never)
    const remove = vi.spyOn(client, 'deleteObjects').mockResolvedValue({ $metadata: {} } as never)

    await store.remove('tenant/bucket/upload')

    expect(abort).toHaveBeenCalledWith({
      Bucket: 'test-bucket',
      Key: 'tenant/bucket/upload',
      UploadId: 'multipart-id',
    })
    expect(remove).toHaveBeenCalledWith({
      Bucket: 'test-bucket',
      Delete: {
        Objects: [
          { Key: 'tenant/bucket/upload' },
          { Key: 'tenant/bucket/upload.info' },
          { Key: 'tenant/bucket/upload.part' },
        ],
      },
    })
  })

  const id = 'tenant/bucket/upload'

  test('hasFinishedUpload checks whether the completed object exists in S3', async () => {
    const store = createStore(vi.fn())
    const head = vi
      .spyOn(store.getClient(), 'headObject')
      .mockResolvedValueOnce({ $metadata: { httpStatusCode: 200 } } as never)
      .mockRejectedValueOnce(
        Object.assign(new Error('not found'), { $metadata: { httpStatusCode: 404 } })
      )
      .mockRejectedValueOnce(
        Object.assign(new Error('s3 unavailable'), { $metadata: { httpStatusCode: 503 } })
      )

    await expect(store.hasFinishedUpload(id)).resolves.toBe(true)
    await expect(store.hasFinishedUpload(id)).resolves.toBe(false)
    await expect(store.hasFinishedUpload(id)).rejects.toThrow('s3 unavailable')
    expect(head).toHaveBeenCalledWith({ Bucket: 'test-bucket', Key: id })
  })

  test('markCleanupPending marks the .info sidecar without touching object bytes and clears cache', async () => {
    const store = createStore(vi.fn())
    const client = store.getClient()
    const infoBody = {
      id,
      size: 10,
      offset: 0,
      metadata: { bucketName: 'bucket', objectName: 'upload' },
    }
    vi.spyOn(client, 'getObject').mockResolvedValue({
      Metadata: { 'upload-id': 'multipart-id', 'tus-version': '1.0.0' },
      Body: { transformToString: async () => JSON.stringify(infoBody) },
      $metadata: {},
    } as never)
    const put = vi.spyOn(client, 'putObject').mockResolvedValue({ $metadata: {} } as never)
    const clearCache = vi.spyOn(store.getCache(), 'delete')

    await expect(store.markCleanupPending(id)).resolves.toBeUndefined()

    expect(put).toHaveBeenCalledExactlyOnceWith({
      Bucket: 'test-bucket',
      Key: `${id}.info`,
      Body: expect.any(String),
      Tagging: 'Tus-Completed=true',
      Metadata: {
        'upload-id': 'multipart-id',
        'tus-version': '1.0.0',
        'cleanup-pending': 'true',
      },
    })
    expect(JSON.parse(put.mock.calls[0][0].Body as string)).toMatchObject(infoBody)
    expect(clearCache).toHaveBeenCalledWith(id)
  })

  test('markCleanupPending ignores missing .info objects and propagates other errors', async () => {
    const store = createStore(vi.fn())
    const client = store.getClient()
    const get = vi
      .spyOn(client, 'getObject')
      .mockRejectedValueOnce(
        Object.assign(new Error('not found'), {
          name: 'NoSuchKey',
          $metadata: { httpStatusCode: 404 },
        })
      )
      .mockRejectedValueOnce(new Error('s3 unavailable'))
    const put = vi.spyOn(client, 'putObject')

    await expect(store.markCleanupPending(id)).resolves.toBeUndefined()
    await expect(store.markCleanupPending(id)).rejects.toThrow('s3 unavailable')
    expect(get).toHaveBeenCalledTimes(2)
    expect(put).not.toHaveBeenCalled()
  })

  test('isCleanupPending reads the cleanup-pending metadata from .info', async () => {
    const store = createStore(vi.fn())
    const head = vi
      .spyOn(store.getClient(), 'headObject')
      .mockResolvedValueOnce({ Metadata: { 'cleanup-pending': 'true' }, $metadata: {} } as never)
      .mockResolvedValueOnce({ Metadata: { 'tus-version': '1.0.0' }, $metadata: {} } as never)
      .mockRejectedValueOnce(
        Object.assign(new Error('not found'), { $metadata: { httpStatusCode: 404 } })
      )
      .mockRejectedValueOnce(
        Object.assign(new Error('s3 unavailable'), { $metadata: { httpStatusCode: 503 } })
      )

    await expect(store.isCleanupPending(id)).resolves.toBe(true)
    await expect(store.isCleanupPending(id)).resolves.toBe(false)
    await expect(store.isCleanupPending(id)).resolves.toBe(false)
    await expect(store.isCleanupPending(id)).rejects.toThrow('s3 unavailable')
    expect(head).toHaveBeenCalledWith({ Bucket: 'test-bucket', Key: `${id}.info` })
  })

  test.each([
    { name: 'success', response: {} },
    { name: 'missing part', response: { Errors: [{ Key: `${id}.part`, Code: 'NoSuchKey' }] } },
  ])(
    'removeFinishedUpload deletes all keys quietly and clears cache on $name',
    async ({ response }) => {
      const store = createStore(vi.fn())
      const remove = vi
        .spyOn(store.getClient(), 'deleteObjects')
        .mockResolvedValue({ $metadata: {}, ...response } as never)
      const clearCache = vi.spyOn(store.getCache(), 'delete')

      await expect(store.removeFinishedUpload(id)).resolves.toBeUndefined()
      expect(remove).toHaveBeenCalledWith({
        Bucket: 'test-bucket',
        Delete: {
          Objects: [{ Key: id }, { Key: `${id}.info` }, { Key: `${id}.part` }],
          Quiet: true,
        },
      })
      expect(clearCache).toHaveBeenCalledExactlyOnceWith(id)
    }
  )

  test('removeFinishedUpload throws on non-NoSuchKey errors and still clears cache', async () => {
    const store = createStore(vi.fn())
    vi.spyOn(store.getClient(), 'deleteObjects').mockResolvedValue({
      Errors: [
        { Key: `${id}.part`, Code: 'NoSuchKey' },
        { Key: `${id}.info`, Code: 'AccessDenied' },
      ],
      $metadata: {},
    } as never)
    const clearCache = vi.spyOn(store.getCache(), 'delete')

    await expect(store.removeFinishedUpload(id)).rejects.toThrow(
      `Failed to delete TUS upload keys ${id}.info AccessDenied`
    )
    expect(clearCache).toHaveBeenCalledExactlyOnceWith(id)
  })

  test('removeFinishedUpload clears cache even when deleteObjects rejects', async () => {
    const store = createStore(vi.fn())
    vi.spyOn(store.getClient(), 'deleteObjects').mockRejectedValue(new Error('s3 unavailable'))
    const clearCache = vi.spyOn(store.getCache(), 'delete')

    await expect(store.removeFinishedUpload(id)).rejects.toThrow('s3 unavailable')
    expect(clearCache).toHaveBeenCalledExactlyOnceWith(id)
  })

  async function prepareFinalWrite() {
    const store = createStore(vi.fn())
    const client = store.getClient()
    const upload = new Upload({ id, size: 5, offset: 0 })
    await store.getCache().set(id, {
      file: upload,
      'upload-id': 'multipart-id',
      'tus-version': '1.0.0',
    })
    vi.spyOn(client, 'listParts')
      .mockResolvedValueOnce({ Parts: [], $metadata: {} } as never)
      .mockResolvedValueOnce({
        Parts: [{ PartNumber: 1, ETag: '"part-etag"', Size: 5 }],
        $metadata: {},
      } as never)
    vi.spyOn(client, 'getObject').mockRejectedValue(
      Object.assign(new Error('missing part'), { name: 'NoSuchKey' })
    )
    vi.spyOn(client, 'uploadPart').mockResolvedValue({
      ETag: '"part-etag"',
      $metadata: {},
    } as never)
    return { store, client }
  }

  test('preserves the multipart completion error when the object probe fails', async () => {
    const { store, client } = await prepareFinalWrite()
    const error = new Error('completion failed')
    vi.spyOn(client, 'completeMultipartUpload').mockRejectedValue(error)
    const probe = vi
      .spyOn(store, 'hasFinishedUpload')
      .mockRejectedValue(new Error('S3 unavailable'))

    await expect(store.write(Readable.from([Buffer.from('hello')]), id, 0)).rejects.toBe(error)
    expect(probe).toHaveBeenCalledExactlyOnceWith(id)
  })

  test('write succeeds even if tagging the completed upload fails', async () => {
    const { store, client } = await prepareFinalWrite()
    const complete = vi
      .spyOn(client, 'completeMultipartUpload')
      .mockResolvedValue({ Location: id, $metadata: {} } as never)
    const put = vi.spyOn(client, 'putObject').mockRejectedValue(new Error('tagging unavailable'))
    const clearCache = vi.spyOn(store.getCache(), 'delete')

    await expect(store.write(Readable.from([Buffer.from('hello')]), id, 0)).resolves.toBe(5)
    expect(complete).toHaveBeenCalledOnce()
    expect(put).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({ Key: `${id}.info`, Tagging: 'Tus-Completed=true' })
    )
    expect(clearCache).toHaveBeenCalledExactlyOnceWith(id)
  })

  test('create matches upstream apart from ContentEncoding', async () => {
    const store = createStore(vi.fn())
    const create = vi.spyOn(store.getClient(), 'createMultipartUpload').mockResolvedValue({
      Key: 'upload-id',
      UploadId: 'multipart-id',
      $metadata: {},
    } as never)
    const put = vi
      .spyOn(store.getClient(), 'putObject')
      .mockResolvedValue({ $metadata: {} } as never)
    const metadata = { contentType: 'text/plain', cacheControl: 'no-transform' }

    const plain = await store.create(new Upload({ id: 'upload-id', size: 10, offset: 0, metadata }))
    const encoded = await store.create(
      new Upload({
        id: 'upload-id',
        size: 10,
        offset: 0,
        metadata: { ...metadata, contentEncoding: 'gzip' },
      })
    )

    expect(create.mock.calls[1][0]).toEqual({ ...create.mock.calls[0][0], ContentEncoding: 'gzip' })
    expect(put.mock.calls[1][0].Metadata).toEqual(put.mock.calls[0][0].Metadata)
    expect(encoded.storage).toEqual(plain.storage)
  })

  test('removes the no-op logger middleware from the internal TUS client', () => {
    const store = createStore(vi.fn())

    expect(
      store
        .getClient()
        .middlewareStack.identify()
        .some((middleware) => middleware.includes('loggerMiddleware'))
    ).toBe(false)
  })

  test('preserves SDK retries after removing the logger middleware', async () => {
    const handle = vi
      .fn()
      .mockResolvedValueOnce({
        response: new HttpResponse({ statusCode: 500, headers: {}, body: new Uint8Array() }),
      })
      .mockResolvedValueOnce({
        response: new HttpResponse({ statusCode: 200, headers: {}, body: new Uint8Array() }),
      })
    const store = createStore(handle, 2)

    const result = await store.getClient().headBucket({ Bucket: 'test-bucket' })

    expect(handle).toHaveBeenCalledTimes(2)
    expect(result.$metadata).toMatchObject({ httpStatusCode: 200, attempts: 2 })
  })

  test('preserves SDK errors after removing the logger middleware', async () => {
    const expectedError = new Error('request failed')
    const handle = vi.fn().mockRejectedValue(expectedError)
    const store = createStore(handle)

    await expect(store.getClient().headBucket({ Bucket: 'test-bucket' })).rejects.toBe(
      expectedError
    )
    expect(expectedError).toMatchObject({
      $metadata: { attempts: 1, totalRetryDelay: 0 },
    })
  })
})

describe('S3Store part reader cleanup', () => {
  let server: Server
  let store: TestS3Store
  let sources: fs.ReadStream[]
  let failRequest: boolean
  let contentEncoding: string | undefined

  beforeEach(async () => {
    sources = []
    failRequest = false
    contentEncoding = undefined
    const createReadStream = fs.createReadStream.bind(fs)
    vi.spyOn(fs, 'createReadStream').mockImplementation((...args) => {
      const source = createReadStream(...args)
      sources.push(source)
      return source
    })
    server = createServer((req, res) => {
      contentEncoding = req.headers['content-encoding']
      if (failRequest) {
        res.writeHead(500, { 'content-type': 'application/xml' })
        res.end('<Error><Code>InternalError</Code><Message>part upload failed</Message></Error>')
      } else {
        req.resume()
        req.once('end', () => res.writeHead(200, { etag: '"part-etag"' }).end())
      }
    })
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
    store = new TestS3Store({
      partSize: 8 * 1024 * 1024,
      useTags: false,
      s3ClientConfig: {
        bucket: 'test-bucket',
        region: 'us-east-1',
        endpoint: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
        forcePathStyle: true,
        credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
        maxAttempts: 1,
        requestChecksumCalculation: 'WHEN_SUPPORTED',
      },
    })
  })

  afterEach(async () => {
    for (const source of sources) {
      if (!source.closed) {
        await new Promise<void>((resolve) => {
          source.once('close', resolve)
          source.destroy()
        })
      }
      fs.rmSync(source.path, { force: true })
    }
    server.closeAllConnections()
    store.getClient().destroy()
    await new Promise<void>((resolve) => server.close(() => resolve()))
  })

  it.each([
    { bytes: 8 * 1024 * 1024, failure: false },
    { bytes: 8 * 1024 * 1024, failure: true },
    { bytes: 4 * 1024 * 1024, failure: false },
    { bytes: 4 * 1024 * 1024, failure: true },
  ])('closes the $bytes-byte reader after upload, failure=$failure', async ({ bytes, failure }) => {
    failRequest = failure
    const upload = store.uploadPartsForTest(Buffer.alloc(bytes, 'part'))
    if (failure) await expect(upload).rejects.toMatchObject({ name: 'InternalError' })
    else expect(await upload).toBe(bytes)
    expect(contentEncoding).toBe('aws-chunked')
    expect(sources).toHaveLength(1)
    const source = sources[0]
    expect(source.destroyed).toBe(true)
    await vi.waitFor(() => expect(source.closed).toBe(true))
    await vi.waitFor(() => expect(fs.existsSync(source.path)).toBe(false))
  })

  it('preserves buffered part uploads', async () => {
    expect(await store.uploadBufferForTest(Buffer.from('part'))).toBe('"part-etag"')
    expect(sources).toHaveLength(0)
  })
})
