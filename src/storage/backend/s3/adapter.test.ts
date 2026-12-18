import { once } from 'node:events'
import http from 'node:http'
import type { AddressInfo } from 'node:net'
import {
  AbortMultipartUploadCommand,
  CompleteMultipartUploadCommand,
  CopyObjectCommand,
  CreateMultipartUploadCommand,
  DeleteObjectCommand,
  DeleteObjectsCommand,
  DeleteObjectsCommandOutput,
  GetObjectCommand,
  HeadObjectCommand,
  ListObjectsV2Command,
  PutObjectCommand,
  S3Client,
  UploadPartCopyCommand,
} from '@aws-sdk/client-s3'
import { Upload } from '@aws-sdk/lib-storage'
import { getSignedUrl } from '@aws-sdk/s3-request-presigner'
import { ErrorCode, isStorageError, StorageBackendError } from '@internal/errors'
import { NodeHttpHandler } from '@smithy/node-http-handler'
import { HttpRequest } from '@smithy/protocol-http'
import { MAX_KEYS_PER_S3_DELETE } from '@storage/limits'
import Fastify from 'fastify'
import { Readable } from 'stream'
import { type Mock, onTestFinished, vi } from 'vitest'
import { getConfig } from '../../../config'
import { setErrorHandler } from '../../../http/error-handler'
import {
  type HeadObjectOptions,
  isMissingBackendMultipartUpload,
  isMissingBackendObject,
  SEPARATOR,
  withOptionalVersion,
} from '../adapter'
import { MAX_PUT_OBJECT_SIZE, S3Backend } from './adapter'

const DEFAULT_S3_UPLOAD_PART_SIZE = 16 * 1024 * 1024

vi.mock('@aws-sdk/client-s3', async () => {
  const originalModule =
    await vi.importActual<typeof import('@aws-sdk/client-s3')>('@aws-sdk/client-s3')
  return {
    ...originalModule,
    S3Client: vi.fn(function () {
      return {
        middlewareStack: {
          remove: vi.fn(),
        },
        send: vi.fn(),
      }
    }),
  }
})

vi.mock('@aws-sdk/lib-storage', async () => {
  const originalModule =
    await vi.importActual<typeof import('@aws-sdk/lib-storage')>('@aws-sdk/lib-storage')
  return {
    ...originalModule,
    Upload: vi.fn(function () {}),
  }
})

vi.mock('@aws-sdk/s3-request-presigner', () => ({
  getSignedUrl: vi.fn().mockResolvedValue('http://signed.example.com/test-bucket/test-key'),
}))

type UploadOptionsShape = {
  partSize?: number
  queueSize?: number
}

type MockUploadDoneResult = {
  ETag: string
  $metadata: {
    httpStatusCode: number
  }
}

type MockUploadInstance = {
  options: UploadOptionsShape
  abort: Mock
  done: Mock<() => Promise<MockUploadDoneResult>>
  on: Mock
  off: Mock
  emit: (event: string, payload: unknown) => void
}

describe('S3Backend', () => {
  let mockSend: Mock
  let mockUploadDone: Mock<(instance: MockUploadInstance) => Promise<MockUploadDoneResult>>
  let uploadInstances: MockUploadInstance[]

  beforeEach(() => {
    mockSend = vi.fn()
    mockUploadDone = vi.fn().mockResolvedValue({
      ETag: '"multipart-etag"',
      $metadata: {
        httpStatusCode: 200,
      },
    })
    uploadInstances = []

    ;(S3Client as unknown as Mock).mockImplementation(function () {
      return {
        middlewareStack: {
          remove: vi.fn(),
        },
        send: mockSend,
      }
    })

    ;(Upload as unknown as Mock).mockImplementation(function (options: UploadOptionsShape) {
      const handlers = new Map<string, Set<(payload: unknown) => void>>()
      const instance = {} as MockUploadInstance

      instance.options = options
      instance.abort = vi.fn()
      instance.done = vi.fn(() => mockUploadDone(instance))
      instance.on = vi.fn((event: string, handler: (payload: unknown) => void) => {
        const eventHandlers = handlers.get(event) ?? new Set()
        eventHandlers.add(handler)
        handlers.set(event, eventHandlers)
        return instance
      })
      instance.off = vi.fn((event: string, handler: (payload: unknown) => void) => {
        handlers.get(event)?.delete(handler)
        return instance
      })
      instance.emit = (event: string, payload: unknown) => {
        handlers.get(event)?.forEach((handler) => handler(payload))
      }

      uploadInstances.push(instance)
      return instance
    })
  })

  function createBackend() {
    return new S3Backend({
      region: 'us-east-1',
      endpoint: 'http://localhost:9000',
    })
  }

  it('close returns the agent close result', () => {
    const backend = createBackend()
    const closing = Promise.resolve()
    backend.agent.close = () => closing
    expect(backend.close()).toBe(closing)
  })

  describe('client config', () => {
    test('removes the no-op logger middleware from every AWS client', () => {
      new S3Backend({
        region: 'us-east-1',
        endpoint: 'http://127.0.0.1:9000',
        privateAssetEndpoint: 'http://rustfs:9000',
      })

      const s3ClientMock = S3Client as unknown as Mock
      expect(s3ClientMock).toHaveBeenCalledTimes(2)

      for (const result of s3ClientMock.mock.results) {
        expect(result.value.middlewareStack.remove).toHaveBeenCalledWith('loggerMiddleware')
      }
    })

    test('passes split checksum settings independently to the AWS client', async () => {
      try {
        vi.stubEnv('STORAGE_S3_REQUEST_CHECKSUM_CALCULATION', undefined)
        vi.stubEnv('STORAGE_S3_RESPONSE_CHECKSUM_VALIDATION', 'WHEN_REQUIRED')

        vi.resetModules()
        const { S3Backend: ReloadedS3Backend } = await import('./adapter')
        const s3ClientMock = S3Client as unknown as Mock

        s3ClientMock.mockClear()

        new ReloadedS3Backend({
          region: 'us-east-1',
          endpoint: 'http://localhost:9000',
        })

        expect(s3ClientMock.mock.calls[0][0]).toMatchObject({
          region: 'us-east-1',
          endpoint: 'http://localhost:9000',
          responseChecksumValidation: 'WHEN_REQUIRED',
        })
        expect(s3ClientMock.mock.calls[0][0].requestChecksumCalculation).toBeUndefined()
      } finally {
        vi.resetModules()
      }
    })

    test('maps the configured timeout to Smithy socketTimeout and fails stalled requests', async () => {
      const server = http.createServer((_req, res) => {
        setTimeout(() => {
          res.writeHead(200, { 'content-type': 'text/plain' })
          res.end('ok')
        }, 200)
      })
      await new Promise<void>((resolve) => {
        server.listen(0, '127.0.0.1', resolve)
      })
      const port = (server.address() as AddressInfo).port

      const backend = new S3Backend({
        region: 'us-east-1',
        endpoint: `http://127.0.0.1:${port}`,
        socketTimeout: 40,
      })

      try {
        const handler = (S3Client as unknown as Mock).mock.calls[0][0]
          .requestHandler as NodeHttpHandler
        expect(handler).toBeInstanceOf(NodeHttpHandler)

        await expect(
          handler.handle(
            new HttpRequest({
              protocol: 'http:',
              hostname: '127.0.0.1',
              port,
              method: 'GET',
              path: '/',
              headers: { host: `127.0.0.1:${port}` },
            })
          )
        ).rejects.toMatchObject({ name: 'TimeoutError' })

        expect(handler.httpHandlerConfigs()).toMatchObject({
          connectionTimeout: 5000,
          socketTimeout: 40,
        })
        expect(handler.httpHandlerConfigs().requestTimeout).toBeUndefined()
      } finally {
        backend.close()
        backend.agent.httpAgent.destroy()
        backend.agent.httpsAgent.destroy()
        await new Promise<void>((resolve, reject) => {
          server.close((error) => {
            if (error) {
              reject(error)
              return
            }
            resolve()
          })
        })
      }
    })
  })

  describe('getObject', () => {
    test('forwards conditional range headers and cancellation to S3', async () => {
      mockSend.mockResolvedValue({ $metadata: { httpStatusCode: 206 } })
      const backend = createBackend()
      const signal = new AbortController().signal
      const date = new Date('2026-01-01T00:00:00Z')

      await backend.getObject(
        'test-bucket',
        'test-key',
        'version',
        {
          ifMatch: '"expected-etag"',
          ifUnmodifiedSince: date.toISOString(),
          range: 'bytes=0-1',
        },
        signal
      )

      expect(mockSend).toHaveBeenCalledWith(expect.any(GetObjectCommand), { abortSignal: signal })
      expect(mockSend.mock.calls[0][0].input).toMatchObject({
        Bucket: 'test-bucket',
        Key: withOptionalVersion('test-key', 'version'),
        IfMatch: '"expected-etag"',
        IfUnmodifiedSince: date,
        Range: 'bytes=0-1',
      })
    })

    test('ignores unparsable conditional dates', async () => {
      mockSend.mockResolvedValue({ $metadata: { httpStatusCode: 200 } })
      const backend = createBackend()

      await backend.getObject('test-bucket', 'test-key', undefined, {
        ifModifiedSince: 'garbage',
        ifUnmodifiedSince: 'not a date',
      })

      const { input } = mockSend.mock.calls[0][0]
      expect(input.IfModifiedSince).toBeUndefined()
      expect(input.IfUnmodifiedSince).toBeUndefined()
    })

    test('should return correct default MIME type when S3 returns no ContentType', async () => {
      mockSend.mockResolvedValue({
        Body: Readable.from(['test content']),
        CacheControl: 'max-age=3600',
        ETag: '"abc123"',
        LastModified: new Date('2024-01-01'),
        ContentLength: 12,
        $metadata: {
          httpStatusCode: 200,
        },
      })

      const backend = createBackend()

      const result = await backend.getObject('test-bucket', 'test-key', undefined)

      expect(result.metadata.mimetype).toBe('application/octet-stream')
      expect(result.metadata.cacheControl).toBe('max-age=3600')
      expect(result.metadata.eTag).toBe('"abc123"')
      expect(result.httpStatusCode).toBe(200)
    })

    test('should use ContentType from S3 when provided', async () => {
      mockSend.mockResolvedValue({
        Body: Readable.from(['test content']),
        ContentType: 'image/png',
        ContentEncoding: 'gzip',
        CacheControl: 'no-cache',
        ETag: '"def456"',
        LastModified: new Date('2024-01-01'),
        ContentLength: 12,
        $metadata: {
          httpStatusCode: 200,
        },
      })

      const backend = createBackend()

      const result = await backend.getObject('test-bucket', 'test-key', undefined)

      expect(result.metadata.mimetype).toBe('image/png')
      expect(result.metadata.contentEncoding).toBe('gzip')
    })
  })

  describe.each(['getObject', 'headObject'] as const)('%s stored content encoding', (method) => {
    test.each([
      ['aws-chunked', undefined],
      ['aws-chunked, gzip', 'gzip'],
    ])('normalizes provider encoding %j to %j', async (encoding, expected) => {
      mockSend.mockResolvedValue({
        ContentEncoding: encoding,
        $metadata: { httpStatusCode: 200 },
      })

      const result = await createBackend()[method]('test-bucket', 'test-key', undefined)
      const metadata = 'metadata' in result ? result.metadata : result
      expect(metadata.contentEncoding).toBe(expected)
    })
  })

  test('sets Content-Encoding when creating S3 multipart uploads', async () => {
    mockSend.mockResolvedValue({ UploadId: 'upload-id' })

    await createBackend().createMultiPartUpload(
      'test-bucket',
      'test-key',
      undefined,
      'application/octet-stream',
      'no-cache',
      undefined,
      'gzip'
    )

    expect(mockSend.mock.calls[0][0]).toBeInstanceOf(CreateMultipartUploadCommand)
    expect(mockSend.mock.calls[0][0].input).toMatchObject({ ContentEncoding: 'gzip' })
  })

  describe('list', () => {
    test('filters listed keys by cutoff date and strips the requested prefix', async () => {
      mockSend.mockResolvedValue({
        Contents: [
          {
            Key: 'tenant/bucket/old.txt',
            LastModified: new Date('2024-01-01T00:00:00.000Z'),
            Size: 12,
          },
          {
            Key: 'tenant/bucket/new.txt',
            LastModified: new Date('2024-01-03T00:00:00.000Z'),
            Size: 34,
          },
          {
            Key: 'tenant/bucket/no-date.txt',
            Size: 56,
          },
          {
            LastModified: new Date('2024-01-01T00:00:00.000Z'),
            Size: 78,
          },
        ],
        NextContinuationToken: 'next-page',
      })

      const backend = createBackend()

      await expect(
        backend.list('test-bucket', {
          prefix: 'tenant/bucket',
          beforeDate: new Date('2024-01-02T00:00:00.000Z'),
        })
      ).resolves.toEqual({
        keys: [{ name: 'old.txt', size: 12 }],
        nextToken: 'next-page',
      })

      expect(mockSend).toHaveBeenCalledTimes(1)
      expect(mockSend.mock.calls[0][0]).toBeInstanceOf(ListObjectsV2Command)
      expect(mockSend.mock.calls[0][0].input).toMatchObject({
        Bucket: 'test-bucket',
        Prefix: 'tenant/bucket',
      })
    })
  })

  describe('deleteObjects', () => {
    test('chunks DeleteObjectsCommand payloads to the S3 key limit', async () => {
      mockSend.mockImplementation((command: DeleteObjectsCommand) => {
        return Promise.resolve({
          $metadata: { httpStatusCode: 200 },
          Deleted: command.input.Delete?.Objects,
        })
      })

      const backend = createBackend()
      const keys = [...Array(MAX_KEYS_PER_S3_DELETE + 1).keys()].map((i) => `object-${i}`)

      await backend.deleteObjects('test-bucket', keys)

      expect(mockSend).toHaveBeenCalledTimes(2)
      expect(mockSend.mock.calls[0][0]).toBeInstanceOf(DeleteObjectsCommand)
      expect(mockSend.mock.calls[0][0].input).toMatchObject({
        Bucket: 'test-bucket',
        Delete: {
          Objects: keys.slice(0, MAX_KEYS_PER_S3_DELETE).map((Key) => ({ Key })),
          Quiet: false,
        },
      })
      expect(mockSend.mock.calls[1][0]).toBeInstanceOf(DeleteObjectsCommand)
      expect(mockSend.mock.calls[1][0].input).toMatchObject({
        Bucket: 'test-bucket',
        Delete: {
          Objects: [{ Key: `object-${MAX_KEYS_PER_S3_DELETE}` }],
        },
      })
    })

    test('sends DeleteObjectsCommand chunks concurrently', async () => {
      const firstDelete = Promise.withResolvers<DeleteObjectsCommandOutput>()
      const secondDelete = Promise.withResolvers<DeleteObjectsCommandOutput>()
      mockSend.mockImplementationOnce(() => firstDelete.promise)
      mockSend.mockImplementationOnce(() => secondDelete.promise)

      const backend = createBackend()
      const keys = [...Array(MAX_KEYS_PER_S3_DELETE + 1).keys()].map((i) => `object-${i}`)

      const deletePromise = backend.deleteObjects('test-bucket', keys)

      expect(mockSend).toHaveBeenCalledTimes(2)

      firstDelete.resolve({
        $metadata: {
          httpStatusCode: 200,
        },
        Deleted: keys.slice(0, MAX_KEYS_PER_S3_DELETE).map((Key) => ({ Key })),
      })
      secondDelete.resolve({
        $metadata: {
          httpStatusCode: 200,
        },
        Deleted: [{ Key: keys[MAX_KEYS_PER_S3_DELETE] }],
      })

      await expect(deletePromise).resolves.toBeUndefined()
    })

    test.each(['AccessDenied', 'InternalError'])(
      'preserves request-level success when S3 returns a per-key %s',
      async (code) => {
        mockSend.mockResolvedValue({
          $metadata: { httpStatusCode: 200 },
          Deleted: [{ Key: 'deleted' }],
          Errors: [{ Key: 'failed', Code: code, Message: 'deletion failed' }],
        })

        await expect(
          createBackend().deleteObjects('test-bucket', ['deleted', 'failed'])
        ).resolves.toBeUndefined()
      }
    )

    test('preserves request-level success when S3 omits a key acknowledgment', async () => {
      mockSend.mockResolvedValue({ $metadata: { httpStatusCode: 200 } })

      await expect(
        createBackend().deleteObjects('test-bucket', ['omitted'])
      ).resolves.toBeUndefined()
    })

    test('rejects a failed chunk after every chunk has settled', async () => {
      const completedChunk = Promise.withResolvers<DeleteObjectsCommandOutput>()
      mockSend.mockRejectedValueOnce(new Error('connection reset'))
      mockSend.mockReturnValueOnce(completedChunk.promise)
      const keys = Array.from({ length: MAX_KEYS_PER_S3_DELETE + 1 }, (_, index) => `key-${index}`)

      const deleting = createBackend().deleteObjects('test-bucket', keys)
      const rejected = expect(deleting).rejects.toThrow('connection reset')
      const completed = vi.fn()
      const completion = deleting.then(completed, completed)
      expect(mockSend).toHaveBeenCalledTimes(2)
      await new Promise<void>((resolve) => setImmediate(resolve))
      expect(completed).not.toHaveBeenCalled()
      completedChunk.resolve({
        $metadata: { httpStatusCode: 200 },
        Deleted: [{ Key: keys[MAX_KEYS_PER_S3_DELETE] }],
      })
      await rejected
      await completion
    })

    test('reports a rejected request even when an earlier chunk has per-key errors', async () => {
      const keys = Array.from({ length: MAX_KEYS_PER_S3_DELETE + 1 }, (_, index) => `key-${index}`)
      const upstreamError = new Error('connection reset')
      mockSend.mockResolvedValueOnce({
        $metadata: { httpStatusCode: 200 },
        Errors: [{ Key: keys[0], Code: 'AccessDenied', Message: 'deletion denied' }],
      })
      mockSend.mockRejectedValueOnce(upstreamError)

      await expect(createBackend().deleteObjects('test-bucket', keys)).rejects.toMatchObject({
        code: ErrorCode.InternalError,
        httpStatusCode: 500,
        error: 'Error',
        message: 'connection reset',
        originalError: upstreamError,
      })
    })

    test('preserves the S3 error code and HTTP status for rejected requests', async () => {
      const upstreamError = Object.assign(new Error('upstream unavailable'), {
        name: 'ServiceUnavailable',
        $metadata: { httpStatusCode: 503 },
      })
      mockSend.mockRejectedValue(upstreamError)

      await expect(createBackend().deleteObjects('test-bucket', ['key'])).rejects.toMatchObject({
        code: ErrorCode.S3Error,
        httpStatusCode: 503,
        message: 'ServiceUnavailable',
        error: 'upstream unavailable',
        originalError: upstreamError,
      })
      await expect(createBackend().deleteObjectsDetailed('test-bucket', ['key'])).resolves.toEqual([
        {
          key: 'key',
          outcome: 'UNKNOWN',
          error: { code: ErrorCode.S3Error, message: 'ServiceUnavailable', httpStatusCode: 503 },
        },
      ])
    })

    test.each([
      {
        upstreamError: Object.assign(new Error('upstream unavailable'), {
          name: 'ServiceUnavailable',
          $metadata: { httpStatusCode: 503 },
        }),
        body: {
          code: ErrorCode.S3Error,
          error: 'upstream unavailable',
          message: 'ServiceUnavailable',
        },
      },
      {
        upstreamError: new Error('connection reset'),
        body: {
          code: ErrorCode.InternalError,
          error: 'Error',
          message: 'connection reset',
        },
      },
    ])('preserves the REST error fields for $body.code', async ({ upstreamError, body }) => {
      mockSend.mockRejectedValue(upstreamError)
      const backend = createBackend()
      const app = Fastify()
      setErrorHandler(app)
      app.delete('/objects', async () => {
        await backend.deleteObjects('test-bucket', ['key'])
      })

      try {
        const response = await app.inject({ method: 'DELETE', url: '/objects' })
        expect(response.json()).toMatchObject(body)
      } finally {
        await app.close()
      }
    })

    test('does not issue requests for an empty key list', async () => {
      await expect(createBackend().deleteObjects('test-bucket', [])).resolves.toBeUndefined()
      expect(mockSend).not.toHaveBeenCalled()
    })
  })

  describe('deleteObjectsDetailed', () => {
    test('returns ordered results for mixed, duplicate, and unacknowledged keys', async () => {
      mockSend.mockResolvedValue({
        $metadata: { httpStatusCode: 200, attempts: 1 },
        Deleted: [{ Key: 'deleted' }, { Key: 'conflicted' }, { Key: 'unrequested' }, {}],
        Errors: [{ Key: 'conflicted', Code: 'AccessDenied', Message: 'denied' }, {}],
      })

      await expect(
        createBackend().deleteObjectsDetailed('test-bucket', [
          'conflicted',
          'deleted',
          'omitted',
          'deleted',
        ])
      ).resolves.toEqual([
        {
          key: 'conflicted',
          outcome: 'UNKNOWN',
          error: {
            message: 'S3 delete response contained conflicting results for this requested key',
          },
        },
        { key: 'deleted', outcome: 'DELETED' },
        {
          key: 'omitted',
          outcome: 'UNKNOWN',
          error: { message: 'S3 delete response did not contain this requested key' },
        },
        { key: 'deleted', outcome: 'DELETED' },
      ])
    })

    test.each([
      { code: 'AccessDenied', outcome: 'FAILED' },
      { code: 'InternalError', outcome: 'UNKNOWN' },
      { code: 'ServiceUnavailable', outcome: 'UNKNOWN' },
      { code: 'SlowDown', outcome: 'UNKNOWN' },
      { code: 'SlowDownWrite', outcome: 'UNKNOWN' },
      { code: 'InsufficientWriteQuorum', outcome: 'UNKNOWN' },
      { code: 'RequestTimeout', outcome: 'UNKNOWN' },
      { code: 'RequestTimeoutException', outcome: 'UNKNOWN' },
      { code: 'TimeoutError', outcome: 'UNKNOWN' },
      { code: 'NoSuchKey', outcome: 'DELETED' },
    ])('maps a first-attempt per-key $code to $outcome', async ({ code, outcome }) => {
      mockSend.mockResolvedValue({
        $metadata: { httpStatusCode: 200, attempts: 1 },
        Errors: [{ Key: 'key', Code: code, Message: 'm' }],
      })

      await expect(createBackend().deleteObjectsDetailed('test-bucket', ['key'])).resolves.toEqual([
        code === 'NoSuchKey'
          ? { key: 'key', outcome }
          : { key: 'key', outcome, error: { code, message: 'm' } },
      ])
    })

    test.each(['\u0001', '\uFFFE', '\uFFFF', '\uD800', '\uDC00'])(
      'sends an XML-invalid key (%j) individually and batches the rest',
      async (invalidCharacter) => {
        const invalidKey = `invalid${invalidCharacter}key`
        const validKeys = ['b', 'cr\rkey', 'tab\tkey', 'lf\nkey', 'emoji\uD83D\uDE00key']
        const keys = ['a', invalidKey, ...validKeys]
        mockSend.mockImplementation(async (command) =>
          command instanceof DeleteObjectsCommand
            ? {
                $metadata: { httpStatusCode: 200, attempts: 1 },
                Deleted: command.input.Delete?.Objects?.map(({ Key }) => ({ Key })),
              }
            : { $metadata: { httpStatusCode: 204, attempts: 1 } }
        )

        const results = await createBackend().deleteObjectsDetailed('test-bucket', keys)

        expect(results).toEqual(keys.map((key) => ({ key, outcome: 'DELETED' })))
        expect(
          mockSend.mock.calls.map(([command]) =>
            command instanceof DeleteObjectsCommand
              ? command.input.Delete?.Objects?.map(({ Key }) => Key)
              : (command as DeleteObjectCommand).input.Key
          )
        ).toEqual([['a'], invalidKey, validKeys])
      }
    )

    test.each([
      { name: 'ascii', overLimit: 'k'.repeat(1025), atLimit: 'k'.repeat(1024) },
      // 341 three-byte characters + 1/2 ASCII bytes are 1024/1025 bytes in 342/343 UTF-16 units.
      {
        name: 'multibyte',
        overLimit: `${'\u20AC'.repeat(341)}ab`,
        atLimit: `${'\u20AC'.repeat(341)}a`,
      },
      // Over-long takes precedence over the single-key DeleteObjectCommand fallback for XML-invalid keys.
      {
        name: 'xml-invalid',
        overLimit: `\u0001${'k'.repeat(1024)}`,
        atLimit: 'k'.repeat(1024),
      },
    ])(
      'answers a $name key beyond the S3 limit as deleted without sending it',
      async ({ overLimit, atLimit }) => {
        mockSend.mockResolvedValue({
          $metadata: { httpStatusCode: 200, attempts: 1 },
          Deleted: [{ Key: 'a' }, { Key: atLimit }, { Key: 'b' }],
        })
        const keys = ['a', overLimit, atLimit, 'b']

        const results = await createBackend().deleteObjectsDetailed('test-bucket', keys)

        expect(results).toEqual(keys.map((key) => ({ key, outcome: 'DELETED' })))
        expect(
          mockSend.mock.calls.map(([command]) =>
            command instanceof DeleteObjectsCommand
              ? command.input.Delete?.Objects?.map(({ Key }) => Key)
              : (command as DeleteObjectCommand).input.Key
          )
        ).toEqual([['a', atLimit, 'b']])
        await expect(
          createBackend().deleteObjects('test-bucket', [overLimit])
        ).resolves.toBeUndefined()
        expect(mockSend).toHaveBeenCalledTimes(1)
      }
    )

    test('keeps valid keys in a single batch when interleaved with over-long sidecar keys', async () => {
      const k1 = 'a'.repeat(1020)
      const k2 = 'b'.repeat(1024)
      // Each object key is within the S3 limit, while its `.info` sidecar exceeds 1024 bytes.
      const keys = [k1, `${k1}.info`, k2, `${k2}.info`, k1]
      mockSend.mockResolvedValue({
        $metadata: { httpStatusCode: 200, attempts: 1 },
        Deleted: [{ Key: k1 }],
        Errors: [{ Key: k2, Code: 'AccessDenied', Message: 'denied' }],
      })

      const results = await createBackend().deleteObjectsDetailed('test-bucket', keys)

      expect(
        mockSend.mock.calls.map(([command]) =>
          (command as DeleteObjectsCommand).input.Delete?.Objects?.map(({ Key }) => Key)
        )
      ).toEqual([[k1, k2, k1]])
      expect(results).toEqual([
        { key: k1, outcome: 'DELETED' },
        { key: `${k1}.info`, outcome: 'DELETED' },
        { key: k2, outcome: 'FAILED', error: { code: 'AccessDenied', message: 'denied' } },
        { key: `${k2}.info`, outcome: 'DELETED' },
        { key: k1, outcome: 'DELETED' },
      ])
    })

    test('fails only the individually sent key that S3 rejects', async () => {
      mockSend.mockImplementation(async (command) => {
        if (command instanceof DeleteObjectCommand && command.input.Key === 'bad\u0001') {
          throw Object.assign(new Error('denied'), {
            name: 'AccessDenied',
            $metadata: { httpStatusCode: 403, attempts: 1 },
          })
        }
        return command instanceof DeleteObjectsCommand
          ? {
              $metadata: { httpStatusCode: 200, attempts: 1 },
              Deleted: command.input.Delete?.Objects?.map(({ Key }) => ({ Key })),
            }
          : { $metadata: { httpStatusCode: 204, attempts: 1 } }
      })

      const results = await createBackend().deleteObjectsDetailed('test-bucket', [
        'normal',
        'bad\u0001',
        'ok\r',
      ])

      expect(Object.fromEntries(results.map(({ key, outcome }) => [key, outcome]))).toEqual({
        normal: 'DELETED',
        'bad\u0001': 'FAILED',
        'ok\r': 'DELETED',
      })
    })

    test('treats NoSuchKey on an individually sent key as deleted', async () => {
      mockSend.mockImplementation(async () => {
        throw Object.assign(new Error('missing'), {
          name: 'NoSuchKey',
          $metadata: { httpStatusCode: 404, attempts: 1 },
        })
      })

      await expect(
        createBackend().deleteObjectsDetailed('test-bucket', ['gone\u0001'])
      ).resolves.toEqual([{ key: 'gone\u0001', outcome: 'DELETED' }])
      await expect(
        createBackend().deleteObjects('test-bucket', ['gone\u0001'])
      ).resolves.toBeUndefined()
    })

    test('normalizes repeated success acknowledgments for a single requested key', async () => {
      mockSend.mockResolvedValue({
        $metadata: { httpStatusCode: 200, attempts: 1 },
        Deleted: [{ Key: 'deleted' }, { Key: 'deleted' }],
      })

      await expect(
        createBackend().deleteObjectsDetailed('test-bucket', ['deleted'])
      ).resolves.toEqual([{ key: 'deleted', outcome: 'DELETED' }])
    })

    test.each([
      { name: 'AccessDenied', status: 403, outcome: 'FAILED' },
      { name: 'InternalError', status: 500, outcome: 'UNKNOWN' },
      { name: 'SlowDown', status: 429, outcome: 'UNKNOWN' },
      { name: 'RequestTimeout', status: 400, outcome: 'UNKNOWN' },
      { name: 'RequestTimeoutException', status: 400, outcome: 'UNKNOWN' },
      { name: 'TimeoutError', status: 400, outcome: 'UNKNOWN' },
      { name: 'RequestTimeout', status: 408, outcome: 'UNKNOWN' },
      { name: 'Error', status: undefined, outcome: 'UNKNOWN' },
    ])('maps a rejected $status chunk to $outcome', async ({ name, status, outcome }) => {
      mockSend.mockRejectedValue(
        status
          ? Object.assign(new Error('rejected'), {
              name,
              $metadata: { httpStatusCode: status, attempts: 1 },
            })
          : new Error('connection reset')
      )

      await expect(
        createBackend().deleteObjectsDetailed('test-bucket', ['a', 'b'])
      ).resolves.toEqual([
        { key: 'a', outcome, error: expect.any(Object) },
        { key: 'b', outcome, error: expect.any(Object) },
      ])
    })

    test('keeps a single-attempt S3 HTTP 400 RequestTimeout ambiguous', async () => {
      let requests = 0
      const server = http.createServer((req, res) => {
        req.resume()
        req.on('end', () => {
          requests++
          res.writeHead(400, { 'content-type': 'application/xml' })
          res.end('<Error><Code>RequestTimeout</Code><Message>timeout</Message></Error>')
        })
      })
      await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
      const { S3Client: RealS3Client } =
        await vi.importActual<typeof import('@aws-sdk/client-s3')>('@aws-sdk/client-s3')
      const backend = createBackend()
      backend.client = new RealS3Client({
        region: 'us-east-1',
        endpoint: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
        forcePathStyle: true,
        maxAttempts: 1,
        credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
      })
      try {
        await expect(backend.deleteObjectsDetailed('bucket', ['key'])).resolves.toEqual([
          {
            key: 'key',
            outcome: 'UNKNOWN',
            error: { code: ErrorCode.S3Error, message: 'RequestTimeout', httpStatusCode: 400 },
          },
        ])
        expect(requests).toBe(1)
      } finally {
        backend.client.destroy()
        backend.close()
        server.closeAllConnections()
        await new Promise<void>((resolve) => server.close(() => resolve()))
      }
    })

    test.each(['request', 'per-key'])(
      'keeps a %s rejection ambiguous after the SDK retries a lost response',
      async (rejection) => {
        let attempts = 0
        const server = http.createServer((req, res) => {
          req.resume()
          req.on('end', () => {
            if (++attempts === 1) {
              // The service may have deleted the objects before losing its response.
              req.socket.destroy()
              return
            }
            res.writeHead(rejection === 'request' ? 403 : 200, {
              'content-type': 'application/xml',
            })
            res.end(
              rejection === 'request'
                ? '<Error><Code>AccessDenied</Code><Message>Denied</Message></Error>'
                : '<DeleteResult><Error><Key>key</Key><Code>AccessDenied</Code></Error></DeleteResult>'
            )
          })
        })
        await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
        const { S3Client: RealS3Client } =
          await vi.importActual<typeof import('@aws-sdk/client-s3')>('@aws-sdk/client-s3')
        const backend = createBackend()
        backend.client = new RealS3Client({
          region: 'us-east-1',
          endpoint: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
          forcePathStyle: true,
          maxAttempts: 2,
          credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
        })
        try {
          await expect(backend.deleteObjectsDetailed('bucket', ['key'])).resolves.toEqual([
            { key: 'key', outcome: 'UNKNOWN', error: expect.any(Object) },
          ])
          expect(attempts).toBe(2)
        } finally {
          backend.client.destroy()
          backend.close()
          server.closeAllConnections()
          await new Promise<void>((resolve) => server.close(() => resolve()))
        }
      }
    )

    test('passes the caller signal to DeleteObjects and reports an aborted chunk as UNKNOWN', async () => {
      const controller = new AbortController()
      mockSend.mockImplementation(async (_command, options) => {
        controller.abort()
        throw options.abortSignal.reason
      })

      const results = await createBackend().deleteObjectsDetailed('test-bucket', ['a', 'b'], {
        signal: controller.signal,
      })

      expect(mockSend).toHaveBeenCalledWith(expect.anything(), { abortSignal: controller.signal })
      expect(results).toEqual([
        { key: 'a', outcome: 'UNKNOWN', error: expect.any(Object) },
        { key: 'b', outcome: 'UNKNOWN', error: expect.any(Object) },
      ])
    })

    test('preserves per-key results across successful and rejected chunks', async () => {
      const firstChunk = Promise.withResolvers<DeleteObjectsCommandOutput>()
      const lastChunk = Promise.withResolvers<DeleteObjectsCommandOutput>()
      mockSend.mockReturnValueOnce(firstChunk.promise)
      mockSend.mockRejectedValueOnce(new Error('connection reset'))
      mockSend.mockReturnValueOnce(lastChunk.promise)
      const keys = Array.from(
        { length: MAX_KEYS_PER_S3_DELETE * 2 + 1 },
        (_, index) => `key-${index}`
      )

      const deleting = createBackend().deleteObjectsDetailed('test-bucket', keys)
      expect(mockSend).toHaveBeenCalledTimes(3)
      lastChunk.resolve({
        $metadata: { httpStatusCode: 200, attempts: 1 },
        Errors: [{ Key: keys.at(-1), Code: 'AccessDenied', Message: 'denied' }],
      })
      firstChunk.resolve({
        $metadata: { httpStatusCode: 200, attempts: 1 },
        Deleted: keys.slice(0, MAX_KEYS_PER_S3_DELETE).map((Key) => ({ Key })),
      })

      const results = await deleting
      expect(results).toHaveLength(keys.length)
      expect(results.map(({ key }) => key)).toEqual(keys)
      expect(results.slice(0, MAX_KEYS_PER_S3_DELETE)).toEqual(
        keys.slice(0, MAX_KEYS_PER_S3_DELETE).map((key) => ({ key, outcome: 'DELETED' }))
      )
      expect(results.slice(MAX_KEYS_PER_S3_DELETE, -1)).toEqual(
        keys.slice(MAX_KEYS_PER_S3_DELETE, -1).map((key) => ({
          key,
          outcome: 'UNKNOWN',
          error: {
            code: ErrorCode.InternalError,
            message: 'connection reset',
            httpStatusCode: 500,
          },
        }))
      )
      expect(results.at(-1)).toEqual({
        key: keys.at(-1),
        outcome: 'FAILED',
        error: { code: 'AccessDenied', message: 'denied' },
      })
    })

    test('returns an empty result without issuing a request', async () => {
      await expect(createBackend().deleteObjectsDetailed('test-bucket', [])).resolves.toEqual([])
      expect(mockSend).not.toHaveBeenCalled()
    })
  })

  describe('headObject absence confirmation', () => {
    function s3Error(name: string, status: number) {
      return Object.assign(new Error(name), { name, $metadata: { httpStatusCode: status } })
    }

    async function failure(options?: HeadObjectOptions) {
      return createBackend()
        .headObject('test-bucket', 'legacy', null, options)
        .then(
          () => {
            throw new Error('Expected the failed HEAD to remain an error')
          },
          (error: unknown) => {
            if (!(error instanceof StorageBackendError)) throw error
            return error
          }
        )
    }

    test.each([
      ['not requested', undefined],
      ['disabled', { confirmMissing: false }],
    ] as const)('skips missing-object confirmation when %s', async (_label, options) => {
      const headError = s3Error('NotFound', 404)
      mockSend.mockRejectedValueOnce(headError)

      const error = await failure(options)

      expect(error.getOriginalError()).toBe(headError)
      expect(error.httpStatusCode).toBe(404)
      expect(isMissingBackendObject(error)).toBe(false)
      expect(mockSend).toHaveBeenCalledExactlyOnceWith(expect.any(HeadObjectCommand), {
        abortSignal: undefined,
      })
    })

    test.each([
      ['NoSuchKey', 404, true],
      ['NoSuchBucket', 404, false],
    ] as const)('requires an explicit missing key from GET: %s', async (name, status, absent) => {
      const confirmationError = s3Error(name, status)
      mockSend.mockRejectedValueOnce(s3Error('NotFound', 404))
      mockSend.mockRejectedValueOnce(confirmationError)

      const signal = AbortSignal.timeout(60_000)
      const error = await failure({ confirmMissing: true, signal })

      expect(mockSend.mock.calls[0][1]).toEqual({ abortSignal: signal })
      expect(isMissingBackendObject(error)).toBe(absent)
      expect(error).toMatchObject({ httpStatusCode: status })
      expect(error.getOriginalError()).toBe(confirmationError)
      expect(mockSend).toHaveBeenCalledTimes(2)
      expect(mockSend.mock.calls[1][0]).toBeInstanceOf(GetObjectCommand)
      expect(mockSend.mock.calls[1][0].input).toEqual({
        Bucket: 'test-bucket',
        Key: 'legacy',
        Range: 'bytes=0-0',
      })
      expect(mockSend.mock.calls[1][1]).toEqual({ abortSignal: expect.any(AbortSignal) })
    })

    test('bounds the confirmation GET by the caller signal and keeps the HEAD error when it aborts', async () => {
      const headError = s3Error('NotFound', 404)
      const controller = new AbortController()
      mockSend.mockRejectedValueOnce(headError)
      mockSend.mockImplementationOnce(
        (_command: unknown, { abortSignal }: { abortSignal: AbortSignal }) =>
          new Promise((_resolve, reject) => {
            abortSignal.addEventListener('abort', () =>
              reject(Object.assign(new Error('aborted'), { name: 'AbortError' }))
            )
          })
      )

      const pending = failure({ confirmMissing: true, signal: controller.signal })
      await vi.waitFor(() => expect(mockSend).toHaveBeenCalledTimes(2))
      expect(mockSend.mock.calls[1][1].abortSignal.aborted).toBe(false)
      controller.abort()
      const error = await pending

      expect(mockSend.mock.calls[1][1].abortSignal.aborted).toBe(true)
      expect(error.getOriginalError()).toBe(headError)
      expect(isMissingBackendObject(error)).toBe(false)
    })

    test.each([
      ['NotFound', 404],
      ['InvalidRange', 416],
      ['AccessDenied', 403],
      ['SlowDown', 503],
      ['NoSuchKey', 503],
      ['NoSuchBucket', 503],
    ] as const)('preserves the original HEAD error when GET returns %s', async (name, status) => {
      const headError = s3Error('NotFound', 404)
      mockSend.mockRejectedValueOnce(headError)
      mockSend.mockRejectedValueOnce(s3Error(name, status))

      const error = await failure({ confirmMissing: true })

      expect(error.getOriginalError()).toBe(headError)
      expect(error.httpStatusCode).toBe(404)
      expect(isMissingBackendObject(error)).toBe(false)
      expect(mockSend).toHaveBeenCalledTimes(2)
    })

    test.each(['NoSuchKey', 'NoSuchBucket'] as const)(
      'keeps explicit HEAD %s errors without another request',
      async (name) => {
        mockSend.mockRejectedValueOnce(s3Error(name, 404))

        const error = await failure({ confirmMissing: true })

        expect(isMissingBackendObject(error)).toBe(name === 'NoSuchKey')
        expect(mockSend).toHaveBeenCalledTimes(1)
      }
    )

    test.each([Buffer.from('present'), Buffer.alloc(0)])(
      'preserves an object that appears after HEAD and disposes its GET body',
      async (bytes) => {
        const body = Readable.from(bytes)
        mockSend.mockRejectedValueOnce(s3Error('NotFound', 404))
        mockSend.mockResolvedValueOnce({
          $metadata: { httpStatusCode: bytes.length === 0 ? 200 : 206 },
          Body: body,
        })

        const error = await failure({ confirmMissing: true })

        expect(isMissingBackendObject(error)).toBe(false)
        expect(body.destroyed).toBe(true)
      }
    )

    test('cancels a web stream if a compatible client returns one', async () => {
      const cancel = vi.fn()
      const body = new ReadableStream({ cancel })
      mockSend.mockRejectedValueOnce(s3Error('NotFound', 404))
      mockSend.mockResolvedValueOnce({ $metadata: { httpStatusCode: 206 }, Body: body })

      expect(isMissingBackendObject(await failure({ confirmMissing: true }))).toBe(false)
      expect(cancel).toHaveBeenCalledOnce()
    })

    test.each([false, true])(
      'bounds an unresponsive GET and preserves ambiguous absence (caller signal: %s)',
      async (withCallerSignal) => {
        const deadline = new AbortController()
        const caller = withCallerSignal ? new AbortController() : undefined
        const timeout = vi.spyOn(AbortSignal, 'timeout').mockReturnValueOnce(deadline.signal)
        const started = Promise.withResolvers<AbortSignal>()
        const headError = s3Error('NotFound', 404)
        mockSend.mockRejectedValueOnce(headError)
        mockSend.mockImplementationOnce(
          (_command: GetObjectCommand, { abortSignal }: { abortSignal: AbortSignal }) =>
            new Promise((_resolve, reject) => {
              abortSignal.addEventListener('abort', () => reject(abortSignal.reason), {
                once: true,
              })
              started.resolve(abortSignal)
            })
        )

        const pending = failure({ confirmMissing: true, signal: caller?.signal })
        try {
          const signal = await started.promise
          expect(signal.aborted).toBe(false)
          deadline.abort(new DOMException('Confirmation timed out', 'TimeoutError'))

          expect(timeout).toHaveBeenCalledWith(5000)
          expect(signal.aborted).toBe(true)
          if (caller) expect(caller.signal.aborted).toBe(false)
          const error = await pending
          expect(error.getOriginalError()).toBe(headError)
          expect(error.httpStatusCode).toBe(404)
          expect(isMissingBackendObject(error)).toBe(false)
        } finally {
          deadline.abort()
          caller?.abort()
          await pending
        }
      }
    )
  })

  describe('privateAssetUrl', () => {
    test('uses the primary S3 client when no private asset endpoint is configured', async () => {
      const backend = createBackend()

      await expect(backend.privateAssetUrl('test-bucket', 'test-key', undefined)).resolves.toBe(
        'http://signed.example.com/test-bucket/test-key'
      )

      const s3ClientMock = S3Client as unknown as Mock
      const defaultClient = s3ClientMock.mock.results[0].value
      expect(s3ClientMock).toHaveBeenCalledTimes(1)
      expect(getSignedUrl).toHaveBeenCalledWith(defaultClient, expect.any(GetObjectCommand), {
        expiresIn: 600,
      })
    })

    test('uses the private asset endpoint when signing private asset URLs', async () => {
      const backend = new S3Backend({
        region: 'us-east-1',
        endpoint: 'http://127.0.0.1:9000',
        privateAssetEndpoint: 'http://rustfs:9000',
        forcePathStyle: true,
      })

      await backend.privateAssetUrl('test-bucket', 'test-key', 'version-id')

      const s3ClientMock = S3Client as unknown as Mock
      expect(s3ClientMock).toHaveBeenCalledTimes(2)
      expect(s3ClientMock.mock.calls[0][0]).toMatchObject({
        endpoint: 'http://127.0.0.1:9000',
        forcePathStyle: true,
        region: 'us-east-1',
      })
      expect(s3ClientMock.mock.calls[1][0]).toMatchObject({
        endpoint: 'http://rustfs:9000',
        forcePathStyle: true,
        region: 'us-east-1',
      })

      const privateAssetClient = s3ClientMock.mock.results[1].value
      const privateAssetCommand = (getSignedUrl as Mock).mock.calls[0][1] as GetObjectCommand
      expect(privateAssetCommand.input).toMatchObject({
        Bucket: 'test-bucket',
        Key: withOptionalVersion('test-key', 'version-id'),
      })
      expect(getSignedUrl).toHaveBeenCalledWith(privateAssetClient, privateAssetCommand, {
        expiresIn: 600,
      })
    })
  })

  describe('copyObject', () => {
    test.each([
      ['PreconditionFailed', 412, ErrorCode.PreconditionFailed],
      ['AccessDenied', 403, ErrorCode.S3Error],
    ])('reports an upstream %s as %i with its error code', async (name, httpStatusCode, code) => {
      mockSend.mockRejectedValue(
        Object.assign(new Error('upstream'), { name, $metadata: { httpStatusCode } })
      )

      await expect(
        createBackend().copyObject('test-bucket', 'source', 'v1', 'destination', 'v2')
      ).rejects.toMatchObject({ code, httpStatusCode, message: name })
    })

    test('uses REPLACE metadata directive when metadata should be overwritten', async () => {
      mockSend.mockResolvedValue({
        CopyObjectResult: {
          ETag: '"copy-etag"',
          LastModified: new Date('2026-05-18T00:00:00Z'),
        },
        $metadata: {
          httpStatusCode: 200,
        },
      })

      const backend = createBackend()
      await backend.copyObject(
        'test-bucket',
        'source-key',
        'source-version',
        'destination-key',
        'destination-version',
        {
          cacheControl: 'max-age=999',
          contentEncoding: 'gzip',
          mimetype: 'image/gif',
        },
        undefined,
        { copyMetadata: false }
      )

      expect(mockSend).toHaveBeenCalledTimes(1)
      expect(mockSend.mock.calls[0][0]).toBeInstanceOf(CopyObjectCommand)
      const input = mockSend.mock.calls[0][0].input
      expect(input).toMatchObject({
        Bucket: 'test-bucket',
        Key: withOptionalVersion('destination-key', 'destination-version'),
        CacheControl: 'max-age=999',
        ContentEncoding: 'gzip',
        ContentType: 'image/gif',
        MetadataDirective: 'REPLACE',
      })
      expect(input.Metadata).toBeUndefined()
    })

    test('uses COPY metadata directive when metadata should be preserved', async () => {
      mockSend.mockResolvedValue({
        CopyObjectResult: {
          ETag: '"copy-etag"',
          LastModified: new Date('2026-05-18T00:00:00Z'),
        },
        $metadata: {
          httpStatusCode: 200,
        },
      })

      const backend = createBackend()
      await backend.copyObject(
        'test-bucket',
        'source-key',
        'source-version',
        'destination-key',
        'destination-version',
        {
          cacheControl: 'max-age=999',
          contentEncoding: 'gzip',
          mimetype: 'image/gif',
        },
        undefined,
        { copyMetadata: true }
      )

      expect(mockSend).toHaveBeenCalledTimes(1)
      expect(mockSend.mock.calls[0][0]).toBeInstanceOf(CopyObjectCommand)
      const input = mockSend.mock.calls[0][0].input
      expect(input).toMatchObject({
        Bucket: 'test-bucket',
        Key: withOptionalVersion('destination-key', 'destination-version'),
        MetadataDirective: 'COPY',
      })
      expect(input.CacheControl).toBeUndefined()
      expect(input.ContentEncoding).toBeUndefined()
      expect(input.ContentType).toBeUndefined()
      expect(input.Metadata).toBeUndefined()
    })

    test('url-encodes the copy source including special characters', async () => {
      mockSend.mockResolvedValue({
        CopyObjectResult: {
          ETag: '"copy-etag"',
          LastModified: new Date('2026-05-18T00:00:00Z'),
        },
        $metadata: {
          httpStatusCode: 200,
        },
      })

      const backend = createBackend()
      await backend.copyObject(
        'test-bucket',
        'folder/my file+1.txt',
        'source-version',
        'destination-key',
        'destination-version'
      )

      expect(mockSend.mock.calls[0][0]).toBeInstanceOf(CopyObjectCommand)
      expect(mockSend.mock.calls[0][0].input.CopySource).toBe(
        encodeURIComponent(
          `test-bucket/${withOptionalVersion('folder/my file+1.txt', 'source-version')}`
        )
      )
    })

    describe('sources larger than 5 GiB', () => {
      const FIVE_GIB = 5 * 1024 * 1024 * 1024
      const GIB = 1024 * 1024 * 1024
      const sourceSize = 6 * GIB + 7
      const copySource = encodeURIComponent(
        `test-bucket/${withOptionalVersion('source-key', 'source-version')}`
      )
      const destinationKey = withOptionalVersion('destination-key', 'destination-version')

      function mockMultipartCopy(headContentLength = sourceSize) {
        mockSend.mockImplementation(async (command) => {
          if (command instanceof HeadObjectCommand) {
            return {
              ContentType: 'video/mp4',
              CacheControl: 'max-age=3600',
              ContentEncoding: 'identity',
              ContentDisposition: 'attachment; filename="big.bin"',
              ContentLanguage: 'en',
              ContentLength: headContentLength,
              Metadata: { owner: 'source-owner' },
              ETag: '"source-etag"',
              LastModified: new Date('2026-05-18T00:00:00Z'),
              $metadata: { httpStatusCode: 200 },
            }
          }
          if (command instanceof CopyObjectCommand) {
            return {
              CopyObjectResult: {
                ETag: '"copy-etag"',
                LastModified: new Date('2026-05-18T00:00:00Z'),
              },
              $metadata: { httpStatusCode: 200 },
            }
          }
          if (command instanceof CreateMultipartUploadCommand) {
            return { UploadId: 'copy-upload', $metadata: { httpStatusCode: 200 } }
          }
          if (command instanceof UploadPartCopyCommand) {
            return {
              CopyPartResult: { ETag: `"part-${command.input.PartNumber}"` },
              $metadata: { httpStatusCode: 200 },
            }
          }
          if (command instanceof CompleteMultipartUploadCommand) {
            return {
              ETag: '"multipart-etag-7"',
              LastModified: new Date('2026-05-18T00:00:00Z'),
              $metadata: { httpStatusCode: 200 },
            }
          }
          throw new Error(`unexpected command ${command.constructor.name}`)
        })
      }

      function sentCommands<T>(type: new (...args: never[]) => T): T[] {
        return mockSend.mock.calls.map(([command]) => command).filter((c) => c instanceof type)
      }

      test('copies a source of exactly 5 GiB with a single CopyObject', async () => {
        mockSend.mockResolvedValue({
          CopyObjectResult: { ETag: '"copy-etag"' },
          $metadata: { httpStatusCode: 200 },
        })

        await createBackend().copyObject(
          'test-bucket',
          'source-key',
          'source-version',
          'destination-key',
          'destination-version',
          undefined,
          undefined,
          { sourceSize: FIVE_GIB }
        )

        expect(mockSend).toHaveBeenCalledTimes(1)
        expect(mockSend.mock.calls[0][0]).toBeInstanceOf(CopyObjectCommand)
      })

      test('uses a multipart copy that preserves the source metadata', async () => {
        mockMultipartCopy()

        const result = await createBackend().copyObject(
          'test-bucket',
          'source-key',
          'source-version',
          'destination-key',
          'destination-version',
          undefined,
          { ifMatch: '"source-etag"' },
          { sourceSize }
        )

        expect(sentCommands(CopyObjectCommand)).toHaveLength(0)
        expect(sentCommands(HeadObjectCommand)[0].input).toMatchObject({
          Bucket: 'test-bucket',
          Key: withOptionalVersion('source-key', 'source-version'),
        })
        expect(sentCommands(CreateMultipartUploadCommand)[0].input).toMatchObject({
          Bucket: 'test-bucket',
          Key: destinationKey,
          ContentType: 'video/mp4',
          CacheControl: 'max-age=3600',
          ContentEncoding: 'identity',
          ContentDisposition: 'attachment; filename="big.bin"',
          ContentLanguage: 'en',
          Metadata: { owner: 'source-owner' },
        })

        const parts = sentCommands(UploadPartCopyCommand).map(({ input }) => input)
        parts.sort((a, b) => (a.PartNumber ?? 0) - (b.PartNumber ?? 0))
        expect(parts.map((part) => part.CopySourceRange)).toEqual([
          `bytes=0-${GIB - 1}`,
          `bytes=${GIB}-${2 * GIB - 1}`,
          `bytes=${2 * GIB}-${3 * GIB - 1}`,
          `bytes=${3 * GIB}-${4 * GIB - 1}`,
          `bytes=${4 * GIB}-${5 * GIB - 1}`,
          `bytes=${5 * GIB}-${6 * GIB - 1}`,
          `bytes=${6 * GIB}-${sourceSize - 1}`,
        ])
        for (const part of parts) {
          expect(part).toMatchObject({
            Bucket: 'test-bucket',
            Key: destinationKey,
            UploadId: 'copy-upload',
            CopySource: copySource,
            CopySourceIfMatch: '"source-etag"',
          })
        }

        expect(sentCommands(CompleteMultipartUploadCommand)[0].input).toMatchObject({
          Bucket: 'test-bucket',
          Key: destinationKey,
          UploadId: 'copy-upload',
          MultipartUpload: {
            Parts: Array.from({ length: 7 }, (_, i) => ({
              PartNumber: i + 1,
              ETag: `"part-${i + 1}"`,
            })),
          },
        })
        expect(result).toMatchObject({ httpStatusCode: 200, eTag: '"multipart-etag-7"' })
      })

      test('applies replacement metadata to the multipart copy', async () => {
        mockMultipartCopy()

        await createBackend().copyObject(
          'test-bucket',
          'source-key',
          'source-version',
          'destination-key',
          'destination-version',
          { cacheControl: 'no-cache', mimetype: 'application/zip' },
          undefined,
          { copyMetadata: false, sourceSize }
        )

        const create = sentCommands(CreateMultipartUploadCommand)[0].input
        expect(create).toMatchObject({
          Key: destinationKey,
          ContentType: 'application/zip',
          CacheControl: 'no-cache',
        })
        expect(create.ContentEncoding).toBeUndefined()
        expect(create.Metadata).toBeUndefined()
      })

      test('takes the part ranges from the source length, not the stored size', async () => {
        mockMultipartCopy(6 * GIB + 100)

        await createBackend().copyObject(
          'test-bucket',
          'source-key',
          'source-version',
          'destination-key',
          'destination-version',
          undefined,
          undefined,
          { sourceSize }
        )

        const ranges = sentCommands(UploadPartCopyCommand).map(({ input }) => input.CopySourceRange)
        expect(ranges).toContain(`bytes=${6 * GIB}-${6 * GIB + 99}`)
        expect(ranges).toHaveLength(7)
      })

      test('aborts the multipart copy when a part fails', async () => {
        mockMultipartCopy()
        const fallback = mockSend.getMockImplementation()!
        mockSend.mockImplementation(async (command) => {
          if (command instanceof UploadPartCopyCommand && command.input.PartNumber === 3) {
            throw Object.assign(new Error('upstream'), {
              name: 'PreconditionFailed',
              $metadata: { httpStatusCode: 412 },
            })
          }
          if (command instanceof AbortMultipartUploadCommand) {
            return { $metadata: { httpStatusCode: 204 } }
          }
          return fallback(command)
        })

        await expect(
          createBackend().copyObject(
            'test-bucket',
            'source-key',
            'source-version',
            'destination-key',
            'destination-version',
            undefined,
            undefined,
            { sourceSize }
          )
        ).rejects.toMatchObject({ code: ErrorCode.PreconditionFailed, httpStatusCode: 412 })

        expect(sentCommands(CompleteMultipartUploadCommand)).toHaveLength(0)
        expect(sentCommands(AbortMultipartUploadCommand)[0].input).toMatchObject({
          Bucket: 'test-bucket',
          Key: destinationKey,
          UploadId: 'copy-upload',
        })
      })

      test('returns the destination last modified date from the head readback', async () => {
        mockMultipartCopy()

        const result = await createBackend().copyObject(
          'test-bucket',
          'source-key',
          'source-version',
          'destination-key',
          'destination-version',
          undefined,
          undefined,
          { sourceSize }
        )

        expect(result.lastModified).toEqual(new Date('2026-05-18T00:00:00Z'))
        expect(result.eTag).toBe('"multipart-etag-7"')
      })

      test('falls back to now when the destination head readback fails', async () => {
        mockSend.mockImplementation(async (command) => {
          if (command instanceof HeadObjectCommand) {
            if (sentCommands(CompleteMultipartUploadCommand).length === 0) {
              return {
                ContentType: 'video/mp4',
                ContentLength: sourceSize,
                $metadata: { httpStatusCode: 200 },
              }
            }
            throw new Error('head readback failed')
          }
          if (command instanceof CreateMultipartUploadCommand) {
            return { UploadId: 'copy-upload', $metadata: { httpStatusCode: 200 } }
          }
          if (command instanceof UploadPartCopyCommand) {
            return {
              CopyPartResult: { ETag: `"part-${command.input.PartNumber}"` },
              $metadata: { httpStatusCode: 200 },
            }
          }
          if (command instanceof CompleteMultipartUploadCommand) {
            return { ETag: '"multipart-etag-7"', $metadata: { httpStatusCode: 200 } }
          }
          if (command instanceof AbortMultipartUploadCommand) {
            return { $metadata: { httpStatusCode: 204 } }
          }
          throw new Error(`unexpected command ${command.constructor.name}`)
        })

        const before = Date.now()
        const result = await createBackend().copyObject(
          'test-bucket',
          'source-key',
          'source-version',
          'destination-key',
          'destination-version',
          undefined,
          undefined,
          { sourceSize }
        )
        const after = Date.now()

        expect(result.httpStatusCode).toBe(200)
        expect(result.eTag).toBe('"multipart-etag-7"')
        expect(result.lastModified?.getTime()).toBeGreaterThanOrEqual(before)
        expect(result.lastModified?.getTime()).toBeLessThanOrEqual(after)
      })

      test('copies with a conditional CopyObject when the source shrank to zero bytes', async () => {
        mockMultipartCopy(0)
        const ifUnmodifiedSince = new Date('2026-05-17T00:00:00Z')

        const result = await createBackend().copyObject(
          'test-bucket',
          'source-key',
          'source-version',
          'destination-key',
          'destination-version',
          undefined,
          { ifMatch: '"source-etag"', ifUnmodifiedSince },
          { sourceSize }
        )

        expect(sentCommands(CreateMultipartUploadCommand)).toHaveLength(0)
        expect(sentCommands(UploadPartCopyCommand)).toHaveLength(0)
        expect(sentCommands(PutObjectCommand)).toHaveLength(0)
        expect(sentCommands(CopyObjectCommand)[0].input).toMatchObject({
          Bucket: 'test-bucket',
          Key: destinationKey,
          CopySource: copySource,
          CopySourceIfMatch: '"source-etag"',
          CopySourceIfUnmodifiedSince: ifUnmodifiedSince,
          MetadataDirective: 'COPY',
        })
        expect(result.eTag).toBe('"copy-etag"')
      })

      test('fails the copy when a part response has no ETag', async () => {
        mockSend.mockImplementation(async (command) => {
          if (command instanceof HeadObjectCommand) {
            return {
              ContentType: 'video/mp4',
              ContentLength: sourceSize,
              $metadata: { httpStatusCode: 200 },
            }
          }
          if (command instanceof CreateMultipartUploadCommand) {
            return { UploadId: 'copy-upload', $metadata: { httpStatusCode: 200 } }
          }
          if (command instanceof UploadPartCopyCommand) {
            return { CopyPartResult: {}, $metadata: { httpStatusCode: 200 } }
          }
          if (command instanceof AbortMultipartUploadCommand) {
            return { $metadata: { httpStatusCode: 204 } }
          }
          throw new Error(`unexpected command ${command.constructor.name}`)
        })

        await expect(
          createBackend().copyObject(
            'test-bucket',
            'source-key',
            'source-version',
            'destination-key',
            'destination-version',
            undefined,
            undefined,
            { sourceSize }
          )
        ).rejects.toMatchObject({ httpStatusCode: 500 })

        expect(sentCommands(CompleteMultipartUploadCommand)).toHaveLength(0)
        expect(sentCommands(AbortMultipartUploadCommand)).toHaveLength(1)
      })
    })
  })

  describe('uploadPartCopy', () => {
    test('url-encodes the copy source including special characters', async () => {
      mockSend.mockResolvedValue({
        CopyPartResult: {
          ETag: '"part-etag"',
          LastModified: new Date('2026-05-18T00:00:00Z'),
        },
      })

      const backend = createBackend()
      const result = await backend.uploadPartCopy(
        'test-bucket',
        'dest-key',
        'dest-version',
        'upload-id',
        1,
        'folder/my file+1.txt',
        'source-version',
        { fromByte: 0, toByte: 9 }
      )

      expect(result).toEqual({
        eTag: '"part-etag"',
        lastModified: new Date('2026-05-18T00:00:00Z'),
      })
      expect(mockSend).toHaveBeenCalledTimes(1)
      expect(mockSend.mock.calls[0][0]).toBeInstanceOf(UploadPartCopyCommand)
      expect(mockSend.mock.calls[0][0].input).toMatchObject({
        Bucket: 'test-bucket',
        Key: withOptionalVersion('dest-key', 'dest-version'),
        UploadId: 'upload-id',
        PartNumber: 1,
        CopySource: encodeURIComponent(
          `test-bucket/${withOptionalVersion('folder/my file+1.txt', 'source-version')}`
        ),
        CopySourceRange: 'bytes=0-9',
      })
    })
  })

  describe('uploadObject', () => {
    test('uses PutObject for known-size uploads within the single-request limit', async () => {
      mockSend.mockResolvedValue({
        ETag: '"put-etag"',
        $metadata: {
          httpStatusCode: 200,
        },
      })

      const backend = createBackend()
      const result = await backend.uploadObject(
        'test-bucket',
        'test-key',
        undefined,
        Readable.from(['hello']),
        'text/plain',
        'max-age=60',
        undefined,
        5,
        'gzip'
      )

      expect(mockSend).toHaveBeenCalledTimes(1)
      expect(mockSend.mock.calls[0][0]).toBeInstanceOf(PutObjectCommand)
      expect(mockSend.mock.calls[0][0].input).toMatchObject({
        Bucket: 'test-bucket',
        Key: 'test-key',
        ContentType: 'text/plain',
        CacheControl: 'max-age=60',
        ContentEncoding: 'gzip',
        ContentLength: 5,
      })
      expect(Upload).not.toHaveBeenCalled()
      expect(result).toMatchObject({
        httpStatusCode: 200,
        cacheControl: 'max-age=60',
        contentEncoding: 'gzip',
        eTag: '"put-etag"',
        mimetype: 'text/plain',
        contentLength: 5,
        size: 5,
      })
    })

    test('uses PutObject for zero-byte uploads when content length is known', async () => {
      mockSend.mockResolvedValue({
        ETag: '"empty-etag"',
        $metadata: {
          httpStatusCode: 200,
        },
      })

      const backend = createBackend()
      const result = await backend.uploadObject(
        'test-bucket',
        'empty-key',
        undefined,
        Readable.from([]),
        'application/octet-stream',
        'no-cache',
        undefined,
        0
      )

      expect(mockSend).toHaveBeenCalledTimes(1)
      expect(mockSend.mock.calls[0][0]).toBeInstanceOf(PutObjectCommand)
      expect(mockSend.mock.calls[0][0].input).toMatchObject({
        Bucket: 'test-bucket',
        Key: 'empty-key',
        ContentType: 'application/octet-stream',
        CacheControl: 'no-cache',
        ContentLength: 0,
      })
      expect(Upload).not.toHaveBeenCalled()
      expect(result).toMatchObject({
        httpStatusCode: 200,
        cacheControl: 'no-cache',
        eTag: '"empty-etag"',
        mimetype: 'application/octet-stream',
        contentLength: 0,
        size: 0,
      })
    })

    test('falls back to multipart upload when content length exceeds the single-request limit', async () => {
      const overLimit = MAX_PUT_OBJECT_SIZE + 1
      const lastModified = new Date('2024-01-01T00:00:00.000Z')

      mockUploadDone.mockImplementationOnce(async (instance) => {
        instance.emit('httpUploadProgress', { loaded: 1 })
        return {
          ETag: '"multipart-etag"',
          $metadata: {
            httpStatusCode: 200,
          },
        }
      })
      mockSend.mockResolvedValueOnce({
        CacheControl: 'max-age=60',
        ContentEncoding: 'br',
        ContentType: 'text/plain',
        ContentLength: overLimit,
        ETag: '"head-etag"',
        LastModified: lastModified,
        $metadata: {
          httpStatusCode: 200,
        },
      })

      const backend = createBackend()
      const result = await backend.uploadObject(
        'test-bucket',
        'test-key',
        undefined,
        Readable.from(['hello']),
        'text/plain',
        'max-age=60',
        undefined,
        overLimit,
        'gzip'
      )

      expect(Upload).toHaveBeenCalledTimes(1)
      expect(getConfig().storageS3UploadPartSize).toBe(DEFAULT_S3_UPLOAD_PART_SIZE)
      expect(uploadInstances[0].options.partSize).toBe(getConfig().storageS3UploadPartSize)
      expect(uploadInstances[0].options.queueSize).toBe(getConfig().storageS3UploadQueueSize)
      expect(
        (uploadInstances[0].options as { params?: { ContentEncoding?: string } }).params
      ).toMatchObject({ ContentEncoding: 'gzip' })
      expect(mockSend).toHaveBeenCalledTimes(1)
      expect(mockSend.mock.calls[0][0]).toBeInstanceOf(HeadObjectCommand)
      expect(result).toMatchObject({
        httpStatusCode: 200,
        cacheControl: 'max-age=60',
        contentEncoding: 'br',
        eTag: '"head-etag"',
        mimetype: 'text/plain',
        contentLength: overLimit,
        size: overLimit,
        lastModified,
      })
    })

    test('uses multipart upload when content length is unknown', async () => {
      const backend = createBackend()
      const result = await backend.uploadObject(
        'test-bucket',
        'test-key',
        undefined,
        Readable.from(['hello']),
        'text/plain',
        'max-age=60',
        undefined,
        undefined,
        'gzip'
      )

      expect(Upload).toHaveBeenCalledTimes(1)
      expect(getConfig().storageS3UploadPartSize).toBe(DEFAULT_S3_UPLOAD_PART_SIZE)
      expect(uploadInstances[0].options.partSize).toBe(getConfig().storageS3UploadPartSize)
      expect(uploadInstances[0].options.queueSize).toBe(getConfig().storageS3UploadQueueSize)
      expect(mockSend).not.toHaveBeenCalled()
      expect(result).toMatchObject({
        httpStatusCode: 200,
        cacheControl: 'max-age=60',
        contentEncoding: 'gzip',
        eTag: '"multipart-etag"',
        mimetype: 'text/plain',
        contentLength: 0,
        size: 0,
      })
    })

    test('maps PutObject abort errors to AbortedTerminate', async () => {
      mockSend.mockRejectedValueOnce(Object.assign(new Error('aborted'), { name: 'AbortError' }))

      const backend = createBackend()

      try {
        await backend.uploadObject(
          'test-bucket',
          'test-key',
          undefined,
          Readable.from(['hello']),
          'text/plain',
          'max-age=60',
          undefined,
          5
        )
        throw new Error('Expected uploadObject to throw')
      } catch (error) {
        expect(isStorageError(ErrorCode.AbortedTerminate, error)).toBe(true)
        expect((error as Error).message).toBe('Upload was aborted')
      }
    })
  })

  describe('abortMultipartUpload', () => {
    async function createHttpBackend(respond: (res: http.ServerResponse) => void) {
      const { S3Client: RealS3Client } =
        await vi.importActual<typeof import('@aws-sdk/client-s3')>('@aws-sdk/client-s3')
      const server = http.createServer((req, res) => {
        req.resume()
        req.on('end', () => respond(res))
      })
      server.listen(0, '127.0.0.1')
      await once(server, 'listening')
      onTestFinished(async () => {
        server.closeAllConnections()
        await new Promise<void>((resolve) => server.close(() => resolve()))
      })

      const backend = createBackend()
      onTestFinished(() => backend.close())

      backend.client = new RealS3Client({
        region: 'us-east-1',
        endpoint: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
        forcePathStyle: true,
        maxAttempts: 1,
        credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
      })
      onTestFinished(() => backend.client.destroy())
      return backend
    }

    test.each(['version-123', undefined])('sends the S3 key for version %s', async (version) => {
      const backend = createBackend()
      const key = 'test-folder/test-object.txt'

      await backend.abortMultipartUpload('test-bucket', key, 'test-upload-id', version)

      expect(mockSend).toHaveBeenCalledExactlyOnceWith(expect.any(AbortMultipartUploadCommand), {
        abortSignal: undefined,
      })
      expect(mockSend.mock.calls[0][0].input).toMatchObject({
        Bucket: 'test-bucket',
        Key: version ? `${key}${SEPARATOR}${version}` : key,
        UploadId: 'test-upload-id',
      })
    })

    test('forwards AbortSignal to the S3 client', async () => {
      const backend = createBackend()
      const controller = new AbortController()

      await backend.abortMultipartUpload('test-bucket', 'test-key', 'upload-1', 'v1', {
        signal: controller.signal,
      })

      expect(mockSend).toHaveBeenCalledExactlyOnceWith(expect.any(AbortMultipartUploadCommand), {
        abortSignal: controller.signal,
      })
    })

    test('fails fast without calling the S3 client when AbortSignal is already aborted', async () => {
      const backend = createBackend()
      const reason = new DOMException('timed out', 'TimeoutError')

      await expect(
        backend.abortMultipartUpload('test-bucket', 'test-key', 'upload-1', 'v1', {
          signal: AbortSignal.abort(reason),
        })
      ).rejects.toBe(reason)
      expect(mockSend).not.toHaveBeenCalled()
    })

    test.each([
      { status: 404, code: 'NoSuchUpload', expectedMissing: true },
      { status: 503, code: 'NoSuchUpload', expectedMissing: false },
      { status: 404, code: 'NoSuchKey', expectedMissing: false },
    ])(
      'classifies real SDK HTTP $status $code responses via isMissingBackendMultipartUpload=$expectedMissing',
      async ({ status, code, expectedMissing }) => {
        const backend = await createHttpBackend((res) => {
          res.writeHead(status, { 'content-type': 'application/xml' })
          res.end(`<Error><Code>${code}</Code><Message>${code}</Message></Error>`)
        })

        const pending = backend.abortMultipartUpload('bucket', 'key', 'upload-1', 'v1')
        await expect(pending).rejects.toMatchObject({
          name: code,
          $metadata: { httpStatusCode: status },
        })
        await expect(pending).rejects.toSatisfy(
          (error) => isMissingBackendMultipartUpload(error) === expectedMissing
        )
      }
    )

    test.each(['AbortError', 'TimeoutError'])(
      'propagates the SDK AbortError and original %s when cancelled in flight',
      async (name) => {
        const controller = new AbortController()
        const reason = new DOMException('lease expiring', name)
        const backend = await createHttpBackend(() => controller.abort(reason))

        const pending = backend.abortMultipartUpload('bucket', 'key', 'upload-1', 'v1', {
          signal: controller.signal,
        })
        await expect(pending).rejects.toMatchObject({ name: 'AbortError' })
        await expect(pending).rejects.toSatisfy((error) => error.cause === reason)
      }
    )
  })
})
