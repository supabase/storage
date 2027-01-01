import { createHash } from 'node:crypto'
import fs from 'node:fs'
import * as fsp from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import {
  GetObjectCommand,
  type HeadObjectCommandInput,
  NoSuchKey,
  S3Client,
} from '@aws-sdk/client-s3'
import { decrypt, encrypt } from '@internal/auth'
import { ERRORS, ErrorCode, StorageBackendError } from '@internal/errors'
import { removePath } from '@internal/fs'
import { GATEWAY_ENCODING_HEADER } from '@internal/http/content-encoding'
import { MAX_HEADER_NAME_LENGTH, MAX_HEADER_VALUE_LENGTH } from '@internal/http/header'
import { logSchema } from '@internal/monitoring'
import { S3ProtocolHandler } from '@storage/protocols/s3/s3-handler'
import * as xattr from 'fs-xattr'
import { DatabaseError } from 'pg'
import { Readable } from 'stream'
import * as config from '../../../config'
import { FileBackend, withOptionalVersion } from '../../backend'
import type { ObjectMetadata, ObjectResponse, StorageBackendAdapter } from '../../backend/adapter'
import { DBError } from '../../database/errors'
import { ObjectAdminDelete, ObjectCreatedPostEvent, ObjectCreatedPutEvent } from '../../events'
import { TenantLocation } from '../../locator'
import { getInvalidRangeObjectSize } from '../../range'
import type { S3MultipartUpload, S3PartUploadSize } from '../../schemas'
import { Storage } from '../../storage'
import { Uploader } from '../../uploader'

vi.mock('fs-xattr', () => ({
  setAttributeSync: vi.fn(),
  getAttributeSync: vi.fn(),
  removeAttributeSync: vi.fn(),
}))

describe('S3ProtocolHandler.getBucketLocation', () => {
  it('returns an empty location constraint when the storage region is not configured', async () => {
    const configured = config.getConfig()
    vi.resetModules()
    vi.doMock('../../../config', () => ({
      ...config,
      getConfig: () => ({ ...configured, storageS3Region: undefined }),
    }))

    try {
      const { S3ProtocolHandler: UnconfiguredRegionHandler } = await import('./s3-handler')
      const handler = new UnconfiguredRegionHandler({} as never, 'tenant-id')

      await expect(handler.getBucketLocation()).resolves.toEqual({
        responseBody: { LocationConstraint: '' },
      })
    } finally {
      vi.doUnmock('../../../config')
      vi.resetModules()
    }
  })
})

describe('S3ProtocolHandler.listBuckets', () => {
  it('omits BucketRegion and ignores the bucket-region filter when the storage region is not configured', async () => {
    const configured = config.getConfig()
    vi.resetModules()
    vi.doMock('../../../config', () => ({
      ...config,
      getConfig: () => ({ ...configured, storageS3Region: undefined }),
    }))

    try {
      const { S3ProtocolHandler: UnconfiguredRegionHandler } = await import('./s3-handler')
      const listBuckets = vi
        .fn()
        .mockResolvedValue([{ name: 'logs-a', created_at: '2026-01-01T00:00:00.000Z' }])
      const handler = new UnconfiguredRegionHandler({ listBuckets } as never, 'tenant-id')

      await expect(handler.listBuckets({ BucketRegion: 'eu-west-1' })).resolves.toStrictEqual({
        responseBody: {
          ListAllMyBucketsResult: {
            Buckets: { Bucket: [{ Name: 'logs-a', CreationDate: '2026-01-01T00:00:00.000Z' }] },
          },
        },
      })
      expect(listBuckets).toHaveBeenCalledOnce()
    } finally {
      vi.doUnmock('../../../config')
      vi.resetModules()
    }
  })
})

describe.each(['HEAD', 'GET'] as const)('S3 %s user metadata', (method) => {
  it.each([
    {
      name: 'combines case-insensitive keys, including empty values and commas',
      metadata: { Title: '', TITLE: 'first,second', title: 'last', color: 'blue' },
      expected: { 'x-amz-meta-title': ',first,second,last', 'x-amz-meta-color': 'blue' },
    },
    {
      name: 'counts invalid entries and preserves valid collisions',
      metadata: { Title: 'first', title: 'line\nbreak', TITLE: 'last', invalid: 42 },
      expected: { 'x-amz-meta-title': 'first,last', 'x-amz-missing-meta': 2 },
    },
    {
      name: 'counts a combined value exceeding the header limit as missing',
      metadata: { Title: 'a'.repeat(MAX_HEADER_VALUE_LENGTH - 1), title: 'b' },
      expected: {
        'x-amz-meta-title': 'a'.repeat(MAX_HEADER_VALUE_LENGTH - 1),
        'x-amz-missing-meta': 1,
      },
    },
  ])('$name', async ({ metadata, expected }) => {
    const objectMetadata = {
      cacheControl: 'no-cache',
      contentLength: 0,
      eTag: '"etag"',
      lastModified: new Date('2026-01-01T00:00:00Z'),
      mimetype: 'text/plain',
      size: 0,
    }
    const handler = new S3ProtocolHandler(
      {
        from: () => ({
          findObject: async () => ({ metadata: objectMetadata, user_metadata: metadata }),
        }),
        backend: { getObject: async () => ({ httpStatusCode: 200, metadata: objectMetadata }) },
        location: { getRootLocation: () => 'root', getKeyLocation: () => 'key' },
      } as never,
      'tenant'
    )
    const command = { Bucket: 'bucket', Key: 'key' }
    const result =
      method === 'HEAD' ? await handler.dbHeadObject(command) : await handler.getObject(command)

    expect(result.headers).toMatchObject(expected)
    if (!('x-amz-missing-meta' in expected)) {
      expect(result.headers).not.toHaveProperty('x-amz-missing-meta')
    }
  })
})

describe('S3ProtocolHandler.getObjectAttributes', () => {
  const findObject = vi.fn()
  const handler = new S3ProtocolHandler({ from: () => ({ findObject }) } as never, 'tenant')

  beforeEach(() => {
    findObject.mockReset().mockResolvedValue({
      metadata: { size: '0', eTag: '"etag"' },
      updated_at: '2026-01-01T00:00:00Z',
      version: 'version-1',
      is_versioned: true,
    })
  })

  it('returns only requested attributes and the current version header', async () => {
    const result = await handler.getObjectAttributes({
      Bucket: 'bucket',
      Key: 'key',
      ObjectAttributes: ['ObjectSize', 'ETag'],
    })
    expect(result).toEqual({
      headers: {
        'last-modified': 'Thu, 01 Jan 2026 00:00:00 GMT',
        'x-amz-version-id': 'version-1',
      },
      responseBody: { GetObjectAttributesResponse: { ETag: 'etag', ObjectSize: 0 } },
    })
    expect(findObject).toHaveBeenCalledWith('key', 'metadata,updated_at,version,is_versioned')
  })

  it('omits the internal version for an unversioned object', async () => {
    findObject.mockResolvedValue({
      metadata: { size: 3 },
      is_versioned: false,
      version: 'internal',
    })
    const result = await handler.getObjectAttributes({
      Bucket: 'bucket',
      Key: 'key',
      ObjectAttributes: ['StorageClass'],
    })
    expect(result.headers).not.toHaveProperty('x-amz-version-id')
    expect(result.responseBody.GetObjectAttributesResponse).toEqual({ StorageClass: 'STANDARD' })
  })

  it.each(['version-1', 'null', ''])(
    'rejects version selector %j before lookup',
    async (version) => {
      await expect(
        handler.getObjectAttributes({
          Bucket: 'bucket',
          Key: 'key',
          ObjectAttributes: ['ObjectSize'],
          VersionId: version,
        })
      ).rejects.toMatchObject({ code: ErrorCode.NotSupported })
      expect(findObject).not.toHaveBeenCalled()
    }
  )

  it('omits unavailable Checksum and ObjectParts and orders elements like S3', async () => {
    const result = await handler.getObjectAttributes({
      Bucket: 'bucket',
      Key: 'key',
      ObjectAttributes: ['ETag', 'Checksum', 'ObjectParts', 'StorageClass', 'ObjectSize'],
    })
    const body = result.responseBody.GetObjectAttributesResponse
    expect(body).toEqual({ ETag: 'etag', StorageClass: 'STANDARD', ObjectSize: 0 })
    expect(Object.keys(body)).toEqual(['ETag', 'StorageClass', 'ObjectSize'])
  })

  it('rejects invalid or missing attribute lists', async () => {
    await expect(
      handler.getObjectAttributes({ Bucket: 'bucket', Key: 'key' })
    ).rejects.toMatchObject({
      code: ErrorCode.MissingParameter,
    })
    await expect(
      handler.getObjectAttributes({
        Bucket: 'bucket',
        Key: 'key',
        ObjectAttributes: ['invalid'],
      })
    ).rejects.toMatchObject({ code: ErrorCode.InvalidArgument })
  })

  it('uses backend metadata for Iceberg', async () => {
    const headObject = vi
      .fn()
      .mockResolvedValue({ size: 4, eTag: '"abc"', lastModified: new Date('2026-01-01Z') })
    const icebergHandler = new S3ProtocolHandler({ backend: { headObject } } as never, 'tenant')
    const result = await icebergHandler.getObjectAttributes(
      {
        Bucket: 'physical',
        Key: 'key',
        ObjectAttributes: ['ObjectSize'],
      },
      { iceberg: true }
    )
    expect(headObject).toHaveBeenCalledWith('physical', 'key', undefined)
    expect(result.responseBody.GetObjectAttributesResponse).toEqual({ ObjectSize: 4 })
  })
})

describe('S3ProtocolHandler.dbHeadObject', () => {
  it('emits empty user metadata values as valid S3 metadata headers', async () => {
    const findObject = vi.fn().mockResolvedValue({
      created_at: '2026-06-25T00:00:00.000Z',
      metadata: {
        eTag: '"etag"',
        contentEncoding: 'gzip',
        mimetype: 'text/plain',
        size: '0',
      },
      updated_at: '2026-06-25T00:00:00.000Z',
      user_metadata: {
        color: 'blue',
        empty: '',
      },
    })
    const storage = {
      from: vi.fn(() => ({
        findObject,
      })),
    }
    const handler = new S3ProtocolHandler(storage as never, 'tenant-id')

    const response = await handler.dbHeadObject({
      Bucket: 'bucket',
      Key: 'object.txt',
    })

    expect(response.headers).toMatchObject({
      'content-encoding': 'gzip',
      'x-amz-meta-color': 'blue',
      'x-amz-meta-empty': '',
    })
    expect(response.headers).not.toHaveProperty('x-amz-missing-meta')
  })

  it('counts metadata as missing when the emitted S3 metadata header name is too long', async () => {
    const prefix = 'x-amz-meta-'
    const key = 'a'.repeat(MAX_HEADER_NAME_LENGTH - prefix.length + 1)
    const findObject = vi.fn().mockResolvedValue({
      created_at: '2026-06-25T00:00:00.000Z',
      metadata: {
        eTag: '"etag"',
        mimetype: 'text/plain',
        size: '0',
      },
      updated_at: '2026-06-25T00:00:00.000Z',
      user_metadata: {
        [key]: 'value',
      },
    })
    const storage = {
      from: vi.fn(() => ({
        findObject,
      })),
    }
    const handler = new S3ProtocolHandler(storage as never, 'tenant-id')

    const response = await handler.dbHeadObject({
      Bucket: 'bucket',
      Key: 'object.txt',
    })

    expect(response.headers).toHaveProperty('x-amz-missing-meta', 1)
    expect(response.headers).not.toHaveProperty(prefix + key)
  })

  it('counts empty user metadata keys as missing', async () => {
    const findObject = vi.fn().mockResolvedValue({
      created_at: '2026-06-25T00:00:00.000Z',
      metadata: {
        eTag: '"etag"',
        mimetype: 'text/plain',
        size: '0',
      },
      updated_at: '2026-06-25T00:00:00.000Z',
      user_metadata: {
        '': 'value',
        color: 'blue',
      },
    })
    const storage = {
      from: vi.fn(() => ({
        findObject,
      })),
    }
    const handler = new S3ProtocolHandler(storage as never, 'tenant-id')

    const response = await handler.dbHeadObject({
      Bucket: 'bucket',
      Key: 'object.txt',
    })

    expect(response.headers).toMatchObject({
      'x-amz-meta-color': 'blue',
      'x-amz-missing-meta': 1,
    })
    expect(response.headers).not.toHaveProperty('x-amz-meta-')
  })

  it('emits Content-Length 0 for zero-byte objects stored with a numeric size', async () => {
    const findObject = vi.fn().mockResolvedValue({
      created_at: '2026-06-25T00:00:00.000Z',
      metadata: {
        eTag: '"etag"',
        mimetype: 'text/plain',
        size: 0,
      },
      updated_at: '2026-06-25T00:00:00.000Z',
    })
    const storage = {
      from: vi.fn(() => ({
        findObject,
      })),
    }
    const handler = new S3ProtocolHandler(storage as never, 'tenant-id')

    const response = await handler.dbHeadObject({
      Bucket: 'bucket',
      Key: 'empty.txt',
    })

    expect(response.headers['content-length']).toBe('0')
  })

  it('evaluates conditional headers with RFC 9110 precedence', async () => {
    const findObject = vi.fn().mockResolvedValue({
      created_at: '2026-06-25T00:00:00.000Z',
      metadata: {
        cacheControl: 'public, max-age=60',
        contentEncoding: 'gzip',
        eTag: '"current-etag"',
        mimetype: 'text/plain',
        size: 12,
      },
      updated_at: '2026-06-25T12:00:00.000Z',
    })
    const handler = new S3ProtocolHandler(
      {
        backend: {
          headObject: vi.fn().mockResolvedValue({
            lastModified: new Date('2026-06-25T12:00:00.000Z'),
          }),
        },
        from: vi.fn(() => ({ findObject })),
        location: {
          getKeyLocation: vi.fn().mockReturnValue('tenant-id/bucket/object.txt'),
          getRootLocation: vi.fn().mockReturnValue('root'),
        },
      } as never,
      'tenant-id'
    )

    // Matching If-Match succeeds
    const matched = await handler.dbHeadObject({
      Bucket: 'bucket',
      Key: 'object.txt',
      IfMatch: '"current-etag"',
    })
    expect(matched.headers.etag).toBe('"current-etag"')

    // Mismatched If-Match fails with 412 even when If-Unmodified-Since would pass
    await expect(
      handler.dbHeadObject({
        Bucket: 'bucket',
        Key: 'object.txt',
        IfMatch: '"stale-etag"',
        IfUnmodifiedSince: new Date('2026-06-26T00:00:00.000Z'),
      })
    ).rejects.toMatchObject({ httpStatusCode: 412, code: ErrorCode.PreconditionFailed })

    // Matching If-Match overrides a stale If-Unmodified-Since (RFC 9110 13.1.4)
    const matchOverridesDate = await handler.dbHeadObject({
      Bucket: 'bucket',
      Key: 'object.txt',
      IfMatch: '"current-etag"',
      IfUnmodifiedSince: new Date('2026-06-24T00:00:00.000Z'),
    })
    expect(matchOverridesDate.headers.etag).toBe('"current-etag"')

    // Stale If-Unmodified-Since without If-Match fails with 412
    await expect(
      handler.dbHeadObject({
        Bucket: 'bucket',
        Key: 'object.txt',
        IfUnmodifiedSince: new Date('2026-06-25T11:59:59.000Z'),
      })
    ).rejects.toMatchObject({ httpStatusCode: 412, code: ErrorCode.PreconditionFailed })

    // Matching If-None-Match returns 304 with validator and cache headers
    const notModifiedEtag = await handler.dbHeadObject({
      Bucket: 'bucket',
      Key: 'object.txt',
      IfNoneMatch: '"current-etag"',
    })
    expect(notModifiedEtag).toMatchObject({
      statusCode: 304,
      headers: {
        'cache-control': 'public, max-age=60',
        'content-encoding': 'gzip',
        etag: '"current-etag"',
        'last-modified': 'Thu, 25 Jun 2026 12:00:00 GMT',
      },
    })

    // Non-matching If-None-Match overrides If-Modified-Since (RFC 9110 13.1.3)
    const noneMatchOverridesDate = await handler.dbHeadObject({
      Bucket: 'bucket',
      Key: 'object.txt',
      IfNoneMatch: '"other-etag"',
      IfModifiedSince: new Date('2026-06-26T00:00:00.000Z'),
    })
    expect(noneMatchOverridesDate).not.toHaveProperty('statusCode', 304)
    expect(noneMatchOverridesDate.headers['content-length']).toBe('12')

    // If-Modified-Since >= lastModified returns 304; earlier returns 200
    const notModifiedDate = await handler.dbHeadObject({
      Bucket: 'bucket',
      Key: 'object.txt',
      IfModifiedSince: new Date('2026-06-25T12:00:00.000Z'),
    })
    expect(notModifiedDate.statusCode).toBe(304)

    const modifiedAfterDate = await handler.dbHeadObject({
      Bucket: 'bucket',
      Key: 'object.txt',
      IfModifiedSince: new Date('2026-06-25T11:59:59.000Z'),
    })
    expect(modifiedAfterDate).not.toHaveProperty('statusCode', 304)
    expect(modifiedAfterDate.headers['content-length']).toBe('12')
  })

  describe('conditional requests', () => {
    function createHandler(
      object: {
        eTag?: string
        updatedAt?: string
        version?: string
      } = {},
      // by default the backend object is as recent as the row
      backendHeadObject = vi.fn().mockResolvedValue({
        lastModified: new Date(object.updatedAt ?? '2026-06-25T12:00:00.000Z'),
      })
    ) {
      const findObject = vi.fn().mockResolvedValue({
        created_at: '2026-06-25T00:00:00.000Z',
        metadata: {
          cacheControl: 'public, max-age=60',
          contentEncoding: 'gzip',
          ...('eTag' in object ? { eTag: object.eTag } : { eTag: '"current-etag"' }),
          mimetype: 'text/plain',
          size: 12,
        },
        updated_at: object.updatedAt ?? '2026-06-25T12:00:00.000Z',
        user_metadata: { color: 'blue' },
        version: object.version ?? 'object-version',
      })
      const getKeyLocation = vi.fn().mockReturnValue('tenant-id/bucket/object.txt')
      const handler = new S3ProtocolHandler(
        {
          backend: { headObject: backendHeadObject },
          from: vi.fn(() => ({ findObject })),
          location: { getKeyLocation, getRootLocation: vi.fn().mockReturnValue('root') },
        } as never,
        'tenant-id'
      )

      return { backendHeadObject, getKeyLocation, handler }
    }

    const command = { Bucket: 'bucket', Key: 'object.txt' }

    it('answers 412 when If-Unmodified-Since fails, even if If-None-Match matches', async () => {
      const { handler } = createHandler()

      await expect(
        handler.dbHeadObject({
          ...command,
          IfNoneMatch: '"current-etag"',
          IfUnmodifiedSince: new Date('2026-06-25T11:59:59.000Z'),
        })
      ).rejects.toMatchObject({ httpStatusCode: 412, code: ErrorCode.PreconditionFailed })
    })

    it('keeps only validators and cache headers on a 304 for a gateway request', async () => {
      const { handler } = createHandler()

      const response = await handler.dbHeadObject(
        { ...command, IfNoneMatch: '"current-etag"' },
        { opaqueContentEncoding: true }
      )

      expect(response.statusCode).toBe(304)
      expect(response.headers).toMatchObject({
        'cache-control': 'public, max-age=60',
        etag: '"current-etag"',
        'last-modified': 'Thu, 25 Jun 2026 12:00:00 GMT',
        'sb-content-encoding': 'gzip',
      })
      expect(response.headers).not.toHaveProperty('content-encoding')
      expect(response.headers).not.toHaveProperty('content-length')
      expect(response.headers).not.toHaveProperty('content-type')
      expect(Object.keys(response.headers).filter((name) => name.startsWith('x-amz-'))).toEqual([])
    })

    it.each([
      { stored: 'missing', header: 'If-Match', value: '*', outcome: 200 },
      { stored: 'missing', header: 'If-Match', value: '""', outcome: 412 },
      { stored: 'missing', header: 'If-None-Match', value: '*', outcome: 304 },
      { stored: 'missing', header: 'If-None-Match', value: '""', outcome: 200 },
      { stored: 'empty', header: 'If-Match', value: '*', outcome: 200 },
      { stored: 'empty', header: 'If-Match', value: '""', outcome: 412 },
      { stored: 'empty', header: 'If-None-Match', value: '*', outcome: 304 },
      { stored: 'empty', header: 'If-None-Match', value: '""', outcome: 200 },
    ])(
      'answers $outcome to $header: $value when the stored ETag is $stored',
      async ({ stored, header, value, outcome }) => {
        const { handler } = createHandler({ eTag: stored === 'empty' ? '' : undefined })
        const request = handler.dbHeadObject({
          ...command,
          ...(header === 'If-Match' ? { IfMatch: value } : { IfNoneMatch: value }),
        })

        if (outcome === 412) {
          await expect(request).rejects.toMatchObject({
            httpStatusCode: 412,
            code: ErrorCode.PreconditionFailed,
          })
          return
        }

        const response = await request
        expect(response.statusCode ?? 200).toBe(outcome)
        expect(response.headers.etag).toBe('')
      }
    )

    it('compares a sub-second updated_at at whole-second precision', async () => {
      const { backendHeadObject, handler } = createHandler({
        updatedAt: '2026-06-25T12:00:00.850Z',
      })

      const head = await handler.dbHeadObject(command)
      expect(head.headers['last-modified']).toBe('Thu, 25 Jun 2026 12:00:00 GMT')
      // The date a client sends back is the Last-Modified it was given, without milliseconds.
      const sentBack = new Date(head.headers['last-modified'])

      const notModified = await handler.dbHeadObject({ ...command, IfModifiedSince: sentBack })
      expect(notModified.statusCode).toBe(304)

      const unmodified = await handler.dbHeadObject({ ...command, IfUnmodifiedSince: sentBack })
      expect(unmodified).not.toHaveProperty('statusCode')
      expect(unmodified.headers['content-length']).toBe('12')
      expect(backendHeadObject).not.toHaveBeenCalled()
    })

    // The object was written to the backend at 12:00:00 and the row was updated at 12:00:05,
    // so GetObject reports 12:00:00 while updated_at is 12:00:05.
    const backendWrite = new Date('2026-06-25T12:00:00.000Z')
    const rowUpdate = '2026-06-25T12:00:05.000Z'

    it('accepts the Last-Modified from GetObject as If-Unmodified-Since', async () => {
      const { backendHeadObject, getKeyLocation, handler } = createHandler(
        { updatedAt: rowUpdate },
        vi.fn().mockResolvedValue({ lastModified: backendWrite })
      )

      const response = await handler.dbHeadObject({ ...command, IfUnmodifiedSince: backendWrite })

      expect(response).not.toHaveProperty('statusCode')
      expect(response.headers).toMatchObject({
        'content-length': '12',
        // The reported Last-Modified stays the row's updated_at
        'last-modified': 'Thu, 25 Jun 2026 12:00:05 GMT',
      })
      expect(getKeyLocation).toHaveBeenCalledWith({
        bucketId: 'bucket',
        objectName: 'object.txt',
        tenantId: 'tenant-id',
      })
      expect(backendHeadObject).toHaveBeenCalledExactlyOnceWith(
        'root',
        'tenant-id/bucket/object.txt',
        'object-version',
        { signal: undefined }
      )
    })

    it('asks for the abort signal only when it reads the backend', async () => {
      const { backendHeadObject, handler } = createHandler(
        { updatedAt: rowUpdate },
        vi.fn().mockResolvedValue({ lastModified: backendWrite })
      )
      const { signal } = new AbortController()
      const getSignal = vi.fn(() => signal)

      await handler.dbHeadObject(command, { signal: getSignal })
      await handler.dbHeadObject(
        { ...command, IfUnmodifiedSince: new Date(rowUpdate) },
        { signal: getSignal }
      )
      expect(getSignal).not.toHaveBeenCalled()

      await handler.dbHeadObject(
        { ...command, IfUnmodifiedSince: backendWrite },
        { signal: getSignal }
      )
      expect(getSignal).toHaveBeenCalledTimes(1)
      expect(backendHeadObject).toHaveBeenCalledExactlyOnceWith(
        'root',
        'tenant-id/bucket/object.txt',
        'object-version',
        { signal }
      )
    })

    it('answers 412 when the backend object also changed after If-Unmodified-Since', async () => {
      const { backendHeadObject, handler } = createHandler(
        { updatedAt: rowUpdate },
        vi.fn().mockResolvedValue({ lastModified: backendWrite })
      )

      await expect(
        handler.dbHeadObject({
          ...command,
          IfUnmodifiedSince: new Date('2026-06-25T11:59:59.000Z'),
        })
      ).rejects.toMatchObject({ httpStatusCode: 412, code: ErrorCode.PreconditionFailed })
      expect(backendHeadObject).toHaveBeenCalledTimes(1)
    })

    it.each([
      { when: 'fails', backendHeadObject: vi.fn().mockRejectedValue(new Error('unreachable')) },
      { when: 'has no Last-Modified', backendHeadObject: vi.fn().mockResolvedValue({}) },
      {
        when: 'has an invalid Last-Modified',
        backendHeadObject: vi.fn().mockResolvedValue({ lastModified: new Date('invalid') }),
      },
    ])('answers 412 from updated_at when the backend $when', async ({ backendHeadObject }) => {
      const { handler } = createHandler({ updatedAt: rowUpdate }, backendHeadObject)

      await expect(
        handler.dbHeadObject({ ...command, IfUnmodifiedSince: backendWrite })
      ).rejects.toMatchObject({ httpStatusCode: 412, code: ErrorCode.PreconditionFailed })
      expect(backendHeadObject).toHaveBeenCalledTimes(1)
    })

    it('keeps If-Modified-Since on updated_at after the backend settles If-Unmodified-Since', async () => {
      const { handler } = createHandler(
        { updatedAt: rowUpdate },
        vi.fn().mockResolvedValue({ lastModified: backendWrite })
      )

      const response = await handler.dbHeadObject({
        ...command,
        IfModifiedSince: backendWrite,
        IfUnmodifiedSince: backendWrite,
      })

      expect(response).not.toHaveProperty('statusCode')
      expect(response.headers['content-length']).toBe('12')
    })

    it.each([
      { when: 'no conditional header is sent', conditions: {} },
      {
        when: 'If-Unmodified-Since holds against updated_at',
        conditions: { IfUnmodifiedSince: new Date(rowUpdate) },
      },
      {
        when: 'If-Match is sent with a stale If-Unmodified-Since',
        conditions: { IfMatch: '"current-etag"', IfUnmodifiedSince: backendWrite },
      },
      {
        when: 'only If-Modified-Since is sent',
        conditions: { IfModifiedSince: backendWrite },
      },
      {
        when: 'only If-None-Match is sent',
        conditions: { IfNoneMatch: '"other-etag"' },
      },
    ])('does not read the backend when $when', async ({ conditions }) => {
      const { backendHeadObject, handler } = createHandler({ updatedAt: rowUpdate })

      const response = await handler.dbHeadObject({ ...command, ...conditions })

      expect(response).not.toHaveProperty('statusCode')
      expect(backendHeadObject).not.toHaveBeenCalled()
    })
  })
})

describe('S3ProtocolHandler.headObject', () => {
  it('returns stored Content-Encoding', async () => {
    const storage = {
      backend: {
        headObject: vi.fn().mockResolvedValue({
          cacheControl: 'no-cache',
          contentEncoding: 'gzip',
          contentLength: 12,
          mimetype: 'application/octet-stream',
        }),
      },
    }
    const response = await new S3ProtocolHandler(storage as never, 'tenant-id').headObject({
      Bucket: 'bucket',
      Key: 'object.gz',
    })

    expect(response.headers['content-encoding']).toBe('gzip')
  })

  it('evaluates conditional headers for backend headObject', async () => {
    const storage = {
      backend: {
        headObject: vi.fn().mockResolvedValue({
          cacheControl: 'no-cache',
          contentEncoding: 'gzip',
          contentLength: 12,
          eTag: '"backend-etag"',
          lastModified: new Date('2026-06-25T12:00:00.000Z'),
          mimetype: 'application/octet-stream',
        }),
      },
    }
    const handler = new S3ProtocolHandler(storage as never, 'tenant-id')

    await expect(
      handler.headObject({
        Bucket: 'bucket',
        Key: 'object.gz',
        IfMatch: '"wrong-etag"',
      })
    ).rejects.toMatchObject({ httpStatusCode: 412, code: ErrorCode.PreconditionFailed })

    const notModified = await handler.headObject({
      Bucket: 'bucket',
      Key: 'object.gz',
      IfNoneMatch: '"backend-etag"',
    })
    expect(notModified.statusCode).toBe(304)
    expect(notModified.headers.etag).toBe('"backend-etag"')
  })

  describe('conditional requests', () => {
    function createHandler(metadata: { eTag?: string; lastModified?: Date } = {}) {
      const headObject = vi.fn().mockResolvedValue({
        cacheControl: 'no-cache',
        contentEncoding: 'gzip',
        contentLength: 12,
        ...('eTag' in metadata ? { eTag: metadata.eTag } : { eTag: '"backend-etag"' }),
        lastModified: metadata.lastModified ?? new Date('2026-06-25T12:00:00.000Z'),
        mimetype: 'application/octet-stream',
      })

      return new S3ProtocolHandler({ backend: { headObject } } as never, 'tenant-id')
    }

    const command = { Bucket: 'bucket', Key: 'object.gz' }

    it('answers 412 when If-Unmodified-Since fails, even if If-None-Match matches', async () => {
      await expect(
        createHandler().headObject({
          ...command,
          IfNoneMatch: '"backend-etag"',
          IfUnmodifiedSince: new Date('2026-06-25T11:59:59.000Z'),
        })
      ).rejects.toMatchObject({ httpStatusCode: 412, code: ErrorCode.PreconditionFailed })
    })

    it('keeps only validators and cache headers on a 304 for a gateway request', async () => {
      const response = await createHandler().headObject(
        { ...command, IfNoneMatch: '"backend-etag"' },
        { opaqueContentEncoding: true }
      )

      expect(response.statusCode).toBe(304)
      expect(response.headers).toMatchObject({
        'cache-control': 'no-cache',
        etag: '"backend-etag"',
        'last-modified': 'Thu, 25 Jun 2026 12:00:00 GMT',
        'sb-content-encoding': 'gzip',
      })
      expect(response.headers).not.toHaveProperty('content-encoding')
      expect(response.headers).not.toHaveProperty('content-length')
      expect(response.headers).not.toHaveProperty('content-type')
    })

    it.each([
      { stored: 'missing', header: 'If-Match', value: '*', outcome: 200 },
      { stored: 'missing', header: 'If-Match', value: '""', outcome: 412 },
      { stored: 'missing', header: 'If-None-Match', value: '*', outcome: 304 },
      { stored: 'missing', header: 'If-None-Match', value: '""', outcome: 200 },
      { stored: 'empty', header: 'If-Match', value: '*', outcome: 200 },
      { stored: 'empty', header: 'If-Match', value: '""', outcome: 412 },
      { stored: 'empty', header: 'If-None-Match', value: '*', outcome: 304 },
      { stored: 'empty', header: 'If-None-Match', value: '""', outcome: 200 },
    ])(
      'answers $outcome to $header: $value when the backend ETag is $stored',
      async ({ stored, header, value, outcome }) => {
        const request = createHandler({ eTag: stored === 'empty' ? '' : undefined }).headObject({
          ...command,
          ...(header === 'If-Match' ? { IfMatch: value } : { IfNoneMatch: value }),
        })

        if (outcome === 412) {
          await expect(request).rejects.toMatchObject({
            httpStatusCode: 412,
            code: ErrorCode.PreconditionFailed,
          })
          return
        }

        const response = await request
        expect(response.statusCode ?? 200).toBe(outcome)
        expect(response.headers.etag).toBe('')
      }
    )

    it('compares a sub-second Last-Modified at whole-second precision', async () => {
      const handler = createHandler({ lastModified: new Date('2026-06-25T12:00:00.850Z') })

      const head = await handler.headObject(command)
      expect(head.headers['last-modified']).toBe('Thu, 25 Jun 2026 12:00:00 GMT')
      const sentBack = new Date(head.headers['last-modified'])

      const notModified = await handler.headObject({ ...command, IfModifiedSince: sentBack })
      expect(notModified.statusCode).toBe(304)

      const unmodified = await handler.headObject({ ...command, IfUnmodifiedSince: sentBack })
      expect(unmodified).not.toHaveProperty('statusCode')
      expect(unmodified.headers['content-length']).toBe('12')
    })
  })
})

describe('S3ProtocolHandler partNumber', () => {
  const command = { Bucket: 'bucket', Key: 'object.bin', PartNumber: 2 }
  const part = {
    cacheControl: 'no-cache',
    contentLength: 3,
    contentRange: 'bytes 5-7/8',
    eTag: '"etag-2"',
    httpStatusCode: 206,
    mimetype: 'application/octet-stream',
    partsCount: 2,
    size: 3,
  }

  function createHandler() {
    const backend = {
      getObject: vi.fn().mockResolvedValue({ httpStatusCode: 206, metadata: part }),
      headObject: vi.fn().mockResolvedValue(part),
    }
    const findObject = vi.fn().mockResolvedValue({
      metadata: { eTag: '"etag-2"', mimetype: 'application/octet-stream', size: 8 },
      version: 'object-version',
    })
    const storage = {
      backend,
      from: () => ({ findObject }),
      location: { getRootLocation: () => 'root', getKeyLocation: () => 'tenant/bucket/object.bin' },
    }
    return { backend, findObject, handler: new S3ProtocolHandler(storage as never, 'tenant') }
  }

  it.each(['getObject', 'headObject', 'dbHeadObject'] as const)(
    '%s returns the part',
    async (method) => {
      const { handler } = createHandler()

      const response = await handler[method](command)

      expect(response.statusCode).toBe(206)
      expect(response.headers).toMatchObject({
        'content-length': '3',
        'content-range': 'bytes 5-7/8',
        'x-amz-mp-parts-count': '2',
      })
    }
  )

  it.each(['getObject', 'headObject', 'dbHeadObject'] as const)(
    '%s rejects partNumber combined with a range',
    async (method) => {
      const { backend, handler } = createHandler()

      await expect(handler[method]({ ...command, Range: 'bytes=0-1' })).rejects.toMatchObject({
        code: ErrorCode.InvalidRequest,
        httpStatusCode: 400,
      })
      expect(backend.getObject).not.toHaveBeenCalled()
      expect(backend.headObject).not.toHaveBeenCalled()
    }
  )

  it('reads the part of the current version, and only after the access check', async () => {
    const { backend, findObject, handler } = createHandler()
    const signal = new AbortController().signal

    await handler.dbHeadObject(command, { signal: () => signal })
    expect(backend.headObject).toHaveBeenCalledExactlyOnceWith(
      'root',
      'tenant/bucket/object.bin',
      'object-version',
      { partNumber: 2, confirmMissing: true, signal }
    )

    findObject.mockRejectedValue(ERRORS.NoSuchKey('object.bin'))
    await expect(handler.dbHeadObject(command)).rejects.toMatchObject({ httpStatusCode: 404 })
    expect(backend.headObject).toHaveBeenCalledOnce()
  })

  it('starts again from the current version when an overwrite removed the first one', async () => {
    const { backend, findObject, handler } = createHandler()
    const missing = new NoSuchKey({ message: 'missing', $metadata: { httpStatusCode: 404 } })
    findObject.mockResolvedValueOnce({ metadata: { eTag: '"old"', size: 8 }, version: 'old' })
    findObject.mockResolvedValue({ metadata: { eTag: '"new"', size: 9 }, version: 'new' })
    backend.headObject.mockRejectedValueOnce(missing)

    const response = await handler.dbHeadObject(command)

    expect(response.statusCode).toBe(206)
    expect(response.headers.etag).toBe('"new"')
    expect(backend.headObject.mock.calls.map((call) => call[2])).toEqual(['old', 'new'])
  })

  it('retries a missing part only once', async () => {
    const { backend, handler } = createHandler()
    const missing = new NoSuchKey({ message: 'missing', $metadata: { httpStatusCode: 404 } })
    backend.headObject.mockRejectedValue(missing)

    await expect(handler.dbHeadObject(command)).rejects.toBe(missing)
    expect(backend.headObject).toHaveBeenCalledTimes(2)
  })

  it('does not ask the backend for a HEAD without partNumber', async () => {
    const { backend, handler } = createHandler()

    const response = await handler.dbHeadObject({ Bucket: 'bucket', Key: 'object.bin' })

    expect(response.headers['content-length']).toBe('8')
    expect(response.headers).not.toHaveProperty('x-amz-mp-parts-count')
    expect(backend.headObject).not.toHaveBeenCalled()
  })
})

describe('S3ProtocolHandler.getObject', () => {
  const command = { Bucket: 'bucket', Key: 'object.txt', IfNoneMatch: '"current-etag"' }

  async function sdkError(
    statusCode: number,
    headers: Record<string, string>,
    body: string[]
  ): Promise<unknown> {
    const client = new S3Client({
      region: 'us-east-1',
      credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
      requestHandler: {
        handle: async () => ({ response: { statusCode, headers, body: Readable.from(body) } }),
      },
    })
    try {
      return await client.send(new GetObjectCommand(command)).catch((e) => e)
    } finally {
      client.destroy()
    }
  }

  function handlerForError(error: unknown, metadata?: Record<string, unknown>) {
    const storage = {
      backend: { getObject: vi.fn().mockRejectedValue(error) },
      from: vi.fn(() => ({
        findObject: vi
          .fn()
          .mockResolvedValue({ user_metadata: null, version: 'object-version', metadata }),
      })),
      location: {
        getKeyLocation: vi.fn(() => 'tenant-id/bucket/object.txt'),
        getRootLocation: vi.fn(() => 'root-bucket'),
      },
    }
    return new S3ProtocolHandler(storage as never, 'tenant-id')
  }

  it.each([
    ['gzip', 'gzip'],
    ['aws-chunked, gzip', 'gzip'],
    ['aws-chunked', ''],
    [undefined, ''],
  ])('preserves upstream 304 encoding %s as %s', async (encoding, expected) => {
    const notModified = await sdkError(
      304,
      {
        etag: '"current-etag"',
        'last-modified': 'Thu, 01 Jan 2026 00:00:00 GMT',
        'cache-control': 'max-age=60',
        ...(encoding ? { 'content-encoding': encoding } : {}),
      },
      []
    )
    const handler = handlerForError(notModified)

    await expect(handler.getObject(command)).resolves.toEqual({
      statusCode: 304,
      responseBody: undefined,
      headers: {
        'cache-control': 'max-age=60',
        'content-encoding': expected,
        etag: '"current-etag"',
        'last-modified': 'Thu, 01 Jan 2026 00:00:00 GMT',
        vary: GATEWAY_ENCODING_HEADER,
      },
    })
  })

  it('moves upstream 304 encoding to the private header for gateway requests', async () => {
    const notModified = await sdkError(
      304,
      {
        'content-encoding': 'aws-chunked, gzip',
        etag: '"stored"',
        'cache-control': 'max-age=60, no-transform',
      },
      []
    )
    const response = await handlerForError(notModified).getObject(command, {
      opaqueContentEncoding: true,
    })
    expect(response.statusCode).toBe(304)
    expect(response.responseBody).toBeUndefined()
    expect(response.headers['sb-content-encoding']).toBe('gzip')
    expect(response.headers).not.toHaveProperty('content-encoding')
    expect(response.headers.etag).toBe('"stored"')
    expect(response.headers['cache-control']).toBe('max-age=60, no-transform')
    expect(response.headers.vary).toBe(GATEWAY_ENCODING_HEADER)
  })

  it('applies GetObject response overrides to an upstream 304', async () => {
    const notModified = await sdkError(
      304,
      {
        etag: '"current-etag"',
        'last-modified': 'Thu, 01 Jan 2026 00:00:00 GMT',
        'cache-control': 'public, max-age=3600',
      },
      []
    )
    const handler = handlerForError(notModified)
    const expires = new Date('2026-06-01T00:00:00Z')

    const response = await handler.getObject({
      ...command,
      ResponseCacheControl: 'private, max-age=60',
      ResponseContentDisposition: 'attachment; filename="report.txt"',
      ResponseContentLanguage: 'en-US',
      ResponseContentType: 'text/plain',
      ResponseExpires: expires,
    })

    expect(response.statusCode).toBe(304)
    expect(response.headers['cache-control']).toBe('private, max-age=60')
    expect(response.headers['content-disposition']).toBe('attachment; filename="report.txt"')
    expect(response.headers['content-language']).toBe('en-US')
    expect(response.headers).not.toHaveProperty('content-type')
    expect(response.headers.expires).toBe(expires.toUTCString())
  })

  it('ignores invalid response overrides on an upstream 304', async () => {
    const notModified = await sdkError(
      304,
      {
        etag: '"current-etag"',
        'last-modified': 'Thu, 01 Jan 2026 00:00:00 GMT',
        'cache-control': 'public, max-age=3600',
        'content-encoding': 'gzip',
      },
      []
    )

    const response = await handlerForError(notModified).getObject({
      ...command,
      ResponseCacheControl: 'private\r\nX-Evil: 1',
      ResponseContentDisposition: 'attachment\r\nX-Evil: 1',
      ResponseContentEncoding: 'br\r\nX-Evil: 1',
      ResponseContentLanguage: 'en-US\r\nX-Evil: 1',
      ResponseContentType: 'text/plain\r\nX-Evil: 1',
    })

    expect(response.statusCode).toBe(304)
    expect(response.headers['cache-control']).toBe('public, max-age=3600')
    expect(response.headers['content-encoding']).toBe('gzip')
    expect(response.headers).not.toHaveProperty('content-disposition')
    expect(response.headers).not.toHaveProperty('content-language')
    expect(response.headers).not.toHaveProperty('content-type')
  })

  it.each([
    ['the stored size', '', {}, 11],
    ['the upstream size', '<ActualObjectSize>12</ActualObjectSize>', {}, 12],
    ['no size without the object row', '', { skipDbCheck: true }, undefined],
    [
      'the upstream size without the object row',
      '<ActualObjectSize>12</ActualObjectSize>',
      { skipDbCheck: true },
      12,
    ],
    [
      'the upstream Content-Range size without the object row',
      '',
      { skipDbCheck: true },
      12,
      { 'content-range': 'bytes */12' },
    ],
  ])(
    'attaches %s to an upstream 416',
    async (_name, sizeXml, options, expected, headers: Record<string, string> = {}) => {
      const upstream = await sdkError(416, { 'content-type': 'application/xml', ...headers }, [
        `<Error><Code>InvalidRange</Code><Message>upstream message</Message>${sizeXml}</Error>`,
      ])
      const error = await handlerForError(upstream, { size: 11 })
        .getObject({ ...command, Range: 'bytes=99-' }, options)
        .catch((e) => e)

      expect(error).toMatchObject({
        code: 'InvalidRange',
        httpStatusCode: 416,
        message: 'upstream message',
        originalError: upstream,
      })
      expect(getInvalidRangeObjectSize(error)).toBe(expected)
    }
  )

  it('does not report a missing part as an invalid range', async () => {
    const missingPart = await sdkError(416, { 'content-type': 'application/xml' }, [
      '<Error><Code>InvalidPartNumber</Code><Message>m</Message></Error>',
    ])

    await expect(
      handlerForError(missingPart, { size: 11 }).getObject({ ...command, PartNumber: 3 })
    ).rejects.toBe(missingPart)
  })

  it('propagates an upstream S3 precondition failure', async () => {
    const preconditionFailed = await sdkError(412, { 'content-type': 'application/xml' }, [
      '<Error><Code>PreconditionFailed</Code><Message>m</Message></Error>',
    ])

    await expect(handlerForError(preconditionFailed).getObject(command)).rejects.toBe(
      preconditionFailed
    )
  })

  it.each([
    [200, false],
    [200, true],
    [304, false],
    [304, true],
  ] as const)(
    'applies response encoding overrides before opaque transport (%i, opaque=%s)',
    async (statusCode, opaqueContentEncoding) => {
      const handler =
        statusCode === 304
          ? handlerForError(
              await sdkError(
                304,
                {
                  etag: '"current-etag"',
                  'cache-control': 'public, max-age=3600',
                  'content-encoding': 'gzip',
                },
                []
              )
            )
          : new S3ProtocolHandler(
              {
                backend: {
                  getObject: vi.fn().mockResolvedValue({
                    body: Readable.from(['encoded']),
                    httpStatusCode: 200,
                    metadata: {
                      cacheControl: 'no-cache',
                      contentEncoding: 'gzip',
                      contentLength: 7,
                      eTag: '"etag"',
                      mimetype: 'application/octet-stream',
                    },
                  }),
                },
                location: {
                  getRootLocation: () => 'root',
                  getKeyLocation: () => 'tenant/bucket/object',
                },
              } as never,
              'tenant-id'
            )

      const response = await handler.getObject(
        { ...command, ResponseContentEncoding: 'br' },
        { skipDbCheck: statusCode === 200, opaqueContentEncoding }
      )

      expect(response.statusCode).toBe(statusCode)
      expect(
        response.headers[opaqueContentEncoding ? 'sb-content-encoding' : 'content-encoding']
      ).toBe('br')
      expect(response.headers).not.toHaveProperty(
        opaqueContentEncoding ? 'content-encoding' : 'sb-content-encoding'
      )
      expect(response.headers.vary).toBe(GATEWAY_ENCODING_HEADER)
    }
  )

  it('preserves backend not-modified responses for cache validators', async () => {
    const backendGetObject = vi.fn().mockResolvedValue({
      body: undefined,
      httpStatusCode: 304,
      metadata: {
        cacheControl: 'no-cache',
        contentEncoding: 'gzip',
        contentLength: 0,
        eTag: '"current-etag"',
        httpStatusCode: 304,
        lastModified: new Date(),
        mimetype: 'text/plain',
        size: 29,
      },
    })
    const findObject = vi.fn().mockResolvedValue({
      user_metadata: null,
      version: 'object-version',
    })
    const getRootLocation = vi.fn(() => 'root-bucket')
    const getKeyLocation = vi.fn(() => 'tenant-id/bucket/object.txt')
    const storage = {
      backend: {
        getObject: backendGetObject,
      },
      from: vi.fn(() => ({
        findObject,
      })),
      location: {
        getKeyLocation,
        getRootLocation,
      },
    }
    const handler = new S3ProtocolHandler(storage as never, 'tenant-id')

    const response = await handler.getObject({
      Bucket: 'bucket',
      IfNoneMatch: '"current-etag"',
      Key: 'object.txt',
    })

    expect(response.statusCode).toBe(304)
    expect(response.responseBody).toBeUndefined()
    expect(response.headers['content-length']).toBe('29')
    expect(response.headers['content-encoding']).toBe('gzip')
    expect(response.headers).not.toHaveProperty('content-type')
    expect(backendGetObject).toHaveBeenCalledWith(
      'root-bucket',
      'tenant-id/bucket/object.txt',
      'object-version',
      {
        ifModifiedSince: undefined,
        ifNoneMatch: '"current-etag"',
        range: undefined,
      },
      undefined
    )
  })

  function objectResponse(
    overrides: Omit<Partial<ObjectResponse>, 'metadata'> & {
      metadata?: Partial<ObjectMetadata>
    } = {}
  ): ObjectResponse {
    const contentLength = overrides.metadata?.contentLength ?? 11
    return {
      httpStatusCode: overrides.httpStatusCode ?? 200,
      body: overrides.body ?? Readable.from(contentLength === 0 ? [] : ['hello world']),
      metadata: {
        cacheControl: 'no-cache',
        contentLength,
        eTag: '"current-etag"',
        lastModified: new Date('2026-01-01T00:00:00.000Z'),
        mimetype: 'text/plain',
        size: contentLength,
        ...overrides.metadata,
      },
    }
  }

  function handlerForRangeTest(size?: number) {
    const backendGetObject = vi
      .fn()
      .mockResolvedValue(objectResponse({ metadata: { contentLength: size ?? 11 } }))
    const findObject = vi.fn().mockResolvedValue({
      user_metadata: null,
      version: 'object-version',
      metadata: size === undefined ? undefined : { size },
    })
    const storage = {
      backend: { getObject: backendGetObject },
      from: vi.fn(() => ({ findObject })),
      location: {
        getKeyLocation: vi.fn(() => 'tenant-id/bucket/object.txt'),
        getRootLocation: vi.fn(() => 'root-bucket'),
      },
    }
    return {
      backendGetObject,
      handler: new S3ProtocolHandler(storage as never, 'tenant-id'),
    }
  }

  it.each([
    'Bytes=0-1',
    'items=0-5',
    'bytes=0-1,4-5',
    'bytes=5-1',
    'bytes=-',
    'bytes=0-9223372036854775808',
  ])('ignores S3-invalid Range header %s on a non-empty object', async (range) => {
    const { handler, backendGetObject } = handlerForRangeTest(11)

    await handler.getObject({ Bucket: 'bucket', Key: 'object.txt', Range: range })

    expect(backendGetObject).toHaveBeenCalledWith(
      'root-bucket',
      'tenant-id/bucket/object.txt',
      'object-version',
      expect.objectContaining({ range: undefined }),
      undefined
    )
    expect(backendGetObject.mock.calls[0][3].rangeMode).toBeUndefined()
  })

  it.each([
    [11, 'bytes=0-1'],
    [11, 'bytes=-5'],
    [11, 'bytes=100-200'],
    [11, 'bytes=-0'],
    [0, 'bytes=-5'],
    [0, 'bytes=0-1'],
    [0, 'bytes=-0'],
  ])(
    'forwards well-formed Range header on a %i-byte object (%s) with rangeMode s3',
    async (size, range) => {
      const { handler, backendGetObject } = handlerForRangeTest(size)

      await handler.getObject({ Bucket: 'bucket', Key: 'object.txt', Range: range })

      expect(backendGetObject).toHaveBeenCalledWith(
        'root-bucket',
        'tenant-id/bucket/object.txt',
        'object-version',
        expect.objectContaining({ range, rangeMode: 's3' }),
        undefined
      )
    }
  )

  it('filters syntactically invalid Range headers even when skipDbCheck is true', async () => {
    const { handler, backendGetObject } = handlerForRangeTest()

    for (const Range of ['bytes=0-1,4-5', 'Bytes=0-1', 'bytes=-5']) {
      await handler.getObject({ Bucket: 'bucket', Key: 'object.txt', Range }, { skipDbCheck: true })
    }

    expect(
      backendGetObject.mock.calls.map(([, , , headers]) => [headers.range, headers.rangeMode])
    ).toEqual([
      [undefined, undefined],
      [undefined, undefined],
      ['bytes=-5', 's3'],
    ])
  })

  it('normalizes an empty-object 206 from S3-compatible backends to 200', async () => {
    const { handler, backendGetObject } = handlerForRangeTest()
    backendGetObject.mockResolvedValueOnce(
      objectResponse({
        httpStatusCode: 206,
        metadata: { contentLength: 0, contentRange: 'bytes 0--1/0' },
      })
    )

    const response = await handler.getObject(
      { Bucket: 'bucket', Key: 'empty.txt', Range: 'bytes=-5' },
      { skipDbCheck: true }
    )

    expect(response.statusCode).toBe(200)
    expect(response.headers['content-length']).toBe('0')
    expect(response.headers['content-range']).toBe('')
  })

  it.each<[string, number, string | undefined]>([
    ['non-empty suffix 206', 5, 'bytes 5-9/10'],
    ['206 without Content-Range', 0, undefined],
  ])('preserves 206 status for %s', async (_label, contentLength, contentRange) => {
    const { handler, backendGetObject } = handlerForRangeTest()
    backendGetObject.mockResolvedValueOnce(
      objectResponse({
        httpStatusCode: 206,
        body: Readable.from(contentLength > 0 ? ['56789'] : []),
        metadata: { contentLength, contentRange },
      })
    )

    const response = await handler.getObject(
      { Bucket: 'bucket', Key: 'object.txt', Range: 'bytes=-5' },
      { skipDbCheck: true }
    )

    expect(response.statusCode).toBe(206)
    expect(response.headers['content-range']).toBe(contentRange ?? '')
  })
})

describe('S3ProtocolHandler active content sandbox', () => {
  const { responseActiveContentSandboxEnabled } = config.getConfig()
  const sandboxHeaders = {
    'content-security-policy': 'sandbox',
    'x-content-type-options': 'nosniff',
  }

  afterEach(() => {
    config.mergeConfig({ responseActiveContentSandboxEnabled })
  })

  function handlerFor(mimetype: string) {
    const metadata = {
      cacheControl: 'no-cache',
      contentLength: 5,
      eTag: '"etag"',
      mimetype,
      size: 5,
    }

    return new S3ProtocolHandler(
      {
        from: () => ({ findObject: async () => ({ metadata, user_metadata: null }) }),
        backend: {
          getObject: async () => ({
            body: Readable.from(['bytes']),
            httpStatusCode: 200,
            metadata,
          }),
          headObject: async () => metadata,
        },
        location: { getRootLocation: () => 'root', getKeyLocation: () => 'key' },
      } as never,
      'tenant'
    )
  }

  const command = { Bucket: 'bucket', Key: 'key' }
  // metadata is a jsonb column, so a row can hold a type that is not a string
  const notStrings = [
    { kind: 'a number', mimetype: 5 },
    { kind: 'zero', mimetype: 0 },
    { kind: 'a boolean', mimetype: true },
    { kind: 'false', mimetype: false },
    { kind: 'an array', mimetype: ['image/svg+xml'] },
    { kind: 'an object', mimetype: { type: 'image/svg+xml' } },
  ]
  const operations = [
    ['GetObject', (handler: S3ProtocolHandler) => handler.getObject(command)],
    ['HeadObject', (handler: S3ProtocolHandler) => handler.dbHeadObject(command)],
    ['HeadObject on the backend', (handler: S3ProtocolHandler) => handler.headObject(command)],
  ] as const

  describe.each(operations)('%s', (_name, run) => {
    it.each(['image/svg+xml', 'text/html', 'image/png'])(
      'adds nothing to %j when disabled',
      async (type) => {
        config.mergeConfig({ responseActiveContentSandboxEnabled: false })
        const { headers } = await run(handlerFor(type))

        expect(headers['content-type']).toBe(type)
        expect(headers).not.toHaveProperty('content-security-policy')
        expect(headers).not.toHaveProperty('x-content-type-options')
      }
    )

    it.each([
      'image/svg+xml',
      'application/xhtml+xml',
      'text/xml',
      'application/xml',
      'application/rss+xml',
      'Application/XHTML+XML',
      'image/svg+xml; charset=utf-8',
      // the S3 protocol serves HTML with its stored type
      'text/html',
    ])('sandboxes %j when enabled', async (type) => {
      config.mergeConfig({ responseActiveContentSandboxEnabled: true })
      const { headers } = await run(handlerFor(type))

      expect(headers['content-type']).toBe(type)
      expect(headers).toMatchObject(sandboxHeaders)
    })

    it.each(['image/png', 'application/pdf', 'application/octet-stream'])(
      'leaves %j untouched when enabled',
      async (type) => {
        config.mergeConfig({ responseActiveContentSandboxEnabled: true })
        const { headers } = await run(handlerFor(type))

        expect(headers['content-type']).toBe(type)
        expect(headers).not.toHaveProperty('content-security-policy')
        expect(headers).not.toHaveProperty('x-content-type-options')
      }
    )
  })

  it('follows the response-content-type override', async () => {
    config.mergeConfig({ responseActiveContentSandboxEnabled: true })

    const upgraded = await handlerFor('application/octet-stream').getObject({
      ...command,
      ResponseContentType: 'image/svg+xml',
    })
    expect(upgraded.headers['content-type']).toBe('image/svg+xml')
    expect(upgraded.headers).toMatchObject(sandboxHeaders)

    const downgraded = await handlerFor('image/svg+xml').getObject({
      ...command,
      ResponseContentType: 'text/plain',
    })
    expect(downgraded.headers['content-type']).toBe('text/plain')
    expect(downgraded.headers).not.toHaveProperty('content-security-policy')
    expect(downgraded.headers).not.toHaveProperty('x-content-type-options')
  })

  describe.each([
    [
      'HeadObject',
      (handler: S3ProtocolHandler, input: HeadObjectCommandInput) => handler.dbHeadObject(input),
    ],
    [
      'HeadObject on the backend',
      (handler: S3ProtocolHandler, input: HeadObjectCommandInput) => handler.headObject(input),
    ],
  ] as const)('%s with response overrides', (_name, run) => {
    const overrides = {
      ResponseCacheControl: 'private, max-age=60',
      ResponseContentDisposition: 'attachment; filename="report.txt"',
      ResponseContentEncoding: 'gzip',
      ResponseContentLanguage: 'en-US',
      ResponseContentType: 'text/plain',
      ResponseExpires: new Date('2026-06-01T00:00:00Z'),
    }
    const overriddenHeaders = {
      'cache-control': 'private, max-age=60',
      'content-disposition': 'attachment; filename="report.txt"',
      'content-encoding': 'gzip',
      'content-language': 'en-US',
      expires: 'Mon, 01 Jun 2026 00:00:00 GMT',
    }

    it('replaces the stored headers', async () => {
      const { headers } = await run(handlerFor('image/png'), { ...command, ...overrides })

      expect(headers).toMatchObject({ ...overriddenHeaders, 'content-type': 'text/plain' })
      expect(headers['content-length']).toBe('5')
      expect(headers.etag).toBe('"etag"')
    })

    it('replaces the stored headers on a 304, which carries no content type', async () => {
      const response = await run(handlerFor('image/png'), {
        ...command,
        ...overrides,
        IfNoneMatch: '"etag"',
      })

      expect(response.statusCode).toBe(304)
      expect(response.headers).toMatchObject(overriddenHeaders)
      expect(response.headers).not.toHaveProperty('content-type')
    })

    it('ignores values that are not valid headers', async () => {
      const { headers } = await run(handlerFor('image/png'), {
        ...command,
        ResponseCacheControl: 'private\r\nX-Evil: 1',
        ResponseContentDisposition: 'attachment\r\nX-Evil: 1',
        ResponseContentLanguage: 'en-US',
        ResponseContentType: 'text/plain\r\nX-Evil: 1',
      })

      expect(headers['cache-control']).toBe('no-cache')
      expect(headers['content-type']).toBe('image/png')
      expect(headers['content-language']).toBe('en-US')
      expect(headers).not.toHaveProperty('content-disposition')
    })

    it.each([undefined, '"etag"'])(
      'sandboxes the overridden type with If-None-Match %s',
      async (IfNoneMatch) => {
        config.mergeConfig({ responseActiveContentSandboxEnabled: true })

        const upgraded = await run(handlerFor('application/octet-stream'), {
          ...command,
          IfNoneMatch,
          ResponseContentType: 'image/svg+xml',
        })
        expect(upgraded.headers).toMatchObject(sandboxHeaders)

        const downgraded = await run(handlerFor('image/svg+xml'), {
          ...command,
          IfNoneMatch,
          ResponseContentType: 'text/plain',
        })
        expect(downgraded.headers).not.toHaveProperty('content-security-policy')
        expect(downgraded.headers).not.toHaveProperty('x-content-type-options')
      }
    )
  })

  it.each(notStrings)('answers HeadObject when the stored type is $kind', async ({ mimetype }) => {
    config.mergeConfig({ responseActiveContentSandboxEnabled: true })
    const handler = new S3ProtocolHandler(
      {
        from: () => ({
          findObject: async () => ({
            metadata: { eTag: '"etag"', mimetype, size: 5 },
            user_metadata: null,
          }),
        }),
      } as never,
      'tenant'
    )

    const { headers } = await handler.dbHeadObject(command)

    expect(headers['content-type']).toBe('')
    expect(headers.etag).toBe('"etag"')
    expect(headers).not.toHaveProperty('content-security-policy')
    expect(headers).not.toHaveProperty('x-content-type-options')
  })

  describe.each([
    [
      'HeadObject',
      (handler: S3ProtocolHandler) => handler.dbHeadObject({ ...command, IfNoneMatch: '"etag"' }),
    ],
    [
      'HeadObject on the backend',
      (handler: S3ProtocolHandler) => handler.headObject({ ...command, IfNoneMatch: '"etag"' }),
    ],
  ] as const)('%s answering 304', (_name, run) => {
    it('sandboxes an active type when enabled', async () => {
      config.mergeConfig({ responseActiveContentSandboxEnabled: true })
      const response = await run(handlerFor('image/svg+xml'))

      expect(response.statusCode).toBe(304)
      expect(response.headers.etag).toBe('"etag"')
      expect(response.headers).toMatchObject(sandboxHeaders)
      expect(response.headers).not.toHaveProperty('content-type')
    })

    it('leaves an inert type untouched when enabled', async () => {
      config.mergeConfig({ responseActiveContentSandboxEnabled: true })
      const response = await run(handlerFor('image/png'))

      expect(response.statusCode).toBe(304)
      expect(response.headers).not.toHaveProperty('content-security-policy')
      expect(response.headers).not.toHaveProperty('x-content-type-options')
    })

    it('adds nothing when disabled', async () => {
      config.mergeConfig({ responseActiveContentSandboxEnabled: false })
      const response = await run(handlerFor('image/svg+xml'))

      expect(response.statusCode).toBe(304)
      expect(response.headers).not.toHaveProperty('content-security-policy')
      expect(response.headers).not.toHaveProperty('x-content-type-options')
    })
  })

  describe('on a 304 thrown by the backend', () => {
    function notModifiedHandler(mimetype: unknown) {
      const findObject = vi.fn().mockResolvedValue({
        metadata: mimetype === undefined ? null : { mimetype },
        user_metadata: null,
        version: 'object-version',
      })
      const handler = new S3ProtocolHandler(
        {
          from: () => ({ findObject }),
          backend: {
            getObject: vi.fn().mockRejectedValue({
              $metadata: { httpStatusCode: 304 },
              $response: { headers: { etag: '"etag"' } },
            }),
          },
          location: { getRootLocation: () => 'root', getKeyLocation: () => 'key' },
        } as never,
        'tenant'
      )

      return { handler, findObject }
    }

    it('reads the stored content type with the object lookup', async () => {
      const { handler, findObject } = notModifiedHandler('image/svg+xml')
      await handler.getObject(command)

      expect(findObject).toHaveBeenCalledTimes(1)
      expect(findObject).toHaveBeenCalledWith('key', 'version,user_metadata,metadata')
    })

    it.each(['image/svg+xml', 'text/html', 'Application/XHTML+XML'])(
      'sandboxes a stored %j when enabled',
      async (type) => {
        config.mergeConfig({ responseActiveContentSandboxEnabled: true })
        const response = await notModifiedHandler(type).handler.getObject(command)

        expect(response.statusCode).toBe(304)
        expect(response.responseBody).toBeUndefined()
        expect(response.headers.etag).toBe('"etag"')
        expect(response.headers).toMatchObject(sandboxHeaders)
      }
    )

    it.each(['image/png', undefined])('adds nothing for a stored %j when enabled', async (type) => {
      config.mergeConfig({ responseActiveContentSandboxEnabled: true })
      const response = await notModifiedHandler(type).handler.getObject(command)

      expect(response.statusCode).toBe(304)
      expect(response.headers).not.toHaveProperty('content-security-policy')
      expect(response.headers).not.toHaveProperty('x-content-type-options')
    })

    it('follows the response-content-type override', async () => {
      config.mergeConfig({ responseActiveContentSandboxEnabled: true })

      const upgraded = await notModifiedHandler('image/png').handler.getObject({
        ...command,
        ResponseContentType: 'image/svg+xml',
      })
      expect(upgraded.headers).toMatchObject(sandboxHeaders)

      const downgraded = await notModifiedHandler('image/svg+xml').handler.getObject({
        ...command,
        ResponseContentType: 'text/plain',
      })
      expect(downgraded.headers).not.toHaveProperty('content-security-policy')
      expect(downgraded.headers).not.toHaveProperty('x-content-type-options')
    })

    it('uses the stored type when the response-content-type override is invalid', async () => {
      config.mergeConfig({ responseActiveContentSandboxEnabled: true })
      const invalidOverride = {
        ...command,
        ResponseContentType: 'text/plain\r\nX-Evil: 1',
      }

      const svg = await notModifiedHandler('image/svg+xml').handler.getObject(invalidOverride)
      expect(svg.headers).not.toHaveProperty('content-type')
      expect(svg.headers).toMatchObject(sandboxHeaders)

      const png = await notModifiedHandler('image/png').handler.getObject(invalidOverride)
      expect(png.headers).not.toHaveProperty('content-type')
      expect(png.headers).not.toHaveProperty('content-security-policy')
      expect(png.headers).not.toHaveProperty('x-content-type-options')
    })

    it('adds nothing when disabled', async () => {
      config.mergeConfig({ responseActiveContentSandboxEnabled: false })
      const response = await notModifiedHandler('image/svg+xml').handler.getObject(command)

      expect(response.statusCode).toBe(304)
      expect(response.headers).not.toHaveProperty('content-security-policy')
      expect(response.headers).not.toHaveProperty('x-content-type-options')
    })

    it.each(notStrings)('answers 304 when the stored type is $kind', async ({ mimetype }) => {
      config.mergeConfig({ responseActiveContentSandboxEnabled: true })
      const response = await notModifiedHandler(mimetype).handler.getObject(command)

      expect(response.statusCode).toBe(304)
      expect(response.headers.etag).toBe('"etag"')
      expect(response.headers).not.toHaveProperty('content-security-policy')
      expect(response.headers).not.toHaveProperty('x-content-type-options')
    })

    it('adds nothing when the object lookup is skipped', async () => {
      config.mergeConfig({ responseActiveContentSandboxEnabled: true })
      const { handler, findObject } = notModifiedHandler('image/svg+xml')
      const response = await handler.getObject(command, { skipDbCheck: true })

      expect(findObject).not.toHaveBeenCalled()
      expect(response.statusCode).toBe(304)
      expect(response.headers).not.toHaveProperty('content-security-policy')
    })
  })

  it.each([
    [true, true],
    [false, false],
  ])(
    'enabled %s: a body sent without a content type is sandboxed: %s',
    async (enabled, sandboxed) => {
      config.mergeConfig({ responseActiveContentSandboxEnabled: enabled })
      const { headers } = await handlerFor('').getObject(command)

      expect(headers['content-type']).toBe('')
      expect(headers['content-security-policy']).toBe(sandboxed ? 'sandbox' : undefined)
      expect(headers['x-content-type-options']).toBe(sandboxed ? 'nosniff' : undefined)
    }
  )

  it('keeps the headers when the caller sets a content disposition', async () => {
    config.mergeConfig({ responseActiveContentSandboxEnabled: true })

    const { headers } = await handlerFor('image/svg+xml').getObject({
      ...command,
      ResponseContentDisposition: 'attachment; filename="logo.svg"',
    })

    expect(headers['content-disposition']).toBe('attachment; filename="logo.svg"')
    expect(headers).toMatchObject(sandboxHeaders)
  })
})

describe('S3ProtocolHandler.listObjects', () => {
  it.each([
    {
      EncodingType: 'url' as const,
      delimiter: '%2F',
      prefix: 'root%20%21%27%2F',
      marker: 'root%20%21%27%2Fbefore',
    },
    {
      EncodingType: undefined,
      delimiter: '/',
      prefix: "root !'/",
      marker: "root !'/before",
    },
  ])(
    'encodes list response fields only when EncodingType is url ($EncodingType)',
    async ({ EncodingType, delimiter, prefix, marker }) => {
      const findBucket = vi.fn().mockResolvedValue({ id: 'bucket' })
      const listObjectsV2 = vi.fn().mockResolvedValue({
        folders: [{ id: null, name: "root !'/" }],
        objects: [],
        hasNext: true,
        nextCursor: 'opaque-token',
        nextCursorKey: "root !'/",
      })
      const storage = {
        asSuperUser: vi.fn(() => ({ findBucket })),
        from: vi.fn(() => ({ listObjectsV2 })),
      }
      const handler = new S3ProtocolHandler(storage as never, 'tenant-id')

      const response = await handler.listObjects({
        Bucket: 'bucket',
        Delimiter: '/',
        EncodingType,
        Marker: "root !'/before",
        MaxKeys: 1,
      })

      expect(response.responseBody.ListBucketResult).toMatchObject({
        CommonPrefixes: [{ Prefix: prefix }],
        Delimiter: delimiter,
        EncodingType,
        IsTruncated: true,
        Marker: marker,
        NextMarker: prefix,
      })
    }
  )
})

describe('S3ProtocolHandler.listObjectsV2', () => {
  it('RFC 3986 encodes list response fields when EncodingType is url', async () => {
    const findBucket = vi.fn().mockResolvedValue({ id: 'bucket' })
    const listObjectsV2 = vi.fn().mockResolvedValue({
      folders: [{ id: null, name: "root !'()*/folder/" }],
      objects: [
        {
          id: 'object-id',
          name: "root !'()*/file.txt",
          metadata: { eTag: 'etag', size: 1 },
        },
      ],
      hasNext: true,
      nextCursor: 'next-token+/=',
    })
    const storage = {
      asSuperUser: vi.fn(() => ({ findBucket })),
      from: vi.fn(() => ({ listObjectsV2 })),
    }
    const handler = new S3ProtocolHandler(storage as never, 'tenant-id')

    const response = await handler.listObjectsV2({
      Bucket: 'bucket',
      Prefix: "root !'()*/",
      Delimiter: '/',
      StartAfter: "root !'()*/before.txt",
      ContinuationToken: 'token+/=',
      EncodingType: 'url',
    })

    expect(listObjectsV2).toHaveBeenCalledWith({
      prefix: "root !'()*/",
      delimiter: '/',
      maxKeys: 1000,
      cursor: 'token+/=',
      startAfter: "root !'()*/before.txt",
      s3Compatible: true,
    })
    expect(response.responseBody.ListBucketResult).toMatchObject({
      Prefix: 'root%20%21%27%28%29%2A%2F',
      Delimiter: '%2F',
      StartAfter: 'root%20%21%27%28%29%2A%2Fbefore.txt',
      ContinuationToken: 'token+/=',
      NextContinuationToken: 'next-token+/=',
      CommonPrefixes: [{ Prefix: 'root%20%21%27%28%29%2A%2Ffolder%2F' }],
      Contents: [expect.objectContaining({ Key: 'root%20%21%27%28%29%2A%2Ffile.txt' })],
    })
  })
})

describe('S3ProtocolHandler list objects with MaxKeys 0', () => {
  const setup = () => {
    const findBucket = vi.fn().mockResolvedValue({ id: 'bucket' })
    const listObjectsV2 = vi.fn().mockResolvedValue({
      folders: [],
      objects: [{ id: 'object-id', name: 'file.txt', metadata: { eTag: 'etag', size: 1 } }],
      hasNext: false,
    })
    const storage = {
      asSuperUser: vi.fn(() => ({ findBucket })),
      from: vi.fn(() => ({ listObjectsV2 })),
    }
    return { findBucket, listObjectsV2, handler: new S3ProtocolHandler(storage as never, 'tenant') }
  }

  it('listObjectsV2 returns an empty, non-truncated page', async () => {
    const { findBucket, listObjectsV2, handler } = setup()

    const response = await handler.listObjectsV2({ Bucket: 'bucket', MaxKeys: 0 })

    expect(findBucket).toHaveBeenCalledWith('bucket')
    expect(listObjectsV2).not.toHaveBeenCalled()
    expect(response.responseBody.ListBucketResult).toMatchObject({
      MaxKeys: 0,
      KeyCount: 0,
      IsTruncated: false,
      Contents: [],
      CommonPrefixes: [],
    })
    expect(response.responseBody.ListBucketResult.NextContinuationToken).toBeUndefined()
  })

  it('listObjects returns an empty, non-truncated page', async () => {
    const { listObjectsV2, handler } = setup()

    const response = await handler.listObjects({ Bucket: 'bucket', MaxKeys: 0 })

    expect(listObjectsV2).not.toHaveBeenCalled()
    expect(response.responseBody.ListBucketResult).toMatchObject({
      MaxKeys: 0,
      IsTruncated: false,
      Contents: [],
      CommonPrefixes: [],
    })
  })

  it('still defaults to 1000 keys when MaxKeys is not provided', async () => {
    const { listObjectsV2, handler } = setup()

    await handler.listObjectsV2({ Bucket: 'bucket' })

    expect(listObjectsV2).toHaveBeenCalledWith(expect.objectContaining({ maxKeys: 1000 }))
  })
})

describe('S3ProtocolHandler.listMultipartUploads', () => {
  it('accepts an object key and upload ID as multipart markers', async () => {
    const keyMarker = 'folder:key.txt'
    const uploadIdMarker = 'a2d9ee76-44e7-4db8-8931-2b0248e211ce'
    const listMultipartUploads = vi.fn().mockResolvedValue([])
    const storage = {
      asSuperUser: vi.fn(() => ({ findBucket: vi.fn().mockResolvedValue({ id: 'bucket' }) })),
      db: { listMultipartUploads },
    }
    const handler = new S3ProtocolHandler(storage as never, 'tenant-id')

    const response = await handler.listMultipartUploads({
      Bucket: 'bucket',
      KeyMarker: keyMarker,
      UploadIdMarker: uploadIdMarker,
    })

    expect(listMultipartUploads).toHaveBeenCalledWith(
      'bucket',
      expect.objectContaining({
        nextUploadKeyToken: keyMarker,
        nextUploadToken: uploadIdMarker,
      })
    )
    expect(response.responseBody.ListMultipartUploadsResult).toMatchObject({
      KeyMarker: keyMarker,
      UploadIdMarker: uploadIdMarker,
    })
  })

  it.each([undefined, 'url'] as const)(
    'returns resumable multipart markers with EncodingType %s',
    async (encodingType) => {
      const key = 'folder:雪/a b.txt'
      const uploadId = 'a2d9ee76-44e7-4db8-8931-2b0248e211ce'
      const listMultipartUploads = vi
        .fn()
        .mockResolvedValueOnce([
          { key, id: uploadId },
          { key, id: 'next-upload' },
        ])
        .mockResolvedValueOnce([{ key, id: 'next-upload' }])
      const storage = {
        asSuperUser: vi.fn(() => ({ findBucket: vi.fn().mockResolvedValue({ id: 'bucket' }) })),
        db: { listMultipartUploads },
      }
      const handler = new S3ProtocolHandler(storage as never, 'tenant-id')

      const firstPage = await handler.listMultipartUploads({
        Bucket: 'bucket',
        MaxUploads: 1,
        EncodingType: encodingType,
      })
      const result = firstPage.responseBody.ListMultipartUploadsResult
      const responseKey = encodingType === 'url' ? encodeURIComponent(key) : key
      expect(result).toMatchObject({
        IsTruncated: true,
        Upload: [{ Key: responseKey, UploadId: uploadId, StorageClass: 'STANDARD' }],
        NextKeyMarker: responseKey,
        NextUploadIdMarker: uploadId,
      })

      const keyMarker =
        encodingType === 'url' ? decodeURIComponent(result.NextKeyMarker!) : result.NextKeyMarker
      const secondPage = await handler.listMultipartUploads({
        Bucket: 'bucket',
        MaxUploads: 1,
        EncodingType: encodingType,
        KeyMarker: keyMarker,
        UploadIdMarker: result.NextUploadIdMarker,
      })
      expect(listMultipartUploads).toHaveBeenLastCalledWith(
        'bucket',
        expect.objectContaining({
          nextUploadKeyToken: key,
          nextUploadToken: uploadId,
        })
      )
      expect(secondPage.responseBody.ListMultipartUploadsResult).toMatchObject({
        KeyMarker: responseKey,
        UploadIdMarker: uploadId,
        IsTruncated: false,
        Upload: [{ Key: responseKey, UploadId: 'next-upload', StorageClass: 'STANDARD' }],
      })
      expect(secondPage.responseBody.ListMultipartUploadsResult.NextKeyMarker).toBeUndefined()
      expect(secondPage.responseBody.ListMultipartUploadsResult.NextUploadIdMarker).toBeUndefined()
    }
  )

  it('defaults MaxUploads to the S3 limit of 1000', async () => {
    const findBucket = vi.fn().mockResolvedValue({ id: 'bucket' })
    const listMultipartUploads = vi.fn().mockResolvedValue([])
    const storage = {
      asSuperUser: vi.fn(() => ({ findBucket })),
      db: { listMultipartUploads },
    }
    const handler = new S3ProtocolHandler(storage as never, 'tenant-id')

    const response = await handler.listMultipartUploads({ Bucket: 'bucket' })

    expect(listMultipartUploads).toHaveBeenCalledWith('bucket', {
      prefix: '',
      deltimeter: undefined,
      maxKeys: 1001,
      nextUploadKeyToken: undefined,
      nextUploadToken: undefined,
    })
    expect(response.responseBody.ListMultipartUploadsResult.MaxUploads).toBe(1000)
    expect(response.responseBody.ListMultipartUploadsResult.Bucket).toBe('bucket')
    expect(response.responseBody.ListMultipartUploadsResult).not.toHaveProperty('Name')
    expect(response.responseBody.ListMultipartUploadsResult).not.toHaveProperty('KeyCount')
  })

  it('preserves colons in multipart continuation key markers', async () => {
    const findBucket = vi.fn().mockResolvedValue({ id: 'bucket' })
    const listMultipartUploads = vi.fn().mockResolvedValue([])
    const storage = {
      asSuperUser: vi.fn(() => ({ findBucket })),
      db: { listMultipartUploads },
    }
    const handler = new S3ProtocolHandler(storage as never, 'tenant-id')
    const keyMarker = 'folder:key.txt'

    await handler.listMultipartUploads({ Bucket: 'bucket', KeyMarker: keyMarker })

    expect(listMultipartUploads).toHaveBeenCalledWith('bucket', {
      prefix: '',
      deltimeter: undefined,
      maxKeys: 1001,
      nextUploadKeyToken: 'folder:key.txt',
      nextUploadToken: undefined,
    })
  })

  it.each([0, -1, 1.5, 1001, Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY])(
    'rejects invalid MaxUploads %s before querying storage',
    async (maxUploads) => {
      const findBucket = vi.fn().mockResolvedValue({ id: 'bucket' })
      const listMultipartUploads = vi.fn().mockResolvedValue([])
      const storage = {
        asSuperUser: vi.fn(() => ({ findBucket })),
        db: { listMultipartUploads },
      }
      const handler = new S3ProtocolHandler(storage as never, 'tenant-id')

      await expect(
        handler.listMultipartUploads({ Bucket: 'bucket', MaxUploads: maxUploads })
      ).rejects.toMatchObject({
        code: 'InvalidParameter',
        message: 'Invalid Parameter MaxUploads',
      })
      expect(findBucket).not.toHaveBeenCalled()
      expect(listMultipartUploads).not.toHaveBeenCalled()
    }
  )

  it('RFC 3986 encodes multipart list response fields when EncodingType is url', async () => {
    const prefix = "root !'()*/"
    const findBucket = vi.fn().mockResolvedValue({ id: 'bucket' })
    const listMultipartUploads = vi.fn().mockResolvedValue([
      {
        id: 'folder-upload',
        key: `${prefix}folder/file.txt`,
      },
      {
        id: 'object-upload',
        key: `${prefix}file.txt`,
      },
    ])
    const storage = {
      asSuperUser: vi.fn(() => ({ findBucket })),
      db: { listMultipartUploads },
    }
    const handler = new S3ProtocolHandler(storage as never, 'tenant-id')

    const response = await handler.listMultipartUploads({
      Bucket: 'bucket',
      Prefix: prefix,
      Delimiter: '/',
      EncodingType: 'url',
    })

    expect(response.responseBody.ListMultipartUploadsResult).toMatchObject({
      Prefix: 'root%20%21%27%28%29%2A%2F',
      Delimiter: '%2F',
      CommonPrefixes: [{ Prefix: 'root%20%21%27%28%29%2A%2Ffolder%2F' }],
      Upload: [expect.objectContaining({ Key: 'root%20%21%27%28%29%2A%2Ffile.txt' })],
    })
  })

  it('removes a case-insensitive multipart prefix by length before finding folders', async () => {
    const findBucket = vi.fn().mockResolvedValue({ id: 'bucket' })
    const listMultipartUploads = vi.fn().mockResolvedValue([
      {
        id: 'folder-upload',
        key: 'root/photos/child/',
      },
    ])
    const storage = {
      asSuperUser: vi.fn(() => ({ findBucket })),
      db: { listMultipartUploads },
    }
    const handler = new S3ProtocolHandler(storage as never, 'tenant-id')

    const response = await handler.listMultipartUploads({
      Bucket: 'bucket',
      Prefix: 'Root/Photos/',
      Delimiter: '/',
    })

    expect(response.responseBody.ListMultipartUploadsResult.CommonPrefixes).toEqual([
      { Prefix: 'root/photos/child/' },
    ])
  })
})

describe('S3ProtocolHandler.deleteBucket', () => {
  it('reports a non-empty bucket with the S3 BucketNotEmpty error code', async () => {
    const storage = {
      deleteBucket: vi.fn().mockRejectedValue(ERRORS.BucketNotEmpty('bucket')),
    }
    const handler = new S3ProtocolHandler(storage as never, 'tenant-id')

    await expect(handler.deleteBucket('bucket')).rejects.toMatchObject({
      code: 'BucketNotEmpty',
      httpStatusCode: 409,
      message: 'The bucket you tried to delete is not empty',
    })
  })

  it('passes other errors through unchanged', async () => {
    const error = ERRORS.NoSuchBucket('bucket')
    const storage = { deleteBucket: vi.fn().mockRejectedValue(error) }
    const handler = new S3ProtocolHandler(storage as never, 'tenant-id')

    await expect(handler.deleteBucket('bucket')).rejects.toBe(error)
  })
})

describe('S3ProtocolHandler.createBucket', () => {
  it('reports an already-owned bucket with the S3 BucketAlreadyOwnedByYou error code', async () => {
    const storage = {
      createBucket: vi.fn().mockRejectedValue(ERRORS.BucketAlreadyExists('bucket')),
    }
    const handler = new S3ProtocolHandler(storage as never, 'tenant-id')

    await expect(handler.createBucket('bucket', false)).rejects.toMatchObject({
      code: 'BucketAlreadyOwnedByYou',
      httpStatusCode: 409,
      message: 'The bucket you tried to create already exists, and you own it',
    })
  })

  it('passes other errors through unchanged', async () => {
    const error = ERRORS.NoSuchBucket('bucket')
    const storage = { createBucket: vi.fn().mockRejectedValue(error) }
    const handler = new S3ProtocolHandler(storage as never, 'tenant-id')

    await expect(handler.createBucket('bucket', false)).rejects.toBe(error)
  })
})

describe('S3ProtocolHandler.abortMultipartUpload', () => {
  const command = { Bucket: 'bucket', Key: 'object.txt', UploadId: 'test-upload-id' }
  const columns = 'id,version,user_metadata,metadata,bucket_id,key'

  function createAbortHandler(overrides: Partial<S3MultipartUpload> = {}) {
    const db = {
      findMultipartUpload: vi.fn().mockResolvedValue({
        id: command.UploadId,
        version: 'test-version',
        user_metadata: null,
        metadata: null,
        bucket_id: command.Bucket,
        key: command.Key,
        ...overrides,
      }),
      deleteMultipartUpload: vi.fn().mockResolvedValue(undefined),
    }
    const backend = { abortMultipartUpload: vi.fn().mockResolvedValue(undefined) }
    const storage = {
      backend,
      db: {
        asSuperUser: vi.fn(() => db),
        testPermission: vi.fn().mockResolvedValue(undefined),
      },
      location: { getKeyLocation: vi.fn(() => 'tenant-id/bucket/object.txt') },
    }
    return { handler: new S3ProtocolHandler(storage as never, 'tenant-id'), db, backend }
  }

  it('aborts multipart upload and deletes from database when backend succeeds', async () => {
    const { handler, db, backend } = createAbortHandler({
      user_metadata: { key: 'value' },
      metadata: { mimetype: 'text/plain' },
    })

    await expect(handler.abortMultipartUpload(command)).resolves.toEqual({ statusCode: 204 })

    expect(db.findMultipartUpload).toHaveBeenCalledWith(command.UploadId, columns)
    expect(backend.abortMultipartUpload).toHaveBeenCalled()
    expect(db.deleteMultipartUpload).toHaveBeenCalledWith(command.UploadId)
  })

  it('deletes from database when backend throws NoSuchUpload error', async () => {
    const { handler, db, backend } = createAbortHandler()
    backend.abortMultipartUpload.mockRejectedValue({
      name: 'NoSuchUpload',
      message: 'The specified upload does not exist.',
      $metadata: { httpStatusCode: 404 },
    })

    await expect(handler.abortMultipartUpload(command)).resolves.toEqual({ statusCode: 204 })

    expect(db.findMultipartUpload).toHaveBeenCalledWith(command.UploadId, columns)
    expect(backend.abortMultipartUpload).toHaveBeenCalled()
    expect(db.deleteMultipartUpload).toHaveBeenCalledWith(command.UploadId)
  })

  it.each([
    { name: 'AccessDenied', status: 403, message: 'Access Denied' },
    { name: 'NoSuchUpload', status: 503, message: 'Service Unavailable' },
  ])('keeps the database row on $status $name', async ({ name, status, message }) => {
    const { handler, db, backend } = createAbortHandler()
    const error = { name, message, $metadata: { httpStatusCode: status } }
    backend.abortMultipartUpload.mockRejectedValue(error)

    await expect(handler.abortMultipartUpload(command)).rejects.toBe(error)

    expect(db.findMultipartUpload).toHaveBeenCalledWith(command.UploadId, columns)
    expect(backend.abortMultipartUpload).toHaveBeenCalled()
    expect(db.deleteMultipartUpload).not.toHaveBeenCalled()
  })

  it.each([
    { bucket_id: 'other-bucket', key: 'object.txt', mismatch: 'bucket' },
    { bucket_id: 'bucket', key: 'other-key.txt', mismatch: 'key' },
  ])(
    'returns NoSuchUpload when the UploadId belongs to a different $mismatch',
    async ({ bucket_id, key }) => {
      const { handler, db, backend } = createAbortHandler({ bucket_id, key })

      await expect(handler.abortMultipartUpload(command)).rejects.toMatchObject({
        code: ErrorCode.NoSuchUpload,
        httpStatusCode: 404,
        message: 'Upload not found',
      })

      expect(backend.abortMultipartUpload).not.toHaveBeenCalled()
      expect(db.deleteMultipartUpload).not.toHaveBeenCalled()
    }
  )
})

function createMultipartDb(bucketLimit: number | null, uploadId = 'test-upload-id') {
  const multipart = {
    id: uploadId,
    bucket_id: 'bucket',
    key: 'object.txt',
    version: 'v1',
    in_progress_size: 0,
    upload_signature: encrypt('progress:0'),
  }
  const permissionDb = { upsertObject: vi.fn().mockResolvedValue({}) }
  const db = {
    tenantId: 'tenant-id',
    reqId: 'req-1',
    sbReqId: 'sb-req-1',
    tenant: () => ({ ref: 'tenant-id', host: 'localhost' }),
    connection: { setAbortSignal: vi.fn<(signal: AbortSignal) => void>() },
    asCaller: vi.fn().mockReturnThis(),
    asSuperUser: vi.fn(),
    withTransaction: vi.fn(),
    testPermission: vi.fn((callback) => callback(permissionDb)),
    hasMigration: vi.fn(
      async (migration: string) => migration === 's3-multipart-uploads-parts-index'
    ),
    waitObjectLock: vi.fn().mockResolvedValue(true),
    findBucketById: vi.fn(async () => ({ file_size_limit: bucketLimit })),
    findMultipartUpload: vi.fn(async () => ({ ...multipart })),
    findObject: vi.fn().mockResolvedValue(undefined),
    upsertObject: vi.fn(async (data) => ({ id: 'object-id', ...data })),
    updateMultipartUploadProgress: vi.fn(async (_id: string, size: number, signature: string) => {
      multipart.in_progress_size = size
      multipart.upload_signature = signature
    }),
    insertUploadPart: vi.fn().mockResolvedValue({}),
    findUploadPart: vi.fn().mockResolvedValue(undefined),
    replaceUploadPart: vi.fn().mockResolvedValue([]),
    deleteMultipartUpload: vi.fn().mockResolvedValue(undefined),
  }
  db.asSuperUser.mockImplementation(() => ({
    ...db,
    connection: { setAbortSignal: vi.fn<(signal: AbortSignal) => void>() },
  }))
  db.withTransaction.mockImplementation((callback) => callback(db))
  return { db, multipart, permissionDb }
}

async function createFileUpload(bucketLimit: number | null) {
  const tmpDir = await fsp.mkdtemp(path.join(os.tmpdir(), 'storage-multipart-limit-'))
  const { storageS3Bucket, storageFilePath } = config.getConfig()
  onTestFinished(async () => {
    config.mergeConfig({ storageFilePath })
    await removePath(tmpDir)
  })
  config.mergeConfig({ storageFilePath: tmpDir })
  const backend = new FileBackend()
  const location = new TenantLocation(storageS3Bucket)
  const key = location.getKeyLocation({
    tenantId: 'tenant-id',
    bucketId: 'bucket',
    objectName: 'object.txt',
  })
  const uploadId = (await backend.createMultiPartUpload(
    storageS3Bucket,
    key,
    'v1',
    'text/plain',
    'no-cache'
  )) as string
  const { db, multipart } = createMultipartDb(bucketLimit, uploadId)
  const handler = new S3ProtocolHandler(new Storage(backend, db as never, location), db.tenantId)
  const target = { Bucket: multipart.bucket_id, Key: multipart.key, UploadId: uploadId }
  const uploadPart = (PartNumber: number, body: string, ContentLength = Buffer.byteLength(body)) =>
    handler.uploadPart({ ...target, PartNumber, ContentLength, Body: Readable.from(body) }, {})
  const partPath = path.join(
    tmpDir,
    'multiparts',
    uploadId,
    storageS3Bucket,
    withOptionalVersion(key, 'v1'),
    'part-1'
  )
  return { backend, db, multipart, handler, target, uploadPart, partPath }
}

function createCompleteHandler(bucketLimit: number | null = null, size = 1) {
  const { db, multipart } = createMultipartDb(bucketLimit)
  const completeMultipartUpload = vi.fn().mockResolvedValue({
    version: multipart.version,
    ETag: '"assembled"',
  })
  const backend = {
    completeMultipartUpload,
    headObject: vi.fn().mockResolvedValue({ eTag: '"assembled"', size, contentLength: size }),
  }
  const location = new TenantLocation(config.getConfig().storageS3Bucket)
  const storage = new Storage(backend as never, db as never, location)
  const handler = new S3ProtocolHandler(storage, db.tenantId)
  const complete = (list: number[] = [1], IfNoneMatch?: string) =>
    handler.completeMultiPartUpload({
      Bucket: 'bucket',
      Key: 'object.txt',
      UploadId: multipart.id,
      IfNoneMatch,
      MultipartUpload: { Parts: list.map((n) => ({ PartNumber: n, ETag: 'etag' })) },
    })
  return { handler, complete, db, ...backend }
}

describe('S3ProtocolHandler.completeMultiPartUpload', () => {
  it('returns NoSuchUpload when the UploadId belongs to a different key', async () => {
    const { handler, db, completeMultipartUpload, headObject } = createCompleteHandler()

    await expect(
      handler.completeMultiPartUpload({
        Bucket: 'bucket',
        Key: 'other-key.txt',
        UploadId: 'test-upload-id',
      })
    ).rejects.toMatchObject({
      code: ErrorCode.NoSuchUpload,
      httpStatusCode: 404,
      message: 'Upload not found',
    })

    expect(db.testPermission).not.toHaveBeenCalled()
    expect(completeMultipartUpload).not.toHaveBeenCalled()
    expect(headObject).not.toHaveBeenCalled()
    expect(db.deleteMultipartUpload).not.toHaveBeenCalled()
  })

  it.each([[[2, 1]], [[1, 1]], [[1, 2, 2]]])(
    'rejects part list %j with InvalidPartOrder before calling the backend',
    async (list) => {
      const { complete, completeMultipartUpload } = createCompleteHandler()

      await expect(complete(list)).rejects.toMatchObject({
        code: ErrorCode.InvalidPartOrder,
        httpStatusCode: 400,
      })

      expect(completeMultipartUpload).not.toHaveBeenCalled()
    }
  )

  it.each([[[1, 3]], [[2, 10]]])(
    'passes numerically ascending parts %j to the backend',
    async (list) => {
      const { complete, completeMultipartUpload } = createCompleteHandler()
      completeMultipartUpload.mockRejectedValueOnce(new Error('backend reached'))

      await expect(complete(list)).rejects.toThrow('backend reached')

      expect(completeMultipartUpload).toHaveBeenCalledWith(
        expect.anything(),
        'tenant-id/bucket/object.txt',
        'test-upload-id',
        'v1',
        list.map((PartNumber) => ({ PartNumber, ETag: 'etag' })),
        { removePrefix: true }
      )
    }
  )

  describe('size limits', () => {
    const tooLarge = { code: ErrorCode.EntityTooLarge, httpStatusCode: 413 }
    const completed = { responseBody: { CompleteMultipartUploadResult: { ETag: '"assembled"' } } }
    const uncommittedVersion = {
      name: 'object.txt',
      bucketId: 'bucket',
      tenant: { ref: 'tenant-id', host: 'localhost' },
      version: 'v1',
      reqId: 'req-1',
      sbReqId: 'sb-req-1',
    }

    beforeEach(() => {
      vi.spyOn(ObjectCreatedPostEvent, 'notify').mockResolvedValue(undefined)
      vi.spyOn(ObjectCreatedPutEvent, 'notify').mockResolvedValue(undefined)
      vi.spyOn(ObjectAdminDelete, 'send').mockResolvedValue(undefined)
    })

    afterEach(() => {
      config.getConfig({ reload: true })
    })

    async function expectOversized(
      result: Promise<unknown>,
      db: ReturnType<typeof createMultipartDb>['db'],
      uploadId = 'test-upload-id'
    ) {
      await expect(result).rejects.toMatchObject(tooLarge)
      expect(db.upsertObject).not.toHaveBeenCalled()
      expect(ObjectCreatedPostEvent.notify).not.toHaveBeenCalled()
      expect(ObjectCreatedPutEvent.notify).not.toHaveBeenCalled()
      expect(db.deleteMultipartUpload).toHaveBeenCalledWith(uploadId)
    }

    it('leaves the upload open when the pre-versioning bucket lookup fails', async () => {
      const { complete, completeMultipartUpload, db } = createCompleteHandler()
      const error = new Error('lookup failed')
      db.findBucketById.mockRejectedValueOnce(error)

      await expect(complete()).rejects.toBe(error)
      expect(completeMultipartUpload).not.toHaveBeenCalled()
      expect(db.deleteMultipartUpload).not.toHaveBeenCalled()
    })

    it('uses the locked bucket limit when it drops during assembly', async () => {
      const { complete, completeMultipartUpload, db } = createCompleteHandler(12, 10)
      db.hasMigration.mockResolvedValue(true)
      completeMultipartUpload.mockImplementationOnce(async () => {
        db.findBucketById.mockResolvedValue({ file_size_limit: 9 })
        return { version: 'v1' }
      })

      await expectOversized(complete(), db)
      expect(db.findBucketById).toHaveBeenCalledExactlyOnceWith(
        'bucket',
        'versioning_status,file_size_limit',
        { forShare: true }
      )
    })

    describe.each([false, true])('migrated=%s', (migrated) => {
      it.each([
        { bucketLimit: 9, globalLimit: 20, size: 9, shouldReject: false },
        { bucketLimit: 9, globalLimit: 20, size: 10, shouldReject: true },
        { bucketLimit: 0, globalLimit: 20, size: 0, shouldReject: false },
        { bucketLimit: 0, globalLimit: 20, size: 1, shouldReject: true },
        { bucketLimit: null, globalLimit: 12, size: 12, shouldReject: false },
        { bucketLimit: null, globalLimit: 12, size: 13, shouldReject: true },
        { bucketLimit: 50, globalLimit: 12, size: 13, shouldReject: true },
      ])(
        'bucket $bucketLimit, global $globalLimit, assembled size $size, reject=$shouldReject',
        async ({ bucketLimit, globalLimit, size, shouldReject }) => {
          config.mergeConfig({ uploadFileSizeLimit: globalLimit })
          const { complete, db } = createCompleteHandler(bucketLimit, size)
          db.hasMigration.mockResolvedValue(migrated)
          const bucket = { file_size_limit: bucketLimit, versioning_status: 'ENABLED' }
          if (migrated) db.findBucketById.mockResolvedValue(bucket)

          if (shouldReject) {
            await expectOversized(complete(), db)
            expect(ObjectAdminDelete.send).toHaveBeenCalledWith(uncommittedVersion)
          } else {
            await expect(complete()).resolves.toMatchObject(completed)
            expect(db.upsertObject).toHaveBeenCalledWith(
              expect.objectContaining({ version: 'v1' }),
              { versioningStatus: migrated ? 'ENABLED' : 'DISABLED' }
            )
            expect(ObjectAdminDelete.send).not.toHaveBeenCalled()
            expect(db.deleteMultipartUpload).toHaveBeenCalledWith('test-upload-id')
          }
        }
      )
    })

    it('keeps live object bytes when replaying an already-committed oversized version', async () => {
      const { complete, db } = createCompleteHandler(9, 10)
      db.findObject.mockResolvedValue({ id: 'object-id', version: 'v1' })

      await expect(complete()).resolves.toMatchObject(completed)
      expect(db.upsertObject).not.toHaveBeenCalled()
      expect(ObjectAdminDelete.send).not.toHaveBeenCalled()
      expect(db.deleteMultipartUpload).toHaveBeenCalledWith('test-upload-id')
    })

    it('rejects an oversized archived committed version without deleting its stored bytes', async () => {
      const { complete, db } = createCompleteHandler(9, 10)
      db.hasMigration.mockResolvedValue(true)
      db.findObject.mockImplementation(async (_bucket, _key, _columns, _filters, version) =>
        version === 'v1' ? { id: 'archived-object-id' } : { id: 'object-id', version: 'v2' }
      )

      await expectOversized(complete(), db)
      expect(db.findObject).toHaveBeenCalledWith(
        'bucket',
        'object.txt',
        'id',
        { dontErrorOnEmpty: true },
        'v1'
      )
      expect(ObjectAdminDelete.send).not.toHaveBeenCalled()
    })

    it.each([
      {
        name: 'cleans up a unique assembled version immediately on pre-commit lock timeout',
        assembledVersion: 'v2',
        expectTransactions: 1,
        expectDelete: true,
      },
      {
        name: 'keeps a shared assembled version when pre-commit lock timeout makes verification inconclusive',
        assembledVersion: 'v1',
        expectTransactions: 2,
        expectDelete: false,
      },
    ])('$name', async ({ assembledVersion, expectTransactions, expectDelete }) => {
      const { complete, completeMultipartUpload, db } = createCompleteHandler()
      completeMultipartUpload.mockResolvedValueOnce({
        version: assembledVersion,
        ETag: '"assembled"',
      })
      db.waitObjectLock.mockRejectedValue(ERRORS.LockTimeout())

      await expect(complete()).rejects.toMatchObject({ code: ErrorCode.LockTimeout })
      expect(db.withTransaction).toHaveBeenCalledTimes(expectTransactions)
      if (expectDelete) {
        expect(ObjectAdminDelete.send).toHaveBeenCalledWith({
          ...uncommittedVersion,
          version: assembledVersion,
        })
      } else {
        expect(ObjectAdminDelete.send).not.toHaveBeenCalled()
      }
    })

    it('removes the consumed upload row after the client disconnects', async () => {
      const { complete, db } = createCompleteHandler(9, 10)
      const logError = vi.spyOn(logSchema, 'error').mockImplementation(() => undefined)
      let signal = AbortSignal.abort()
      db.connection.setAbortSignal.mockImplementation((next) => {
        signal = next
      })
      db.deleteMultipartUpload.mockImplementation(async () => signal.throwIfAborted())

      await expectOversized(complete(), db)
      expect(db.connection.setAbortSignal).toHaveBeenCalledOnce()
      expect(signal.aborted).toBe(false)
      expect(ObjectAdminDelete.send).toHaveBeenCalledOnce()
      expect(logError).not.toHaveBeenCalled()
    })

    it.each(['throws', 'rejects'])('keeps EntityTooLarge when cleanup %s', async (failure) => {
      const { complete, db } = createCompleteHandler(9, 10)
      const deleteBytesError = new Error('queue unavailable')
      const deleteUploadError = new Error('database unavailable')
      const logError = vi.spyOn(logSchema, 'error').mockImplementation(() => undefined)
      vi.mocked(ObjectAdminDelete.send).mockImplementationOnce(async () => {
        if (failure === 'throws') {
          db.asSuperUser.mockImplementationOnce(() => {
            throw deleteUploadError
          })
        } else {
          db.deleteMultipartUpload.mockRejectedValueOnce(deleteUploadError)
        }
        throw deleteBytesError
      })

      await expect(complete()).rejects.toMatchObject(tooLarge)
      expect(ObjectAdminDelete.send).toHaveBeenCalledOnce()
      expect(logError).toHaveBeenCalledWith(
        expect.anything(),
        'Failed to queue uncommitted object bytes for deletion',
        expect.objectContaining({ error: deleteBytesError })
      )
      expect(logError).toHaveBeenCalledWith(
        expect.anything(),
        'Failed to remove a consumed multipart upload',
        expect.objectContaining({ error: deleteUploadError })
      )
    })

    it('rejects completing an oversized upload after a failed part-row insert released its reservation', async () => {
      const { backend, handler, db, multipart, target, uploadPart } = await createFileUpload(9)
      const md5 = (body: string | Buffer) => createHash('md5').update(body).digest('hex')
      vi.mocked(xattr.getAttributeSync).mockImplementation((file, attribute) =>
        Buffer.from(attribute.endsWith('.etag') ? md5(fs.readFileSync(file)) : '')
      )
      onTestFinished(() => {
        vi.mocked(xattr.getAttributeSync).mockReset()
      })

      db.replaceUploadPart.mockRejectedValueOnce(new Error('insert failed'))
      await expect(uploadPart(1, '12345')).rejects.toThrow('insert failed')
      expect(multipart.in_progress_size).toBe(0)
      const part2 = await uploadPart(2, '67890')
      expect(multipart.in_progress_size).toBe(5)

      const assemble = vi.spyOn(backend, 'completeMultipartUpload')
      const completion = handler.completeMultiPartUpload({
        ...target,
        MultipartUpload: {
          Parts: [
            { PartNumber: 1, ETag: `"${md5('12345')}"` },
            { PartNumber: 2, ETag: part2.headers.etag },
          ],
        },
      })
      await expectOversized(completion, db, target.UploadId)
      const { version } = await assemble.mock.results[0].value
      expect(version).not.toBe(multipart.version)
      expect(ObjectAdminDelete.send).toHaveBeenCalledExactlyOnceWith({
        ...uncommittedVersion,
        version,
      })
    })
  })
})

describe('S3ProtocolHandler conditional writes', () => {
  const uploadId = 'test-upload-id'

  afterEach(() => {
    vi.restoreAllMocks()
  })

  function createHandler() {
    const { handler, db, complete, completeMultipartUpload } = createCompleteHandler()
    const putObject = (IfNoneMatch?: string) =>
      handler.putObject(
        {
          Bucket: 'bucket',
          Key: 'object.txt',
          Body: Readable.from(['body']),
          ContentType: 'text/plain',
          CacheControl: 'no-cache',
          IfNoneMatch,
        },
        { isTruncated: () => false }
      )

    return {
      putObject,
      complete: (ifNoneMatch?: string) => complete([1], ifNoneMatch),
      findMultipartUpload: db.findMultipartUpload,
      deleteMultipartUpload: db.deleteMultipartUpload,
      completeMultipartUpload,
    }
  }

  it.each(['"etag"', 'W/"etag"', '*, "etag"', ''])(
    'rejects If-None-Match %j before writing anything',
    async (ifNoneMatch) => {
      const upload = vi.spyOn(Uploader.prototype, 'upload')
      const { putObject, complete, findMultipartUpload } = createHandler()

      for (const write of [putObject, complete]) {
        await expect(write(ifNoneMatch)).rejects.toMatchObject({
          code: ErrorCode.InvalidArgument,
          httpStatusCode: 400,
        })
      }

      expect(upload).not.toHaveBeenCalled()
      expect(findMultipartUpload).not.toHaveBeenCalled()
    }
  )

  it('puts with If-None-Match: * as a create-only upload', async () => {
    const upload = vi
      .spyOn(Uploader.prototype, 'upload')
      .mockResolvedValue({ metadata: { eTag: '"created"' } } as never)
    const { putObject } = createHandler()

    await expect(putObject('*')).resolves.toEqual({ headers: { etag: '"created"' } })
    expect(upload).toHaveBeenCalledWith(expect.objectContaining({ isUpsert: false }))
  })

  it('puts without If-None-Match as an upsert', async () => {
    const upload = vi
      .spyOn(Uploader.prototype, 'upload')
      .mockResolvedValue({ metadata: { eTag: '"created"' } } as never)
    const { putObject } = createHandler()

    await putObject()
    expect(upload).toHaveBeenCalledWith(expect.objectContaining({ isUpsert: true }))
  })

  it('reports a create-only put over a live object as PreconditionFailed', async () => {
    vi.spyOn(Uploader.prototype, 'upload').mockRejectedValue(ERRORS.KeyAlreadyExists('object.txt'))
    const { putObject } = createHandler()

    await expect(putObject('*')).rejects.toMatchObject({
      code: ErrorCode.PreconditionFailed,
      httpStatusCode: 412,
    })
  })

  it('rejects a create-only completion over a live object before assembling the parts', async () => {
    const canUpload = vi
      .spyOn(Uploader.prototype, 'canUpload')
      .mockRejectedValue(ERRORS.KeyAlreadyExists('object.txt'))
    const { complete, completeMultipartUpload, deleteMultipartUpload } = createHandler()

    await expect(complete('*')).rejects.toMatchObject({
      code: ErrorCode.PreconditionFailed,
      httpStatusCode: 412,
    })

    expect(canUpload).toHaveBeenCalledWith(expect.objectContaining({ isUpsert: false }))
    expect(completeMultipartUpload).not.toHaveBeenCalled()
    expect(deleteMultipartUpload).not.toHaveBeenCalled()
  })

  it('removes an upload whose create-only completion lost the key after assembly', async () => {
    vi.spyOn(Uploader.prototype, 'canUpload').mockResolvedValue(undefined)
    const completeUpload = vi
      .spyOn(Uploader.prototype, 'completeUpload')
      .mockRejectedValue(ERRORS.KeyAlreadyExists('object.txt'))
    const { complete, deleteMultipartUpload } = createHandler()

    await expect(complete('*')).rejects.toMatchObject({
      code: ErrorCode.PreconditionFailed,
      httpStatusCode: 412,
    })

    expect(completeUpload).toHaveBeenCalledWith(expect.objectContaining({ isUpsert: false }))
    expect(deleteMultipartUpload).toHaveBeenCalledWith(uploadId)
  })

  it('still reports PreconditionFailed when removing the consumed upload fails', async () => {
    vi.spyOn(Uploader.prototype, 'canUpload').mockResolvedValue(undefined)
    vi.spyOn(Uploader.prototype, 'completeUpload').mockRejectedValue(
      ERRORS.KeyAlreadyExists('object.txt')
    )
    const { complete, deleteMultipartUpload } = createHandler()
    deleteMultipartUpload.mockRejectedValue(new Error('database unavailable'))

    await expect(complete('*')).rejects.toMatchObject({
      code: ErrorCode.PreconditionFailed,
      httpStatusCode: 412,
    })
  })

  it('keeps the upload when a create-only completion fails for another reason', async () => {
    vi.spyOn(Uploader.prototype, 'canUpload').mockResolvedValue(undefined)
    vi.spyOn(Uploader.prototype, 'completeUpload').mockRejectedValue(new Error('write failed'))
    const { complete, deleteMultipartUpload } = createHandler()

    await expect(complete('*')).rejects.toThrow('write failed')
    expect(deleteMultipartUpload).not.toHaveBeenCalled()
  })
})

describe('S3ProtocolHandler.listParts', () => {
  it('passes a part-number marker through to the parts query', async () => {
    const listParts = vi.fn().mockResolvedValue([])
    const handler = new S3ProtocolHandler(
      {
        db: {
          asSuperUser: vi.fn(() => ({
            findMultipartUpload: vi.fn().mockResolvedValue({
              id: 'upload',
              bucket_id: 'bucket',
              key: 'object.txt',
            }),
          })),
          listParts,
        },
      } as never,
      'tenant-id'
    )

    const response = await handler.listParts({
      Bucket: 'bucket',
      Key: 'object.txt',
      UploadId: 'upload',
      PartNumberMarker: '2',
    })

    expect(listParts).toHaveBeenCalledWith('upload', { afterPart: '2', maxParts: 1001 })
    expect(response.responseBody.ListPartsResult.PartNumberMarker).toBe('2')
    expect(response.responseBody.ListPartsResult.NextPartNumberMarker).toBeUndefined()
    expect(response.responseBody.ListPartsResult.IsTruncated).toBe(false)
  })

  it('returns NoSuchUpload when the UploadId belongs to a different key', async () => {
    const uploadId = 'test-upload-id'
    const findMultipartUpload = vi.fn().mockResolvedValue({
      id: uploadId,
      bucket_id: 'bucket',
      key: 'other-key.txt',
    })
    const listParts = vi.fn().mockResolvedValue([
      {
        part_number: 1,
        etag: '"etag"',
        created_at: '2026-09-14T00:00:00.000Z',
      },
    ])

    const storage = {
      db: {
        asSuperUser: vi.fn(() => ({
          findMultipartUpload,
        })),
        listParts,
      },
    }
    const handler = new S3ProtocolHandler(storage as never, 'tenant-id')

    await expect(
      handler.listParts({
        Bucket: 'bucket',
        Key: 'object.txt',
        UploadId: uploadId,
      })
    ).rejects.toMatchObject({
      code: ErrorCode.NoSuchUpload,
      httpStatusCode: 404,
      message: 'Upload not found',
    })

    expect(listParts).not.toHaveBeenCalled()
  })

  it('lists parts when Bucket and Key match the stored upload', async () => {
    const uploadId = 'test-upload-id'
    const findMultipartUpload = vi.fn().mockResolvedValue({
      id: uploadId,
      bucket_id: 'bucket',
      key: 'object.txt',
    })
    const listParts = vi.fn().mockResolvedValue([
      {
        part_number: 1,
        size: 123,
        etag: '"etag"',
        created_at: '2026-09-14T00:00:00.000Z',
      },
    ])

    const storage = {
      db: {
        asSuperUser: vi.fn(() => ({
          findMultipartUpload,
        })),
        listParts,
      },
    }
    const handler = new S3ProtocolHandler(storage as never, 'tenant-id')

    const response = await handler.listParts({
      Bucket: 'bucket',
      Key: 'object.txt',
      UploadId: uploadId,
    })

    expect(findMultipartUpload).toHaveBeenCalledWith(uploadId, 'id,bucket_id,key')
    expect(listParts).toHaveBeenCalledWith(uploadId, {
      afterPart: undefined,
      maxParts: 1001,
    })
    expect(response).toEqual({
      responseBody: {
        ListPartsResult: {
          Bucket: 'bucket',
          Key: 'object.txt',
          UploadId: uploadId,
          PartNumberMarker: undefined,
          NextPartNumberMarker: undefined,
          MaxParts: 1000,
          IsTruncated: false,
          Part: [
            {
              PartNumber: 1,
              Size: 123,
              LastModified: '2026-09-14T00:00:00.000Z',
              ETag: '"etag"',
            },
          ],
        },
      },
    })
  })
})

describe('S3ProtocolHandler CopySource decoding', () => {
  const cases = [
    {
      name: 'an encoded source key',
      copySource: 'source-bucket/folder/my%20file%2B1%3F.txt',
      bucket: 'source-bucket',
      key: 'folder/my file+1?.txt',
    },
    {
      name: 'an encoded bucket with a leading slash',
      copySource: '/my%20bucket/file.txt',
      bucket: 'my bucket',
      key: 'file.txt',
    },
    {
      name: 'an encoded slash in the key',
      copySource: 'source-bucket/a%2Fb.txt',
      bucket: 'source-bucket',
      key: 'a/b.txt',
    },
    {
      name: 'an encoded bucket separator',
      copySource: 'source-bucket%2Ffolder%2Fmy%20file%2B1%3F.txt',
      bucket: 'source-bucket',
      key: 'folder/my file+1?.txt',
    },
    {
      name: 'an encoded leading slash and bucket separator',
      copySource: '%2Fsource-bucket%2Ffolder%2Fmy%20file%2B1%3F.txt',
      bucket: 'source-bucket',
      key: 'folder/my file+1?.txt',
    },
    {
      name: 'a literal percent escape decoded only once',
      copySource: 'source-bucket/a%252Fb.txt',
      bucket: 'source-bucket',
      key: 'a%2Fb.txt',
    },
    {
      name: 'a malformed percent escape',
      copySource: 'source-bucket/100%-done.txt',
      bucket: 'source-bucket',
      key: '100%-done.txt',
    },
    {
      name: 'valid and malformed escapes in different segments',
      copySource: 'source-bucket/folder%20name/100%-done.txt',
      bucket: 'source-bucket',
      key: 'folder name/100%-done.txt',
    },
  ]

  it.each(cases)('parses $name for CopyObject', async ({ copySource, bucket, key }) => {
    const copyObject = vi.fn().mockResolvedValue({
      eTag: '"etag"',
      lastModified: new Date('2026-06-25T00:00:00.000Z'),
    })
    const storage = {
      from: vi.fn(() => ({ copyObject })),
    }
    const handler = new S3ProtocolHandler(storage as never, 'tenant-id')

    await handler.copyObject({
      Bucket: 'dest',
      Key: 'copied.txt',
      CopySource: copySource,
    })

    expect(storage.from).toHaveBeenCalledWith(bucket)
    expect(copyObject).toHaveBeenCalledWith(expect.objectContaining({ sourceKey: key }))
  })

  it.each(cases)('parses $name for UploadPartCopy', async ({ copySource, bucket, key }) => {
    const findObject = vi.fn().mockRejectedValue(new Error('lookup stops the test'))
    const findMultipartUpload = vi.fn().mockResolvedValue({
      version: 'test-version',
      user_metadata: null,
      metadata: null,
      bucket_id: 'dest',
      key: 'copied.txt',
    })
    const storage = {
      db: { asSuperUser: vi.fn(() => ({ findMultipartUpload })) },
      from: vi.fn(() => ({ findObject })),
    }
    const handler = new S3ProtocolHandler(storage as never, 'tenant-id')

    await expect(
      handler.uploadPartCopy({
        Bucket: 'dest',
        Key: 'copied.txt',
        UploadId: 'upload-id',
        PartNumber: 1,
        CopySource: copySource,
      })
    ).rejects.toThrow('lookup stops the test')

    expect(storage.from).toHaveBeenCalledWith(bucket)
    expect(findObject).toHaveBeenCalledWith(key, 'id,name,version,metadata')
  })
})

describe('S3 multipart reservation cleanup', () => {
  function createUpload(bucketLimit = 9) {
    const { db, multipart, permissionDb } = createMultipartDb(bucketLimit, 'upload-id')
    const parts: Array<{
      id: string
      upload_id: string
      part_number: number
      size: number
      etag: string
    }> = []
    let nextPartId = 0
    db.findObject.mockResolvedValue({
      name: 'source.txt',
      version: 'source-version',
      metadata: { size: 9 },
    })
    db.insertUploadPart.mockImplementation(async (part) => {
      parts.push({ id: `part-${++nextPartId}`, ...part })
    })
    db.findUploadPart.mockImplementation(async (_id: string, partNumber: number) => {
      return parts.findLast((part) => part.part_number === partNumber)
    })
    db.replaceUploadPart.mockImplementation(async (part) => {
      const removed: typeof parts = []
      for (let i = parts.length - 1; i >= 0; i--) {
        if (parts[i].part_number === part.part_number) {
          removed.push(...parts.splice(i, 1))
        }
      }
      parts.push({ id: `part-${++nextPartId}`, ...part })
      return removed
    })
    const backend = {
      uploadPart: vi.fn(
        async (
          _bucket: string,
          _key: string,
          _version: string,
          _uploadId: string,
          _partNumber: number,
          body: Readable
        ) => {
          for await (const _chunk of body) {
          }
          return { ETag: '"uploaded"' }
        }
      ),
      checkCopySourcePreconditions: vi.fn<StorageBackendAdapter['checkCopySourcePreconditions']>(),
      uploadPartCopy: vi.fn<StorageBackendAdapter['uploadPartCopy']>(async () => ({
        eTag: '"copied"',
      })),
    }
    const location = new TenantLocation(config.getConfig().storageS3Bucket)
    const handler = new S3ProtocolHandler(
      new Storage(backend as never, db as never, location),
      'tenant-id'
    )
    const copy = {
      Bucket: 'bucket',
      Key: 'object.txt',
      UploadId: 'upload-id',
      PartNumber: 1,
      CopySource: '/bucket/source.txt',
    }
    const upload = (partNumber: number, body: string) =>
      handler.uploadPart(
        {
          Bucket: copy.Bucket,
          Key: copy.Key,
          UploadId: copy.UploadId,
          PartNumber: partNumber,
          ContentLength: Buffer.byteLength(body),
          Body: Readable.from(body),
        },
        {}
      )
    return { handler, db, permissionDb, backend, multipart, parts, copy, upload }
  }

  it.each([{}, { CopySourceIfModifiedSince: new Date(NaN) }])(
    'skips the source check without usable conditions (%j)',
    async (extra) => {
      const { handler, backend, copy } = createUpload()
      await handler.uploadPartCopy({ ...copy, ...extra })
      expect(backend.checkCopySourcePreconditions).not.toHaveBeenCalled()
      expect(backend.uploadPartCopy.mock.calls[0][8]).toBeUndefined()
    }
  )

  it('drops an invalid date without dropping the ETag condition', async () => {
    const { handler, backend, copy } = createUpload()
    await handler.uploadPartCopy({
      ...copy,
      CopySourceIfMatch: '*',
      CopySourceIfModifiedSince: new Date(NaN),
    })
    expect(backend.checkCopySourcePreconditions.mock.calls[0][3]).toEqual({ ifMatch: '*' })
    expect(backend.uploadPartCopy.mock.calls[0][8]).toEqual({ ifMatch: '*' })
  })

  it('checks and forwards all four conditions for a ranged copy', async () => {
    const { handler, backend, multipart, parts, copy } = createUpload()
    const conditions = {
      ifMatch: '"source-etag"',
      ifNoneMatch: '"other"',
      ifModifiedSince: new Date('2025-01-01'),
      ifUnmodifiedSince: new Date('2027-01-01'),
    }
    await handler.uploadPartCopy({
      ...copy,
      CopySourceRange: 'bytes=2-6',
      CopySourceIfMatch: conditions.ifMatch,
      CopySourceIfNoneMatch: conditions.ifNoneMatch,
      CopySourceIfModifiedSince: conditions.ifModifiedSince,
      CopySourceIfUnmodifiedSince: conditions.ifUnmodifiedSince,
    })

    const source = 'tenant-id/bucket/source.txt'
    expect(backend.checkCopySourcePreconditions).toHaveBeenCalledExactlyOnceWith(
      expect.any(String),
      source,
      'source-version',
      conditions
    )
    expect(backend.uploadPartCopy).toHaveBeenCalledExactlyOnceWith(
      expect.any(String),
      'tenant-id/bucket/object.txt',
      'v1',
      copy.UploadId,
      copy.PartNumber,
      source,
      'source-version',
      expect.objectContaining({ fromByte: 2, toByte: 6 }),
      conditions
    )
    expectProgress(multipart, 5)
    expect(parts).toMatchObject([{ part_number: 1, size: 5, etag: '"copied"' }])
  })

  function s3BackendError(name: string, httpStatusCode: number) {
    return StorageBackendError.fromError(
      Object.assign(new Error(name), { name, $metadata: { httpStatusCode } })
    )
  }

  describe.each([
    { method: 'checkCopySourcePreconditions', reserved: false },
    { method: 'uploadPartCopy', reserved: true },
  ] as const)('when $method fails', ({ method, reserved }) => {
    it('preserves the original part and progress on 412', async () => {
      const { handler, db, backend, multipart, parts, copy } = createUpload()
      await handler.uploadPartCopy(copy)
      db.updateMultipartUploadProgress.mockClear()
      backend.uploadPartCopy.mockClear()
      backend[method].mockRejectedValueOnce(ERRORS.PreconditionFailed())

      await expect(
        handler.uploadPartCopy({
          ...copy,
          CopySourceRange: 'bytes=2-6',
          CopySourceIfMatch: '"stale"',
        })
      ).rejects.toMatchObject({ code: ErrorCode.PreconditionFailed, httpStatusCode: 412 })

      expect(backend.uploadPartCopy).toHaveBeenCalledTimes(reserved ? 1 : 0)
      expect(db.updateMultipartUploadProgress.mock.calls.map(([, size]) => size)).toEqual(
        reserved ? [14, 9] : []
      )
      expectProgress(multipart, 9)
      expect(parts).toMatchObject([{ part_number: 1, size: 9, etag: '"copied"' }])
    })

    it.each([
      ['S3 NoSuchKey', s3BackendError('NoSuchKey', 404)],
      ['unwrapped S3 NoSuchKey', s3BackendError('NoSuchKey', 404).getOriginalError()],
      ['filesystem ENOENT', Object.assign(new Error('missing'), { code: 'ENOENT' })],
    ])('maps %s to NoSuchKey', async (_, error) => {
      const { handler, backend, multipart, parts, copy } = createUpload()
      backend[method].mockRejectedValueOnce(error)
      await expect(
        handler.uploadPartCopy({ ...copy, CopySourceIfMatch: '*' })
      ).rejects.toMatchObject({
        code: ErrorCode.NoSuchKey,
        httpStatusCode: 404,
      })
      expectProgress(multipart, 0)
      expect(parts).toEqual([])
    })

    it.each([
      ['NotFound', 404],
      ['NoSuchBucket', 404],
      ['NoSuchUpload', 404],
      ['AccessDenied', 403],
    ])('preserves upstream %s', async (name, status) => {
      const { handler, backend, multipart, parts, copy } = createUpload()
      const error = s3BackendError(name, status)
      backend[method].mockRejectedValueOnce(error)
      await expect(handler.uploadPartCopy({ ...copy, CopySourceIfMatch: '*' })).rejects.toBe(error)
      expectProgress(multipart, 0)
      expect(parts).toEqual([])
    })
  })

  it.each(['backend', 'part row'] as const)(
    'allows a copy retry after the %s fails',
    async (failure) => {
      const { handler, db, backend, multipart, parts, copy } = createUpload()
      const error = new Error('copy failed')
      if (failure === 'backend') {
        backend.uploadPartCopy.mockRejectedValueOnce(error)
      } else {
        db.replaceUploadPart.mockRejectedValueOnce(error)
      }

      await expect(handler.uploadPartCopy(copy)).rejects.toBe(error)
      expect(multipart.in_progress_size).toBe(0)
      expect(decrypt(multipart.upload_signature)).toBe('progress:0')
      expect(parts).toEqual([])

      await expect(handler.uploadPartCopy(copy)).resolves.toEqual({
        responseBody: { CopyPartResult: { ETag: '"copied"', LastModified: undefined } },
      })
      expect(multipart.in_progress_size).toBe(9)
      expect(decrypt(multipart.upload_signature)).toBe('progress:9')
      expect(parts).toEqual([
        expect.objectContaining({ part_number: 1, size: 9, etag: '"copied"' }),
      ])
    }
  )

  function expectProgress(
    multipart: { in_progress_size: number; upload_signature: string },
    size: number
  ) {
    expect(multipart.in_progress_size).toBe(size)
    expect(decrypt(multipart.upload_signature)).toBe(`progress:${size}`)
  }

  function failNextCommit(
    db: ReturnType<typeof createUpload>['db'],
    spy: { mock: { calls: unknown[] } },
    error: unknown,
    onBeforeThrow?: () => void
  ) {
    const defaultWithTransaction = db.withTransaction.getMockImplementation()!
    db.withTransaction.mockImplementation(async (callback) => {
      const callsBefore = spy.mock.calls.length
      const result = await defaultWithTransaction(callback)
      if (spy.mock.calls.length > callsBefore) {
        db.withTransaction.mockImplementation(defaultWithTransaction)
        onBeforeThrow?.()
        throw error
      }
      return result
    })
  }

  it('keeps the original part reserved until a replacement upload succeeds and frees bytes for later parts', async () => {
    const { backend, multipart, parts, upload } = createUpload()

    await upload(1, '123456789')
    expectProgress(multipart, 9)

    const error = new Error('upload failed')
    backend.uploadPart.mockRejectedValueOnce(error)
    await expect(upload(1, '12345')).rejects.toBe(error)
    expectProgress(multipart, 9)

    await upload(1, '12345')
    expectProgress(multipart, 5)
    expect(parts).toEqual([expect.objectContaining({ part_number: 1, size: 5 })])

    await upload(2, '6789')
    expectProgress(multipart, 9)

    await expect(upload(3, 'x')).rejects.toMatchObject({ code: ErrorCode.EntityTooLarge })
    expect(multipart.in_progress_size).toBe(9)
  })

  it.each([
    {
      name: 'bounds overlapping unequal same-part writes at the larger size',
      firstBody: '12345',
      secondBody: '0123456789',
      expectedProgress: 10,
    },
    {
      name: 'keeps overlapping same-size retries exact',
      firstBody: '12345',
      secondBody: 'abcde',
      expectedProgress: 5,
    },
  ])(
    '$name when recording finishes out of order',
    async ({ firstBody, secondBody, expectedProgress }) => {
      const { backend, multipart, upload } = createUpload(15)
      const firstUploadPaused = Promise.withResolvers<void>()
      const firstUploadStarted = Promise.withResolvers<void>()

      const originalUploadPart = backend.uploadPart.getMockImplementation()!
      backend.uploadPart.mockImplementationOnce(async (...args) => {
        const result = await originalUploadPart(...args)
        firstUploadStarted.resolve()
        await firstUploadPaused.promise
        return result
      })

      const first = upload(1, firstBody)
      await firstUploadStarted.promise

      await upload(1, secondBody)
      expect(multipart.in_progress_size).toBe(
        Buffer.byteLength(firstBody) + Buffer.byteLength(secondBody)
      )

      firstUploadPaused.resolve()
      await first

      expectProgress(multipart, expectedProgress)
      await upload(2, 'x'.repeat(15 - expectedProgress))
      expect(multipart.in_progress_size).toBe(15)
      await expect(upload(3, 'x')).rejects.toMatchObject({ code: ErrorCode.EntityTooLarge })
    }
  )

  it('keeps the original part reserved until a replacement copy succeeds', async () => {
    const { handler, backend, multipart, copy } = createUpload()
    await handler.uploadPartCopy(copy)

    const replacement = { ...copy, CopySourceRange: 'bytes=2-6' }
    const error = new Error('copy failed')
    backend.uploadPartCopy.mockRejectedValueOnce(error)

    await expect(handler.uploadPartCopy(replacement)).rejects.toBe(error)
    expectProgress(multipart, 9)

    await handler.uploadPartCopy(replacement)
    expectProgress(multipart, 5)
  })

  it.each(['upload', 'copy'] as const)(
    'does not double-release replacement bytes when %s loses the commit acknowledgement',
    async (mode) => {
      const { handler, db, multipart, copy, upload } = createUpload(15)
      await upload(1, '12345')
      await upload(2, '67890')
      expectProgress(multipart, 10)

      const commitError = new Error('connection terminated unexpectedly')
      failNextCommit(db, db.replaceUploadPart, commitError)
      const replacementCopy = { ...copy, CopySourceRange: 'bytes=0-4' }
      const runReplacement = () =>
        mode === 'upload' ? upload(1, 'abcde') : handler.uploadPartCopy(replacementCopy)

      await expect(runReplacement()).rejects.toBe(commitError)
      expectProgress(multipart, 10)

      await runReplacement()
      expectProgress(multipart, 10)

      await expect(upload(3, '123456')).rejects.toMatchObject({ code: ErrorCode.EntityTooLarge })
      expect(multipart.in_progress_size).toBe(10)
    }
  )

  it.each(['replace', 'decrement'] as const)(
    'releases the replacement reservation when recording rolls back during %s before commit',
    async (stage) => {
      const { db, multipart, upload } = createUpload(15)
      await upload(1, '12345')
      await upload(2, '67890')

      const dbError = new Error(`${stage} failed`)
      if (stage === 'replace') {
        db.replaceUploadPart.mockRejectedValueOnce(dbError)
      } else {
        const defaultUpdate = db.updateMultipartUploadProgress.getMockImplementation()!
        let updateCalls = 0
        db.updateMultipartUploadProgress.mockImplementation(async (...args) => {
          if (++updateCalls === 2) throw dbError
          return defaultUpdate(...args)
        })
      }

      await expect(upload(1, 'abcde')).rejects.toBe(dbError)
      expectProgress(multipart, 10)

      await upload(3, '12345')
      expect(multipart.in_progress_size).toBe(15)
    }
  )

  it('releases the replacement reservation when PostgreSQL definitively rolls back COMMIT', async () => {
    const { db, multipart, parts, upload } = createUpload(15)
    await upload(1, '12345')
    await upload(2, '67890')

    const serializationFailure = new DatabaseError('could not serialize access', 26, 'error')
    serializationFailure.code = '40001'
    const commitError = DBError.fromDBError(serializationFailure)
    const savedMultipart = { ...multipart }
    const savedParts = [...parts]

    failNextCommit(db, db.replaceUploadPart, commitError, () => {
      Object.assign(multipart, savedMultipart, {
        in_progress_size: 15,
        upload_signature: encrypt('progress:15'),
      })
      parts.splice(0, parts.length, ...savedParts)
    })

    await expect(upload(1, 'abcde')).rejects.toBe(commitError)
    expectProgress(multipart, 10)

    await upload(1, 'abcde')
    expectProgress(multipart, 10)
    await upload(3, '12345')
    expect(multipart.in_progress_size).toBe(15)
  })

  it('releases the reservation when legacy insertUploadPart fails without migration 0081', async () => {
    const { db, multipart, upload } = createUpload(15)
    db.hasMigration.mockResolvedValue(false)
    const dbError = new Error('legacy insert failed')
    db.insertUploadPart.mockRejectedValueOnce(dbError)

    await expect(upload(1, '12345')).rejects.toBe(dbError)
    expect(db.replaceUploadPart).not.toHaveBeenCalled()
    expectProgress(multipart, 0)
  })

  it('does not release the reservation when legacy insertUploadPart loses the commit acknowledgement', async () => {
    const { db, multipart, upload } = createUpload(15)
    db.hasMigration.mockResolvedValue(false)
    await upload(1, '12345')

    const commitError = new Error('connection terminated unexpectedly')
    failNextCommit(db, db.insertUploadPart, commitError)

    await expect(upload(2, '67890')).rejects.toBe(commitError)
    expectProgress(multipart, 10)
  })

  it('releases only the replacement bytes if the client cancels during reservation', async () => {
    const { handler, permissionDb, backend, multipart, copy } = createUpload()
    await handler.uploadPartCopy({ ...copy, CopySourceRange: 'bytes=0-7' })
    const controller = new AbortController()
    permissionDb.upsertObject.mockImplementationOnce(async () => {
      controller.abort()
      return {}
    })

    await expect(
      handler.uploadPart(
        {
          Bucket: copy.Bucket,
          Key: copy.Key,
          UploadId: copy.UploadId,
          PartNumber: 1,
          ContentLength: 6,
          Body: Readable.from('abcdef'),
        },
        { signal: controller.signal }
      )
    ).rejects.toMatchObject({ code: 'AbortedTerminate' })

    expect(backend.uploadPart).not.toHaveBeenCalled()
    expect(multipart.in_progress_size).toBe(8)
    await handler.uploadPartCopy({ ...copy, PartNumber: 2, CopySourceRange: 'bytes=8-8' })
    expect(multipart.in_progress_size).toBe(9)
  })

  it('preserves another completed part when a ranged copy fails', async () => {
    const { handler, db, backend, multipart, parts, copy } = createUpload()
    const error = new Error('copy failed')
    backend.uploadPartCopy.mockImplementationOnce(async () => {
      await handler.uploadPart(
        {
          Bucket: 'bucket',
          Key: 'object.txt',
          UploadId: 'upload-id',
          PartNumber: 2,
          ContentLength: 4,
          Body: Readable.from('four'),
        },
        {}
      )
      throw error
    })

    await expect(handler.uploadPartCopy({ ...copy, CopySourceRange: 'bytes=2-6' })).rejects.toBe(
      error
    )
    expect(db.findMultipartUpload).toHaveBeenLastCalledWith(
      copy.UploadId,
      'in_progress_size,upload_signature',
      {
        forNoKeyUpdate: true,
      }
    )
    expect(multipart.in_progress_size).toBe(4)
    expect(decrypt(multipart.upload_signature)).toBe('progress:4')
    expect(parts).toEqual([
      expect.objectContaining({ part_number: 2, size: 4, etag: '"uploaded"' }),
    ])

    await expect(
      handler.uploadPartCopy({ ...copy, CopySourceRange: 'bytes=2-6' })
    ).resolves.toEqual({
      responseBody: { CopyPartResult: { ETag: '"copied"', LastModified: undefined } },
    })
    expect(multipart.in_progress_size).toBe(9)
    expect(decrypt(multipart.upload_signature)).toBe('progress:9')
    expect(parts).toEqual([
      expect.objectContaining({ part_number: 2, size: 4, etag: '"uploaded"' }),
      expect.objectContaining({ part_number: 1, size: 5, etag: '"copied"' }),
    ])
  })

  it('keeps the saved part size if formatting the copy response fails', async () => {
    const { handler, backend, multipart, parts, copy } = createUpload()
    backend.uploadPartCopy.mockImplementationOnce(async () => ({
      eTag: '"copied"',
      lastModified: new Date(NaN),
    }))

    await expect(handler.uploadPartCopy(copy)).rejects.toThrow(RangeError)
    expect(parts).toHaveLength(1)
    expect(multipart.in_progress_size).toBe(9)
    expect(decrypt(multipart.upload_signature)).toBe('progress:9')
  })

  it('preserves the copy error if reservation cleanup also fails', async () => {
    const { handler, db, backend, multipart, copy } = createUpload()
    const error = new Error('copy failed')
    const cleanupError = new Error('database unavailable')
    const logError = vi.spyOn(logSchema, 'error').mockImplementation(() => undefined)
    backend.uploadPartCopy.mockImplementationOnce(async () => {
      db.updateMultipartUploadProgress.mockRejectedValueOnce(cleanupError)
      throw error
    })

    await expect(handler.uploadPartCopy(copy)).rejects.toBe(error)
    expect(db.updateMultipartUploadProgress).toHaveBeenNthCalledWith(
      2,
      copy.UploadId,
      0,
      expect.any(String)
    )
    expect(logError).toHaveBeenCalledWith(
      expect.anything(),
      'Failed to update multipart upload progress',
      expect.objectContaining({ error: cleanupError })
    )
    expect(multipart.in_progress_size).toBe(9)
    expect(decrypt(multipart.upload_signature)).toBe('progress:9')
  })
})

describe('S3ProtocolHandler.uploadPart', () => {
  describe('size limits', () => {
    it.each([
      [0, 'part-data', 9, 'EntityTooLarge'],
      [0, '', 0, null],
      [9, 'part-data', 9, null],
      [null, 'part-data', 9, null],
      [8, 'part-data', 9, 'EntityTooLarge'],
      [null, 'part-data', 10, 'EntityTooSmall'],
      [null, '', 1, 'EntityTooSmall'],
      [null, 'part-data', 8, 'EntityTooLarge'],
    ])(
      'bucket limit %s, body "%s", declared length %s, error=%s',
      async (bucketLimit, body, contentLength, errorCode) => {
        const { db, multipart, uploadPart, partPath } = await createFileUpload(bucketLimit)
        const upload = uploadPart(1, body, contentLength)

        if (!errorCode) {
          await expect(upload).resolves.toHaveProperty('headers.etag')
          await expect(fsp.readFile(partPath, 'utf8')).resolves.toBe(body)
          expect(multipart.in_progress_size).toBe(Buffer.byteLength(body))
          expect(db.replaceUploadPart).toHaveBeenCalledWith(
            expect.objectContaining({ size: Buffer.byteLength(body) })
          )
        } else {
          await expect(upload).rejects.toMatchObject({ code: errorCode })
          expect(multipart.in_progress_size).toBe(0)
          expect(db.replaceUploadPart).not.toHaveBeenCalled()
          await expect(fsp.stat(partPath)).rejects.toMatchObject({ code: 'ENOENT' })
          expect(
            (await fsp.readdir(path.dirname(partPath))).filter((name) => name.endsWith('.tmp'))
          ).toEqual([])
          if (bucketLimit !== null && contentLength > bucketLimit) {
            expect(db.updateMultipartUploadProgress).not.toHaveBeenCalled()
          } else {
            expect(db.updateMultipartUploadProgress.mock.calls.map(([, size]) => size)).toEqual([
              contentLength,
              0,
            ])
          }
        }
      }
    )
  })

  it.each([
    { name: 'the part body is too short', contentLength: 10, error: 'EntityTooSmall' },
    { name: 'the client disconnects', contentLength: 9, abort: true, error: 'AbortedTerminate' },
  ])('aborts the backend upload when $name', async ({ contentLength, abort, error }) => {
    const tmpDir = await fsp.mkdtemp(path.join(os.tmpdir(), 'storage-multipart-abort-'))
    try {
      vi.stubEnv('STORAGE_FILE_BACKEND_PATH', tmpDir)
      config.getConfig({ reload: true })
      const backend = new FileBackend()
      const { storageS3Bucket } = config.getConfig()
      const location = new TenantLocation(storageS3Bucket)
      const multipart = {
        bucket_id: 'bucket',
        key: 'object.txt',
        version: 'v1',
        in_progress_size: 0,
        upload_signature: encrypt('progress:0'),
      }
      const db = {
        tenantId: 'tenant-id',
        asSuperUser: vi.fn(),
        hasMigration: vi.fn(async () => true),
        findBucketById: vi.fn(async () => ({ file_size_limit: null })),
        findMultipartUpload: vi.fn(async () => multipart),
        withTransaction: vi.fn(),
        testPermission: vi.fn(),
        upsertObject: vi.fn(async () => ({})),
        updateMultipartUploadProgress: vi.fn(
          async (_id: string, size: number, signature: string) => {
            multipart.in_progress_size = size
            multipart.upload_signature = signature
          }
        ),
        insertUploadPart: vi.fn(async () => ({})),
        findUploadPart: vi.fn(async () => undefined),
        replaceUploadPart: vi.fn(async () => []),
      }
      db.asSuperUser.mockReturnValue(db)
      db.withTransaction.mockImplementation((callback) => callback(db))
      db.testPermission.mockImplementation((callback) => callback(db))
      const controller = new AbortController()
      const backendUploadPart = vi
        .spyOn(backend as StorageBackendAdapter, 'uploadPart')
        .mockImplementation(
          async (_bucket, _key, _version, _uploadId, _partNumber, _body, _length, signal) => {
            if (abort) controller.abort()
            return new Promise((_, reject) => {
              const err = Object.assign(new Error('aborted'), { name: 'AbortError' })
              if (signal?.aborted) return reject(err)
              signal?.addEventListener('abort', () => reject(err), { once: true })
            })
          }
        )
      const handler = new S3ProtocolHandler(
        new Storage(backend, db as never, location),
        'tenant-id'
      )

      await expect(
        handler.uploadPart(
          {
            Bucket: 'bucket',
            Key: 'object.txt',
            UploadId: 'upload-id',
            PartNumber: 1,
            ContentLength: contentLength,
            Body: Readable.from('part-data'),
          },
          { signal: controller.signal }
        )
      ).rejects.toMatchObject({ code: error })

      expect(backendUploadPart.mock.calls[0][7]).toBeInstanceOf(AbortSignal)
      expect(db.updateMultipartUploadProgress.mock.calls.map(([, size]) => size)).toEqual([
        contentLength,
        0,
      ])
    } finally {
      vi.unstubAllEnvs()
      config.getConfig({ reload: true })
      await removePath(tmpDir)
    }
  })

  it.each([
    { bucket_id: 'other-bucket', key: 'object.txt', mismatch: 'bucket' },
    { bucket_id: 'bucket', key: 'other-key.txt', mismatch: 'key' },
  ])(
    'checks upload identity before looking up the bucket for a $mismatch mismatch',
    async ({ bucket_id, key }) => {
      const uploadId = 'test-upload-id'
      const findBucket = vi.fn().mockRejectedValue(ERRORS.NoSuchBucket('bucket'))
      const findMultipartUpload = vi.fn().mockResolvedValue({
        version: 'test-version',
        user_metadata: null,
        metadata: null,
        bucket_id,
        key,
      })
      const testPermission = vi.fn()
      const withTransaction = vi.fn()
      const uploadPart = vi.fn()

      const storage = {
        asSuperUser: vi.fn(() => ({
          findBucket,
        })),
        db: {
          tenantId: 'tenant-id',
          asSuperUser: vi.fn(() => ({
            findMultipartUpload,
            withTransaction,
          })),
          testPermission,
        },
        backend: {
          uploadPart,
        },
        location: {
          getKeyLocation: vi.fn(),
        },
      }
      const handler = new S3ProtocolHandler(storage as never, 'tenant-id')

      await expect(
        handler.uploadPart(
          {
            Bucket: 'bucket',
            Key: 'object.txt',
            UploadId: uploadId,
            PartNumber: 1,
            ContentLength: 1,
            Body: Readable.from(['a']),
          },
          {}
        )
      ).rejects.toMatchObject({
        code: ErrorCode.NoSuchUpload,
        httpStatusCode: 404,
        message: 'Upload not found',
      })

      expect(findBucket).not.toHaveBeenCalled()
      expect(testPermission).not.toHaveBeenCalled()
      expect(withTransaction).not.toHaveBeenCalled()
      expect(uploadPart).not.toHaveBeenCalled()
    }
  )

  function createPartAccountingFixture(options: {
    inProgress: number
    signature?: string
    hasPartsIndex?: boolean
    storedPart?: S3PartUploadSize
    deletedParts?: S3PartUploadSize[]
  }) {
    const { db, multipart } = createMultipartDb(null, 'upload-id')
    multipart.in_progress_size = options.inProgress
    multipart.upload_signature = options.signature ?? encrypt(`progress:${options.inProgress}`)
    db.hasMigration.mockImplementation(async () => options.hasPartsIndex ?? true)
    db.findUploadPart.mockImplementation(async () => options.storedPart)
    db.replaceUploadPart.mockImplementation(async () => options.deletedParts ?? [])
    const handler = new S3ProtocolHandler({ db } as never, 'tenant-id')
    const makePart = (size: number) => ({
      upload_id: 'upload-id',
      version: 'v1',
      part_number: 1,
      etag: 'etag',
      key: 'object.txt',
      bucket_id: 'bucket',
      owner_id: undefined,
      size,
    })
    return { handler, db, multipart, makePart }
  }

  it.each([
    {
      mode: 'record' as const,
      name: 'progress is below replaced size',
      inProgress: 3,
      signature: encrypt('progress:3'),
    },
    {
      mode: 'record' as const,
      name: 'progress is below replaced plus new part size',
      inProgress: 7,
      signature: encrypt('progress:7'),
    },
    {
      mode: 'record' as const,
      name: 'signature mismatches',
      inProgress: 10,
      signature: encrypt('progress:8'),
    },
    {
      mode: 'record' as const,
      name: 'signature is corrupted',
      inProgress: 10,
      signature: 'not-valid-ciphertext',
    },
    {
      mode: 'release' as const,
      name: 'progress drifted below contentLength',
      inProgress: 3,
      signature: encrypt('progress:3'),
    },
    {
      mode: 'release' as const,
      name: 'signature mismatches',
      inProgress: 5,
      signature: encrypt('progress:9'),
    },
    {
      mode: 'release' as const,
      name: 'signature is corrupted',
      inProgress: 5,
      signature: 'not-valid-ciphertext',
    },
  ])(
    'skips releasing progress during $mode when $name',
    async ({ mode, inProgress, signature }) => {
      const logWarning = vi.spyOn(logSchema, 'warning').mockImplementation(() => undefined)
      const { handler, db, multipart, makePart } = createPartAccountingFixture({
        inProgress,
        signature,
        deletedParts: mode === 'record' ? [{ id: 'part-1', size: 5 }] : undefined,
      })

      if (mode === 'record') {
        await handler['recordUploadPart'](makePart(5), 'part-1')
        expect(db.replaceUploadPart).toHaveBeenCalledWith(
          expect.objectContaining({ upload_id: 'upload-id', part_number: 1, size: 5 })
        )
        expect(db.insertUploadPart).not.toHaveBeenCalled()
      } else {
        await handler['releasePartUploadProgress']('upload-id', 5)
      }

      expect(db.findMultipartUpload).toHaveBeenCalledWith(
        'upload-id',
        'in_progress_size,upload_signature',
        { forNoKeyUpdate: true }
      )
      expect(db.updateMultipartUploadProgress).not.toHaveBeenCalled()
      expect(multipart.in_progress_size).toBe(inProgress)
      expect(multipart.upload_signature).toBe(signature)
      expect(logWarning).toHaveBeenCalledWith(
        expect.anything(),
        expect.stringContaining('Skipped releasing multipart upload progress'),
        expect.objectContaining({
          type: 's3',
          tenantId: 'tenant-id',
          project: 'tenant-id',
          metadata: JSON.stringify({ uploadId: 'upload-id' }),
        })
      )
    }
  )

  it('replaces a zero-byte part row atomically without updating progress', async () => {
    const { handler, db, makePart } = createPartAccountingFixture({
      inProgress: 5,
      deletedParts: [{ id: 'part-1', size: 0 }],
    })

    await handler['recordUploadPart'](makePart(5), 'part-1')

    expect(db.replaceUploadPart).toHaveBeenCalledWith(
      expect.objectContaining({ upload_id: 'upload-id', part_number: 1, size: 5 })
    )
    expect(db.updateMultipartUploadProgress).not.toHaveBeenCalled()
  })

  it.each([
    {
      name: 'bounds released bytes to min(deleted, new) when progress covers both overlapping parts',
      inProgress: 13,
      expectedProgress: 8,
      shouldUpdate: true,
    },
    {
      name: 'skips releasing overlapping bytes when drift leaves progress below deleted plus new',
      inProgress: 11,
      expectedProgress: 11,
      shouldUpdate: false,
    },
  ])(
    '$name and the deleted part ID differs from admission',
    async ({ inProgress, expectedProgress, shouldUpdate }) => {
      const { handler, db, multipart, makePart } = createPartAccountingFixture({
        inProgress,
        deletedParts: [{ id: 'part-concurrent', size: 8 }],
      })

      await handler['recordUploadPart'](makePart(5), 'part-admission')

      expect(db.replaceUploadPart).toHaveBeenCalledOnce()
      expect(multipart.in_progress_size).toBe(expectedProgress)
      expect(decrypt(multipart.upload_signature)).toBe(`progress:${expectedProgress}`)
      if (shouldUpdate) {
        expect(db.updateMultipartUploadProgress).toHaveBeenCalledOnce()
      } else {
        expect(db.updateMultipartUploadProgress).not.toHaveBeenCalled()
      }
    }
  )

  it('skips releasing bytes when multiple deleted rows are present without an expected ID match', async () => {
    const { handler, db, multipart, makePart } = createPartAccountingFixture({
      inProgress: 20,
      deletedParts: [
        { id: 'part-a', size: 5 },
        { id: 'part-b', size: 8 },
      ],
    })

    await handler['recordUploadPart'](makePart(5), undefined)

    expect(db.updateMultipartUploadProgress).not.toHaveBeenCalled()
    expect(multipart.in_progress_size).toBe(20)
  })

  it('skips unindexed part lookup and deletion when migration 0081 is not installed', async () => {
    const { handler, db, multipart, makePart } = createPartAccountingFixture({
      inProgress: 5,
      hasPartsIndex: false,
    })

    const replacedPartId = await handler['shouldAllowPartUpload']('upload-id', 1, 4, 10)
    expect(replacedPartId).toBeUndefined()
    expect(db.findUploadPart).not.toHaveBeenCalled()
    expect(multipart.in_progress_size).toBe(9)

    db.findMultipartUpload.mockClear()
    await handler['recordUploadPart'](makePart(4))
    expect(db.findMultipartUpload).not.toHaveBeenCalled()
    expect(db.replaceUploadPart).not.toHaveBeenCalled()
    expect(db.insertUploadPart).toHaveBeenCalledWith(
      expect.objectContaining({ part_number: 1, size: 4 })
    )
  })

  it('skips looking up a prior part during admission when in_progress_size is zero', async () => {
    const { handler, db, multipart } = createPartAccountingFixture({
      inProgress: 0,
      storedPart: { id: 'part-1', size: 5 },
    })

    const replacedPartId = await handler['shouldAllowPartUpload']('upload-id', 1, 4, 10)

    expect(replacedPartId).toBeUndefined()
    expect(db.findMultipartUpload).toHaveBeenCalledWith(
      'upload-id',
      'in_progress_size,upload_signature',
      { forNoKeyUpdate: true }
    )
    expect(db.findUploadPart).not.toHaveBeenCalled()
    expect(multipart.in_progress_size).toBe(4)
  })

  it('does not admit a replacement larger than the file size limit when progress drifted below the replaced part', async () => {
    const { handler, db } = createPartAccountingFixture({
      inProgress: 2,
      storedPart: { id: 'part-1', size: 5 },
    })

    await expect(handler['shouldAllowPartUpload']('upload-id', 1, 12, 7)).rejects.toMatchObject({
      code: ErrorCode.EntityTooLarge,
    })
    expect(db.findUploadPart).not.toHaveBeenCalled()
    expect(db.updateMultipartUploadProgress).not.toHaveBeenCalled()
  })

  it('skips opening a transaction when failure cleanup has zero bytes to release', async () => {
    const { handler, db } = createPartAccountingFixture({ inProgress: 5 })

    await handler['releasePartUploadProgress']('upload-id', 0)

    expect(db.withTransaction).not.toHaveBeenCalled()
    expect(db.findMultipartUpload).not.toHaveBeenCalled()
  })

  it('rejects a corrupted upload signature with InvalidUploadSignature during admission', async () => {
    const { handler, db } = createPartAccountingFixture({
      inProgress: 0,
      signature: 'not-valid-ciphertext',
    })

    await expect(handler['shouldAllowPartUpload']('upload-id', 1, 5, 10)).rejects.toMatchObject({
      code: ErrorCode.InvalidUploadSignature,
    })
    expect(db.findUploadPart).not.toHaveBeenCalled()
    expect(db.updateMultipartUploadProgress).not.toHaveBeenCalled()
  })
})

describe('S3ProtocolHandler.uploadPartCopy', () => {
  it('returns NoSuchUpload before looking up the copy source or buckets when the UploadId belongs to a different key', async () => {
    const uploadId = 'test-upload-id'
    const findMultipartUpload = vi.fn().mockResolvedValue({
      version: 'test-version',
      user_metadata: null,
      metadata: null,
      bucket_id: 'bucket',
      key: 'other-key.txt',
    })
    const findObject = vi.fn().mockResolvedValue({ metadata: { size: 10 } })
    const withTransaction = vi.fn()

    const storage = {
      db: {
        findObject,
        asSuperUser: vi.fn(() => ({
          findMultipartUpload,
          withTransaction,
        })),
      },
    }
    const handler = new S3ProtocolHandler(storage as never, 'tenant-id')

    await expect(
      handler.uploadPartCopy({
        Bucket: 'bucket',
        Key: 'object.txt',
        UploadId: uploadId,
        PartNumber: 1,
        CopySource: 'private-bucket/secret.txt',
      })
    ).rejects.toMatchObject({ code: ErrorCode.NoSuchUpload, httpStatusCode: 404 })

    expect(findObject).not.toHaveBeenCalled()
    expect(withTransaction).not.toHaveBeenCalled()
  })
})

describe('S3ProtocolHandler missing bucket error mapping', () => {
  function createMissingBucketStorage(findBucket: ReturnType<typeof vi.fn>) {
    const findObject = vi.fn().mockRejectedValue(ERRORS.NoSuchKey('missing.txt'))
    const copyObject = vi.fn().mockRejectedValue(ERRORS.NoSuchKey('missing.txt'))

    const storage = {
      asSuperUser: vi.fn(() => ({
        findBucket,
      })),
      from: vi.fn(() => ({
        findObject,
        copyObject,
      })),
    }

    return {
      copyObject,
      findObject,
      handler: new S3ProtocolHandler(storage as never, 'tenant-id', 'owner-id'),
    }
  }

  it('throws NoSuchBucket from getObject when the bucket does not exist', async () => {
    const findBucket = vi.fn().mockRejectedValue(ERRORS.NoSuchBucket('missing-bucket'))
    const { findObject, handler } = createMissingBucketStorage(findBucket)

    await expect(
      handler.getObject({ Bucket: 'missing-bucket', Key: 'missing.txt' })
    ).rejects.toMatchObject({
      code: ErrorCode.NoSuchBucket,
    })

    expect(findObject).toHaveBeenCalledWith('missing.txt', 'version,user_metadata,metadata')
    expect(findBucket).toHaveBeenCalledWith('missing-bucket')
  })

  it('rethrows NoSuchKey from getObject when the bucket exists', async () => {
    const findBucket = vi.fn().mockResolvedValue({ id: 'existing-bucket' })
    const { handler } = createMissingBucketStorage(findBucket)

    await expect(
      handler.getObject({ Bucket: 'existing-bucket', Key: 'missing.txt' })
    ).rejects.toMatchObject({
      code: ErrorCode.NoSuchKey,
    })

    expect(findBucket).toHaveBeenCalledWith('existing-bucket')
  })

  it('throws NoSuchBucket from getObjectTagging when the bucket does not exist', async () => {
    const findBucket = vi.fn().mockRejectedValue(ERRORS.NoSuchBucket('missing-bucket'))
    const { findObject, handler } = createMissingBucketStorage(findBucket)

    await expect(
      handler.getObjectTagging({ Bucket: 'missing-bucket', Key: 'missing.txt' })
    ).rejects.toMatchObject({
      code: ErrorCode.NoSuchBucket,
    })

    expect(findObject).toHaveBeenCalledWith('missing.txt', 'id')
    expect(findBucket).toHaveBeenCalledWith('missing-bucket')
  })

  it('rethrows NoSuchKey from getObjectTagging when the bucket exists', async () => {
    const findBucket = vi.fn().mockResolvedValue({ id: 'existing-bucket' })
    const { handler } = createMissingBucketStorage(findBucket)

    await expect(
      handler.getObjectTagging({ Bucket: 'existing-bucket', Key: 'missing.txt' })
    ).rejects.toMatchObject({
      code: ErrorCode.NoSuchKey,
    })

    expect(findBucket).toHaveBeenCalledWith('existing-bucket')
  })

  it('throws NoSuchBucket from copyObject when the source bucket does not exist', async () => {
    const findBucket = vi.fn().mockRejectedValue(ERRORS.NoSuchBucket('missing-bucket'))
    const { copyObject, handler } = createMissingBucketStorage(findBucket)

    await expect(
      handler.copyObject({
        Bucket: 'dest-bucket',
        Key: 'dest.txt',
        CopySource: '/missing-bucket/missing.txt',
      })
    ).rejects.toMatchObject({
      code: ErrorCode.NoSuchBucket,
    })

    expect(copyObject).toHaveBeenCalledOnce()
    expect(findBucket).toHaveBeenCalledWith('missing-bucket')
  })

  it('rethrows NoSuchKey from copyObject when the source bucket exists', async () => {
    const findBucket = vi.fn().mockResolvedValue({ id: 'existing-bucket' })
    const { handler } = createMissingBucketStorage(findBucket)

    await expect(
      handler.copyObject({
        Bucket: 'dest-bucket',
        Key: 'dest.txt',
        CopySource: '/existing-bucket/missing.txt',
      })
    ).rejects.toMatchObject({
      code: ErrorCode.NoSuchKey,
    })

    expect(findBucket).toHaveBeenCalledWith('existing-bucket')
  })
})
