import { getEventListeners } from 'node:events'
import * as fsp from 'node:fs/promises'
import http from 'node:http'
import net from 'node:net'
import os from 'node:os'
import path from 'node:path'
import { PassThrough, Readable, type Transform } from 'node:stream'
import { buffer } from 'node:stream/consumers'
import { gzipSync } from 'node:zlib'
import * as s3Sdk from '@aws-sdk/client-s3'
import { decrypt, encrypt } from '@internal/auth'
import { ErrorCode } from '@internal/errors'
import {
  GATEWAY_ENCODING_HEADER,
  OPAQUE_ENCODING_PROTOCOL,
  STORED_CONTENT_ENCODING_HEADER,
} from '@internal/http/content-encoding'
import { ByteCounterStream } from '@internal/streams'
import { MAX_OBJECTS_PER_REQUEST } from '@storage/limits'
import type { FastifyInstance, FastifyRequest } from 'fastify'
import type { JSONSchema } from 'json-schema-to-ts'
import { onTestFinished, vi } from 'vitest'
import { getConfig } from '../../../config'
import type { StorageBackendAdapter } from '../../../storage/backend/adapter'
import { withOptionalVersion } from '../../../storage/backend/adapter'
import { FileBackend } from '../../../storage/backend/file'
import { S3Backend } from '../../../storage/backend/s3/adapter'
import { ObjectAdminDelete } from '../../../storage/events'
import { MAX_PART_SIZE, S3ProtocolHandler } from '../../../storage/protocols/s3/s3-handler'
import { ChunkSignatureV4Parser } from '../../../storage/protocols/s3/signature-v4-stream'
import type { Obj } from '../../../storage/schemas'
import { Uploader } from '../../../storage/uploader'
import {
  createFileUpload,
  expectNoPartCommitted,
  hookMultipartStage,
} from '../../../test/utils/s3-multipart'
import { blobResponse } from '../../plugins/blob-response'
import { ROUTE_OPERATIONS } from '../operations'
import AbortMultiPartUpload from './commands/abort-multipart-upload'
import CompleteMultipartUpload from './commands/complete-multipart-upload'
import CopyObject from './commands/copy-object'
import CreateMultipartUpload from './commands/create-multipart-upload'
import ListMultipartUploads from './commands/list-multipart-uploads'
import ListObjects from './commands/list-objects'
import ListParts from './commands/list-parts'
import PutObject from './commands/put-object'
import UploadPart from './commands/upload-part'
import UploadPartCopy from './commands/upload-part-copy'
import {
  collectHeaderSelectorNames,
  collectQuerySelectorKeys,
  findArraySchemaPaths,
  findQueryKey,
  getRouter,
  isSensitiveHeaderSelectorName,
  type RouteQuery,
  Router,
  type S3Router,
  unsupportedSubresources,
} from './router'

type S3HandlerStorage = ConstructorParameters<typeof S3ProtocolHandler>[0]

describe('S3 schema path discovery', () => {
  it('finds nested array paths through array items', () => {
    const schema = {
      type: 'object',
      properties: {
        Items: {
          type: 'array',
          items: {
            type: 'object',
            properties: {
              Parts: { type: 'array', items: { type: 'string' } },
            },
          },
        },
      },
    } satisfies JSONSchema

    expect(findArraySchemaPaths([schema])).toEqual(['Items', 'Items.Parts'])
  })
})

function createHandler() {
  return new S3ProtocolHandler({} as unknown as S3HandlerStorage, 'tenant-id')
}

describe('S3 router query matching', () => {
  it('parses key-only query params with an undefined value', () => {
    const router = new Router()

    expect(router.parseQueryMatch('uploads')).toEqual({
      key: 'uploads',
      value: undefined,
    })
  })

  it('matches key-only query params when the property exists', () => {
    const router = new Router()

    router.post(
      '/:Bucket/*?uploads',
      {
        schema: {},
        operation: 'test.operation',
      },
      async () => ({})
    )

    const route = router.routes().get('/:Bucket/*')?.[0]
    expect(route).toBeDefined()

    expect(router.matchRoute(route!, undefined, { uploads: undefined }, {})).toBe(true)
  })

  it('matches valued query params when the value matches', () => {
    const router = new Router()

    router.get(
      '/:Bucket/*?list-type=2',
      {
        schema: {},
        operation: 'test.operation',
      },
      async () => ({})
    )

    const route = router.routes().get('/:Bucket/*')?.[0]
    expect(route).toBeDefined()

    expect(router.matchRoute(route!, undefined, { 'list-type': '2' }, {})).toBe(true)
  })

  it('does not match valued query params when the value differs', () => {
    const router = new Router()

    router.get(
      '/:Bucket/*?list-type=2',
      {
        schema: {},
        operation: 'test.operation',
      },
      async () => ({})
    )

    const route = router.routes().get('/:Bucket/*')?.[0]
    expect(route).toBeDefined()

    expect(router.matchRoute(route!, undefined, { 'list-type': '1' }, {})).toBe(false)
  })

  it('matches wildcard routes even when the request has query params', () => {
    const router = new Router()

    router.get(
      '/:Bucket/*',
      {
        schema: {},
        operation: 'test.operation',
      },
      async () => ({})
    )

    const route = router.routes().get('/:Bucket/*')?.[0]
    expect(route).toBeDefined()

    expect(router.matchRoute(route!, undefined, { uploads: undefined }, {})).toBe(true)
  })

  it('does not enumerate request query keys for wildcard-only routes', () => {
    const router = new Router()

    router.get(
      '/:Bucket/*',
      {
        schema: {},
        operation: 'test.operation',
      },
      async () => ({})
    )

    const route = router.routes().get('/:Bucket/*')?.[0]
    expect(route).toBeDefined()

    const query = new Proxy(
      {},
      {
        ownKeys: () => {
          throw new Error('wildcard-only query match should not enumerate request query keys')
        },
      }
    )

    expect(router.matchRoute(route!, undefined, query, {})).toBe(true)
  })

  it('requires every key-only query matcher to be present', () => {
    const router = new Router()

    router.put(
      '/:Bucket/*?partNumber&uploadId',
      {
        schema: {},
        operation: 'test.operation',
      },
      async () => ({})
    )

    const route = router.routes().get('/:Bucket/*')?.[0]
    expect(route).toBeDefined()

    expect(
      router.matchRoute(route!, undefined, { partNumber: '1', uploadId: 'upload-id' }, {})
    ).toBe(true)
    expect(router.matchRoute(route!, undefined, { partNumber: '1' }, {})).toBe(false)
    expect(router.matchRoute(route!, undefined, { uploadId: 'upload-id' }, {})).toBe(false)
    expect(router.matchRoute(route!, undefined, {}, {})).toBe(false)
  })

  it('allows wildcard query matchers to fall back when valued query matchers miss', () => {
    const router = new Router()

    router.get(
      '/:Bucket/*?list-type=2&*',
      {
        schema: {},
        operation: 'test.operation',
      },
      async () => ({})
    )

    const route = router.routes().get('/:Bucket/*')?.[0]
    expect(route).toBeDefined()

    expect(router.matchRoute(route!, undefined, { 'list-type': '2' }, {})).toBe(true)
    expect(router.matchRoute(route!, undefined, { 'list-type': '1' }, {})).toBe(true)
    expect(router.matchRoute(route!, undefined, {}, {})).toBe(true)
  })
})

describe('S3 router header matching', () => {
  it('matches routes that require a header by presence', () => {
    const router = new Router()

    router.put(
      '/:Bucket/*|x-amz-copy-source',
      {
        schema: {},
        operation: 'test.operation',
      },
      async () => ({})
    )

    const route = router.routes().get('/:Bucket/*')?.[0]
    expect(route).toBeDefined()

    expect(
      router.matchRoute(route!, undefined, {}, { 'x-amz-copy-source': '/source-bucket/source-key' })
    ).toBe(true)
  })

  it('matches routes that require a header value prefix', () => {
    const router = new Router()

    router.post(
      '/:Bucket|content-type=multipart/form-data',
      {
        schema: {},
        operation: 'test.operation',
      },
      async () => ({})
    )

    const route = router.routes().get('/:Bucket')?.[0]
    expect(route).toBeDefined()

    expect(
      router.matchRoute(
        route!,
        undefined,
        {},
        { 'content-type': 'multipart/form-data; boundary=abc123' }
      )
    ).toBe(true)
  })

  it('rejects routes when a required header is missing or has the wrong value', () => {
    const router = new Router()

    router.post(
      '/:Bucket|content-type=multipart/form-data',
      {
        schema: {},
        operation: 'test.operation',
      },
      async () => ({})
    )

    const route = router.routes().get('/:Bucket')?.[0]
    expect(route).toBeDefined()

    expect(router.matchRoute(route!, undefined, {}, {})).toBe(false)
    expect(router.matchRoute(route!, undefined, {}, { 'content-type': 'application/json' })).toBe(
      false
    )
  })

  it('requires query and header matchers to pass together', () => {
    const router = new Router()

    router.put(
      '/:Bucket/*?partNumber&uploadId|x-amz-copy-source',
      {
        schema: {},
        operation: 'test.operation',
      },
      async () => ({})
    )

    const route = router.routes().get('/:Bucket/*')?.[0]
    expect(route).toBeDefined()

    expect(
      router.matchRoute(
        route!,
        undefined,
        { partNumber: '1', uploadId: 'upload-id' },
        { 'x-amz-copy-source': '/source-bucket/source-key' }
      )
    ).toBe(true)
    expect(
      router.matchRoute(
        route!,
        undefined,
        { partNumber: '1' },
        { 'x-amz-copy-source': '/source-bucket/source-key' }
      )
    ).toBe(false)
    expect(
      router.matchRoute(route!, undefined, { partNumber: '1', uploadId: 'upload-id' }, {})
    ).toBe(false)
  })
})

describe('collectHeaderSelectorNames', () => {
  it('returns the x-amz-copy-source selector for the real PUT /:Bucket/* routes', () => {
    const routes = getRouter()
      .routes()
      .get('/:Bucket/*')
      ?.filter((route) => route.method === 'put' && route.type === undefined)
    expect(routes).toBeDefined()

    expect(collectHeaderSelectorNames(routes!)).toEqual(new Set(['x-amz-copy-source']))
  })

  it('lowercases header names and ignores value-prefix matchers like content-type', () => {
    const router = new Router()
    router.post(
      '/:Bucket|Content-Type=multipart/form-data',
      { schema: {}, operation: 'test.operation' },
      async () => ({})
    )

    const routes = router.routes().get('/:Bucket')
    expect(routes).toBeDefined()

    expect(collectHeaderSelectorNames(routes!)).toEqual(new Set(['content-type']))
  })

  it('automatically picks up a novel header-selector route with no code change', () => {
    const router = new Router()
    router.put(
      '/:Bucket/*|x-amz-test-selector',
      { schema: {}, operation: 'test.operation' },
      async () => ({})
    )
    router.put('/:Bucket/*', { schema: {}, operation: 'test.other' }, async () => ({}))

    const routes = router.routes().get('/:Bucket/*')
    expect(routes).toBeDefined()

    expect(collectHeaderSelectorNames(routes!)).toEqual(new Set(['x-amz-test-selector']))
  })

  it('returns an empty set for routes with no header selectors', () => {
    const router = new Router()
    router.get('/:Bucket', { schema: {}, operation: 'test.operation' }, async () => ({}))

    const routes = router.routes().get('/:Bucket')
    expect(routes).toBeDefined()

    expect(collectHeaderSelectorNames(routes!)).toEqual(new Set())
  })

  it('applies an optional predicate to filter which selector names are included', () => {
    const router = new Router()
    router.put(
      '/:Bucket/*|x-amz-copy-source',
      { schema: {}, operation: 'test.copy' },
      async () => ({})
    )
    router.put(
      '/:Bucket/*|content-type=multipart/form-data',
      { schema: {}, operation: 'test.form' },
      async () => ({})
    )

    const routes = router.routes().get('/:Bucket/*')
    expect(routes).toBeDefined()

    expect(collectHeaderSelectorNames(routes!, isSensitiveHeaderSelectorName)).toEqual(
      new Set(['x-amz-copy-source'])
    )
  })
})

describe('isSensitiveHeaderSelectorName', () => {
  it('treats content-type as safe', () => {
    expect(isSensitiveHeaderSelectorName('content-type')).toBe(false)
  })

  it('treats x-amz-copy-source as sensitive', () => {
    expect(isSensitiveHeaderSelectorName('x-amz-copy-source')).toBe(true)
  })

  it('treats an arbitrary, non-x-amz-prefixed header name as sensitive by default', () => {
    expect(isSensitiveHeaderSelectorName('x-custom-selector')).toBe(true)
    expect(isSensitiveHeaderSelectorName('some-other-header')).toBe(true)
  })
})

describe('S3 router route resolution', () => {
  it('registers lifecycle subresources for Standard buckets and explicit Iceberg rejection', async () => {
    const routes = getRouter().routes().get('/:Bucket') ?? []
    const cases = [
      ['get', { lifecycle: '' }, ROUTE_OPERATIONS.S3_GET_BUCKET_LIFECYCLE],
      ['put', { lifecycle: '' }, ROUTE_OPERATIONS.S3_PUT_BUCKET_LIFECYCLE],
      ['delete', { lifecycle: '' }, ROUTE_OPERATIONS.S3_DELETE_BUCKET_LIFECYCLE],
    ] as const

    for (const [method, query, operation] of cases) {
      const standard = routes.find(
        (route) => route.method === method && route.matches(undefined, query, {})
      )
      const iceberg = routes.find(
        (route) => route.method === method && route.matches('iceberg', query, {})
      )
      expect(standard?.operation).toBe(operation)
      expect(iceberg?.operation).toBe(operation.replace('storage.s3.', 'storage.s3.iceberg.'))
      await expect(iceberg?.handler?.({} as never, {} as never)).rejects.toMatchObject({
        code: 'InvalidRequest',
        httpStatusCode: 400,
        message: 'Versioning and lifecycle are only supported for Standard buckets',
      })
    }
  })

  it('registers versioning subresources for Standard buckets and explicit Iceberg rejection', async () => {
    const routes = getRouter().routes().get('/:Bucket') ?? []
    const cases = [
      ['get', ROUTE_OPERATIONS.S3_GET_BUCKET_VERSIONING],
      ['put', ROUTE_OPERATIONS.S3_PUT_BUCKET_VERSIONING],
    ] as const

    for (const [method, operation] of cases) {
      const query = { versioning: '' }
      const standard = routes.find(
        (route) => route.method === method && route.matches(undefined, query, {})
      )
      const iceberg = routes.find(
        (route) => route.method === method && route.matches('iceberg', query, {})
      )
      expect(standard?.operation).toBe(operation)
      await expect(iceberg?.handler?.({} as never, {} as never)).rejects.toMatchObject({
        code: 'InvalidRequest',
        httpStatusCode: 400,
        message: 'Versioning is only supported for Standard buckets',
      })
    }
  })

  it('rejects copy routes for Iceberg buckets instead of falling through to uploads', async () => {
    const routes = getRouter().routes().get('/:Bucket/*') ?? []
    const headers = { 'x-amz-copy-source': '/bucket/source' }
    const cases = [
      [{}, ROUTE_OPERATIONS.S3_COPY_OBJECT],
      [{ uploadId: 'u', partNumber: '1' }, ROUTE_OPERATIONS.S3_UPLOAD_PART_COPY],
    ] as const

    for (const [query, operation] of cases) {
      const standard = routes.find(
        (route) => route.method === 'put' && route.matches(undefined, query, headers)
      )
      const iceberg = routes.find(
        (route) => route.method === 'put' && route.matches('iceberg', query, headers)
      )
      expect(standard?.operation).toBe(operation)
      expect(iceberg?.operation).toBe(operation.replace('storage.s3.', 'storage.s3.iceberg.'))
      await expect(iceberg?.handler?.({} as never, {} as never)).rejects.toMatchObject({
        code: 'NotSupported',
        httpStatusCode: 409,
      })
    }
  })

  it('keeps first-match order for overlapping standard PUT object routes', () => {
    const router = getRouter()
    const routes = router
      .routes()
      .get('/:Bucket/*')
      ?.filter((route) => route.method === 'put' && route.type === undefined)

    expect(routes?.map((route) => route.operation)).toEqual([
      'storage.s3.upload.part_copy',
      'storage.s3.object.copy',
      'storage.s3.upload.part',
      'storage.s3.upload',
    ])

    const findOperation = (
      query: RouteQuery,
      headers: Record<string, string>
    ): string | undefined => {
      return routes?.find((route) => route.matches(undefined, query, headers))?.operation
    }

    expect(
      findOperation(
        { partNumber: '1', uploadId: 'upload-id' },
        { 'x-amz-copy-source': '/source-bucket/source-key' }
      )
    ).toBe('storage.s3.upload.part_copy')
    expect(findOperation({}, { 'x-amz-copy-source': '/source-bucket/source-key' })).toBe(
      'storage.s3.object.copy'
    )
    expect(findOperation({ partNumber: '1', uploadId: 'upload-id' }, {})).toBe(
      'storage.s3.upload.part'
    )
    expect(findOperation({}, {})).toBe('storage.s3.upload')
  })

  it('does not register write routes for subresources rejected as unsupported', () => {
    const conflicts = [...getRouter().routes().values()]
      .flat()
      .filter((route) => route.method !== 'get' && route.method !== 'head')
      .flatMap((route) => {
        const query = Object.fromEntries(route.querystringMatches.map(({ key }) => [key, '']))
        const subresource = findQueryKey(query, unsupportedSubresources(route.path))
        return subresource ? [`${route.method} ${route.path}?${subresource}`] : []
      })

    expect(conflicts).toEqual([])
  })

  it('rejects or routes every write subresource the AWS SDK sends', () => {
    const routes = getRouter().routes()
    const writes = Object.values(s3Sdk as Record<string, unknown>).flatMap((schema) => {
      if (!Array.isArray(schema) || schema[0] !== 9) return []
      const [method = '', uri = ''] = (schema[3] as { http?: [string, string] }).http ?? []
      return ['PUT', 'POST', 'DELETE'].includes(method) ? [{ method, uri }] : []
    })
    const fallthroughs = writes.flatMap(({ method, uri }) => {
      const [path = '', search] = uri.split('?')
      const query = Object.fromEntries(new URLSearchParams(search))
      const routePath = path.startsWith('/{Key+}') ? '/:Bucket/*' : '/:Bucket'
      if (
        !Object.keys(query).some((key) => key !== 'x-id') ||
        findQueryKey(query, unsupportedSubresources(routePath))
      ) {
        return []
      }
      return [undefined, 'iceberg'].flatMap((type) => {
        const route = routes
          .get(routePath)
          ?.find(
            (r) =>
              r.method === method.toLowerCase() && r.type === type && r.matches(type, query, {})
          )
        return route?.querystringMatches.some(({ key }) => key === '*')
          ? [`${type ?? 'standard'} ${method} ${uri}`]
          : []
      })
    })

    expect(writes.length).toBeGreaterThan(50)
    expect(fallthroughs).toEqual([])
  })

  it('knows a selector of every AWS SDK operation that has one', () => {
    const routes = getRouter().routes()
    const unknown = Object.values(s3Sdk as Record<string, unknown>).flatMap((schema) => {
      if (!Array.isArray(schema) || schema[0] !== 9) return []
      const [method, uri = ''] = (schema[3] as { http?: [string, string] }).http ?? []
      const query = Object.fromEntries(new URLSearchParams(uri.split('?')[1]))
      delete query['x-id']
      const routePath = uri.startsWith('/{Key+}') ? '/:Bucket/*' : '/:Bucket'
      return Object.keys(query).length === 0 ||
        findQueryKey(query, unsupportedSubresources(routePath)) ||
        findQueryKey(query, collectQuerySelectorKeys(routes.get(routePath) ?? []))
        ? []
        : [`${method} ${uri}`]
    })

    expect(unknown).toEqual([])
  })
})

describe('S3 route handler matching', () => {
  function lifecycleConfigurationXml(id: string, noncurrentDays = 1) {
    return `<LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
      <Rule>
        <ID>${id}</ID>
        <Status>Enabled</Status>
        <Filter/>
        <NoncurrentVersionExpiration>
          <NoncurrentDays>${noncurrentDays}</NoncurrentDays>
        </NoncurrentVersionExpiration>
      </Rule>
    </LifecycleConfiguration>`
  }

  async function withMockedS3App<T>(
    callback: (app: FastifyInstance) => Promise<T>,
    options: {
      configureRequest?: (request: FastifyRequest) => void
      tracingEnabled?: boolean
      useRealXmlParser?: boolean
    } = {}
  ) {
    vi.stubEnv('S3_PROTOCOL_ENABLED', 'true')

    vi.resetModules()
    vi.doMock('../../../config', async (importOriginal) => {
      const actual = await importOriginal<typeof import('../../../config')>()

      return {
        ...actual,
        getConfig: (getConfigOptions?: Parameters<typeof actual.getConfig>[0]) => ({
          ...actual.getConfig(getConfigOptions),
          s3ProtocolEnabled: true,
          storageVersioningEnabled: true,
          tracingEnabled: options.tracingEnabled ?? false,
        }),
      }
    })
    vi.doMock('../../plugins', async () => {
      const { default: fastifyPlugin } = await import('fastify-plugin')
      const { xmlParser } = await import('../../plugins/xml')
      const { enforceJwtRole } = await import('../../plugins/jwt')
      const noopPlugin = fastifyPlugin(async () => {})
      const routeMarkerPlugin = fastifyPlugin(async (fastify: FastifyInstance) => {
        fastify.addHook('preHandler', async (request, reply) => {
          reply.header('x-s3-route-handler-test', '1')
          options.configureRequest?.(request)
        })
      })

      return {
        db: noopPlugin,
        detectS3IcebergBucket: noopPlugin,
        enforceJwtRole,
        icebergRestCatalog: noopPlugin,
        requireTenantFeature: () => routeMarkerPlugin,
        signatureV4: noopPlugin,
        storage: noopPlugin,
        xmlParser: options.useRealXmlParser ? xmlParser : noopPlugin,
      }
    })

    const { default: fastify } = await import('fastify')
    const { default: routes } = await import('./index')
    const app = fastify()

    try {
      await app.register(blobResponse)
      await app.register(routes)
      await app.ready()
      return await callback(app)
    } finally {
      await app.close()
      vi.doUnmock('../../plugins')
      vi.doUnmock('../../../config')
      vi.resetModules()
    }
  }

  it.each([
    { isIcebergBucket: true, role: 'anon', statusCode: 403, calls: 0 },
    { isIcebergBucket: true, role: getConfig().dbServiceRole, statusCode: 204, calls: 1 },
    { isIcebergBucket: false, role: 'anon', statusCode: 204, calls: 1 },
  ])(
    'requires the service role only on Iceberg buckets: iceberg=$isIcebergBucket $role',
    async ({ isIcebergBucket, role, statusCode, calls }) => {
      const getObject = vi.fn().mockResolvedValue({ statusCode: 204 })
      await withMockedS3App(
        async (app) => {
          const { S3ProtocolHandler } = await import('../../../storage/protocols/s3/s3-handler')
          vi.spyOn(S3ProtocolHandler.prototype, 'getObject').mockImplementation(getObject)
          const response = await app.inject({
            method: 'GET',
            url: isIcebergBucket ? '/table--table-s3/object' : '/bucket/object',
            headers: { accept: 'application/json' },
          })
          expect(response.statusCode).toBe(statusCode)
          expect(getObject).toHaveBeenCalledTimes(calls)
          if (statusCode === 403) {
            expect(response.json()).toMatchObject({ Error: { Code: 'AccessDenied' } })
          }
        },
        {
          configureRequest: (request) => {
            Object.assign(request, {
              isIcebergBucket,
              isAuthenticated: true,
              jwtPayload: { role },
              storage: {},
              signals: { response: new AbortController() },
            })
          },
        }
      )
    }
  )

  async function putLifecycleConfigurationThroughS3(id: string, noncurrentDays = 1) {
    const putBucketLifecycle = vi.fn().mockResolvedValue(undefined)
    const response = await withMockedS3App(
      (app) =>
        app.inject({
          method: 'PUT',
          url: '/bucket?lifecycle',
          headers: {
            accept: 'application/json',
            'content-type': 'application/xml',
          },
          payload: lifecycleConfigurationXml(id, noncurrentDays),
        }),
      {
        configureRequest: (request) => {
          Object.assign(request, {
            owner: 'owner-id',
            signals: {
              body: new AbortController(),
              response: new AbortController(),
            },
            storage: {
              db: { hasMigration: vi.fn().mockResolvedValue(true) },
              putBucketLifecycle,
            },
            tenantId: 'tenant-id',
          })
        },
        useRealXmlParser: true,
      }
    )

    return { putBucketLifecycle, response }
  }

  it.each([2147483647, 2147483648, Number.MAX_SAFE_INTEGER])(
    'enforces the S3 NoncurrentDays upper bound for %s through XML',
    async (noncurrentDays) => {
      const { putBucketLifecycle, response } = await putLifecycleConfigurationThroughS3(
        'expire-history',
        noncurrentDays
      )
      if (noncurrentDays === 2147483647) {
        expect(response.statusCode).toBe(200)
        expect(putBucketLifecycle).toHaveBeenCalledWith('bucket', {
          rules: [expect.objectContaining({ noncurrentVersionExpiration: { noncurrentDays } })],
        })
      } else {
        expect(response.statusCode).toBe(400)
        expect(response.json()).toMatchObject({
          Error: {
            Code: 'InvalidArgument',
            Message: 'The integer value must be less than or equal to 2147483647.',
          },
        })
        expect(putBucketLifecycle).not.toHaveBeenCalled()
      }
    }
  )

  it.each([
    ['PUT', '/bucket/object?tagging', 'tagging'],
    ['DELETE', '/bucket/object?annotation&annotationName=a', 'annotation'],
    ['DELETE', '/bucket?metadataTable', 'metadataTable'],
    ['PUT', '/bucket?policy', 'policy'],
    ['POST', '/bucket/object?restore', 'restore'],
    ['DELETE', '/bucket/object?uploadId=u&tagging', 'tagging'],
    ['DELETE', '/bucket?versions', 'versions'],
  ] as const)('rejects %s %s with 501 NotImplemented', async (method, url, subresource) => {
    await withMockedS3App(async (app) => {
      const response = await app.inject({ method, url, headers: { accept: 'application/json' } })

      expect(response.statusCode).toBe(501)
      expect(response.json()).toMatchObject({
        Error: {
          Code: 'NotImplemented',
          Message: `The ${subresource} subresource is not implemented`,
        },
      })
    })
  })

  it.each([
    ['DELETE', '/bucket?versioning', 'versioning'],
    ['PUT', '/bucket/object?partNumber=1', 'partNumber'],
    ['DELETE', '/bucket/object?partNumber=1', 'partNumber'],
    ['PUT', '/bucket/object?uploads', 'uploads'],
    ['PUT', '/bucket/object?uploadId=u', 'uploadId'],
    ['PUT', '/bucket?location', 'location'],
    ['DELETE', '/bucket?lifecycle&versioning', 'versioning'],
    ['PUT', '/bucket/object?partNumber=1&uploadId=u&uploads', 'uploads'],
  ] as const)('rejects %s %s with 405 MethodNotAllowed', async (method, url, subresource) => {
    const setAttribute = vi.fn()

    await withMockedS3App(
      async (app) => {
        const response = await app.inject({ method, url, headers: { accept: 'application/json' } })

        expect(response.statusCode).toBe(405)
        expect(response.json()).toMatchObject({
          Error: {
            Code: 'MethodNotAllowed',
            Message: `The request contains an incompatible query parameter: ${subresource}`,
          },
        })
        expect(setAttribute).not.toHaveBeenCalled()
      },
      {
        configureRequest: (request) => {
          Object.assign(request, { opentelemetry: () => ({ span: { setAttribute } }) })
        },
      }
    )
  })

  it.each([
    ['GET', '/bucket/object?tagging', 'storage.s3.object.get_tagging'],
    ['PUT', '/bucket/object?x-id=PutObject', 'storage.s3.upload'],
    ['DELETE', '/bucket/object?versionId=x', 'storage.s3.object.delete'],
    ['DELETE', '/bucket/object?uploadId=x', 'storage.s3.upload.abort_multipart'],
    ['PUT', '/bucket/object?metrics=trace', 'storage.s3.upload'],
    ['PUT', '/bucket/object?location=trace', 'storage.s3.upload'],
  ] as const)('routes %s %s to its command', async (method, url, operation) => {
    const setAttribute = vi.fn()

    await withMockedS3App((app) => app.inject({ method, url }), {
      configureRequest: (request) => {
        Object.assign(request, { opentelemetry: () => ({ span: { setAttribute } }) })
      },
    })

    expect(setAttribute).toHaveBeenCalledWith('http.operation', operation)
  })

  it('returns 404 from the S3 route handler when no command route matches', async () => {
    await withMockedS3App(async (app) => {
      const response = await app.inject({
        method: 'POST',
        url: '/bucket/object',
      })

      expect(response.statusCode).toBe(404)
      expect(response.headers['x-s3-route-handler-test']).toBe('1')
    })
  })

  it('sets the S3 operation span attribute when opentelemetry is available', async () => {
    const setAttribute = vi.fn()

    await withMockedS3App(
      async (app) => {
        const response = await app.inject({
          method: 'GET',
          url: '/',
        })

        expect(response.statusCode).toBe(200)
      },
      {
        configureRequest: (request) => {
          Object.assign(request, {
            opentelemetry: () => ({ span: { setAttribute } }),
            owner: 'owner-id',
            signals: {
              body: new AbortController(),
              response: new AbortController(),
            },
            storage: {
              listBuckets: vi.fn().mockResolvedValue([]),
            },
            tenantId: 'tenant-id',
          })
        },
      }
    )

    expect(setAttribute).toHaveBeenCalledWith('http.operation', 'storage.s3.bucket.list')
  })

  it.each([
    { label: 'no Rule attributes', attributes: '', error: undefined },
    {
      label: 'a valid Rule namespace',
      attributes: ' xmlns="http://s3.amazonaws.com/doc/2006-03-01/"',
      error: undefined,
    },
    {
      label: 'an invalid Rule namespace',
      attributes: ' xmlns="urn:not-s3"',
      error: 'Rule 1 has an invalid XML namespace',
    },
    {
      label: 'an unsupported Rule attribute',
      attributes: ' id="unexpected"',
      error: 'Rule 1 attributes contains unsupported field id',
    },
  ])('parses pretty lifecycle XML with $label and an omitted ID', async ({ attributes, error }) => {
    const putBucketLifecycle = vi.fn().mockResolvedValue(undefined)

    await withMockedS3App(
      async (app) => {
        const response = await app.inject({
          method: 'PUT',
          url: '/bucket?lifecycle',
          headers: {
            accept: 'application/json',
            'content-type': 'application/xml',
          },
          payload: `<?xml version="1.0" encoding="UTF-8"?>
            <LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
              <Rule${attributes}>
                <Status>Enabled</Status>
                <ID/>
                <Filter>
                  <Prefix></Prefix>
                </Filter>
                <NoncurrentVersionExpiration>
                  <NoncurrentDays>30</NoncurrentDays>
                </NoncurrentVersionExpiration>
              </Rule>
            </LifecycleConfiguration>`,
        })

        if (error) {
          expect(response.statusCode).toBe(400)
          expect(response.json()).toMatchObject({
            Error: { Code: 'MalformedXML', Message: error },
          })
        } else {
          expect(response.statusCode).toBe(200)
        }
      },
      {
        configureRequest: (request) => {
          Object.assign(request, {
            owner: 'owner-id',
            signals: {
              body: new AbortController(),
              response: new AbortController(),
            },
            storage: {
              db: { hasMigration: vi.fn().mockResolvedValue(true) },
              putBucketLifecycle,
            },
            tenantId: 'tenant-id',
          })
        },
        useRealXmlParser: true,
      }
    )

    if (error) {
      expect(putBucketLifecycle).not.toHaveBeenCalled()
      return
    }
    expect(putBucketLifecycle).toHaveBeenCalledWith('bucket', {
      rules: [
        {
          id: expect.stringMatching(/^rule-[0-9a-f]{64}$/),
          status: 'Enabled',
          filter: {},
          noncurrentVersionExpiration: { noncurrentDays: 30 },
        },
      ],
    })
  })

  it.each(['<Prefix/>', '<Filter/><Prefix/>'])(
    'rejects unsupported legacy lifecycle selectors %s through the XML parser',
    async (selector) => {
      const putBucketLifecycle = vi.fn()
      await withMockedS3App(
        async (app) => {
          const response = await app.inject({
            method: 'PUT',
            url: '/bucket?lifecycle',
            headers: { accept: 'application/json', 'content-type': 'application/xml' },
            payload: `<LifecycleConfiguration><Rule><Status>Enabled</Status>${selector}<NoncurrentVersionExpiration><NoncurrentDays>30</NoncurrentDays></NoncurrentVersionExpiration></Rule></LifecycleConfiguration>`,
          })
          expect(response.statusCode).toBe(400)
          expect(response.json()).toMatchObject({
            Error: {
              Code: 'InvalidRequest',
              Message: 'Rule 1 contains unsupported element Prefix; use Filter instead',
            },
          })
        },
        {
          configureRequest: (request) => {
            Object.assign(request, {
              owner: 'owner-id',
              signals: { body: new AbortController(), response: new AbortController() },
              storage: {
                db: { hasMigration: vi.fn().mockResolvedValue(true) },
                putBucketLifecycle,
              },
              tenantId: 'tenant-id',
            })
          },
          useRealXmlParser: true,
        }
      )
      expect(putBucketLifecycle).not.toHaveBeenCalled()
    }
  )

  it.each([
    ['255 ASCII code units', 'a'.repeat(255)],
    ['255 non-ASCII BMP code units', 'é'.repeat(255)],
    ['254 astral code units', '😀'.repeat(127)],
    ['255 mixed astral and ASCII code units', '😀'.repeat(127) + 'a'],
  ])('accepts an S3 lifecycle rule ID with %s', async (_label, id) => {
    const { putBucketLifecycle, response } = await putLifecycleConfigurationThroughS3(id)

    expect(response.statusCode).toBe(200)
    expect(putBucketLifecycle).toHaveBeenCalledWith('bucket', {
      rules: [
        {
          id,
          status: 'Enabled',
          filter: {},
          noncurrentVersionExpiration: { noncurrentDays: 1 },
        },
      ],
    })
  })

  it.each([
    ['256 ASCII code units', 'a'.repeat(256)],
    ['256 non-ASCII BMP code units', 'é'.repeat(256)],
    ['256 mixed astral and ASCII code units', '😀'.repeat(127) + 'aa'],
    ['256 astral code units', '😀'.repeat(128)],
  ])('rejects an S3 lifecycle rule ID with %s', async (_label, id) => {
    const { putBucketLifecycle, response } = await putLifecycleConfigurationThroughS3(id)

    expect(response.statusCode).toBe(400)
    expect(response.json()).toMatchObject({
      Error: {
        Code: 'InvalidArgument',
        Message: 'Rule 1 ID must be 255 characters or fewer',
      },
    })
    expect(putBucketLifecycle).not.toHaveBeenCalled()
  })

  it.each([
    ['<LifecycleConfiguration><Rule></LifecycleConfiguration>', 'MalformedXML'],
    ['<LifecycleConfiguration/>', 'InvalidRequest'],
    ['<WrongRoot/>', 'InvalidRequest'],
    ['<LifecycleConfiguration><Bogus/></LifecycleConfiguration>', 'InvalidRequest'],
    ['<LifecycleConfiguration><Rule/></LifecycleConfiguration>', 'InvalidRequest'],
  ])('rejects lifecycle payload %s as %s before invoking storage', async (payload, code) => {
    const putBucketLifecycle = vi.fn()

    await withMockedS3App(
      async (app) => {
        const response = await app.inject({
          method: 'PUT',
          url: '/bucket?lifecycle',
          headers: {
            accept: 'application/json',
            'content-type': 'application/xml',
          },
          payload,
        })

        expect(response.statusCode).toBe(400)
        expect(response.json()).toMatchObject({ Error: { Code: code } })
      },
      {
        configureRequest: (request) => {
          Object.assign(request, {
            owner: 'owner-id',
            signals: {
              body: new AbortController(),
              response: new AbortController(),
            },
            storage: { putBucketLifecycle },
            tenantId: 'tenant-id',
          })
        },
        useRealXmlParser: true,
      }
    )

    expect(putBucketLifecycle).not.toHaveBeenCalled()
  })

  describe.each([false, true])('S3 encoding transport, Iceberg=%s', (iceberg) => {
    it.each([
      ['GET', undefined, 'gzip', false],
      ['HEAD', undefined, 'gzip', false],
      ['GET', 'opaque-v1', 'gzip', false],
      ['HEAD', 'opaque-v1', 'gzip', false],
      ['GET', 'unknown', 'gzip', false],
      ['GET', 'opaque-v1', undefined, false],
      ['HEAD', 'opaque-v1', undefined, false],
      ['GET', 'opaque-v1', 'gzip', true],
      ['HEAD', 'opaque-v1', 'gzip', true],
    ] as const)('%s marker=%s encoding=%s range=%s', async (method, marker, encoding, range) => {
      const full = gzipSync(Buffer.from('stored object bytes '.repeat(32)))
      const body = range ? full.subarray(0, 8) : full
      const metadata = {
        contentEncoding: encoding,
        contentLength: body.length,
        size: full.length,
        eTag: '"stored"',
        mimetype: 'application/octet-stream',
        cacheControl: 'public, max-age=3600, no-transform',
        contentRange: range ? `bytes 0-7/${full.length}` : undefined,
      }
      await withMockedS3App(
        async (app) => {
          const response = await app.inject({
            method,
            url: iceberg ? '/table--table-s3/object' : '/bucket/object',
            headers: {
              ...(marker ? { [GATEWAY_ENCODING_HEADER]: marker } : {}),
              ...(range ? { range: 'bytes=0-7' } : {}),
            },
          })
          expect(response.statusCode).toBe(range ? 206 : 200)
          expect(response.rawPayload).toEqual(method === 'HEAD' ? Buffer.alloc(0) : body)
          const opaque = marker === 'opaque-v1' && !!encoding
          expect(response.headers[opaque ? 'sb-content-encoding' : 'content-encoding']).toBe(
            encoding
          )
          expect(
            response.headers[opaque ? 'content-encoding' : 'sb-content-encoding']
          ).toBeUndefined()
          expect(response.headers['content-length']).toBe(String(body.length))
          expect(response.headers.etag).toBe('"stored"')
          expect(response.headers['cache-control']).toBe(metadata.cacheControl)
          expect(response.headers.vary).toContain(GATEWAY_ENCODING_HEADER)
          if (range) expect(response.headers['content-range']).toBe(metadata.contentRange)
        },
        {
          configureRequest: (request) =>
            Object.assign(request, {
              isIcebergBucket: iceberg,
              internalIcebergBucketName: 'internal-bucket',
              isAuthenticated: true,
              jwtPayload: { role: getConfig().dbServiceRole },
              tenantId: 'tenant',
              signals: { response: new AbortController() },
              storage: {
                from: () => ({ findObject: async () => ({ metadata }) }),
                backend: {
                  getObject: async () => ({
                    body: Readable.from([body]),
                    metadata,
                    httpStatusCode: range ? 206 : 200,
                  }),
                  headObject: async () => ({ ...metadata, contentLength: full.length }),
                },
                location: { getRootLocation: () => 'root', getKeyLocation: () => 'key' },
              },
            }),
        }
      )
    })
  })

  it.each([
    { size: 0, contentLength: '0' },
    { size: '11', contentLength: '11', suffix: { status: 206, contentLength: '3' } },
    { size: null, contentLength: undefined },
    { size: undefined, contentLength: undefined },
    { size: 'n/a', contentLength: undefined },
    { size: -1, contentLength: undefined },
    { size: 1.5, contentLength: undefined },
  ])(
    'forwards HeadObject response headers for size $size',
    async ({ size, contentLength, suffix }) => {
      const findObject = vi.fn().mockResolvedValue({
        created_at: '2026-06-25T00:00:00.000Z',
        metadata: {
          eTag: '"etag"',
          mimetype: 'text/plain',
          size,
        },
        updated_at: '2026-06-25T00:00:00.000Z',
        user_metadata: {
          empty: '',
        },
      })

      await withMockedS3App(
        async (app) => {
          const response = await app.inject({
            method: 'HEAD',
            url: '/bucket/object.txt',
          })

          expect(response.statusCode).toBe(200)
          expect(response.headers['content-length']).toBe(contentLength)
          expect(response.headers['x-amz-meta-empty']).toBe('')
          expect(response.headers.expires).toBeUndefined()
          expect(response.headers['cache-control']).toBeUndefined()

          const ranged = await app.inject({
            method: 'HEAD',
            url: '/bucket/object.txt',
            headers: { range: 'bytes=-3' },
          })
          expect(ranged.statusCode).toBe(suffix?.status ?? 200)
          expect(ranged.headers['content-length']).toBe(suffix?.contentLength ?? contentLength)
        },
        {
          configureRequest: (request) => {
            Object.assign(request, {
              owner: 'owner-id',
              signals: {
                body: new AbortController(),
                response: new AbortController(),
              },
              storage: {
                from: vi.fn(() => ({
                  findObject,
                })),
              },
              tenantId: 'tenant-id',
            })
          },
        }
      )
    }
  )

  it('round-trips PutObject Expires through HTTP wire headers on HeadObject and GetObject', async () => {
    const cases = [
      {
        key: 'valid.txt',
        header: 'Tue, 01 Jan 2030 00:00:00 GMT',
        expected: 'Tue, 01 Jan 2030 00:00:00 GMT',
      },
      { key: 'invalid.txt', header: 'not-a-date 2099', expected: undefined },
    ] as const

    const directory = await fsp.mkdtemp(path.join(os.tmpdir(), 's3-expires-wire-'))
    const stored = new Map<string, Obj>()
    let storage: unknown

    try {
      vi.stubEnv('STORAGE_FILE_PATH', directory)

      await withMockedS3App(
        async (app) => {
          const { getConfig: getFreshConfig } = await import('../../../config')
          const { FileBackend: FreshFileBackend } = await import('../../../storage/backend/file')
          const { TenantLocation } = await import('../../../storage/locator')
          const { Storage } = await import('../../../storage/storage')
          const { ObjectCreatedPostEvent } = await import(
            '../../../storage/events/webhooks/lifecycle-events'
          )
          vi.spyOn(ObjectCreatedPostEvent, 'sendWebhook').mockResolvedValue(undefined)

          const db: Record<string, unknown> = {
            tenantId: 'tenant-id',
            reqId: 'req-id',
            tenant: () => ({ ref: 'tenant-id', host: 'localhost' }),
            asCaller: () => db,
            asSuperUser: () => db,
            findBucketById: async () => ({
              id: 'bucket',
              file_size_limit: 1024 * 1024,
              allowed_mime_types: null,
            }),
            testPermission: vi.fn().mockResolvedValue(undefined),
            connection: { setAbortSignal: vi.fn() },
            withTransaction: async (fn: (tx: unknown) => Promise<unknown>) => fn(db),
            waitObjectLock: vi.fn().mockResolvedValue(true),
            hasMigration: vi.fn().mockResolvedValue(false),
            findObject: vi.fn(async (_bucket: string, name: string) => stored.get(name)),
            upsertObject: async (data: Obj) => {
              const row: Obj = {
                id: `obj-${data.name}`,
                created_at: '2026-06-25T00:00:00.000Z',
                updated_at: '2026-06-25T00:00:00.000Z',
                ...data,
              }
              stored.set(data.name, row)
              return row
            },
          }
          storage = new Storage(
            new FreshFileBackend(),
            db as never,
            new TenantLocation(getFreshConfig().storageS3Bucket)
          )

          for (const { key, header, expected } of cases) {
            const put = await app.inject({
              method: 'PUT',
              url: `/bucket/${key}`,
              headers: {
                'content-type': 'text/plain',
                expires: header,
              },
              payload: 'payload',
            })
            expect(put.statusCode, `${key}: ${put.body}`).toBe(200)

            const head = await app.inject({ method: 'HEAD', url: `/bucket/${key}` })
            expect(head.statusCode, key).toBe(200)
            expect(head.headers.expires, key).toBe(expected)

            const get = await app.inject({ method: 'GET', url: `/bucket/${key}` })
            expect(get.statusCode, key).toBe(200)
            expect(get.headers.expires, key).toBe(expected)
          }

          const rfc2822Override = await app.inject({
            method: 'GET',
            url: '/bucket/valid.txt?response-expires=Wed%2C%2001%20Jan%202031%2000%3A00%3A00%20-0000',
          })
          expect(rfc2822Override.statusCode).toBe(200)
          expect(rfc2822Override.headers.expires).toBe('Wed, 01 Jan 2031 00:00:00 GMT')

          const badOverride = await app.inject({
            method: 'GET',
            url: '/bucket/valid.txt?response-expires=not-a-date%202099',
          })
          expect(badOverride.statusCode).toBe(400)
        },
        {
          configureRequest: (request) => {
            Object.assign(request, {
              owner: 'owner-id',
              signedHeaders: new Set(['host']),
              signals: {
                body: new AbortController(),
                response: new AbortController(),
              },
              storage,
              tenantId: 'tenant-id',
            })
          },
        }
      )
    } finally {
      await fsp.rm(directory, { recursive: true, force: true })
    }
  })

  it('streams Blob object bodies instead of sending object payloads to Fastify', async () => {
    const getObject = vi.fn().mockResolvedValue({
      body: new Blob(['stored']),
      httpStatusCode: 200,
      metadata: {
        cacheControl: 'no-cache',
        contentLength: 6,
        eTag: '"etag"',
        mimetype: 'text/plain',
      },
    })

    await withMockedS3App(
      async (app) => {
        const response = await app.inject({
          method: 'GET',
          url: '/bucket/object.txt',
        })

        expect(response.statusCode).toBe(200)
        expect(response.headers['content-type']).toBe('text/plain')
        expect(response.body).toBe('stored')
      },
      {
        configureRequest: (request) => {
          Object.assign(request, {
            owner: 'owner-id',
            signals: {
              body: new AbortController(),
              response: new AbortController(),
            },
            storage: {
              backend: { getObject },
              from: vi.fn(() => ({
                findObject: vi.fn().mockResolvedValue({
                  user_metadata: null,
                  version: 'version',
                }),
              })),
              location: {
                getKeyLocation: vi.fn().mockReturnValue('tenant-id/bucket/object.txt'),
                getRootLocation: vi.fn().mockReturnValue('root'),
              },
            },
            tenantId: 'tenant-id',
          })
        },
      }
    )

    expect(getObject).toHaveBeenCalled()
  })

  describe.each([false, true])('conditional reads (iceberg: %s)', (isIcebergBucket) => {
    it.each([
      ['not a date', undefined, undefined],
      ['Thu, 01 Jan 2026 00:00:00 GMT', '2026-01-01T00:00:00.000Z', '2026-01-02T00:00:00.000Z'],
    ])(
      'passes conditional headers with date %s to the backend as %s',
      async (header, expected, expectedUnmodified) => {
        const getObject = vi.fn().mockResolvedValue({
          body: new Blob(['stored']),
          httpStatusCode: 200,
          metadata: {
            cacheControl: 'no-cache',
            contentLength: 6,
            eTag: '"etag"',
            mimetype: 'text/plain',
          },
        })

        await withMockedS3App(
          async (app) => {
            const response = await app.inject({
              method: 'GET',
              url: '/bucket/object.txt',
              headers: {
                'if-match': '"expected-etag"',
                'if-modified-since': header,
                'if-unmodified-since': expectedUnmodified
                  ? 'Fri, 02 Jan 2026 00:00:00 GMT'
                  : header,
                range: 'bytes=0-1',
              },
            })

            expect(response.statusCode).toBe(200)
          },
          {
            configureRequest: (request) => {
              Object.assign(request, {
                owner: 'owner-id',
                isIcebergBucket,
                isAuthenticated: true,
                jwtPayload: { role: getConfig().dbServiceRole },
                internalIcebergBucketName: 'internal-bucket',
                signals: {
                  body: new AbortController(),
                  response: new AbortController(),
                },
                storage: {
                  backend: { getObject },
                  from: vi.fn(() => ({
                    findObject: vi.fn().mockResolvedValue({
                      user_metadata: null,
                      version: 'version',
                    }),
                  })),
                  location: {
                    getKeyLocation: vi.fn().mockReturnValue('tenant-id/bucket/object.txt'),
                    getRootLocation: vi.fn().mockReturnValue('root'),
                  },
                },
                tenantId: 'tenant-id',
              })
            },
          }
        )

        expect(getObject.mock.calls[0][3]).toMatchObject({
          ifMatch: '"expected-etag"',
          ifModifiedSince: expected,
          ifUnmodifiedSince: expectedUnmodified,
          range: 'bytes=0-1',
        })
        expect(getObject.mock.calls[0][2]).toBe(isIcebergBucket ? undefined : 'version')
      }
    )

    it.each([
      ['2026-01-01T00:00:00Z', undefined],
      ['0', undefined],
      ['Thursday, 01-Jan-26 00:00:00 GMT', '2026-01-01T00:00:00.000Z'],
      ['Thu Jan  1 00:00:00 2026', '2026-01-01T00:00:00.000Z'],
    ])(
      'only reads HTTP-dates from the GetObject date conditions: %s becomes %s',
      async (header, expected) => {
        const getObject = vi.fn().mockResolvedValue({
          body: new Blob(['stored']),
          httpStatusCode: 200,
          metadata: {
            cacheControl: 'no-cache',
            contentLength: 6,
            eTag: '"etag"',
            mimetype: 'text/plain',
          },
        })

        await withMockedS3App(
          async (app) => {
            const response = await app.inject({
              method: 'GET',
              url: '/bucket/object.txt',
              headers: {
                'if-modified-since': header,
                'if-unmodified-since': header,
              },
            })

            expect(response.statusCode).toBe(200)
          },
          {
            configureRequest: (request) => {
              Object.assign(request, {
                owner: 'owner-id',
                isIcebergBucket,
                isAuthenticated: true,
                jwtPayload: { role: getConfig().dbServiceRole },
                internalIcebergBucketName: 'internal-bucket',
                signals: {
                  body: new AbortController(),
                  response: new AbortController(),
                },
                storage: {
                  backend: { getObject },
                  from: vi.fn(() => ({
                    findObject: vi.fn().mockResolvedValue({
                      user_metadata: null,
                      version: 'version',
                    }),
                  })),
                  location: {
                    getKeyLocation: vi.fn().mockReturnValue('tenant-id/bucket/object.txt'),
                    getRootLocation: vi.fn().mockReturnValue('root'),
                  },
                },
                tenantId: 'tenant-id',
              })
            },
          }
        )

        expect(getObject.mock.calls[0][3]).toMatchObject({
          ifModifiedSince: expected,
          ifUnmodifiedSince: expected,
        })
      }
    )

    const headLocation = {
      getKeyLocation: vi.fn().mockReturnValue('tenant-id/bucket/object.txt'),
      getRootLocation: vi.fn().mockReturnValue('root'),
    }

    // Sends a request over a socket with the header lines as written.
    async function sendRawRequest(
      app: FastifyInstance,
      method: 'GET' | 'HEAD',
      url: string,
      headerLines: string[]
    ) {
      if (!app.server.listening) {
        await app.listen({ host: '127.0.0.1', port: 0 })
      }
      const { port } = app.server.address() as net.AddressInfo

      const raw = await new Promise<string>((resolve, reject) => {
        const socket = net.connect(port, '127.0.0.1')
        const chunks: Buffer[] = []
        socket.on('data', (chunk: Buffer) => chunks.push(chunk))
        socket.on('end', () => resolve(Buffer.concat(chunks).toString('latin1')))
        socket.on('error', reject)
        socket.end(
          [`${method} ${url} HTTP/1.1`, 'Host: localhost', 'Connection: close', ...headerLines]
            .join('\r\n')
            .concat('\r\n\r\n')
        )
      })

      const [head, body] = raw.split('\r\n\r\n')
      const [statusLine, ...lines] = head.split('\r\n')
      return {
        body,
        statusCode: Number(statusLine.split(' ')[1]),
        headers: Object.fromEntries(
          lines.map((line) => {
            const separator = line.indexOf(':')
            return [line.slice(0, separator).toLowerCase(), line.slice(separator + 1).trim()]
          })
        ),
      }
    }

    // The object was last modified on Fri, 02 Jan 2026 00:00:00 GMT.
    const earlier = 'Thu, 01 Jan 2026 00:00:00 GMT'
    const later = 'Sat, 03 Jan 2026 00:00:00 GMT'

    it.each([
      {
        when: 'If-None-Match matches',
        headers: { 'if-none-match': '"expected-etag"' },
        statusCode: 304,
      },
      {
        when: 'If-None-Match does not match',
        headers: { 'if-none-match': '"other-etag"' },
        statusCode: 200,
      },
      {
        when: 'If-Match matches',
        headers: { 'if-match': '"expected-etag"' },
        statusCode: 200,
      },
      {
        when: 'If-Match does not match',
        headers: { 'if-match': '"wrong-etag"' },
        statusCode: 412,
      },
      {
        when: 'unchanged since If-Modified-Since',
        headers: { 'if-modified-since': later },
        statusCode: 304,
      },
      {
        when: 'changed after If-Modified-Since',
        headers: { 'if-modified-since': earlier },
        statusCode: 200,
      },
      {
        when: 'unchanged since If-Unmodified-Since',
        headers: { 'if-unmodified-since': later },
        statusCode: 200,
      },
      {
        when: 'changed after If-Unmodified-Since',
        headers: { 'if-unmodified-since': earlier },
        statusCode: 412,
      },
      // A value that is not an HTTP-date is ignored
      {
        when: 'If-Modified-Since is not a date',
        headers: { 'if-modified-since': 'not a date' },
        statusCode: 200,
      },
      {
        when: 'If-Modified-Since is a bare number',
        headers: { 'if-modified-since': '0' },
        statusCode: 200,
      },
      {
        when: 'If-Unmodified-Since is not a date',
        headers: { 'if-unmodified-since': 'not a date' },
        statusCode: 200,
      },
      // If-Match wins over If-Unmodified-Since, If-None-Match over If-Modified-Since
      {
        when: 'If-Match beats If-Unmodified-Since',
        headers: { 'if-match': '"expected-etag"', 'if-unmodified-since': earlier },
        statusCode: 200,
      },
      {
        when: 'If-None-Match beats If-Modified-Since',
        headers: { 'if-none-match': '"other-etag"', 'if-modified-since': later },
        statusCode: 200,
      },
      {
        when: 'If-Match and If-None-Match both match',
        headers: {
          'if-match': '"expected-etag"',
          'if-none-match': '"expected-etag"',
          'if-modified-since': 'not a date',
          'if-unmodified-since': later,
        },
        statusCode: 304,
      },
      // A failed precondition is reported before a not-modified one
      {
        when: 'a failed If-Match beats If-None-Match',
        headers: { 'if-match': '"wrong-etag"', 'if-none-match': '"expected-etag"' },
        statusCode: 412,
      },
      // ETag forms: If-None-Match compares weakly, If-Match strongly
      {
        when: 'If-None-Match is *',
        headers: { 'if-none-match': '*' },
        statusCode: 304,
      },
      {
        when: 'If-Match is *',
        headers: { 'if-match': '*' },
        statusCode: 200,
      },
      {
        when: 'If-None-Match lists the ETag',
        headers: { 'if-none-match': '"other-etag", "expected-etag"' },
        statusCode: 304,
      },
      {
        when: 'If-None-Match is a weak ETag',
        headers: { 'if-none-match': 'W/"expected-etag"' },
        statusCode: 304,
      },
      {
        when: 'If-None-Match is unquoted',
        headers: { 'if-none-match': 'expected-etag' },
        statusCode: 304,
      },
      {
        when: 'If-Match is a weak ETag',
        headers: { 'if-match': 'W/"expected-etag"' },
        statusCode: 412,
      },
      {
        when: 'If-None-Match is a multipart ETag',
        eTag: '"abc-3"',
        headers: { 'if-none-match': '"abc-3"' },
        statusCode: 304,
      },
      {
        when: 'a failed If-Unmodified-Since beats a matching If-None-Match',
        headers: { 'if-unmodified-since': earlier, 'if-none-match': '"expected-etag"' },
        statusCode: 412,
      },
      // An object without an ETag satisfies only the wildcard
      {
        when: 'If-Match is * and the object has no ETag',
        eTag: '',
        headers: { 'if-match': '*' },
        statusCode: 200,
      },
      {
        when: 'If-Match is "" and the object has no ETag',
        eTag: '',
        headers: { 'if-match': '""' },
        statusCode: 412,
      },
      {
        when: 'If-None-Match is * and the object has no ETag',
        eTag: '',
        headers: { 'if-none-match': '*' },
        statusCode: 304,
      },
      {
        when: 'If-None-Match is "" and the object has no ETag',
        eTag: '',
        headers: { 'if-none-match': '""' },
        statusCode: 200,
      },
      // Last-Modified drops the milliseconds, and the date sent back still compares as equal
      {
        when: 'If-Modified-Since is the Last-Modified of a sub-second timestamp',
        modifiedAt: '2026-01-02T00:00:00.850Z',
        headers: { 'if-modified-since': 'Fri, 02 Jan 2026 00:00:00 GMT' },
        statusCode: 304,
      },
      {
        when: 'If-Unmodified-Since is the Last-Modified of a sub-second timestamp',
        modifiedAt: '2026-01-02T00:00:00.850Z',
        headers: { 'if-unmodified-since': 'Fri, 02 Jan 2026 00:00:00 GMT' },
        statusCode: 200,
      },
    ])(
      'answers HeadObject with $statusCode when $when',
      async ({
        headers,
        statusCode,
        eTag = '"expected-etag"',
        modifiedAt = '2026-01-02T00:00:00.000Z',
      }) => {
        const findObject = vi.fn().mockResolvedValue({
          created_at: '2026-01-02T00:00:00.000Z',
          metadata: {
            cacheControl: 'no-cache',
            eTag,
            mimetype: 'text/plain',
            size: 6,
          },
          updated_at: modifiedAt,
          version: 'version',
        })
        const headObject = vi.fn().mockResolvedValue({
          cacheControl: 'no-cache',
          contentLength: 6,
          eTag,
          lastModified: new Date(modifiedAt),
          mimetype: 'text/plain',
        })

        await withMockedS3App(
          async (app) => {
            const response = await app.inject({
              method: 'HEAD',
              url: '/bucket/object.txt',
              headers,
            })

            expect(response.statusCode).toBe(statusCode)
            if (statusCode !== 412) {
              // A 304 keeps the validators and the freshness of the 200 it stands for
              expect(response.headers).toMatchObject({
                'cache-control': 'no-cache',
                'last-modified': 'Fri, 02 Jan 2026 00:00:00 GMT',
              })
              // The response leaves out an ETag the object does not have
              expect(response.headers.etag).toBe(eTag || undefined)
            }
          },
          {
            configureRequest: (request) => {
              Object.assign(request, {
                owner: 'owner-id',
                isIcebergBucket,
                isAuthenticated: true,
                jwtPayload: { role: getConfig().dbServiceRole },
                internalIcebergBucketName: 'internal-bucket',
                signals: {
                  body: new AbortController(),
                  response: new AbortController(),
                },
                storage: {
                  backend: { headObject },
                  from: vi.fn(() => ({ findObject })),
                  location: headLocation,
                },
                tenantId: 'tenant-id',
              })
            },
          }
        )
      }
    )

    function headRequestContext(storage: object) {
      return {
        configureRequest: (request: FastifyRequest) => {
          Object.assign(request, {
            owner: 'owner-id',
            isIcebergBucket,
            isAuthenticated: true,
            jwtPayload: { role: getConfig().dbServiceRole },
            internalIcebergBucketName: 'internal-bucket',
            signals: {
              body: new AbortController(),
              response: new AbortController(),
            },
            storage,
            tenantId: 'tenant-id',
          })
        },
      }
    }

    it('answers a gateway HeadObject 304 without entity headers', async () => {
      const findObject = vi.fn().mockResolvedValue({
        created_at: '2026-01-02T00:00:00.000Z',
        metadata: {
          cacheControl: 'no-cache',
          contentEncoding: 'gzip',
          eTag: '"expected-etag"',
          mimetype: 'text/plain',
          size: 6,
        },
        updated_at: '2026-01-02T00:00:00.000Z',
        user_metadata: { color: 'blue' },
        version: 'version',
      })
      const headObject = vi.fn().mockResolvedValue({
        cacheControl: 'no-cache',
        contentEncoding: 'gzip',
        contentLength: 6,
        eTag: '"expected-etag"',
        lastModified: new Date('2026-01-02T00:00:00.000Z'),
        mimetype: 'text/plain',
      })

      await withMockedS3App(
        async (app) => {
          const response = await app.inject({
            method: 'HEAD',
            url: '/bucket/object.txt',
            headers: {
              'if-none-match': '"expected-etag"',
              [GATEWAY_ENCODING_HEADER]: OPAQUE_ENCODING_PROTOCOL,
            },
          })

          expect(response.statusCode).toBe(304)
          expect(response.headers).toMatchObject({
            'cache-control': 'no-cache',
            etag: '"expected-etag"',
            'last-modified': 'Fri, 02 Jan 2026 00:00:00 GMT',
            [STORED_CONTENT_ENCODING_HEADER]: 'gzip',
          })
          expect(response.headers).not.toHaveProperty('content-encoding')
          expect(response.headers).not.toHaveProperty('content-length')
          expect(response.headers).not.toHaveProperty('content-type')
          expect(
            Object.keys(response.headers).filter((name) => name.startsWith('x-amz-meta-'))
          ).toEqual([])
        },
        headRequestContext({
          backend: { headObject },
          from: vi.fn(() => ({ findObject })),
          location: headLocation,
        })
      )
    })

    // Node keeps the first of two If-Modified-Since or If-Unmodified-Since lines in `headers`.
    // RFC 9110 13.1.3 and 13.1.4 say to ignore the field instead. These go over a socket, so
    // the request is parsed by Node as it is in production.
    it.each([
      {
        field: 'If-Unmodified-Since',
        // The first line alone would answer 412
        lines: [`If-Unmodified-Since: ${earlier}`, `If-Unmodified-Since: ${later}`],
      },
      {
        field: 'If-Modified-Since',
        // Either line alone would answer 304
        lines: [`If-Modified-Since: ${later}`, `If-Modified-Since: ${later}`],
      },
    ])('ignores $field on HeadObject when it is sent on two lines', async ({ lines }) => {
      const findObject = vi.fn().mockResolvedValue({
        created_at: '2026-01-02T00:00:00.000Z',
        metadata: { cacheControl: 'no-cache', eTag: '"etag"', mimetype: 'text/plain', size: 6 },
        updated_at: '2026-01-02T00:00:00.000Z',
        version: 'version',
      })
      const headObject = vi.fn().mockResolvedValue({
        cacheControl: 'no-cache',
        contentLength: 6,
        eTag: '"etag"',
        lastModified: new Date('2026-01-02T00:00:00.000Z'),
        mimetype: 'text/plain',
      })

      await withMockedS3App(
        async (app) => {
          const response = await sendRawRequest(app, 'HEAD', '/bucket/object.txt', lines)

          expect(response.statusCode).toBe(200)
          expect(response.headers['content-length']).toBe('6')
        },
        headRequestContext({
          backend: { headObject },
          from: vi.fn(() => ({ findObject })),
          location: headLocation,
        })
      )
    })

    it('ignores date conditions on GetObject when they are sent on two lines', async () => {
      const getObject = vi.fn().mockResolvedValue({
        body: new Blob(['stored']),
        httpStatusCode: 200,
        metadata: {
          cacheControl: 'no-cache',
          contentLength: 6,
          eTag: '"etag"',
          mimetype: 'text/plain',
        },
      })

      await withMockedS3App(
        async (app) => {
          const response = await sendRawRequest(app, 'GET', '/bucket/object.txt', [
            `If-Modified-Since: ${earlier}`,
            `If-Modified-Since: ${later}`,
            `If-Unmodified-Since: ${earlier}`,
            `If-Unmodified-Since: ${later}`,
          ])

          expect(response.statusCode).toBe(200)
        },
        headRequestContext({
          backend: { getObject },
          from: vi.fn(() => ({
            findObject: vi.fn().mockResolvedValue({ user_metadata: null, version: 'version' }),
          })),
          location: headLocation,
        })
      )

      expect(getObject.mock.calls[0][3]).toMatchObject({
        ifModifiedSince: undefined,
        ifUnmodifiedSince: undefined,
      })
    })

    it.runIf(!isIcebergBucket)(
      'accepts the Last-Modified from GetObject as If-Unmodified-Since on HeadObject',
      async () => {
        // The backend object dates from 00:00:00 and the row was updated five seconds later
        const findObject = vi.fn().mockResolvedValue({
          created_at: '2026-01-02T00:00:00.000Z',
          metadata: { cacheControl: 'no-cache', eTag: '"etag"', mimetype: 'text/plain', size: 6 },
          updated_at: '2026-01-02T00:00:05.000Z',
          version: 'version',
        })
        const headObject = vi.fn().mockResolvedValue({
          lastModified: new Date('2026-01-02T00:00:00.000Z'),
        })

        await withMockedS3App(
          async (app) => {
            const fromGetObject = await app.inject({
              method: 'HEAD',
              url: '/bucket/object.txt',
              headers: { 'if-unmodified-since': 'Fri, 02 Jan 2026 00:00:00 GMT' },
            })
            expect(fromGetObject.statusCode).toBe(200)
            expect(fromGetObject.headers['last-modified']).toBe('Fri, 02 Jan 2026 00:00:05 GMT')

            const beforeTheWrite = await app.inject({
              method: 'HEAD',
              url: '/bucket/object.txt',
              headers: { 'if-unmodified-since': earlier },
            })
            expect(beforeTheWrite.statusCode).toBe(412)
          },
          headRequestContext({
            backend: { headObject },
            from: vi.fn(() => ({ findObject })),
            location: headLocation,
          })
        )

        expect(headObject).toHaveBeenCalledTimes(2)
        expect(headObject).toHaveBeenCalledWith('root', 'tenant-id/bucket/object.txt', 'version', {
          signal: expect.any(AbortSignal),
        })
      }
    )

    it('honors Range and conditional precedence on HeadObject over HTTP', async () => {
      const findObject = vi.fn().mockResolvedValue({
        created_at: '2026-01-02T00:00:00.000Z',
        metadata: { cacheControl: 'no-cache', eTag: '"etag"', mimetype: 'text/plain', size: 11 },
        updated_at: '2026-01-02T00:00:00.000Z',
        version: 'version',
      })
      const headObject = vi.fn().mockResolvedValue({
        cacheControl: 'no-cache',
        contentLength: 11,
        eTag: '"etag"',
        lastModified: new Date('2026-01-02T00:00:00.000Z'),
        mimetype: 'text/plain',
      })

      await withMockedS3App(
        async (app) => {
          const ranged = await sendRawRequest(app, 'HEAD', '/bucket/object.txt', [
            'Range: bytes=-3',
          ])
          expect(ranged.statusCode).toBe(206)
          expect(ranged.body).toBe('')
          expect(ranged.headers['content-length']).toBe('3')
          expect(ranged.headers['content-range']).toBe('bytes 8-10/11')

          const int64Clamped = await app.inject({
            method: 'HEAD',
            url: '/bucket/object.txt',
            headers: { range: 'bytes=0-9223372036854775807' },
          })
          expect(int64Clamped.statusCode).toBe(206)
          expect(int64Clamped.headers['content-length']).toBe('11')
          expect(int64Clamped.headers['content-range']).toBe('bytes 0-10/11')

          const ignored = await app.inject({
            method: 'HEAD',
            url: '/bucket/object.txt',
            headers: { range: 'Bytes=0-1' },
          })
          expect(ignored.statusCode).toBe(200)
          expect(ignored.headers['content-length']).toBe('11')
          expect(ignored.headers['content-range']).toBeUndefined()

          const unsatisfiable = await sendRawRequest(app, 'HEAD', '/bucket/object.txt', [
            'Range: bytes=100-200',
          ])
          expect(unsatisfiable.statusCode).toBe(416)
          expect(unsatisfiable.body).toBe('')
          expect(unsatisfiable.headers['content-range']).toBeUndefined()
          expect(unsatisfiable.headers['content-type']).toContain('application/xml')

          const notModified = await app.inject({
            method: 'HEAD',
            url: '/bucket/object.txt',
            headers: {
              'if-modified-since': later,
              range: 'bytes=100-200',
            },
          })
          expect(notModified.statusCode).toBe(304)
          expect(notModified.headers['content-range']).toBeUndefined()
          expect(notModified.headers['content-length']).toBeUndefined()

          const preconditionFailed = await app.inject({
            method: 'HEAD',
            url: '/bucket/object.txt',
            headers: {
              'if-unmodified-since': earlier,
              range: 'bytes=100-200',
            },
          })
          expect(preconditionFailed.statusCode).toBe(412)

          for (const [headers, statusCode] of [
            [{ 'if-none-match': '"etag"', range: 'bytes=100-200' }, 304],
            [{ 'if-match': '"stale"', range: 'bytes=100-200' }, 412],
            [{ 'if-match': '"etag"', range: 'bytes=0-1' }, 206],
          ] as const) {
            const response = await app.inject({
              method: 'HEAD',
              url: '/bucket/object.txt',
              headers,
            })
            expect(response.statusCode).toBe(statusCode)
          }
        },
        {
          ...headRequestContext({
            backend: { headObject },
            from: vi.fn(() => ({ findObject })),
            location: headLocation,
          }),
          useRealXmlParser: true,
        }
      )
    })

    it('handles positive suffix vs explicit Range on a 0-byte HeadObject over HTTP', async () => {
      const findObject = vi.fn().mockResolvedValue({
        created_at: '2026-01-02T00:00:00.000Z',
        metadata: { cacheControl: 'no-cache', eTag: '"empty"', mimetype: 'text/plain', size: 0 },
        updated_at: '2026-01-02T00:00:00.000Z',
        version: 'version',
      })
      const headObject = vi.fn().mockResolvedValue({
        cacheControl: 'no-cache',
        contentLength: 0,
        eTag: '"empty"',
        lastModified: new Date('2026-01-02T00:00:00.000Z'),
        mimetype: 'text/plain',
      })

      await withMockedS3App(
        async (app) => {
          const suffix = await app.inject({
            method: 'HEAD',
            url: '/bucket/empty.txt',
            headers: { range: 'bytes=-5' },
          })
          expect(suffix.statusCode).toBe(200)
          expect(suffix.headers['content-length']).toBe('0')
          expect(suffix.headers['content-range']).toBeUndefined()

          const explicit = await app.inject({
            method: 'HEAD',
            url: '/bucket/empty.txt',
            headers: { range: 'bytes=0-1' },
          })
          expect(explicit.statusCode).toBe(416)
          expect(explicit.headers['content-range']).toBeUndefined()

          const zeroSuffix = await app.inject({
            method: 'HEAD',
            url: '/bucket/empty.txt',
            headers: { range: 'bytes=-0' },
          })
          expect(zeroSuffix.statusCode).toBe(416)
        },
        {
          ...headRequestContext({
            backend: { headObject },
            from: vi.fn(() => ({ findObject })),
            location: headLocation,
          }),
          useRealXmlParser: true,
        }
      )
    })

    it.runIf(!isIcebergBucket)(
      'evaluates Range after backend Last-Modified clears If-Unmodified-Since on HeadObject',
      async () => {
        const findObject = vi.fn().mockResolvedValue({
          created_at: '2026-01-02T00:00:00.000Z',
          metadata: { cacheControl: 'no-cache', eTag: '"etag"', mimetype: 'text/plain', size: 11 },
          updated_at: '2026-01-02T00:00:05.000Z',
          version: 'version',
        })
        const headObject = vi.fn().mockResolvedValue({
          lastModified: new Date('2026-01-02T00:00:00.000Z'),
        })

        await withMockedS3App(
          async (app) => {
            const ranged = await app.inject({
              method: 'HEAD',
              url: '/bucket/object.txt',
              headers: {
                'if-unmodified-since': 'Fri, 02 Jan 2026 00:00:00 GMT',
                range: 'bytes=0-1',
              },
            })
            expect(ranged.statusCode).toBe(206)
            expect(ranged.headers['content-length']).toBe('2')
            expect(ranged.headers['content-range']).toBe('bytes 0-1/11')

            const unsatisfiable = await app.inject({
              method: 'HEAD',
              url: '/bucket/object.txt',
              headers: {
                'if-unmodified-since': 'Fri, 02 Jan 2026 00:00:00 GMT',
                range: 'bytes=100-200',
              },
            })
            expect(unsatisfiable.statusCode).toBe(416)
          },
          headRequestContext({
            backend: { headObject },
            from: vi.fn(() => ({ findObject })),
            location: headLocation,
          })
        )

        expect(headObject).toHaveBeenCalledTimes(2)
      }
    )
  })
})

describe('S3 router type matching', () => {
  it('matches iceberg-typed routes only for iceberg requests', () => {
    const router = new Router()

    router.get(
      '/:Bucket/*',
      {
        schema: {},
        operation: 'test.operation',
        type: 'iceberg',
      },
      async () => ({})
    )

    const route = router.routes().get('/:Bucket/*')?.[0]
    expect(route).toBeDefined()

    expect(router.matchRoute(route!, 'iceberg', {}, {})).toBe(true)
    expect(router.matchRoute(route!, undefined, {}, {})).toBe(false)
  })

  it('matches untyped routes only for untyped requests', () => {
    const router = new Router()

    router.get(
      '/:Bucket/*',
      {
        schema: {},
        operation: 'test.operation',
      },
      async () => ({})
    )

    const route = router.routes().get('/:Bucket/*')?.[0]
    expect(route).toBeDefined()

    expect(router.matchRoute(route!, undefined, {}, {})).toBe(true)
    expect(router.matchRoute(route!, 'iceberg', {}, {})).toBe(false)
  })
})

describe('S3 router registration precomputation', () => {
  it('delegates public route matching to the precompiled route matcher', () => {
    const router = new Router()

    router.get(
      '/:Bucket/*?uploads',
      {
        schema: {},
        operation: 'test.operation',
      },
      async () => ({})
    )

    const route = router.routes().get('/:Bucket/*')?.[0]
    expect(route).toBeDefined()

    const query = { uploads: undefined }
    const headers = { 'x-test-header': 'value' }
    route!.matches = vi.fn(() => true)

    expect(router.matchRoute(route!, 'iceberg', query, headers)).toBe(true)
    expect(route!.matches).toHaveBeenCalledTimes(1)
    expect(route!.matches).toHaveBeenCalledWith('iceberg', query, headers)
  })

  it('stores the compiled validator directly on the route', () => {
    const router = new Router()

    router.get(
      '/:Bucket/*?list-type=2',
      {
        schema: {
          Params: {
            type: 'object',
            properties: {
              Bucket: { type: 'string' },
              '*': { type: 'string' },
            },
            required: ['Bucket', '*'],
          },
          Querystring: {
            type: 'object',
            properties: {
              'list-type': { type: 'string', enum: ['2'] },
            },
            required: ['list-type'],
          },
        },
        operation: 'storage.s3.object.list',
      },
      async () => ({})
    )

    const route = router.routes().get('/:Bucket/*')?.[0]
    expect(route).toBeDefined()

    expect(
      route!.validate({
        Params: { Bucket: 'bucket', '*': 'object' },
        Querystring: { 'list-type': '2' },
      })
    ).toBe(true)
    expect(route!.validate.errors).toBeNull()
  })

  it('precomputes typed route operation names', () => {
    const router = new Router()

    router.get(
      '/:Bucket/*',
      {
        schema: {},
        operation: 'storage.s3.object.get',
        type: 'iceberg',
      },
      async () => ({})
    )

    const route = router.routes().get('/:Bucket/*')?.[0]
    expect(route).toBeDefined()

    expect(route!.operation).toBe('storage.s3.iceberg.object.get')
  })
})

describe('S3ProtocolHandler.parseMetadataHeaders', () => {
  it('returns only x-amz-meta headers without the prefix', () => {
    const handler = createHandler()

    expect(
      handler.parseMetadataHeaders({
        'content-type': 'application/json',
        'x-amz-meta-color': 'blue',
        'x-amz-meta-size': 'large',
      })
    ).toEqual({
      color: 'blue',
      size: 'large',
    })
  })

  it('keeps empty string metadata values', () => {
    const handler = createHandler()

    expect(
      handler.parseMetadataHeaders({
        'x-amz-meta-empty': '',
      })
    ).toEqual({
      empty: '',
    })
  })

  it('returns undefined when there are no metadata headers', () => {
    const handler = createHandler()

    expect(
      handler.parseMetadataHeaders({
        authorization: 'token',
        'content-type': 'application/json',
      })
    ).toBeUndefined()
  })

  it('keeps only string metadata values', () => {
    const handler = createHandler()

    expect(
      handler.parseMetadataHeaders({
        'x-amz-meta-color': 'blue',
        'x-amz-meta-count': 1,
        'x-amz-meta-enabled': true,
        'x-amz-meta-tags': ['a', 'b'],
        'x-amz-meta-config': { mode: 'fast' },
      })
    ).toEqual({
      color: 'blue',
    })
  })

  it('returns undefined when metadata headers are present but none are strings', () => {
    const handler = createHandler()

    expect(
      handler.parseMetadataHeaders({
        'x-amz-meta-count': 1,
        'x-amz-meta-enabled': false,
        'x-amz-meta-tags': ['a', 'b'],
      })
    ).toBeUndefined()
  })
})

describe('CompleteMultipartUpload route mapping', () => {
  it.each([
    ['', false],
    [0, false],
    [1, true],
    ['1', true],
    ['  +1  ', true],
    ['007', true],
    ['Infinity', false],
    ['-Infinity', false],
    ['1e999', false],
    [Infinity, false],
    [-Infinity, false],
    [Number.NaN, false],
    ['9'.repeat(400), false],
    ['   ', false],
    [10_000, true],
    [10_001, false],
  ])('validates body PartNumber %s against the S3 range', (partNumber, expected) => {
    const router = new Router()
    CompleteMultipartUpload(router as unknown as S3Router)

    const route = router
      .routes()
      .get('/:Bucket/*')
      ?.find((candidate) => candidate.method === 'post' && candidate.type === undefined)

    expect(route).toBeDefined()
    const input = {
      Params: { Bucket: 'bucket', '*': 'object' },
      Querystring: { uploadId: 'upload-id' },
      Headers: { authorization: 'authorization' },
      Body: {
        CompleteMultipartUpload: {
          Part: [{ PartNumber: partNumber, ETag: 'etag' }],
        },
      },
    }

    expect(route!.validate(input)).toBe(expected)
    if (expected) {
      expect(input.Body.CompleteMultipartUpload.Part[0].PartNumber).toBe(Number(partNumber))
    }
  })

  it.each([[[2, 1]], [[1, 1]]])('rejects out-of-order parts %j on iceberg routes', async (list) => {
    const router = new Router()
    const completeMultipartUpload = vi.fn()

    CompleteMultipartUpload(router as unknown as S3Router)

    const route = router
      .routes()
      .get('/:Bucket/*')
      ?.find((candidate) => candidate.method === 'post' && candidate.type === 'iceberg')

    expect(route).toBeDefined()

    await expect(
      route!.handler!(
        {
          Params: { Bucket: 'public-bucket', '*': 'folder/object.txt' },
          Querystring: { uploadId: 'upload-id' },
          Body: {
            CompleteMultipartUpload: {
              Part: list.map((n) => ({ PartNumber: n, ETag: 'etag' })),
            },
          },
        } as never,
        {
          req: {
            internalIcebergBucketName: 'iceberg-bucket',
            storage: { backend: { completeMultipartUpload } },
          },
        } as never
      )
    ).rejects.toMatchObject({ code: ErrorCode.InvalidPartOrder, httpStatusCode: 400 })
    expect(completeMultipartUpload).not.toHaveBeenCalled()
  })

  it.each([[[1]], [[2, 10]]])(
    'completes parts %j and maps ChecksumCRC32C on iceberg routes',
    async (list) => {
      const router = new Router()
      const parts = list.map((PartNumber) => ({ PartNumber, ETag: `part-etag-${PartNumber}` }))
      const completeMultipartUpload = vi.fn().mockResolvedValue({
        ChecksumCRC32: 'crc32-value',
        ChecksumCRC32C: 'crc32c-value',
        ChecksumSHA1: 'sha1-value',
        ChecksumSHA256: 'sha256-value',
        ETag: 'etag-value',
      })

      CompleteMultipartUpload(router as unknown as S3Router)

      const route = router
        .routes()
        .get('/:Bucket/*')
        ?.find((candidate) => candidate.method === 'post' && candidate.type === 'iceberg')

      expect(route).toBeDefined()

      const response = await route!.handler!(
        {
          Params: {
            Bucket: 'public-bucket',
            '*': 'folder/object.txt',
          },
          Querystring: {
            uploadId: 'upload-id',
          },
          Body: {
            CompleteMultipartUpload: {
              Part: parts,
            },
          },
        } as never,
        {
          req: {
            internalIcebergBucketName: 'iceberg-bucket',
            storage: {
              backend: {
                completeMultipartUpload,
              },
            },
          },
        } as never
      )

      expect(completeMultipartUpload).toHaveBeenCalledWith(
        'iceberg-bucket',
        'folder/object.txt',
        'upload-id',
        '',
        parts
      )
      expect(response).toMatchObject({
        responseBody: {
          CompleteMultipartUploadResult: {
            ChecksumCRC32: 'crc32-value',
            ChecksumCRC32C: 'crc32c-value',
            ChecksumSHA1: 'sha1-value',
            ChecksumSHA256: 'sha256-value',
            ETag: 'etag-value',
          },
        },
      })
    }
  )
})

describe('Iceberg Content-Encoding uploads', () => {
  it('validates multipart creation encoding', async () => {
    const router = new Router()
    CreateMultipartUpload(router as unknown as S3Router)
    const route = router
      .routes()
      .get('/:Bucket/*')
      ?.find((candidate) => candidate.method === 'post' && candidate.type === 'iceberg')
    const create = vi.fn().mockResolvedValue('upload-id')
    const result = route!.handler!(
      {
        Params: { Bucket: 'public-bucket', '*': 'object' },
        Querystring: { uploads: '' },
        Headers: { 'content-encoding': 'gzip, aws-chunked' },
      } as never,
      {
        req: {
          internalIcebergBucketName: 'internal-bucket',
          storage: { backend: { createMultiPartUpload: create } },
          signedHeaders: new Set(['content-encoding']),
        },
      } as never
    )

    await result
    expect(create).toHaveBeenCalledWith(
      'internal-bucket',
      'object',
      undefined,
      'application/octet-stream',
      'no-cache',
      undefined,
      'gzip'
    )
  })

  it('passes the validated PUT encoding to the backend', async () => {
    const router = new Router()
    PutObject(router as unknown as S3Router)
    const route = router
      .routes()
      .get('/:Bucket/*')
      ?.find((candidate) => candidate.method === 'put' && candidate.type === 'iceberg')
    const bytes = Buffer.from('object bytes')
    let uploaded: Buffer | undefined
    const upload = vi.fn(async (_bucket, _key, _version, body: Readable) => {
      uploaded = await buffer(body)
      return { eTag: 'test-etag' }
    })
    const raw = Readable.from([bytes])
    const headers = {
      'content-type': 'application/octet-stream',
      'content-encoding': 'gzip, aws-chunked',
      'content-length': String(bytes.length),
    }
    const result = route!.handler!(
      { Params: { Bucket: 'public-bucket', '*': 'object' }, Headers: headers } as never,
      {
        req: {
          tenantId: 'tenant-id',
          headers,
          raw,
          internalIcebergBucketName: 'internal-bucket',
          storage: { backend: { uploadObject: upload } },
          signedHeaders: new Set(['content-encoding']),
        },
        signals: { body: new AbortController().signal },
      } as never
    )

    try {
      await result
      expect(upload).toHaveBeenCalledWith(
        'internal-bucket',
        'object',
        undefined,
        expect.any(Readable),
        'application/octet-stream',
        'no-cache',
        expect.any(AbortSignal),
        undefined,
        'gzip'
      )
      expect(uploaded).toEqual(bytes)
    } finally {
      raw.destroy()
    }
  })
})

describe.each(['PutObject', 'Iceberg PutObject', 'Iceberg UploadPart'] as const)(
  '%s upload lengths',
  (operation) => {
    const cases: {
      name: string
      size: number
      declared?: number
      error?: string
      status?: number
      pending?: boolean
      streaming?: boolean
      multipart?: boolean
      key?: string
      abort?: boolean
    }[] = [
      { name: 'short', size: 9, declared: 10, error: 'EntityTooSmall' },
      { name: 'exact', size: 9, declared: 9 },
      { name: 'long', size: 9, declared: 8, error: 'EntityTooLarge' },
      { name: 'empty', size: 0, declared: 0 },
      { name: 'nonempty with zero declared', size: 1, declared: 0, error: 'EntityTooLarge' },
      { name: 'pending backend', size: 9, declared: 10, error: 'EntityTooSmall', pending: true },
      {
        name: 'client abort',
        size: 9,
        declared: 9,
        pending: true,
        abort: true,
      },
      { name: 'stray decoded length', size: 9, declared: 5, streaming: false },
      { name: 'missing decoded length', size: 9, error: 'MissingContentLength', status: 411 },
      {
        name: 'oversized declared length',
        size: 0,
        declared: MAX_PART_SIZE + 1,
        error: 'EntityTooLarge',
      },
      ...(operation === 'Iceberg UploadPart'
        ? []
        : [
            { name: 'empty folder', size: 0, declared: 0, key: 'folder/' },
            { name: 'form body', size: 9, streaming: false, multipart: true },
          ]),
    ]
    it.each(cases)(
      'handles a $name body',
      async ({
        size,
        declared,
        error,
        status,
        pending,
        streaming = true,
        multipart,
        key,
        abort,
      }) => {
        const router = new Router()
        const isPart = operation === 'Iceberg UploadPart'
        const isIceberg = operation !== 'PutObject'
        ;(isPart ? UploadPart : PutObject)(router as unknown as S3Router)
        const route = router
          .routes()
          .get('/:Bucket/*')
          ?.find(
            (candidate) =>
              candidate.method === 'put' && candidate.type === (isIceberg ? 'iceberg' : undefined)
          )
        const bytes = Buffer.alloc(size)
        let uploaded: Buffer | undefined
        let uploadedKey: string | undefined
        let uploadSignal: AbortSignal | undefined
        const consume = async (body: Readable, signal?: AbortSignal) => {
          uploadSignal = signal
          if (abort) controller.abort()
          if (pending) {
            await new Promise((_, reject) => {
              const aborted = () =>
                reject(Object.assign(new Error('aborted'), { name: 'AbortError' }))
              if (signal?.aborted) aborted()
              else signal?.addEventListener('abort', aborted, { once: true })
            })
          }
          uploaded = await buffer(body)
          return 'test-etag'
        }
        const uploadObject = vi.fn(
          async (...args: Parameters<StorageBackendAdapter['uploadObject']>) => {
            uploadedKey = args[1]
            return { eTag: await consume(args[3] as Readable, args[6]) }
          }
        )
        const uploadPart = vi.fn(
          async (...args: Parameters<StorageBackendAdapter['uploadPart']>) => ({
            ETag: await consume(args[5] as Readable, args[7]),
          })
        )
        vi.spyOn(S3ProtocolHandler.prototype, 'putObject').mockImplementation(
          async ({ Body, Key }, { signal }) => {
            uploadedKey = Key
            return { headers: { etag: await consume(Body as Readable, signal) } }
          }
        )
        const raw = Readable.from([bytes])
        const headers = {
          'content-type': multipart
            ? 'multipart/form-data; boundary=test'
            : 'application/octet-stream',
          ...(streaming || multipart ? { 'content-length': multipart ? '999' : '500' } : {}),
          ...(declared === undefined ? {} : { 'x-amz-decoded-content-length': String(declared) }),
        }
        const controller = new AbortController()
        const result = route!.handler!(
          {
            Params: { Bucket: 'bucket', '*': key ?? 'object' },
            Querystring: { uploadId: 'upload-id', partNumber: 1 },
            Headers: { ...headers, 'x-amz-decoded-content-length': declared },
          } as never,
          {
            tenantId: 'tenant-id',
            storage: {
              asSuperUser: () => ({ findBucket: async () => ({ file_size_limit: 100 }) }),
            },
            req: {
              tenantId: 'tenant-id',
              headers,
              raw,
              signedHeaders: new Set(Object.keys(headers)),
              streamingSignatureV4: streaming ? new PassThrough() : undefined,
              internalIcebergBucketName: 'internal-bucket',
              storage: { backend: { uploadObject, uploadPart } },
              async *parts() {
                yield {
                  type: 'file',
                  fieldname: 'file',
                  fields: {},
                  mimetype: 'application/octet-stream',
                  file: Readable.from([bytes]),
                }
              },
            },
            signals: { body: controller.signal },
          } as never
        )

        try {
          if (error || abort) {
            await expect(result).rejects.toMatchObject(
              abort
                ? { name: 'AbortError' }
                : { code: error, ...(status && { httpStatusCode: status }) }
            )
            expect(uploaded).toBeUndefined()
          } else {
            await expect(result).resolves.toHaveProperty('headers.etag', 'test-etag')
            expect(uploaded).toEqual(bytes)
            if (isPart) expect(uploadPart.mock.calls[0][6]).toBe(streaming ? declared : undefined)
            if (key) expect(uploadedKey).toBe(`${key}.emptyFolderPlaceholder`)
          }
          if (pending) expect(uploadSignal?.aborted).toBe(true)
          if (!isPart) expectNoRawListeners(raw)
        } finally {
          raw.destroy()
        }
      }
    )
  }
)

function expectNoRawListeners(raw: Readable) {
  expect(raw.listenerCount('aborted')).toBe(0)
  expect(raw.listenerCount('close')).toBe(0)
  expect(raw.listenerCount('end')).toBe(0)
  expect(raw.listenerCount('error')).toBe(0)
}

function getPutRoute(isIceberg: boolean) {
  const router = new Router()
  PutObject(router as unknown as S3Router)
  const route = router
    .routes()
    .get('/:Bucket/*')
    ?.find(
      (candidate) =>
        candidate.method === 'put' && candidate.type === (isIceberg ? 'iceberg' : undefined)
    )
  expect(route).toBeDefined()
  return route!
}

function createUnsignedChunkParser() {
  return new ChunkSignatureV4Parser({
    streamingAlgorithm: 'STREAMING-UNSIGNED-PAYLOAD-TRAILER',
    maxChunkSize: 1024 * 1024,
  })
}

function waitForAbort(signal: AbortSignal | undefined, onAborted?: () => void) {
  return new Promise<never>((_resolve, reject) => {
    const onAbort = () => {
      onAborted?.()
      reject(Object.assign(new Error('aborted'), { name: 'AbortError' }))
    }
    if (signal?.aborted) onAbort()
    else signal?.addEventListener('abort', onAbort, { once: true })
  })
}

function invokePut(options: {
  isIceberg: boolean
  raw: Readable
  headers?: Record<string, string | number>
  streamingSignatureV4?: Transform
  fileSizeLimit?: number
  signal?: AbortSignal
  onBody: (body: Readable, signal?: AbortSignal) => Promise<string>
}) {
  const route = getPutRoute(options.isIceberg)

  const uploadObject = vi.fn(
    async (...args: Parameters<StorageBackendAdapter['uploadObject']>) => ({
      eTag: await options.onBody(args[3] as Readable, args[6]),
    })
  )
  vi.spyOn(S3ProtocolHandler.prototype, 'putObject').mockImplementation(
    async ({ Body }, { signal }) => ({
      headers: { etag: await options.onBody(Body as Readable, signal) },
    })
  )

  const headers = options.headers ?? { 'content-type': 'application/octet-stream' }
  return route.handler!(
    { Params: { Bucket: 'bucket', '*': 'object' }, Headers: headers } as never,
    {
      tenantId: 'tenant-id',
      storage: {
        asSuperUser: () => ({
          findBucket: async () => ({ file_size_limit: options.fileSizeLimit ?? 100 }),
        }),
      },
      req: {
        tenantId: 'tenant-id',
        headers,
        raw: options.raw,
        streamingSignatureV4: options.streamingSignatureV4,
        signedHeaders: new Set(Object.keys(headers)),
        internalIcebergBucketName: 'internal-bucket',
        storage: { backend: { uploadObject } },
      },
      signals: { body: options.signal ?? new AbortController().signal },
    } as never
  )
}

describe.each(['PutObject', 'Iceberg PutObject'] as const)(
  '%s body proxy pipeline',
  (operation) => {
    const isIceberg = operation === 'Iceberg PutObject'

    it.each([false, true])(
      'uses a single proxy hop for binary uploads (streaming=%s)',
      async (streaming) => {
        const raw = new PassThrough()
        const streamingSignatureV4 = streaming ? new PassThrough() : undefined
        const pipedTargets: unknown[] = []
        const originalPipe = raw.pipe.bind(raw)
        raw.pipe = ((dest: NodeJS.WritableStream, opts?: { end?: boolean }) => {
          pipedTargets.push(dest)
          return originalPipe(dest, opts)
        }) as typeof raw.pipe

        const payload = Buffer.from('hello world')
        const controller = new AbortController()
        let receivedBody: Readable | undefined
        let abortedAfterDrain: boolean | undefined
        let uploaded: Buffer | undefined
        const result = invokePut({
          isIceberg,
          raw,
          signal: controller.signal,
          streamingSignatureV4,
          headers: {
            'content-type': 'application/octet-stream',
            ...(streaming
              ? { 'content-length': '200', 'x-amz-decoded-content-length': payload.length }
              : {}),
          },
          onBody: async (body, signal) => {
            receivedBody = body
            uploaded = await buffer(body)
            // Yield so source autoDestroy 'close' runs while handler is still active (e.g. DB completeUpload).
            await new Promise((resolve) => setImmediate(resolve))
            abortedAfterDrain = Boolean(signal?.aborted)
            return 'test-etag'
          },
        })

        try {
          raw.end(payload)
          await expect(result).resolves.toHaveProperty('headers.etag', 'test-etag')
          expect(uploaded).toEqual(payload)
          expect(abortedAfterDrain).toBe(false)
          expect(getEventListeners(controller.signal, 'abort')).toHaveLength(0)
          expect(pipedTargets).toHaveLength(1)
          expect(receivedBody).toBeInstanceOf(ByteCounterStream)
          if (streaming) {
            expect(pipedTargets[0]).toBe(streamingSignatureV4)
          } else {
            expect(pipedTargets[0]).toBe(receivedBody)
          }
          expectNoRawListeners(raw)
        } finally {
          raw.destroy()
        }
      }
    )

    it.each([
      {
        streaming: false,
        reason: 'error',
        error: new Error('ECONNRESET'),
        expected: 'ECONNRESET',
      },
      {
        streaming: true,
        reason: 'error',
        error: new Error('ECONNRESET'),
        expected: 'ECONNRESET',
      },
      {
        streaming: false,
        reason: 'premature close',
        error: undefined,
        expected: 'Request stream closed before upload could complete',
      },
      {
        streaming: true,
        reason: 'premature close',
        error: undefined,
        expected: 'Request stream closed before upload could complete',
      },
    ])(
      'propagates mid-body raw $reason without uncaught exceptions (streaming=$streaming)',
      async ({ streaming, error, expected }) => {
        const raw = new PassThrough()
        const parser = streaming ? createUnsignedChunkParser() : undefined
        const firstChunkSeen = Promise.withResolvers<void>()
        const result = invokePut({
          isIceberg,
          raw,
          streamingSignatureV4: parser,
          headers: {
            'content-type': 'application/octet-stream',
            ...(streaming ? { 'content-length': '200', 'x-amz-decoded-content-length': 10 } : {}),
          },
          onBody: async (body) => {
            for await (const _chunk of body) {
              firstChunkSeen.resolve()
            }
            return 'test-etag'
          },
        })

        try {
          raw.write(streaming ? '5\r\nhello\r\n' : 'hello')
          await firstChunkSeen.promise
          raw.destroy(error)
          await expect(result).rejects.toThrow(expected)
          if (parser) expect(parser.destroyed).toBe(true)
          expectNoRawListeners(raw)
        } finally {
          raw.destroy()
        }
      }
    )

    it.each(['return', 'throw'] as const)(
      'cleans up raw and abort listeners when handler %ss early without draining',
      async (outcome) => {
        const raw = new PassThrough()
        const controller = new AbortController()
        const result = invokePut({
          isIceberg,
          raw,
          signal: controller.signal,
          onBody: async () => {
            if (outcome === 'throw') throw new Error('early failure')
            return 'early-etag'
          },
        })

        try {
          raw.write('partial')
          if (outcome === 'throw') {
            await expect(result).rejects.toThrow('early failure')
          } else {
            await expect(result).resolves.toHaveProperty('headers.etag', 'early-etag')
          }
          expect(getEventListeners(controller.signal, 'abort')).toHaveLength(0)
          expect(raw.destroyed).toBe(false)
          expectNoRawListeners(raw)
        } finally {
          raw.destroy()
        }
      }
    )

    it('preserves backend error without aborting signal when consumer exits for-await early', async () => {
      const raw = new PassThrough()
      const controller = new AbortController()
      let abortedDuringCleanup: boolean | undefined
      const result = invokePut({
        isIceberg,
        raw,
        signal: controller.signal,
        onBody: async (body, signal) => {
          for await (const _chunk of body) {
            break
          }
          // Yield so the source 'close' event from for-await teardown runs while cleanup is in flight.
          await new Promise((resolve) => setImmediate(resolve))
          abortedDuringCleanup = Boolean(signal?.aborted)
          throw Object.assign(new Error('SlowDown'), { code: 'SlowDown' })
        },
      })

      try {
        raw.write('chunk1')
        await expect(result).rejects.toMatchObject({ code: 'SlowDown' })
        expect(abortedDuringCleanup).toBe(false)
        expect(getEventListeners(controller.signal, 'abort')).toHaveLength(0)
        expect(raw.destroyed).toBe(false)
        expectNoRawListeners(raw)
      } finally {
        raw.destroy()
      }
    })

    it.each(['pre-aborted', 'mid-stream'] as const)(
      'cleans up abort listeners when signals.body is %s in single-stage pipeline',
      async (timing) => {
        const raw = new PassThrough()
        const controller = new AbortController()
        if (timing === 'pre-aborted') {
          controller.abort()
        }
        const firstChunkSeen = Promise.withResolvers<void>()
        let handlerSignalAborted = false
        const result = invokePut({
          isIceberg,
          raw,
          signal: controller.signal,
          onBody: async (body, signal) => {
            if (timing === 'mid-stream') {
              body.once('data', () => firstChunkSeen.resolve())
              await waitForAbort(signal, () => {
                handlerSignalAborted = true
              })
            } else {
              await buffer(body)
            }
            return 'test-etag'
          },
        })

        try {
          if (timing === 'mid-stream') {
            raw.write('hello')
            await firstChunkSeen.promise
            controller.abort()
          }
          await expect(result).rejects.toMatchObject({ name: 'AbortError' })
          if (timing === 'mid-stream') {
            expect(handlerSignalAborted).toBe(true)
          }
          expect(getEventListeners(controller.signal, 'abort')).toHaveLength(0)
          expect(raw.destroyed).toBe(false)
          expectNoRawListeners(raw)
        } finally {
          raw.destroy()
        }
      }
    )

    it('aborts the handler signal on premature errorless body close for non-streaming PUT', async () => {
      const raw = new PassThrough()
      let handlerSignalAborted = false
      const result = invokePut({
        isIceberg,
        raw,
        onBody: async (body, signal) => {
          body.destroy()
          await waitForAbort(signal, () => {
            handlerSignalAborted = true
          })
          return 'unreachable'
        },
      })

      try {
        await expect(result).rejects.toMatchObject({ name: 'AbortError' })
        expect(handlerSignalAborted).toBe(true)
        expect(raw.destroyed).toBe(false)
        expectNoRawListeners(raw)
      } finally {
        raw.destroy()
      }
    })

    it('isolates raw when ChunkSignatureV4Parser errors mid-body', async () => {
      const raw = new PassThrough()
      const parser = createUnsignedChunkParser()
      const result = invokePut({
        isIceberg,
        raw,
        streamingSignatureV4: parser,
        headers: {
          'content-type': 'application/octet-stream',
          'content-length': '200',
          'x-amz-decoded-content-length': 10,
        },
        onBody: async (body) => {
          await buffer(body)
          return 'test-etag'
        },
      })

      try {
        raw.write('not-a-hex-chunk\r\n')
        await expect(result).rejects.toThrow(/Invalid chunk size/)
        expect(raw.destroyed).toBe(false)
        expectNoRawListeners(raw)
      } finally {
        raw.destroy()
      }
    })
  }
)

describe('PutObject streamed limit and close policy', () => {
  it('enforces the bucket file size limit on chunked binary PUT without destroying raw', async () => {
    const raw = new PassThrough()
    const result = invokePut({
      isIceberg: false,
      raw,
      fileSizeLimit: 10,
      onBody: async (body) => {
        await buffer(body)
        return 'test-etag'
      },
    })

    try {
      raw.write(Buffer.alloc(11))
      await expect(result).rejects.toMatchObject({ code: 'EntityTooLarge' })
      expect(raw.destroyed).toBe(false)
      expectNoRawListeners(raw)
    } finally {
      raw.destroy()
    }
  })

  it.each([false, true])(
    'does not patch destroy to set the close-connection flag on S3 PUT (streaming=%s)',
    async (streaming) => {
      const raw = new PassThrough()
      const parser = streaming ? new PassThrough() : undefined
      const originalDestroy = parser?.destroy
      let receivedBody: Readable | undefined
      const result = invokePut({
        isIceberg: false,
        raw,
        streamingSignatureV4: parser,
        headers: {
          'content-type': 'application/octet-stream',
          ...(streaming ? { 'content-length': '200', 'x-amz-decoded-content-length': 5 } : {}),
        },
        onBody: async (body) => {
          receivedBody = body
          body.destroy(new Error('backend failed'))
          throw new Error('backend failed')
        },
      })

      try {
        await expect(result).rejects.toThrow('backend failed')
        expect(receivedBody?.destroy).toBe(ByteCounterStream.prototype.destroy)
        if (parser) {
          expect(parser.destroy).toBe(originalDestroy)
        }
        expect(raw.destroyed).toBe(false)
        expectNoRawListeners(raw)
      } finally {
        raw.destroy()
      }
    }
  )

  it('handles a real HTTP/1.1 client aborting mid-PUT without uncaught exceptions', async () => {
    const firstChunkSeen = Promise.withResolvers<void>()
    const serverOutcome = Promise.withResolvers<{ error: unknown; raw: http.IncomingMessage }>()

    const server = http.createServer(async (req, res) => {
      try {
        await invokePut({
          isIceberg: false,
          raw: req,
          fileSizeLimit: 1024 * 1024,
          headers: {
            'content-type': 'application/octet-stream',
            'content-length': Number(req.headers['content-length']),
          },
          onBody: async (body) => {
            for await (const _chunk of body) {
              firstChunkSeen.resolve()
            }
            return 'test-etag'
          },
        })
        serverOutcome.resolve({ error: undefined, raw: req })
        res.statusCode = 200
        res.end('ok')
      } catch (error) {
        serverOutcome.resolve({ error, raw: req })
        res.statusCode = 400
        res.end('aborted')
      }
    })

    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
    const { port } = server.address() as { port: number }
    const client = net.createConnection({ host: '127.0.0.1', port })
    client.on('error', () => {})

    try {
      client.write(
        'PUT /bucket/object HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/octet-stream\r\nContent-Length: 100000\r\n\r\nhello'
      )
      await Promise.race([firstChunkSeen.promise, serverOutcome.promise])
      client.end()

      const { error, raw } = await serverOutcome.promise
      expect(error).toBeInstanceOf(Error)
      expect((error as Error).message).toBe('Request stream closed before upload could complete')
      expectNoRawListeners(raw)
    } finally {
      client.destroy()
      server.closeAllConnections()
      await new Promise<void>((resolve) => server.close(() => resolve()))
    }
  })
})

async function createRealBackend(kind: 'file' | 's3') {
  if (kind === 'file') {
    const dir = await fsp.mkdtemp(path.join(os.tmpdir(), 'put-object-drain-'))
    const backend = new FileBackend()
    backend.filePath = dir
    return {
      backend,
      readStored: async (bucket: string, key: string, ver?: string) =>
        fsp.readFile(path.join(dir, withOptionalVersion(`${bucket}/${key}`, ver))),
      assertNothingStored: async () => {
        const entries = await fsp.readdir(dir, { recursive: true, withFileTypes: true })
        expect(entries.filter((entry) => entry.isFile())).toEqual([])
      },
      putCommands: undefined as s3Sdk.PutObjectCommand[] | undefined,
      cleanup: () => fsp.rm(dir, { recursive: true, force: true }),
    }
  }

  const stored = new Map<string, Buffer>()
  const putCommands: s3Sdk.PutObjectCommand[] = []
  const backend = new S3Backend({
    endpoint: 'http://127.0.0.1:1',
    region: 'us-east-1',
    forcePathStyle: true,
  })
  vi.spyOn(backend.client, 'send').mockImplementation((async (command: unknown) => {
    if (command instanceof s3Sdk.PutObjectCommand) {
      putCommands.push(command)
      const { Bucket, Key, Body } = command.input
      const bytes =
        Body instanceof Uint8Array
          ? Buffer.from(Body)
          : typeof Body === 'string'
            ? Buffer.from(Body)
            : Body
              ? await buffer(Body as Readable)
              : Buffer.alloc(0)
      stored.set(`${Bucket}/${Key}`, bytes)
      return { ETag: '"s3-etag"', $metadata: { httpStatusCode: 200 } }
    }
    if (command instanceof s3Sdk.HeadObjectCommand) {
      const { Bucket, Key } = command.input
      const bytes = stored.get(`${Bucket}/${Key}`) ?? Buffer.alloc(0)
      return {
        ETag: '"s3-etag"',
        ContentLength: bytes.length,
        ContentType: 'application/octet-stream',
        CacheControl: 'no-cache',
        LastModified: new Date(),
        $metadata: { httpStatusCode: 200 },
      }
    }
    throw new Error(`Unexpected S3 command: ${String(command)}`)
  }) as typeof backend.client.send)

  return {
    backend,
    readStored: async (bucket: string, key: string, ver?: string) => {
      const fullKey = `${bucket}/${withOptionalVersion(key, ver)}`
      const bytes = stored.get(fullKey)
      if (!bytes) throw new Error(`Missing stored object ${fullKey}`)
      return bytes
    },
    assertNothingStored: async () => {
      expect(putCommands).toHaveLength(0)
      expect(stored.size).toBe(0)
    },
    putCommands,
    cleanup: async () => {
      backend.close()
    },
  }
}

function invokeRealPut(options: {
  isIceberg: boolean
  backend: StorageBackendAdapter
  raw: Readable
  key: string
  contentLength?: number
}) {
  const route = getPutRoute(options.isIceberg)
  const headers: Record<string, string | number> = {
    'content-type': 'application/octet-stream',
    ...(options.contentLength !== undefined ? { 'content-length': options.contentLength } : {}),
  }
  const storage = {
    backend: options.backend,
    db: {
      tenantId: 'tenant-id',
      reqId: 'req-1',
      tenant: () => ({ ref: 'tenant-id', host: 'tenant.local' }),
    },
    location: {
      getKeyLocation: ({ bucketId, objectName }: { bucketId: string; objectName: string }) =>
        `${bucketId}/${objectName}`,
    },
    asSuperUser: () => ({
      findBucket: async () => ({ file_size_limit: 1024 }),
    }),
  }

  return route.handler!(
    { Params: { Bucket: 'bucket', '*': options.key }, Headers: headers } as never,
    {
      tenantId: 'tenant-id',
      storage,
      req: {
        tenantId: 'tenant-id',
        headers,
        raw: options.raw,
        signedHeaders: new Set(Object.keys(headers)),
        internalIcebergBucketName: 'internal-bucket',
        storage,
      },
      signals: { body: new AbortController().signal },
    } as never
  )
}

function spyOnUploadObject(backend: StorageBackendAdapter) {
  const uploadStarted = Promise.withResolvers<{
    body: Readable
    contentLength: number | undefined
  }>()
  const origUpload = backend.uploadObject.bind(backend)
  vi.spyOn(backend, 'uploadObject').mockImplementation(
    (...args: Parameters<StorageBackendAdapter['uploadObject']>) => {
      uploadStarted.resolve({ body: args[3] as Readable, contentLength: args[7] })
      return origUpload(...args)
    }
  )
  return uploadStarted.promise
}

describe.each(['PutObject', 'Iceberg PutObject'] as const)(
  '%s real backend EOF drain contract',
  (operation) => {
    const isIceberg = operation === 'Iceberg PutObject'
    const version = '00000000-0000-0000-0000-000000000001' as const

    const payloads = [
      {
        label: 'empty folder',
        key: 'folder/',
        payload: Buffer.alloc(0),
        expectedKey: 'folder/.emptyFolderPlaceholder',
        contentLength: 0 as number | undefined,
      },
      {
        label: 'chunked body',
        key: 'object',
        payload: Buffer.from('hello'),
        expectedKey: 'object',
        contentLength: undefined as number | undefined,
      },
      {
        label: 'known-length body',
        key: 'object',
        payload: Buffer.from('hello'),
        expectedKey: 'object',
        contentLength: 5 as number | undefined,
      },
    ]

    const cases = (['file', 's3'] as const).flatMap((kind) =>
      payloads.map((entry) => ({ kind, ...entry }))
    )

    it.each(cases)(
      'resolves $kind backend only after EOF for $label',
      async ({ kind, key, payload, expectedKey, contentLength }) => {
        const { backend, readStored, putCommands, cleanup } = await createRealBackend(kind)
        const raw = new PassThrough()
        const uploadStarted = spyOnUploadObject(backend)
        if (!isIceberg) {
          vi.spyOn(Uploader.prototype, 'prepareUpload').mockResolvedValue(version)
          vi.spyOn(Uploader.prototype, 'completeUpload').mockImplementation(
            async ({ objectMetadata }) => ({
              obj: { id: 'obj-1', version } as never,
              isNew: true,
              metadata: objectMetadata,
            })
          )
        }

        try {
          let settled = false
          const result = invokeRealPut({ isIceberg, backend, raw, key, contentLength }).finally(
            () => {
              settled = true
            }
          )

          if (payload.length > 0) {
            raw.write(payload)
          }
          const { body: receivedBody, contentLength: backendLength } = await uploadStarted
          expect(backendLength).toBeUndefined()
          await new Promise((resolve) => setTimeout(resolve, 25))
          expect(settled).toBe(false)

          raw.end()
          await expect(result).resolves.toHaveProperty('headers.etag')
          expect(receivedBody.readableEnded).toBe(true)

          const storedBucket = isIceberg ? 'internal-bucket' : getConfig().storageS3Bucket
          const storedKey = isIceberg ? expectedKey : `bucket/${expectedKey}`
          const storedVersion = isIceberg ? undefined : version
          expect(await readStored(storedBucket, storedKey, storedVersion)).toEqual(payload)
          if (putCommands) {
            expect(putCommands).toHaveLength(1)
            expect(Buffer.from(putCommands[0].input.Body as Uint8Array)).toEqual(payload)
          }
          expectNoRawListeners(raw)
        } finally {
          raw.destroy()
          await cleanup()
        }
      }
    )

    it.each(cases)(
      'rejects $kind backend and publishes nothing when client aborts before EOF for $label',
      async ({ kind, key, payload, contentLength }) => {
        const { backend, assertNothingStored, cleanup } = await createRealBackend(kind)
        const raw = new PassThrough()
        const uploadStarted = spyOnUploadObject(backend)
        const completeUpload = !isIceberg
          ? vi.spyOn(Uploader.prototype, 'completeUpload')
          : undefined
        const objectAdminDelete = !isIceberg
          ? vi.spyOn(ObjectAdminDelete, 'send').mockResolvedValue(undefined)
          : undefined
        if (!isIceberg) {
          vi.spyOn(Uploader.prototype, 'prepareUpload').mockResolvedValue(version)
        }

        try {
          const result = invokeRealPut({ isIceberg, backend, raw, key, contentLength })

          const { contentLength: backendLength } = await uploadStarted
          expect(backendLength).toBeUndefined()
          if (payload.length > 0) {
            raw.write(payload.subarray(0, 2))
          }
          raw.destroy()

          await expect(result).rejects.toThrow('Request stream closed before upload could complete')
          if (!isIceberg) {
            expect(completeUpload).not.toHaveBeenCalled()
            expect(objectAdminDelete).toHaveBeenCalledOnce()
          }
          await assertNothingStored()
          expectNoRawListeners(raw)
        } finally {
          raw.destroy()
          await cleanup()
        }
      }
    )
  }
)

describe('PutObject signed-header guard', () => {
  it('rejects an unsigned x-amz-meta- header', async () => {
    const router = new Router()
    PutObject(router as unknown as S3Router)
    const route = router
      .routes()
      .get('/:Bucket/*')
      ?.find((candidate) => candidate.method === 'put' && candidate.type === 'iceberg')

    expect(route).toBeDefined()
    await expect(
      route!.handler!(
        {
          Params: { Bucket: 'bucket', '*': 'object' },
          Headers: { 'x-amz-meta-foo': 'bar' },
        } as never,
        { req: { signedHeaders: new Set(['host']) } } as never
      )
    ).rejects.toThrow(/x-amz-meta-foo/)
  })

  it('allows a signed x-amz-meta- header and uploads the body', async () => {
    const router = new Router()
    PutObject(router as unknown as S3Router)
    const route = router
      .routes()
      .get('/:Bucket/*')
      ?.find((candidate) => candidate.method === 'put' && candidate.type === 'iceberg')

    expect(route).toBeDefined()
    const bytes = Buffer.from('object bytes')
    const upload = vi.fn().mockResolvedValue({ eTag: 'test-etag' })
    const raw = Readable.from([bytes])
    const headers = { 'x-amz-meta-foo': 'bar', 'content-length': String(bytes.length) }

    try {
      await route!.handler!(
        { Params: { Bucket: 'bucket', '*': 'object' }, Headers: headers } as never,
        {
          req: {
            tenantId: 'tenant-id',
            headers,
            raw,
            internalIcebergBucketName: 'internal-bucket',
            storage: { backend: { uploadObject: upload } },
            signedHeaders: new Set(['host', 'x-amz-meta-foo']),
          },
          signals: { body: new AbortController().signal },
        } as never
      )

      expect(upload).toHaveBeenCalledOnce()
    } finally {
      raw.destroy()
    }
  })

  it.each([
    ['content-type', 'text/html'],
    ['content-encoding', 'gzip, aws-chunked'],
  ])('allows an unsigned %s header and uploads the body', async (header, value) => {
    const router = new Router()
    PutObject(router as unknown as S3Router)
    const route = router
      .routes()
      .get('/:Bucket/*')
      ?.find((candidate) => candidate.method === 'put' && candidate.type === 'iceberg')

    expect(route).toBeDefined()
    const bytes = Buffer.from('object bytes')
    const upload = vi.fn().mockResolvedValue({ eTag: 'test-etag' })
    const raw = Readable.from([bytes])
    const headers = { [header]: value, 'content-length': String(bytes.length) }

    try {
      await route!.handler!(
        { Params: { Bucket: 'bucket', '*': 'object' }, Headers: headers } as never,
        {
          req: {
            tenantId: 'tenant-id',
            headers,
            raw,
            internalIcebergBucketName: 'internal-bucket',
            storage: { backend: { uploadObject: upload } },
            signedHeaders: new Set(['host']),
          },
          signals: { body: new AbortController().signal },
        } as never
      )

      expect(upload).toHaveBeenCalledOnce()
    } finally {
      raw.destroy()
    }
  })
})

describe('CreateMultipartUpload signed-header guard', () => {
  it('rejects an unsigned x-amz-meta- header', async () => {
    const router = new Router()
    CreateMultipartUpload(router as unknown as S3Router)
    const route = router
      .routes()
      .get('/:Bucket/*')
      ?.find((candidate) => candidate.method === 'post' && candidate.type === 'iceberg')

    expect(route).toBeDefined()
    await expect(
      route!.handler!(
        {
          Params: { Bucket: 'bucket', '*': 'object' },
          Querystring: { uploads: '' },
          Headers: { 'x-amz-meta-foo': 'bar' },
        } as never,
        { req: { signedHeaders: new Set(['host']) } } as never
      )
    ).rejects.toThrow(/x-amz-meta-foo/)
  })

  it('allows a signed x-amz-meta- header and creates the upload', async () => {
    const router = new Router()
    CreateMultipartUpload(router as unknown as S3Router)
    const route = router
      .routes()
      .get('/:Bucket/*')
      ?.find((candidate) => candidate.method === 'post' && candidate.type === 'iceberg')

    expect(route).toBeDefined()
    const create = vi.fn().mockResolvedValue('upload-id')

    await route!.handler!(
      {
        Params: { Bucket: 'bucket', '*': 'object' },
        Querystring: { uploads: '' },
        Headers: { 'x-amz-meta-foo': 'bar' },
      } as never,
      {
        req: {
          internalIcebergBucketName: 'internal-bucket',
          storage: { backend: { createMultiPartUpload: create } },
          signedHeaders: new Set(['host', 'x-amz-meta-foo']),
        },
      } as never
    )

    expect(create).toHaveBeenCalledOnce()
  })

  it.each([
    ['content-type', 'application/json'],
    ['content-encoding', 'gzip, aws-chunked'],
  ])('allows an unsigned %s header and creates the upload', async (header, value) => {
    const router = new Router()
    CreateMultipartUpload(router as unknown as S3Router)
    const route = router
      .routes()
      .get('/:Bucket/*')
      ?.find((candidate) => candidate.method === 'post' && candidate.type === 'iceberg')

    expect(route).toBeDefined()
    const create = vi.fn().mockResolvedValue('upload-id')

    await route!.handler!(
      {
        Params: { Bucket: 'bucket', '*': 'object' },
        Querystring: { uploads: '' },
        Headers: { [header]: value },
      } as never,
      {
        req: {
          internalIcebergBucketName: 'internal-bucket',
          storage: { backend: { createMultiPartUpload: create } },
          signedHeaders: new Set(['host']),
        },
      } as never
    )

    expect(create).toHaveBeenCalledOnce()
  })

  it.each([
    { raw: 'Tue, 01 Jan 2030 00:00:00 GMT', expected: new Date('2030-01-01T00:00:00.000Z') },
    { raw: 'not-a-date 2099', expected: undefined },
  ])('forwards parsed expires header %j on CreateMultipartUpload', async ({ raw, expected }) => {
    const router = new Router()
    CreateMultipartUpload(router as unknown as S3Router)
    const route = router
      .routes()
      .get('/:Bucket/*')
      ?.find((candidate) => candidate.method === 'post' && candidate.type === undefined)

    expect(route).toBeDefined()
    const createMultipart = vi
      .spyOn(S3ProtocolHandler.prototype, 'createMultiPartUpload')
      .mockResolvedValue({
        responseBody: {
          InitiateMultipartUploadResult: {
            Bucket: 'bucket',
            Key: 'object',
            UploadId: 'upload-id',
          },
        },
      })

    await route!.handler!(
      {
        Params: { Bucket: 'bucket', '*': 'object' },
        Querystring: { uploads: '' },
        Headers: { expires: raw },
      } as never,
      {
        storage: {},
        tenantId: 'tenant-id',
        owner: 'owner-id',
        req: { signedHeaders: new Set(['host']) },
      } as never
    )

    expect(createMultipart).toHaveBeenCalledWith(expect.objectContaining({ Expires: expected }))
  })
})

describe('CopyObject signed-header guard', () => {
  it('rejects an unsigned x-amz-copy-source header regardless of directive', () => {
    const router = new Router()
    CopyObject(router as unknown as S3Router)
    const route = router.routes().get('/:Bucket/*')?.[0]

    expect(route).toBeDefined()
    expect(() =>
      route!.handler!(
        {
          Params: { Bucket: 'bucket', '*': 'object' },
          Headers: { 'x-amz-copy-source': '/src/key' },
        } as never,
        { req: { signedHeaders: new Set(['host']) } } as never
      )
    ).toThrow(/x-amz-copy-source/)
  })

  it.each([undefined, 'COPY', 'REPLACE'])(
    'allows an unsigned content-type header (x-amz-metadata-directive: %s)',
    async (directive) => {
      const router = new Router()
      CopyObject(router as unknown as S3Router)
      const route = router.routes().get('/:Bucket/*')?.[0]

      expect(route).toBeDefined()
      const copyObject = vi.spyOn(S3ProtocolHandler.prototype, 'copyObject').mockResolvedValue({
        responseBody: { CopyObjectResult: { ETag: 'etag', LastModified: undefined } },
      })

      await route!.handler!(
        {
          Params: { Bucket: 'bucket', '*': 'object' },
          Headers: {
            'x-amz-copy-source': '/src/key',
            'x-amz-metadata-directive': directive,
            'content-type': 'text/html',
          },
        } as never,
        {
          storage: {},
          tenantId: 'tenant-id',
          owner: 'owner-id',
          req: {
            signedHeaders: new Set(
              directive
                ? ['host', 'x-amz-copy-source', 'x-amz-metadata-directive']
                : ['host', 'x-amz-copy-source']
            ),
          },
        } as never
      )

      expect(copyObject).toHaveBeenCalledOnce()
    }
  )

  it('allows an unsigned expires header and forwards the parsed date', async () => {
    const router = new Router()
    CopyObject(router as unknown as S3Router)
    const route = router.routes().get('/:Bucket/*')?.[0]

    expect(route).toBeDefined()
    const copyObject = vi.spyOn(S3ProtocolHandler.prototype, 'copyObject').mockResolvedValue({
      responseBody: { CopyObjectResult: { ETag: 'etag', LastModified: undefined } },
    })

    await route!.handler!(
      {
        Params: { Bucket: 'bucket', '*': 'object' },
        Headers: {
          'x-amz-copy-source': '/src/key',
          'x-amz-metadata-directive': 'REPLACE',
          expires: 'Wed, 21 Oct 2026 07:28:00 GMT',
        },
      } as never,
      {
        storage: {},
        tenantId: 'tenant-id',
        owner: 'owner-id',
        req: {
          signedHeaders: new Set(['host', 'x-amz-copy-source', 'x-amz-metadata-directive']),
        },
      } as never
    )

    expect(copyObject).toHaveBeenCalledOnce()
    expect(copyObject).toHaveBeenCalledWith(
      expect.objectContaining({
        Expires: new Date('2026-10-21T07:28:00.000Z'),
      })
    )
  })
})

describe('UploadPart signed-header guard', () => {
  it('rejects an unsigned x-amz-decoded-content-length header', async () => {
    const router = new Router()
    UploadPart(router as unknown as S3Router)
    const route = router
      .routes()
      .get('/:Bucket/*')
      ?.find((candidate) => candidate.method === 'put' && candidate.type === 'iceberg')

    expect(route).toBeDefined()
    await expect(
      route!.handler!(
        {
          Params: { Bucket: 'bucket', '*': 'object' },
          Querystring: { uploadId: 'upload-id', partNumber: 1 },
          Headers: { 'x-amz-decoded-content-length': 1024 },
        } as never,
        { req: { signedHeaders: new Set(['host']) } } as never
      )
    ).rejects.toThrow(/x-amz-decoded-content-length/)
  })

  it('allows a signed x-amz-decoded-content-length header and uploads the part', async () => {
    const router = new Router()
    UploadPart(router as unknown as S3Router)
    const route = router
      .routes()
      .get('/:Bucket/*')
      ?.find((candidate) => candidate.method === 'put' && candidate.type === 'iceberg')

    expect(route).toBeDefined()
    const bytes = Buffer.from('part bytes')
    const uploadPart = vi.fn().mockResolvedValue({ ETag: 'test-etag' })
    const raw = Readable.from([bytes])

    try {
      await route!.handler!(
        {
          Params: { Bucket: 'bucket', '*': 'object' },
          Querystring: { uploadId: 'upload-id', partNumber: 1 },
          Headers: { 'x-amz-decoded-content-length': 1024 },
        } as never,
        {
          req: {
            raw,
            internalIcebergBucketName: 'internal-bucket',
            storage: { backend: { uploadPart } },
            signedHeaders: new Set(['host', 'x-amz-decoded-content-length']),
          },
          signals: { body: new AbortController().signal },
        } as never
      )

      expect(uploadPart).toHaveBeenCalledOnce()
    } finally {
      raw.destroy()
    }
  })
})

describe('PutObject route validation', () => {
  it.each([
    { size: 9, error: 'EntityTooSmall' },
    { size: 10, error: undefined },
    { size: 100, error: undefined },
    { size: 101, error: 'EntityTooLarge' },
  ])('enforces the authenticated POST range for $size bytes', async ({ size, error }) => {
    const router = new Router()
    PutObject(router as unknown as S3Router)
    const route = router
      .routes()
      .get('/:Bucket')
      ?.find((candidate) => candidate.method === 'post')
    expect(route?.handler).toBeDefined()

    let uploaded: Buffer | undefined
    vi.spyOn(S3ProtocolHandler.prototype, 'putObject').mockImplementation(async ({ Body }) => {
      uploaded = await buffer(Body as Readable)
      return { headers: { etag: 'test-etag' } }
    })
    const bytes = Buffer.alloc(size)
    const controller = new AbortController()
    const result = route!.handler!(
      { Params: { Bucket: 'bucket' } } as never,
      {
        tenantId: 'tenant-id',
        storage: {
          asSuperUser: () => ({
            findBucket: async () => ({ file_size_limit: 1000 }),
          }),
        },
        req: {
          postPolicyContentLengthRange: Object.freeze({ min: 10, max: 100 }),
          multiPartFileStream: {
            fields: { key: { type: 'field', fieldname: 'key', value: 'object' } },
            file: Readable.from([bytes]),
          },
        },
        signals: { body: controller.signal, response: controller.signal },
      } as never
    )

    if (error) {
      await expect(result).rejects.toMatchObject({ code: error })
      expect(uploaded).toBeUndefined()
    } else {
      await result
      expect(uploaded).toEqual(bytes)
    }
  })

  it.each([
    { raw: 'Tue, 01 Jan 2030 00:00:00 GMT', expected: new Date('2030-01-01T00:00:00.000Z') },
    { raw: 'not-a-date 2099', expected: undefined },
  ])('parses POST form expires field %j strictly', async ({ raw, expected }) => {
    const router = new Router()
    PutObject(router as unknown as S3Router)
    const route = router
      .routes()
      .get('/:Bucket')
      ?.find((candidate) => candidate.method === 'post')
    expect(route?.handler).toBeDefined()

    const putObject = vi
      .spyOn(S3ProtocolHandler.prototype, 'putObject')
      .mockImplementation(async ({ Body }) => {
        await buffer(Body as Readable)
        return { headers: { etag: 'test-etag' } }
      })
    const controller = new AbortController()
    await route!.handler!(
      { Params: { Bucket: 'bucket' } } as never,
      {
        tenantId: 'tenant-id',
        storage: {
          asSuperUser: () => ({
            findBucket: async () => ({ file_size_limit: 1000 }),
          }),
        },
        req: {
          multiPartFileStream: {
            fields: {
              key: { type: 'field', fieldname: 'key', value: 'object' },
              expires: { type: 'field', fieldname: 'expires', value: raw },
            },
            file: Readable.from([Buffer.from('payload')]),
          },
        },
        signals: { body: controller.signal, response: controller.signal },
      } as never
    )

    expect(putObject).toHaveBeenCalledWith(
      expect.objectContaining({ Expires: expected }),
      expect.anything()
    )
  })

  it.each(['content-length', 'x-amz-decoded-content-length'])(
    'validates %s as a finite non-negative integer',
    (header) => {
      const router = new Router()
      PutObject(router as unknown as S3Router)

      const route = router
        .routes()
        .get('/:Bucket/*')
        ?.find((candidate) => candidate.method === 'put' && candidate.type === undefined)

      expect(route).toBeDefined()
      for (const [value, expected] of [
        ['0', true],
        ['-1', false],
        ['Infinity', false],
        ['-Infinity', false],
        ['1e999', false],
      ] as const) {
        expect(
          route!.validate({
            Params: { Bucket: 'bucket', '*': 'object' },
            Headers: { [header]: value },
          })
        ).toBe(expected)
      }
    }
  )
})

describe('UploadPart route validation', () => {
  it.each([
    [0, false],
    [1, true],
    ['1', true],
    ['Infinity', false],
    ['-Infinity', false],
    ['1e999', false],
    [1.5, false],
    ['1.5', false],
    [10_000, true],
    [10_001, false],
  ])('validates query partNumber %s as an integer within the S3 range', (partNumber, expected) => {
    const router = new Router()
    UploadPart(router as unknown as S3Router)

    const route = router
      .routes()
      .get('/:Bucket/*')
      ?.find((candidate) => candidate.method === 'put' && candidate.type === undefined)

    expect(route).toBeDefined()
    expect(
      route!.validate({
        Params: { Bucket: 'bucket', '*': 'object' },
        Querystring: { uploadId: 'upload-id', partNumber },
      })
    ).toBe(expected)
  })

  it.each(['content-length', 'x-amz-decoded-content-length'])(
    'validates %s as a finite non-negative integer',
    (header) => {
      const router = new Router()
      UploadPart(router as unknown as S3Router)

      const route = router
        .routes()
        .get('/:Bucket/*')
        ?.find((candidate) => candidate.method === 'put' && candidate.type === undefined)

      expect(route).toBeDefined()
      for (const [value, expected] of [
        ['0', true],
        ['-1', false],
        ['Infinity', false],
        ['-Infinity', false],
        ['1e999', false],
      ] as const) {
        expect(
          route!.validate({
            Params: { Bucket: 'bucket', '*': 'object' },
            Querystring: { uploadId: 'upload-id', partNumber: 1 },
            Headers: { [header]: value },
          })
        ).toBe(expected)
      }
    }
  )
})

describe('UploadPart streaming and reservation lifecycle', () => {
  async function createUploadPartRoute() {
    const upload = await createFileUpload(1024)
    const router = new Router()
    UploadPart(router as unknown as S3Router)
    const route = router
      .routes()
      .get('/:Bucket/*')
      ?.find((candidate) => candidate.method === 'put' && candidate.type === undefined)
    if (!route) throw new Error('Expected UploadPart route')

    const raw = new PassThrough()
    const controller = new AbortController()
    onTestFinished(() => {
      raw.destroy()
    })

    const invokeStreaming = () => {
      const headers = { 'x-amz-decoded-content-length': 9, 'content-length': 200 }
      return route.handler!(
        {
          Params: { Bucket: 'bucket', '*': 'object.txt' },
          Querystring: { uploadId: upload.uploadId, partNumber: 1 },
          Headers: headers,
        } as never,
        {
          storage: upload.storage,
          tenantId: 'tenant-id',
          owner: 'owner-id',
          req: {
            raw,
            headers,
            signedHeaders: new Set(Object.keys(headers)),
            streamingSignatureV4: createUnsignedChunkParser(),
          },
          signals: { body: controller.signal },
        } as never
      )
    }

    return { ...upload, route, raw, controller, invokeStreaming }
  }

  it('uploads a valid streaming part and cleans up listeners', async () => {
    const harness = await createUploadPartRoute()

    const result = harness.invokeStreaming()
    harness.raw.end('9\r\npart-data\r\n0\r\nx-amz-checksum-crc32: AAAAAA==\r\n\r\n')

    await expect(result).resolves.toHaveProperty('headers.etag')
    await expect(fsp.readFile(harness.partPath, 'utf8')).resolves.toBe('part-data')
    expect(harness.multipart.in_progress_size).toBe(9)
    expect(decrypt(harness.multipart.upload_signature)).toBe('progress:9')
    expect(harness.db.replaceUploadPart).toHaveBeenCalledOnce()
    expectNoRawListeners(harness.raw)
    expect(getEventListeners(harness.controller.signal, 'abort')).toHaveLength(0)
  })

  it.each([
    ['parser error', 'before reservation', []],
    ['parser error', 'during reservation', [9, 0]],
    ['cancellation', 'during reservation', [9, 0]],
  ] as const)(
    'stops streaming UploadPart cleanly on %s (%s)',
    async (kind, stage, progressUpdates) => {
      const harness = await createUploadPartRoute()
      const backendUploadPart = vi.spyOn(harness.backend, 'uploadPart')
      const enteredStage = Promise.withResolvers<void>()
      const releaseStage = Promise.withResolvers<void>()
      onTestFinished(() => releaseStage.resolve())

      hookMultipartStage(harness.db, stage, async () => {
        if (kind === 'cancellation') {
          harness.controller.abort()
          return
        }
        enteredStage.resolve()
        await releaseStage.promise
      })

      const result = harness.invokeStreaming()
      if (kind === 'parser error') {
        await enteredStage.promise
        harness.raw.write('not-a-hex-chunk\r\n')
        await new Promise((resolve) => setImmediate(resolve))
        releaseStage.resolve()
        await expect(result).rejects.toThrow(/Invalid chunk size/)
        expect(harness.controller.signal.aborted).toBe(false)
      } else {
        await expect(result).rejects.toMatchObject({ code: ErrorCode.AbortedTerminate })
      }

      await expectNoPartCommitted(harness, {
        progressUpdates,
        backendUploadPart,
        signal: harness.controller.signal,
      })
      expect(harness.raw.destroyed).toBe(false)
      expectNoRawListeners(harness.raw)
    }
  )

  it('rejects already-errored raw stream before streaming UploadPart enters pipeline', async () => {
    const harness = await createUploadPartRoute()
    harness.raw.on('error', () => {})
    harness.raw.destroy(new Error('already-failed'))
    await new Promise((resolve) => setImmediate(resolve))

    await expect(harness.invokeStreaming()).rejects.toThrow('already-failed')
    expect(harness.db.findMultipartUpload).not.toHaveBeenCalled()
    expect(harness.db.updateMultipartUploadProgress).not.toHaveBeenCalled()
    expect(getEventListeners(harness.controller.signal, 'abort')).toHaveLength(0)
  })

  async function createUploadPartSocketApp(
    harness: Awaited<ReturnType<typeof createUploadPartRoute>>,
    streaming: boolean,
    contentLength: number
  ) {
    const { default: fastify } = await import('fastify')
    const { signals } = await import('../../plugins/signals')

    const handlerSettled = Promise.withResolvers<unknown>()
    const disconnectAborted = Promise.withResolvers<void>()
    const state = {
      abortHookRan: false,
      disposedDuringAbortHook: false,
      bodySignal: undefined as AbortSignal | undefined,
      disconnectSignal: undefined as AbortSignal | undefined,
    }
    const headers: Record<string, number> = streaming
      ? { 'x-amz-decoded-content-length': 9, 'content-length': contentLength }
      : { 'content-length': contentLength }

    const app = fastify()
    app.addContentTypeParser('application/octet-stream', (_req, _payload, done) => done(null))
    await app.register(signals)
    app.addHook('preHandler', async (request) => {
      request.db = harness.db.connection as never
      state.bodySignal = request.signals.body.signal
      state.disconnectSignal = request.signals.disconnect.signal
      state.disconnectSignal.addEventListener('abort', () => disconnectAborted.resolve(), {
        once: true,
      })
      harness.db.connection.setAbortSignal(state.disconnectSignal)
    })
    app.addHook('onSend', (request, _reply, payload, done) => {
      request.db?.dispose()
      done(null, payload)
    })
    app.addHook('onRequestAbort', (request, done) => {
      state.abortHookRan = true
      if (!request.raw.complete && !request.dbLeaseOwnedByHandler) {
        request.db?.dispose()
      }
      state.disposedDuringAbortHook = harness.isDisposed()
      done()
    })
    app.put('/:Bucket/*', async (request, reply) => {
      request.signedHeaders = new Set(Object.keys(headers))
      if (streaming) request.streamingSignatureV4 = createUnsignedChunkParser()
      try {
        const output = await harness.route.handler!(
          {
            Params: { Bucket: 'bucket', '*': 'object.txt' },
            Querystring: { uploadId: harness.uploadId, partNumber: 1 },
            Headers: headers,
          } as never,
          {
            storage: harness.storage,
            tenantId: 'tenant-id',
            owner: 'owner-id',
            req: request,
            signals: {
              get body() {
                return request.signals.body.signal
              },
              get response() {
                return request.signals.response.signal
              },
            },
          } as never
        )
        handlerSettled.resolve(output)
        return reply.status(200).send(output.responseBody)
      } catch (error) {
        handlerSettled.resolve(error)
        throw error
      }
    })

    await app.listen({ host: '127.0.0.1', port: 0 })
    const { port } = app.server.address() as { port: number }
    const socket = net.createConnection({ host: '127.0.0.1', port })
    socket.on('error', () => {})
    onTestFinished(async () => {
      socket.destroy()
      await app.close()
    })

    const rawHeaders = [
      'Host: localhost',
      'Content-Type: application/octet-stream',
      ...Object.entries(headers).map(([k, v]) => `${k}: ${v}`),
    ].join('\r\n')

    return {
      socket,
      state,
      handlerSettled: handlerSettled.promise,
      disconnectAborted: disconnectAborted.promise,
      sendPut: (body: string) =>
        socket.write(
          `PUT /bucket/object.txt?uploadId=${harness.uploadId}&partNumber=1 HTTP/1.1\r\n${rawHeaders}\r\n\r\n${body}`
        ),
    }
  }

  it.each([false, true])(
    'retains the DB lease across mid-body onRequestAbort so reservation rollback commits and then disposes (streaming=%s)',
    async (streaming) => {
      const harness = await createUploadPartRoute()
      const partDir = path.dirname(harness.partPath)
      const server = await createUploadPartSocketApp(harness, streaming, streaming ? 200 : 9)

      server.sendPut(streaming ? '4\r\npart\r\n' : 'part')

      await vi.waitFor(async () => {
        const staged = (await fsp.readdir(partDir)).filter((name) => name.endsWith('.tmp'))
        expect(staged).toHaveLength(1)
        expect((await fsp.stat(path.join(partDir, staged[0]))).size).toBeGreaterThanOrEqual(4)
      })

      server.socket.destroy()

      const outcome = await server.handlerSettled
      expect(outcome).toBeInstanceOf(Error)
      expect(server.state.abortHookRan).toBe(true)
      expect(server.state.disposedDuringAbortHook).toBe(false)
      expect(harness.db.connection.dispose).toHaveBeenCalled()
      expect(harness.isDisposed()).toBe(true)
      await expectNoPartCommitted(harness, { progressUpdates: [9, 0] })
    }
  )

  it.each([false, true])(
    'records a replaced part and keeps the updated reservation when the client disconnects after the full body arrives (streaming=%s)',
    async (streaming) => {
      const harness = await createUploadPartRoute()
      const initialPart = await harness.backend.uploadPart(
        harness.storageS3Bucket,
        harness.keyLocation,
        'v1',
        harness.uploadId,
        1,
        Readable.from('abc')
      )
      harness.multipart.in_progress_size = 3
      harness.multipart.upload_signature = encrypt('progress:3')
      harness.db.findUploadPart.mockResolvedValue({ id: 'part-1', size: 3 })

      let recordedPart: { size?: number; etag?: string } | undefined
      const originalReplace = harness.db.replaceUploadPart.getMockImplementation()!
      harness.db.replaceUploadPart.mockImplementation(async (part) => {
        await originalReplace(part)
        recordedPart = part
        return [{ id: 'part-1', size: 3 }]
      })

      const hashingStarted = Promise.withResolvers<void>()
      const releaseHashing = Promise.withResolvers<void>()
      onTestFinished(() => releaseHashing.resolve())
      const backendWithMd5 = harness.backend as unknown as {
        computeMd5: (filePath: string, signal?: AbortSignal) => Promise<string>
      }
      const realComputeMd5 = backendWithMd5.computeMd5.bind(backendWithMd5)
      vi.spyOn(backendWithMd5, 'computeMd5').mockImplementationOnce(async (filePath, signal) => {
        hashingStarted.resolve()
        await releaseHashing.promise
        return realComputeMd5(filePath, signal)
      })

      const wireBody = streaming
        ? '9\r\n123456789\r\n0\r\nx-amz-checksum-crc32: AAAAAA==\r\n\r\n'
        : '123456789'
      const server = await createUploadPartSocketApp(
        harness,
        streaming,
        Buffer.byteLength(wireBody)
      )

      server.sendPut(wireBody)

      await hashingStarted.promise
      server.socket.destroy()
      await server.disconnectAborted

      expect(server.state.disconnectSignal?.aborted).toBe(true)
      expect(server.state.bodySignal?.aborted).toBe(false)

      releaseHashing.resolve()

      const outcome = (await server.handlerSettled) as { headers?: { etag?: string } }
      expect(outcome).not.toBeInstanceOf(Error)
      expect(outcome.headers?.etag).toBeTruthy()
      expect(outcome.headers?.etag).not.toBe(initialPart.ETag)
      expect(recordedPart).toMatchObject({ size: 9, etag: outcome.headers?.etag })
      expect(harness.db.updateMultipartUploadProgress.mock.calls.map(([, size]) => size)).toEqual([
        12, 9,
      ])
      expect(harness.multipart.in_progress_size).toBe(9)
      expect(decrypt(harness.multipart.upload_signature)).toBe('progress:9')
      expect(harness.isDisposed()).toBe(true)
      await expect(fsp.readFile(harness.partPath, 'utf8')).resolves.toBe('123456789')

      const completed = await harness.backend.completeMultipartUpload(
        harness.storageS3Bucket,
        harness.keyLocation,
        harness.uploadId,
        'v1',
        [{ PartNumber: 1, ETag: recordedPart!.etag! }]
      )
      expect(completed.ETag).toBeTruthy()
    }
  )
})

describe('UploadPartCopy route validation', () => {
  it.each([
    [0, false],
    [1, true],
    ['1', true],
    ['Infinity', false],
    ['-Infinity', false],
    ['1e999', false],
    [1.5, false],
    ['1.5', false],
    [10_000, true],
    [10_001, false],
  ])('validates query partNumber %s as an integer within the S3 range', (partNumber, expected) => {
    const router = new Router()
    UploadPartCopy(router as unknown as S3Router)

    const route = router.routes().get('/:Bucket/*')?.[0]

    expect(route).toBeDefined()
    expect(
      route!.validate({
        Params: { Bucket: 'bucket', '*': 'object' },
        Querystring: { uploadId: 'upload-id', partNumber },
        Headers: { 'x-amz-copy-source': '/source-bucket/source-key' },
      })
    ).toBe(expected)
  })
})

describe('ListParts route validation', () => {
  it.each([
    [0, false],
    [1, true],
    ['1', true],
    ['Infinity', false],
    ['-Infinity', false],
    ['1e999', false],
    [1.5, false],
    ['1.5', false],
    [1_000, true],
    [1_001, false],
  ])('validates max-parts %s as an integer within the S3 range', (maxParts, expected) => {
    const router = new Router()
    ListParts(router as unknown as S3Router)

    const route = router
      .routes()
      .get('/:Bucket/*')
      ?.find((candidate) => candidate.method === 'get' && candidate.type === undefined)

    expect(route).toBeDefined()
    expect(
      route!.validate({
        Params: { Bucket: 'bucket', '*': 'object' },
        Querystring: { uploadId: 'upload-id', 'max-parts': maxParts },
      })
    ).toBe(expected)
  })

  it.each([
    ['0', true],
    ['1', true],
    ['10000', true],
    ['01', false],
    ['10001', false],
    ['-1', false],
    ['1.5', false],
    ['abc', false],
    ['', false],
  ])(
    'validates part-number-marker %s as an integer within the S3 part range',
    (marker, expected) => {
      const router = new Router()
      ListParts(router as unknown as S3Router)

      const routes = router
        .routes()
        .get('/:Bucket/*')
        ?.filter((candidate) => candidate.method === 'get')
      const defaultRoute = routes?.find((candidate) => candidate.type === undefined)
      const icebergRoute = routes?.find((candidate) => candidate.type === 'iceberg')

      expect(defaultRoute).toBeDefined()
      expect(icebergRoute).toBeDefined()
      for (const route of [defaultRoute!, icebergRoute!]) {
        expect(
          route.validate({
            Params: { Bucket: 'bucket', '*': 'object' },
            Querystring: { uploadId: 'upload-id', 'part-number-marker': marker },
          })
        ).toBe(expected)
      }
    }
  )
})

describe('ListMultipartUploads route validation', () => {
  it.each([
    [0, false],
    [1, true],
    ['Infinity', false],
    ['-Infinity', false],
    ['1e999', false],
    [1.5, false],
    [1_000, true],
    [1_001, false],
  ])('validates max-uploads %s against the S3 range', (maxUploads, expected) => {
    const router = new Router()
    ListMultipartUploads(router as unknown as S3Router)

    const route = router.routes().get('/:Bucket')?.[0]

    expect(route).toBeDefined()
    expect(
      route!.validate({
        Params: { Bucket: 'bucket' },
        Querystring: { uploads: '', 'max-uploads': maxUploads },
      })
    ).toBe(expected)
  })
})

describe.each([
  ['V1', false],
  ['V2', true],
])('ListObjects %s route validation', (_version, isV2) => {
  it.each([
    [-1, false],
    [0, true],
    [1, true],
    ['1', true],
    ['Infinity', false],
    ['-Infinity', false],
    ['1e999', false],
    [1.5, false],
    ['1.5', false],
  ])('validates max-keys %s as a non-negative integer', (maxKeys, expected) => {
    const router = new Router()
    ListObjects(router as unknown as S3Router)

    const route = router
      .routes()
      .get('/:Bucket')
      ?.find((candidate) =>
        isV2
          ? candidate.querystringMatches.some((match) => match.key === 'list-type')
          : candidate.querystringMatches.some((match) => match.key === '*')
      )

    expect(route).toBeDefined()
    expect(
      route!.validate({
        Params: { Bucket: 'bucket' },
        Querystring: {
          ...(isV2 ? { 'list-type': '2' } : {}),
          'max-keys': maxKeys,
        },
      })
    ).toBe(expected)
  })
})

describe('ListBuckets route mapping', () => {
  const storageS3Region = 'eu-west-3'

  // The S3 handler reads the region when it loads, so load the route against a fixed region
  let Router: typeof import('./router').Router
  let ListBuckets: typeof import('./commands/list-buckets').default

  beforeAll(async () => {
    vi.resetModules()
    vi.doMock('../../../config', async (importOriginal) => {
      const actual = await importOriginal<typeof import('../../../config')>()

      return {
        ...actual,
        getConfig: (getConfigOptions?: Parameters<typeof actual.getConfig>[0]) => ({
          ...actual.getConfig(getConfigOptions),
          storageS3Region,
        }),
      }
    })
    ;({ Router } = await import('./router'))
    ;({ default: ListBuckets } = await import('./commands/list-buckets'))
  })

  afterAll(() => {
    vi.doUnmock('../../../config')
    vi.resetModules()
  })

  it.each([undefined, '', 'logs-'])('forwards and echoes prefix %s', async (prefix) => {
    const router = new Router()
    ListBuckets(router as unknown as S3Router)

    const route = router.routes().get('/')?.[0]
    expect(route).toBeDefined()

    const request = { Params: {}, Querystring: { prefix }, Headers: {}, Body: undefined }
    expect(route!.validate(request)).toBe(true)

    const listBuckets = vi
      .fn()
      .mockResolvedValue([{ name: 'logs-a', created_at: '2026-01-01T00:00:00.000Z' }])
    const response = await route!.handler!(request, {
      tenantId: 'tenant-id',
      storage: { listBuckets },
    } as never)

    expect(listBuckets).toHaveBeenCalledWith('name,created_at', {
      prefix,
      sortColumn: 'name',
      sortOrder: 'asc',
      limit: prefix === undefined ? undefined : 10001,
    })
    expect(response).toEqual({
      responseBody: {
        ListAllMyBucketsResult: {
          Buckets: {
            Bucket: [
              {
                Name: 'logs-a',
                CreationDate: '2026-01-01T00:00:00.000Z',
                ...(prefix === undefined ? {} : { BucketRegion: storageS3Region }),
              },
            ],
          },
          ...(prefix === undefined ? {} : { Prefix: prefix }),
        },
      },
    })
  })

  it.each([
    [['logs-b', 'logs-c'], true],
    [['logs-b'], false],
  ])('pages after the continuation token when the listing returns %j', async (names, hasMore) => {
    const router = new Router()
    ListBuckets(router as unknown as S3Router)
    const route = router.routes().get('/')?.[0]

    const request = {
      Params: {},
      Querystring: {
        'max-buckets': '1',
        'continuation-token': Buffer.from('logs-a').toString('base64'),
      },
      Headers: {},
      Body: undefined,
    }
    expect(route!.validate(request)).toBe(true)

    const listBuckets = vi
      .fn()
      .mockResolvedValue(names.map((name) => ({ name, created_at: '2026-01-01T00:00:00.000Z' })))
    const response = await route!.handler!(request, {
      tenantId: 'tenant-id',
      storage: { listBuckets },
    } as never)

    expect(listBuckets).toHaveBeenCalledWith('name,created_at', {
      startAfter: 'logs-a',
      sortColumn: 'name',
      sortOrder: 'asc',
      limit: 2,
    })
    expect(response).toEqual({
      responseBody: {
        ListAllMyBucketsResult: {
          Buckets: {
            Bucket: [
              {
                Name: 'logs-b',
                CreationDate: '2026-01-01T00:00:00.000Z',
                BucketRegion: storageS3Region,
              },
            ],
          },
          ...(hasMore ? { ContinuationToken: Buffer.from('logs-b').toString('base64') } : {}),
        },
      },
    })
  })

  it.each([
    { name: 'a NUL prefix', Querystring: { prefix: 'logs\u0000' } },
    { name: 'max-buckets 0', Querystring: { 'max-buckets': '0' } },
    { name: 'max-buckets 10001', Querystring: { 'max-buckets': '10001' } },
    {
      name: 'an overlong base64 continuation token',
      Querystring: { 'continuation-token': 'YWFh'.repeat(257) },
    },
  ])('rejects $name during route validation', ({ Querystring }) => {
    const router = new Router()
    ListBuckets(router as unknown as S3Router)
    const route = router.routes().get('/')?.[0]

    expect(route!.validate({ Querystring })).toBe(false)
  })

  it('accepts the maximum page size and continuation token length', () => {
    const router = new Router()
    ListBuckets(router as unknown as S3Router)
    const route = router.routes().get('/')?.[0]

    expect(
      route!.validate({
        Querystring: { 'max-buckets': '10000', 'continuation-token': 'YWFh'.repeat(256) },
      })
    ).toBe(true)
  })

  it('starts at the beginning with the default page size for an empty continuation token', async () => {
    const router = new Router()
    ListBuckets(router as unknown as S3Router)
    const route = router.routes().get('/')?.[0]
    const request = {
      Params: {},
      Querystring: { 'continuation-token': '' },
      Headers: {},
      Body: undefined,
    }
    expect(route!.validate(request)).toBe(true)

    const listBuckets = vi.fn().mockResolvedValue([{ name: 'first', created_at: null }])
    const response = await route!.handler!(request, {
      tenantId: 'tenant-id',
      storage: { listBuckets },
    } as never)

    expect(listBuckets).toHaveBeenCalledWith('name,created_at', {
      startAfter: undefined,
      sortColumn: 'name',
      sortOrder: 'asc',
      limit: 10001,
    })
    expect(response).toEqual({
      responseBody: {
        ListAllMyBucketsResult: {
          Buckets: {
            Bucket: [{ Name: 'first', CreationDate: undefined, BucketRegion: storageS3Region }],
          },
        },
      },
    })
  })

  it.each([
    { name: 'that is not base64', token: 'not-a-token' },
    { name: 'that decodes to NUL', token: Buffer.from('logs\u0000').toString('base64') },
  ])('rejects a continuation token $name', async ({ token }) => {
    const router = new Router()
    ListBuckets(router as unknown as S3Router)
    const route = router.routes().get('/')?.[0]

    const request = {
      Params: {},
      Querystring: { 'continuation-token': token },
      Headers: {},
      Body: undefined,
    }
    const listBuckets = vi.fn()

    await expect(
      route!.handler!(request, { tenantId: 'tenant-id', storage: { listBuckets } } as never)
    ).rejects.toMatchObject({ code: ErrorCode.InvalidParameter })
    expect(listBuckets).not.toHaveBeenCalled()
  })

  it.each([storageS3Region, storageS3Region.toUpperCase()])(
    'lists buckets with their region when bucket-region is %s',
    async (bucketRegion) => {
      const router = new Router()
      ListBuckets(router as unknown as S3Router)
      const route = router.routes().get('/')?.[0]

      const request = {
        Params: {},
        Querystring: { 'bucket-region': bucketRegion },
        Headers: {},
        Body: undefined,
      }
      expect(route!.validate(request)).toBe(true)

      const listBuckets = vi
        .fn()
        .mockResolvedValue([{ name: 'logs-a', created_at: '2026-01-01T00:00:00.000Z' }])
      const response = await route!.handler!(request, {
        tenantId: 'tenant-id',
        storage: { listBuckets },
      } as never)

      expect(listBuckets).toHaveBeenCalledWith('name,created_at', {
        sortColumn: 'name',
        sortOrder: 'asc',
        limit: 10001,
      })
      expect(response).toEqual({
        responseBody: {
          ListAllMyBucketsResult: {
            Buckets: {
              Bucket: [
                {
                  Name: 'logs-a',
                  CreationDate: '2026-01-01T00:00:00.000Z',
                  BucketRegion: storageS3Region,
                },
              ],
            },
          },
        },
      })
    }
  )

  it.each(['us-east-1', ''])(
    'rejects bucket-region %j for another region',
    async (bucketRegion) => {
      const router = new Router()
      ListBuckets(router as unknown as S3Router)
      const route = router.routes().get('/')?.[0]

      const request = {
        Params: {},
        Querystring: { 'bucket-region': bucketRegion, prefix: 'logs-' },
        Headers: {},
        Body: undefined,
      }
      expect(route!.validate(request)).toBe(true)

      const listBuckets = vi.fn()
      await expect(
        route!.handler!(request, { tenantId: 'tenant-id', storage: { listBuckets } } as never)
      ).rejects.toMatchObject({
        code: ErrorCode.InvalidArgument,
        httpStatusCode: 400,
        message:
          'Requests with bucket-region specified must be made to the corresponding regional endpoint',
      })
      expect(listBuckets).not.toHaveBeenCalled()
    }
  )
})

describe('DeleteObject route mapping', () => {
  it.each([
    ['true', []],
    ['false', [{ Key: 'object.txt' }]],
  ])('coerces and forwards Quiet=%s for DeleteObjects requests', async (quiet, deleted) => {
    const { default: DeleteObject } = await import('./commands/delete-object')
    const router = new Router()

    DeleteObject(router as unknown as S3Router)

    const route = router
      .routes()
      .get('/:Bucket')
      ?.find(
        (candidate) =>
          candidate.method === 'post' &&
          candidate.querystringMatches.some((match) => match.key === 'delete')
      )

    expect(route).toBeDefined()

    const request = {
      Params: { Bucket: 'bucket' },
      Querystring: { delete: '' },
      Headers: {},
      Body: {
        Delete: {
          Object: [{ Key: 'object.txt' }],
          Quiet: quiet,
        },
      },
    }

    expect(route!.validate(request)).toBe(true)

    const response = await route!.handler!(request, {
      tenantId: 'tenant-id',
      storage: {
        from: () => ({
          deleteObjects: vi.fn().mockResolvedValue([{ name: 'object.txt' }]),
        }),
        asSuperUser: () => ({
          findBucket: vi.fn(),
          from: () => ({ findObjects: vi.fn() }),
        }),
      },
    } as never)

    expect(response).toEqual({
      responseBody: {
        DeleteResult: {
          Deleted: deleted,
          Error: [],
        },
      },
    })
  })

  it('accepts DeleteObjects payloads at the object request cap in router validation', async () => {
    const { default: DeleteObject } = await import('./commands/delete-object')
    const router = new Router()

    DeleteObject(router as unknown as S3Router)

    const route = router
      .routes()
      .get('/:Bucket')
      ?.find(
        (candidate) =>
          candidate.method === 'post' &&
          candidate.querystringMatches.some((match) => match.key === 'delete')
      )

    expect(route).toBeDefined()

    const validate = route!.validate
    const data = {
      Params: { Bucket: 'bucket' },
      Querystring: { delete: '' },
      Body: {
        Delete: {
          Object: [...Array(MAX_OBJECTS_PER_REQUEST).keys()].map((i) => ({
            Key: `object-${i}`,
          })),
        },
      },
    }

    expect(data.Body.Delete.Object).toHaveLength(MAX_OBJECTS_PER_REQUEST)
    expect(validate(data)).toBe(true)
    expect(validate.errors).toBeNull()
  })

  it('accepts DeleteObjects payloads over the object request cap by default', async () => {
    const { default: DeleteObject } = await import('./commands/delete-object')
    const router = new Router()

    DeleteObject(router as unknown as S3Router)

    const route = router
      .routes()
      .get('/:Bucket')
      ?.find(
        (candidate) =>
          candidate.method === 'post' &&
          candidate.querystringMatches.some((match) => match.key === 'delete')
      )

    expect(route).toBeDefined()

    const validate = route!.validate
    const data = {
      Params: { Bucket: 'bucket' },
      Querystring: { delete: '' },
      Body: {
        Delete: {
          Object: [...Array(MAX_OBJECTS_PER_REQUEST + 1).keys()].map((i) => ({
            Key: `object-${i}`,
          })),
        },
      },
    }

    expect(validate(data)).toBe(true)
    expect(validate.errors).toBeNull()
  })

  it('keeps DeleteObjects router validation tenant-agnostic when hard limits are enabled', async () => {
    vi.stubEnv('REQUEST_HARD_LIMITS_ENABLED', 'true')
    vi.resetModules()

    try {
      const [{ Router: FreshRouter }, { default: DeleteObject }] = await Promise.all([
        import('./router'),
        import('./commands/delete-object'),
      ])
      const router = new FreshRouter()

      DeleteObject(router as unknown as S3Router)

      const route = router
        .routes()
        .get('/:Bucket')
        ?.find(
          (candidate) =>
            candidate.method === 'post' &&
            candidate.querystringMatches.some((match) => match.key === 'delete')
        )

      expect(route).toBeDefined()

      const validate = route!.validate
      const data = {
        Params: { Bucket: 'bucket' },
        Querystring: { delete: '' },
        Body: {
          Delete: {
            Object: [...Array(MAX_OBJECTS_PER_REQUEST + 1).keys()].map((i) => ({
              Key: `object-${i}`,
            })),
          },
        },
      }

      expect(validate(data)).toBe(true)
      expect(validate.errors).toBeNull()
    } finally {
      vi.resetModules()
    }
  })

  it('rejects DeleteObjects payloads over the default cap in the handler when hard limits are enabled', async () => {
    vi.stubEnv('REQUEST_HARD_LIMITS_ENABLED', 'true')
    vi.stubEnv('MULTI_TENANT', 'false')
    vi.resetModules()

    try {
      const [{ Router: FreshRouter }, { default: DeleteObject }] = await Promise.all([
        import('./router'),
        import('./commands/delete-object'),
      ])
      const router = new FreshRouter()

      DeleteObject(router as unknown as S3Router)

      const route = router
        .routes()
        .get('/:Bucket')
        ?.find(
          (candidate) =>
            candidate.method === 'post' &&
            candidate.querystringMatches.some((match) => match.key === 'delete')
        )

      expect(route).toBeDefined()

      await expect(
        route!.handler!(
          {
            Params: { Bucket: 'bucket' },
            Querystring: { delete: '' },
            Headers: {},
            Body: {
              Delete: {
                Object: [...Array(MAX_OBJECTS_PER_REQUEST + 1).keys()].map((i) => ({
                  Key: `object-${i}`,
                })),
              },
            },
          },
          {
            tenantId: 'tenant-id',
          } as never
        )
      ).rejects.toMatchObject({
        code: 'InvalidRequest',
        message: `Bulk object requests are limited to ${MAX_OBJECTS_PER_REQUEST} objects per request.`,
      })
    } finally {
      vi.resetModules()
    }
  })

  it('returns 204 from iceberg single-object deletes', async () => {
    vi.stubEnv('ICEBERG_S3_DELETE_ENABLED', 'true')
    vi.resetModules()

    try {
      const [{ Router: FreshRouter }, { default: DeleteObject }] = await Promise.all([
        import('./router'),
        import('./commands/delete-object'),
      ])
      const router = new FreshRouter()
      const deleteObject = vi.fn().mockResolvedValue(undefined)

      DeleteObject(router as unknown as S3Router)

      const route = router
        .routes()
        .get('/:Bucket/*')
        ?.find((candidate) => candidate.method === 'delete' && candidate.type === 'iceberg')

      expect(route).toBeDefined()

      const response = await route!.handler!(
        {
          Params: {
            Bucket: 'public-bucket',
            '*': 'metadata/file.avro',
          },
          Querystring: {},
        } as never,
        {
          req: {
            internalIcebergBucketName: 'internal-iceberg-bucket',
            storage: {
              backend: {
                deleteObject,
              },
            },
          },
        } as never
      )

      expect(deleteObject).toHaveBeenCalledWith(
        'internal-iceberg-bucket',
        'metadata/file.avro',
        undefined
      )
      expect(response).toEqual({
        statusCode: 204,
      })
    } finally {
      vi.resetModules()
    }
  })
})

describe('AbortMultiPartUpload route mapping', () => {
  it('returns 204 from iceberg multipart upload aborts', async () => {
    const router = new Router()
    const abortMultipartUpload = vi.fn().mockResolvedValue(undefined)

    AbortMultiPartUpload(router as unknown as S3Router)

    const route = router
      .routes()
      .get('/:Bucket/*')
      ?.find((candidate) => candidate.method === 'delete' && candidate.type === 'iceberg')

    expect(route).toBeDefined()

    const response = await route!.handler!(
      {
        Params: { Bucket: 'public-bucket', '*': 'metadata/file.avro' },
        Querystring: { uploadId: 'upload-id' },
      } as never,
      {
        req: { internalIcebergBucketName: 'internal-iceberg-bucket' },
        storage: { backend: { abortMultipartUpload } },
      } as never
    )

    expect(abortMultipartUpload).toHaveBeenCalledWith(
      'internal-iceberg-bucket',
      'metadata/file.avro',
      'upload-id'
    )
    expect(response).toEqual({ statusCode: 204 })
  })
})

describe('S3ProtocolHandler multipart completion regressions', () => {
  it('preserves ChecksumCRC32C when completing multipart uploads', async () => {
    const backend = {
      completeMultipartUpload: vi.fn().mockResolvedValue({
        version: 'version-1',
        ChecksumCRC32: 'crc32-value',
        ChecksumCRC32C: 'crc32c-value',
        ChecksumSHA1: 'sha1-value',
        ChecksumSHA256: 'sha256-value',
        ETag: 'etag-value',
      }),
      headObject: vi.fn().mockResolvedValue({
        cacheControl: '',
        contentLength: 1,
        size: 1,
        mimetype: 'text/plain',
        eTag: 'etag-value',
        lastModified: new Date('2026-04-07T00:00:00.000Z'),
      }),
    }
    const superUserDb = {
      findMultipartUpload: vi.fn().mockResolvedValue({
        version: 'version-1',
        user_metadata: null,
        metadata: null,
        bucket_id: 'bucket',
        key: 'object.txt',
      }),
      deleteMultipartUpload: vi.fn().mockResolvedValue(undefined),
    }
    const storage = {
      backend,
      db: {
        asSuperUser: vi.fn(() => superUserDb),
        hasMigration: vi.fn().mockResolvedValue(true),
      },
      location: {
        getKeyLocation: vi.fn().mockReturnValue('tenant-id/bucket/object.txt'),
      },
    }

    const completeUploadResult = {} as Awaited<ReturnType<Uploader['completeUpload']>>

    vi.spyOn(Uploader.prototype, 'canUpload').mockResolvedValue(undefined)
    vi.spyOn(Uploader.prototype, 'completeUpload').mockResolvedValue(completeUploadResult)

    const handler = new S3ProtocolHandler(storage as never, 'tenant-id', 'owner-id')
    const response = await handler.completeMultiPartUpload({
      Bucket: 'bucket',
      Key: 'object.txt',
      UploadId: 'upload-id',
      MultipartUpload: {
        Parts: [{ PartNumber: 1, ETag: 'part-etag' }],
      },
    })

    expect(response).toMatchObject({
      responseBody: {
        CompleteMultipartUploadResult: {
          ChecksumCRC32: 'crc32-value',
          ChecksumCRC32C: 'crc32c-value',
          ChecksumSHA1: 'sha1-value',
          ChecksumSHA256: 'sha256-value',
          ETag: 'etag-value',
        },
      },
    })
  })
})

describe('S3ProtocolHandler headObject validation', () => {
  it('reports Key as the missing parameter for headObject', async () => {
    const handler = new S3ProtocolHandler({} as never, 'tenant-id')
    const missingKeyCommand = { Bucket: 'bucket' } as Parameters<S3ProtocolHandler['headObject']>[0]

    await expect(handler.headObject(missingKeyCommand)).rejects.toMatchObject({
      message: 'Missing Required Parameter Key',
    })
  })

  it('reports Key as the missing parameter for dbHeadObject', async () => {
    const handler = new S3ProtocolHandler({} as never, 'tenant-id')
    const missingKeyCommand = {
      Bucket: 'bucket',
    } as Parameters<S3ProtocolHandler['dbHeadObject']>[0]

    await expect(handler.dbHeadObject(missingKeyCommand)).rejects.toMatchObject({
      message: 'Missing Required Parameter Key',
    })
  })
})
