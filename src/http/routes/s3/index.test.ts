import { GetBucketLocationCommand, GetObjectAttributesCommand, S3Client } from '@aws-sdk/client-s3'
import { ErrorCode } from '@internal/errors'
import fastifyPlugin from 'fastify-plugin'
import { vi } from 'vitest'

describe('S3 routes', () => {
  afterEach(() => {
    vi.doUnmock('../../../config')
    vi.doUnmock('@internal/database')
    vi.doUnmock('../../plugins')
    vi.resetModules()
  })

  it('returns an S3 XML 403 before downstream hooks when the tenant feature is disabled', async () => {
    const { app, downstreamHookMock, tenantHasFeatureMock } = await buildApp(false)

    try {
      const response = await app.inject({
        method: 'PUT',
        url: '/s3/videos/sbio-test.txt',
        headers: {
          'content-type': 'text/plain',
        },
        payload: 'test',
      })

      expect(response.statusCode).toBe(403)
      expect(response.headers['content-type']).toContain('application/xml')
      expect(response.payload).toBe(
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>' +
          '<Error>' +
          '<Resource>videos/sbio-test.txt</Resource>' +
          `<Code>${ErrorCode.FeatureNotEnabled}</Code>` +
          '<Message>feature not enabled for this tenant</Message>' +
          '</Error>'
      )
      expect(tenantHasFeatureMock).toHaveBeenCalledWith('tenant-a', 's3Protocol')
      expect(downstreamHookMock).not.toHaveBeenCalled()
    } finally {
      await app.close()
    }
  })

  it('continues to downstream S3 hooks when the tenant feature is enabled', async () => {
    const { app, downstreamHookMock, icebergRestCatalogMock, tenantHasFeatureMock } =
      await buildApp(true)

    try {
      const response = await app.inject({
        method: 'PUT',
        url: '/s3/videos/sbio-test.txt',
        headers: {
          'content-type': 'text/plain',
        },
        payload: 'test',
      })

      expect(response.statusCode).toBe(204)
      expect(tenantHasFeatureMock).toHaveBeenCalledWith('tenant-a', 's3Protocol')
      expect(downstreamHookMock).toHaveBeenCalledOnce()
      expect(icebergRestCatalogMock).not.toHaveBeenCalled()
    } finally {
      await app.close()
    }
  })

  it('returns an S3 XML error when a route rejects multipart form data', async () => {
    const { app } = await buildApp(true, { runHandler: true })

    try {
      const response = await app.inject({
        method: 'PUT',
        url: '/s3/videos/test.txt',
        headers: {
          'content-type': 'multipart/form-data; boundary=test-boundary',
        },
        payload: '--test-boundary--\r\n',
      })

      expect(response.statusCode).toBe(400)
      expect(response.headers['content-type']).toContain('application/xml')
      expect(response.payload).toBe(
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>' +
          '<Error>' +
          '<Resource>videos/test.txt</Resource>' +
          `<Code>${ErrorCode.InvalidRequest}</Code>` +
          '<Message>Multipart form data not supported</Message>' +
          '</Error>'
      )
    } finally {
      await app.close()
    }
  })

  it.each([
    { region: 'us-east-1', location: undefined },
    { region: 'us-west-2', location: 'us-west-2' },
  ])('returns the S3 location constraint for $region', async ({ region, location }) => {
    const { app } = await buildApp(true, {
      runHandler: true,
      storage: { findBucket: vi.fn().mockResolvedValue({ id: 'bucket' }) },
      storageS3Region: region,
    })
    const endpoint = await app.listen({ port: 0, host: '127.0.0.1' })
    const client = new S3Client({
      endpoint: `${endpoint}/s3`,
      forcePathStyle: true,
      region,
      credentials: { accessKeyId: 'key', secretAccessKey: 'secret' },
    })
    try {
      const result = await client.send(new GetBucketLocationCommand({ Bucket: 'bucket' }))
      expect(result.LocationConstraint).toBe(location)
    } finally {
      client.destroy()
      await app.close()
    }
  })

  it('routes SDK GetObjectAttributes requests and returns parseable XML', async () => {
    const findObject = vi.fn().mockResolvedValue({
      metadata: { size: 42, eTag: '"etag"' },
      updated_at: '2026-01-01T00:00:00Z',
      is_versioned: true,
      version: 'version-1',
    })
    const { app } = await buildApp(true, {
      signedHeaders: ['host', 'x-amz-object-attributes'],
      storage: { from: () => ({ findObject }) },
    })
    const endpoint = await app.listen({ port: 0, host: '127.0.0.1' })
    const client = new S3Client({
      endpoint: `${endpoint}/s3`,
      forcePathStyle: true,
      region: 'us-east-1',
      credentials: { accessKeyId: 'key', secretAccessKey: 'secret' },
    })
    try {
      const result = await client.send(
        new GetObjectAttributesCommand({
          Bucket: 'bucket',
          Key: 'object',
          ObjectAttributes: ['ObjectSize', 'ETag'],
        })
      )
      expect(result.ObjectSize).toBe(42)
      expect(result.ETag).toBe('etag')
      expect(result.VersionId).toBe('version-1')
      expect(result.LastModified).toEqual(new Date('2026-01-01T00:00:00Z'))
      expect(findObject).toHaveBeenCalledOnce()
    } finally {
      client.destroy()
      await app.close()
    }
  })

  it.each([
    ['StorageClass, ObjectSize ,ETag', 200],
    ['ObjectSize,bogus', 400],
    ['', 400],
  ])('parses attributes header %j with status %i', async (header, status) => {
    const findObject = vi.fn().mockResolvedValue({
      metadata: { size: 42, eTag: '"etag"' },
      updated_at: '2026-01-01T00:00:00Z',
    })
    const { app } = await buildApp(true, {
      signedHeaders: ['host', 'x-amz-object-attributes'],
      storage: { from: () => ({ findObject }) },
    })
    try {
      const response = await app.inject({
        method: 'GET',
        url: '/s3/bucket/object?attributes',
        headers: { 'x-amz-object-attributes': header },
      })
      expect(response.statusCode).toBe(status)
      if (status === 400) expect(response.payload).toContain('<Code>InvalidArgument</Code>')
    } finally {
      await app.close()
    }
  })

  it('rejects an unsigned attributes header before reading object metadata', async () => {
    const findObject = vi.fn()
    const { app } = await buildApp(true, {
      signedHeaders: ['host'],
      storage: { from: () => ({ findObject }) },
    })
    try {
      const response = await app.inject({
        method: 'GET',
        url: '/s3/bucket/object?attributes',
        headers: { 'x-amz-object-attributes': 'ObjectSize' },
      })
      expect(response.statusCode).toBe(403)
      expect(response.payload).toContain('<Code>AccessDenied</Code>')
      expect(findObject).not.toHaveBeenCalled()
    } finally {
      await app.close()
    }
  })

  describe('POST success_action_status', () => {
    async function injectPostUpload(fields: Record<string, string>) {
      const { app } = await buildApp(true, {
        runHandler: true,
        isMultitenant: false,
        parseMultipart: true,
        storage: {
          asSuperUser: () => ({
            findBucket: vi.fn().mockResolvedValue({ id: 'bucket', file_size_limit: 1024 }),
          }),
        },
      })
      const { S3ProtocolHandler } = await import('@storage/protocols/s3/s3-handler')
      vi.spyOn(S3ProtocolHandler.prototype, 'putObject').mockImplementation(async ({ Body }) => {
        for await (const _chunk of Body as AsyncIterable<unknown>) {
          // drain upload stream
        }
        return { headers: { etag: '"test-etag"' } }
      })

      try {
        const form = new FormData()
        for (const [name, value] of Object.entries(fields)) {
          form.set(name, value)
        }
        form.set('file', new Blob(['payload']), 'test.jpg')
        const request = new Request('http://localhost/s3/bucket', { method: 'POST', body: form })

        return await app.inject({
          method: 'POST',
          url: '/s3/bucket',
          headers: { 'content-type': request.headers.get('content-type')! },
          payload: Buffer.from(await request.arrayBuffer()),
        })
      } finally {
        await app.close()
      }
    }

    it.each([
      { label: 'omitted', status: undefined, expected: 204 },
      { label: '200', status: '200', expected: 200 },
      { label: '204', status: '204', expected: 204 },
      { label: '202', status: '202', expected: 204 },
      { label: 'empty', status: '', expected: 204 },
      { label: 'padded 201', status: ' 201 ', expected: 204 },
    ])('returns empty $expected response when $label', async ({ status, expected }) => {
      const fields: Record<string, string> = { key: 'folder/test.jpg' }
      if (status !== undefined) {
        fields.success_action_status = status
      }

      const response = await injectPostUpload(fields)

      expect(response.statusCode).toBe(expected)
      expect(response.headers.etag).toBe('"test-etag"')
      expect(response.headers['content-type']).toBeUndefined()
      expect(response.payload).toBe('')
    })

    it.each(['success_action_status', 'Success_Action_Status'])(
      'returns XML PostResponse for %s=201',
      async (fieldName) => {
        const response = await injectPostUpload({
          key: 'folder/a & b.jpg',
          [fieldName]: '201',
        })

        expect(response.statusCode).toBe(201)
        expect(response.headers['content-type']).toContain('application/xml')
        expect(response.headers.etag).toBe('"test-etag"')
        expect(response.payload).toBe(
          '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>' +
            '<PostResponse xmlns="http://s3.amazonaws.com/doc/2006-03-01/">' +
            '<Location>bucket/folder/a &amp; b.jpg</Location>' +
            '<Bucket>bucket</Bucket>' +
            '<Key>folder/a &amp; b.jpg</Key>' +
            '<ETag>"test-etag"</ETag>' +
            '</PostResponse>'
        )
      }
    )
  })
})

async function buildApp(
  hasFeature: boolean,
  options: {
    runHandler?: boolean
    isMultitenant?: boolean
    parseMultipart?: boolean
    signedHeaders?: string[]
    isPresignedAuth?: boolean
    storage?: unknown
    storageS3Region?: string
  } = {}
) {
  const tenantHasFeatureMock = vi.fn().mockResolvedValue(hasFeature)
  const downstreamHookMock = vi.fn()
  const noopPlugin = async () => {}
  const downstreamPlugin = fastifyPlugin(async (fastify) => {
    fastify.addHook('onRequest', async (request, reply) => {
      downstreamHookMock()
      // Stands in for the real signatureV4 plugin's request decorations.
      if (options.isPresignedAuth !== undefined) {
        request.isPresignedAuth = options.isPresignedAuth
      }
      if (options.signedHeaders) {
        request.signedHeaders = new Set(options.signedHeaders)
        return
      }
      if (!options.runHandler) {
        return reply.status(204).send()
      }
    })
    if (options.parseMultipart) {
      fastify.addHook('preHandler', async (request) => {
        if (request.isMultipart()) {
          const data = await request.file()
          if (data?.fields) {
            data.fields = { ...data.fields }
          }
          request.multiPartFileStream = data
        }
      })
    }
  })

  vi.doMock('../../../config', async (importOriginal) => {
    const actual = await importOriginal<typeof import('../../../config')>()

    return {
      ...actual,
      getConfig: (configOptions?: Parameters<typeof actual.getConfig>[0]) => ({
        ...actual.getConfig(configOptions),
        isMultitenant: options.isMultitenant ?? true,
        s3ProtocolEnabled: true,
        ...(options.storageS3Region !== undefined && { storageS3Region: options.storageS3Region }),
      }),
    }
  })
  vi.doMock('@internal/database', async (importOriginal) => {
    const actual = await importOriginal<typeof import('@internal/database')>()

    return {
      ...actual,
      tenantHasFeature: tenantHasFeatureMock,
    }
  })
  const icebergRestCatalogMock = vi.fn(noopPlugin)

  vi.doMock('../../plugins', async () => {
    const [{ requireTenantFeature }, { xmlParser }] = await Promise.all([
      import('../../plugins/tenant-feature'),
      import('../../plugins/xml'),
    ])

    return {
      db: noopPlugin,
      detectS3IcebergBucket: noopPlugin,
      enforceJwtRole: noopPlugin,
      icebergRestCatalog: icebergRestCatalogMock,
      requireTenantFeature,
      signatureV4: downstreamPlugin,
      storage: noopPlugin,
      xmlParser,
    }
  })

  const { default: fastify } = await import('fastify')
  const { default: routes } = await import('./index')
  const app = fastify()

  app.addHook('onRequest', (request, _reply, done) => {
    request.tenantId = 'tenant-a'
    if (options.storage) request.storage = options.storage as typeof request.storage
    if (options.parseMultipart) {
      request.signals = {
        body: new AbortController(),
        response: new AbortController(),
      } as typeof request.signals
    }
    done()
  })
  await app.register(routes, { prefix: '/s3' })
  await app.ready()

  return { app, downstreamHookMock, icebergRestCatalogMock, tenantHasFeatureMock }
}

describe('S3 signed-header route-selector gate', () => {
  afterEach(() => {
    vi.doUnmock('../../../config')
    vi.doUnmock('@internal/database')
    vi.doUnmock('../../plugins')
    vi.resetModules()
  })

  it('rejects an unsigned x-amz-copy-source header with 403 AccessDenied before matching any route', async () => {
    const { app } = await buildApp(true, { signedHeaders: ['host'] })

    try {
      const response = await app.inject({
        method: 'PUT',
        url: '/s3/videos/sbio-test.txt',
        headers: {
          'x-amz-copy-source': '/other-bucket/secret-key',
        },
      })

      expect(response.statusCode).toBe(403)
      expect(response.payload).toContain('<Code>AccessDenied</Code>')
      expect(response.payload).toContain('x-amz-copy-source')
    } finally {
      await app.close()
    }
  })

  it('does not reject when x-amz-copy-source is included in SignedHeaders', async () => {
    const { app } = await buildApp(true, { signedHeaders: ['host', 'x-amz-copy-source'] })
    const { S3ProtocolHandler } = await import('@storage/protocols/s3/s3-handler')
    const copyObject = vi.spyOn(S3ProtocolHandler.prototype, 'copyObject').mockResolvedValue({
      responseBody: { CopyObjectResult: { ETag: 'test-etag', LastModified: undefined } },
    })

    try {
      const response = await app.inject({
        method: 'PUT',
        url: '/s3/videos/sbio-test.txt',
        headers: {
          'x-amz-copy-source': '/other-bucket/secret-key',
        },
      })

      expect(copyObject).toHaveBeenCalledOnce()
      expect(response.statusCode).toBe(200)
    } finally {
      await app.close()
    }
  })

  it('rejects an unsigned x-amz-copy-source on UploadPartCopy the same way', async () => {
    const { app } = await buildApp(true, { signedHeaders: ['host'] })

    try {
      const response = await app.inject({
        method: 'PUT',
        url: '/s3/videos/sbio-test.txt?partNumber=1&uploadId=upload-id',
        headers: {
          'x-amz-copy-source': '/other-bucket/secret-key',
        },
      })

      expect(response.statusCode).toBe(403)
      expect(response.payload).toContain('<Code>AccessDenied</Code>')
    } finally {
      await app.close()
    }
  })

  it.each([
    ['CopyObject', ''],
    ['UploadPartCopy', '?partNumber=1&uploadId=upload-id'],
  ])('%s reads a signed copy date header that is re-encoded on the wire', async (name, query) => {
    const modified = 'x-amz-copy-source-if-modified-since'
    const unmodified = 'x-amz-copy-source-if-unmodified-since'
    const { app } = await buildApp(true, {
      signedHeaders: ['host', 'x-amz-copy-source', modified, unmodified],
    })
    const { S3ProtocolHandler } = await import('@storage/protocols/s3/s3-handler')
    const result = { ETag: 'test-etag', LastModified: undefined }
    const copy =
      name === 'CopyObject'
        ? vi.spyOn(S3ProtocolHandler.prototype, 'copyObject').mockResolvedValue({
            responseBody: { CopyObjectResult: result },
          })
        : vi.spyOn(S3ProtocolHandler.prototype, 'uploadPartCopy').mockResolvedValue({
            responseBody: { CopyPartResult: result },
          })

    try {
      // SigV4 signs the joined lines with runs of whitespace collapsed, so the signature
      // of the plain dates still verifies for both encodings.
      const response = await app.inject({
        method: 'PUT',
        url: `/s3/videos/dest.txt${query}`,
        headers: {
          'x-amz-copy-source': '/other-bucket/source-key',
          [modified]: ['Sat', '05 Nov 1994 08:49:37 GMT'],
          [unmodified]: 'Sun,  06 Nov 1994\t08:49:37 GMT',
        },
      })

      expect(response.statusCode).toBe(200)
      expect(copy).toHaveBeenCalledOnce()
      expect(copy.mock.calls[0][0]).toMatchObject({
        CopySourceIfModifiedSince: new Date('1994-11-05T08:49:37Z'),
        CopySourceIfUnmodifiedSince: new Date('1994-11-06T08:49:37Z'),
      })
    } finally {
      await app.close()
    }
  })
})

describe('hoistPresignedHeaders only trusts an actual presigned-query signature', () => {
  afterEach(() => {
    vi.resetModules()
  })

  it('does not hoist x-amz-* query params when the request is header-signed', async () => {
    const { hoistPresignedHeaders } = await import('./index')

    const req = {
      query: { 'X-Amz-Signature': 'forged', 'x-amz-meta-injected': 'attacker-controlled' },
      headers: {},
      isPresignedAuth: false,
      signedHeaders: new Set(['host']),
    } as unknown as Parameters<typeof hoistPresignedHeaders>[0]

    hoistPresignedHeaders(req)

    expect(req.headers['x-amz-meta-injected']).toBeUndefined()
    expect(req.signedHeaders?.has('x-amz-meta-injected')).toBe(false)
  })

  it('hoists x-amz-* query params into headers and SignedHeaders for an actual presigned-query request', async () => {
    const { hoistPresignedHeaders } = await import('./index')

    const req = {
      query: { 'X-Amz-Signature': 'real', 'x-amz-meta-injected': 'legitimate' },
      headers: {},
      isPresignedAuth: true,
      signedHeaders: new Set(['host']),
    } as unknown as Parameters<typeof hoistPresignedHeaders>[0]

    hoistPresignedHeaders(req)

    expect(req.headers['x-amz-meta-injected']).toBe('legitimate')
    expect(req.signedHeaders?.has('x-amz-meta-injected')).toBe(true)
  })

  it('rejects duplicate x-amz-* query params with different casing', async () => {
    const { hoistPresignedHeaders } = await import('./index')

    const req = {
      query: {
        'X-Amz-Signature': 'real',
        'x-amz-copy-source-if-unmodified-since': 'Sun, 06 Nov 1994 08:49:37 GMT',
        'X-Amz-Copy-Source-If-Unmodified-Since': 'Mon, 07 Nov 1994 08:49:37 GMT',
      },
      headers: {},
      isPresignedAuth: true,
      signedHeaders: new Set(['host']),
    } as unknown as Parameters<typeof hoistPresignedHeaders>[0]

    expect(() => hoistPresignedHeaders(req)).toThrow(/single string value/)
  })

  it.each([
    ['CopyObject', ''],
    ['UploadPartCopy', '&partNumber=1&uploadId=upload-id'],
  ])('%s parses signed copy dates even with duplicate unsigned headers', async (name, suffix) => {
    const { app } = await buildApp(true, { isPresignedAuth: true, signedHeaders: ['host'] })
    const { S3ProtocolHandler } = await import('@storage/protocols/s3/s3-handler')
    const result = { ETag: 'test-etag', LastModified: undefined }
    const spy =
      name === 'CopyObject'
        ? vi.spyOn(S3ProtocolHandler.prototype, 'copyObject').mockResolvedValue({
            responseBody: { CopyObjectResult: result },
          })
        : vi.spyOn(S3ProtocolHandler.prototype, 'uploadPartCopy').mockResolvedValue({
            responseBody: { CopyPartResult: result },
          })

    const modified = 'x-amz-copy-source-if-modified-since'
    const unmodified = 'x-amz-copy-source-if-unmodified-since'
    const query = new URLSearchParams({
      'X-Amz-Signature': 'real',
      'x-amz-copy-source': '/other-bucket/source-key',
      [modified]: 'Sat, 05 Nov 1994 08:49:37 GMT',
      [unmodified]: 'Sun, 06 Nov 1994 08:49:37 GMT',
    })
    try {
      const response = await app.inject({
        method: 'PUT',
        url: `/s3/videos/dest.txt?${query}${suffix}`,
        headers: {
          [unmodified]: ['Mon, 01 Jan 2024 00:00:00 GMT', 'Tue, 02 Jan 2024 00:00:00 GMT'],
        },
      })
      expect(response.statusCode).toBe(200)
      expect(spy).toHaveBeenCalledOnce()
      expect(spy.mock.calls[0][0]).toMatchObject({
        CopySourceIfModifiedSince: new Date('1994-11-05T08:49:37Z'),
        CopySourceIfUnmodifiedSince: new Date('1994-11-06T08:49:37Z'),
      })

      query.set(modified, '2026-01-01')
      query.set(unmodified, '0')
      const invalid = await app.inject({
        method: 'PUT',
        url: `/s3/videos/dest.txt?${query}${suffix}`,
      })
      expect(invalid.statusCode).toBe(200)
      expect(spy.mock.calls[1][0]).toMatchObject({
        CopySourceIfModifiedSince: undefined,
        CopySourceIfUnmodifiedSince: undefined,
      })
    } finally {
      spy.mockRestore()
      await app.close()
    }
  })

  it('does nothing when there is no X-Amz-Signature query param, presigned or not', async () => {
    const { hoistPresignedHeaders } = await import('./index')

    const req = {
      query: { 'x-amz-meta-injected': 'legitimate' },
      headers: {},
      isPresignedAuth: true,
      signedHeaders: new Set(['host']),
    } as unknown as Parameters<typeof hoistPresignedHeaders>[0]

    hoistPresignedHeaders(req)

    expect(req.headers['x-amz-meta-injected']).toBeUndefined()
    expect(req.signedHeaders?.has('x-amz-meta-injected')).toBe(false)
  })
})
