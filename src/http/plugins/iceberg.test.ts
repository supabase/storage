import Fastify from 'fastify'
import { vi } from 'vitest'

type RequestDb = {
  query: ReturnType<typeof vi.fn>
  beginTransaction: ReturnType<typeof vi.fn>
}

function createRequestDb(rows: unknown[] = []): RequestDb {
  return {
    query: vi.fn().mockResolvedValue({ rows }),
    beginTransaction: vi.fn(),
  }
}

async function loadIcebergPlugin(options: {
  isMultitenant: boolean
  icebergBucketDetectionMode?: 'BUCKET' | 'FULL_PATH'
  getTenantConfigMock?: ReturnType<typeof vi.fn>
  multitenantQueryMock?: ReturnType<typeof vi.fn>
}) {
  vi.resetModules()

  const getTenantConfigMock =
    options.getTenantConfigMock ??
    vi.fn().mockResolvedValue({
      features: {
        icebergCatalog: {
          maxTables: 11,
          maxNamespaces: 7,
          maxCatalogs: 3,
        },
      },
    })
  const multitenantQueryMock =
    options.multitenantQueryMock ?? vi.fn().mockResolvedValue({ rows: [] })

  vi.doMock('@internal/database', async (importOriginal) => {
    const actual = await importOriginal<typeof import('@internal/database')>()

    return {
      ...actual,
      getTenantConfig: getTenantConfigMock,
      multitenantPgExecutor: {
        query: multitenantQueryMock,
        beginTransaction: vi.fn(),
      },
    }
  })

  const configModule = await import('../../config')
  configModule.getConfig({ reload: true })
  configModule.mergeConfig({
    isMultitenant: options.isMultitenant,
    icebergBucketDetectionMode: options.icebergBucketDetectionMode ?? 'BUCKET',
    icebergMaxCatalogsCount: 2,
    icebergMaxNamespaceCount: 5,
    icebergMaxTableCount: 10,
    icebergWarehouse: 'warehouse-1',
    icebergCatalogUrl: 'http://127.0.0.1:8181/v1',
    icebergCatalogAuthType: 'token',
    icebergCatalogToken: 'token',
  })

  const [plugin, sharding, pgMetastore] = await Promise.all([
    import('./iceberg'),
    import('@internal/sharding'),
    import('@storage/protocols/iceberg/pg'),
  ])

  return {
    ...plugin,
    PgMetastore: pgMetastore.PgMetastore,
    PgShardStoreFactory: sharding.PgShardStoreFactory,
    ShardCatalog: sharding.ShardCatalog,
  }
}

describe('iceberg plugins', () => {
  afterEach(() => {
    vi.doUnmock('@internal/database')
    vi.resetModules()
  })

  describe('detectS3IcebergBucket', () => {
    it.each([false, true])(
      'skips metastore lookup and tenant config on non-iceberg S3 requests (multitenant=%s)',
      async (isMultitenant) => {
        const getTenantConfigMock = vi.fn()
        const multitenantQueryMock = vi.fn()
        const { detectS3IcebergBucket, PgMetastore } = await loadIcebergPlugin({
          isMultitenant,
          getTenantConfigMock,
          multitenantQueryMock,
        })
        const findTableSpy = vi.spyOn(PgMetastore.prototype, 'findTableByLocation')
        const requestDb = createRequestDb()
        const app = Fastify()

        app.decorateRequest('tenantId', 'tenant-a')
        app.decorateRequest('db')
        app.addHook('preHandler', (req, _reply, done) => {
          req.db = requestDb as never
          done()
        })
        await app.register(detectS3IcebergBucket)
        app.get('/', async (req) => ({
          isIcebergBucket: req.isIcebergBucket ?? false,
        }))
        app.get('/:Bucket/*', async (req) => ({
          isIcebergBucket: req.isIcebergBucket ?? false,
        }))

        try {
          const rootResponse = await app.inject('/')
          const standardResponse = await app.inject('/standard-bucket/path/to/object.txt')

          expect(rootResponse.statusCode).toBe(200)
          expect(rootResponse.json()).toEqual({ isIcebergBucket: false })
          expect(standardResponse.statusCode).toBe(200)
          expect(standardResponse.json()).toEqual({ isIcebergBucket: false })
          expect(findTableSpy).not.toHaveBeenCalled()
          expect(requestDb.query).not.toHaveBeenCalled()
          expect(multitenantQueryMock).not.toHaveBeenCalled()
          expect(getTenantConfigMock).not.toHaveBeenCalled()
        } finally {
          await app.close()
        }
      }
    )

    it('lazily creates PgMetastore from req.db in single-tenant mode when suffix matches', async () => {
      const getTenantConfigMock = vi.fn()
      const { detectS3IcebergBucket } = await loadIcebergPlugin({
        isMultitenant: false,
        icebergBucketDetectionMode: 'BUCKET',
        getTenantConfigMock,
      })
      const requestDb = createRequestDb([
        {
          id: 'table-1',
          name: 'events',
          namespace_id: 'ns-1',
          location: 's3://internal-warehouse-bucket/table-1',
        },
      ])
      const app = Fastify()

      app.decorateRequest('tenantId', 'tenant-a')
      app.decorateRequest('db')
      app.addHook('preHandler', (req, _reply, done) => {
        req.db = requestDb as never
        done()
      })
      await app.register(detectS3IcebergBucket)
      app.get('/:Bucket/*', async (req) => ({
        isIcebergBucket: req.isIcebergBucket,
        internalIcebergBucketName: req.internalIcebergBucketName,
        internalIcebergNamespaceId: req.internalIcebergNamespaceId,
      }))

      try {
        const response = await app.inject('/warehouse--table-s3/ns/table/data.parquet')

        expect(response.statusCode).toBe(200)
        expect(response.json()).toEqual({
          isIcebergBucket: true,
          internalIcebergBucketName: 'internal-warehouse-bucket',
          internalIcebergNamespaceId: 'ns-1',
        })
        expect(requestDb.query).toHaveBeenCalledOnce()
        expect(requestDb.query).toHaveBeenCalledWith(
          expect.objectContaining({
            values: ['s3://warehouse--table-s3'],
          })
        )
        expect(getTenantConfigMock).not.toHaveBeenCalled()
      } finally {
        await app.close()
      }
    })

    it('uses the multitenant PgMetastore without calling getTenantConfig when suffix matches', async () => {
      const getTenantConfigMock = vi.fn()
      const multitenantQueryMock = vi.fn().mockResolvedValue({
        rows: [
          {
            id: 'table-2',
            name: 'metrics',
            namespace_id: 'ns-2',
            location: 's3://shared-iceberg-bucket/prefix/table-2',
            tenant_id: 'tenant-a',
          },
        ],
      })
      const { detectS3IcebergBucket } = await loadIcebergPlugin({
        isMultitenant: true,
        icebergBucketDetectionMode: 'FULL_PATH',
        getTenantConfigMock,
        multitenantQueryMock,
      })
      const requestDb = createRequestDb()
      const app = Fastify()

      app.decorateRequest('tenantId', 'tenant-a')
      app.decorateRequest('db')
      app.addHook('preHandler', (req, _reply, done) => {
        req.db = requestDb as never
        done()
      })
      await app.register(detectS3IcebergBucket)
      app.get('/:Bucket/*', async (req) => ({
        isIcebergBucket: req.isIcebergBucket,
        internalIcebergBucketName: req.internalIcebergBucketName,
        internalIcebergNamespaceId: req.internalIcebergNamespaceId,
      }))

      try {
        const response = await app.inject('/warehouse--table-s3/ns-part/table-part/data.parquet')

        expect(response.statusCode).toBe(200)
        expect(response.json()).toEqual({
          isIcebergBucket: true,
          internalIcebergBucketName: 'shared-iceberg-bucket',
          internalIcebergNamespaceId: 'ns-2',
        })
        expect(multitenantQueryMock).toHaveBeenCalledOnce()
        expect(multitenantQueryMock).toHaveBeenCalledWith(
          expect.objectContaining({
            values: ['s3://warehouse--table-s3/ns-part/table-part', 'tenant-a'],
          })
        )
        expect(requestDb.query).not.toHaveBeenCalled()
        expect(getTenantConfigMock).not.toHaveBeenCalled()
      } finally {
        await app.close()
      }
    })

    it('leaves iceberg flags unset when table lookup fails or returns no row', async () => {
      const multitenantQueryMock = vi
        .fn()
        .mockResolvedValueOnce({ rows: [] })
        .mockRejectedValueOnce(new Error('db unavailable'))
      const { detectS3IcebergBucket } = await loadIcebergPlugin({
        isMultitenant: true,
        icebergBucketDetectionMode: 'BUCKET',
        multitenantQueryMock,
      })
      const app = Fastify()

      app.decorateRequest('tenantId', 'tenant-a')
      await app.register(detectS3IcebergBucket)
      app.get('/:Bucket/*', async (req) => ({
        isIcebergBucket: req.isIcebergBucket ?? false,
        internalIcebergBucketName: req.internalIcebergBucketName ?? null,
      }))

      try {
        const missingResponse = await app.inject('/missing--table-s3/data.parquet')
        const errorResponse = await app.inject('/broken--table-s3/data.parquet')

        expect(missingResponse.statusCode).toBe(200)
        expect(missingResponse.json()).toEqual({
          isIcebergBucket: false,
          internalIcebergBucketName: null,
        })
        expect(errorResponse.statusCode).toBe(200)
        expect(errorResponse.json()).toEqual({
          isIcebergBucket: false,
          internalIcebergBucketName: null,
        })
      } finally {
        await app.close()
      }
    })
  })

  describe('icebergRestCatalog', () => {
    it('reuses module-scoped ShardCatalog and PgMetastore across requests in multitenant mode', async () => {
      const getTenantConfigMock = vi.fn().mockResolvedValue({
        features: {
          icebergCatalog: {
            maxTables: 20,
            maxNamespaces: 8,
            maxCatalogs: 4,
          },
        },
      })
      const { icebergRestCatalog, PgMetastore, PgShardStoreFactory, ShardCatalog } =
        await loadIcebergPlugin({
          isMultitenant: true,
          getTenantConfigMock,
        })
      const app = Fastify()
      const seenOptions: Array<{ sharding: unknown; metastore: unknown }> = []

      app.decorateRequest('tenantId', 'tenant-a')
      await app.register(icebergRestCatalog)
      app.get('/catalog', async (req) => {
        const options = (
          req.icebergCatalog as unknown as {
            options: { sharding: unknown; metastore: unknown; limits: Record<string, number> }
          }
        ).options

        seenOptions.push({ sharding: options.sharding, metastore: options.metastore })
        return { limits: options.limits }
      })

      try {
        const first = await app.inject('/catalog')
        const second = await app.inject('/catalog')

        expect(first.statusCode).toBe(200)
        expect(second.statusCode).toBe(200)
        expect(first.json()).toEqual({
          limits: { maxCatalogsCount: 4, maxNamespaceCount: 8, maxTableCount: 20 },
        })
        expect(seenOptions).toHaveLength(2)
        expect(seenOptions[0].sharding).toBeInstanceOf(ShardCatalog)
        expect(seenOptions[0].sharding).toBe(seenOptions[1].sharding)
        expect(seenOptions[0].metastore).toBeInstanceOf(PgMetastore)
        expect(seenOptions[0].metastore).toBe(seenOptions[1].metastore)
        expect((seenOptions[0].sharding as { factory?: unknown }).factory).toBeInstanceOf(
          PgShardStoreFactory
        )
      } finally {
        await app.close()
      }
    })
  })
})
