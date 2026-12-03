import Fastify from 'fastify'
import { vi } from 'vitest'

type PgLikeRequestDb = {
  pool: {
    acquire: ReturnType<typeof vi.fn>
  }
  query: ReturnType<typeof vi.fn>
  beginTransaction: ReturnType<typeof vi.fn>
}

async function loadPluginModules() {
  vi.resetModules()

  const configModule = await import('../../config')
  configModule.getConfig({ reload: true })
  configModule.mergeConfig({
    isMultitenant: false,
    vectorS3Buckets: ['vector-shard'],
  })

  const [{ icebergRestCatalog }, { s3vector }, { SingleShard }] = await Promise.all([
    import('./iceberg'),
    import('./vector'),
    import('@internal/sharding'),
  ])

  return { icebergRestCatalog, s3vector, SingleShard }
}

function createRequestDb(): PgLikeRequestDb {
  return {
    pool: {
      acquire: vi.fn(() => {
        throw new Error('request-scoped plugins should not acquire a fixed pool executor')
      }),
    },
    query: vi.fn(),
    beginTransaction: vi.fn(),
  }
}

describe('request-scoped pg plugin executors', () => {
  afterEach(() => {
    vi.resetModules()
  })

  it('reuses the Iceberg sharder while binding each metastore to its request db', async () => {
    const { icebergRestCatalog, SingleShard } = await loadPluginModules()
    const requestDbs = [createRequestDb(), createRequestDb()]
    const seen: Array<{ sharding: unknown; metastore: unknown; db: unknown }> = []
    let index = 0
    const app = Fastify()

    app.decorateRequest('tenantId')
    app.decorateRequest('db')
    app.addHook('preHandler', async (req) => {
      req.tenantId = 'tenant-id'
      req.db = requestDbs[index++] as never
    })
    await app.register(icebergRestCatalog)
    app.get('/iceberg', async (req) => {
      const { sharding, metastore } = (
        req.icebergCatalog as unknown as {
          options: { sharding: unknown; metastore: { db: unknown } }
        }
      ).options

      seen.push({ sharding, metastore, db: metastore.db })
      return { ok: true }
    })

    try {
      const first = await app.inject('/iceberg')
      const second = await app.inject('/iceberg')

      expect(first.statusCode).toBe(200)
      expect(second.statusCode).toBe(200)
      expect(seen).toHaveLength(2)
      expect(seen[0].sharding).toBeInstanceOf(SingleShard)
      expect(seen[0].sharding).toBe(seen[1].sharding)
      expect(seen[0].metastore).not.toBe(seen[1].metastore)
      expect(seen[0].db).toBe(requestDbs[0])
      expect(seen[1].db).toBe(requestDbs[1])
      expect(requestDbs[0].pool.acquire).not.toHaveBeenCalled()
      expect(requestDbs[1].pool.acquire).not.toHaveBeenCalled()
    } finally {
      await app.close()
    }
  })

  it('passes req.db to the vector metadata store without acquiring a fixed pool executor', async () => {
    const { s3vector } = await loadPluginModules()
    const requestDb = createRequestDb()
    const app = Fastify()

    app.decorateRequest('tenantId')
    app.decorateRequest('db')
    app.addHook('preHandler', async (req) => {
      req.tenantId = 'tenant-id'
      req.db = requestDb as never
    })
    await app.register(s3vector)
    app.get('/vector', async (req) => {
      const metadataStore = (req.s3Vector as unknown as { db: unknown }).db

      return {
        usesRequestDb: (metadataStore as { db?: unknown }).db === requestDb,
        acquireCalls: requestDb.pool.acquire.mock.calls.length,
      }
    })

    try {
      const response = await app.inject('/vector')

      expect(response.statusCode).toBe(200)
      expect(response.json()).toEqual({
        usesRequestDb: true,
        acquireCalls: 0,
      })
    } finally {
      await app.close()
    }
  })
})
