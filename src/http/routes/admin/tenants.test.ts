import { decrypt, encrypt } from '@internal/auth'
import { vi } from 'vitest'

vi.mock('@internal/database/migrations', () => ({
  isDBMigrationName: () => true,
  lastLocalMigrationName: vi.fn(async () => 'initialmigration'),
  progressiveMigrations: { addTenant: vi.fn() },
  resetMigration: vi.fn(async () => {}),
  runMigrationsOnTenant: vi.fn(async () => {}),
  updateTenantMigrationsState: vi.fn(async () => {}),
}))

describe('admin tenants webhook configuration', () => {
  async function buildApp(adminReturnTenantSensitiveData = true) {
    vi.resetModules()
    const { getConfig, mergeConfig } = await import('../../../config')
    getConfig({ reload: true })
    mergeConfig({ adminApiKeys: 'test-admin-key', adminReturnTenantSensitiveData })

    const db = await import('@internal/database')
    const fastify = (await import('fastify')).default
    const { default: routes } = await import('./tenants')

    const app = fastify({
      ajv: { customOptions: { allowUnionTypes: true, keywords: ['finite'] } },
    })
    app.setErrorHandler((err, _req, reply) => {
      reply.code((err as { httpStatusCode?: number }).httpStatusCode ?? 500).send({
        error: err instanceof Error ? err.message : String(err),
      })
    })
    app.decorate('sharedStorageBackend', { get: () => ({}) } as never)
    app.register(routes, { prefix: '/tenants' })
    return { app, db }
  }

  afterEach(() => {
    vi.restoreAllMocks()
  })

  it(
    'lists and fetches tenant webhook fields while encrypting writes and validating URLs',
    async () => {
      const { app, db } = await buildApp(true)
      const row = {
      id: 't-1',
      anon_key: encrypt('anon'),
      database_url: encrypt('postgres://tenant'),
      jwt_secret: encrypt('jwt'),
      service_key: encrypt('service'),
      file_size_limit: 1000,
      jwks: null,
      webhook_url: 'https://example.com/hook',
      webhook_secret: encrypt('whsec_dGVzdA=='),
      webhook_buckets: ['uploads'],
      webhook_prefixes: ['a/'],
      webhook_events: ['v1.storage.object.created'],
    }
    vi.spyOn(db.TenantConfigStorePg.prototype, 'list').mockResolvedValue([row])
    vi.spyOn(db.TenantConfigStorePg.prototype, 'findById').mockResolvedValue(row)
    vi.spyOn(db, 'getTenantCapabilities').mockResolvedValue({
      list_V2: true,
      iceberg_catalog: false,
      object_versioning: false,
    })
    const trx = { commit: vi.fn(async () => {}), rollback: vi.fn(async () => {}) }
    vi.spyOn(db.multitenantPgExecutor, 'beginTransaction').mockResolvedValue(trx as never)
    vi.spyOn(
      db.jwksManager as unknown as { generateUrlSigningJwk: () => Promise<{ kid: string }> },
      'generateUrlSigningJwk'
    ).mockResolvedValue({ kid: 'k1' })
    const insertSpy = vi
      .spyOn(db.TenantConfigStorePg.prototype, 'insert')
      .mockResolvedValue(undefined as never)
    const updateSpy = vi
      .spyOn(db.TenantConfigStorePg.prototype, 'update')
      .mockResolvedValue(undefined as never)
    const upsertSpy = vi
      .spyOn(db.TenantConfigStorePg.prototype, 'upsert')
      .mockResolvedValue(undefined as never)

    const headers = { apikey: 'test-admin-key' }

    try {
      const listRes = await app.inject({ method: 'GET', url: '/tenants', headers })
      expect(listRes.statusCode).toBe(200)
      expect(JSON.parse(listRes.body)[0].webhook).toEqual({
        url: 'https://example.com/hook',
        secret: 'whsec_dGVzdA==',
        hasSecret: true,
        buckets: ['uploads'],
        prefixes: ['a/'],
        events: ['v1.storage.object.created'],
      })

      const getRes = await app.inject({ method: 'GET', url: '/tenants/t-1', headers })
      expect(getRes.statusCode).toBe(200)
      expect(JSON.parse(getRes.body).webhook.hasSecret).toBe(true)

      const postRes = await app.inject({
        method: 'POST',
        url: '/tenants/t-1',
        headers,
        payload: {
          anonKey: 'anon',
          databaseUrl: 'postgres://tenant',
          jwtSecret: 'jwt',
          serviceKey: 'service',
          webhook: {
            url: 'https://example.com/new',
            secret: 'plain-secret',
            buckets: ['b1'],
          },
        },
      })
      expect(postRes.statusCode).toBe(201)
      const inserted = insertSpy.mock.calls[0][0]
      expect(inserted.webhook_url).toBe('https://example.com/new')
      expect(decrypt(inserted.webhook_secret!)).toBe('plain-secret')

      const patchClearRes = await app.inject({
        method: 'PATCH',
        url: '/tenants/t-1',
        headers,
        payload: { webhook: null },
      })
      expect(patchClearRes.statusCode).toBe(204)
      expect(updateSpy).toHaveBeenCalledWith(
        't-1',
        expect.objectContaining({
          webhook_url: null,
          webhook_secret: null,
          webhook_buckets: null,
          webhook_prefixes: null,
          webhook_events: null,
        })
      )

      const badPutRes = await app.inject({
        method: 'PUT',
        url: '/tenants/t-1',
        headers,
        payload: {
          anonKey: 'anon',
          databaseUrl: 'postgres://tenant',
          jwtSecret: 'jwt',
          serviceKey: 'service',
          webhook: { url: 'ftp://bad.example.com/hook' },
        },
      })
      expect(badPutRes.statusCode).toBe(400)
      expect(upsertSpy).not.toHaveBeenCalled()

      const putRes = await app.inject({
        method: 'PUT',
        url: '/tenants/t-1',
        headers,
        payload: {
          anonKey: 'anon',
          databaseUrl: 'postgres://tenant',
          jwtSecret: 'jwt',
          serviceKey: 'service',
          webhook: { url: 'https://example.com/put', secret: null },
        },
      })
      expect(putRes.statusCode).toBe(204)
      expect(upsertSpy.mock.calls[0][0].webhook_url).toBe('https://example.com/put')
      expect(upsertSpy.mock.calls[0][0].webhook_secret).toBeNull()
    } finally {
      await app.close()
    }
  }
  )
})
