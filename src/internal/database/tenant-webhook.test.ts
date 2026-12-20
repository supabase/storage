import { encrypt } from '@internal/auth'
import { vi } from 'vitest'
import { getConfig, mergeConfig } from '../../config'
import { deleteTenantConfig, getTenantWebhook } from './tenant'
import { TenantConfigStorePg } from './tenant-store-pg'

describe('getTenantWebhook', () => {
  afterEach(() => {
    deleteTenantConfig('webhook-tenant')
    getConfig({ reload: true })
    vi.restoreAllMocks()
  })

  it('returns undefined when multitenancy is disabled', async () => {
    getConfig({ reload: true })
    mergeConfig({ isMultitenant: false })
    const spy = vi.spyOn(TenantConfigStorePg.prototype, 'findById')

    await expect(getTenantWebhook('webhook-tenant')).resolves.toBeUndefined()
    expect(spy).not.toHaveBeenCalled()
  })

  it('returns decrypted webhook config when configured and undefined when absent', async () => {
    getConfig({ reload: true })
    mergeConfig({ isMultitenant: true })

    vi.spyOn(TenantConfigStorePg.prototype, 'findById').mockResolvedValueOnce({
      id: 'webhook-tenant',
      anon_key: encrypt('anon'),
      database_url: encrypt('postgres://tenant'),
      jwt_secret: encrypt('jwt'),
      service_key: encrypt('service'),
      webhook_url: 'https://example.com/hook',
      webhook_secret: encrypt('whsec_c2VjcmV0'),
      webhook_buckets: ['uploads'],
      webhook_prefixes: ['public/'],
      webhook_events: ['v1.storage.object.created'],
    })

    await expect(getTenantWebhook('webhook-tenant')).resolves.toEqual({
      url: 'https://example.com/hook',
      secret: 'whsec_c2VjcmV0',
      buckets: ['uploads'],
      prefixes: ['public/'],
      events: ['v1.storage.object.created'],
    })

    deleteTenantConfig('webhook-tenant')
    vi.spyOn(TenantConfigStorePg.prototype, 'findById').mockResolvedValueOnce({
      id: 'webhook-tenant',
      anon_key: encrypt('anon'),
      database_url: encrypt('postgres://tenant'),
      jwt_secret: encrypt('jwt'),
      service_key: encrypt('service'),
      webhook_url: null,
      webhook_secret: null,
      webhook_buckets: null,
      webhook_prefixes: null,
      webhook_events: null,
    })

    await expect(getTenantWebhook('webhook-tenant')).resolves.toBeUndefined()
  })
})
