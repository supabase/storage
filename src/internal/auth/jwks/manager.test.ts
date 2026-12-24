import * as crypto from 'node:crypto'
import { encrypt, generateES256JWK, generateHS512JWK } from '@internal/auth'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { JWK_KIND_STORAGE_URL_SIGNING, JWK_KIND_STORAGE_URL_STANDBY } from './constants'
import { deleteTenantJwksConfig, JWKSManager } from './manager'
import type { JWKSManagerStore, JWKStoreItem } from './store'

function createMockStore(rows: JWKStoreItem[]): JWKSManagerStore<unknown> {
  return {
    transaction: vi.fn(async (cb) => cb({})),
    insert: vi.fn(),
    swapStandbyActiveKey: vi.fn(),
    getById: vi.fn(),
    toggleActive: vi.fn(),
    listActive: vi.fn(async () => rows.filter((row) => row.active)),
    list: vi.fn(async () => rows),
    count: vi.fn(async () => rows.length),
    deleteInactive: vi.fn(async () => false),
    listTenantsWithoutKindPaginated: vi.fn(async () => []),
  }
}

function jwkRow(id: string, kind: string, jwk: object): JWKStoreItem {
  return { id, kind, content: encrypt(JSON.stringify(jwk)), active: true, createdAt: new Date() }
}

describe('JWKSManager urlSigningJwks filtering', () => {
  const tenantIds: string[] = []
  const otherRsa = () =>
    crypto.generateKeyPairSync('rsa', { modulusLength: 2048 }).publicKey.export({ format: 'jwk' })
  const otherEc = () =>
    crypto.generateKeyPairSync('ec', { namedCurve: 'P-256' }).publicKey.export({ format: 'jwk' })

  afterEach(() => {
    for (const id of tenantIds.splice(0)) {
      deleteTenantJwksConfig(id)
    }
  })

  it('includes only storage-url-signing-key and active storage-url-standby-key rows in urlSigningJwks while keeping all active keys in keys', async () => {
    const tenantId = `tenant-jwks-filter-${crypto.randomUUID()}`
    tenantIds.push(tenantId)

    const store = createMockStore([
      jwkRow(
        '11111111-1111-4111-8111-111111111111',
        JWK_KIND_STORAGE_URL_SIGNING,
        await generateES256JWK()
      ),
      jwkRow(
        '22222222-2222-4222-8222-222222222222',
        JWK_KIND_STORAGE_URL_STANDBY,
        await generateHS512JWK()
      ),
      jwkRow('33333333-3333-4333-8333-333333333333', 'custom-rsa', otherRsa()),
      jwkRow('44444444-4444-4444-8444-444444444444', 'custom-ec', otherEc()),
      jwkRow('55555555-5555-4555-8555-555555555555', 'custom-oct', await generateHS512JWK()),
    ])

    const manager = new JWKSManager(store)
    const config = await manager.getJwksTenantConfig(tenantId)
    const secondRead = await manager.getJwksTenantConfig(tenantId)

    expect(config.keys.map((k) => k.kid)).toEqual([
      '11111111-1111-4111-8111-111111111111',
      '22222222-2222-4222-8222-222222222222',
      '33333333-3333-4333-8333-333333333333',
      '44444444-4444-4444-8444-444444444444',
      '55555555-5555-4555-8555-555555555555',
    ])
    expect(config.urlSigningKey?.kid).toBe('11111111-1111-4111-8111-111111111111')
    expect(config.urlSigningJwks?.keys.map((k) => k.kid)).toEqual([
      '11111111-1111-4111-8111-111111111111',
      '22222222-2222-4222-8222-222222222222',
    ])
    expect(Object.isFrozen(config.urlSigningJwks)).toBe(true)
    expect(Object.isFrozen(config.urlSigningJwks?.keys)).toBe(true)
    expect(secondRead.urlSigningJwks).toBe(config.urlSigningJwks)
    expect(store.listActive).toHaveBeenCalledTimes(1)
  })

  it('returns an empty urlSigningJwks when a tenant has only non-URL-signing active keys', async () => {
    const tenantId = `tenant-empty-url-jwks-${crypto.randomUUID()}`
    tenantIds.push(tenantId)

    const store = createMockStore([
      jwkRow('66666666-6666-4666-8666-666666666666', 'custom-rsa', otherRsa()),
      jwkRow('77777777-7777-4777-8777-777777777777', 'custom-ec', otherEc()),
    ])

    const config = await new JWKSManager(store).getJwksTenantConfig(tenantId)

    expect(config.keys).toHaveLength(2)
    expect(config.urlSigningKey).toBeUndefined()
    expect(config.urlSigningJwks?.keys).toEqual([])
  })
})

describe('JWKSManager listing and deleting jwks', () => {
  const tenantIds: string[] = []

  afterEach(() => {
    for (const id of tenantIds.splice(0)) {
      deleteTenantJwksConfig(id)
    }
  })

  it('lists jwks with their createdAt and without the encrypted content', async () => {
    const createdAt = new Date('2026-01-02T03:04:05.000Z')
    const rows = [
      {
        ...jwkRow('11111111-1111-4111-8111-111111111111', 'custom-oct', await generateHS512JWK()),
        createdAt,
      },
      {
        ...jwkRow('22222222-2222-4222-8222-222222222222', 'custom-ec', await generateES256JWK()),
        active: false,
        createdAt,
      },
    ]

    const result = await new JWKSManager(createMockStore(rows)).listJwks('tenant')

    expect(result).toEqual([
      {
        kid: '11111111-1111-4111-8111-111111111111',
        kind: 'custom-oct',
        type: 'oct',
        active: true,
        createdAt,
      },
      {
        kid: '22222222-2222-4222-8222-222222222222',
        kind: 'custom-ec',
        type: 'EC',
        active: false,
        createdAt,
      },
    ])
  })

  it.each([true, false])(
    'deleteJwk returns the store result (%s) and only invalidates the cached config when a row was deleted',
    async (deleted) => {
      const tenantId = `tenant-delete-jwk-${crypto.randomUUID()}`
      tenantIds.push(tenantId)

      const store = createMockStore([
        jwkRow('11111111-1111-4111-8111-111111111111', 'custom-oct', await generateHS512JWK()),
      ])
      vi.mocked(store.deleteInactive).mockResolvedValue(deleted)
      const manager = new JWKSManager(store)

      await manager.getJwksTenantConfig(tenantId)
      expect(store.listActive).toHaveBeenCalledTimes(1)

      await expect(manager.deleteJwk(tenantId, 'kid')).resolves.toBe(deleted)
      expect(store.deleteInactive).toHaveBeenCalledWith(tenantId, 'kid')

      await manager.getJwksTenantConfig(tenantId)
      expect(store.listActive).toHaveBeenCalledTimes(deleted ? 2 : 1)
    }
  )
})

describe('JWKSManager enforces a maximum number of jwks per tenant', () => {
  it('addJwk rejects once the tenant already has 10 jwks, regardless of kind or active state', async () => {
    const store = createMockStore([])
    vi.mocked(store.count).mockResolvedValue(10)
    const manager = new JWKSManager(store)

    await expect(manager.addJwk('tenant', { kty: 'oct', k: 'abc' }, 'custom-kind')).rejects.toThrow(
      'You have reached the maximum number of jwks allowed'
    )
    expect(store.insert).not.toHaveBeenCalled()
  })

  it('addJwk succeeds when the tenant has fewer than 10 jwks', async () => {
    const store = createMockStore([])
    vi.mocked(store.count).mockResolvedValue(9)
    vi.mocked(store.insert).mockResolvedValue('new-kid')
    const manager = new JWKSManager(store)

    await expect(
      manager.addJwk('tenant', { kty: 'oct', k: 'abc' }, 'custom-kind')
    ).resolves.toEqual({ kid: 'new-kid' })
    expect(store.insert).toHaveBeenCalledTimes(1)
  })

  it('generateUrlSigningStandbyJwk rejects once the tenant already has 10 jwks', async () => {
    const store = createMockStore([])
    vi.mocked(store.count).mockResolvedValue(10)
    const manager = new JWKSManager(store)

    await expect(manager.generateUrlSigningStandbyJwk('tenant', 'HS512')).rejects.toThrow(
      'You have reached the maximum number of jwks allowed'
    )
    expect(store.insert).not.toHaveBeenCalled()
  })

  it('rollUrlSigningJwk is exempt from the limit, since it never deletes the demoted key', async () => {
    const store = createMockStore([])
    vi.mocked(store.count).mockResolvedValue(10)
    vi.mocked(store.insert).mockResolvedValue('new-kid')
    vi.mocked(store.swapStandbyActiveKey).mockResolvedValue({
      swapped: true,
      demotedId: 'old-kid',
    })
    vi.mocked(store.toggleActive).mockResolvedValue(true)
    const manager = new JWKSManager(store)

    await expect(manager.rollUrlSigningJwk('tenant', 'HS512')).resolves.toEqual({
      oldKid: 'old-kid',
      newKid: 'new-kid',
    })
    expect(store.insert).toHaveBeenCalledTimes(1)
    expect(store.count).not.toHaveBeenCalled()
  })
})
