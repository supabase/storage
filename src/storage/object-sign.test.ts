import { SIGNED_URL_SCOPE_DOWNLOAD, verifyJWT } from '@internal/auth'
import * as database from '@internal/database'
import { vi } from 'vitest'
import { StorageBackendAdapter } from './backend'
import { Database } from './database'
import { StorageObjectLocator } from './locator'
import { ObjectStorage } from './object'

const secret = 'test-only-batch-signing-secret'

function createStorage() {
  vi.spyOn(database, 'getJwtSecret').mockResolvedValue({
    secret,
    urlSigningKey: secret,
    jwks: { keys: [] },
  })
  const storage = new ObjectStorage(
    {} as StorageBackendAdapter,
    { tenantId: 'tenant-id' } as Database,
    {} as StorageObjectLocator,
    'avatars'
  )
  vi.spyOn(storage, 'findObjects').mockResolvedValue([{ name: 'cat.png' }] as never)
  return storage
}

describe('ObjectStorage.signObjectUrls', () => {
  it('seals transformations into download-scoped tokens while preserving missing-file errors', async () => {
    const storage = createStorage()
    const results = await storage.signObjectUrls(['cat.png', 'missing.png'], 60, {
      transformations: 'width:100,height:200,resize:contain',
      format: 'origin',
    })
    expect(results[0].signedURL).toMatch(/^\/render\/image\/sign\/avatars\/cat.png\?token=/)
    const token = results[0].signedURL!.split('?token=')[1]
    const payload = await verifyJWT(token, secret)
    expect(payload).toMatchObject({
      url: 'avatars/cat.png',
      scope: SIGNED_URL_SCOPE_DOWNLOAD,
      transformations: 'width:100,height:200,resize:contain',
      format: 'origin',
    })
    expect(payload.exp! - payload.iat!).toBe(60)
    expect(results[1]).toEqual({
      path: 'missing.png',
      signedURL: null,
      error: 'Either the object does not exist or you do not have access to it',
    })
  })

  it.each([undefined, { transformations: '', format: '' }])(
    'preserves ordinary URLs without transformations (%j)',
    async (options) => {
      const results = await createStorage().signObjectUrls(['cat.png'], 60, options)
      expect(results[0].signedURL).toMatch(/^\/object\/sign\/avatars\/cat.png\?token=/)
      const payload = await verifyJWT(results[0].signedURL!.split('?token=')[1], secret)
      expect(payload).not.toHaveProperty('transformations')
      expect(payload).not.toHaveProperty('format')
    }
  )
})
