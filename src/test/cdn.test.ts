import { randomUUID } from 'node:crypto'
import { CdnCacheManager } from '@storage/cdn/cdn-cache-manager'
import { FastifyInstance } from 'fastify'
import { SignJWT } from 'jose'
import { getConfig, mergeConfig } from '../config'

getConfig()
mergeConfig({
  cdnPurgeEndpointURL: 'http://localhost/stub/cache',
  cdnPurgeEndpointKey: 'test-key',
})

const { serviceKeyAsync, anonKeyAsync, tenantId, jwtSecret } = getConfig()

describe('CDN Cache Manager', () => {
  let appInstance: FastifyInstance
  const bucketName = `cdn-cache-manager-test-${randomUUID()}`

  beforeAll(async () => {
    const buildApp = (await import('../app')).default
    appInstance = buildApp()
  })

  afterAll(async () => {
    await appInstance.close()
    getConfig({ reload: true })
  })

  it('will not allowing calling the purge endpoint without service_key', async () => {
    // cannot call with anon key
    const responseAnon = await appInstance.inject({
      method: 'DELETE',
      url: `/cdn/${bucketName}/test-anon.txt§`,
      headers: {
        authorization: `Bearer ${await anonKeyAsync}`,
      },
    })

    expect(responseAnon.statusCode).toBe(403)

    // Cannot call with authenticated token
    const authenticatedJwt = await new SignJWT({ role: 'authenticated', sub: 'user-id' })
      .setIssuedAt()
      .setProtectedHeader({ alg: 'HS256' })
      .sign(new TextEncoder().encode(jwtSecret))

    const responseAuthenticated = await appInstance.inject({
      method: 'DELETE',
      url: `/cdn/${bucketName}/test-anon.txt§`,
      headers: {
        authorization: `Bearer ${authenticatedJwt}`,
      },
    })

    expect(responseAuthenticated.statusCode).toBe(403)
  })

  it('will allow purging an object when using service_key', async () => {
    const objectName = `purge-file-${randomUUID()}.txt`
    const purgeSpy = vi.spyOn(CdnCacheManager.prototype, 'purge').mockResolvedValue(undefined)

    const response = await appInstance.inject({
      method: 'DELETE',
      url: `/cdn/${bucketName}/${objectName}`,
      headers: {
        authorization: `Bearer ${await serviceKeyAsync}`,
      },
    })

    expect(response.statusCode).toBe(200)

    const body = await response.json()
    expect(body).toEqual({ message: 'success' })
    expect(purgeSpy).toHaveBeenCalledWith({
      type: 'object',
      tenant: tenantId,
      bucket: bucketName,
      objectName,
    })
  })

  it('will purge object transformations when transformations query param is true', async () => {
    const objectName = `purge-file-transforms-${randomUUID()}.txt`
    const purgeSpy = vi.spyOn(CdnCacheManager.prototype, 'purge').mockResolvedValue(undefined)

    const response = await appInstance.inject({
      method: 'DELETE',
      url: `/cdn/${bucketName}/${objectName}?transformations=true`,
      headers: {
        authorization: `Bearer ${await serviceKeyAsync}`,
      },
    })

    expect(response.statusCode).toBe(200)

    const body = await response.json()
    expect(body).toEqual({ message: 'success' })
    expect(purgeSpy).toHaveBeenCalledWith({
      type: 'object-transforms',
      tenant: tenantId,
      bucket: bucketName,
      objectName,
    })
  })

  it('will purge entire bucket when using bucket endpoint', async () => {
    const purgeSpy = vi.spyOn(CdnCacheManager.prototype, 'purge').mockResolvedValue(undefined)

    const response = await appInstance.inject({
      method: 'DELETE',
      url: `/cdn/${bucketName}`,
      headers: {
        authorization: `Bearer ${await serviceKeyAsync}`,
      },
    })

    expect(response.statusCode).toBe(200)

    const body = await response.json()
    expect(body).toEqual({ message: 'success' })
    expect(purgeSpy).toHaveBeenCalledWith({
      type: 'bucket',
      tenant: tenantId,
      bucket: bucketName,
    })
  })

  it('will hit object purge with trailing slash, and handle as bad request', async () => {
    const purgeSpy = vi.spyOn(CdnCacheManager.prototype, 'purge').mockResolvedValue(undefined)

    const response = await appInstance.inject({
      method: 'DELETE',
      url: `/cdn/${bucketName}/`,
      headers: {
        authorization: `Bearer ${await serviceKeyAsync}`,
      },
    })

    expect(response.statusCode).toBe(400)
    expect(purgeSpy).not.toHaveBeenCalled()
  })

  it.each([
    ['an invalid bucket name', '/cdn/invalid%23bucket'],
    ['an invalid bucket name', '/cdn/invalid%23bucket/file.txt'],
    ['an invalid object key', `/cdn/${bucketName}/invalid%23key.txt`],
    ['a non-uuid versionId', `/cdn/${bucketName}/file.txt?versionId=not-a-uuid`],
    ['an empty versionId', `/cdn/${bucketName}/file.txt?versionId=`],
    [
      'a versionId combined with transformations',
      `/cdn/${bucketName}/file.txt?versionId=${randomUUID()}&transformations=true`,
    ],
  ])('will reject %s as a bad request', async (_, url) => {
    const purgeSpy = vi.spyOn(CdnCacheManager.prototype, 'purge').mockResolvedValue(undefined)

    const response = await appInstance.inject({
      method: 'DELETE',
      url,
      headers: {
        authorization: `Bearer ${await serviceKeyAsync}`,
      },
    })

    expect(response.statusCode).toBe(400)
    expect(purgeSpy).not.toHaveBeenCalled()
  })

  it('will purge a specific object version when versionId is a uuid', async () => {
    const objectName = `purge-file-version-${randomUUID()}.txt`
    const versionId = randomUUID()
    const purgeSpy = vi.spyOn(CdnCacheManager.prototype, 'purge').mockResolvedValue(undefined)

    const response = await appInstance.inject({
      method: 'DELETE',
      url: `/cdn/${bucketName}/${objectName}?versionId=${versionId}`,
      headers: {
        authorization: `Bearer ${await serviceKeyAsync}`,
      },
    })

    expect(response.statusCode).toBe(200)
    expect(purgeSpy).toHaveBeenCalledWith({
      type: 'object-version',
      tenant: tenantId,
      bucket: bucketName,
      objectName,
      versionId,
    })
  })

  it('will purge bucket transformations when transformations query param is true', async () => {
    const purgeSpy = vi.spyOn(CdnCacheManager.prototype, 'purge').mockResolvedValue(undefined)

    const response = await appInstance.inject({
      method: 'DELETE',
      url: `/cdn/${bucketName}?transformations=true`,
      headers: {
        authorization: `Bearer ${await serviceKeyAsync}`,
      },
    })

    expect(response.statusCode).toBe(200)

    const body = await response.json()
    expect(body).toEqual({ message: 'success' })
    expect(purgeSpy).toHaveBeenCalledWith({
      type: 'bucket-transforms',
      tenant: tenantId,
      bucket: bucketName,
    })
  })

  it('will purge entire tenant when using tenant endpoint', async () => {
    const purgeSpy = vi.spyOn(CdnCacheManager.prototype, 'purge').mockResolvedValue(undefined)

    const response = await appInstance.inject({
      method: 'DELETE',
      url: '/cdn/',
      headers: {
        authorization: `Bearer ${await serviceKeyAsync}`,
      },
    })

    expect(response.statusCode).toBe(200)

    const body = await response.json()
    expect(body).toEqual({ message: 'success' })
    expect(purgeSpy).toHaveBeenCalledWith({
      type: 'tenant',
      tenant: tenantId,
    })
  })

  it('will purge tenant transformations when transformations query param is true', async () => {
    const purgeSpy = vi.spyOn(CdnCacheManager.prototype, 'purge').mockResolvedValue(undefined)

    const response = await appInstance.inject({
      method: 'DELETE',
      url: '/cdn/?transformations=true',
      headers: {
        authorization: `Bearer ${await serviceKeyAsync}`,
      },
    })

    expect(response.statusCode).toBe(200)

    const body = await response.json()
    expect(body).toEqual({ message: 'success' })
    expect(purgeSpy).toHaveBeenCalledWith({
      type: 'tenant-transforms',
      tenant: tenantId,
    })
  })
})
