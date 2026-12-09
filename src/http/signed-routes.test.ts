import * as crypto from 'node:crypto'
import {
  encrypt,
  generateES256JWK,
  generateHS512JWK,
  SIGNED_URL_SCOPE_DOWNLOAD,
  SIGNED_URL_SCOPE_UPLOAD,
  signJWT,
  verifyJWT,
  verifySignedUrlJWT,
} from '@internal/auth'
import { JWK_KIND_STORAGE_URL_SIGNING, JWK_KIND_STORAGE_URL_STANDBY } from '@internal/auth/jwks'
import { ErrorCode } from '@internal/errors'
import { DataStore, Server, Upload } from '@tus/server'
import fastify, {
  type FastifyInstance,
  type InjectOptions,
  type LightMyRequestResponse,
} from 'fastify'
import { SignJWT } from 'jose'
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest'
import type { JwksConfig, JwksConfigKey, JwksConfigKeyEC, JwksConfigKeyOCT } from '../config'

function encodeTusMetadata(entries: Record<string, string>): string {
  return Object.entries(entries)
    .map(([key, value]) => `${key} ${Buffer.from(value).toString('base64')}`)
    .join(',')
}

function signWithHeader(
  payload: Record<string, unknown>,
  header: { alg: string; kid?: string },
  key: Uint8Array | crypto.KeyObject
) {
  return new SignJWT(payload)
    .setIssuedAt()
    .setExpirationTime('1m')
    .setProtectedHeader(header)
    .sign(key)
}

describe('signed URL and TUS route key verification', () => {
  const tenantId = `tenant-signed-routes-${crypto.randomUUID()}`
  const legacySecret = 'signed-routes-legacy-jwt-secret'
  const bucketName = 'private-bucket'
  const objectName = 'folder/secret.png'
  const signedPath = `${bucketName}/${objectName}`

  const signingId = '11111111-1111-4111-8111-111111111111'
  const standbyId = '22222222-2222-4222-8222-222222222222'
  const customRsaId = '33333333-3333-4333-8333-333333333333'
  const customEcId = '44444444-4444-4444-8444-444444444444'
  const legacyJwksKid = 'legacy-jwks-rsa'

  let app: FastifyInstance
  let urlSigningKey: JwksConfigKeyEC
  let standbyKey: JwksConfigKeyOCT
  let inactiveRolledKey: JwksConfigKeyEC
  let customRsaPrivateKey: crypto.KeyObject
  let customEcPrivateKey: crypto.KeyObject
  let legacyJwksPrivateKey: crypto.KeyObject
  let legacyOctNoKidKey: JwksConfigKeyOCT
  let getJwtSecretFn: typeof import('@internal/database').getJwtSecret
  let getPublicJwksFn: typeof import('@internal/database').getPublicJwks
  let cleanupTenant: () => void
  let installStoreMocks: () => void

  const uploadFromRequestMock = vi.fn(async () => ({
    objectMetadata: { httpStatusCode: 200 },
    path: signedPath,
    version: 'v1',
  }))
  const findObjectMock = vi.fn(async () => ({
    id: 'obj-1',
    version: 'v1',
    metadata: {},
  }))
  const assetRenderMock = vi.fn((_req, reply) => reply.status(200).send('asset-ok'))
  const imageRenderer = {
    setLimits: vi.fn(() => imageRenderer),
    setTransformationsFromString: vi.fn(() => imageRenderer),
    render: vi.fn((_req, reply) => reply.status(200).send('render-ok')),
  }

  beforeAll(async () => {
    vi.stubEnv('MULTI_TENANT', 'true')
    vi.stubEnv('IS_MULTITENANT', 'true')
    vi.resetModules()

    urlSigningKey = { ...(await generateES256JWK()), kid: signingId }
    standbyKey = { ...(await generateHS512JWK()), kid: standbyId }
    inactiveRolledKey = {
      ...(await generateES256JWK()),
      kid: '55555555-5555-4555-8555-555555555555',
    }

    const customRsaPair = crypto.generateKeyPairSync('rsa', { modulusLength: 2048 })
    customRsaPrivateKey = customRsaPair.privateKey
    const customRsaPublicJwk = {
      ...customRsaPair.publicKey.export({ format: 'jwk' }),
      alg: 'RS256',
    } as JwksConfigKey

    const customEcPair = crypto.generateKeyPairSync('ec', { namedCurve: 'P-256' })
    customEcPrivateKey = customEcPair.privateKey
    const customEcPublicJwk = {
      ...customEcPair.publicKey.export({ format: 'jwk' }),
      alg: 'ES256',
    } as JwksConfigKey

    const legacyPair = crypto.generateKeyPairSync('rsa', { modulusLength: 2048 })
    legacyJwksPrivateKey = legacyPair.privateKey
    const legacyPublicJwk = {
      ...legacyPair.publicKey.export({ format: 'jwk' }),
      kid: legacyJwksKid,
      alg: 'RS256',
    } as JwksConfigKey

    legacyOctNoKidKey = await generateHS512JWK()

    const { getConfig } = await import('../config')
    getConfig({ reload: true })

    const tenantMod = await import('@internal/database/tenant')
    const { TenantConfigStorePg } = await import('@internal/database/tenant-store-pg')
    const { JWKSManagerStorePg } = await import('@internal/auth/jwks/store-pg')
    const { deleteTenantJwksConfig } = await import('@internal/auth/jwks')
    const { ObjectStorage } = await import('@storage/object')
    const { setErrorHandler } = await import('./error-handler')
    const { withFiniteAjv } = await import('./finite')
    const { errorSchema } = await import('./schemas/error')
    const { default: getSignedObject } = await import('./routes/object/getSignedObject')
    const { default: uploadSignedObject } = await import('./routes/object/uploadSignedObject')
    const { default: renderSignedImage } = await import('./routes/render/renderSignedImage')
    const { authenticatedRoutes: tusAuthenticatedRoutes } = await import('./routes/tus/index')
    const { getFileIdFromRequest, namingFunction, onIncomingRequest, onResponseError } =
      await import('./routes/tus/lifecycle')

    getJwtSecretFn = tenantMod.getJwtSecret
    getPublicJwksFn = tenantMod.getPublicJwks
    cleanupTenant = () => {
      tenantMod.deleteTenantConfig(tenantId)
      deleteTenantJwksConfig(tenantId)
    }

    installStoreMocks = () => {
      vi.spyOn(TenantConfigStorePg.prototype, 'findById').mockResolvedValue({
        id: tenantId,
        anon_key: encrypt('anon-key'),
        database_url: encrypt('postgres://localhost/db'),
        file_size_limit: '50000000',
        jwt_secret: encrypt(legacySecret),
        jwks: { keys: [legacyPublicJwk, legacyOctNoKidKey] },
        service_key: encrypt('service-key'),
        feature_image_transformation: true,
        feature_s3_protocol: true,
      } as never)

      vi.spyOn(JWKSManagerStorePg.prototype, 'listActive').mockResolvedValue([
        {
          id: signingId,
          kind: JWK_KIND_STORAGE_URL_SIGNING,
          content: encrypt(JSON.stringify(urlSigningKey)),
          active: true,
          createdAt: new Date(),
        },
        {
          id: standbyId,
          kind: JWK_KIND_STORAGE_URL_STANDBY,
          content: encrypt(JSON.stringify(standbyKey)),
          active: true,
          createdAt: new Date(),
        },
        {
          id: customRsaId,
          kind: 'custom-rsa',
          content: encrypt(JSON.stringify(customRsaPublicJwk)),
          active: true,
          createdAt: new Date(),
        },
        {
          id: customEcId,
          kind: 'custom-ec',
          content: encrypt(JSON.stringify(customEcPublicJwk)),
          active: true,
          createdAt: new Date(),
        },
      ])
    }

    installStoreMocks()

    const storageStub = {
      asSuperUser: () => storageStub,
      from: (bucket: string) => {
        const objStorage = new ObjectStorage(
          {} as never,
          { tenantId } as never,
          {} as never,
          bucket
        )
        return {
          verifyObjectSignature: objStorage.verifyObjectSignature.bind(objStorage),
          findObject: findObjectMock,
          uploadFromRequest: uploadFromRequestMock,
        }
      },
      renderer: (type: 'asset' | 'image') =>
        type === 'image' ? imageRenderer : { render: assetRenderMock },
    }

    const tusDatastore = {
      extensions: ['creation'],
      hasExtension: (ext: string) => ext === 'creation',
      create: async (upload: Upload) => upload,
      getUpload: async (id: string) => new Upload({ id, size: 10, offset: 0 }),
    } as unknown as DataStore

    const tusServer = new Server({
      path: '/upload/resumable/sign',
      datastore: tusDatastore,
      namingFunction,
      getFileIdFromRequest,
      onIncomingRequest: (req, id) => onIncomingRequest(req, id, tusDatastore),
      onResponseError,
    })

    app = fastify(withFiniteAjv({}))
    app.addSchema(errorSchema)
    setErrorHandler(app)
    app.decorateRequest('storage')
    app.decorateRequest('db')
    app.decorateRequest('tenantId', tenantId)
    app.decorateRequest('signals')
    app.addHook('onRequest', async (request) => {
      request.storage = storageStub as never
      request.db = { dispose: vi.fn() } as never
      request.tenantId = tenantId
      request.signals = {
        disconnect: new AbortController(),
        body: new AbortController(),
      } as never
    })
    await app.register(getSignedObject, { prefix: '/object' })
    await app.register(uploadSignedObject, { prefix: '/object' })
    await app.register(renderSignedImage, { prefix: '/render/image' })
    await app.register(tusAuthenticatedRoutes, {
      prefix: '/upload/resumable/sign',
      tusServer,
      signed: true,
    })
  })

  beforeEach(() => {
    installStoreMocks()
  })

  afterAll(async () => {
    cleanupTenant?.()
    await app?.close()
    vi.restoreAllMocks()
    vi.unstubAllEnvs()
    vi.resetModules()
  })

  async function mintToken(
    signer:
      | 'url-signing'
      | 'url-signing-legacy-kid'
      | 'standby'
      | 'standby-legacy-kid'
      | 'legacy-secret'
      | 'legacy-secret-with-kid'
      | 'inactive-rolled'
      | 'custom-rsa'
      | 'custom-rsa-kid-substitution'
      | 'custom-ec'
      | 'custom-ec-kid-substitution'
      | 'legacy-tenants-jwks'
      | 'legacy-oct-no-kid',
    payload: Record<string, unknown>
  ): Promise<string> {
    switch (signer) {
      case 'url-signing':
        return signJWT(payload, urlSigningKey, 60)
      case 'url-signing-legacy-kid':
        return signJWT(
          payload,
          { ...urlSigningKey, kid: `${JWK_KIND_STORAGE_URL_SIGNING}_${signingId}` },
          60
        )
      case 'standby':
        return signJWT(payload, standbyKey, 60)
      case 'standby-legacy-kid':
        return signJWT(
          payload,
          { ...standbyKey, kid: `${JWK_KIND_STORAGE_URL_SIGNING}_${standbyId}` },
          60
        )
      case 'legacy-secret':
        return signJWT(payload, legacySecret, 60)
      case 'legacy-secret-with-kid':
        return signWithHeader(
          payload,
          { alg: 'HS256', kid: 'unexpected-kid' },
          new TextEncoder().encode(legacySecret)
        )
      case 'inactive-rolled':
        return signJWT(payload, inactiveRolledKey, 60)
      case 'custom-rsa':
        return signWithHeader(payload, { alg: 'RS256', kid: customRsaId }, customRsaPrivateKey)
      case 'custom-rsa-kid-substitution':
        return signWithHeader(payload, { alg: 'RS256', kid: signingId }, customRsaPrivateKey)
      case 'custom-ec':
        return signWithHeader(payload, { alg: 'ES256', kid: customEcId }, customEcPrivateKey)
      case 'custom-ec-kid-substitution':
        return signWithHeader(payload, { alg: 'ES256', kid: signingId }, customEcPrivateKey)
      case 'legacy-tenants-jwks':
        return signWithHeader(payload, { alg: 'RS256', kid: legacyJwksKid }, legacyJwksPrivateKey)
      case 'legacy-oct-no-kid':
        return signWithHeader(payload, { alg: 'HS512' }, Buffer.from(legacyOctNoKidKey.k, 'base64'))
    }
  }

  it('keeps URL-signing keys separate from the merged tenant JWKS', async () => {
    const first = await getJwtSecretFn(tenantId)
    const second = await getJwtSecretFn(tenantId)

    expect(first.secret).toBe(legacySecret)
    expect(typeof first.urlSigningKey === 'object' && first.urlSigningKey.kid).toBe(signingId)
    expect(first.jwks.keys.map((key) => key.kid)).toEqual([
      signingId,
      standbyId,
      customRsaId,
      customEcId,
      legacyJwksKid,
      undefined,
    ])
    expect(first.urlSigningJwks.keys.map((key) => key.kid)).toEqual([signingId, standbyId])
    expect(second.urlSigningJwks).toBe(first.urlSigningJwks)
    expect(second.jwks).toBe(first.jwks)

    const publicJwks = await getPublicJwksFn(tenantId)
    expect(publicJwks.map((key) => key.kid)).toEqual([signingId])
    expect(publicJwks[0]).toMatchObject({ kty: 'EC', crv: 'P-256', alg: 'ES256', kid: signingId })
    expect(publicJwks[0]).not.toHaveProperty('d')
  })

  it('still accepts custom and legacy tenant JWKS keys on the bearer-JWT path (verifyJWT)', async () => {
    const { secret, jwks } = await getJwtSecretFn(tenantId)
    const bearerPayload = { sub: 'user-1', role: 'authenticated' }

    for (const signer of [
      'custom-rsa',
      'custom-ec',
      'legacy-tenants-jwks',
      'legacy-oct-no-kid',
    ] as const) {
      const token = await mintToken(signer, bearerPayload)
      await expect(verifyJWT(token, secret, jwks, tenantId)).resolves.toMatchObject(bearerPayload)
    }
  })

  const rejectedSigners = [
    'custom-rsa',
    'custom-rsa-kid-substitution',
    'custom-ec',
    'custom-ec-kid-substitution',
    'legacy-tenants-jwks',
    'legacy-oct-no-kid',
    'legacy-secret-with-kid',
    'inactive-rolled',
  ] as const

  const acceptedSigners = [
    'url-signing',
    'url-signing-legacy-kid',
    'standby',
    'standby-legacy-kid',
    'legacy-secret',
  ] as const

  const tusMetadata = encodeTusMetadata({
    bucketName,
    objectName,
    contentType: 'image/png',
  })

  const signedRoutes: Array<{
    name: string
    payload: Record<string, unknown>
    request: (token: string) => InjectOptions
    assertRejected: (res: LightMyRequestResponse) => void
    assertAccepted: (res: LightMyRequestResponse) => void
  }> = [
    {
      name: 'download route (GET /object/sign/:bucket/*)',
      payload: { url: signedPath, scope: SIGNED_URL_SCOPE_DOWNLOAD },
      request: (token) => ({ method: 'GET', url: `/object/sign/${signedPath}?token=${token}` }),
      assertRejected: (res) => {
        expect(res.statusCode).toBe(400)
        expect(res.json()).toMatchObject({ error: ErrorCode.InvalidJWT })
      },
      assertAccepted: (res) => {
        expect(res.statusCode).toBe(200)
        expect(res.body).toBe('asset-ok')
      },
    },
    {
      name: 'upload route (PUT /object/upload/sign/:bucket/*)',
      payload: { url: signedPath, owner: 'owner-1', upsert: true, scope: SIGNED_URL_SCOPE_UPLOAD },
      request: (token) => ({
        method: 'PUT',
        url: `/object/upload/sign/${signedPath}?token=${token}`,
        headers: { 'content-type': 'text/plain' },
        payload: 'data',
      }),
      assertRejected: (res) => {
        expect(res.statusCode).toBe(400)
        expect(res.json()).toMatchObject({ error: ErrorCode.InvalidJWT })
      },
      assertAccepted: (res) => {
        expect(res.statusCode).toBe(200)
        expect(res.json()).toMatchObject({ Key: signedPath })
      },
    },
    {
      name: 'render route (GET /render/image/sign/:bucket/*)',
      payload: {
        url: signedPath,
        transformations: 'width:100,height:100',
        scope: SIGNED_URL_SCOPE_DOWNLOAD,
      },
      request: (token) => ({
        method: 'GET',
        url: `/render/image/sign/${signedPath}?token=${token}`,
      }),
      assertRejected: (res) => {
        expect(res.statusCode).toBe(400)
        expect(res.json()).toMatchObject({ error: ErrorCode.InvalidJWT })
      },
      assertAccepted: (res) => {
        expect(res.statusCode).toBe(200)
        expect(res.body).toBe('render-ok')
      },
    },
    {
      name: 'TUS signed upload route (POST /upload/resumable/sign)',
      payload: {
        url: signedPath,
        owner: 'owner-tus',
        upsert: true,
        scope: SIGNED_URL_SCOPE_UPLOAD,
      },
      request: (token) => ({
        method: 'POST',
        url: '/upload/resumable/sign',
        headers: {
          'tus-resumable': '1.0.0',
          'upload-length': '10',
          'upload-metadata': tusMetadata,
          'x-signature': token,
        },
      }),
      assertRejected: (res) => {
        expect(res.statusCode).toBe(400)
      },
      assertAccepted: (res) => {
        expect(res.statusCode).toBe(201)
        expect(res.headers.location).toContain('/upload/resumable/sign/')
      },
    },
  ]

  describe.each(signedRoutes)('$name', ({ payload, request, assertRejected, assertAccepted }) => {
    it.each(rejectedSigners)('rejects token signed by %s key', async (signer) => {
      const token = await mintToken(signer, payload)
      assertRejected(await app.inject(request(token)))
    })

    it.each(acceptedSigners)('accepts token signed by %s key', async (signer) => {
      const token = await mintToken(signer, payload)
      assertAccepted(await app.inject(request(token)))
    })
  })
})

describe('single-tenant URL signing keys', () => {
  afterEach(() => {
    vi.resetModules()
    vi.restoreAllMocks()
    vi.unstubAllEnvs()
  })

  it('excludes non-URL-signing JWT_JWKS keys and falls back to secret when urlSigningKey has no kid', async () => {
    vi.stubEnv('MULTI_TENANT', 'false')
    vi.stubEnv('IS_MULTITENANT', 'false')
    vi.resetModules()

    const { getConfig, mergeConfig } = await import('../config')
    getConfig({ reload: true })
    const tenantMod = await import('@internal/database/tenant')

    const otherRsaPair = crypto.generateKeyPairSync('rsa', { modulusLength: 2048 })
    const otherRsaKey = {
      ...otherRsaPair.publicKey.export({ format: 'jwk' }),
      kid: 'other-rsa-kid',
      alg: 'RS256',
    } as JwksConfigKey
    const octNoKid = (await generateHS512JWK()) as JwksConfigKeyOCT
    const urlSigningKey = { ...(await generateHS512JWK()), kid: 'st-url-key' } as JwksConfigKeyOCT

    mergeConfig({ jwtJWKS: { keys: [otherRsaKey, octNoKid] } })
    const withoutUrlKey = await tenantMod.getJwtSecret('single-tenant')
    expect(withoutUrlKey.urlSigningKey).toBe(withoutUrlKey.secret)
    expect(withoutUrlKey.jwks.keys).toHaveLength(2)
    expect(withoutUrlKey.urlSigningJwks.keys).toEqual([])
    await expect(tenantMod.getPublicJwks('single-tenant')).resolves.toEqual([])

    const otherRsaToken = await signWithHeader(
      { url: 'bucket/file.png' },
      { alg: 'RS256', kid: 'other-rsa-kid' },
      otherRsaPair.privateKey
    )
    await expect(
      verifySignedUrlJWT(otherRsaToken, withoutUrlKey.secret, withoutUrlKey.urlSigningJwks)
    ).rejects.toThrow()

    const jwksWithUrlKey: JwksConfig = { keys: [urlSigningKey, otherRsaKey], urlSigningKey }
    mergeConfig({ jwtJWKS: jwksWithUrlKey })
    const withUrlKey1 = await tenantMod.getJwtSecret('single-tenant')
    const withUrlKey2 = await tenantMod.getJwtSecret('single-tenant')
    expect(withUrlKey1.urlSigningKey).toBe(urlSigningKey)
    expect(withUrlKey1.jwks.keys).toHaveLength(2)
    expect(withUrlKey1.urlSigningJwks.keys).toEqual([urlSigningKey])
    expect(withUrlKey2.urlSigningJwks).toBe(withUrlKey1.urlSigningJwks)

    const mintedWithUrlKey = await signJWT(
      { url: 'bucket/file.png' },
      withUrlKey1.urlSigningKey,
      60
    )
    await expect(
      verifySignedUrlJWT(mintedWithUrlKey, withUrlKey1.secret, withUrlKey1.urlSigningJwks)
    ).resolves.toMatchObject({ url: 'bucket/file.png' })
    await expect(
      verifySignedUrlJWT(otherRsaToken, withUrlKey1.secret, withUrlKey1.urlSigningJwks)
    ).rejects.toThrow()

    mergeConfig({ jwtJWKS: { keys: [octNoKid], urlSigningKey: octNoKid } })
    const withNoKidOct = await tenantMod.getJwtSecret('single-tenant')
    expect(withNoKidOct.urlSigningKey).toBe(withNoKidOct.secret)
    expect(withNoKidOct.urlSigningJwks.keys).toEqual([])

    const mintedFallback = await signJWT(
      { url: 'bucket/fallback.png' },
      withNoKidOct.urlSigningKey,
      60
    )
    await expect(
      verifySignedUrlJWT(mintedFallback, withNoKidOct.secret, withNoKidOct.urlSigningJwks)
    ).resolves.toMatchObject({ url: 'bucket/fallback.png' })
  })
})
