import { Readable } from 'node:stream'
import { buffer } from 'node:stream/consumers'
import { signJWT, VERCEL_OIDC_ISSUER_PREFIX } from '@internal/auth'
import Fastify from 'fastify'
import { onTestFinished, vi } from 'vitest'
import { setErrorHandler } from '../error-handler'

const { getJwtSecretMock } = vi.hoisted(() => ({
  getJwtSecretMock: vi.fn(),
}))

vi.mock('@internal/database', () => ({
  getJwtSecret: getJwtSecretMock,
}))

const tenantId = 'tenant-ref'
const secret = 'jwt-plugin-test-secret-0123456789abcdef'
const vercelIssuer = `${VERCEL_OIDC_ISSUER_PREFIX}oidc/team-id`

async function buildApp() {
  getJwtSecretMock.mockResolvedValue({ secret, jwks: null })

  const { registerJwtAuth } = await import('./jwt')
  const app = Fastify()
  app.decorateRequest('tenantId', tenantId)
  setErrorHandler(app)
  registerJwtAuth(app)
  app.get('/', async (request) => ({ owner: request.owner ?? null }))
  await app.ready()
  return app
}

async function requestWithToken(payload: Record<string, unknown>) {
  const app = await buildApp()
  try {
    const token = await signJWT(payload, secret, 60)
    return await app.inject({
      method: 'GET',
      url: '/',
      headers: { authorization: `Bearer ${token}` },
    })
  } finally {
    await app.close()
  }
}

describe('JWT plugin Vercel OIDC tenant binding', () => {
  it('accepts a Vercel token whose subject is the tenant', async () => {
    const response = await requestWithToken({ iss: vercelIssuer, sub: tenantId })

    expect(response.statusCode).toBe(200)
    expect(response.json()).toEqual({ owner: tenantId })
    expect(getJwtSecretMock).toHaveBeenCalledWith(tenantId)
  })

  it('rejects a Vercel token whose subject is another tenant', async () => {
    const response = await requestWithToken({ iss: vercelIssuer, sub: 'other-tenant-ref' })

    expect(response.statusCode).not.toBe(200)
    expect(response.json()).toMatchObject({ error: 'Unauthorized' })
  })

  it('does not bind a non-Vercel token to the tenant', async () => {
    const response = await requestWithToken({ sub: 'user-id', role: 'authenticated' })

    expect(response.statusCode).toBe(200)
    expect(response.json()).toEqual({ owner: 'user-id' })
  })
})

describe('JWT plugin preParsing hook', () => {
  const validJson = JSON.stringify({ ok: true })
  const malformedJson = '{not-valid-json'

  async function postVector(payload: string, auth: { token: string } | { upstreamRole: string }) {
    getJwtSecretMock.mockResolvedValue({ secret, jwks: null })

    const { registerJwtAuth } = await import('./jwt')
    const validatorSpy = vi.fn(() => true)
    const app = Fastify()
    onTestFinished(() => app.close())
    app.decorateRequest('tenantId', tenantId)
    setErrorHandler(app, { respectStatusCode: true })

    const headers: Record<string, string> = { 'content-type': 'application/json' }
    if ('token' in auth) {
      headers.authorization = `Bearer ${auth.token}`
    } else {
      app.addHook('preParsing', async (request, _reply, stream) => {
        const body = await buffer(stream)
        request.isAuthenticated = true
        request.jwtPayload = { role: auth.upstreamRole }
        return Readable.from([body])
      })
    }

    registerJwtAuth(app, {
      skipIfAlreadyAuthenticated: true,
      enforceJwtRoles: ['service_role'],
      hook: 'preParsing',
    })

    app.post(
      '/vectors',
      {
        validatorCompiler: () => validatorSpy,
        schema: {
          body: { type: 'object', properties: { ok: { type: 'boolean' } }, required: ['ok'] },
        },
      },
      async (request) => ({ body: request.body })
    )

    const response = await app.inject({ method: 'POST', url: '/vectors', headers, payload })
    return { response, validatorSpy }
  }

  it.each([
    { name: 'an invalid Bearer token', auth: { token: 'aaa.bbb.ccc' } },
    { name: 'a non-service role from upstream', auth: { upstreamRole: 'anon' } },
  ])('rejects $name before parsing JSON', async ({ auth }) => {
    const { response, validatorSpy } = await postVector(malformedJson, auth)

    expect(response.statusCode).toBe(403)
    expect(validatorSpy).not.toHaveBeenCalled()
  })

  it.each([
    { name: 'malformed JSON', payload: malformedJson },
    { name: 'valid JSON', payload: validJson },
  ])('rejects a non-service role before schema validation with $name', async ({ payload }) => {
    const token = await signJWT({ sub: 'user-id', role: 'anon' }, secret, 60)
    const { response, validatorSpy } = await postVector(payload, { token })

    expect(response.statusCode).toBe(403)
    expect(validatorSpy).not.toHaveBeenCalled()
  })

  it('accepts a valid service_role token and parses the JSON body normally', async () => {
    const token = await signJWT({ sub: 'svc', role: 'service_role' }, secret, 60)
    const { response, validatorSpy } = await postVector(validJson, { token })

    expect(response.statusCode).toBe(200)
    expect(response.json()).toEqual({ body: { ok: true } })
    expect(validatorSpy).toHaveBeenCalledTimes(1)
  })

  it('preserves an upstream preParsing payload stream when already authenticated', async () => {
    const { response, validatorSpy } = await postVector(validJson, { upstreamRole: 'service_role' })

    expect(response.statusCode).toBe(200)
    expect(response.json()).toEqual({ body: { ok: true } })
    expect(validatorSpy).toHaveBeenCalledTimes(1)
  })
})
