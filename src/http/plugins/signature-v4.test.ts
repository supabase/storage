import { createHash } from 'node:crypto'
import { request as httpRequest } from 'node:http'
import { type AddressInfo } from 'node:net'
import { Readable } from 'node:stream'
import { pipeline } from 'node:stream/promises'
import { crc32 } from 'node:zlib'
import { GetObjectCommand, S3Client } from '@aws-sdk/client-s3'
import { createPresignedPost } from '@aws-sdk/s3-presigned-post'
import { getSignedUrl } from '@aws-sdk/s3-request-presigner'
import fastifyMultipart from '@fastify/multipart'
import { Hash } from '@smithy/hash-node'
import { HttpRequest } from '@smithy/protocol-http'
import { SignatureV4 as AwsSignatureV4 } from '@smithy/signature-v4'
import {
  MAX_SIGNED_STREAMING_CHUNK_SIZE,
  MAX_UNSIGNED_STREAMING_CHUNK_SIZE,
} from '@storage/protocols/s3/signature-v4-stream'
import Fastify, { type FastifyRequest } from 'fastify'
import { vi } from 'vitest'
import { createRawSignatureV4Signer } from '../../test/utils/signature-v4'

const {
  configState,
  getJwtSecretMock,
  verifyJwtMock,
  verifyJwtWithCacheMock,
  getTenantConfigMock,
} = vi.hoisted(() => ({
  configState: {
    requestAllowXForwardedPrefix: true,
    isMultitenant: false,
    jwtCachingEnabled: false,
  },
  getJwtSecretMock: vi.fn(),
  verifyJwtMock: vi.fn(),
  verifyJwtWithCacheMock: vi.fn(),
  getTenantConfigMock: vi.fn(),
}))

vi.mock('../../config', () => ({
  getConfig: () => ({
    anonKeyAsync: Promise.resolve('anon-key'),
    isMultitenant: configState.isMultitenant,
    jwtCachingEnabled: configState.jwtCachingEnabled,
    requestAllowXForwardedPrefix: configState.requestAllowXForwardedPrefix,
    s3ProtocolAccessKeyId: 'access-key',
    s3ProtocolAccessKeySecret: 'secret-key',
    s3ProtocolAllowForwardedHeader: false,
    s3ProtocolEnforceRegion: false,
    s3ProtocolNonCanonicalHostHeader: undefined,
    s3ProtocolPrefix: '',
    serviceKeyAsync: Promise.resolve('service-key'),
    storagePublicUrl: undefined,
    storageS3Region: 'us-east-1',
  }),
}))

vi.mock('@internal/auth', () => ({
  isJwtToken: () => false,
  signJWT: vi.fn(),
  verifyJWT: verifyJwtMock,
  verifyJWTWithCache: verifyJwtWithCacheMock,
}))

vi.mock('@internal/database', () => ({
  getJwtSecret: getJwtSecretMock,
  getTenantConfig: getTenantConfigMock,
  s3CredentialsManager: {
    getS3CredentialsByAccessKey: vi.fn(),
  },
}))

const credentials = {
  accessKeyId: 'access-key',
  secretAccessKey: 'secret-key',
  region: 'us-east-1',
  service: 's3',
}

const forwardedPrefix = '/storage/v1'
const signRawPath = createRawSignatureV4Signer(credentials, {
  method: 'GET',
})

async function buildApp(
  requestAllowXForwardedPrefix: boolean,
  {
    isMultitenant = false,
    allowBodyHash = false,
    bodyLimit,
    jwtCachingEnabled = false,
  }: {
    isMultitenant?: boolean
    allowBodyHash?: boolean
    bodyLimit?: number
    jwtCachingEnabled?: boolean
  } = {}
) {
  configState.requestAllowXForwardedPrefix = requestAllowXForwardedPrefix
  configState.isMultitenant = isMultitenant
  configState.jwtCachingEnabled = jwtCachingEnabled
  vi.resetModules()
  verifyJwtMock.mockReset()
  verifyJwtWithCacheMock.mockReset()
  getJwtSecretMock.mockResolvedValue({
    secret: 'jwt-secret',
    jwks: null,
  })
  verifyJwtMock.mockResolvedValue({
    role: 'service_role',
    sub: 'service-user',
  })
  verifyJwtWithCacheMock.mockResolvedValue({
    role: 'service_role',
    sub: 'service-user',
  })

  const [{ signatureV4 }, { s3ErrorHandler }, { xmlParser }] = await Promise.all([
    import('./signature-v4'),
    import('../routes/s3/error-handler'),
    import('./xml'),
  ])
  const app = Fastify()
  let handled = false
  let lastRequest: FastifyRequest | undefined
  let lastPayload: (Readable & { receivedEncodedLength?: number }) | undefined
  let capturedSignedHeaders: Set<string> | undefined
  let decodedUploadBytes = 0
  let decodedUploadSha256: string | undefined

  app.decorateRequest('tenantId', 'tenant-id')
  app.addHook('onResponse', async (request) => {
    lastRequest = request
  })
  app.setErrorHandler(s3ErrorHandler)
  app.addContentTypeParser('application/octet-stream', (_request, _payload, done) => {
    done(null)
  })
  app.register(xmlParser, {
    disableContentParser: true,
    responseNamespace: 'http://s3.amazonaws.com/doc/2006-03-01/',
  })
  app.register(fastifyMultipart)
  app.register(signatureV4, {
    allowBodyHash,
  })
  app.get('/:Bucket/*', async (request, reply) => {
    handled = true
    capturedSignedHeaders = request.signedHeaders
    return reply.status(204).send()
  })
  app.put('/:Bucket/*', async (request, reply) => {
    const hash = createHash('sha256')
    decodedUploadBytes = 0
    const consume = async (stream: AsyncIterable<Buffer>) => {
      for await (const chunk of stream) {
        decodedUploadBytes += chunk.length
        hash.update(chunk)
      }
    }

    if (request.streamingSignatureV4) {
      await pipeline(request.raw, request.streamingSignatureV4, consume)
    } else {
      await pipeline(request.raw, consume)
    }

    decodedUploadSha256 = hash.digest('hex')
    handled = true
    return reply.status(204).send()
  })
  app.post(
    '/:Bucket',
    {
      bodyLimit,
      preParsing(_request, _reply, payload, done) {
        lastPayload = payload
        done(null, payload)
      },
    },
    async (request, reply) => {
      await request.multiPartFileStream?.toBuffer()
      handled = true
      return reply.status(204).send()
    }
  )
  await app.listen({
    host: '127.0.0.1',
    port: 0,
  })

  return {
    app,
    wasHandled: () => handled,
    postPolicyContentLengthRange: () => lastRequest?.postPolicyContentLengthRange,
    multiPartFields: () => lastRequest?.multiPartFileStream?.fields,
    body: () => lastRequest?.body,
    receivedEncodedLength: () => lastPayload?.receivedEncodedLength,
    requestHeaders: () => lastRequest?.headers,
    executionError: () => lastRequest?.executionError,
    getSignedHeaders: () => capturedSignedHeaders,
    decodedUploadBytes: () => decodedUploadBytes,
    decodedUploadSha256: () => decodedUploadSha256,
  }
}

describe('SignatureV4 plugin body replay', () => {
  const signer = new AwsSignatureV4({
    credentials,
    region: credentials.region,
    service: 's3vectors',
    sha256: Hash.bind(null, 'sha256'),
    // Omit the payload hash header so verification must hash and replay the body.
    applyChecksum: false,
  })

  async function signBody(
    body: string | Buffer,
    contentLength: number | null = Buffer.byteLength(body)
  ) {
    return signer.sign(
      new HttpRequest({
        protocol: 'http:',
        hostname: 'storage.test',
        method: 'POST',
        path: '/bucket',
        headers: {
          host: 'storage.test',
          'content-type': 'application/json',
          ...(contentLength !== null && { 'content-length': String(contentLength) }),
        },
        body,
      })
    )
  }

  it('compares raw bytes with Content-Length so invalid UTF-8 is replaced, not rejected', async () => {
    const body = Buffer.concat([
      Buffer.from('{"value":"a'),
      Buffer.from([0xff, 0xfe]),
      Buffer.from('"}'),
    ])
    const signed = await signBody(body)
    const {
      app,
      body: parsedBody,
      receivedEncodedLength,
    } = await buildApp(false, { allowBodyHash: true, bodyLimit: 1024 })

    try {
      const response = await app.inject({
        method: 'POST',
        url: '/bucket',
        headers: signed.headers,
        payload: body,
      })

      expect(response.statusCode).toBe(204)
      expect(parsedBody()).toEqual({ value: 'a\ufffd\ufffd' })
      expect(receivedEncodedLength()).toBe(body.length)
    } finally {
      await app.close()
    }
  })

  it.each([
    {
      name: 'content length',
      limit: 1024,
      lengthOffset: 1,
      chunked: false,
      status: 400,
      code: 'FST_ERR_CTP_INVALID_CONTENT_LENGTH',
    },
    {
      name: 'streaming body limit',
      limit: 16,
      lengthOffset: 0,
      chunked: true,
      status: 413,
      code: 'FST_ERR_CTP_BODY_TOO_LARGE',
    },
  ])(
    'preserves Fastify $name enforcement after hashing',
    async ({ limit, lengthOffset, chunked, status, code }) => {
      const body = JSON.stringify({ value: 'object bytes' })
      const signed = await signBody(body, chunked ? null : Buffer.byteLength(body) + lengthOffset)
      const { app, wasHandled, executionError, requestHeaders, receivedEncodedLength } =
        await buildApp(false, { allowBodyHash: true, bodyLimit: limit })

      try {
        const response = await app.inject({
          method: 'POST',
          url: '/bucket',
          headers: {
            ...signed.headers,
            ...(chunked && { 'transfer-encoding': 'chunked' }),
          },
          payload: chunked ? Readable.from([Buffer.from(body)]) : body,
        })

        expect(response.statusCode).toBe(status)
        expect(response.body).toContain('<Code>InvalidRequest</Code>')
        expect(executionError()).toMatchObject({ code })
        expect(wasHandled()).toBe(false)
        if (chunked) {
          expect(requestHeaders()).not.toHaveProperty('content-length')
          expect(requestHeaders()).toHaveProperty('transfer-encoding', 'chunked')
          expect(receivedEncodedLength()).toBeGreaterThan(limit)
        }
      } finally {
        await app.close()
      }
    }
  )
})

async function sendPost(
  app: ReturnType<typeof Fastify>,
  conditions: NonNullable<Parameters<typeof createPresignedPost>[1]['Conditions']>,
  size = 50,
  trailingField?: [string, string]
) {
  const client = new S3Client({
    endpoint: 'http://localhost',
    forcePathStyle: true,
    region: credentials.region,
    credentials,
  })
  try {
    const signed = await createPresignedPost(client, {
      Bucket: 'bucket',
      Key: 'object',
      Conditions: conditions,
    })
    const form = new FormData()
    for (const [name, value] of Object.entries(signed.fields)) {
      form.set(name, value)
    }
    form.set('file', new Blob([Buffer.alloc(size)]), 'object')
    if (trailingField) {
      form.append(...trailingField)
    }
    const request = new Request(signed.url, { method: 'POST', body: form })
    const body = Buffer.from(await request.arrayBuffer())
    let payload: Buffer | Readable = body
    if (trailingField) {
      // Deliver the part after the file in a later chunk, once the file part has
      // been parsed and the signature snapshot taken.
      const boundary = request.headers.get('content-type')!.split('boundary=')[1]
      const delimiter = `\r\n--${boundary}`
      const fileEnd = body.lastIndexOf(delimiter, body.lastIndexOf(delimiter) - 1) + 2
      payload = new Readable({ read() {} })
      payload.push(body.subarray(0, fileEnd))
      setTimeout(() => {
        ;(payload as Readable).push(body.subarray(fileEnd))
        ;(payload as Readable).push(null)
      }, 50)
    }
    return await app.inject({
      method: 'POST',
      url: new URL(signed.url).pathname,
      headers: Object.fromEntries(request.headers),
      payload,
    })
  } finally {
    client.destroy()
  }
}

describe('SignatureV4 plugin POST policy range', () => {
  it.each([
    { name: 'one range', bounds: [[10, 100]], expected: { min: 10, max: 100 } },
    {
      name: 'the last of several ranges',
      bounds: [
        [10, 100],
        [50, 200],
      ],
      expected: { min: 50, max: 200 },
    },
    { name: 'zero bounds', bounds: [[0, 0]], expected: { min: 0, max: 0 }, size: 0 },
    { name: 'no range', bounds: [], expected: undefined },
  ])('retains $name after authentication', async ({ bounds, expected, size }) => {
    const { app, wasHandled, postPolicyContentLengthRange } = await buildApp(false)
    try {
      const response = await sendPost(
        app,
        bounds.map(([min, max]) => ['content-length-range', min, max]),
        size
      )

      expect(response.statusCode, response.body).toBe(204)
      expect(wasHandled()).toBe(true)
      expect(postPolicyContentLengthRange()).toEqual(expected)
      if (expected) expect(Object.isFrozen(postPolicyContentLengthRange())).toBe(true)
    } finally {
      await app.close()
    }
  })

  it('ignores form fields that arrive after the file part', async () => {
    const { app, wasHandled, multiPartFields } = await buildApp(false)
    try {
      const response = await sendPost(app, [['content-length-range', 0, 100]], 50, [
        'x-amz-meta-evil',
        'yes',
      ])

      expect(response.statusCode, response.body).toBe(204)
      expect(wasHandled()).toBe(true)
      expect(multiPartFields()).not.toHaveProperty('x-amz-meta-evil')
    } finally {
      await app.close()
    }
  })

  it('does not retain the range when JWT authentication fails', async () => {
    const { app, wasHandled, postPolicyContentLengthRange } = await buildApp(false)
    const { ERRORS } = await import('@internal/errors')
    verifyJwtMock.mockRejectedValueOnce(ERRORS.AccessDenied('JWT rejected'))
    try {
      const response = await sendPost(app, [['content-length-range', 10, 100]])

      expect(response.statusCode).toBe(403)
      expect(response.body).toContain('<Code>AccessDenied</Code>')
      expect(wasHandled()).toBe(false)
      expect(postPolicyContentLengthRange()).toBeUndefined()
    } finally {
      await app.close()
    }
  })
})

async function sendRequest(
  app: ReturnType<typeof Fastify>,
  signedRequest: Pick<Awaited<ReturnType<typeof signRawPath>>, 'method' | 'headers'>,
  path: string,
  extraHeaders: Record<string, string> = {}
) {
  const address = app.server.address() as AddressInfo

  return await new Promise<{ body: string; statusCode: number | undefined }>((resolve, reject) => {
    const request = httpRequest(
      {
        host: '127.0.0.1',
        port: address.port,
        method: signedRequest.method,
        path,
        headers: {
          ...signedRequest.headers,
          'x-forwarded-prefix': forwardedPrefix,
          ...extraHeaders,
        },
      },
      (response) => {
        const chunks: Buffer[] = []
        response.on('data', (chunk) => chunks.push(Buffer.from(chunk)))
        response.on('end', () => {
          resolve({
            body: Buffer.concat(chunks).toString('utf8'),
            statusCode: response.statusCode,
          })
        })
      }
    )
    request.on('error', reject)
    request.end()
  })
}

describe('SignatureV4 plugin through a proxy', () => {
  it.each(['GET', 'HEAD'])(
    'authenticates %s when signed Content-Length: 0 was removed',
    async (method) => {
      const sign = createRawSignatureV4Signer(credentials, { method })
      const signed = await sign(`${forwardedPrefix}/bucket/object`, { 'content-length': '0' })
      delete signed.headers['content-length']
      const { app, wasHandled } = await buildApp(true)

      try {
        const response = await sendRequest(app, signed, '/bucket/object')
        expect(response.statusCode, response.body).toBe(204)
        expect(wasHandled()).toBe(true)
      } finally {
        await app.close()
      }
    }
  )
})

describe('SignatureV4 plugin forwarded prefix', () => {
  it('verifies a raw external path using a trusted x-forwarded-prefix', async () => {
    const internalPath = '/bucket/folder/%2E%2E/object'
    const signedRequest = await signRawPath(`${forwardedPrefix}${internalPath}`)
    const { app, wasHandled } = await buildApp(true)

    try {
      const response = await sendRequest(app, signedRequest, internalPath)

      expect(response.statusCode).toBe(204)
      expect(wasHandled()).toBe(true)
    } finally {
      await app.close()
    }
  })

  it('ignores x-forwarded-prefix when forwarded paths are not trusted', async () => {
    const internalPath = '/bucket/folder/%2E%2E/object'
    const signedRequest = await signRawPath(`${forwardedPrefix}${internalPath}`)
    const { app, wasHandled } = await buildApp(false)

    try {
      const response = await sendRequest(app, signedRequest, internalPath)

      expect(response.statusCode).toBe(403)
      expect(response.body).toContain('<Code>SignatureDoesNotMatch</Code>')
      expect(wasHandled()).toBe(false)
    } finally {
      await app.close()
    }
  })
})

describe('SignatureV4 plugin validity window', () => {
  const signedAt = new Date('2026-10-09T23:59:00Z')
  const clockSkew = 15 * 60 * 1000

  beforeEach(() => {
    vi.useFakeTimers({ toFake: ['Date'] })
    vi.setSystemTime(signedAt)
  })
  afterEach(() => vi.useRealTimers())

  it.each([
    { age: 0, accepted: true },
    { age: clockSkew, accepted: true },
    { age: -clockSkew, accepted: true },
    { age: clockSkew + 1, accepted: false },
    { age: -clockSkew - 1, accepted: false },
  ])('bounds an SDK-signed header request at age $age ms', async ({ age, accepted }) => {
    const internalPath = '/bucket/object'
    const signedRequest = await signRawPath(`${forwardedPrefix}${internalPath}`)
    const { app, wasHandled } = await buildApp(true)
    try {
      vi.setSystemTime(new Date(signedAt.getTime() + age))
      const response = await sendRequest(app, signedRequest, internalPath)

      expect(response.statusCode, response.body).toBe(accepted ? 204 : 403)
      expect(wasHandled()).toBe(accepted)
      if (!accepted) {
        expect(response.body).toContain('<Code>RequestTimeTooSkewed</Code>')
        expect(response.body).toContain(
          "<Message>The difference between the request time and the server's time is too large.</Message>"
        )
        expect(response.body).toContain(
          `<ServerTime>${new Date(signedAt.getTime() + age).toISOString()}</ServerTime>`
        )
      }
    } finally {
      await app.close()
    }
  })

  it.each([
    { expires: 1, age: 0, accepted: true },
    { expires: 1, age: 1000, accepted: true },
    { expires: 1, age: 1001, accepted: false },
    { expires: 604800, age: 2 * 86400 * 1000, accepted: true },
    { expires: 604800, age: 604800 * 1000 + 1, accepted: false },
    { expires: 60, age: -clockSkew, accepted: true },
    { expires: 60, age: -clockSkew - 1, accepted: false },
  ])(
    'bounds an SDK-presigned URL with $expires seconds at age $age ms',
    async ({ expires, age, accepted }) => {
      const client = new S3Client({
        endpoint: `http://storage.test${forwardedPrefix}`,
        forcePathStyle: true,
        region: credentials.region,
        credentials,
      })
      const { app, wasHandled } = await buildApp(true)
      try {
        const url = new URL(
          await getSignedUrl(client, new GetObjectCommand({ Bucket: 'bucket', Key: 'object' }), {
            expiresIn: expires,
          })
        )
        vi.setSystemTime(new Date(signedAt.getTime() + age))
        const response = await sendRequest(
          app,
          { method: 'GET', headers: { host: url.host } },
          `${url.pathname.slice(forwardedPrefix.length)}${url.search}`
        )

        expect(response.statusCode, response.body).toBe(accepted ? 204 : age < 0 ? 403 : 400)
        expect(wasHandled()).toBe(accepted)
        if (!accepted) {
          expect(response.body).toContain(
            `<Code>${age < 0 ? 'RequestTimeTooSkewed' : 'ExpiredToken'}</Code>`
          )
          if (age < 0) {
            expect(response.body).toContain(
              `<ServerTime>${new Date(signedAt.getTime() + age).toISOString()}</ServerTime>`
            )
          } else expect(response.body).not.toContain('<ServerTime>')
        }
      } finally {
        client.destroy()
        await app.close()
      }
    }
  )
})

it('lets the JS SDK decode clock skew and correct its signing offset for the next request', async () => {
  const { app, wasHandled } = await buildApp(false)
  const address = app.server.address() as AddressInfo
  const client = new S3Client({
    endpoint: `http://127.0.0.1:${address.port}`,
    forcePathStyle: true,
    region: credentials.region,
    credentials,
    systemClockOffset: 60 * 60 * 1000,
    maxAttempts: 1,
  })
  try {
    await expect(
      client.send(new GetObjectCommand({ Bucket: 'bucket', Key: 'object' }))
    ).rejects.toMatchObject({
      name: 'RequestTimeTooSkewed',
      message: "The difference between the request time and the server's time is too large.",
      ServerTime: expect.any(String),
      $metadata: { httpStatusCode: 403 },
    })
    expect(wasHandled()).toBe(false)
    expect(Math.abs(client.config.systemClockOffset)).toBeLessThan(5000)

    const result = await client.send(new GetObjectCommand({ Bucket: 'bucket', Key: 'object' }))
    await result.Body?.transformToString()
    expect(result.$metadata.httpStatusCode).toBe(204)
    expect(result.$metadata.attempts).toBe(1)
    expect(wasHandled()).toBe(true)
    expect(Math.abs(client.config.systemClockOffset)).toBeLessThan(5000)
  } finally {
    client.destroy()
    await app.close()
  }
})

describe('SignatureV4 plugin session token secrets', () => {
  const internalPath = '/bucket/object'
  const sessionToken = 'session-jwt'

  function signWithSessionToken(secretAccessKey: string) {
    return createRawSignatureV4Signer(
      {
        ...credentials,
        accessKeyId: 'tenant-id',
        secretAccessKey,
        sessionToken,
      },
      { method: 'GET' }
    )(`${forwardedPrefix}${internalPath}`)
  }

  it.each([
    { name: 'tenantId', secret: 'tenant-id' },
    { name: 'anon key', secret: 'anon-key' },
  ])('verifies a session token request signed with the $name as secret', async ({ secret }) => {
    const signedRequest = await signWithSessionToken(secret)
    const { app, wasHandled } = await buildApp(true)

    try {
      const response = await sendRequest(app, signedRequest, internalPath)

      expect(response.statusCode).toBe(204)
      expect(wasHandled()).toBe(true)
      expect(verifyJwtMock).toHaveBeenCalledWith(sessionToken, 'jwt-secret', null, 'tenant-id')
      expect(verifyJwtWithCacheMock).not.toHaveBeenCalled()
    } finally {
      await app.close()
    }
  })

  it.each([
    { jwtCachingEnabled: false, label: 'disabled' },
    { jwtCachingEnabled: true, label: 'enabled' },
  ])(
    'verifies a session token with the expected verifier when JWT caching is $label',
    async ({ jwtCachingEnabled }) => {
      const signedRequest = await signWithSessionToken('anon-key')
      const { app, wasHandled } = await buildApp(true, { jwtCachingEnabled })
      const expectedMock = jwtCachingEnabled ? verifyJwtWithCacheMock : verifyJwtMock
      const unusedMock = jwtCachingEnabled ? verifyJwtMock : verifyJwtWithCacheMock

      try {
        const response = await sendRequest(app, signedRequest, internalPath)

        expect(response.statusCode).toBe(204)
        expect(wasHandled()).toBe(true)
        expect(expectedMock).toHaveBeenCalledWith(sessionToken, 'jwt-secret', null, 'tenant-id')
        expect(unusedMock).not.toHaveBeenCalled()
      } finally {
        await app.close()
      }
    }
  )

  it.each([
    { jwtCachingEnabled: false, label: 'disabled' },
    { jwtCachingEnabled: true, label: 'enabled' },
  ])(
    'rejects a session token request with AccessDenied when JWT verification fails and JWT caching is $label',
    async ({ jwtCachingEnabled }) => {
      const signedRequest = await signWithSessionToken('anon-key')
      const { app, wasHandled } = await buildApp(true, { jwtCachingEnabled })
      const { ERRORS } = await import('@internal/errors')
      const expectedMock = jwtCachingEnabled ? verifyJwtWithCacheMock : verifyJwtMock
      const unusedMock = jwtCachingEnabled ? verifyJwtMock : verifyJwtWithCacheMock
      expectedMock.mockRejectedValueOnce(
        ERRORS.AccessDenied('JWT subject does not match the tenant')
      )

      try {
        const response = await sendRequest(app, signedRequest, internalPath)

        expect(response.statusCode).toBe(403)
        expect(response.body).toContain('<Code>AccessDenied</Code>')
        expect(wasHandled()).toBe(false)
        expect(expectedMock).toHaveBeenCalledWith(sessionToken, 'jwt-secret', null, 'tenant-id')
        expect(unusedMock).not.toHaveBeenCalled()
      } finally {
        await app.close()
      }
    }
  )

  it('rejects a session token request signed with an unknown secret', async () => {
    const signedRequest = await signWithSessionToken('unknown-secret')
    const { app, wasHandled } = await buildApp(true)

    try {
      const response = await sendRequest(app, signedRequest, internalPath)

      expect(response.statusCode).toBe(403)
      expect(response.body).toContain('<Code>SignatureDoesNotMatch</Code>')
      expect(wasHandled()).toBe(false)
    } finally {
      await app.close()
    }
  })

  it('verifies a tenantId-signed request for a tenant without an anon key', async () => {
    getTenantConfigMock.mockResolvedValue({ anonKey: undefined })
    const signedRequest = await signWithSessionToken('tenant-id')
    const { app, wasHandled } = await buildApp(true, { isMultitenant: true })

    try {
      const response = await sendRequest(app, signedRequest, internalPath)

      expect(response.statusCode).toBe(204)
      expect(wasHandled()).toBe(true)
      expect(getTenantConfigMock).toHaveBeenCalledWith('tenant-id')
    } finally {
      await app.close()
    }
  })
})

describe('SignatureV4 plugin signedHeaders decoration', () => {
  it('exposes exactly the signed header names, lowercased, on request.signedHeaders', async () => {
    const internalPath = '/bucket/object'
    const signedRequest = await signRawPath(`${forwardedPrefix}${internalPath}`)
    const { app, getSignedHeaders } = await buildApp(true)

    try {
      const response = await sendRequest(app, signedRequest, internalPath)

      expect(response.statusCode).toBe(204)
      // Authorization-header signing always covers host, x-amz-date, and
      // x-amz-content-sha256 (unlike a presigned URL, which can minimize
      // SignedHeaders down to just `host`).
      expect(getSignedHeaders()).toEqual(new Set(['host', 'x-amz-date', 'x-amz-content-sha256']))
    } finally {
      await app.close()
    }
  })

  it('does not include an unsigned header that was merely attached to the request', async () => {
    const internalPath = '/bucket/object'
    const signedRequest = await signRawPath(`${forwardedPrefix}${internalPath}`)
    const { app, getSignedHeaders } = await buildApp(true)

    try {
      const response = await sendRequest(app, signedRequest, internalPath, {
        'x-amz-copy-source': '/other-bucket/secret',
      })

      expect(response.statusCode).toBe(204)
      const signedHeaders = getSignedHeaders()
      expect(signedHeaders?.has('host')).toBe(true)
      expect(signedHeaders?.has('x-amz-copy-source')).toBe(false)
    } finally {
      await app.close()
    }
  })
})

async function sendStreamingPut(
  app: ReturnType<typeof Fastify>,
  path: string,
  headers: Record<string, string>,
  writeBody: (req: ReturnType<typeof httpRequest>) => void
) {
  const address = app.server.address() as AddressInfo

  return await new Promise<{ body: string; statusCode: number | undefined }>((resolve, reject) => {
    const req = httpRequest(
      {
        host: '127.0.0.1',
        port: address.port,
        method: 'PUT',
        path,
        headers,
      },
      (response) => {
        const chunks: Buffer[] = []
        response.on('data', (chunk) => chunks.push(Buffer.from(chunk)))
        response.on('end', () => {
          resolve({
            body: Buffer.concat(chunks).toString('utf8'),
            statusCode: response.statusCode,
          })
        })
      }
    )
    req.on('error', reject)
    writeBody(req)
  })
}

describe('SignatureV4 plugin aws-chunked chunk sizes', () => {
  const signPut = createRawSignatureV4Signer(credentials, { method: 'PUT' })

  it('accepts a single STREAMING-UNSIGNED-PAYLOAD-TRAILER chunk larger than 8 MiB', async () => {
    const payloadSize = 9 * 1024 * 1024
    const slice = Buffer.alloc(64 * 1024, 0x42)
    const expectedHash = createHash('sha256')
    let checksum = 0
    for (let offset = 0; offset < payloadSize; offset += slice.length) {
      const piece = slice.subarray(0, Math.min(slice.length, payloadSize - offset))
      expectedHash.update(piece)
      checksum = crc32(piece, checksum)
    }
    const crc32Bytes = Buffer.alloc(4)
    crc32Bytes.writeUInt32BE(checksum >>> 0, 0)
    const headerFrame = Buffer.from(`${payloadSize.toString(16)}\r\n`)
    const footerFrame = Buffer.from(
      `\r\n0\r\nx-amz-checksum-crc32:${crc32Bytes.toString('base64')}\r\n\r\n`
    )
    const signed = await signPut('/bucket/object', {
      'content-encoding': 'aws-chunked',
      'content-type': 'application/octet-stream',
      'content-length': String(headerFrame.length + payloadSize + footerFrame.length),
      'x-amz-content-sha256': 'STREAMING-UNSIGNED-PAYLOAD-TRAILER',
      'x-amz-decoded-content-length': String(payloadSize),
      'x-amz-trailer': 'x-amz-checksum-crc32',
    })
    const { app, wasHandled, decodedUploadBytes, decodedUploadSha256 } = await buildApp(false)

    try {
      const response = await sendStreamingPut(app, '/bucket/object', signed.headers, (req) => {
        req.write(headerFrame)
        for (let offset = 0; offset < payloadSize; offset += slice.length) {
          req.write(slice.subarray(0, Math.min(slice.length, payloadSize - offset)))
        }
        req.end(footerFrame)
      })

      expect(response.statusCode, response.body).toBe(204)
      expect(wasHandled()).toBe(true)
      expect(decodedUploadBytes()).toBe(payloadSize)
      expect(decodedUploadSha256()).toBe(expectedHash.digest('hex'))
    } finally {
      await app.close()
    }
  })

  it.each([
    'STREAMING-AWS4-HMAC-SHA256-PAYLOAD',
    'STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER',
  ] as const)('keeps the 8 MiB chunk cap for signed %s uploads', async (streamingAlgorithm) => {
    const oversizedChunk = MAX_SIGNED_STREAMING_CHUNK_SIZE + 1
    const signed = await signPut('/bucket/object', {
      'content-encoding': 'aws-chunked',
      'content-type': 'application/octet-stream',
      'x-amz-content-sha256': streamingAlgorithm,
      'x-amz-decoded-content-length': String(oversizedChunk),
      ...(streamingAlgorithm.endsWith('-TRAILER') && {
        'x-amz-trailer': 'x-amz-checksum-crc32',
      }),
    })
    const { app, wasHandled } = await buildApp(false)

    try {
      const response = await sendStreamingPut(app, '/bucket/object', signed.headers, (req) => {
        req.end(`${oversizedChunk.toString(16)};chunk-signature=${'0'.repeat(64)}\r\n`)
      })

      expect(response.statusCode, response.body).toBe(413)
      expect(response.body).toContain('<Code>EntityTooLarge</Code>')
      expect(response.body).toContain(`The chunk exceeded ${MAX_SIGNED_STREAMING_CHUNK_SIZE} bytes`)
      expect(wasHandled()).toBe(false)
    } finally {
      await app.close()
    }
  })

  it('rejects an unsigned streaming chunk header exceeding MAX_UNSIGNED_STREAMING_CHUNK_SIZE with 413 EntityTooLarge', async () => {
    const oversizedHeader = `${(MAX_UNSIGNED_STREAMING_CHUNK_SIZE + 1).toString(16)}\r\n`
    const signed = await signPut('/bucket/object', {
      'content-encoding': 'aws-chunked',
      'content-type': 'application/octet-stream',
      'x-amz-content-sha256': 'STREAMING-UNSIGNED-PAYLOAD-TRAILER',
      'x-amz-decoded-content-length': String(MAX_UNSIGNED_STREAMING_CHUNK_SIZE + 1),
      'x-amz-trailer': 'x-amz-checksum-crc32',
    })
    const { app, wasHandled } = await buildApp(false)

    try {
      const response = await sendStreamingPut(app, '/bucket/object', signed.headers, (req) => {
        req.end(oversizedHeader)
      })

      expect(response.statusCode, response.body).toBe(413)
      expect(response.body).toContain('<Code>EntityTooLarge</Code>')
      expect(response.body).toContain(
        `The chunk exceeded ${MAX_UNSIGNED_STREAMING_CHUNK_SIZE} bytes`
      )
      expect(wasHandled()).toBe(false)
    } finally {
      await app.close()
    }
  })
})
