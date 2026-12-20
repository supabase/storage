import { createHash, createHmac } from 'node:crypto'
import { createServer, request as httpRequest, type IncomingHttpHeaders } from 'node:http'
import { type AddressInfo } from 'node:net'
import { HeadObjectCommand, PutObjectCommand, S3Client } from '@aws-sdk/client-s3'
import { Hash } from '@smithy/hash-node'
import { HttpRequest } from '@smithy/protocol-http'
import { SignatureV4 as ClientSignatureV4 } from '@smithy/signature-v4'
import {
  EMPTY_SHA256_HASH,
  SignatureV4,
  SignatureV4Service,
} from '@storage/protocols/s3/signature-v4'
import { createRawSignatureV4Signer } from '../../../test/utils/signature-v4'

const credentials = {
  accessKeyId: 'access-key',
  secretAccessKey: 'secret-key',
  region: 'us-east-1',
  service: SignatureV4Service.S3,
}

const verifier = new SignatureV4({
  enforceRegion: false,
  credentials: {
    accessKey: credentials.accessKeyId,
    secretKey: credentials.secretAccessKey,
    region: credentials.region,
    service: credentials.service,
  },
})

type SignedRequest = {
  method: string
  path: string
  query: Record<string, string>
  headers: Record<string, string>
}

type AwsRequest = Omit<SignedRequest, 'query'> & {
  query?: Record<string, string | string[] | null>
}

const forwardedPrefix = '/storage/v1'

async function signWithAwsClient(command: HeadObjectCommand | PutObjectCommand) {
  let signedRequest: SignedRequest | undefined
  const client = new S3Client({
    endpoint: `http://storage.test${forwardedPrefix}`,
    forcePathStyle: true,
    region: credentials.region,
    credentials,
    requestHandler: {
      handle: async (request: AwsRequest) => {
        signedRequest = {
          method: request.method,
          path: request.path,
          query: Object.fromEntries(
            Object.entries(request.query ?? {}).map(([key, value]) => [
              key,
              Array.isArray(value) ? value.join(',') : (value ?? ''),
            ])
          ),
          headers: request.headers,
        }

        return {
          response: {
            statusCode: 200,
            headers: {},
          },
        }
      },
    },
  })

  try {
    await client.send(command)
  } finally {
    client.destroy()
  }

  if (!signedRequest) {
    throw new Error('AWS client did not produce a signed request')
  }

  return signedRequest
}

async function signWithExplicitSignableHeaders(options: {
  path: string
  headers: Record<string, string>
  signableHeaders: string[]
}): Promise<SignedRequest> {
  const signer = new ClientSignatureV4({
    credentials,
    region: credentials.region,
    service: credentials.service,
    sha256: Hash.bind(null, 'sha256'),
    uriEscapePath: false,
  })

  const signed = await signer.sign(
    new HttpRequest({
      protocol: 'http:',
      hostname: 'storage.test',
      method: 'PUT',
      path: options.path,
      query: {},
      headers: { host: 'storage.test', ...options.headers },
    }),
    { signableHeaders: new Set(options.signableHeaders) }
  )

  return {
    method: signed.method,
    path: signed.path,
    query: {},
    headers: signed.headers as Record<string, string>,
  }
}

function requestTarget(request: SignedRequest) {
  const path = request.path.slice(forwardedPrefix.length)
  const query = Object.entries(request.query)
    .map(([key, value]) => `${encodeURIComponent(key)}=${encodeURIComponent(value)}`)
    .join('&')

  return query ? `${path}?${query}` : path
}

const signRawPath = createRawSignatureV4Signer(credentials)

describe('SignatureV4 timestamp and expiration parsing', () => {
  const longDate = '20261009T120000Z'
  const credential = 'access-key/20261009/us-east-1/s3/aws4_request'
  const headers = {
    authorization: `AWS4-HMAC-SHA256 Credential=${credential}, SignedHeaders=host;x-amz-date, Signature=signature`,
    'x-amz-date': longDate,
  }
  const query = {
    'X-Amz-Credential': credential,
    'X-Amz-SignedHeaders': 'host',
    'X-Amz-Signature': 'signature',
    'X-Amz-Date': longDate,
    'X-Amz-Expires': '60',
  }

  beforeEach(() => {
    vi.useFakeTimers({ toFake: ['Date'] })
    vi.setSystemTime(new Date('2026-10-09T12:00:00Z'))
  })
  afterEach(() => vi.useRealTimers())

  it.each([
    undefined,
    null,
    60,
    '',
    '0',
    '-1',
    '604801',
    '60seconds',
    '60.5',
    '1e2',
    '060',
    '+60',
    ' 60',
    '60\n',
    'Infinity',
    '9'.repeat(400),
    ['60', '60'],
  ])('rejects non-canonical or unsupported query expiration %j', (expires) => {
    expect(() => SignatureV4.parseQuerySignature({ ...query, 'X-Amz-Expires': expires })).toThrow(
      expect.objectContaining({ code: 'InvalidSignature' })
    )
  })

  describe.each(['header', 'query'] as const)('%s dates', (mode) => {
    it.each([
      undefined,
      '',
      'invalid',
      '2026-10-09T12:00:00Z',
      '20261009T120000Z\n',
      '20261009T120000+0000',
      '20261309T120000Z',
      '20261000T120000Z',
      '20260230T120000Z',
      '20260229T120000Z',
      '20261009T240000Z',
      '20261009T126000Z',
      '20261009T120060Z',
      '999999999T120000Z',
      ['20261009T120000Z', '20261009T120000Z'],
    ])('rejects malformed or normalized timestamps %j', (date) => {
      expect(() =>
        mode === 'header'
          ? SignatureV4.parseAuthorizationHeader({ ...headers, 'x-amz-date': date })
          : SignatureV4.parseQuerySignature({ ...query, 'X-Amz-Date': date })
      ).toThrow(expect.objectContaining({ code: 'InvalidSignature' }))
    })
  })

  it.each(['1', '604800'])('accepts query expiration at the supported bound %s', (expires) => {
    expect(SignatureV4.parseQuerySignature({ ...query, 'X-Amz-Expires': expires }).longDate).toBe(
      longDate
    )
  })

  it('accepts a real leap-day timestamp', () => {
    vi.setSystemTime(new Date('2028-02-29T12:00:00Z'))
    expect(
      SignatureV4.parseAuthorizationHeader({ ...headers, 'x-amz-date': '20280229T120000Z' })
        .longDate
    ).toBe('20280229T120000Z')
  })
})

function definedHeaders(headers: IncomingHttpHeaders) {
  const result: Record<string, string | string[]> = {}
  for (const [name, value] of Object.entries(headers)) {
    if (value !== undefined) {
      result[name] = value
    }
  }
  return result
}

describe('SignatureV4 verification', () => {
  it.each([
    { method: 'GET', length: '0', expected: true },
    { method: 'HEAD', length: '0', expected: true },
    { method: 'DELETE', length: '0', expected: true },
    { method: 'OPTIONS', length: '0', expected: true },
    { method: 'GET', length: '1', expected: false },
    { method: 'PUT', length: '0', expected: true },
    { method: 'GET', length: '0', transferEncoding: 'gzip, chunked', expected: false },
  ])(
    'verifies $method after a proxy removes signed Content-Length: $length (transfer-encoding=$transferEncoding): $expected',
    async ({ method, length, transferEncoding, expected }) => {
      const sign = createRawSignatureV4Signer(credentials, { method })
      const signed = await sign('/bucket/object', { 'content-length': length })
      const signature = SignatureV4.parseAuthorizationHeader(signed.headers)
      const request = { url: signed.path, method, headers: signed.headers }
      expect(signature.signedHeaders).toContain('content-length')
      await expect(verifier.verify(signature, request)).resolves.toBe(true)

      const forwardedHeaders = { ...signed.headers }
      delete forwardedHeaders['content-length']
      if (transferEncoding) forwardedHeaders['transfer-encoding'] = transferEncoding
      await expect(
        verifier.verify(signature, { ...request, headers: forwardedHeaders })
      ).resolves.toBe(expected)
      expect(forwardedHeaders).not.toHaveProperty('content-length')
    }
  )

  it('does not recover missing signed metadata as the string "undefined"', async () => {
    const signed = await signRawPath('/bucket/object', {
      'content-length': '0',
      'x-amz-meta-label': 'undefined',
    })
    const signature = SignatureV4.parseAuthorizationHeader(signed.headers)
    const request = { url: signed.path, method: signed.method, headers: { ...signed.headers } }
    expect(signature.signedHeaders).toContain('x-amz-meta-label')
    await expect(verifier.verify(signature, request)).resolves.toBe(true)

    delete request.headers['content-length']
    await expect(verifier.verify(signature, request)).resolves.toBe(true)

    delete request.headers['x-amz-meta-label']
    await expect(verifier.verify(signature, request)).resolves.toBe(false)
  })

  it.each(['request', 'POST policy'] as const)(
    'rejects a mismatched credential scope date for %s authentication',
    async (mode) => {
      const clientSignature = {
        credentials: {
          accessKey: credentials.accessKeyId,
          shortDate: '20261008',
          region: credentials.region,
          service: credentials.service,
        },
        signature: 'invalid-signature',
        signedHeaders: ['host'],
        longDate: '20261009T120000Z',
      }
      const policy = Buffer.from(
        JSON.stringify({ expiration: '2030-01-01T00:00:00Z', conditions: [] })
      ).toString('base64')
      const verification = () =>
        mode === 'POST policy'
          ? verifier.verifyPostPolicySignature(clientSignature, policy)
          : verifier.verify(clientSignature, {
              url: '/bucket/object',
              headers: { host: 'storage.test' },
              method: 'GET',
            })

      await expect(async () => verification()).rejects.toMatchObject({
        code: 'InvalidSignature',
        message: 'Credential scope date does not match request date',
      })
    }
  )

  it.each([
    'annual  report',
    '  annual report  ',
    'annual\t \treport',
    'annual\treport  2026',
    'annual report',
  ])('verifies an AWS-signed upload with metadata %j', async (description) => {
    const signedRequest = await signWithAwsClient(
      new PutObjectCommand({
        Bucket: 'bucket',
        Key: 'object',
        Body: 'content',
        Metadata: { description },
      })
    )
    const clientSignature = SignatureV4.parseAuthorizationHeader(signedRequest.headers)

    await expect(
      verifier.verify(clientSignature, {
        url: requestTarget(signedRequest),
        prefix: forwardedPrefix,
        headers: signedRequest.headers,
        method: signedRequest.method,
        query: signedRequest.query,
      })
    ).resolves.toBe(true)

    expect(signedRequest.headers['x-amz-meta-description']).toBe(description)
    await expect(
      verifier.verify(clientSignature, {
        url: requestTarget(signedRequest),
        prefix: forwardedPrefix,
        headers: { ...signedRequest.headers, 'x-amz-meta-description': 'different report' },
        method: signedRequest.method,
        query: signedRequest.query,
      })
    ).resolves.toBe(false)
  })

  it('verifies AWS SDK metadata whitespace over HTTP without changing the received value', async () => {
    const description = 'annual  report'
    let receivedDescription: string | string[] | undefined
    let verificationError: unknown
    const server = createServer((request, response) => {
      void (async () => {
        const headers = definedHeaders(request.headers)
        receivedDescription = headers['x-amz-meta-description']
        const target = new URL(request.url ?? '/', 'http://localhost')
        const isVerified = await verifier.verify(SignatureV4.parseAuthorizationHeader(headers), {
          url: (request.url ?? '').slice(forwardedPrefix.length),
          prefix: forwardedPrefix,
          headers,
          method: request.method ?? 'PUT',
          query: Object.fromEntries(target.searchParams),
          body: request,
        })
        request.resume()
        response.writeHead(isVerified ? 200 : 403)
        response.end()
      })().catch((error: unknown) => {
        verificationError = error
        response.writeHead(500)
        response.end()
      })
    })
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))

    const address = server.address() as AddressInfo
    const client = new S3Client({
      endpoint: `http://127.0.0.1:${address.port}${forwardedPrefix}`,
      forcePathStyle: true,
      region: credentials.region,
      credentials,
      maxAttempts: 1,
    })
    try {
      const result = await client.send(
        new PutObjectCommand({
          Bucket: 'bucket',
          Key: 'object',
          Body: 'content',
          Metadata: { description },
        })
      )
      expect(verificationError).toBeUndefined()
      expect(result.$metadata.httpStatusCode).toBe(200)
      expect(receivedDescription).toBe(description)
    } finally {
      client.destroy()
      await new Promise<void>((resolve, reject) => {
        server.close((error) => (error ? reject(error) : resolve()))
      })
    }
  })

  it.each([
    {
      name: 'parent segment without a query string',
      key: 'folder/../object',
      prefix: forwardedPrefix,
      versionId: undefined,
    },
    {
      name: 'parent segment with a query string and trailing-slash prefix',
      key: 'folder/../object',
      prefix: `${forwardedPrefix}/`,
      versionId: 'version-1',
    },
    {
      name: 'current segment without a query string',
      key: 'folder/./object',
      prefix: forwardedPrefix,
      versionId: undefined,
    },
  ])('verifies an AWS-signed dot-segment path with a $name', async ({ key, prefix, versionId }) => {
    const signedRequest = await signWithAwsClient(
      new HeadObjectCommand({ Bucket: 'bucket', Key: key, VersionId: versionId })
    )
    const clientSignature = SignatureV4.parseAuthorizationHeader(signedRequest.headers)

    await expect(
      verifier.verify(clientSignature, {
        url: requestTarget(signedRequest),
        prefix,
        headers: signedRequest.headers,
        method: signedRequest.method,
        query: signedRequest.query,
      })
    ).resolves.toBe(true)
  })

  it.each([
    {
      name: 'literal parent segment',
      parentSegment: '..',
    },
    {
      name: 'uppercase encoded parent segment',
      parentSegment: '%2E%2E',
    },
    {
      name: 'lowercase encoded parent segment',
      parentSegment: '%2e%2e',
    },
    {
      name: 'literal dot followed by an encoded dot',
      parentSegment: '.%2E',
    },
    {
      name: 'encoded dot followed by a literal dot',
      parentSegment: '%2E.',
    },
  ])('binds signatures to the raw path for a $name', async ({ parentSegment }) => {
    const requestPath = `/bucket/folder/${parentSegment}/object`
    const exactRequest = await signRawPath(`${forwardedPrefix}${requestPath}`)
    const exactSignature = SignatureV4.parseAuthorizationHeader(exactRequest.headers)

    await expect(
      verifier.verify(exactSignature, {
        url: requestPath,
        prefix: forwardedPrefix,
        headers: exactRequest.headers,
        method: exactRequest.method,
        query: {},
      })
    ).resolves.toBe(true)

    const normalizedRequest = await signRawPath(`${forwardedPrefix}/bucket/object`)
    const normalizedSignature = SignatureV4.parseAuthorizationHeader(normalizedRequest.headers)

    await expect(
      verifier.verify(normalizedSignature, {
        url: requestPath,
        prefix: forwardedPrefix,
        headers: normalizedRequest.headers,
        method: normalizedRequest.method,
        query: {},
      })
    ).resolves.toBe(false)
  })

  it('rejects a wrong-length signature instead of throwing', async () => {
    const signedRequest = await signWithAwsClient(
      new HeadObjectCommand({ Bucket: 'bucket', Key: 'object' })
    )
    const clientSignature = SignatureV4.parseAuthorizationHeader(signedRequest.headers)

    await expect(
      verifier.verify(
        { ...clientSignature, signature: 'abc' },
        {
          url: requestTarget(signedRequest),
          prefix: forwardedPrefix,
          headers: signedRequest.headers,
          method: signedRequest.method,
          query: signedRequest.query,
        }
      )
    ).resolves.toBe(false)
  })

  it('verifies cache-control when a client explicitly signs it, and rejects a tampered value', async () => {
    const signedRequest = await signWithExplicitSignableHeaders({
      path: `${forwardedPrefix}/bucket/object`,
      headers: { 'cache-control': 'max-age=60' },
      signableHeaders: ['host', 'cache-control'],
    })
    const clientSignature = SignatureV4.parseAuthorizationHeader(signedRequest.headers)

    await expect(
      verifier.verify(clientSignature, {
        url: requestTarget(signedRequest),
        prefix: forwardedPrefix,
        headers: signedRequest.headers,
        method: signedRequest.method,
        query: signedRequest.query,
      })
    ).resolves.toBe(true)

    const tamperedRequest = {
      ...signedRequest,
      headers: { ...signedRequest.headers, 'cache-control': 'max-age=999999' },
    }

    await expect(
      verifier.verify(clientSignature, {
        url: requestTarget(tamperedRequest),
        prefix: forwardedPrefix,
        headers: tamperedRequest.headers,
        method: tamperedRequest.method,
        query: tamperedRequest.query,
      })
    ).resolves.toBe(false)
  })

  it('binds a signed header to the signature regardless of the case used in SignedHeaders', async () => {
    const clientSignature = {
      credentials: {
        accessKey: credentials.accessKeyId,
        shortDate: '20260818',
        region: credentials.region,
        service: credentials.service,
      },
      signature: '',
      signedHeaders: ['host', 'X-Amz-Copy-Source'],
      longDate: '20260818T000000Z',
    }

    const request = {
      url: `${forwardedPrefix}/bucket/object`,
      prefix: forwardedPrefix,
      method: 'PUT',
      query: {},
      headers: {
        host: 'storage.test',
        'x-amz-copy-source': '/other-bucket/secret-key',
      },
    }

    const { signatures } = await verifier.sign(clientSignature, request)
    clientSignature.signature = signatures[0]

    await expect(verifier.verify(clientSignature, request)).resolves.toBe(true)

    const tampered = {
      ...request,
      headers: { ...request.headers, 'x-amz-copy-source': '/victim-bucket/evil-key' },
    }

    await expect(verifier.verify(clientSignature, tampered)).resolves.toBe(false)
  })

  it('rejects a wrong-length POST policy signature instead of throwing', () => {
    const policy = Buffer.from(
      JSON.stringify({ expiration: '2030-01-01T00:00:00Z', conditions: [] })
    ).toString('base64')

    expect(
      verifier.verifyPostPolicySignature(
        {
          credentials: {
            accessKey: credentials.accessKeyId,
            shortDate: '20260818',
            region: credentials.region,
            service: credentials.service,
          },
          signature: 'abc',
          signedHeaders: [],
          longDate: '20260818T000000Z',
        },
        policy
      )
    ).toBe(false)
  })

  it('verifies a raw percent-encoded parent segment over HTTP', async () => {
    const rawPath = `${forwardedPrefix}/bucket/folder/%2E%2E/object`
    const signedRequest = await signRawPath(rawPath)
    let receivedTarget: string | undefined
    let verificationResult = false
    let verificationError: unknown

    const server = createServer((request, response) => {
      void (async () => {
        receivedTarget = request.url
        const headers = definedHeaders(request.headers)
        const clientSignature = SignatureV4.parseAuthorizationHeader(headers)
        const storageRequestTarget = (request.url ?? '').slice(forwardedPrefix.length)

        verificationResult = await verifier.verify(clientSignature, {
          url: storageRequestTarget,
          prefix: forwardedPrefix,
          headers,
          method: request.method ?? 'HEAD',
          query: {},
        })

        response.writeHead(verificationResult ? 204 : 403)
        response.end()
      })().catch((error: unknown) => {
        verificationError = error
        response.writeHead(500)
        response.end()
      })
    })

    await new Promise<void>((resolve) => {
      server.listen(0, '127.0.0.1', resolve)
    })

    try {
      const address = server.address() as AddressInfo
      const statusCode = await new Promise<number | undefined>((resolve, reject) => {
        const request = httpRequest(
          {
            host: '127.0.0.1',
            port: address.port,
            method: signedRequest.method,
            path: signedRequest.path,
            headers: signedRequest.headers,
          },
          (response) => {
            response.resume()
            response.on('end', () => resolve(response.statusCode))
          }
        )
        request.on('error', reject)
        request.end()
      })

      if (verificationError) {
        throw verificationError
      }
      expect(receivedTarget).toBe(rawPath)
      expect(verificationResult).toBe(true)
      expect(statusCode).toBe(204)
    } finally {
      await new Promise<void>((resolve, reject) => {
        server.close((error) => {
          if (error) {
            reject(error)
          } else {
            resolve()
          }
        })
      })
    }
  })

  it('verifies a root-path signature for an empty request target', async () => {
    const signedRequest = await signRawPath('/')
    const clientSignature = SignatureV4.parseAuthorizationHeader(signedRequest.headers)

    await expect(
      verifier.verify(clientSignature, {
        url: '',
        headers: signedRequest.headers,
        method: signedRequest.method,
        query: {},
      })
    ).resolves.toBe(true)
  })

  describe('Forwarded header host extraction', () => {
    const forwardedVerifier = new SignatureV4({
      enforceRegion: false,
      allowForwardedHeader: true,
      credentials: {
        accessKey: credentials.accessKeyId,
        secretKey: credentials.secretAccessKey,
        region: credentials.region,
        service: credentials.service,
      },
    })

    it.each<{
      name: string
      forwarded: string | string[]
      host?: string
    }>([
      {
        name: 'multi-hop unquoted host',
        forwarded: 'for=192.0.2.60;proto=http;host=storage.test, for=10.0.0.2;host="storage:5000"',
      },
      {
        name: 'optional whitespace before the element comma',
        forwarded:
          'for=192.0.2.60;proto=http;host=storage.test \t, for=10.0.0.2;host="storage:5000"',
      },
      {
        name: 'repeated Forwarded headers as an array',
        forwarded: [
          'for=192.0.2.60;proto=http;host=storage.test',
          'for=10.0.0.2;host="storage:5000"',
        ],
      },
      {
        name: 'case-insensitive Host parameter name and uppercase value',
        forwarded: 'for=192.0.2.60;Host=Storage.Test, for=10.0.0.2;host="storage:5000"',
      },
      {
        name: 'extension parameter suffixing host before the real host parameter',
        forwarded:
          'for=192.0.2.60;xhost=evil.test;host=storage.test, for=10.0.0.2;host="storage:5000"',
      },
      {
        name: 'first hop omitting host and second hop providing it',
        forwarded: 'for=192.0.2.60;proto=https, for=10.0.0.2;host=storage.test',
      },
      {
        name: 'quoted host with port',
        forwarded: 'for=192.0.2.60;host="storage.test:8443", for=10.0.0.2;host="storage:5000"',
        host: 'storage.test:8443',
      },
      {
        name: 'unquoted host with port',
        forwarded: 'for=192.0.2.60;host=storage.test:8443, for=10.0.0.2;host="storage:5000"',
        host: 'storage.test:8443',
      },
      {
        name: 'quoted host containing a comma',
        forwarded: 'for=192.0.2.60;host="storage,edge.test", for=10.0.0.2;host="storage:5000"',
        host: 'storage,edge.test',
      },
      {
        name: 'quoted host with escaped character',
        forwarded: 'for=192.0.2.60;host="stor\\age.test", for=10.0.0.2;host="storage:5000"',
      },
      {
        name: 'empty quoted host skipped for later hop',
        forwarded: 'for=192.0.2.60;host="", for=10.0.0.2;host=storage.test',
      },
      {
        name: 'malformed host skipped for later hop',
        forwarded: 'for=192.0.2.60;host="bad"junk, for=10.0.0.2;host=storage.test',
      },
      {
        name: 'whitespace-only quoted host skipped for later hop',
        forwarded: 'for=192.0.2.60;host=" ", for=10.0.0.2;host=storage.test',
      },
      {
        name: 'unquoted host with equals sign skipped for later hop',
        forwarded: 'for=192.0.2.60;host=temp=label, for=10.0.0.2;host=storage.test',
      },
    ])('verifies the first usable host pair for $name', async ({ forwarded, host }) => {
      const signedRequest = await signWithExplicitSignableHeaders({
        path: `${forwardedPrefix}/bucket/object`,
        headers: host ? { host } : {},
        signableHeaders: ['host'],
      })
      const clientSignature = SignatureV4.parseAuthorizationHeader(signedRequest.headers)

      await expect(
        forwardedVerifier.verify(clientSignature, {
          url: requestTarget(signedRequest),
          prefix: forwardedPrefix,
          headers: {
            ...signedRequest.headers,
            host: 'storage:5000',
            forwarded,
          },
          method: signedRequest.method,
          query: signedRequest.query,
        })
      ).resolves.toBe(true)
    })

    it.each([
      {
        name: 'mismatched host in Forwarded header',
        forwarded: 'for=192.0.2.60;host=other.test, for=10.0.0.2;host=storage.test',
        hostHeader: 'storage.test',
      },
      {
        name: 'malformed trailing token after unquoted host',
        forwarded: 'for=192.0.2.60;host=storage.test junk',
        hostHeader: 'storage:5000',
      },
      {
        name: 'malformed trailing token after quoted host',
        forwarded: 'for=192.0.2.60;host="storage.test"junk',
        hostHeader: 'storage:5000',
      },
      {
        name: 'unterminated quoted host',
        forwarded: 'for=192.0.2.60;host="storage.test',
        hostHeader: 'storage:5000',
      },
      {
        name: 'unterminated quoted host ending with escaped quote',
        forwarded: 'for=192.0.2.60;host="storage.test\\"',
        hostHeader: 'storage:5000',
      },
    ])('rejects $name', async ({ forwarded, hostHeader }) => {
      const signedRequest = await signWithExplicitSignableHeaders({
        path: `${forwardedPrefix}/bucket/object`,
        headers: {},
        signableHeaders: ['host'],
      })
      const clientSignature = SignatureV4.parseAuthorizationHeader(signedRequest.headers)

      await expect(
        forwardedVerifier.verify(clientSignature, {
          url: requestTarget(signedRequest),
          prefix: forwardedPrefix,
          headers: {
            ...signedRequest.headers,
            host: hostHeader,
            forwarded,
          },
          method: signedRequest.method,
          query: signedRequest.query,
        })
      ).resolves.toBe(false)
    })
  })
})

describe('SignatureV4 multiple secret candidates', () => {
  const fallbackSecret = 'fallback-secret-key'

  function multiSecretVerifier() {
    return new SignatureV4({
      enforceRegion: false,
      credentials: {
        accessKey: credentials.accessKeyId,
        secretKey: [credentials.secretAccessKey, fallbackSecret],
        region: credentials.region,
        service: credentials.service,
      },
    })
  }

  function deriveSigningKey(secret: string, shortDate: string, region: string, service: string) {
    const kDate = createHmac('sha256', `AWS4${secret}`).update(shortDate).digest()
    const kRegion = createHmac('sha256', kDate).update(region).digest()
    const kService = createHmac('sha256', kRegion).update(service).digest()
    return createHmac('sha256', kService).update('aws4_request').digest()
  }

  const signWithFallbackSecret = createRawSignatureV4Signer({
    ...credentials,
    secretAccessKey: fallbackSecret,
  })

  it.each([
    { name: 'primary', sign: signRawPath },
    { name: 'fallback', sign: signWithFallbackSecret },
  ])('verifies a request signed with the $name secret', async ({ sign }) => {
    const signedRequest = await sign('/bucket/object')
    const clientSignature = SignatureV4.parseAuthorizationHeader(signedRequest.headers)

    await expect(
      multiSecretVerifier().verify(clientSignature, {
        url: '/bucket/object',
        headers: signedRequest.headers,
        method: signedRequest.method,
        query: {},
      })
    ).resolves.toBe(true)
  })

  it('rejects a request signed with an unknown secret', async () => {
    const signWithUnknownSecret = createRawSignatureV4Signer({
      ...credentials,
      secretAccessKey: 'unknown-secret-key',
    })
    const signedRequest = await signWithUnknownSecret('/bucket/object')
    const clientSignature = SignatureV4.parseAuthorizationHeader(signedRequest.headers)

    await expect(
      multiSecretVerifier().verify(clientSignature, {
        url: '/bucket/object',
        headers: signedRequest.headers,
        method: signedRequest.method,
        query: {},
      })
    ).resolves.toBe(false)
  })

  it('validates chunk signatures with the secret that matched the seed signature', async () => {
    const signedRequest = await signWithFallbackSecret('/bucket/object')
    const clientSignature = SignatureV4.parseAuthorizationHeader(signedRequest.headers)
    const chunkVerifier = multiSecretVerifier()

    await expect(
      chunkVerifier.verify(clientSignature, {
        url: '/bucket/object',
        headers: signedRequest.headers,
        method: signedRequest.method,
        query: {},
      })
    ).resolves.toBe(true)

    const { shortDate, region, service } = clientSignature.credentials
    const chunkHash = createHash('sha256').update('chunk-data').digest('hex')
    const stringToSign = [
      'AWS4-HMAC-SHA256-PAYLOAD',
      clientSignature.longDate,
      `${shortDate}/${region}/${service}/aws4_request`,
      clientSignature.signature,
      EMPTY_SHA256_HASH,
      chunkHash,
    ].join('\n')

    const chunkSignature = (secret: string) =>
      createHmac('sha256', deriveSigningKey(secret, shortDate, region, service))
        .update(stringToSign)
        .digest('hex')

    expect(
      chunkVerifier.validateChunkSignature(
        clientSignature,
        chunkHash,
        chunkSignature(fallbackSecret)
      )
    ).toBe(true)
    expect(
      chunkVerifier.validateChunkSignature(
        clientSignature,
        chunkHash,
        chunkSignature(credentials.secretAccessKey)
      )
    ).toBe(false)
  })

  it('verifies a POST policy signed with the fallback secret', () => {
    const policy = Buffer.from(
      JSON.stringify({ expiration: '2030-01-01T00:00:00Z', conditions: [] })
    ).toString('base64')
    const shortDate = '20260818'

    const signature = createHmac(
      'sha256',
      deriveSigningKey(fallbackSecret, shortDate, credentials.region, credentials.service)
    )
      .update(policy)
      .digest('hex')

    expect(
      multiSecretVerifier().verifyPostPolicySignature(
        {
          credentials: {
            accessKey: credentials.accessKeyId,
            shortDate,
            region: credentials.region,
            service: credentials.service,
          },
          signature,
          signedHeaders: [],
          longDate: `${shortDate}T000000Z`,
        },
        policy
      )
    ).toBe(true)
  })
})

describe('SignatureV4 payload views, host casing, and chunk hex validation', () => {
  it('hashes only the ArrayBufferView slice when verifying a Buffer or Uint8Array body without x-amz-content-sha256', async () => {
    const backing = Buffer.from('prefix-payload-suffix')
    const slice = backing.subarray(7, 14)
    const signer = new ClientSignatureV4({
      credentials,
      region: credentials.region,
      service: credentials.service,
      sha256: Hash.bind(null, 'sha256'),
      applyChecksum: false,
      uriEscapePath: false,
    })

    const signed = await signer.sign(
      new HttpRequest({
        protocol: 'http:',
        hostname: 'storage.test',
        method: 'PUT',
        path: '/bucket/object',
        headers: { host: 'storage.test' },
        body: 'payload',
      })
    )
    const headers = signed.headers as Record<string, string>
    const clientSignature = SignatureV4.parseAuthorizationHeader(headers)

    await expect(
      verifier.verify(clientSignature, {
        url: signed.path,
        method: signed.method,
        headers,
        body: slice,
      })
    ).resolves.toBe(true)
  })

  it('lowercases x-forwarded-host when rewriting a non-default x-forwarded-port', async () => {
    const signer = new ClientSignatureV4({
      credentials,
      region: credentials.region,
      service: credentials.service,
      sha256: Hash.bind(null, 'sha256'),
      uriEscapePath: false,
    })

    const signed = await signer.sign(
      new HttpRequest({
        protocol: 'http:',
        hostname: 'storage.test',
        port: 9000,
        method: 'GET',
        path: '/bucket/object',
        headers: { host: 'storage.test:9000' },
      })
    )
    const headers: Record<string, string> = {
      ...(signed.headers as Record<string, string>),
      host: 'internal.local',
      'x-forwarded-host': 'Storage.Test:8080',
      'x-forwarded-port': '9000',
    }
    const clientSignature = SignatureV4.parseAuthorizationHeader(headers)

    await expect(
      verifier.verify(clientSignature, {
        url: signed.path,
        method: signed.method,
        headers,
      })
    ).resolves.toBe(true)
  })

  it('rejects a chunk signature with trailing non-hex characters', () => {
    const shortDate = '20260818'
    const clientSignature = {
      credentials: {
        accessKey: credentials.accessKeyId,
        shortDate,
        region: credentials.region,
        service: credentials.service,
      },
      signature: 'a'.repeat(64),
      signedHeaders: ['host'],
      longDate: `${shortDate}T120000Z`,
    }
    const chunkHash = createHash('sha256').update('chunk-data').digest('hex')
    const stringToSign = [
      'AWS4-HMAC-SHA256-PAYLOAD',
      clientSignature.longDate,
      `${shortDate}/${credentials.region}/${credentials.service}/aws4_request`,
      clientSignature.signature,
      EMPTY_SHA256_HASH,
      chunkHash,
    ].join('\n')
    const kDate = createHmac('sha256', `AWS4${credentials.secretAccessKey}`)
      .update(shortDate)
      .digest()
    const kRegion = createHmac('sha256', kDate).update(credentials.region).digest()
    const kService = createHmac('sha256', kRegion).update(credentials.service).digest()
    const signingKey = createHmac('sha256', kService).update('aws4_request').digest()
    const validChunkSig = createHmac('sha256', signingKey).update(stringToSign).digest('hex')

    expect(verifier.validateChunkSignature(clientSignature, chunkHash, validChunkSig)).toBe(true)
    expect(
      verifier.validateChunkSignature(clientSignature, chunkHash, `${validChunkSig}zzzz`)
    ).toBe(false)
  })
})
