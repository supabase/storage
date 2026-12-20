import { MultipartFile, MultipartValue } from '@fastify/multipart'
import { isJwtToken, signJWT, verifyJWT, verifyJWTWithCache } from '@internal/auth'
import { getJwtSecret, getTenantConfig, s3CredentialsManager } from '@internal/database'
import { ERRORS } from '@internal/errors'
import { ByteCounterStream } from '@internal/streams'
import { HashSpillWritable } from '@internal/streams/hash-stream'
import { ClientSignature, SignatureV4, SignatureV4Service } from '@storage/protocols/s3'
import { getContentLengthRange, parsePolicy } from '@storage/protocols/s3/policy'
import {
  ChunkSignatureV4Parser,
  V4StreamingAlgorithm,
} from '@storage/protocols/s3/signature-v4-stream'
import { FastifyInstance, FastifyRequest } from 'fastify'
import fastifyPlugin from 'fastify-plugin'
import { compose, pipeline, Readable } from 'stream'
import { getConfig } from '../../config'
import { enforceJwtRole } from './jwt'

const {
  anonKeyAsync,
  serviceKeyAsync,
  storageS3Region,
  isMultitenant,
  jwtCachingEnabled,
  requestAllowXForwardedPrefix,
  s3ProtocolPrefix,
  s3ProtocolAllowForwardedHeader,
  s3ProtocolEnforceRegion,
  s3ProtocolAccessKeyId,
  s3ProtocolAccessKeySecret,
  s3ProtocolNonCanonicalHostHeader,
  storagePublicUrl,
} = getConfig()

const parsedPublicUrl = storagePublicUrl ? new URL(storagePublicUrl) : undefined

type AWSRequest = FastifyRequest<{ Querystring: { 'X-Amz-Credential'?: string } }>

class BodyReplayStream extends ByteCounterStream {
  private started = false

  constructor(private readonly bodyHasher: HashSpillWritable) {
    super()
  }

  _read(size: number) {
    if (!this.started) {
      this.started = true
      // Wait for the parser to read before opening the spill or emitting read errors.
      const source = this.bodyHasher.toReadable({ autoCleanup: true })
      source.once('error', (error) => this.destroy(ERRORS.InternalError(error)))
      pipeline(source, this, () => {})
    }
    super._read(size)
  }
}

declare module 'fastify' {
  interface FastifyRequest {
    streamingSignatureV4?: ChunkSignatureV4Parser
    multiPartFileStream?: MultipartFile
    postPolicyContentLengthRange?: Readonly<{ min: number; max: number }>
    bodySha256: string
    signedHeaders?: Set<string>
    isPresignedAuth?: boolean
  }
}

export const signatureV4 = fastifyPlugin(
  async function (
    fastify: FastifyInstance,
    opts: {
      service?: SignatureV4Service
      allowBodyHash?: boolean
      skipIfJwtToken?: boolean
      enforceJwtRoles?: string[]
    } = {
      service: SignatureV4Service.S3,
      allowBodyHash: false,
      skipIfJwtToken: false,
      enforceJwtRoles: [],
    }
  ) {
    // Use preParsing when allowing to pre-calculate the sha256 of the body
    if (opts.allowBodyHash) {
      fastify.addHook('preParsing', async (request: AWSRequest, reply, bodyPayload) => {
        if (opts.skipIfJwtToken && isJwtToken(request.headers.authorization || '')) {
          return bodyPayload
        }

        const bodyHasher = new HashSpillWritable({
          alg: 'sha256',
          limitInMemoryBytes: 1024 * 1024 * 5, // 5MB
        })
        let replay: Readable | undefined

        const cleanup = async () => {
          reply.raw.off('close', onResponseClose)
          replay?.destroy()
          await bodyHasher.cleanup()
        }
        // A response can close while hashing is still writing the spill.
        // Remove the spill once hashing has settled, whichever happens last.
        const onResponseClose = () => {
          if (bodyHasher.writableFinished) void cleanup()
        }
        const onHashFinish = () => {
          if (reply.raw.destroyed) void cleanup()
        }
        reply.raw.once('close', onResponseClose)
        bodyHasher.once('finish', onHashFinish)

        try {
          await authorizeRequestSignV4(
            request,
            bodyPayload as Readable,
            SignatureV4Service.S3VECTORS,
            bodyHasher
          )
        } catch (error) {
          await cleanup()
          throw error
        }
        if (reply.raw.destroyed) {
          reply.hijack()
          await cleanup()
          return bodyPayload
        }
        if (!bodyHasher.writableFinished) return bodyPayload
        replay = new BodyReplayStream(bodyHasher)
        return replay
      })
    }

    // Use preHandler when not allowing to pre-calculate the sha256 of the body
    if (!opts.allowBodyHash) {
      fastify.addHook('preHandler', async (request: AWSRequest) => {
        await authorizeRequestSignV4(request, request.raw as Readable, SignatureV4Service.S3)
      })
    }

    if (opts.enforceJwtRoles) {
      fastify.register(enforceJwtRole, {
        roles: opts.enforceJwtRoles,
      })
    }
  },
  { name: 'auth-signature-v4' }
)

/**
 * Authorize incoming request with Signature V4
 *
 * @param request
 * @param body
 * @param service
 * @param byteHasherStream
 */
async function authorizeRequestSignV4(
  request: AWSRequest,
  body: string | Buffer | Readable,
  service: SignatureV4Service,
  byteHasherStream?: HashSpillWritable
) {
  const { clientSignature, isPresignedAuth } = await extractSignature(request)
  request.isPresignedAuth = isPresignedAuth

  const sessionToken = clientSignature.sessionToken

  const {
    signature: signatureV4,
    claims,
    token,
  } = await createServerSignature(request.tenantId, clientSignature, service, !!byteHasherStream)

  let storagePrefix = s3ProtocolPrefix
  if (requestAllowXForwardedPrefix && typeof request.headers['x-forwarded-prefix'] === 'string') {
    storagePrefix = request.headers['x-forwarded-prefix']
  }

  const hashStreamComposer =
    byteHasherStream &&
    Object.assign(compose(new ByteCounterStream(1024 * 1024 * 20), byteHasherStream), {
      digestHex: byteHasherStream.digestHex.bind(byteHasherStream),
    })

  const isVerified = await signatureV4.verify(clientSignature, {
    url: request.url,
    body,
    headers: request.headers as Record<string, string | string[]>,
    method: request.method,
    query: request.query as Record<string, string>,
    prefix: storagePrefix,
    payloadHasher: hashStreamComposer,
    bucket: (request.params as Record<string, string | undefined>)?.Bucket,
  })

  if (!isVerified && !sessionToken) {
    throw ERRORS.SignatureDoesNotMatch(
      'The request signature we calculated does not match the signature you provided. Check your key and signing method.'
    )
  }

  if (!isVerified && sessionToken) {
    throw ERRORS.SignatureDoesNotMatch(
      'The request signature we calculated does not match the signature you provided, Check your credentials. ' +
        'The session token should be a valid JWT token'
    )
  }

  const { secret: jwtSecret, jwks } = await getJwtSecret(request.tenantId)

  if (!token) {
    if (!claims) {
      throw ERRORS.AccessDenied('Missing claims')
    }

    const jwt = await signJWT(claims, jwtSecret, '5m')

    request.isAuthenticated = true
    request.jwt = jwt
    request.jwtPayload = claims
    request.owner = claims.sub
  } else {
    const payload = await (jwtCachingEnabled
      ? verifyJWTWithCache(token, jwtSecret, jwks || null, request.tenantId)
      : verifyJWT(token, jwtSecret, jwks || null, request.tenantId))
    request.isAuthenticated = true
    request.jwt = token
    request.jwtPayload = payload
    request.owner = payload.sub
  }

  if (clientSignature.policy) {
    // Multipart fields keep changing as the file is parsed. Retain the range
    // from the policy whose signature and conditions were verified above.
    const range = getContentLengthRange(parsePolicy(clientSignature.policy.raw))
    request.postPolicyContentLengthRange = range ? Object.freeze(range) : undefined
  }

  if (SignatureV4.isChunkedUpload(request.headers)) {
    request.streamingSignatureV4 = createStreamingSignatureV4Parser({
      signatureV4,
      streamAlgorithm: request.headers['x-amz-content-sha256'] as V4StreamingAlgorithm,
      clientSignature,
      trailers: request.headers['x-amz-trailer'] as string,
    })
  }

  request.signedHeaders = new Set(clientSignature.signedHeaders.map((h) => h.toLowerCase()))
}

async function extractSignature(
  req: AWSRequest
): Promise<{ clientSignature: ClientSignature; isPresignedAuth: boolean }> {
  const authorization = req.headers.authorization

  // Only treat the Authorization header as an S3 signature when it actually
  // carries one. A presigned request can pick up an unrelated Authorization
  // header which must not override a valid query-string signature.
  if (typeof authorization === 'string' && authorization.startsWith('AWS4-HMAC-SHA256 ')) {
    return {
      clientSignature: SignatureV4.parseAuthorizationHeader(req.headers),
      isPresignedAuth: false,
    }
  }

  if (typeof req.query['X-Amz-Credential'] === 'string') {
    return {
      clientSignature: SignatureV4.parseQuerySignature(req.query),
      isPresignedAuth: true,
    }
  }

  if (typeof req.isMultipart === 'function' && req.isMultipart()) {
    const formData = new FormData()
    const data = await req.file({
      limits: {
        fields: 20,
        files: 1,
        fileSize: 5 * (1024 * 1024 * 1024),
      },
    })

    const fields = data?.fields
    if (data && fields) {
      for (const key in fields) {
        if (!Object.prototype.hasOwnProperty.call(fields, key)) {
          continue
        }
        const entry = fields[key]
        const entries = Array.isArray(entry) ? entry : [entry]
        for (const item of entries) {
          const field = item as MultipartValue<string | Blob>
          if (field && field.type === 'field' && field.fieldname !== 'file') {
            formData.append(key, field.value)
          }
        }
      }
      // Busboy keeps adding parts that follow the file to this object; keep the
      // fields the policy was verified against.
      data.fields = { ...fields }
    }
    // Assign the multipartFileStream for later use
    req.multiPartFileStream = data
    return {
      clientSignature: SignatureV4.parseMultipartSignature(formData),
      isPresignedAuth: false,
    }
  }

  throw ERRORS.AccessDenied('Missing signature')
}

async function createServerSignature(
  tenantId: string,
  clientSignature: ClientSignature,
  awsService = SignatureV4Service.S3,
  allowBodyHash = false
) {
  const awsRegion = storageS3Region

  if (clientSignature?.sessionToken) {
    const tenantAnonKey = isMultitenant
      ? (await getTenantConfig(tenantId)).anonKey
      : await anonKeyAsync

    // The session token is the real credential (verified as a JWT after the
    // signature check). The signing secret is the tenantId itself, or the
    // anon key for backwards compatibility.
    const secretKeys = [tenantId]
    if (tenantAnonKey) {
      secretKeys.push(tenantAnonKey)
    }

    const signature = new SignatureV4({
      enforceRegion: s3ProtocolEnforceRegion,
      allowForwardedHeader: s3ProtocolAllowForwardedHeader,
      allowBodyHashing: allowBodyHash,
      nonCanonicalForwardedHost: s3ProtocolNonCanonicalHostHeader,
      publicUrl: parsedPublicUrl,
      credentials: {
        accessKey: tenantId,
        secretKey: secretKeys,
        region: awsRegion,
        service: awsService,
      },
    })

    return { signature, claims: undefined, token: clientSignature.sessionToken }
  }

  if (isMultitenant) {
    const credential = await s3CredentialsManager.getS3CredentialsByAccessKey(
      tenantId,
      clientSignature.credentials.accessKey
    )

    const signature = new SignatureV4({
      enforceRegion: s3ProtocolEnforceRegion,
      allowForwardedHeader: s3ProtocolAllowForwardedHeader,
      allowBodyHashing: allowBodyHash,
      nonCanonicalForwardedHost: s3ProtocolNonCanonicalHostHeader,
      publicUrl: parsedPublicUrl,
      credentials: {
        accessKey: credential.accessKey,
        secretKey: credential.secretKey,
        region: awsRegion,
        service: awsService,
      },
    })

    return { signature, claims: credential.claims, token: undefined }
  }

  if (!s3ProtocolAccessKeyId || !s3ProtocolAccessKeySecret) {
    throw ERRORS.AccessDenied(
      'Missing S3 Protocol Access Key ID or Secret Key Environment variables'
    )
  }

  const signature = new SignatureV4({
    enforceRegion: s3ProtocolEnforceRegion,
    allowForwardedHeader: s3ProtocolAllowForwardedHeader,
    allowBodyHashing: allowBodyHash,
    nonCanonicalForwardedHost: s3ProtocolNonCanonicalHostHeader,
    publicUrl: parsedPublicUrl,
    credentials: {
      accessKey: s3ProtocolAccessKeyId,
      secretKey: s3ProtocolAccessKeySecret,
      region: awsRegion,
      service: awsService,
    },
  })

  return { signature, claims: undefined, token: await serviceKeyAsync }
}

interface CreateSignatureV3ParserOpts {
  signatureV4: SignatureV4
  streamAlgorithm: string
  clientSignature: ClientSignature
  trailers: string
}

function createStreamingSignatureV4Parser(opts: CreateSignatureV3ParserOpts) {
  const algorithm = opts.streamAlgorithm as V4StreamingAlgorithm
  const trailers = opts.trailers

  const chunkedSignatureV4 = new ChunkSignatureV4Parser({
    maxChunkSize: 8 * 1024 * 1024,
    maxHeaderLength: 256,
    streamingAlgorithm: algorithm,
    trailerHeaderNames: trailers
      ?.split(',')
      .map((name) => name.trim())
      .filter(Boolean),
  })

  chunkedSignatureV4.on(
    'signatureReadyForVerification',
    (signature: string, _: number, hash: string, previousSign) => {
      const isValid = opts.signatureV4.validateChunkSignature(
        opts.clientSignature,
        hash,
        signature,
        previousSign || opts.clientSignature.signature
      )

      if (!isValid) {
        throw ERRORS.SignatureDoesNotMatch(
          'The request signature we calculated does not match the signature you provided. Check your key and signing method.'
        )
      }
    }
  )

  return chunkedSignatureV4
}
