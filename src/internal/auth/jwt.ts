import { createHash } from 'node:crypto'
import {
  CACHE_LOOKUP_WITHOUT_METRICS,
  createLruCache,
  DEFAULT_CACHE_PURGE_STALE_INTERVAL_MS,
  JWT_CACHE_NAME,
  JWT_SIGNING_KEY_CACHE_NAME,
  JWT_VERIFICATION_KEY_CACHE_NAME,
} from '@internal/cache'
import { ERRORS } from '@internal/errors'
import {
  type CryptoKey,
  decodeJwt,
  exportJWK,
  generateKeyPair,
  generateSecret,
  importJWK,
  JWTHeaderParameters,
  JWTPayload,
  JWTVerifyGetKey,
  jwtVerify,
  SignJWT,
} from 'jose'
import {
  getConfig,
  JwksConfig,
  JwksConfigKey,
  JwksConfigKeyEC,
  JwksConfigKeyOCT,
  UrlSigningJwksConfigKey,
} from '../../config'
import { normalizeUrlSigningKid } from './jwks/kid'

const { jwtAlgorithm, caches } = getConfig()

const JWT_HMAC_ALGOS = ['HS256', 'HS384', 'HS512']
const JWT_RSA_ALGOS = ['RS256', 'RS384', 'RS512']
const JWT_ECC_ALGOS = ['ES256', 'ES384', 'ES512']
const JWT_ED_ALGOS = ['EdDSA']
const JWT_DEFAULT_ALGOS = [jwtAlgorithm]
const MAX_ABSOLUTE_JWT_EXPIRATION_SECONDS = Math.floor(Number.MAX_SAFE_INTEGER / 1000)

/**
 * Scope of a signed URL token. Tokens are bound to a single action so a
 * download token can never be replayed against the upload endpoint (and
 * vice-versa). Legacy tokens issued before this field existed have no scope.
 */
export const SIGNED_URL_SCOPE_DOWNLOAD = 'download'
export const SIGNED_URL_SCOPE_UPLOAD = 'upload'

export type SignedUrlScope = typeof SIGNED_URL_SCOPE_DOWNLOAD | typeof SIGNED_URL_SCOPE_UPLOAD

export type SignedToken = {
  scope?: SignedUrlScope
  url: string
  transformations?: string
  format?: string
  exp: number
  versionId?: string
}

export type SignedUploadToken = {
  scope?: SignedUrlScope
  owner: string | undefined
  upsert: boolean
  url: string
  exp: number
  maxSize?: number
  contentType?: string
}

/**
 * Whether a verified signed-URL payload is authorized to **upload**.
 *
 * Accepts tokens explicitly scoped for upload, plus — for backward
 * compatibility — legacy upload tokens issued before scoping existed. Those are
 * identified by the presence of an `upsert` claim, which only the upload-signing
 * flow ever emits. Download-shaped tokens (no `upsert`) and any other scope are
 * rejected, which is what closes the read-token → write-replay hole.
 *
 * Keep this and {@link isDownloadScopedToken} as the single source of truth for
 * signed-URL scope checks — they are duplicated security logic otherwise.
 */
export function isUploadScopedToken(payload: { scope?: SignedUrlScope }): boolean {
  return (
    payload.scope === SIGNED_URL_SCOPE_UPLOAD ||
    (payload.scope === undefined && 'upsert' in payload)
  )
}

/**
 * Whether a verified signed-URL payload is authorized to **download** (read).
 *
 * Accepts tokens explicitly scoped for download, plus legacy download tokens
 * (no scope and no `upsert` claim). Upload tokens, legacy upload-shaped tokens
 * (carrying `upsert`), and any other scope are rejected.
 */
export function isDownloadScopedToken(payload: { scope?: SignedUrlScope }): boolean {
  return (
    payload.scope === SIGNED_URL_SCOPE_DOWNLOAD ||
    (payload.scope === undefined && !('upsert' in payload))
  )
}

const jwtJwksFingerprintCache = new WeakMap<object, string>()
const jwtAlgorithmsCache = new WeakMap<JwksConfig, string[]>()
const encoder = new TextEncoder()

// Uint8Array/JWK inputs come from the tenant config/JWKS caches and are
// object-identity stable until refresh, so their prepared keys can live
// exactly as long as the source object with no hashing and no bound.
const preparedObjectVerificationKeys = new WeakMap<object, Map<string, Promise<CryptoKey>>>()
const preparedObjectSigningKeys = new WeakMap<object, Map<string, Promise<CryptoKey>>>()

// String secrets cannot key a WeakMap, so bound their retention explicitly.
const preparedSecretVerificationKeys = createLruCache<string, Promise<CryptoKey>>(
  JWT_VERIFICATION_KEY_CACHE_NAME,
  {
    max: caches.jwtVerificationKey.maxEntries,
    ttl: caches.jwtVerificationKey.ttlMs,
  }
)
const preparedSecretSigningKeys = createLruCache<string, Promise<CryptoKey>>(
  JWT_SIGNING_KEY_CACHE_NAME,
  {
    max: caches.jwtSigningKey.maxEntries,
    ttl: caches.jwtSigningKey.ttlMs,
  }
)

type PreparedKeyInput = string | Uint8Array | JwksConfigKey

const HMAC_SIGN_USAGES = ['sign'] as const
const HMAC_VERIFY_USAGES = ['verify'] as const

function getSecretKeyCacheKey(alg: string, secret: string) {
  return `${alg}\0${secret}`
}

function importHMACKey(
  key: Uint8Array,
  alg: string,
  usages: typeof HMAC_SIGN_USAGES | typeof HMAC_VERIFY_USAGES
): Promise<CryptoKey> {
  const keyData: BufferSource =
    key.buffer instanceof ArrayBuffer ? (key as Uint8Array<ArrayBuffer>) : Uint8Array.from(key)

  return globalThis.crypto.subtle.importKey(
    'raw',
    keyData,
    { name: 'HMAC', hash: `SHA-${alg.slice(-3)}` },
    false,
    usages
  )
}

function importVerificationKey(key: PreparedKeyInput, alg: string): Promise<CryptoKey> {
  if (typeof key === 'string') {
    return importHMACKey(encoder.encode(key), alg, HMAC_VERIFY_USAGES)
  }
  if (key instanceof Uint8Array) {
    return importHMACKey(key, alg, HMAC_VERIFY_USAGES)
  }
  if (key.kty === 'oct' && key.k) {
    return importHMACKey(Buffer.from(key.k, 'base64'), alg, HMAC_VERIFY_USAGES)
  }
  return importJWK(toPublicJwk(key), key.alg ?? alg).then((imported) => {
    if (imported instanceof Uint8Array) {
      return importHMACKey(imported, alg, HMAC_VERIFY_USAGES)
    }
    return imported
  })
}

function importSigningKey(key: PreparedKeyInput, alg: string): Promise<CryptoKey> {
  if (typeof key === 'string') {
    return importHMACKey(encoder.encode(key), alg, HMAC_SIGN_USAGES)
  }
  if (key instanceof Uint8Array) {
    return importHMACKey(key, alg, HMAC_SIGN_USAGES)
  }
  return importJWK(key).then((imported) => {
    if (imported instanceof Uint8Array) {
      return importHMACKey(imported, alg, HMAC_SIGN_USAGES)
    }
    return imported
  })
}

function getPreparedJWTKey(
  key: PreparedKeyInput,
  alg: string,
  secretCache: typeof preparedSecretVerificationKeys,
  objectCache: WeakMap<object, Map<string, Promise<CryptoKey>>>,
  importKey: (key: PreparedKeyInput, alg: string) => Promise<CryptoKey>
): Promise<CryptoKey> {
  if (typeof key === 'string') {
    const cacheKey = getSecretKeyCacheKey(alg, key)
    const cachedKey = secretCache.get(cacheKey)
    if (cachedKey) {
      return cachedKey
    }

    const importedKey = importKey(key, alg)
    secretCache.set(cacheKey, importedKey)
    importedKey.catch(() => {
      if (secretCache.get(cacheKey, CACHE_LOOKUP_WITHOUT_METRICS) === importedKey) {
        secretCache.delete(cacheKey)
      }
    })
    return importedKey
  }

  // Keyed per effective alg: a JWK without its own alg imports under the
  // header alg, so the same object can yield algorithm-distinct CryptoKeys.
  let byAlg = objectCache.get(key)
  if (!byAlg) {
    byAlg = new Map()
    objectCache.set(key, byAlg)
  }
  const cachedKey = byAlg.get(alg)
  if (cachedKey) {
    return cachedKey
  }

  const importedKey = importKey(key, alg)
  byAlg.set(alg, importedKey)
  importedKey.catch(() => {
    if (byAlg.get(alg) === importedKey) {
      byAlg.delete(alg)
    }
  })
  return importedKey
}

function getPreparedJWTVerificationKey(key: PreparedKeyInput, alg: string): Promise<CryptoKey> {
  return getPreparedJWTKey(
    key,
    alg,
    preparedSecretVerificationKeys,
    preparedObjectVerificationKeys,
    importVerificationKey
  )
}

function getPreparedJWTSigningKey(
  key: string | UrlSigningJwksConfigKey,
  alg: string
): Promise<CryptoKey> {
  return getPreparedJWTKey(
    key,
    alg,
    preparedSecretSigningKeys,
    preparedObjectSigningKeys,
    importSigningKey
  )
}

// RFC 7517 §6 - the JWK parameters that fully describe the PUBLIC half of each asymmetric
// key type. Deliberately an allowlist rather than a denylist of private fields: any parameter not named here is dropped
// "oct" (symmetric) keys have no public form at all and are intentionally absent from this map.
const PUBLIC_JWK_FIELDS: Partial<Record<JwksConfigKey['kty'], readonly string[]>> = {
  RSA: ['kid', 'alg', 'n', 'e'],
  EC: ['kid', 'alg', 'crv', 'x', 'y'],
  OKP: ['kid', 'alg', 'crv', 'x'],
}

export function jwkSupportsPublic(jwk: JwksConfigKey): boolean {
  return Boolean(PUBLIC_JWK_FIELDS[jwk.kty])
}

/**
 * Derives the public-only representation of an asymmetric jwk.
 * @throws for keys that have no public fields (e.g. "oct" symmetric keys)
 */
export function toPublicJwk(jwk: JwksConfigKey): JwksConfigKey {
  const publicFields = PUBLIC_JWK_FIELDS[jwk.kty]
  if (!publicFields) {
    throw new Error(`Cannot derive a public jwk for kty "${jwk.kty}"`)
  }

  const publicJwk: Record<string, unknown> = { kty: jwk.kty }
  for (const field of publicFields) {
    const value = (jwk as unknown as Record<string, unknown>)[field]
    if (value !== undefined) {
      publicJwk[field] = value
    }
  }
  return publicJwk as unknown as JwksConfigKey
}

// Jwk's kid was simplified to use just the tenants_jwks row's bare uuid
// Historically we embedded the kind resulting in a kid in the format "<kind>_<id>"
// So a header's kid must be normalized to its id suffix before comparing against a jwk's (bare) kid
// this is to support existing JWTs that were already signed using the legacy format
function kidsMatch(keyKid: string | undefined, headerKid: string | undefined): boolean {
  if (keyKid === undefined || headerKid === undefined) {
    return false
  }

  // Bare-to-bare is the common case (and the only one post-rollout), so check it directly first.
  return (
    keyKid === headerKid || normalizeUrlSigningKid(keyKid) === normalizeUrlSigningKid(headerKid)
  )
}

async function findJWKFromHeader(
  header: JWTHeaderParameters,
  secret: string,
  jwks: JwksConfig | null
) {
  if (!jwks || !jwks.keys) {
    return JWT_HMAC_ALGOS.includes(header.alg)
      ? getPreparedJWTVerificationKey(secret, header.alg)
      : encoder.encode(secret)
  }

  if (JWT_HMAC_ALGOS.indexOf(header.alg) > -1) {
    // JWT is using HS, find the proper key

    if (!header.kid && header.alg === jwtAlgorithm) {
      // jwt is probably signed with the static secret
      return getPreparedJWTVerificationKey(secret, header.alg)
    }

    // find the first compatible "oct" key without a kid or with the matching kid
    let mismatchedJwk: JwksConfigKey | undefined
    const jwk = jwks.keys.find((key) => {
      if ((!key.kid || kidsMatch(key.kid, header.kid)) && key.kty === 'oct' && key.k) {
        if (key.alg !== undefined && key.alg !== header.alg) {
          mismatchedJwk ??= key
          return false
        }
        return true
      }
      return false
    })

    if (!jwk && mismatchedJwk) {
      throw ERRORS.AccessDenied(
        `JWT algorithm "${header.alg}" does not match JWK algorithm "${mismatchedJwk.alg}"`
      )
    }

    if (!jwk) {
      // jwt is probably signed with the static secret
      return getPreparedJWTVerificationKey(secret, header.alg)
    }

    return getPreparedJWTVerificationKey(jwk, header.alg)
  }

  // jwt is using an asymmetric algorithm
  let kty = 'RSA'

  if (JWT_ECC_ALGOS.indexOf(header.alg) > -1) {
    kty = 'EC'
  } else if (JWT_ED_ALGOS.indexOf(header.alg) > -1) {
    kty = 'OKP'
  }

  // find the first key with a matching kid (or no kid if none is specified in the JWT header),
  // the correct key type, and a compatible alg
  const jwk = jwks.keys.find((key) => {
    return (
      ((!key.kid && !header.kid) || kidsMatch(key.kid, header.kid)) &&
      key.kty === kty &&
      (key.alg === undefined || key.alg === header.alg)
    )
  })

  if (!jwk) {
    // couldn't find a matching JWK, try to use the secret
    return encoder.encode(secret)
  }
  return getPreparedJWTVerificationKey(jwk, header.alg)
}

function getJWTVerificationKey(secret: string, jwks: JwksConfig | null): JWTVerifyGetKey {
  return (header: JWTHeaderParameters) => findJWKFromHeader(header, secret, jwks)
}

function getExpectedKtyForAlg(alg: string): JwksConfigKey['kty'] {
  if (JWT_HMAC_ALGOS.includes(alg)) {
    return 'oct'
  }
  if (JWT_RSA_ALGOS.includes(alg)) {
    return 'RSA'
  }
  if (JWT_ECC_ALGOS.includes(alg)) {
    return 'EC'
  }
  if (JWT_ED_ALGOS.includes(alg)) {
    return 'OKP'
  }
  throw ERRORS.AccessDenied(`Unsupported JWT algorithm "${alg}"`)
}

async function findUrlSigningJWKFromHeader(
  header: JWTHeaderParameters,
  secret: string,
  jwks: JwksConfig | null
) {
  if (header.kid === undefined) {
    if (header.alg !== jwtAlgorithm) {
      throw ERRORS.AccessDenied(
        `JWT algorithm "${header.alg}" is not allowed without a key identifier`
      )
    }
    return getPreparedJWTVerificationKey(secret, header.alg)
  }

  if (typeof header.kid !== 'string' || header.kid.length === 0) {
    throw ERRORS.AccessDenied('Invalid JWT key identifier')
  }

  if (!jwks?.keys?.length) {
    throw ERRORS.AccessDenied('No URL signing JWKS configured')
  }

  const kty = getExpectedKtyForAlg(header.alg)

  let mismatchedJwk: JwksConfigKey | undefined
  const jwk = jwks.keys.find((key) => {
    if (
      typeof key.kid !== 'string' ||
      key.kid.length === 0 ||
      !kidsMatch(key.kid, header.kid) ||
      key.kty !== kty ||
      (kty === 'oct' && !key.k)
    ) {
      return false
    }
    if (key.alg !== undefined && key.alg !== header.alg) {
      mismatchedJwk ??= key
      return false
    }
    return true
  })

  if (!jwk && mismatchedJwk) {
    throw ERRORS.AccessDenied(
      `JWT algorithm "${header.alg}" does not match JWK algorithm "${mismatchedJwk.alg}"`
    )
  }

  if (!jwk) {
    throw ERRORS.AccessDenied('No matching URL signing JWK found')
  }

  return getPreparedJWTVerificationKey(jwk, header.alg)
}

function getJWTAlgorithms(jwks: JwksConfig | null) {
  if (!jwks?.keys?.length) {
    return JWT_DEFAULT_ALGOS
  }

  const cachedAlgorithms = jwtAlgorithmsCache.get(jwks)
  if (cachedAlgorithms) {
    return cachedAlgorithms
  }

  const hasRSA = jwks.keys.find((key) => key.kty === 'RSA')
  const hasECC = jwks.keys.find((key) => key.kty === 'EC')
  const hasED = jwks.keys.find(
    (key) => key.kty === 'OKP' && (key.crv === 'Ed25519' || key.crv === 'Ed448')
  )
  const hasHS = jwks.keys.find((key) => key.kty === 'oct' && key.k)

  const algorithms = [
    jwtAlgorithm,
    ...(hasRSA ? JWT_RSA_ALGOS : []),
    ...(hasECC ? JWT_ECC_ALGOS : []),
    ...(hasED ? JWT_ED_ALGOS : []),
    ...(hasHS ? JWT_HMAC_ALGOS : []),
  ]

  jwtAlgorithmsCache.set(jwks, algorithms)
  return algorithms
}

function getJWTJwksFingerprint(jwks?: JwksConfig | null): string {
  if (!jwks) {
    return 'null'
  }

  const cachedFingerprint = jwtJwksFingerprintCache.get(jwks)
  if (cachedFingerprint) {
    return cachedFingerprint
  }

  const fingerprint = createHash('sha256')
    .update(JSON.stringify(jwks.keys ?? null))
    .digest('base64url')
  jwtJwksFingerprintCache.set(jwks, fingerprint)
  return fingerprint
}

function getJWTCacheKey(token: string, secret: string, jwks?: JwksConfig | null) {
  const hash = createHash('sha256')
    .update(token)
    .update('\0')
    .update(secret)
    .update('\0')
    .update(getJWTJwksFingerprint(jwks))

  return hash.digest('base64url')
}

export const JWT_CACHE_TTL_RESOLUTION_MS = 5000 // 5 seconds

const jwtCache = createLruCache<string, true>(JWT_CACHE_NAME, {
  max: caches.jwt.maxEntries,
  ttlResolution: JWT_CACHE_TTL_RESOLUTION_MS,
  purgeStaleIntervalMs: DEFAULT_CACHE_PURGE_STALE_INTERVAL_MS,
})

export const VERCEL_OIDC_ISSUER_PREFIX = 'https://integrations.vercel.com/'

/**
 * Vercel Marketplace OIDC tokens are signed with one key that is shared by every
 * installation, so a valid signature does not prove the token was issued for this
 * tenant. Such tokens must carry the tenant's project ref as their subject.
 */
function assertIssuerTenantBinding(payload: JWTPayload, tenantId?: string) {
  if (typeof payload.iss !== 'string' || !payload.iss.startsWith(VERCEL_OIDC_ISSUER_PREFIX)) {
    return
  }

  if (!tenantId || payload.sub !== tenantId) {
    throw ERRORS.AccessDenied('JWT subject does not match the tenant')
  }
}

/**
 * Verifies if a JWT is valid and caches that the exact token was verified
 * for the duration of the token's expiration time
 * @param token
 * @param secret
 * @param jwks
 * @param tenantId
 */
export async function verifyJWTWithCache(
  token: string,
  secret: string,
  jwks?: JwksConfig | null,
  tenantId?: string
): Promise<JWTPayload> {
  const cacheKey = getJWTCacheKey(token, secret, jwks)
  if (jwtCache.get(cacheKey)) {
    const payload = decodeJwt(token)
    const now = Date.now()
    if (
      payload.exp! * 1000 > now &&
      (payload.nbf === undefined || payload.nbf <= Math.floor(now / 1000))
    ) {
      assertIssuerTenantBinding(payload, tenantId)
      return payload
    }
    jwtCache.delete(cacheKey)
  }

  const payload = await verifyJWT(token, secret, jwks, tenantId)
  if (!payload.exp) {
    return payload
  }

  const remainingTtl = payload.exp * 1000 - Date.now()
  const ttl = caches.jwt.ttlMs ? Math.min(remainingTtl, caches.jwt.ttlMs) : remainingTtl
  if (ttl > 0) {
    jwtCache.set(cacheKey, true, { ttl })
  }
  return payload
}

/**
 * Verifies if a JWT is valid
 * @param token
 * @param secret
 * @param jwks
 * @param tenantId
 */
export async function verifyJWT<T>(
  token: string,
  secret: string,
  jwks?: JwksConfig | null,
  tenantId?: string
): Promise<JWTPayload & T> {
  let payload: JWTPayload & T
  try {
    const result = await jwtVerify<T>(token, getJWTVerificationKey(secret, jwks || null), {
      algorithms: getJWTAlgorithms(jwks || null),
    })
    payload = result.payload
  } catch (e) {
    const err = e as Error
    throw ERRORS.AccessDenied(err.message, err)
  }

  assertIssuerTenantBinding(payload, tenantId)
  return payload
}

/**
 * Verifies a Storage-minted signed-URL or TUS JWT against only the tenant's
 * URL-signing JWKS (for tokens with a `kid`) or the legacy static JWT secret
 * (for tokens with no `kid`).
 */
export async function verifySignedUrlJWT<T>(
  token: string,
  secret: string,
  urlSigningJwks?: JwksConfig | null
): Promise<JWTPayload & T> {
  const jwks = urlSigningJwks || null
  try {
    const result = await jwtVerify<T>(
      token,
      (header) => findUrlSigningJWKFromHeader(header, secret, jwks),
      {
        algorithms: getJWTAlgorithms(jwks),
      }
    )
    return result.payload
  } catch (e) {
    const err = e as Error
    throw ERRORS.AccessDenied(err.message, err)
  }
}

/**
 * Sign a JWT
 * @param payload
 * @param secret
 * @param expiresIn
 */
export async function signJWT(
  payload: JWTPayload,
  secret: string | UrlSigningJwksConfigKey,
  expiresIn: string | number | undefined
): Promise<string> {
  const signer = new SignJWT(payload).setIssuedAt()
  if (expiresIn !== undefined) {
    const expiresInStr = getJWTExpirationTime(expiresIn)
    try {
      signer.setExpirationTime(expiresInStr)
    } catch (e) {
      throw ERRORS.InvalidParameter('expiresIn', { error: e as Error })
    }
  }

  if (typeof secret === 'string') {
    const signingSecret = JWT_HMAC_ALGOS.includes(jwtAlgorithm)
      ? await getPreparedJWTSigningKey(secret, jwtAlgorithm)
      : encoder.encode(secret)
    return signer.setProtectedHeader({ alg: jwtAlgorithm }).sign(signingSecret)
  }

  const alg = secret.alg || jwtAlgorithm
  const signingSecret = await getPreparedJWTSigningKey(secret, alg)
  return signer.setProtectedHeader({ kid: secret.kid, alg }).sign(signingSecret)
}

function getJWTExpirationTime(expiresIn: string | number) {
  if (typeof expiresIn === 'string') {
    return expiresIn
  }

  assertValidNumericJWTExpiration(expiresIn)
  return `${Math.floor(expiresIn)}s`
}

export function getMaxNumericJWTExpiration(nowMs = Date.now()) {
  const nowSeconds = Math.floor(nowMs / 1000)
  return Math.max(0, MAX_ABSOLUTE_JWT_EXPIRATION_SECONDS - nowSeconds)
}

export function assertValidNumericJWTExpiration(expiresIn: number, nowMs = Date.now()) {
  if (!Number.isFinite(expiresIn)) {
    throw ERRORS.InvalidParameter('expiresIn')
  }

  const expiresInSeconds = Math.floor(expiresIn)
  const maxRelativeExpirationSeconds = getMaxNumericJWTExpiration(nowMs)

  if (
    !Number.isSafeInteger(expiresInSeconds) ||
    expiresInSeconds < 1 ||
    expiresInSeconds > maxRelativeExpirationSeconds
  ) {
    throw ERRORS.InvalidParameter('expiresIn')
  }
}

/**
 * Generate a new random HS512 JWK that can be used for signing JWTs
 */
export async function generateHS512JWK(): Promise<JwksConfigKeyOCT> {
  const secret = await generateSecret('HS512', { extractable: true })
  const jwk = (await exportJWK(secret)) as JwksConfigKeyOCT
  jwk.alg = 'HS512'
  return jwk
}

/**
 * Generate a new ES256 JWK pair (ECDSA using the NIST P-256 curve and SHA-256)
 * that can be used for signing (private key) and verifying (public key) JWTs
 */
export async function generateES256JWK(): Promise<JwksConfigKeyEC> {
  const { privateKey } = await generateKeyPair('ES256', { extractable: true })
  const jwk = (await exportJWK(privateKey)) as JwksConfigKeyEC
  jwk.alg = 'ES256'
  return jwk
}

const JWT_SHAPE =
  /^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+)?$/

export function isJwtToken(token: string) {
  return token.replace('Bearer ', '').match(JWT_SHAPE)
}
