import { setTimeout as delay } from 'node:timers/promises'
import { encodePathSegments, getAcceptanceConfig, requireConfigValue } from './config'
import { AcceptanceHttpClient, createRestClient, type HttpResponse } from './http'
import { requireServiceKey } from './resources'

export type BucketType = 'public' | 'private'
export type AccessMethod = 'public' | 'authenticated' | 'signed'

export interface TransformParams {
  width: number
  height: number
  // Signed URLs always send this to Storage's /object/sign (defaulting to 'contain' if
  // omitted here). Public/authenticated routes only send it as a query param when set
  // explicitly - omitting it there gets Storage's own default (currently 'fill'), which
  // does not match a signed request's 'contain' default. Pass the same value to both sides
  // when a test needs them to request the identical transform (e.g. to share a cache entry).
  resize?: string
}

export interface GetObjectUrlOptions {
  transform?: TransformParams
  versionId?: string
  expiresIn?: number
  // Defaults to the configured authenticated key
  authenticatedToken?: string
}

interface SignedUrlResponse {
  signedURL: string
}

export const SIGNED_EXPIRES_IN_S = 300
export const CACHE_RETRIES = 15
// Purge propagation can take 60s; the HTTP client waits 1s between retries.
export const CACHE_PURGE_RETRIES = 70
// How long V1's async KV writes (webhook deliveries, customer-router's
// fire-and-forget refillCache()) take to settle. Shared by every V1-only wait
// that exists to let one of those writes land before the next read or write.
export const KV_SETTLE_DELAY_MS = 5000
export const KV_SETTLE_RETRIES = 70

/**
 * Adds a pause conditionally for signed requests
 *
 * This must be placed after write operations (upload, upsert, move, copy) for signed requests
 * to ensure the webhook is processed before the first GET
 *
 * Without this we get 60s of EXPIRED or REVALIDATED headers due to KV cache
 *
 * Only applies to Smart CDN V1 - V2 doesn't read KV at all
 */
export async function pauseForWebhookIfNeeded(accessMethod: AccessMethod) {
  if (accessMethod === 'signed' && getAcceptanceConfig().cdnVersion !== '2') {
    await delay(KV_SETTLE_DELAY_MS)
  }
}

/**
 * Get a route/token for an object based on bucket type and access method.
 */
export async function getObjectUrl(
  bucketName: string,
  objectKey: string,
  bucketType: BucketType,
  accessMethod: AccessMethod,
  {
    transform,
    versionId,
    expiresIn = SIGNED_EXPIRES_IN_S,
    authenticatedToken,
  }: GetObjectUrlOptions = {}
): Promise<{ route: string; token?: string }> {
  const config = getAcceptanceConfig()
  const encodedKey = encodePathSegments(objectKey)
  const routePrefix = transform ? 'render/image' : 'object'
  const queryParams = new URLSearchParams()
  if (transform) {
    queryParams.set('width', String(transform.width))
    queryParams.set('height', String(transform.height))
    if (transform.resize) {
      queryParams.set('resize', transform.resize)
    }
  }
  if (versionId) {
    queryParams.set('versionId', versionId)
  }
  const query = [...queryParams].length > 0 ? `?${queryParams.toString()}` : ''

  if (bucketType === 'public' && accessMethod === 'public') {
    return {
      route: `/${routePrefix}/public/${bucketName}/${encodedKey}${query}`,
    }
  }

  if (accessMethod === 'authenticated') {
    return {
      token:
        authenticatedToken ??
        requireConfigValue(config.authenticatedKey, 'ACCEPTANCE_AUTHENTICATED_KEY'),
      route: `/${routePrefix}/authenticated/${bucketName}/${encodedKey}${query}`,
    }
  }

  if (accessMethod === 'signed') {
    const client = createRestClient()
    const signed = await client.request<SignedUrlResponse>(
      'POST',
      `/object/sign/${bucketName}/${encodedKey}`,
      {
        body: {
          expiresIn,
          versionId,
          ...(transform
            ? {
                transform: {
                  height: transform.height,
                  width: transform.width,
                  resize: transform.resize ?? 'contain',
                },
              }
            : {}),
        },
        expectedStatus: 200,
        token: requireServiceKey(config),
      }
    )
    return {
      route: signed.json?.signedURL ?? '',
    }
  }

  throw new Error(`Invalid access method: ${accessMethod}`)
}

/**
 * Parses the numeric max-age directive from a response's Cache-Control header, if present.
 */
export function getMaxAge(response: HttpResponse): number | undefined {
  const cacheControl = response.headers.get('cache-control') ?? ''
  const match = /(?:^|,)\s*max-age=(\d+)/i.exec(cacheControl)
  return match ? Number(match[1]) : undefined
}

export async function warmCacheEndpoint(
  client: AcceptanceHttpClient,
  route: string,
  token?: string
) {
  const miss = await client.request('GET', route, {
    expectedCacheStatus: 'MISS',
    expectedStatus: 200,
    token,
    retries: CACHE_RETRIES,
  })
  const hit = await client.request('GET', route, {
    expectedCacheStatus: 'HIT',
    expectedStatus: 200,
    token,
    retries: CACHE_RETRIES,
  })
  return { hit, miss }
}
