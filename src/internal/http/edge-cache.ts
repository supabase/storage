import type { IncomingHttpHeaders } from 'node:http'
import { getConfig } from '../../config'

// This transport contract is shared with API Gateway, which removes any copy a client sends.
// The gateway sends the cache times to use: `max-age=<seconds>, stale-while-revalidate=<seconds>`
// It doesn't affect authentication or authorization.
export const GATEWAY_EDGE_CACHE_HEADER = 'sb-edge-cache'
const GATEWAY_EDGE_CACHE_VALUE = /^max-age=[1-9]\d{0,7}, stale-while-revalidate=\d{1,8}$/

// Read by Cloudflare's cache only. It overrides Cache-Control at the edge and never reaches the client.
export const EDGE_CACHE_CONTROL_HEADER = 'cloudflare-cdn-cache-control'

interface EdgeCacheableRequest {
  method?: string
  headers?: IncomingHttpHeaders
}

/**
 * The edge cache header for an object download the gateway will cache and refresh in the background.
 * Undefined when the gateway didn't ask for it, sent something unexpected, or the setting is off.
 */
export function edgeCacheControl(request: EdgeCacheableRequest): string | undefined {
  if (!getConfig().responseEdgeCacheEnabled || request.method !== 'GET') return undefined

  const value = request.headers?.[GATEWAY_EDGE_CACHE_HEADER]
  if (typeof value !== 'string' || !GATEWAY_EDGE_CACHE_VALUE.test(value)) return undefined

  // Without `public`, the edge refuses to cache responses to requests with Authorization
  return `public, ${value}`
}

export function usesEdgeCache(request: EdgeCacheableRequest): boolean {
  return edgeCacheControl(request) !== undefined
}

/**
 * Drops the weak prefix from each entity-tag. If-None-Match compares weakly (RFC 9110 13.1.2), so the
 * meaning is the same, and an upstream that compares strongly still recognizes an unchanged object.
 */
export function withoutWeakPrefix(ifNoneMatch: string): string
export function withoutWeakPrefix(ifNoneMatch: string | undefined): string | undefined
export function withoutWeakPrefix(ifNoneMatch: string | undefined) {
  return ifNoneMatch?.replace(/(?:W\/)?("[^"]*")/g, '$1')
}

/**
 * The status to answer with when a request fails. While the edge rechecks a cached copy, a 4xx makes it
 * drop that copy and a 5xx makes it keep it, so a temporary failure must not be reported as a 4xx.
 * @param statusCode the status that would normally be sent
 * @param causeStatusCode the status of the underlying failure, which `statusCode` can hide
 */
export function edgeCacheErrorStatus(
  request: EdgeCacheableRequest,
  statusCode: number,
  causeStatusCode = statusCode
): number {
  if (statusCode >= 500 || !isTemporaryFailure(causeStatusCode)) return statusCode
  return usesEdgeCache(request) && request.headers?.['if-none-match'] ? 503 : statusCode
}

function isTemporaryFailure(statusCode: number) {
  return statusCode === 408 || statusCode === 429 || statusCode >= 500
}
