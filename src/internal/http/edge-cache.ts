import type { IncomingHttpHeaders } from 'node:http'
import { getConfig } from '../../config'

// This transport contract is shared with API Gateway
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
 * The status for a database that has run out of connections, normally a 429.
 * When the edge rechecks a cached copy, a 4xx makes it drop that copy and a 5xx makes it keep it. So a
 * recheck gets a 544, which database timeouts already use, and the edge keeps serving the copy.
 */
export function databaseOverloadStatus(request: EdgeCacheableRequest): number {
  return usesEdgeCache(request) && request.headers?.['if-none-match'] ? 544 : 429
}
