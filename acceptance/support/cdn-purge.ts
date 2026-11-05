import { encodePathSegments, getAcceptanceConfig } from './config'
import { AcceptanceHttpClient } from './http'
import { requireServiceKey } from './resources'

interface PurgeOptions {
  bucketName?: string
  objectKey?: string
  transformations?: boolean
  versionId?: string
}

interface CdnPurgeResponse {
  message: string
  statusCode?: string
}

export async function purgeCdnCache(
  client: AcceptanceHttpClient,
  { bucketName, objectKey, transformations, versionId }: PurgeOptions = {}
) {
  let url = '/cdn'
  if (bucketName) {
    url += '/' + bucketName
  }
  if (objectKey) {
    url += '/' + encodePathSegments(objectKey)
  }
  if (transformations) {
    url += '?transformations=true'
  } else if (versionId) {
    url += '?versionId=' + encodeURIComponent(versionId)
  }

  const result = await client.request<CdnPurgeResponse>('DELETE', url, {
    expectedStatus: 200,
    token: requireServiceKey(),
    retries: 3,
  })
  return result
}

// TODO(lenny): remove once storage active purge is deployed
export async function purgeCdnCacheIfNeeded(client: AcceptanceHttpClient, options?: PurgeOptions) {
  if (getAcceptanceConfig().cdnNeedsManualPurge) {
    await purgeCdnCache(client, options)
  }
}
