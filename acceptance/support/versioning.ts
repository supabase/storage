import { encodePathSegments } from './config'
import { AcceptanceHttpClient } from './http'

export interface ObjectVersionRow {
  name: string
  version: string
  archived_at: string | null
  is_delete_marker: boolean
  is_versioned: boolean
}

export interface ListObjectsV2Response {
  folders: Array<{ name: string }>
  hasNext?: boolean
  nextCursor?: string
  objects: ObjectVersionRow[]
}

export interface ObjectInfoResponse {
  id: string | null
  name: string
  version: string
  bucket_id: string
  size: number | null
  content_type: string | null
  cache_control: string | null
  etag: string | null
  metadata: Record<string, unknown> | null
  last_modified: string | null
  created_at: string | null
  archived_at: string | null
  is_delete_marker: boolean
  is_versioned: boolean
}

export interface ErrorResponse {
  error?: string
  message?: string
  statusCode?: string
}

export async function getInfo(
  client: AcceptanceHttpClient,
  token: string,
  bucketName: string,
  key: string,
  options: { versionId?: string; expectedStatus?: number | number[] } = {}
) {
  const qs = options.versionId ? `?versionId=${encodeURIComponent(options.versionId)}` : ''
  return client.request<ObjectInfoResponse>(
    'GET',
    `/object/info/authenticated/${bucketName}/${encodePathSegments(key)}${qs}`,
    { expectedStatus: options.expectedStatus ?? 200, token }
  )
}

export async function bulkDelete(
  client: AcceptanceHttpClient,
  token: string,
  bucketName: string,
  prefixes: Array<string | { path: string; versionId: string }>,
  expectedStatus: number | number[] = 200
) {
  return client.request<ObjectVersionRow[]>('DELETE', `/object/${bucketName}`, {
    body: { prefixes },
    expectedStatus,
    token,
  })
}

export async function listAllVersions(
  client: AcceptanceHttpClient,
  token: string,
  bucketName: string
): Promise<ObjectVersionRow[]> {
  const rows: ObjectVersionRow[] = []
  let cursor: string | undefined

  do {
    const page = await client.request<ListObjectsV2Response>(
      'POST',
      `/object/list-v2/${bucketName}`,
      {
        body: {
          cursor,
          deleteMarkers: 'include',
          limit: 1000,
          noncurrentVersions: 'include',
          prefix: '',
          with_delimiter: false,
        },
        expectedStatus: 200,
        token,
      }
    )
    rows.push(...(page.json?.objects ?? []))
    cursor = page.json?.hasNext ? page.json?.nextCursor : undefined
  } while (cursor)

  return rows
}

/**
 * A plain per-key `DELETE` on a versioned bucket only ever writes a fresh delete-marker
 * row (or, on a DISABLED bucket, no-ops if already gone) - it never actually frees the
 * history. `countObjectsInBucket` (used by bucket deletion's emptiness check) counts
 * every row regardless of `archived_at`/`is_delete_marker`, so cleanup must hard-delete
 * every row of every key via `{path, versionId}` before the bucket itself can be removed.
 *
 * Cleanup never throws: it runs from a `finally`, so raising here would replace the real
 * assertion error with a teardown error. Failures are warned about instead, so a bucket
 * left behind on the target is visible in the run output rather than silent.
 */
export async function purgeVersionedBucket(
  client: AcceptanceHttpClient,
  token: string,
  bucketName: string,
  beforeHardDelete?: () => Promise<void>
) {
  const warn = (step: string, error: unknown) =>
    console.warn(
      `[versioning cleanup] ${step} failed for bucket ${bucketName}; it may be left behind: ${
        error instanceof Error ? error.message : String(error)
      }`
    )

  // Already gone (or never created): nothing to purge, and nothing to warn about. A
  // pre-check that fails outright says nothing either way, so fall through and purge.
  const existing = await client
    .request('GET', `/bucket/${bucketName}`, { expectedStatus: [200, 400, 404], token })
    .catch((error) => {
      warn('checking whether the bucket still exists', error)
      return undefined
    })
  if (existing && existing.status !== 200) {
    return
  }

  const rows = await listAllVersions(client, token, bucketName).catch((error) => {
    warn('enumerating versions', error)
    return []
  })
  const prefixes = rows.map((row) => ({ path: row.name, versionId: row.version }))

  await beforeHardDelete?.()

  if (prefixes.length > 0) {
    await bulkDelete(client, token, bucketName, prefixes).catch((error) =>
      warn('hard-deleting versions', error)
    )
  }

  const deleted = await client
    .request<ErrorResponse>('DELETE', `/bucket/${bucketName}`, {
      expectedStatus: [200, 400, 404],
      token,
    })
    .catch((error) => {
      warn('deleting the bucket', error)
      return undefined
    })

  // A 400 here is the API's "not found" shape when the bucket is already gone;
  // anything else (e.g. ResourceNotEmpty) means rows survived the purge.
  if (deleted && deleted.status !== 200 && deleted.json?.statusCode !== '404') {
    warn('deleting the bucket', deleted.body)
  }
}
