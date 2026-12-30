import type { BucketVersioningStatus } from '../../schemas'

export const VERSION_ID_HEADER = 'x-amz-version-id'
export const NULL_VERSION_ID = 'null'

/** The version columns of an object row. */
interface VersionColumns {
  version?: string | null
  is_versioned?: boolean | null
}

/**
 * The x-amz-version-id response header for a row. A versioned row sends its
 * version id. A null-version row sends "null" only when the bucket's
 * versioning has been configured (ENABLED or SUSPENDED), so callers that
 * don't pass the bucket's status send nothing for it.
 */
export function versionIdHeader(
  row: VersionColumns | undefined,
  versioningStatus?: BucketVersioningStatus
): Record<string, string> {
  if (row?.is_versioned && row.version) {
    return { [VERSION_ID_HEADER]: row.version }
  }
  if (row && (versioningStatus === 'ENABLED' || versioningStatus === 'SUSPENDED')) {
    return { [VERSION_ID_HEADER]: NULL_VERSION_ID }
  }
  return {}
}
