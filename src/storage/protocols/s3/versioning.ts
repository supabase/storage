import type { BucketVersioningStatus } from '../../schemas'

export const VERSION_ID_HEADER = 'x-amz-version-id'
export const NULL_VERSION_ID = 'null'

/** The version columns of an object row. */
interface VersionColumns {
  version?: string | null
  is_versioned?: boolean | null
}

/**
 * The x-amz-version-id value for a row, or undefined when S3 sends no header.
 * A null-version row is named "null" only once the bucket's versioning has been
 * configured (ENABLED or SUSPENDED), so callers that don't pass the bucket's
 * status get no value for it.
 */
export function versionIdHeader(
  row: VersionColumns | undefined,
  versioningStatus?: BucketVersioningStatus
): string | undefined {
  if (row?.is_versioned && row.version) {
    return row.version
  }
  if (row && (versioningStatus === 'ENABLED' || versioningStatus === 'SUSPENDED')) {
    return NULL_VERSION_ID
  }
  return undefined
}
