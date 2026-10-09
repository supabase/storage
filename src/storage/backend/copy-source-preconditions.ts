import { ErrorCode, StorageBackendError } from '@internal/errors'
import { matchesETag, toSeconds } from '@internal/http/conditional'

/**
 * Preconditions from x-amz-copy-source-if-match, if-none-match,
 * if-modified-since, and if-unmodified-since.
 */
export interface CopySourcePreconditions {
  ifMatch?: string
  ifNoneMatch?: string
  ifModifiedSince?: Date
  ifUnmodifiedSince?: Date
}

export function hasCopySourcePreconditions(
  conditions: CopySourcePreconditions | undefined
): conditions is CopySourcePreconditions {
  return conditions !== undefined && Object.values(conditions).some((value) => value !== undefined)
}

/**
 * Both CopyObject and UploadPartCopy use the same source preconditions.
 * if-match takes precedence over if-unmodified-since, and if-none-match takes
 * precedence over if-modified-since. Invalid dates are ignored (RFC 9110 13.1).
 */
export function assertCopySourcePreconditions(
  conditions: CopySourcePreconditions,
  eTag: string,
  lastModified?: Date
) {
  let failed = false

  if (conditions.ifMatch !== undefined) {
    failed = !matchesETag(conditions.ifMatch, eTag, { comparison: 'strong' })
  } else if (lastModified && conditions.ifUnmodifiedSince) {
    failed = toSeconds(lastModified) > toSeconds(conditions.ifUnmodifiedSince)
  }

  if (!failed && conditions.ifNoneMatch !== undefined) {
    failed = matchesETag(conditions.ifNoneMatch, eTag)
  } else if (!failed && lastModified && conditions.ifModifiedSince) {
    failed = toSeconds(lastModified) <= toSeconds(conditions.ifModifiedSince)
  }

  if (failed) {
    throw StorageBackendError.withStatusCode(412, {
      error: 'PreconditionFailed',
      code: ErrorCode.PreconditionFailed,
      httpStatusCode: 412,
      message: 'PreconditionFailed',
    })
  }
}
