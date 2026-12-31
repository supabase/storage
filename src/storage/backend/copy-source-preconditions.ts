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

export function validCopySourceDate(date?: Date) {
  return date && !Number.isNaN(date.getTime()) ? date : undefined
}

export function hasCopySourcePreconditions(conditions: CopySourcePreconditions) {
  return (
    conditions.ifMatch !== undefined ||
    conditions.ifNoneMatch !== undefined ||
    validCopySourceDate(conditions.ifModifiedSince) !== undefined ||
    validCopySourceDate(conditions.ifUnmodifiedSince) !== undefined
  )
}

function isWildcard(value: string) {
  return value.trim() === '*'
}

function matchesCopySourceETag(
  condition: string,
  eTag: string,
  options?: { comparison?: 'strong' | 'weak' }
) {
  if (isWildcard(condition)) {
    return true
  }
  return eTag.trim().length > 0 && matchesETag(condition, eTag, options)
}

export function needsCopySourceETag(conditions: CopySourcePreconditions): boolean {
  return (
    (conditions.ifMatch !== undefined && !isWildcard(conditions.ifMatch)) ||
    (conditions.ifNoneMatch !== undefined && !isWildcard(conditions.ifNoneMatch))
  )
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
    failed = !matchesCopySourceETag(conditions.ifMatch, eTag, { comparison: 'strong' })
  } else if (lastModified && conditions.ifUnmodifiedSince) {
    failed = toSeconds(lastModified) > toSeconds(conditions.ifUnmodifiedSince)
  }

  if (!failed && conditions.ifNoneMatch !== undefined) {
    failed = matchesCopySourceETag(conditions.ifNoneMatch, eTag)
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
