import type { PutVectorsInput } from '@aws-sdk/client-s3vectors'
import { ERRORS } from '@internal/errors'

export const MIN_VECTOR_DIMENSIONS = 1
export const MAX_S3_QUERY_TOP_K = 10_000
export const MAX_PGVECTOR_QUERY_TOP_K = 100
export const MAX_QUERY_FILTER_DEPTH = 32
export const MAX_QUERY_NEXT_TOKEN_LENGTH = 4_096
export const MAX_LIST_RESULTS = 1_000
export const MAX_SEGMENT_COUNT = 16
export const MAX_PUT_VECTORS = 500
export const MAX_GET_VECTOR_KEYS = 100
export const MAX_DELETE_VECTOR_KEYS = 500
export const MAX_VECTOR_KEY_LENGTH = 1_024
export const MAX_TOTAL_METADATA_BYTES = 40 * 1_024
export const MAX_VECTOR_METADATA_KEY_LENGTH = MAX_TOTAL_METADATA_BYTES

export function validateVectorKey(key: unknown, parameterName: string): void {
  if (typeof key !== 'string' || !hasValidVectorKeyLength(key)) {
    throw ERRORS.InvalidParameter(parameterName, {
      message: `${parameterName} must be between 1 and ${MAX_VECTOR_KEY_LENGTH} characters`,
    })
  }
}

function exceedsLogicalFilterDepth(node: unknown, maxDepth: number, depth: number): boolean {
  if (typeof node !== 'object' || node === null || Array.isArray(node)) {
    return false
  }

  for (const op of ['$and', '$or'] as const) {
    const children = (node as Record<string, unknown>)[op]
    if (!Array.isArray(children)) continue
    const nextDepth = depth + 1
    if (nextDepth > maxDepth) {
      return true
    }
    for (const child of children) {
      if (exceedsLogicalFilterDepth(child, maxDepth, nextDepth)) {
        return true
      }
    }
  }

  return false
}

export function exceedsQueryFilterDepth(
  filter: unknown,
  maxDepth = MAX_QUERY_FILTER_DEPTH
): boolean {
  return exceedsLogicalFilterDepth(filter, maxDepth, 0)
}

export function validateQueryFilterDepth(filter: unknown, maxDepth = MAX_QUERY_FILTER_DEPTH): void {
  if (exceedsQueryFilterDepth(filter, maxDepth)) {
    throw ERRORS.InvalidParameter('filter', {
      message: `filter exceeds maximum nesting depth of ${maxDepth}`,
    })
  }
}

function hasValidVectorKeyLength(key: string): boolean {
  if (key.length <= MAX_VECTOR_KEY_LENGTH) return key.length > 0
  if (key.length > MAX_VECTOR_KEY_LENGTH * 2) return false
  let length = 0
  for (const _character of key) {
    if (++length > MAX_VECTOR_KEY_LENGTH) return false
  }
  return true
}

export function validateVectorKeys(keys: string[] | undefined, max: number): string[] {
  if (!Array.isArray(keys) || keys.length < 1 || keys.length > max) {
    throw ERRORS.InvalidParameter('keys', {
      message: `keys must contain between 1 and ${max} entries`,
    })
  }

  for (const key of keys) {
    validateVectorKey(key, 'keys')
  }

  return keys
}

export function validatePutVectors(
  vectors: PutVectorsInput['vectors']
): NonNullable<PutVectorsInput['vectors']> {
  if (!Array.isArray(vectors) || vectors.length < 1 || vectors.length > MAX_PUT_VECTORS) {
    throw ERRORS.InvalidParameter('vectors', {
      message: `vectors must contain between 1 and ${MAX_PUT_VECTORS} entries`,
    })
  }

  const seenKeys = new Set<string>()

  for (const vector of vectors) {
    if (!vector || vector.key === undefined) {
      throw ERRORS.MissingParameter('vectors.key')
    }

    validateVectorKey(vector.key, 'vectors.key')

    if (seenKeys.has(vector.key)) {
      throw ERRORS.InvalidParameter('vectors', {
        message: 'Request must not contain duplicate keys',
      })
    }

    seenKeys.add(vector.key)
  }

  return vectors
}
