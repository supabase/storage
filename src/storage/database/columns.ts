import { quoteIdentifier } from '@internal/database'

export interface SelectColumnPolicy {
  readonly excludeObjectNameLowerFromWildcard?: boolean
  readonly excludeUserMetadata?: boolean
  readonly excludeMultipartMetadata?: boolean
  readonly excludeBucketType?: boolean
  readonly syntheticBucketType?: boolean
  readonly syntheticBucketVersioningStatus?: boolean
  readonly syntheticObjectVersioning?: boolean
}

function policy(rules: SelectColumnPolicy = {}) {
  return Object.freeze(rules)
}

export const SelectColumnPolicy = Object.freeze({
  none: policy(),
  objectWithoutNameLower: policy({
    excludeObjectNameLowerFromWildcard: true,
  }),
  objectWithoutUserMetadata: policy({
    excludeUserMetadata: true,
  }),
  objectWithoutVersioning: policy({ syntheticObjectVersioning: true }),
  objectWithoutUserMetadataOrVersioning: policy({
    excludeUserMetadata: true,
    syntheticObjectVersioning: true,
  }),
  multipartWithoutUserMetadata: policy({
    excludeUserMetadata: true,
  }),
  multipartWithoutMetadata: policy({
    excludeMultipartMetadata: true,
  }),
  multipartWithoutUserOrMultipartMetadata: policy({
    excludeUserMetadata: true,
    excludeMultipartMetadata: true,
  }),
  bucketWithoutType: policy({ excludeBucketType: true }),
  bucketWithoutVersioningStatus: policy({ syntheticBucketVersioningStatus: true }),
  bucketWithoutTypeOrVersioningStatus: policy({
    excludeBucketType: true,
    syntheticBucketVersioningStatus: true,
  }),
  syntheticBucket: policy({ syntheticBucketType: true }),
})

const DEFAULT_SELECT_COLUMNS = '"id"'
const SYNTHETIC_BUCKET_TYPE = `'STANDARD' AS "type"`
const SYNTHETIC_BUCKET_VERSIONING_STATUS = `'DISABLED' AS "versioning_status"`
const SYNTHETIC_OBJECT_ARCHIVED_AT = `NULL::timestamptz AS "archived_at"`
const SYNTHETIC_OBJECT_IS_DELETE_MARKER = `false AS "is_delete_marker"`
const SYNTHETIC_OBJECT_IS_VERSIONED = `false AS "is_versioned"`
const OBJECT_PUBLIC_COLUMNS_WITHOUT_NAME_LOWER = [
  '"id"',
  '"bucket_id"',
  '"name"',
  '"owner"',
  '"owner_id"',
  '"version"',
  '"created_at"',
  '"updated_at"',
  '"last_accessed_at"',
  '"metadata"',
  '"user_metadata"',
  '"path_tokens"',
  '"archived_at"',
  '"is_delete_marker"',
  '"is_versioned"',
].join(', ')

const selectColumnsCache = new Map<SelectColumnPolicy, Map<string, string>>()

export function selectColumns(
  columns: string,
  policy: SelectColumnPolicy = SelectColumnPolicy.none
): string {
  let policyCache = selectColumnsCache.get(policy)
  const cached = policyCache?.get(columns)

  if (cached !== undefined) {
    return cached
  }

  const selected: string[] = []
  let addSyntheticBucketType = false
  let addSyntheticBucketVersioningStatus = false
  let addSyntheticObjectArchivedAt = false
  let addSyntheticObjectIsDeleteMarker = false
  let addSyntheticObjectIsVersioned = false
  let requestedRealBucketColumn = false

  for (const value of columns.split(',')) {
    const column = value.trim()
    if (column.length === 0) {
      requestedRealBucketColumn ||= policy.syntheticBucketType === true
      continue
    }

    if (column === 'user_metadata' && policy.excludeUserMetadata) {
      continue
    }
    if (column === 'metadata' && policy.excludeMultipartMetadata) {
      continue
    }
    if (column === 'type') {
      if (policy.syntheticBucketType) {
        addSyntheticBucketType = true
        continue
      }
      if (policy.excludeBucketType) {
        continue
      }
    }
    if (column === 'versioning_status' && policy.syntheticBucketVersioningStatus) {
      addSyntheticBucketVersioningStatus = true
      continue
    }
    if (policy.syntheticObjectVersioning) {
      if (column === 'archived_at') {
        addSyntheticObjectArchivedAt = true
        continue
      }
      if (column === 'is_delete_marker') {
        addSyntheticObjectIsDeleteMarker = true
        continue
      }
      if (column === 'is_versioned') {
        addSyntheticObjectIsVersioned = true
        continue
      }
    }

    requestedRealBucketColumn = true
    selected.push(
      column === '*'
        ? policy.excludeObjectNameLowerFromWildcard
          ? OBJECT_PUBLIC_COLUMNS_WITHOUT_NAME_LOWER
          : '*'
        : quoteIdentifier(column)
    )
  }

  if (addSyntheticBucketType) {
    if (selected.length === 0 && requestedRealBucketColumn) {
      selected.push(DEFAULT_SELECT_COLUMNS)
    }
    selected.push(SYNTHETIC_BUCKET_TYPE)
  }
  if (addSyntheticBucketVersioningStatus) {
    selected.push(SYNTHETIC_BUCKET_VERSIONING_STATUS)
  }
  if (addSyntheticObjectArchivedAt) {
    selected.push(SYNTHETIC_OBJECT_ARCHIVED_AT)
  }
  if (addSyntheticObjectIsDeleteMarker) {
    selected.push(SYNTHETIC_OBJECT_IS_DELETE_MARKER)
  }
  if (addSyntheticObjectIsVersioned) {
    selected.push(SYNTHETIC_OBJECT_IS_VERSIONED)
  }

  const sql = selected.length ? selected.join(', ') : DEFAULT_SELECT_COLUMNS

  if (policyCache === undefined) {
    policyCache = new Map()
    selectColumnsCache.set(policy, policyCache)
  }
  policyCache.set(columns, sql)

  return sql
}
