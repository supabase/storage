import { FromSchema } from 'json-schema-to-ts'
import { bucketSchema } from './bucket'

export const OBJECT_LISTING_FILTER_MODES = ['exclude', 'include', 'only'] as const
export type ObjectListingFilterMode = (typeof OBJECT_LISTING_FILTER_MODES)[number]

// `buckets` stays inline. The serializer checks `anyOf` with its own validator, which cannot follow a
// reference to a shared schema from here. Without the `$id`, this copy does not clash with that schema.
const { $id: _bucketSchemaId, ...inlineBucketSchema } = bucketSchema

export const objectSchema = {
  $id: 'objectSchema',
  type: 'object',
  properties: {
    name: { type: 'string' },
    bucket_id: { type: 'string' },
    owner: { type: 'string' },
    owner_id: { type: 'string' },
    version: { type: 'string' },
    id: { anyOf: [{ type: 'string' }, { type: 'null' }] },
    updated_at: { anyOf: [{ type: 'string' }, { type: 'null' }] },
    created_at: { anyOf: [{ type: 'string' }, { type: 'null' }] },
    last_accessed_at: { anyOf: [{ type: 'string' }, { type: 'null' }] },
    metadata: {
      anyOf: [{ type: 'object', additionalProperties: true }, { type: 'null' }],
    },
    user_metadata: {
      anyOf: [{ type: 'object', additionalProperties: true }, { type: 'null' }],
    },
    archived_at: { anyOf: [{ type: 'string' }, { type: 'null' }] },
    is_delete_marker: { type: 'boolean' },
    is_versioned: { type: 'boolean' },
    buckets: inlineBucketSchema,
  },
  required: ['name'],
  additionalProperties: false,
  examples: [
    {
      name: 'folder/cat.png',
      bucket_id: 'avatars',
      owner: '317eadce-631a-4429-a0bb-f19a7a517b4a',
      id: 'eaa8bdb5-2e00-4767-b5a9-d2502efe2196',
      updated_at: '2021-04-06T16:30:35.394674+00:00',
      created_at: '2021-04-06T16:30:35.394674+00:00',
      last_accessed_at: '2021-04-06T16:30:35.394674+00:00',
      metadata: {
        size: 1234,
      },
    },
  ],
} as const

export type Obj = FromSchema<typeof objectSchema>

/**
 * Safely reads a numeric metadata field (e.g. size, contentLength).
 * Accepts numeric strings too, since the value may be stored as either.
 */
export function parseMetadataNumber(value: unknown): number | undefined {
  if (typeof value === 'number' && Number.isSafeInteger(value)) {
    return value
  }

  if (typeof value === 'string' && /^\d+$/.test(value)) {
    const parsed = Number(value)
    if (Number.isSafeInteger(parsed)) {
      return parsed
    }
  }
}

export function parseObjectSize(value: unknown): number | undefined {
  const size = parseMetadataNumber(value)
  return size !== undefined && size >= 0 ? size : undefined
}

/**
 * The byte size recorded on an object row's metadata, or 0 if it has none.
 */
export function metadataSize(metadata: Obj['metadata']): number {
  return parseMetadataNumber(metadata?.size) ?? 0
}

/**
 * How many objects a removed row accounts for: 1 for a row holding bytes, 0 for
 * a delete marker or no row. Counts rows, not bytes, so zero-byte objects count.
 */
export function objectsFreed(row?: object | null): number {
  return row && !(row as { is_delete_marker?: boolean | null }).is_delete_marker ? 1 : 0
}

export const objectListEntrySchema = {
  $id: 'objectListEntrySchema',
  type: 'object',
  properties: {
    ...objectSchema.properties,
    version: { anyOf: [{ type: 'string' }, { type: 'null' }] },
    is_delete_marker: { anyOf: [{ type: 'boolean' }, { type: 'null' }] },
    is_versioned: { anyOf: [{ type: 'boolean' }, { type: 'null' }] },
  },
  required: ['name'],
  additionalProperties: false,
} as const

export type ObjectListEntry = FromSchema<typeof objectListEntrySchema>

// list-v2 never joins buckets.
const { buckets: _buckets, ...objectListV2EntryProperties } = objectListEntrySchema.properties

// Folder entries carry `id: null`, no metadata, and the timestamps of one object under the folder.
// search_v2 rows also carry `key`, the entry's last path segment.
export const objectListV2EntrySchema = {
  $id: 'objectListV2EntrySchema',
  type: 'object',
  properties: {
    ...objectListV2EntryProperties,
    key: { type: 'string' },
  },
  required: ['name'],
  additionalProperties: false,
} as const
