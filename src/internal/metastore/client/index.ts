/**
 * The metastore client.
 *
 * Stable, used in production by the TUS locker: `get`, `put` and `delete` by key, `expect`
 * and versions, string, integer and optional columns.
 *
 * Provisional, with no production caller yet: `list`, `first`, `scan`, cursors, indexes,
 * collections with a `ttl`, defaults, and the other column types. They pass the conformance
 * suite on both adapters, and their shape may still change with their first caller.
 */
export type {
  AnyRow,
  CallOptions,
  DeleteOptions,
  DeleteResult,
  Expect,
  GetOptions,
  ListQuery,
  MetastoreAdapter,
  Page,
  PutOptions,
  PutResult,
  RefusalReason,
  Refused,
  ScanQuery,
  SchemaDrift,
  SchemaManager,
  Stored,
  Version,
} from './adapter'
export {
  MetastoreValidationError,
  NotSupportedError,
  refused,
  SchemaDriftError,
  WriteOutcomeUnknownError,
} from './adapter'
export type {
  AnyCollection,
  CollectionConfig,
  CollectionDef,
  CollectionMap,
  Columns,
  IndexName,
  IndexWhere,
  KeyOf,
  KeyWhere,
  Row,
  RowInput,
  RowInputOf,
  RowOf,
} from './collection'
export { collection, DEFAULT_VERSION_COLUMN, defineCollections } from './collection'
export type { AnyColumn, ColumnDef, ColumnKind, JsonValue } from './columns'
export { Column, t } from './columns'
export type {
  Collection,
  FirstArgs,
  IndexHandle,
  ListArgs,
  Metastore,
  MetastoreConfig,
  ScanArgs,
} from './metastore'
export { createMetastore, DEFAULT_LIST_LIMIT, MAX_LIST_LIMIT } from './metastore'
export type { Layout, ResolvedColumn } from './rows'
export {
  camelToSnake,
  lookupColumns,
  MAX_INDEX_VALUE_BYTES,
  MAX_KEY_BYTES,
  MAX_ROW_BYTES,
  newVersion,
  resolveLayout,
} from './rows'
