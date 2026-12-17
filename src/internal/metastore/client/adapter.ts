import type { AnyCollection } from './collection'

/**
 * Token of one write of a row. Every write gives the row a new one, never used before, so a
 * token matches only the exact write it came from: not an older or newer state of the row,
 * and not a row deleted and created again. Opaque to callers.
 */
export type Version = string & { readonly __metastoreVersion: unique symbol }

/** What a write requires of the row it replaces. Left out: nothing, the write always applies. */
export type Expect = 'absent' | { readonly version: Version }

export interface Stored<R> {
  row: R
  version: Version
}

/**
 * Outcome of a conditional write. A refused write changed nothing and reports the row that
 * stood in its way. `current` is left out when there is no row any more: the row a create
 * collided with is gone again, or the row a versioned write expected does not exist.
 */
export type PutResult<R> = { ok: true; version: Version } | { ok: false; current?: Stored<R> }
export type DeleteResult<R> = { ok: true } | { ok: false; current?: Stored<R> }

export interface Page<R> {
  /** May hold fewer rows than the limit asked for, even when more exist. */
  rows: Stored<R>[]
  /** Where the next page starts. Left out after the last page. */
  cursor?: string
}

/**
 * A row as adapters see it: column property name to portable value, missing columns left
 * out. A row an adapter returns belongs to the caller, who may change it.
 */
export type AnyRow = Record<string, unknown>

export interface CallOptions {
  signal?: AbortSignal
}

export interface GetOptions extends CallOptions {
  /** Read the latest write. Only reads by key can ask for it. */
  consistent?: boolean
}

export interface PutOptions extends CallOptions {
  expect?: Expect
}

export interface DeleteOptions extends CallOptions {
  expect?: { readonly version: Version }
}

export interface ListQuery extends CallOptions {
  /** A declared index. Left out: the key. */
  index?: string
  /** Equality on the leading columns of the key or index. Checked by the client. */
  where: AnyRow
  limit: number
  cursor?: string
  order: 'asc' | 'desc'
  consistent?: boolean
}

export interface ScanQuery extends CallOptions {
  index?: string
  limit: number
  cursor?: string
}

/** One difference between a collection and the schema the backend has. */
export interface SchemaDrift {
  table: string
  kind:
    | 'missing-table'
    | 'key-mismatch'
    | 'missing-column'
    | 'column-type'
    | 'missing-index'
    | 'index-not-ready'
    | 'ttl'
  message: string
}

/** Schema work of one backend, kept apart from the data calls. */
export interface SchemaManager {
  /** Applies this backend's pending migration files. */
  migrate(): Promise<void>
  /**
   * Compares the collections with the live schema. Reports what a collection needs and the
   * backend lacks; columns and indexes the backend has on top are ignored.
   */
  verify(collections: readonly AnyCollection[]): Promise<SchemaDrift[]>
}

/**
 * The contract of a backend. Rows cross it as portable values: the adapter maps them to
 * its storage types by the collection it is handed.
 *
 * A row past the time in its `ttl` column does not exist: reads leave it out, a create
 * replaces it, a versioned write on it is refused, whether or not the backend has removed
 * the row yet. The time is compared with one clock per adapter: the process's on DynamoDB,
 * the database's on Postgres.
 *
 * A refused write changed nothing. When an adapter cannot tell whether a conditional write
 * was applied, the call rejects with a {@link WriteOutcomeUnknownError}; it is never
 * reported as refused.
 *
 * Optional members are capabilities. The client throws {@link NotSupportedError} when a
 * caller asks for one that is absent.
 */
export interface MetastoreAdapter {
  readonly name: string
  readonly schema: SchemaManager
  /** Optional one-time startup. */
  start?(): Promise<void>
  /** Releases what the adapter owns (connections, timers). */
  close(): Promise<void>
  get(c: AnyCollection, key: AnyRow, options: GetOptions): Promise<Stored<AnyRow> | undefined>
  /**
   * Creates the row or replaces its declared columns. Columns the collection does not
   * declare are left as they are. With `expect: { version }` a missing row is a refusal,
   * never a create.
   */
  put(c: AnyCollection, row: AnyRow, options: PutOptions): Promise<PutResult<AnyRow>>
  /** Without `expect`, deleting a row that does not exist succeeds. */
  delete(c: AnyCollection, key: AnyRow, options: DeleteOptions): Promise<DeleteResult<AnyRow>>
  /**
   * Rows matching `where`, ordered by the remaining columns of the key or index, strings
   * by their bytes. The order among rows equal on every index column is not promised.
   */
  list(c: AnyCollection, query: ListQuery): Promise<Page<AnyRow>>
  /** Every row of the collection or of one index, in no promised order. */
  scan?(c: AnyCollection, query: ScanQuery): Promise<Page<AnyRow>>
}

/** A caller asked for a capability the adapter does not have. */
export class NotSupportedError extends Error {
  constructor(adapter: string, capability: string) {
    super(`metastore: adapter "${adapter}" does not support ${capability}`)
    this.name = 'NotSupportedError'
  }
}

/** A row, key or query that does not fit its collection. Thrown before the backend is called. */
export class MetastoreValidationError extends Error {
  constructor(message: string) {
    super(`metastore: ${message}`)
    this.name = 'MetastoreValidationError'
  }
}

/** `update()` gave up: the row kept changing between its read and its write. */
export class ConflictError extends Error {
  constructor(table: string, attempts: number) {
    super(`metastore: "${table}": row kept changing over ${attempts} attempts`)
    this.name = 'ConflictError'
  }
}

/**
 * A conditional write was sent more than once and then refused. An earlier attempt may
 * have been applied and the row changed again since, so nobody can tell from the refusal
 * whether this write took effect. Read the row to find out.
 */
export class WriteOutcomeUnknownError extends Error {
  constructor(table: string) {
    super(`metastore: "${table}": a retried conditional write was refused, its outcome is unknown`)
    this.name = 'WriteOutcomeUnknownError'
  }
}

/** The live schema lacks something a collection needs and the metastore was told to refuse that. */
export class SchemaDriftError extends Error {
  constructor(readonly drift: readonly SchemaDrift[]) {
    super(
      `metastore: schema does not match the collections: ${drift.map((d) => `${d.table}: ${d.message}`).join('; ')}`
    )
    this.name = 'SchemaDriftError'
  }
}
