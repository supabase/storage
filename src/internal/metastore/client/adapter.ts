import type { AnyCollection } from './collection'

/**
 * Token of one write of a row. Every write gives the row a new one, never used before, so a
 * token matches only the exact write it came from: not an older or newer state of the row,
 * and not a row deleted and created again. Opaque to callers.
 */
export type Version = string & { readonly __metastoreVersion: unique symbol }

/**
 * What a write requires of the row it replaces. Every write names it, so a write that
 * overwrites whatever is there says so:
 * - `absent`: there is no row.
 * - `{ version }`: the row is still the one that write left.
 * - `any`: nothing. The write always applies.
 */
export type Expect = 'absent' | 'any' | { readonly version: Version }

/**
 * Why a conditional write was refused.
 * - `conflict`: a row stood in the way: one exists where none was expected, or its version
 *   is not the one expected.
 * - `missing`: the write expected a version and there is no row.
 */
export type RefusalReason = 'conflict' | 'missing'

/** A row as it is stored, with the token of the write that left it. */
export interface Stored<R> {
  row: R
  version: Version
}

/** A refused write: it changed nothing. `current` is the row that stood in its way. */
export interface Refused<R> {
  ok: false
  reason: RefusalReason
  /**
   * Left out when there is no row: always with `missing`, and with `conflict` when the
   * row a create collided with is gone again.
   */
  current?: Stored<R>
}

/** The refusal of a write that expected `expect`, given the row found in its place. */
export function refused<R>(expect: Expect, current: Stored<R> | undefined): Refused<R> {
  const versioned = typeof expect === 'object'
  return { ok: false, reason: versioned && !current ? 'missing' : 'conflict', current }
}

/** Outcome of a write: the token it gave the row, or why it was refused. */
export type PutResult<R> = { ok: true; version: Version } | Refused<R>
/** Outcome of a delete. */
export type DeleteResult<R> = { ok: true } | Refused<R>

/** One page of a `list` or `scan`. */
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

/** What every call takes. */
export interface CallOptions {
  /** Stops the call. A write that was already sent may still be applied. */
  signal?: AbortSignal
}

export interface GetOptions extends CallOptions {
  /**
   * Reads by key see the latest write. `false` allows a read that may lag behind it, where
   * the backend has a cheaper one. Reads through an index always may lag.
   */
  consistent?: boolean
}

export interface PutOptions extends CallOptions {
  expect: Expect
}

export interface DeleteOptions extends CallOptions {
  /** A delete cannot expect the row to be absent. */
  expect: 'any' | { readonly version: Version }
}

/** A `list` as the adapter gets it: checked by the client, the limit filled in. */
export interface ListQuery extends CallOptions {
  /** A declared index. Left out: the key. */
  index?: string
  /** Equality on the leading columns of the key or index. Checked by the client. */
  where: AnyRow
  limit: number
  cursor?: string
  order: 'asc' | 'desc'
  /** As {@link GetOptions.consistent}. Always `false` with an index. */
  consistent?: boolean
}

/** A `scan` as the adapter gets it. */
export interface ScanQuery extends CallOptions {
  /** A declared index. Left out: the whole collection. */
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
   * Creates the row or replaces its declared columns. A declared column the row leaves
   * out is removed. Columns the collection does not declare are left as they are on a row
   * that exists, an expired one included. Only a create (`expect: 'absent'`) that takes
   * the place of an expired row starts without them. With `expect: { version }` a missing
   * row is a refusal, never a create.
   */
  put(c: AnyCollection, row: AnyRow, options: PutOptions): Promise<PutResult<AnyRow>>
  /** With `expect: 'any'`, deleting a row that does not exist succeeds. */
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
