// biome-ignore-all lint/suspicious/noExplicitAny: the type helpers match collections and columns of any shape
import type { AnyColumn, Column, ColumnDef } from './columns'

/** The columns of a collection, by the property name a row has them under. */
export type Columns = Record<string, AnyColumn>

/** Flattens an intersection of object types into one, so editors show the row itself. */
type Simplify<T> = { [K in keyof T]: T[K] } & {}

/** Columns every row has. */
type RequiredNames<C extends Columns> = {
  [K in keyof C]: C[K]['__absent'] extends true ? never : K
}[keyof C]

/** Columns a row may lack. */
type OptionalNames<C extends Columns> = {
  [K in keyof C]: C[K]['__absent'] extends true ? K : never
}[keyof C]

/** Columns a write may leave out: those a row may lack, and those with a default. */
type WritableOptionalNames<C extends Columns> = {
  [K in keyof C]: C[K]['__absent'] extends true ? K : C[K]['__defaulted'] extends true ? K : never
}[keyof C]

/** The row type of a set of columns, as reads return it. */
export type RowOf<C extends Columns> = Simplify<
  { [K in RequiredNames<C>]: C[K]['__type'] } & { [K in OptionalNames<C>]?: C[K]['__type'] }
>

/** The row a write takes: as {@link RowOf}, with the columns that have a default optional. */
export type RowInputOf<C extends Columns> = Simplify<
  { [K in Exclude<keyof C, WritableOptionalNames<C>>]: C[K]['__type'] } & {
    [K in WritableOptionalNames<C>]?: C[K]['__type']
  }
>

/**
 * Columns that can be part of the key: required, without a default, and a string. Some
 * backends key on strings only, so a number is not a key type.
 */
export type KeyColumnName<C extends Columns> = {
  [K in keyof C & string]: C[K] extends Column<any, 'string' | 'enum', false, false> ? K : never
}[keyof C & string]

/**
 * Columns that can be part of an index: a string or an integer. A row that lacks one is
 * not in the index.
 */
export type IndexColumnName<C extends Columns> = {
  [K in keyof C & string]: C[K] extends Column<any, 'string' | 'integer' | 'enum', boolean, boolean>
    ? K
    : never
}[keyof C & string]

/** Columns that can be the expiry column: a required timestamp. */
export type TtlColumnName<C extends Columns> = {
  [K in keyof C & string]: C[K] extends Column<any, 'timestamp', false, boolean> ? K : never
}[keyof C & string]

/** The columns of a key or an index: a partition column and, optionally, a sort column. */
type OneOrTwo<N extends string> = readonly [N] | readonly [N, N]

/** A declared collection, as {@link collection} returns it. */
export interface CollectionDef<
  C extends Columns = Columns,
  K extends readonly string[] = readonly string[],
  I extends Record<string, readonly string[]> = Record<string, readonly string[]>,
> {
  /** Name of the table in the backend. */
  readonly table: string
  readonly columns: C
  /** First column: partition. Second column, when there is one: sort order. */
  readonly key: K
  readonly indexes: I
  /** Column holding the time after which the row no longer exists. */
  readonly ttl?: string
  /** Backend name of the column the adapter keeps the version token in. */
  readonly versionColumn: string
}

/** A collection of any shape, as adapters and the untyped parts of the client take it. */
export type AnyCollection = CollectionDef<any, any, any>

/** What {@link collection} takes. */
export interface CollectionConfig<
  C extends Columns,
  K extends OneOrTwo<KeyColumnName<C>>,
  I extends Record<string, OneOrTwo<IndexColumnName<C>>>,
> {
  /** Name of the table in the backend. */
  table: string
  columns: C
  /** One or two columns. The first groups rows, the second orders them within a group. */
  key: K
  /** Other ways to look rows up, by name. A row that lacks an index column is not in it. */
  indexes?: I
  /** Column holding the time after which the row no longer exists. */
  ttl?: TtlColumnName<C>
  /** Backend name of the column that holds the version token. Default `version`. */
  versionColumn?: string
}

export const DEFAULT_VERSION_COLUMN = 'version'

/**
 * Declares a collection: typed columns, a key and optional indexes. The row, key and index
 * types of the client come from this value, and the adapters read it to map rows.
 *
 * ```ts
 * const credentials = collection({
 *   table: 'tenants_s3_credentials',
 *   columns: { tenantId: t.string(), id: t.string(), accessKey: t.string().max(64) },
 *   key: ['tenantId', 'id'],
 *   indexes: { byAccessKey: ['tenantId', 'accessKey'] },
 * })
 * ```
 */
export function collection<
  const C extends Columns,
  const K extends OneOrTwo<KeyColumnName<C>>,
  const I extends Record<string, OneOrTwo<IndexColumnName<C>>> = {},
>(config: CollectionConfig<C, K, I>): CollectionDef<C, K, I> {
  const def: CollectionDef<C, K, I> = {
    table: config.table,
    columns: config.columns,
    key: config.key,
    indexes: (config.indexes ?? {}) as I,
    ttl: config.ttl,
    versionColumn: config.versionColumn ?? DEFAULT_VERSION_COLUMN,
  }
  validateCollection(def)
  return def
}

const KEY_KINDS = new Set(['string', 'enum'])
const INDEX_KINDS = new Set(['string', 'integer', 'enum'])

/**
 * Throws when a collection is declared in a way the types would also refuse: for callers
 * that are not type checked, and for declarations built at run time.
 */
function validateCollection(def: AnyCollection): void {
  const fail = (message: string): never => {
    throw new Error(`metastore: collection "${def.table}": ${message}`)
  }
  const columns = def.columns as Record<string, { def: ColumnDef }>

  if (!def.table) {
    fail('table name is empty')
  }
  if (Object.keys(columns).length === 0) {
    fail('declares no columns')
  }

  const keyed = (name: string, where: string, isKey: boolean) => {
    const column = columns[name]?.def
    if (!column) {
      return fail(`${where} names "${name}", which is not a column`)
    }
    if (isKey) {
      if (!KEY_KINDS.has(column.kind)) {
        fail(`${where} column "${name}" must be a string or enum`)
      }
      if (column.absent) {
        fail(`${where} column "${name}" must be required`)
      }
      // Every write that left the column out would land on the one row of the default.
      if (column.hasDefault) {
        fail(`${where} column "${name}" cannot have a default`)
      }
    } else if (!INDEX_KINDS.has(column.kind)) {
      fail(`${where} column "${name}" must be a string, integer or enum`)
    }
  }
  const columnList = (names: readonly string[], where: string, isKey: boolean) => {
    if (names.length < 1 || names.length > 2) {
      fail(`${where} takes one or two columns`)
    }
    if (new Set(names).size !== names.length) {
      fail(`${where} names a column twice`)
    }
    for (const name of names) {
      keyed(name, where, isKey)
    }
  }

  columnList(def.key, 'key', true)
  for (const [name, index] of Object.entries(def.indexes as Record<string, readonly string[]>)) {
    if (name === 'key') {
      fail('"key" is not a valid index name')
    }
    columnList(index, `index "${name}"`, false)
  }

  if (def.ttl !== undefined) {
    const column = columns[def.ttl]?.def
    if (!column || column.kind !== 'timestamp' || column.absent) {
      fail(`ttl column "${def.ttl}" must be a required timestamp`)
    }
    if (def.key.includes(def.ttl)) {
      fail('ttl column cannot be part of the key')
    }
  }

  for (const [name, column] of Object.entries(columns)) {
    if (column.def.kind === 'enum' && !column.def.values?.length) {
      fail(`enum column "${name}" lists no values`)
    }
  }
}

/** The row type of a collection, as reads return it. */
export type Row<D extends AnyCollection> =
  D extends CollectionDef<infer C, any, any> ? RowOf<C> : never

/** The row a write to a collection takes: columns with a default may be left out. */
export type RowInput<D extends AnyCollection> =
  D extends CollectionDef<infer C, any, any> ? RowInputOf<C> : never

/** The full key of a collection. */
export type KeyOf<D extends AnyCollection> =
  D extends CollectionDef<infer C, infer K, any>
    ? Simplify<Pick<RowOf<C>, K[number] & keyof RowOf<C>>>
    : never

/** Names of the declared indexes. */
export type IndexName<D extends AnyCollection> =
  D extends CollectionDef<any, any, infer I> ? keyof I & string : never

/** Equality on the leading columns of a key or index: the first is required. */
export type WhereOf<R, Cols extends readonly string[]> = Simplify<
  { [P in Cols[0] & keyof R]-?: NonNullable<R[P]> } & {
    [P in Exclude<Cols[number], Cols[0]> & keyof R]?: NonNullable<R[P]>
  }
>

/** The `where` of a lookup by key. */
export type KeyWhere<D extends AnyCollection> =
  D extends CollectionDef<infer C, infer K, any> ? WhereOf<RowOf<C>, K> : never

/** The `where` of a lookup through index `N`. */
export type IndexWhere<D extends AnyCollection, N extends string> =
  D extends CollectionDef<infer C, any, infer I>
    ? N extends keyof I
      ? WhereOf<RowOf<C>, I[N]>
      : never
    : never

/** Collections by the name callers ask for them under. */
export type CollectionMap = Record<string, AnyCollection>

/**
 * The collections one metastore serves, by the name callers use
 * (`metastore.collection('credentials')`).
 */
export function defineCollections<const M extends CollectionMap>(collections: M): M {
  const tables = new Map<string, string>()
  for (const [name, def] of Object.entries(collections)) {
    const other = tables.get(def.table)
    if (other !== undefined) {
      throw new Error(`metastore: collections "${other}" and "${name}" share table "${def.table}"`)
    }
    tables.set(def.table, name)
  }
  return collections
}
