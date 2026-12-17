// biome-ignore-all lint/suspicious/noExplicitAny: AnyColumn matches a column of any value type and kind
/** The portable type of a column. It decides the TypeScript type and the checks the client runs. */
export type ColumnKind =
  | 'string'
  | 'number'
  | 'bigint'
  | 'boolean'
  | 'timestamp'
  | 'bytes'
  | 'json'
  | 'enum'
  | 'array'

/**
 * A storage type of one adapter (`pg.varchar(64)`). It decides how the column is stored on
 * that adapter and nothing else: the TypeScript type and the checks stay those of the
 * portable type. `K` lists the portable kinds it can hold, so a mismatch does not compile.
 */
export interface AdapterType<K extends ColumnKind = ColumnKind> {
  readonly adapter: string
  readonly type: string
  /** Type-level only: makes `AdapterType` contravariant in `K`. */
  readonly __accepts?: (kind: K) => void
}

export interface ColumnDef {
  readonly kind: ColumnKind
  /** How a missing value reads back. Unset: the column is required. */
  readonly absent?: 'undefined' | 'null'
  readonly hasDefault?: boolean
  /** Fills a value the stored row lacks, on read. */
  readonly default?: unknown
  /** Longest string, in characters, or longest byte array. */
  readonly max?: number
  /** Name in the backend. Unset: the adapter derives it from the property name. */
  readonly name?: string
  /** `enum`: the allowed values. */
  readonly values?: readonly string[]
  /** `array`: the element type. */
  readonly element?: ColumnDef
  /** Storage type per adapter name. */
  readonly adapterTypes?: Readonly<Record<string, string>>
}

/**
 * One column of a collection. `T` is its TypeScript type, `K` its portable kind and
 * `Absent` whether a row may lack it.
 */
export class Column<T, K extends ColumnKind = ColumnKind, Absent extends boolean = false> {
  declare readonly __type: T
  declare readonly __kind: K
  declare readonly __absent: Absent

  constructor(readonly def: ColumnDef) {}

  /** The row may lack the column. It then reads back as `undefined`. */
  optional(): Column<Exclude<T, null> | undefined, K, true> {
    return new Column({ ...this.def, absent: 'undefined', hasDefault: false, default: undefined })
  }

  /** The row may lack the column. It then reads back as `null`. Stored like `optional()`. */
  nullable(): Column<Exclude<T, undefined> | null, K, true> {
    return new Column({ ...this.def, absent: 'null', hasDefault: false, default: undefined })
  }

  /**
   * Value used when a stored row lacks the column: rows written before the column existed
   * read back with it. Writes still have to carry a value.
   */
  default(value: Exclude<T, null | undefined>): Column<Exclude<T, null | undefined>, K, false> {
    return new Column({ ...this.def, absent: undefined, hasDefault: true, default: value })
  }

  /** Longest value the client accepts: characters of a string, bytes of a byte array. */
  max(length: number): Column<T, K, Absent> {
    if (!Number.isSafeInteger(length) || length <= 0) {
      throw new Error('metastore: max() takes a positive integer')
    }
    return new Column({ ...this.def, max: length })
  }

  /** Name of the column in the backend, on every adapter. */
  column(name: string): Column<T, K, Absent> {
    if (!name) {
      throw new Error('metastore: column() takes a name')
    }
    return new Column({ ...this.def, name })
  }

  /** Storage type on one adapter. Chain once per adapter. */
  adapterType(type: AdapterType<K>): Column<T, K, Absent> {
    return new Column({
      ...this.def,
      adapterTypes: { ...this.def.adapterTypes, [type.adapter]: type.type },
    })
  }
}

export type AnyColumn = Column<any, any, any>

/** JSON a column can hold. */
export type JsonValue =
  | string
  | number
  | boolean
  | null
  | readonly JsonValue[]
  | { readonly [key: string]: JsonValue }

export const t = {
  string: () => new Column<string, 'string'>({ kind: 'string' }),
  /** A finite double. Integers are exact up to 2^53. */
  number: () => new Column<number, 'number'>({ kind: 'number' }),
  bigint: () => new Column<bigint, 'bigint'>({ kind: 'bigint' }),
  boolean: () => new Column<boolean, 'boolean'>({ kind: 'boolean' }),
  /** A point in time, to the millisecond (to the second on the collection's `ttl` column). */
  timestamp: () => new Column<Date, 'timestamp'>({ kind: 'timestamp' }),
  bytes: () => new Column<Uint8Array, 'bytes'>({ kind: 'bytes' }),
  /**
   * Plain JSON, at most 32 levels deep: no Date, bigint or class instance. `T` itself is
   * not checked at run time.
   */
  json: <T = JsonValue>() => new Column<T, 'json'>({ kind: 'json' }),
  enum: <const V extends readonly [string, ...string[]]>(...values: V) =>
    new Column<V[number], 'enum'>({ kind: 'enum', values }),
  array: <T, K extends ColumnKind>(element: Column<T, K, false>) =>
    new Column<T[], 'array'>({ kind: 'array', element: element.def }),
} as const
