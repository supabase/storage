// biome-ignore-all lint/suspicious/noExplicitAny: AnyColumn matches a column of any value type and kind
/** The portable type of a column. It decides the TypeScript type and the checks the client runs. */
export type ColumnKind =
  | 'string'
  | 'number'
  | 'integer'
  | 'bigint'
  | 'boolean'
  | 'timestamp'
  | 'bytes'
  | 'json'
  | 'enum'
  | 'array'

/** What a column was declared as. Plain data: the client and the adapters both read it. */
export interface ColumnDef {
  readonly kind: ColumnKind
  /** How a missing value reads back. Unset: the column is required. */
  readonly absent?: 'undefined' | 'null'
  readonly hasDefault?: boolean
  /** Stored by a write that leaves the column out, and read for a stored row that lacks it. */
  readonly default?: unknown
  /** Longest string, in characters, or longest byte array. */
  readonly max?: number
  /** Name in the backend. Unset: the adapter derives it from the property name. */
  readonly name?: string
  /** `enum`: the allowed values. */
  readonly values?: readonly string[]
  /** `array`: the element type. */
  readonly element?: ColumnDef
}

/**
 * One column of a collection. `T` is its TypeScript type, `K` its portable kind, `Absent`
 * whether a row may lack it and `Defaulted` whether a write may leave it out.
 *
 * A column says nothing about how one backend stores it: the migration files own that, and
 * `verify` reports a table that cannot hold what the column allows.
 */
export class Column<
  T,
  K extends ColumnKind = ColumnKind,
  Absent extends boolean = false,
  Defaulted extends boolean = false,
> {
  declare readonly __type: T
  declare readonly __kind: K
  declare readonly __absent: Absent
  declare readonly __defaulted: Defaulted

  constructor(readonly def: ColumnDef) {}

  /** The row may lack the column. It then reads back as `undefined`. */
  optional(): Column<Exclude<T, null> | undefined, K, true, false> {
    return new Column({ ...this.def, absent: 'undefined', hasDefault: false, default: undefined })
  }

  /** The row may lack the column. It then reads back as `null`. Stored like `optional()`. */
  nullable(): Column<Exclude<T, undefined> | null, K, true, false> {
    return new Column({ ...this.def, absent: 'null', hasDefault: false, default: undefined })
  }

  /**
   * Value of the column where none was given. A write that leaves the column out stores
   * it, and a stored row that lacks the column (written before the column existed, or by
   * code that does not declare it) reads back with it.
   */
  default(
    value: Exclude<T, null | undefined>
  ): Column<Exclude<T, null | undefined>, K, false, true> {
    return new Column({ ...this.def, absent: undefined, hasDefault: true, default: value })
  }

  /**
   * Longest value the client accepts: characters of a string, bytes of a byte array. No
   * other column type has a length the client checks, so it is refused on those.
   */
  max(
    this: Column<T, 'string' | 'bytes', Absent, Defaulted>,
    length: number
  ): Column<T, K, Absent, Defaulted> {
    if (this.def.kind !== 'string' && this.def.kind !== 'bytes') {
      throw new Error(`metastore: max() is for string and bytes columns, not ${this.def.kind}`)
    }
    if (!Number.isSafeInteger(length) || length <= 0) {
      throw new Error('metastore: max() takes a positive integer')
    }
    return new Column({ ...this.def, max: length })
  }

  /** Name of the column in the backend, on every adapter. */
  column(name: string): Column<T, K, Absent, Defaulted> {
    if (!name) {
      throw new Error('metastore: column() takes a name')
    }
    return new Column({ ...this.def, name })
  }
}

/** A column of any type and kind. */
export type AnyColumn = Column<any, any, any, any>

/** JSON a column can hold. */
export type JsonValue =
  | string
  | number
  | boolean
  | null
  | readonly JsonValue[]
  | { readonly [key: string]: JsonValue }

/**
 * The column types. Each call starts a column that `optional()`, `nullable()`, `default()`,
 * `max()` and `column()` refine.
 */
export const t = {
  /** Text that reads back as written: no NUL, no half of a surrogate pair. */
  string: () => new Column<string, 'string'>({ kind: 'string' }),
  /** A finite double. Cannot be part of a key or an index: use `integer()` there. */
  number: () => new Column<number, 'number'>({ kind: 'number' }),
  /** A whole number within ±2^53, the integers every backend stores and orders exactly. */
  integer: () => new Column<number, 'integer'>({ kind: 'integer' }),
  /** A 64-bit signed integer. */
  bigint: () => new Column<bigint, 'bigint'>({ kind: 'bigint' }),
  boolean: () => new Column<boolean, 'boolean'>({ kind: 'boolean' }),
  /** A point in time, to the millisecond (to the second on the collection's `ttl` column). */
  timestamp: () => new Column<Date, 'timestamp'>({ kind: 'timestamp' }),
  bytes: () => new Column<Uint8Array, 'bytes'>({ kind: 'bytes' }),
  /**
   * Plain JSON, at most 32 levels deep: no Date, bigint or class instance. `T` itself is
   * not checked at run time. The value as a whole is never `null`, which is how a row
   * lacks a column: `nullable()` is for that. Inside the value `null` is kept.
   *
   * `NoInfer` keeps `T` at its default where the call sits among the columns of a
   * collection, which would otherwise make it `any`.
   */
  json: <T = JsonValue>(): Column<NoInfer<Exclude<T, null>>, 'json'> =>
    new Column({ kind: 'json' }),
  /** One of the given strings. As a key or index column its values follow the rules of one. */
  enum: <const V extends readonly [string, ...string[]]>(...values: V) =>
    new Column<V[number], 'enum'>({ kind: 'enum', values }),
  /** A list of one column type. The element is required and has no default. */
  array: <T, K extends ColumnKind>(element: Column<T, K, false, false>) =>
    new Column<T[], 'array'>({ kind: 'array', element: element.def }),
} as const
