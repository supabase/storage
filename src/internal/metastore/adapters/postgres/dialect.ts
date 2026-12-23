import type { ColumnDef, ColumnKind } from '../../client'

/** A column of a live table, as the catalog describes it. */
export interface LiveColumn {
  /** `udt_name` of `information_schema.columns`. */
  readonly type: string
  /** Longest value a `varchar(n)` or `char(n)` column holds, in characters. */
  readonly maxLength?: number
  /** The collation the column was declared with. Undefined: the database's own. */
  readonly collation?: string
}

/** The type `postgresDdl` gives a column of each portable kind. */
const DEFAULT_TYPES: Record<ColumnKind, string> = {
  string: 'text',
  enum: 'text',
  number: 'double precision',
  integer: 'bigint',
  bigint: 'bigint',
  boolean: 'boolean',
  timestamp: 'timestamptz',
  bytes: 'bytea',
  json: 'jsonb',
  array: 'jsonb',
}

/**
 * The Postgres type a column of this kind is created with. The migration files own the
 * real type: a table may store the column as any type `verify` accepts for its kind.
 */
export function postgresType(def: ColumnDef): string {
  return DEFAULT_TYPES[def.kind]
}

/** Whether the column holds text: a string or an enum. */
export function isText(def: ColumnDef): boolean {
  return def.kind === 'string' || def.kind === 'enum'
}

/**
 * Whether the column is ordered with `COLLATE "C"`: text, unless the table stores it as
 * `uuid`, which has no collation and already orders by its bytes.
 */
export function isCollatable(def: ColumnDef, live?: LiveColumn): boolean {
  return isText(def) && live?.type !== 'uuid'
}

/** The type a JSON parameter is cast to: that of the live column, `jsonb` when unknown. */
export function jsonType(live?: LiveColumn): string {
  return live?.type === 'json' ? 'json' : 'jsonb'
}

/**
 * `udt_name`s that hold every value of each portable kind and give it back as written. A
 * type that holds only some (an `int8` column under a `number`, which may be 1.5) is a
 * mismatch. So is one that changes what it is given: `char(n)` pads with spaces, `name`
 * cuts at 63 bytes, and `citext` takes two cases of one key for the same row.
 *
 * `uuid` is here for tables that already key their rows by one. It takes UUIDs alone and
 * gives them back in lower case, which is on the collection that declares it a string.
 *
 * A `timestamp` column keeps no offset: it holds the right time only while every writer
 * and the database session use one time zone. The expiry column of a collection is
 * compared with the database clock, so `verify` takes `timestamptz` alone for it.
 */
export const COMPATIBLE_TYPES: Record<ColumnKind, readonly string[]> = {
  string: ['text', 'varchar', 'uuid'],
  enum: ['text', 'varchar'],
  number: ['float8', 'numeric'],
  integer: ['int8', 'numeric'],
  bigint: ['int8', 'numeric'],
  boolean: ['bool'],
  timestamp: ['timestamptz', 'timestamp'],
  bytes: ['bytea'],
  json: ['jsonb', 'json'],
  array: ['jsonb', 'json'],
}

/** An identifier in double quotes, safe to put into a statement. */
export function quote(identifier: string): string {
  return `"${identifier.replace(/"/g, '""')}"`
}
