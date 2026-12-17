import type { AdapterType, ColumnDef, ColumnKind } from '../../client'

const type = <K extends ColumnKind>(name: string): AdapterType<K> => ({
  adapter: 'postgres',
  type: name,
})

/**
 * Postgres storage types for `column.adapterType(...)`. Each lists the portable kinds it
 * can hold, so `t.string().adapterType(pg.integer())` does not compile.
 */
export const pg = {
  text: () => type<'string' | 'enum'>('text'),
  varchar: (length: number) => type<'string' | 'enum'>(`varchar(${length})`),
  uuid: () => type<'string'>('uuid'),
  integer: () => type<'number'>('integer'),
  bigint: () => type<'number' | 'bigint'>('bigint'),
  doublePrecision: () => type<'number'>('double precision'),
  numeric: () => type<'number' | 'bigint'>('numeric'),
  boolean: () => type<'boolean'>('boolean'),
  timestamptz: () => type<'timestamp'>('timestamptz'),
  bytea: () => type<'bytes'>('bytea'),
  jsonb: () => type<'json' | 'array'>('jsonb'),
  json: () => type<'json' | 'array'>('json'),
} as const

const DEFAULT_TYPES: Record<ColumnKind, string> = {
  string: 'text',
  enum: 'text',
  number: 'double precision',
  bigint: 'bigint',
  boolean: 'boolean',
  timestamp: 'timestamptz',
  bytes: 'bytea',
  json: 'jsonb',
  array: 'jsonb',
}

/** The Postgres type a column is stored as. */
export function postgresType(def: ColumnDef): string {
  return def.adapterTypes?.postgres ?? DEFAULT_TYPES[def.kind]
}

/** Whether the column is stored as text that has a collation. `uuid` already orders by its bytes. */
export function isCollatable(def: ColumnDef): boolean {
  return (def.kind === 'string' || def.kind === 'enum') && postgresType(def) !== 'uuid'
}

/** `udt_name`s of `information_schema.columns` that can hold each portable kind. */
export const COMPATIBLE_TYPES: Record<ColumnKind, readonly string[]> = {
  string: ['text', 'varchar', 'bpchar', 'uuid', 'citext', 'name'],
  enum: ['text', 'varchar', 'bpchar', 'citext'],
  number: ['float8', 'float4', 'int2', 'int4', 'int8', 'numeric'],
  bigint: ['int8', 'numeric'],
  boolean: ['bool'],
  timestamp: ['timestamptz', 'timestamp'],
  bytes: ['bytea'],
  json: ['jsonb', 'json'],
  array: ['jsonb', 'json'],
}

export function quote(identifier: string): string {
  return `"${identifier.replace(/"/g, '""')}"`
}
