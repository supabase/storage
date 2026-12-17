import {
  type AnyCollection,
  type AnyRow,
  type ColumnDef,
  camelToSnake,
  type DeleteOptions,
  type DeleteResult,
  type GetOptions,
  type ListQuery,
  type MetastoreAdapter,
  MetastoreValidationError,
  newVersion,
  type Page,
  type PutOptions,
  type PutResult,
  type ResolvedColumn,
  resolveColumns,
  type ScanQuery,
  type SchemaManager,
  type Stored,
  type Version,
} from '../../client'
import { postgresType, quote } from './dialect'
import { PostgresSchemaManager } from './schema'

/** What the adapter needs from a Postgres connection or pool. `pgQueryable` wraps a `pg` pool. */
export interface PgQueryable {
  query(
    statement: { text: string; values?: unknown[] },
    options?: { signal?: AbortSignal }
  ): Promise<{ rows: Record<string, unknown>[]; rowCount?: number | null }>
}

export interface PostgresAdapterOptions {
  db: PgQueryable
  /** Schema of the tables. Default `public`. */
  schema?: string
  /** Applies the migration files that own these tables. Unset: `migrate()` does nothing. */
  migrate?: () => Promise<void>
  /** Called by `close()`. The adapter does not own the connection by itself. */
  close?: () => Promise<void>
  /** Wall clock in ms, for row expiry. */
  now?: () => number
}

interface Mapping {
  readonly table: string
  readonly columns: ResolvedColumn[]
  readonly keys: ResolvedColumn[]
  readonly values: ResolvedColumn[]
  readonly byProp: Map<string, ResolvedColumn>
  readonly ttl?: ResolvedColumn
  readonly version: string
  readonly select: string
}

/**
 * Postgres adapter: one table per collection with real columns (snake case by default), the
 * version token in a text column, indexes as ordinary B-tree indexes.
 *
 * Every write is one statement. A conditional write carries its condition in the `WHERE`,
 * which Postgres checks again on the newest row after waiting for a concurrent writer, so
 * two writers cannot both pass.
 */
export function postgres(options: PostgresAdapterOptions): MetastoreAdapter {
  return new PostgresAdapter(options)
}

/** A `pg` pool or client as a {@link PgQueryable}. An aborted call stops waiting; the query itself runs on. */
export function pgQueryable(pool: {
  query(statement: {
    text: string
    values?: unknown[]
  }): Promise<{ rows: Record<string, unknown>[]; rowCount?: number | null }>
}): PgQueryable {
  return {
    query: (statement, options) => {
      const signal = options?.signal
      if (signal?.aborted) {
        // Nothing is sent for a call that was stopped before it started.
        return Promise.reject(signal.reason ?? new Error('aborted'))
      }
      return abortable(pool.query(statement), signal)
    },
  }
}

class PostgresAdapter implements MetastoreAdapter {
  readonly name = 'postgres'
  readonly schema: SchemaManager

  private readonly db: PgQueryable
  private readonly schemaName: string
  private readonly now: () => number
  private readonly onClose?: () => Promise<void>
  private readonly mappings = new WeakMap<AnyCollection, Mapping>()

  constructor(options: PostgresAdapterOptions) {
    this.db = options.db
    this.schemaName = options.schema ?? 'public'
    this.now = options.now ?? Date.now
    this.onClose = options.close
    this.schema = new PostgresSchemaManager(options.db, this.schemaName, options.migrate)
  }

  async close(): Promise<void> {
    await this.onClose?.()
  }

  async get(
    c: AnyCollection,
    key: AnyRow,
    options: GetOptions
  ): Promise<Stored<AnyRow> | undefined> {
    const m = this.mapping(c)
    const p = new Params()
    const result = await this.db.query(
      {
        text: `SELECT ${m.select} FROM ${m.table} WHERE ${this.keyIs(m, p, key)}${this.andAlive(m, p)}`,
        values: p.values,
      },
      { signal: options.signal }
    )
    return result.rows.length > 0 ? this.stored(m, result.rows[0]) : undefined
  }

  async put(c: AnyCollection, row: AnyRow, options: PutOptions): Promise<PutResult<AnyRow>> {
    const m = this.mapping(c)
    const p = new Params()
    const version = newVersion()
    let text: string

    if (options.expect !== undefined && options.expect !== 'absent') {
      // A missing row matches nothing, so this never creates one.
      const sets = m.values.map(
        (column) => `${quote(column.name)} = ${this.param(p, column, row[column.prop])}`
      )
      sets.push(`${quote(m.version)} = ${p.add(version)}`)
      text =
        `UPDATE ${m.table} SET ${sets.join(', ')} WHERE ${this.keyIs(m, p, row)}` +
        ` AND ${this.versionIs(m, p, options.expect.version)}${this.andAlive(m, p)} RETURNING 1`
    } else {
      const names = [...m.columns.map((column) => quote(column.name)), quote(m.version)]
      const values = [
        ...m.columns.map((column) => this.param(p, column, row[column.prop])),
        p.add(version),
      ]
      const replace = [...m.values.map((column) => column.name), m.version]
        .map((name) => `${quote(name)} = EXCLUDED.${quote(name)}`)
        .join(', ')
      const conflict = `ON CONFLICT (${m.keys.map((column) => quote(column.name)).join(', ')})`

      let onConflict: string
      if (options.expect === undefined) {
        onConflict = `${conflict} DO UPDATE SET ${replace}`
      } else if (m.ttl) {
        // An expired row still in the table counts as no row: the create replaces it.
        onConflict = `${conflict} DO UPDATE SET ${replace} WHERE m.${quote(m.ttl.name)} <= ${p.add(new Date(this.now()))}`
      } else {
        onConflict = `${conflict} DO NOTHING`
      }
      text = `INSERT INTO ${m.table} AS m (${names.join(', ')}) VALUES (${values.join(', ')}) ${onConflict} RETURNING 1`
    }

    const result = await this.db.query({ text, values: p.values }, { signal: options.signal })
    if (result.rows.length > 0) {
      return { ok: true, version }
    }
    return { ok: false, current: await this.get(c, row, { signal: options.signal }) }
  }

  async delete(
    c: AnyCollection,
    key: AnyRow,
    options: DeleteOptions
  ): Promise<DeleteResult<AnyRow>> {
    const m = this.mapping(c)
    const p = new Params()
    let text = `DELETE FROM ${m.table} WHERE ${this.keyIs(m, p, key)}`
    if (!options.expect) {
      await this.db.query({ text, values: p.values }, { signal: options.signal })
      return { ok: true }
    }

    text += ` AND ${this.versionIs(m, p, options.expect.version)}${this.andAlive(m, p)} RETURNING 1`
    const result = await this.db.query({ text, values: p.values }, { signal: options.signal })
    if (result.rows.length > 0) {
      return { ok: true }
    }
    return { ok: false, current: await this.get(c, key, { signal: options.signal }) }
  }

  list(c: AnyCollection, query: ListQuery): Promise<Page<AnyRow>> {
    return this.select(c, query.index, query.where, query)
  }

  scan(c: AnyCollection, query: ScanQuery): Promise<Page<AnyRow>> {
    return this.select(c, query.index, {}, { ...query, order: 'asc' })
  }

  private async select(
    c: AnyCollection,
    index: string | undefined,
    where: AnyRow,
    query: { limit: number; cursor?: string; order: 'asc' | 'desc'; signal?: AbortSignal }
  ): Promise<Page<AnyRow>> {
    const m = this.mapping(c)
    const p = new Params()
    const over = this.columnsOf(c, index).map((prop) => m.byProp.get(prop) as ResolvedColumn)
    // The key columns after the index columns give every row its own place in the order.
    const order = [...over, ...m.keys.filter((column) => !over.includes(column))]

    const conditions: string[] = []
    for (const column of over) {
      const value = where[column.prop]
      if (value !== undefined) {
        conditions.push(`${quote(column.name)} = ${this.param(p, column, value)}`)
      } else if (index !== undefined) {
        // A row that lacks an index column is not in the index.
        conditions.push(`${quote(column.name)} IS NOT NULL`)
      }
    }
    if (m.ttl) {
      conditions.push(this.alive(m, p))
    }

    const after = decodeCursor(query.cursor, order.length)
    if (after) {
      const columns = order.map((column) => quote(column.name)).join(', ')
      const values = after.map((value) => p.add(value)).join(', ')
      conditions.push(`(${columns}) ${query.order === 'asc' ? '>' : '<'} (${values})`)
    }

    const direction = query.order === 'asc' ? 'ASC' : 'DESC'
    const result = await this.db.query(
      {
        text:
          `SELECT ${m.select} FROM ${m.table}` +
          (conditions.length > 0 ? ` WHERE ${conditions.join(' AND ')}` : '') +
          ` ORDER BY ${order.map((column) => `${quote(column.name)} ${direction}`).join(', ')}` +
          // One more than asked for tells whether another page follows.
          ` LIMIT ${p.add(query.limit + 1)}`,
        values: p.values,
      },
      { signal: query.signal }
    )

    const rows = result.rows.slice(0, query.limit).map((row) => this.stored(m, row))
    const last = rows.at(-1)
    return {
      rows,
      cursor:
        result.rows.length > query.limit && last
          ? encodeCursor(order.map((column) => last.row[column.prop]))
          : undefined,
    }
  }

  private mapping(c: AnyCollection): Mapping {
    let mapping = this.mappings.get(c)
    if (!mapping) {
      const columns = resolveColumns(c, camelToSnake)
      mapping = {
        table: `${quote(this.schemaName)}.${quote(c.table)}`,
        columns,
        keys: columns.filter((column) => column.isKey),
        values: columns.filter((column) => !column.isKey),
        byProp: new Map(columns.map((column) => [column.prop, column])),
        ttl: columns.find((column) => column.isTtl),
        version: c.versionColumn,
        select: [
          // As text: a pool may parse int8 into a number and lose the low digits.
          ...columns.map((column) =>
            column.def.kind === 'bigint'
              ? `${quote(column.name)}::text AS ${quote(column.name)}`
              : quote(column.name)
          ),
          quote(c.versionColumn),
        ].join(', '),
      }
      this.mappings.set(c, mapping)
    }
    return mapping
  }

  private columnsOf(c: AnyCollection, index: string | undefined): readonly string[] {
    if (index === undefined) {
      return c.key
    }
    const columns = (c.indexes as Record<string, readonly string[]>)[index]
    if (!columns) {
      throw new MetastoreValidationError(`"${c.table}": unknown index "${index}"`)
    }
    return columns
  }

  private param(p: Params, column: ResolvedColumn, value: unknown): string {
    if (value === undefined) {
      return p.add(null)
    }
    const type = postgresType(column.def)
    if (column.def.kind === 'json' || column.def.kind === 'array') {
      // Always as JSON text: the driver would send a JavaScript array as a Postgres array.
      return `${p.add(JSON.stringify(toJson(column.def, value)))}::${type}`
    }
    return p.add(encode(column.def, value))
  }

  private keyIs(m: Mapping, p: Params, row: AnyRow): string {
    return m.keys
      .map((column) => `${quote(column.name)} = ${this.param(p, column, row[column.prop])}`)
      .join(' AND ')
  }

  private versionIs(m: Mapping, p: Params, version: Version): string {
    // A row written outside the metastore has no token yet: it reads as the empty one.
    return `COALESCE(${quote(m.version)}, '') = ${p.add(version)}`
  }

  private alive(m: Mapping, p: Params): string {
    const ttl = quote((m.ttl as ResolvedColumn).name)
    return `(${ttl} IS NULL OR ${ttl} > ${p.add(new Date(this.now()))})`
  }

  private andAlive(m: Mapping, p: Params): string {
    return m.ttl ? ` AND ${this.alive(m, p)}` : ''
  }

  private stored(m: Mapping, record: Record<string, unknown>): Stored<AnyRow> {
    const row: AnyRow = {}
    for (const column of m.columns) {
      const value = record[column.name]
      if (value !== null && value !== undefined) {
        row[column.prop] = decode(column.def, value)
      }
    }
    return { row, version: ((record[m.version] as string | null) ?? '') as Version }
  }
}

class Params {
  readonly values: unknown[] = []

  add(value: unknown): string {
    this.values.push(value)
    return `$${this.values.length}`
  }
}

function encode(def: ColumnDef, value: unknown): unknown {
  switch (def.kind) {
    case 'bigint':
      return (value as bigint).toString()
    case 'bytes': {
      const bytes = value as Uint8Array
      return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength)
    }
    default:
      return value
  }
}

function decode(def: ColumnDef, value: unknown): unknown {
  switch (def.kind) {
    case 'string':
    case 'enum':
      return String(value)
    case 'number':
      return Number(value)
    case 'bigint':
      return BigInt(value as string)
    case 'boolean':
      return Boolean(value)
    case 'timestamp':
      return value instanceof Date ? value : new Date(value as string)
    case 'bytes':
      return new Uint8Array(value as Uint8Array)
    case 'array':
      return (value as unknown[]).map((item) => fromJson(def.element as ColumnDef, item))
    case 'json':
      return value
  }
}

/** A value as it sits inside a JSON column: types JSON lacks become numbers or strings. */
function toJson(def: ColumnDef, value: unknown): unknown {
  switch (def.kind) {
    case 'bigint':
      return (value as bigint).toString()
    case 'timestamp':
      return (value as Date).getTime()
    case 'bytes':
      return Buffer.from(value as Uint8Array).toString('base64')
    case 'array':
      return (value as unknown[]).map((item) => toJson(def.element as ColumnDef, item))
    default:
      return value
  }
}

function fromJson(def: ColumnDef, value: unknown): unknown {
  switch (def.kind) {
    case 'bigint':
      return BigInt(value as string)
    case 'timestamp':
      return new Date(value as number)
    case 'bytes':
      return new Uint8Array(Buffer.from(value as string, 'base64'))
    case 'array':
      return (value as unknown[]).map((item) => fromJson(def.element as ColumnDef, item))
    default:
      return value
  }
}

function encodeCursor(values: unknown[]): string {
  return Buffer.from(JSON.stringify(values)).toString('base64url')
}

function decodeCursor(cursor: string | undefined, length: number): unknown[] | undefined {
  if (cursor === undefined) {
    return undefined
  }
  try {
    const values = JSON.parse(Buffer.from(cursor, 'base64url').toString())
    if (
      Array.isArray(values) &&
      values.length === length &&
      values.every((value) => typeof value === 'string' || typeof value === 'number')
    ) {
      return values
    }
  } catch {
    // Reported below.
  }
  throw new MetastoreValidationError('cursor is not one a list or scan returned')
}

/** Rejects when `signal` aborts, whether or not the work behind `promise` can be stopped. */
function abortable<T>(promise: Promise<T>, signal: AbortSignal | undefined): Promise<T> {
  if (!signal) {
    return promise
  }
  return new Promise<T>((resolve, reject) => {
    const onAbort = () => reject(signal.reason ?? new Error('aborted'))
    if (signal.aborted) {
      promise.catch(() => {})
      return onAbort()
    }
    signal.addEventListener('abort', onAbort, { once: true })
    promise.then(resolve, reject).finally(() => signal.removeEventListener('abort', onAbort))
  })
}
