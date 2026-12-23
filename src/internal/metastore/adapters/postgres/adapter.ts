import {
  type AnyCollection,
  type AnyRow,
  type ColumnDef,
  camelToSnake,
  type DeleteOptions,
  type DeleteResult,
  type GetOptions,
  type Layout,
  type ListQuery,
  lookupColumns,
  type MetastoreAdapter,
  MetastoreValidationError,
  newVersion,
  type Page,
  type PutOptions,
  type PutResult,
  type ResolvedColumn,
  refused,
  resolveLayout,
  type ScanQuery,
  type SchemaManager,
  type Stored,
  type Version,
} from '../../client'
import { isCollatable, jsonType, type LiveColumn, quote } from './dialect'
import { PostgresSchemaManager, readLiveColumns } from './schema'

/** What the adapter needs from a Postgres connection or pool. `pgQueryable` wraps a `pg` pool. */
export interface PgQueryable {
  query(
    statement: { text: string; values?: unknown[] },
    options?: { signal?: AbortSignal }
  ): Promise<{ rows: Record<string, unknown>[]; rowCount?: number | null }>
}

/** What the Postgres adapter is built from. */
export interface PostgresAdapterOptions {
  /** Where the statements run. Each call of the adapter is one statement. */
  db: PgQueryable
  /** Schema of the tables. Default `public`. */
  schema?: string
  /** Applies the migration files that own these tables. Unset: `migrate()` does nothing. */
  migrate?: () => Promise<void>
  /** Called by `close()`. The adapter does not own the connection by itself. */
  close?: () => Promise<void>
}

/** How rows come back from one way of looking a collection up: by its key or by one index. */
interface Lookup {
  /** The columns `where` can give, in order. */
  readonly over: readonly ResolvedColumn[]
  /**
   * `sorts[n]` orders the rows once `where` has fixed the first `n` lookup columns: by the
   * lookup columns left, then by the key columns not among them, so every row has its own
   * place and a cursor can point at it.
   */
  readonly sorts: readonly Sort[]
}

/** One order of the rows of a lookup, as the SQL that produces it. */
interface Sort {
  readonly columns: readonly ResolvedColumn[]
  /** ` ORDER BY ...` in each direction. Empty when no column is left to order by. */
  readonly asc: string
  readonly desc: string
  /** The sort columns as a row value, compared with the cursor. */
  readonly tuple: string
}

/** A collection's table: its layout and the statements of its single-row calls, built once. */
interface Table {
  readonly layout: Layout
  /** The table's columns as the catalog has them. Empty when the table was not found. */
  readonly live: ReadonlyMap<string, LiveColumn>
  /** `SELECT <columns> FROM <table>`. */
  readonly select: string
  /** Parameters: key. */
  readonly get: string
  /** Unconditional write. Parameters: every column, version. */
  readonly upsert: string
  /** Write where no row is. Parameters: every column, version. */
  readonly create: string
  /** Versioned write. Parameters: value columns, new version, key, expected version. */
  readonly replace: string
  /** Parameters: key. */
  readonly delete: string
  /** Parameters: key, expected version. */
  readonly deleteVersioned: string
  /** Condition: the row is not past its expiry. Unset for a collection whose rows never expire. */
  readonly alive?: string
  readonly lookups: Map<string | undefined, Lookup>
}

/**
 * Postgres adapter: one table per collection with real columns (snake case by default), the
 * version token in a text column, indexes as ordinary B-tree indexes.
 *
 * The migration files own the column types. The adapter reads them from the catalog once
 * per collection, on its first call, for the two things that depend on them: a `uuid`
 * column takes no collation, and a JSON value is cast to `json` or `jsonb`.
 *
 * Every write is one statement. A conditional write carries its condition in the `WHERE`,
 * which Postgres checks again on the newest row after waiting for a concurrent writer, so
 * two writers cannot both pass.
 *
 * Expiry is decided by the clock of the database (`now()`), the same for every process
 * that talks to it.
 *
 * `list` orders strings by their bytes (`COLLATE "C"`), as DynamoDB does, whatever the
 * collation of the database. `postgresDdl` declares key and index columns that way, so an
 * index serves the order; on a column with another collation Postgres sorts the matching
 * rows instead.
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

/** The adapter behind `postgres()`. Statements are built once per collection and reused. */
class PostgresAdapter implements MetastoreAdapter {
  readonly name = 'postgres'
  readonly schema: SchemaManager

  private readonly db: PgQueryable
  private readonly schemaName: string
  private readonly onClose?: () => Promise<void>
  private readonly tables = new WeakMap<AnyCollection, Promise<Table>>()

  constructor(options: PostgresAdapterOptions) {
    this.db = options.db
    this.schemaName = options.schema ?? 'public'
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
    const table = await this.tableOf(c)
    const values = bind(table.layout.key, key)
    const result = await this.db.query({ text: table.get, values }, { signal: options.signal })
    return result.rows.length > 0 ? toStored(table.layout, result.rows[0]) : undefined
  }

  async put(c: AnyCollection, row: AnyRow, options: PutOptions): Promise<PutResult<AnyRow>> {
    const table = await this.tableOf(c)
    const { layout } = table
    const { expect, signal } = options
    const version = newVersion()
    let text: string
    let values: unknown[]

    if (typeof expect === 'string') {
      text = expect === 'any' ? table.upsert : table.create
      values = bind(layout.columns, row)
      values.push(version)
    } else {
      text = table.replace
      values = bind(layout.values, row)
      values.push(version)
      bind(layout.key, row, values)
      values.push(expect.version)
    }

    if (await this.changedRow(text, values, signal)) {
      return { ok: true, version }
    }
    return refused(expect, await this.get(c, row, { signal }))
  }

  async delete(
    c: AnyCollection,
    key: AnyRow,
    options: DeleteOptions
  ): Promise<DeleteResult<AnyRow>> {
    const table = await this.tableOf(c)
    const { expect, signal } = options
    const values = bind(table.layout.key, key)
    if (expect === 'any') {
      await this.db.query({ text: table.delete, values }, { signal })
      return { ok: true }
    }

    values.push(expect.version)
    if (await this.changedRow(table.deleteVersioned, values, signal)) {
      return { ok: true }
    }
    return refused(expect, await this.get(c, key, { signal }))
  }

  list(c: AnyCollection, query: ListQuery): Promise<Page<AnyRow>> {
    return this.select(c, query.index, query.where, query)
  }

  /** In key or index order, by the collation of the columns: an index serves it as it is. */
  scan(c: AnyCollection, query: ScanQuery): Promise<Page<AnyRow>> {
    return this.select(c, query.index, undefined, { ...query, order: 'asc' })
  }

  /** One page of a lookup: the rows matching `where`, or every row when there is none. */
  private async select(
    c: AnyCollection,
    index: string | undefined,
    where: AnyRow | undefined,
    query: { limit: number; cursor?: string; order: 'asc' | 'desc'; signal?: AbortSignal }
  ): Promise<Page<AnyRow>> {
    const table = await this.tableOf(c)
    const lookup = lookupOf(table, index)
    const values: unknown[] = []
    let conditions = ''
    const and = (condition: string) => {
      conditions += `${conditions ? ' AND ' : ' WHERE '}${condition}`
    }

    let fixed = 0
    for (const column of lookup.over) {
      const value = where?.[column.prop]
      if (value !== undefined) {
        values.push(toParam(column.def, value))
        and(`${quote(column.name)} = $${values.length}`)
        fixed++
      } else if (index !== undefined) {
        // A row that lacks an index column is not in the index.
        and(`${quote(column.name)} IS NOT NULL`)
      }
    }
    if (table.alive) {
      and(table.alive)
    }

    const sort = lookup.sorts[fixed]
    const after = decodeCursor(query.cursor, sort.columns, table.live)
    if (after) {
      const first = values.length + 1
      values.push(...after)
      const placeholders = after.map((_, position) => `$${first + position}`).join(', ')
      and(`${sort.tuple} ${query.order === 'asc' ? '>' : '<'} (${placeholders})`)
    }

    // One more than asked for tells whether another page follows.
    values.push(query.limit + 1)
    const result = await this.db.query(
      {
        text: `${table.select}${conditions}${sort[query.order]} LIMIT $${values.length}`,
        values,
      },
      { signal: query.signal }
    )

    const count = Math.min(result.rows.length, query.limit)
    const rows: Stored<AnyRow>[] = new Array(count)
    for (let i = 0; i < count; i++) {
      rows[i] = toStored(table.layout, result.rows[i])
    }
    const last = rows[count - 1]
    return {
      rows,
      cursor:
        result.rows.length > query.limit && last
          ? encodeCursor(sort.columns.map((column) => last.row[column.prop]))
          : undefined,
    }
  }

  /**
   * The table of a collection, read from the catalog on its first call and kept. Calls
   * that arrive while that read runs share it.
   */
  private tableOf(c: AnyCollection): Promise<Table> {
    let table = this.tables.get(c)
    if (!table) {
      table = this.loadTable(c)
      this.tables.set(c, table)
      // A read that failed, or found no table yet, is done again by the next call.
      const forget = () => {
        this.tables.delete(c)
      }
      table.then((loaded) => loaded.live.size === 0 && forget(), forget)
    }
    return table
  }

  /** Reads the column types of a collection's table and builds its statements. */
  private async loadTable(c: AnyCollection): Promise<Table> {
    const layout = resolveLayout(c, camelToSnake)
    const live = await readLiveColumns(this.db, this.schemaName, layout.table)
    return buildTable(layout, this.schemaName, live)
  }

  /** Runs a conditional write. True when it changed a row. */
  private async changedRow(
    text: string,
    values: unknown[],
    signal: AbortSignal | undefined
  ): Promise<boolean> {
    const result = await this.db.query({ text, values }, { signal })
    return result.rows.length > 0
  }
}

/**
 * Builds the statements of a collection's single-row calls. Their parameters are numbered
 * in the order {@link Table} lists them for each statement.
 */
function buildTable(layout: Layout, schema: string, live: ReadonlyMap<string, LiveColumn>): Table {
  const { columns, key, values, ttl } = layout
  const placeholder = (column: ResolvedColumn, n: number) =>
    // Cast for the columns sent as JSON text.
    isJson(column.def) ? `$${n}::${jsonType(live.get(column.name))}` : `$${n}`
  const name = `${quote(schema)}.${quote(layout.table)}`
  const version = quote(layout.version)
  const names = (list: readonly ResolvedColumn[]) => list.map((column) => quote(column.name))
  /** `"a" = $from, "b" = $from+1, ...` */
  const equals = (list: readonly ResolvedColumn[], from: number) =>
    list.map(
      (column, position) => `${quote(column.name)} = ${placeholder(column, from + position)}`
    )
  const keyIs = (from: number) => equals(key, from).join(' AND ')
  const versionIs = (at: number) => `COALESCE(${version}, '') = $${at}`
  const alive = ttl && `(${quote(ttl.name)} IS NULL OR ${quote(ttl.name)} > now())`
  const andAlive = alive ? ` AND ${alive}` : ''

  // As text: a pool may parse int8 into a number and lose the low digits.
  const selected = columns.map((column) =>
    column.def.kind === 'bigint'
      ? `${quote(column.name)}::text AS ${quote(column.name)}`
      : quote(column.name)
  )
  const select = `SELECT ${[...selected, version].join(', ')} FROM ${name}`

  const into = `INSERT INTO ${name} (${[...names(columns), version].join(', ')})`
  const row = `${columns.map((column, position) => placeholder(column, position + 1)).join(', ')}, $${columns.length + 1}`
  const onConflict = `ON CONFLICT (${names(key).join(', ')})`
  const insert = `${into} VALUES (${row}) ${onConflict}`
  const overwrite = `DO UPDATE SET ${[...names(values), version].map((column) => `${column} = EXCLUDED.${column}`).join(', ')}`

  // Where the parameters of the versioned write sit, after those of the value columns.
  const newVersionAt = values.length + 1
  const keyAt = newVersionAt + 1
  const expectedAt = keyAt + key.length
  const remove = `DELETE FROM ${name} WHERE ${keyIs(1)}`

  return {
    layout,
    select,
    get: `${select} WHERE ${keyIs(1)}${andAlive}`,
    upsert: `${insert} ${overwrite} RETURNING 1`,
    create: ttl
      ? // An expired row still in the table counts as no row, and nothing of it is kept:
        // it is deleted and the new row inserted, in one statement. The insert reads the
        // delete's result, which is what makes the delete run first. The key columns come
        // first among the parameters.
        `WITH expired AS (DELETE FROM ${name} WHERE ${keyIs(1)} AND ${quote(ttl.name)} <= now() RETURNING 1) ` +
        `${into} SELECT ${row} FROM (SELECT count(*) FROM expired) AS removed ` +
        `${onConflict} DO NOTHING RETURNING 1`
      : `${insert} DO NOTHING RETURNING 1`,
    // A missing row matches nothing, so this never creates one.
    replace:
      `UPDATE ${name} SET ${[...equals(values, 1), `${version} = $${newVersionAt}`].join(', ')}` +
      ` WHERE ${keyIs(keyAt)} AND ${versionIs(expectedAt)}${andAlive} RETURNING 1`,
    delete: remove,
    deleteVersioned: `${remove} AND ${versionIs(key.length + 1)}${andAlive} RETURNING 1`,
    live,
    alive,
    lookups: new Map(),
  }
}

/** The lookup by key (`index` undefined) or by one index, built on its first use. */
function lookupOf(table: Table, index: string | undefined): Lookup {
  let lookup = table.lookups.get(index)
  if (!lookup) {
    const { layout } = table
    const over = lookupColumns(layout, index)
    const order = [...over, ...layout.key.filter((column) => !over.includes(column))]
    const sorts: Sort[] = []
    for (let fixed = 0; fixed <= over.length; fixed++) {
      // Nothing fixed is a scan, which keeps the order its index gives.
      sorts.push(buildSort(order.slice(fixed), fixed > 0, table.live))
    }
    lookup = { over, sorts }
    table.lookups.set(index, lookup)
  }
  return lookup
}

/**
 * The order by `columns`. With `byBytes` text is ordered by its bytes, which is what `list`
 * promises. Without it the columns keep their own collation, the order an index gives.
 */
function buildSort(
  columns: readonly ResolvedColumn[],
  byBytes: boolean,
  live: ReadonlyMap<string, LiveColumn>
): Sort {
  const terms = columns.map((column) =>
    byBytes && isCollatable(column.def, live.get(column.name))
      ? `${quote(column.name)} COLLATE "C"`
      : quote(column.name)
  )
  const orderBy = (direction: string) =>
    terms.length > 0 ? ` ORDER BY ${terms.map((term) => `${term} ${direction}`).join(', ')}` : ''
  return { columns, asc: orderBy('ASC'), desc: orderBy('DESC'), tuple: `(${terms.join(', ')})` }
}

/** Whether the column is kept as JSON in the table. */
function isJson(def: ColumnDef): boolean {
  return def.kind === 'json' || def.kind === 'array'
}

/** Appends the values of `columns` in `row` to `values`, as the driver takes them. */
function bind(columns: readonly ResolvedColumn[], row: AnyRow, values: unknown[] = []): unknown[] {
  for (const column of columns) {
    values.push(toParam(column.def, row[column.prop]))
  }
  return values
}

/** One value as a statement parameter. A column the row leaves out is sent as NULL. */
function toParam(def: ColumnDef, value: unknown): unknown {
  if (value === undefined) {
    return null
  }
  // Always as JSON text: the driver would send a JavaScript array as a Postgres array.
  return isJson(def) ? JSON.stringify(toJson(def, value)) : encode(def, value)
}

/** A record of the table as a stored row: the declared columns, without those that are NULL. */
function toStored(layout: Layout, record: Record<string, unknown>): Stored<AnyRow> {
  const row: AnyRow = {}
  for (const column of layout.columns) {
    const value = record[column.name]
    if (value !== null && value !== undefined) {
      row[column.prop] = decode(column.def, value)
    }
  }
  // A row written outside the metastore has no token yet: it reads as the empty one.
  return { row, version: ((record[layout.version] as string | null) ?? '') as Version }
}

/** A value as the driver sends it. */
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

/** A value the driver read, as the portable type of its column. */
function decode(def: ColumnDef, value: unknown): unknown {
  switch (def.kind) {
    case 'string':
    case 'enum':
      return String(value)
    case 'number':
    case 'integer':
      return Number(value)
    case 'bigint':
      return BigInt(value as string)
    case 'boolean':
      return Boolean(value)
    case 'timestamp':
      return value instanceof Date ? value : new Date(value as string)
    case 'bytes': {
      // The driver hands over a Buffer: the same bytes as a plain Uint8Array, not copied.
      const bytes = value as Uint8Array
      return new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength)
    }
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

/** The reverse of {@link toJson}. */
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

/** A cursor: the sort values of the last row of a page. */
function encodeCursor(values: unknown[]): string {
  return Buffer.from(JSON.stringify(values)).toString('base64url')
}

/**
 * The sort values a cursor holds, one for each of `columns`. Throws for a cursor that no
 * page of this lookup returned, which includes any cursor for a lookup with nothing left
 * to sort by: that one has a single row and no second page.
 */
function decodeCursor(
  cursor: string | undefined,
  columns: readonly ResolvedColumn[],
  live: ReadonlyMap<string, LiveColumn>
): unknown[] | undefined {
  if (cursor === undefined) {
    return undefined
  }
  try {
    const values = JSON.parse(Buffer.from(cursor, 'base64url').toString())
    if (
      Array.isArray(values) &&
      columns.length > 0 &&
      values.length === columns.length &&
      columns.every((column, at) => isSortValue(column.def, values[at], live.get(column.name)))
    ) {
      return values
    }
  } catch {
    // Reported below.
  }
  throw new MetastoreValidationError('cursor is not one a list or scan returned')
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/

/**
 * Whether `value` is one a row could hold in a column rows are sorted by, which is what a
 * cursor is made of. Anything else would reach the database as a value its column refuses.
 */
function isSortValue(def: ColumnDef, value: unknown, live: LiveColumn | undefined): boolean {
  if (def.kind === 'integer') {
    return Number.isSafeInteger(value)
  }
  if (typeof value !== 'string' || value.includes('\u0000')) {
    return false
  }
  return live?.type !== 'uuid' || UUID.test(value)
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
