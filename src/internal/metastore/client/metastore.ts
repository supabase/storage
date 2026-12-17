import {
  type AnyRow,
  type CallOptions,
  ConflictError,
  type DeleteOptions,
  type DeleteResult,
  type GetOptions,
  type MetastoreAdapter,
  MetastoreValidationError,
  NotSupportedError,
  type Page,
  type PutOptions,
  type PutResult,
  type SchemaDrift,
  SchemaDriftError,
  type Stored,
} from './adapter'
import type {
  AnyCollection,
  CollectionMap,
  IndexName,
  IndexWhere,
  KeyOf,
  KeyWhere,
  Row,
} from './collection'
import {
  fromStoredRow,
  type ResolvedColumn,
  resolveColumns,
  toKey,
  toStoredRow,
  toWhere,
} from './rows'

export const DEFAULT_LIST_LIMIT = 100
export const MAX_LIST_LIMIT = 1000
export const DEFAULT_UPDATE_RETRIES = 5

export interface ListArgs<W> extends CallOptions {
  /** Equality on the leading columns. The first column is required. */
  where: W
  /** Most rows in one page. Default 100, at most 1000. */
  limit?: number
  /** `cursor` of the previous page. */
  cursor?: string
  /** Order of the columns `where` leaves out. Default ascending. */
  order?: 'asc' | 'desc'
}

export interface FirstArgs<W> extends CallOptions {
  where: W
  order?: 'asc' | 'desc'
}

export interface ScanArgs extends CallOptions {
  limit?: number
  cursor?: string
}

export interface UpdateOptions extends CallOptions {
  /** Writes attempted before giving up with a {@link ConflictError}. Default 5. */
  retries?: number
}

/** Reads through one declared index. They can lag behind the latest writes. */
export interface IndexHandle<D extends AnyCollection, N extends string> {
  list(query: ListArgs<IndexWhere<D, N>>): Promise<Page<Row<D>>>
  /** The first matching row, or undefined. An index is never unique. */
  first(query: FirstArgs<IndexWhere<D, N>>): Promise<Stored<Row<D>> | undefined>
  /** Every row in the index. For background jobs. */
  scan(query?: ScanArgs): Promise<Page<Row<D>>>
}

export interface Collection<D extends AnyCollection> {
  readonly def: D
  /** One row by its full key. */
  get(key: KeyOf<D>, options?: GetOptions): Promise<Stored<Row<D>> | undefined>
  /** Creates the row or replaces it. See {@link PutOptions.expect} for conditional writes. */
  put(row: Row<D>, options?: PutOptions): Promise<PutResult<Row<D>>>
  delete(key: KeyOf<D>, options?: DeleteOptions): Promise<DeleteResult<Row<D>>>
  /** Rows under a key prefix, in key order. */
  list(query: ListArgs<KeyWhere<D>> & { consistent?: boolean }): Promise<Page<Row<D>>>
  first(
    query: FirstArgs<KeyWhere<D>> & { consistent?: boolean }
  ): Promise<Stored<Row<D>> | undefined>
  /** Every row of the collection. For background jobs. */
  scan(query?: ScanArgs): Promise<Page<Row<D>>>
  index<N extends IndexName<D>>(name: N): IndexHandle<D, N>
  /**
   * Read, change, write back, and again when another writer got in between. `change` gets
   * the current row (undefined when there is none) and returns the row to store, or
   * undefined to leave things as they are. Resolves with what is stored afterwards.
   */
  update(
    key: KeyOf<D>,
    change: (current: Row<D> | undefined) => Row<D> | undefined | Promise<Row<D> | undefined>,
    options?: UpdateOptions
  ): Promise<Stored<Row<D>> | undefined>
}

export interface MetastoreConfig<M extends CollectionMap> {
  adapter: MetastoreAdapter
  collections: M
  schema?: {
    /** Apply the adapter's pending migration files at start. Default false. */
    migrate?: boolean
    /**
     * Compare the collections with the live schema at start. `warn` hands the differences
     * to `onDrift`, `fail` refuses to start. Default `off`.
     */
    verify?: 'off' | 'warn' | 'fail'
  }
  onDrift?: (drift: SchemaDrift[]) => void
}

export interface Metastore<M extends CollectionMap> {
  readonly adapter: MetastoreAdapter
  collection<N extends keyof M & string>(name: N): Collection<M[N]>
  /** Runs the adapter's startup, then migrations and the schema check as configured. */
  start(): Promise<void>
  close(): Promise<void>
}

/**
 * A typed client over one adapter and a set of collections.
 *
 * ```ts
 * const metastore = createMetastore({ adapter: dynamodb({ client }), collections })
 * const locks = metastore.collection('tusLocks')
 * const created = await locks.put(row, { expect: 'absent' })
 * ```
 */
export function createMetastore<const M extends CollectionMap>(
  config: MetastoreConfig<M>
): Metastore<M> {
  const { adapter, collections } = config
  const handles = new Map<string, CollectionHandle>()
  for (const [name, def] of Object.entries(collections)) {
    handles.set(name, new CollectionHandle(adapter, def))
  }

  let starting: Promise<void> | undefined
  const start = async () => {
    await adapter.start?.()
    if (config.schema?.migrate) {
      await adapter.schema.migrate()
    }

    const verify = config.schema?.verify ?? 'off'
    if (verify === 'off') return
    const drift = await adapter.schema.verify(Object.values(collections))
    if (drift.length === 0) return
    if (verify === 'fail') {
      throw new SchemaDriftError(drift)
    }
    config.onDrift?.(drift)
  }

  return {
    adapter,
    collection(name) {
      const handle = handles.get(name)
      if (!handle) {
        throw new MetastoreValidationError(`unknown collection "${name}"`)
      }
      return handle as unknown as Collection<M[typeof name]>
    },
    start() {
      // A failed start is not remembered: the next call tries again.
      starting ??= start().catch((e) => {
        starting = undefined
        throw e
      })
      return starting
    },
    close: () => adapter.close(),
  }
}

type AnyStored = Stored<AnyRow>

class CollectionHandle {
  private readonly columns: ResolvedColumn[]

  constructor(
    private readonly adapter: MetastoreAdapter,
    readonly def: AnyCollection
  ) {
    this.columns = resolveColumns(def)
  }

  async get(key: AnyRow, options: GetOptions = {}): Promise<AnyStored | undefined> {
    const stored = await this.adapter.get(this.def, toKey(this.def, this.columns, key), options)
    return this.read(stored)
  }

  async put(row: AnyRow, options: PutOptions = {}): Promise<PutResult<AnyRow>> {
    const result = await this.adapter.put(
      this.def,
      toStoredRow(this.def, this.columns, row),
      options
    )
    return result.ok ? result : { ok: false, current: this.read(result.current) }
  }

  async delete(key: AnyRow, options: DeleteOptions = {}): Promise<DeleteResult<AnyRow>> {
    const result = await this.adapter.delete(this.def, toKey(this.def, this.columns, key), options)
    return result.ok ? result : { ok: false, current: this.read(result.current) }
  }

  async list(
    query: ListArgs<AnyRow> & { consistent?: boolean },
    index?: string
  ): Promise<Page<AnyRow>> {
    const over = this.columnsOf(index)
    return this.page(
      this.adapter.list(this.def, {
        index,
        where: toWhere(this.def, this.columns, over, query.where),
        limit: toLimit(query.limit),
        cursor: query.cursor,
        order: query.order ?? 'asc',
        consistent: index === undefined ? query.consistent : undefined,
        signal: query.signal,
      })
    )
  }

  async first(
    query: FirstArgs<AnyRow> & { consistent?: boolean },
    index?: string
  ): Promise<AnyStored | undefined> {
    let cursor: string | undefined
    // A page can come back empty while more rows follow: read on until a row or the end.
    for (;;) {
      const page = await this.list({ ...query, limit: 1, cursor }, index)
      if (page.rows.length > 0) return page.rows[0]
      if (page.cursor === undefined) return undefined
      cursor = page.cursor
    }
  }

  async scan(query: ScanArgs = {}, index?: string): Promise<Page<AnyRow>> {
    if (!this.adapter.scan) {
      throw new NotSupportedError(this.adapter.name, 'scan')
    }
    if (index !== undefined) {
      this.columnsOf(index)
    }
    return this.page(
      this.adapter.scan(this.def, {
        index,
        limit: toLimit(query.limit),
        cursor: query.cursor,
        signal: query.signal,
      })
    )
  }

  index(name: string) {
    this.columnsOf(name)
    return {
      list: (query: ListArgs<AnyRow>) => this.list(query, name),
      first: (query: FirstArgs<AnyRow>) => this.first(query, name),
      scan: (query?: ScanArgs) => this.scan(query, name),
    }
  }

  async update(
    key: AnyRow,
    change: (current: AnyRow | undefined) => AnyRow | undefined | Promise<AnyRow | undefined>,
    options: UpdateOptions = {}
  ): Promise<AnyStored | undefined> {
    const attempts = options.retries ?? DEFAULT_UPDATE_RETRIES
    const { signal } = options
    let current = await this.get(key, { consistent: true, signal })

    for (let attempt = 0; attempt < attempts; attempt++) {
      const next = await change(current?.row)
      if (next === undefined) {
        return current
      }

      const result = await this.put(next, {
        expect: current ? { version: current.version } : 'absent',
        signal,
      })
      if (result.ok) {
        return { row: this.view(next), version: result.version }
      }
      // The refused write reports the row that beat it: no second read is needed.
      current = result.current
    }

    throw new ConflictError(this.def.table, attempts)
  }

  /** The row as a read would return it. */
  private view(row: AnyRow): AnyRow {
    return fromStoredRow(this.def, this.columns, toStoredRow(this.def, this.columns, row))
  }

  private columnsOf(index: string | undefined): readonly string[] {
    if (index === undefined) {
      return this.def.key
    }
    const columns = (this.def.indexes as Record<string, readonly string[]>)[index]
    if (!columns) {
      throw new MetastoreValidationError(`"${this.def.table}": unknown index "${index}"`)
    }
    return columns
  }

  private read(stored: AnyStored | undefined): AnyStored | undefined {
    return (
      stored && { row: fromStoredRow(this.def, this.columns, stored.row), version: stored.version }
    )
  }

  private async page(result: Promise<Page<AnyRow>>): Promise<Page<AnyRow>> {
    const page = await result
    return { rows: page.rows.map((stored) => this.read(stored) as AnyStored), cursor: page.cursor }
  }
}

function toLimit(limit: number | undefined): number {
  if (limit === undefined) {
    return DEFAULT_LIST_LIMIT
  }
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > MAX_LIST_LIMIT) {
    throw new MetastoreValidationError(`limit must be an integer from 1 to ${MAX_LIST_LIMIT}`)
  }
  return limit
}
