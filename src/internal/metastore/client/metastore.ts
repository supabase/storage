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
  completeRow,
  type Layout,
  lookupColumns,
  resolveLayout,
  toKey,
  toStoredRow,
  toWhere,
} from './rows'

export const DEFAULT_LIST_LIMIT = 100
export const MAX_LIST_LIMIT = 1000
export const DEFAULT_UPDATE_ATTEMPTS = 5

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
  attempts?: number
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
  /** Removes the row. With `expect`, only when its version is still the one given. */
  delete(key: KeyOf<D>, options?: DeleteOptions): Promise<DeleteResult<Row<D>>>
  /** Rows under a key prefix, in key order. */
  list(query: ListArgs<KeyWhere<D>> & { consistent?: boolean }): Promise<Page<Row<D>>>
  /** The first row under a key prefix, or undefined. */
  first(
    query: FirstArgs<KeyWhere<D>> & { consistent?: boolean }
  ): Promise<Stored<Row<D>> | undefined>
  /** Every row of the collection. For background jobs. */
  scan(query?: ScanArgs): Promise<Page<Row<D>>>
  index<N extends IndexName<D>>(name: N): IndexHandle<D, N>
  /**
   * Read, change, write back, and again when another writer got in between. `change` gets
   * the current row (undefined when there is none) and returns the row to store under the
   * same key, or undefined to leave things as they are. Resolves with what is stored
   * afterwards. Rejects with a {@link WriteOutcomeUnknownError} when the adapter cannot
   * tell whether a write was applied: the row may or may not carry the change.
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
type AnyPage = Page<AnyRow>
type Consistent = { consistent?: boolean }

/** The untyped implementation behind {@link Collection}: checks rows, then calls the adapter. */
class CollectionHandle {
  private readonly layout: Layout
  private readonly indexHandles = new Map<string, IndexHandle<AnyCollection, string>>()

  constructor(
    private readonly adapter: MetastoreAdapter,
    readonly def: AnyCollection
  ) {
    this.layout = resolveLayout(def)
  }

  async get(key: AnyRow, options: GetOptions = {}): Promise<AnyStored | undefined> {
    return this.complete(await this.adapter.get(this.def, toKey(this.layout, key), options))
  }

  async put(row: AnyRow, options: PutOptions = {}): Promise<PutResult<AnyRow>> {
    const result = await this.adapter.put(this.def, toStoredRow(this.layout, row), options)
    if (!result.ok) {
      this.complete(result.current)
    }
    return result
  }

  async delete(key: AnyRow, options: DeleteOptions = {}): Promise<DeleteResult<AnyRow>> {
    const result = await this.adapter.delete(this.def, toKey(this.layout, key), options)
    if (!result.ok) {
      this.complete(result.current)
    }
    return result
  }

  async list(query: ListArgs<AnyRow> & Consistent, index?: string): Promise<AnyPage> {
    const over = lookupColumns(this.layout, index)
    const page = await this.adapter.list(this.def, {
      index,
      where: toWhere(this.layout, over, query.where),
      limit: toLimit(query.limit),
      cursor: query.cursor,
      order: query.order ?? 'asc',
      // An index can only be read eventually consistent.
      consistent: index === undefined ? query.consistent : undefined,
      signal: query.signal,
    })
    return this.completePage(page)
  }

  async first(
    query: FirstArgs<AnyRow> & Consistent,
    index?: string
  ): Promise<AnyStored | undefined> {
    let limit = 1
    let cursor: string | undefined

    for (;;) {
      const page = await this.list({ ...query, limit, cursor }, index)
      if (page.rows.length > 0) return page.rows[0]
      if (page.cursor === undefined) return undefined
      // An empty page with more to come: the backend is stepping over rows that no longer
      // exist. Read on in larger steps, so a long run of them costs few round trips.
      cursor = page.cursor
      limit = Math.min(limit * 10, DEFAULT_LIST_LIMIT)
    }
  }

  async scan(query: ScanArgs = {}, index?: string): Promise<AnyPage> {
    if (!this.adapter.scan) {
      throw new NotSupportedError(this.adapter.name, 'scan')
    }
    lookupColumns(this.layout, index)
    const page = await this.adapter.scan(this.def, {
      index,
      limit: toLimit(query.limit),
      cursor: query.cursor,
      signal: query.signal,
    })
    return this.completePage(page)
  }

  index(name: string): IndexHandle<AnyCollection, string> {
    let handle = this.indexHandles.get(name)
    if (!handle) {
      lookupColumns(this.layout, name)
      handle = {
        list: (query) => this.list(query, name),
        first: (query) => this.first(query, name),
        scan: (query) => this.scan(query, name),
      }
      this.indexHandles.set(name, handle)
    }
    return handle
  }

  async update(
    key: AnyRow,
    change: (current: AnyRow | undefined) => AnyRow | undefined | Promise<AnyRow | undefined>,
    options: UpdateOptions = {}
  ): Promise<AnyStored | undefined> {
    const attempts = options.attempts ?? DEFAULT_UPDATE_ATTEMPTS
    if (!Number.isSafeInteger(attempts) || attempts < 1) {
      throw new MetastoreValidationError('update() attempts must be a positive integer')
    }
    const { signal } = options
    let current = await this.get(key, { consistent: true, signal })

    for (let attempt = 0; attempt < attempts; attempt++) {
      const next = await change(current?.row)
      if (next === undefined) {
        return current
      }

      const row = toStoredRow(this.layout, next)
      this.assertSameKey(key, row)
      const result = await this.adapter.put(this.def, row, {
        expect: current ? { version: current.version } : 'absent',
        signal,
      })
      if (result.ok) {
        return { row: completeRow(this.layout, row), version: result.version }
      }
      // The refused write reports the row that beat it: no second read is needed.
      current = this.complete(result.current)
    }

    throw new ConflictError(this.def.table, attempts)
  }

  /** `update()` writes back under the key it read: anything else would touch another row. */
  private assertSameKey(key: AnyRow, row: AnyRow): void {
    for (const column of this.layout.key) {
      if (row[column.prop] !== key[column.prop]) {
        throw new MetastoreValidationError(
          `"${this.def.table}": update() cannot change key column "${column.prop}"`
        )
      }
    }
  }

  /** Turns what the adapter read into what callers see, in place. */
  private complete(stored: AnyStored | undefined): AnyStored | undefined {
    if (stored) {
      completeRow(this.layout, stored.row)
    }
    return stored
  }

  private completePage(page: AnyPage): AnyPage {
    for (const stored of page.rows) {
      completeRow(this.layout, stored.row)
    }
    return page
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
