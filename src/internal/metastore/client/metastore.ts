import {
  type AnyRow,
  type CallOptions,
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
  RowInput,
} from './collection'
import {
  checkDeclaredValues,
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

/** A `list` call: one page of the rows that match `where`. */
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

/** A `first` call: the first row that matches `where`, in the given order. */
export interface FirstArgs<W> extends CallOptions {
  where: W
  order?: 'asc' | 'desc'
}

/** A `scan` call: one page of every row. */
export interface ScanArgs extends CallOptions {
  /** Most rows in one page. Default 100, at most 1000. */
  limit?: number
  /** `cursor` of the previous page. */
  cursor?: string
}

/** Reads by key see the latest write unless `consistent` is `false`. */
type Consistent = { consistent?: boolean }

/** Reads through one declared index. They can lag behind the latest writes. */
export interface IndexHandle<D extends AnyCollection, N extends string> {
  list(query: ListArgs<IndexWhere<D, N>>): Promise<Page<Row<D>>>
  /** The first matching row, or undefined. An index is never unique. */
  first(query: FirstArgs<IndexWhere<D, N>>): Promise<Stored<Row<D>> | undefined>
  /** Every row in the index. For background jobs. */
  scan(query?: ScanArgs): Promise<Page<Row<D>>>
}

/**
 * One collection. To change a row, read it and write it back expecting the version read:
 *
 * ```ts
 * const stored = await rows.get(key)
 * const written = await rows.put({ ...stored.row, count: 2 }, { expect: { version: stored.version } })
 * ```
 *
 * A refused write changed nothing and carries the row that stood in its way, so a caller
 * that wants to try again decides so itself and needs no second read. The client never
 * reads or repeats a write on the caller's behalf.
 */
export interface Collection<D extends AnyCollection> {
  readonly def: D
  /** One row by its full key. Sees the latest write unless `consistent` is `false`. */
  get(key: KeyOf<D>, options?: GetOptions): Promise<Stored<Row<D>> | undefined>
  /**
   * Creates the row or replaces it, as {@link PutOptions.expect} allows. A column the row
   * leaves out is stored with its default when it has one, and removed otherwise.
   */
  put(row: RowInput<D>, options: PutOptions): Promise<PutResult<Row<D>>>
  /** Removes the row: whatever its state with `expect: 'any'`, or while it has one version. */
  delete(key: KeyOf<D>, options: DeleteOptions): Promise<DeleteResult<Row<D>>>
  /** Rows under a key prefix, in key order. */
  list(query: ListArgs<KeyWhere<D>> & Consistent): Promise<Page<Row<D>>>
  /** The first row under a key prefix, or undefined. */
  first(query: FirstArgs<KeyWhere<D>> & Consistent): Promise<Stored<Row<D>> | undefined>
  /** Every row of the collection. For background jobs. */
  scan(query?: ScanArgs): Promise<Page<Row<D>>>
  index<N extends IndexName<D>>(name: N): IndexHandle<D, N>
}

/** What a metastore is made of: one adapter, the collections it serves and the startup checks. */
export interface MetastoreConfig<M extends CollectionMap> {
  adapter: MetastoreAdapter
  collections: M
  schema?: {
    /** Apply the adapter's pending migration files at start. Default false. */
    migrate?: boolean
    /**
     * Compare the collections with the live schema at start. `fail` refuses to start on a
     * difference, or when the check itself cannot run. `warn` starts anyway: it hands the
     * differences to `onDrift` and a check that could not run (no permission to describe
     * the tables, for one) to `onVerifyError`. Default `off`.
     */
    verify?: 'off' | 'warn' | 'fail'
  }
  /** With `verify: 'warn'`: what the live schema lacks. */
  onDrift?: (drift: SchemaDrift[]) => void
  /** With `verify: 'warn'`: why the check could not run. */
  onVerifyError?: (error: unknown) => void
}

/** A typed client over one adapter. Made by {@link createMetastore}. */
export interface Metastore<M extends CollectionMap> {
  readonly adapter: MetastoreAdapter
  /** The collection declared under `name`. The same handle on every call. */
  collection<N extends keyof M & string>(name: N): Collection<M[N]>
  /**
   * Runs the adapter's startup, then migrations and the schema check as configured. Calls
   * made while it runs, or after it succeeded, share that one run.
   */
  start(): Promise<void>
  /** Closes the adapter and what it owns. */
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
    let drift: SchemaDrift[]
    try {
      drift = await adapter.schema.verify(Object.values(collections))
    } catch (e) {
      if (verify === 'fail') throw e
      config.onVerifyError?.(e)
      return
    }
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

/** The untyped implementation behind {@link Collection}: checks rows, then calls the adapter. */
class CollectionHandle {
  private readonly layout: Layout
  private readonly indexHandles = new Map<string, IndexHandle<AnyCollection, string>>()

  constructor(
    private readonly adapter: MetastoreAdapter,
    readonly def: AnyCollection
  ) {
    this.layout = resolveLayout(def)
    checkDeclaredValues(this.layout)
  }

  async get(key: AnyRow, options: GetOptions = {}): Promise<AnyStored | undefined> {
    return this.complete(await this.adapter.get(this.def, toKey(this.layout, key), options))
  }

  async put(row: AnyRow, options: PutOptions): Promise<PutResult<AnyRow>> {
    assertExpect(options)
    const result = await this.adapter.put(this.def, toStoredRow(this.layout, row), options)
    if (!result.ok) {
      this.complete(result.current)
    }
    return result
  }

  async delete(key: AnyRow, options: DeleteOptions): Promise<DeleteResult<AnyRow>> {
    assertExpect(options)
    if ((options.expect as unknown) === 'absent') {
      throw new MetastoreValidationError('delete() takes expect "any" or a version')
    }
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
      consistent: index === undefined ? query.consistent !== false : false,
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

  /** The handle of one declared index, made on its first use. */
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

  /** Turns what the adapter read into what callers see, in place. */
  private complete(stored: AnyStored | undefined): AnyStored | undefined {
    if (stored) {
      completeRow(this.layout, stored.row)
    }
    return stored
  }

  /** As {@link complete}, for every row of a page. */
  private completePage(page: AnyPage): AnyPage {
    for (const stored of page.rows) {
      completeRow(this.layout, stored.row)
    }
    return page
  }
}

/** A write says what it expects of the row: leaving `expect` out is not a way to overwrite. */
function assertExpect(options: { expect?: unknown } | undefined): void {
  const expect = options?.expect
  // The version of a row written outside the metastore is the empty string.
  const isVersion =
    typeof expect === 'object' &&
    expect !== null &&
    typeof (expect as { version?: unknown }).version === 'string'
  if (expect !== 'absent' && expect !== 'any' && !isVersion) {
    throw new MetastoreValidationError('a write takes expect "absent", "any" or a version')
  }
}

/** The page size of a call: the default when none is given, an error outside 1 to 1000. */
function toLimit(limit: number | undefined): number {
  if (limit === undefined) {
    return DEFAULT_LIST_LIMIT
  }
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > MAX_LIST_LIMIT) {
    throw new MetastoreValidationError(`limit must be an integer from 1 to ${MAX_LIST_LIMIT}`)
  }
  return limit
}
