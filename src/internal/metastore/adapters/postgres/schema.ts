import {
  type AnyCollection,
  camelToSnake,
  type Layout,
  newVersion,
  type ResolvedColumn,
  resolveLayout,
  type SchemaDrift,
  type SchemaManager,
} from '../../client'
import type { PgQueryable } from './adapter'
import {
  COMPATIBLE_TYPES,
  isCollatable,
  isText,
  type LiveColumn,
  postgresType,
  quote,
} from './dialect'

const LIVE_COLUMNS = `
  SELECT column_name, udt_name, character_maximum_length, collation_name
  FROM information_schema.columns
  WHERE table_schema = $1 AND table_name = $2`

/** Characters of a version token. */
const VERSION_LENGTH = newVersion().length

/**
 * The columns of a live table by name. Empty when the table does not exist. The adapter
 * reads it to build statements that fit the table, `verify` to compare it with a collection.
 */
export async function readLiveColumns(
  db: PgQueryable,
  schema: string,
  table: string
): Promise<Map<string, LiveColumn>> {
  const result = await db.query({ text: LIVE_COLUMNS, values: [schema, table] })
  const columns = new Map<string, LiveColumn>()
  for (const row of result.rows) {
    const maxLength = row.character_maximum_length
    columns.set(row.column_name as string, {
      type: row.udt_name as string,
      maxLength: maxLength === null || maxLength === undefined ? undefined : Number(maxLength),
      collation: (row.collation_name as string | null) ?? undefined,
    })
  }
  return columns
}

/** Longest value a text column takes, in characters. Undefined: the collection sets no limit. */
function longestValue(column: ResolvedColumn): number | undefined {
  const { def } = column
  if (def.kind === 'enum') {
    return Math.max(...(def.values ?? []).map((value) => value.length))
  }
  return def.max
}

/**
 * The whole-table indexes of a table, valid ones only, with their key columns in order.
 * An expression takes its place as a null, and columns an index merely includes are left out.
 */
const LIVE_INDEXES = `
  SELECT i.indisprimary AS is_primary,
         array_agg(a.attname::text ORDER BY k.ord) AS columns
  FROM pg_index i
  JOIN pg_class t ON t.oid = i.indrelid
  JOIN pg_namespace n ON n.oid = t.relnamespace
  JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
    ON k.ord <= i.indnkeyatts
  LEFT JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
  WHERE n.nspname = $1 AND t.relname = $2 AND i.indisvalid AND i.indpred IS NULL
  GROUP BY i.indexrelid, i.indisprimary`

/**
 * Schema work on Postgres. The tables are owned by the migration files that already run
 * against the database the adapter is connected to, so `migrate()` only calls the runner
 * it is given. `verify()` compares collections with the live tables.
 */
export class PostgresSchemaManager implements SchemaManager {
  constructor(
    private readonly db: PgQueryable,
    private readonly schema: string,
    private readonly runMigrations?: () => Promise<void>
  ) {}

  /** Runs the migration runner the adapter was given. Does nothing without one. */
  async migrate(): Promise<void> {
    await this.runMigrations?.()
  }

  /**
   * What the live tables lack next to the collections: the table, a column, a column type
   * that holds every value, the byte order of a column rows are listed by, the primary
   * key, or an index that serves a declared lookup or the removal of expired rows.
   */
  async verify(collections: readonly AnyCollection[]): Promise<SchemaDrift[]> {
    const drift: SchemaDrift[] = []
    for (const c of collections) {
      await this.verifyCollection(resolveLayout(c, camelToSnake), drift)
    }
    return drift
  }

  /** Adds to `drift` what the table of one collection lacks. */
  private async verifyCollection(layout: Layout, drift: SchemaDrift[]): Promise<void> {
    const report = (kind: SchemaDrift['kind'], message: string) => {
      drift.push({ table: layout.table, kind, message })
    }
    const values = [this.schema, layout.table]

    const types = await readLiveColumns(this.db, this.schema, layout.table)
    if (types.size === 0) {
      return report('missing-table', 'table does not exist')
    }

    for (const column of layout.columns) {
      const live = types.get(column.name)
      if (live === undefined) {
        report('missing-column', `column "${column.name}" does not exist`)
      } else if (!COMPATIBLE_TYPES[column.def.kind].includes(live.type)) {
        report(
          'column-type',
          `column "${column.name}" is ${live.type}, which cannot hold every ${column.def.kind}`
        )
      } else if (column.isTtl && live.type !== 'timestamptz') {
        // Every read compares the expiry with `now()`. A `timestamp` drops the offset of
        // the time it is given, so rows would expire early or late by the gap between the
        // time zones of the writer and of the database session.
        report(
          'column-type',
          `expiry column "${column.name}" is ${live.type} and must be timestamptz`
        )
      } else if (live.maxLength !== undefined && isText(column.def)) {
        // The limit that matters is the collection's: the table must hold what it allows.
        const longest = longestValue(column)
        if (longest === undefined || longest > live.maxLength) {
          report(
            'column-type',
            `column "${column.name}" holds ${live.maxLength} characters, and the collection allows ${longest ?? 'any length'}`
          )
        }
      }
    }

    const version = types.get(layout.version)
    if (version === undefined) {
      report('missing-column', `version column "${layout.version}" does not exist`)
    } else if (!holdsVersion(version)) {
      report(
        'column-type',
        `version column "${layout.version}" is ${version.type} and must hold ${VERSION_LENGTH} characters of text`
      )
    }

    const indexes = await this.db.query({ text: LIVE_INDEXES, values })
    const primary = indexes.rows.find((index) => index.is_primary === true)
    if (!primary || !startsWith(primary.columns as (string | null)[], layout.key, true)) {
      report('key-mismatch', `primary key is not (${names(layout.key)})`)
    }
    // The columns rows are listed by: those of the key and of every index the table has.
    const listedBy = new Set(layout.key)
    for (const [name, wanted] of layout.indexes) {
      // Any index that starts with the declared columns can serve the lookups.
      if (indexes.rows.some((index) => startsWith(index.columns as (string | null)[], wanted))) {
        for (const column of wanted) {
          listedBy.add(column)
        }
      } else {
        report('missing-index', `no index on (${names(wanted)}) for "${name}"`)
      }
    }
    for (const column of listedBy) {
      const live = types.get(column.name)
      // `list` orders text by its bytes. An index in another collation cannot give that
      // order, so every page would sort all the rows it matches.
      if (live && isCollatable(column.def, live) && live.collation !== 'C') {
        report(
          'column-type',
          `column "${column.name}" is in the collation ${live.collation ?? 'of the database'} and must be COLLATE "C"`
        )
      }
    }
    // Without one, every batch of `deleteExpiredRows` reads the whole table.
    const { ttl } = layout
    if (
      ttl &&
      !indexes.rows.some((index) => startsWith(index.columns as (string | null)[], [ttl]))
    ) {
      report('missing-index', `no index on (${ttl.name}) to remove expired rows by`)
    }
  }
}

/** Whether a column of this type keeps every version token as written. */
function holdsVersion(live: LiveColumn): boolean {
  const isTextType = live.type === 'text' || live.type === 'varchar'
  return isTextType && (live.maxLength === undefined || live.maxLength >= VERSION_LENGTH)
}

/** Whether a live index begins with the given columns, or with `exact` is on exactly them. */
function startsWith(
  live: (string | null)[],
  columns: readonly ResolvedColumn[],
  exact = false
): boolean {
  if (exact && live.length !== columns.length) {
    return false
  }
  return columns.every((column, position) => live[position] === column.name)
}

/** The backend names of columns, for a drift message. */
function names(columns: readonly ResolvedColumn[]): string {
  return columns.map((column) => column.name).join(', ')
}

/** The backend names of columns, quoted, for a statement. */
function quotedNames(columns: readonly ResolvedColumn[]): string {
  return columns.map((column) => quote(column.name)).join(', ')
}

/** `"schema"."table"`. The schema is `public` when none is given. */
function qualifiedTable(layout: Layout, schema: string | undefined): string {
  return `${quote(schema ?? 'public')}.${quote(layout.table)}`
}

/**
 * The statements that create a collection's table as it is declared now. A starting point
 * for a migration file, and what tests use to set their tables up. Text columns of the key
 * and of indexes are declared `COLLATE "C"`, the order `list` returns rows in.
 */
export function postgresDdl(c: AnyCollection, options: { schema?: string } = {}): string[] {
  const layout = resolveLayout(c, camelToSnake)
  const table = qualifiedTable(layout, options.schema)

  const definitions = layout.columns.map((column) => {
    const collation = column.isKeyed && isCollatable(column.def) ? ' COLLATE "C"' : ''
    const nullable = column.def.absent || column.def.hasDefault
    return `${quote(column.name)} ${postgresType(column.def)}${collation}${nullable ? '' : ' NOT NULL'}`
  })
  definitions.push(`${quote(layout.version)} text NOT NULL`)
  definitions.push(`PRIMARY KEY (${quotedNames(layout.key)})`)

  const statements = [`CREATE TABLE IF NOT EXISTS ${table} (${definitions.join(', ')})`]
  const createIndex = (name: string, columns: readonly ResolvedColumn[]) => {
    const index = quote(`${layout.table}_${camelToSnake(name)}_idx`)
    statements.push(`CREATE INDEX IF NOT EXISTS ${index} ON ${table} (${quotedNames(columns)})`)
  }
  for (const [name, columns] of layout.indexes) {
    createIndex(name, columns)
  }
  if (layout.ttl) {
    createIndex(layout.ttl.prop, [layout.ttl])
  }
  return statements
}

/**
 * Removes rows past their expiry, oldest first, at most `limit` of them. Postgres has no
 * expiry of its own: readers already ignore these rows, this only frees the space. Rows
 * are compared with the clock of the database unless `now` is given. Returns how many it
 * removed.
 */
export async function deleteExpiredRows(
  db: PgQueryable,
  c: AnyCollection,
  options: { schema?: string; limit?: number; now?: Date } = {}
): Promise<number> {
  const layout = resolveLayout(c, camelToSnake)
  if (!layout.ttl) {
    return 0
  }

  const table = qualifiedTable(layout, options.schema)
  const ttl = quote(layout.ttl.name)
  const key = quotedNames(layout.key)
  const expired = 'COALESCE($1::timestamptz, now())'
  const result = await db.query({
    text:
      `DELETE FROM ${table} WHERE (${key}) IN (` +
      `SELECT ${key} FROM ${table} WHERE ${ttl} <= ${expired} ORDER BY ${ttl} LIMIT $2 FOR UPDATE SKIP LOCKED` +
      `) AND ${ttl} <= ${expired}`,
    values: [options.now ?? null, options.limit ?? 1000],
  })
  return result.rowCount ?? 0
}
