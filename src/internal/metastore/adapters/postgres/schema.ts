import {
  type AnyCollection,
  camelToSnake,
  type Layout,
  type ResolvedColumn,
  resolveLayout,
  type SchemaDrift,
  type SchemaManager,
} from '../../client'
import type { PgQueryable } from './adapter'
import { COMPATIBLE_TYPES, isCollatable, postgresType, quote } from './dialect'

const LIVE_COLUMNS = `
  SELECT column_name, udt_name
  FROM information_schema.columns
  WHERE table_schema = $1 AND table_name = $2`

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
 * against this database (`migrations/multitenant`), so `migrate()` only calls the runner it
 * is given. `verify()` compares collections with the live tables.
 */
export class PostgresSchemaManager implements SchemaManager {
  constructor(
    private readonly db: PgQueryable,
    private readonly schema: string,
    private readonly runMigrations?: () => Promise<void>
  ) {}

  async migrate(): Promise<void> {
    await this.runMigrations?.()
  }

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

    const columns = await this.db.query({ text: LIVE_COLUMNS, values })
    if (columns.rows.length === 0) {
      return report('missing-table', 'table does not exist')
    }
    const types = new Map<string, string>()
    for (const row of columns.rows) {
      types.set(row.column_name as string, row.udt_name as string)
    }

    for (const column of layout.columns) {
      const type = types.get(column.name)
      if (type === undefined) {
        report('missing-column', `column "${column.name}" does not exist`)
      } else if (!COMPATIBLE_TYPES[column.def.kind].includes(type)) {
        report(
          'column-type',
          `column "${column.name}" is ${type}, which cannot hold a ${column.def.kind}`
        )
      }
    }
    if (!types.has(layout.version)) {
      report('missing-column', `version column "${layout.version}" does not exist`)
    }

    const indexes = await this.db.query({ text: LIVE_INDEXES, values })
    const primary = indexes.rows.find((index) => index.is_primary === true)
    if (!primary || !startsWith(primary.columns as (string | null)[], layout.key, true)) {
      report('key-mismatch', `primary key is not (${names(layout.key)})`)
    }
    for (const [name, wanted] of layout.indexes) {
      // Any index that starts with the declared columns can serve the lookups.
      if (!indexes.rows.some((index) => startsWith(index.columns as (string | null)[], wanted))) {
        report('missing-index', `no index on (${names(wanted)}) for "${name}"`)
      }
    }
  }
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

function names(columns: readonly ResolvedColumn[]): string {
  return columns.map((column) => column.name).join(', ')
}

function quotedNames(columns: readonly ResolvedColumn[]): string {
  return columns.map((column) => quote(column.name)).join(', ')
}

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
