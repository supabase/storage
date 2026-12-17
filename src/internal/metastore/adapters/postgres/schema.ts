import {
  type AnyCollection,
  camelToSnake,
  resolveColumns,
  type SchemaDrift,
  type SchemaManager,
} from '../../client'
import type { PgQueryable } from './adapter'
import { COMPATIBLE_TYPES, postgresType, quote } from './dialect'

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
      const report = (kind: SchemaDrift['kind'], message: string) =>
        drift.push({ table: c.table, kind, message })
      const columns = resolveColumns(c, camelToSnake)

      const live = await this.db.query({
        text: `SELECT column_name, udt_name FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2`,
        values: [this.schema, c.table],
      })
      if (live.rows.length === 0) {
        report('missing-table', 'table does not exist')
        continue
      }
      const types = new Map(live.rows.map((row) => [row.column_name as string, row.udt_name]))

      for (const column of columns) {
        const type = types.get(column.name)
        if (type === undefined) {
          report('missing-column', `column "${column.name}" does not exist`)
        } else if (!COMPATIBLE_TYPES[column.def.kind].includes(type as string)) {
          report(
            'column-type',
            `column "${column.name}" is ${type}, which cannot hold a ${column.def.kind}`
          )
        }
      }
      if (!types.has(c.versionColumn)) {
        report('missing-column', `version column "${c.versionColumn}" does not exist`)
      }

      const indexes = await this.db.query({
        text: `
          SELECT i.indisprimary AS is_primary,
                 array_agg(a.attname::text ORDER BY k.ord) AS columns
          FROM pg_index i
          JOIN pg_class t ON t.oid = i.indrelid
          JOIN pg_namespace n ON n.oid = t.relnamespace
          JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord) ON true
          JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
          WHERE n.nspname = $1 AND t.relname = $2 AND i.indisvalid AND i.indpred IS NULL
          GROUP BY i.indexrelid, i.indisprimary`,
        values: [this.schema, c.table],
      })
      const live_indexes = indexes.rows.map((row) => ({
        primary: row.is_primary === true,
        columns: row.columns as string[],
      }))
      const nameOf = (prop: string) =>
        columns.find((column) => column.prop === prop)?.name as string

      const key = (c.key as string[]).map(nameOf)
      const primary = live_indexes.find((index) => index.primary)
      if (!primary || primary.columns.join(',') !== key.join(',')) {
        report('key-mismatch', `primary key is not (${key.join(', ')})`)
      }

      for (const [name, props] of Object.entries(c.indexes as Record<string, string[]>)) {
        const wanted = props.map(nameOf)
        // Any index that starts with the declared columns can serve the lookups.
        const served = live_indexes.some((index) =>
          wanted.every((column, position) => index.columns[position] === column)
        )
        if (!served) {
          report('missing-index', `no index on (${wanted.join(', ')}) for "${name}"`)
        }
      }
    }

    return drift
  }
}

/**
 * The statements that create a collection's table as it is declared now. A starting point
 * for a migration file, and what tests use to set their tables up.
 */
export function postgresDdl(c: AnyCollection, options: { schema?: string } = {}): string[] {
  const table = `${quote(options.schema ?? 'public')}.${quote(c.table)}`
  const columns = resolveColumns(c, camelToSnake)
  const nameOf = (prop: string) => quote(columns.find((column) => column.prop === prop)?.name ?? '')

  const definitions = columns.map(
    (column) =>
      `${quote(column.name)} ${postgresType(column.def)}${column.def.absent || column.def.hasDefault ? '' : ' NOT NULL'}`
  )
  definitions.push(`${quote(c.versionColumn)} text NOT NULL`)
  definitions.push(`PRIMARY KEY (${(c.key as string[]).map(nameOf).join(', ')})`)

  const statements = [`CREATE TABLE IF NOT EXISTS ${table} (${definitions.join(', ')})`]
  for (const [name, props] of Object.entries(c.indexes as Record<string, string[]>)) {
    statements.push(
      `CREATE INDEX IF NOT EXISTS ${quote(`${c.table}_${camelToSnake(name)}_idx`)} ON ${table} (${props.map(nameOf).join(', ')})`
    )
  }
  if (c.ttl !== undefined) {
    statements.push(
      `CREATE INDEX IF NOT EXISTS ${quote(`${c.table}_${camelToSnake(c.ttl)}_idx`)} ON ${table} (${nameOf(c.ttl)})`
    )
  }
  return statements
}

/**
 * Removes rows past their expiry, oldest first, at most `limit` of them. Postgres has no
 * expiry of its own: readers already ignore these rows, this only frees the space. Returns
 * how many it removed.
 */
export async function deleteExpiredRows(
  db: PgQueryable,
  c: AnyCollection,
  options: { schema?: string; limit?: number; now?: Date } = {}
): Promise<number> {
  if (c.ttl === undefined) {
    return 0
  }

  const table = `${quote(options.schema ?? 'public')}.${quote(c.table)}`
  const columns = resolveColumns(c, camelToSnake)
  const ttl = quote(columns.find((column) => column.isTtl)?.name ?? '')
  const key = columns
    .filter((column) => column.isKey)
    .map((column) => quote(column.name))
    .join(', ')

  const result = await db.query({
    text:
      `DELETE FROM ${table} WHERE (${key}) IN (` +
      `SELECT ${key} FROM ${table} WHERE ${ttl} <= $1 ORDER BY ${ttl} LIMIT $2 FOR UPDATE SKIP LOCKED` +
      `) AND ${ttl} <= $1`,
    values: [options.now ?? new Date(), options.limit ?? 1000],
  })
  return result.rowCount ?? 0
}
