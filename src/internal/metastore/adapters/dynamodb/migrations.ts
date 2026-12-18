import { createHash } from 'node:crypto'
import { readdir, readFile } from 'node:fs/promises'
import path from 'node:path'
import type { AnyCollection, ResolvedColumn } from '../../client'
import { resolveLayout } from '../../client'
import { keyType } from './codec'

/** One attribute of a key: its name and whether it is a string (`S`) or a number (`N`). */
export interface DynamoKeyAttribute {
  name: string
  type: 'S' | 'N'
}

/** The key of a table or of a global secondary index. */
export interface DynamoKeySchema {
  partition: DynamoKeyAttribute
  sort?: DynamoKeyAttribute
}

/**
 * One schema change. Every step first looks at the table and does nothing when the change
 * is already in place, so a file can be applied again after it stopped halfway.
 */
export type DynamoMigrationStep =
  | {
      createTable: {
        table: string
        key: DynamoKeySchema
        indexes?: Record<string, DynamoKeySchema>
      }
    }
  | { createIndex: { table: string; index: string; key: DynamoKeySchema } }
  | { dropIndex: { table: string; index: string } }
  | { setTtl: { table: string; attribute: string } }

/** One migration file, read and checked. */
export interface DynamoMigration {
  /** The file's numeric prefix. Migrations apply in this order. */
  id: string
  name: string
  /** Of the steps, not of the file's text: reformatting a file does not change it. */
  hash: string
  steps: DynamoMigrationStep[]
}

const FILE_NAME = /^(\d+)-([a-z0-9][a-z0-9-]*)\.json$/

/**
 * Reads the migration files of a directory: `<number>-<name>.json`, each a JSON array of
 * steps. Files spell the schema out and never refer to a collection, so changing a
 * collection later cannot change what an applied migration did.
 */
export async function loadDynamoMigrations(directory: string): Promise<DynamoMigration[]> {
  let files: string[]
  try {
    files = await readdir(directory)
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code === 'ENOENT') {
      return []
    }
    throw e
  }

  const migrations: DynamoMigration[] = []
  for (const file of files) {
    if (!file.endsWith('.json')) continue
    const match = FILE_NAME.exec(file)
    if (!match) {
      throw new Error(`metastore: migration file "${file}" is not named <number>-<name>.json`)
    }

    let steps: unknown
    try {
      steps = JSON.parse(await readFile(path.join(directory, file), 'utf8'))
    } catch (e) {
      throw new Error(`metastore: migration file "${file}" is not valid JSON`, { cause: e })
    }
    migrations.push(defineDynamoMigration(match[1], match[2], steps))
  }

  migrations.sort((a, b) => Number(a.id) - Number(b.id))
  for (let i = 1; i < migrations.length; i++) {
    if (Number(migrations[i].id) === Number(migrations[i - 1].id)) {
      throw new Error(
        `metastore: migrations "${migrations[i - 1].name}" and "${migrations[i].name}" share number ${migrations[i].id}`
      )
    }
  }
  return migrations
}

/** Checks a list of steps and gives it its hash. */
export function defineDynamoMigration(id: string, name: string, steps: unknown): DynamoMigration {
  const reader = new StepReader(`${id}-${name}`)
  if (!Array.isArray(steps) || steps.length === 0) {
    return reader.fail('must be a non-empty array of steps')
  }

  const checked = steps.map((step, position) => reader.step(step, `step ${position + 1}`))
  return {
    id,
    name,
    hash: createHash('sha256').update(stableStringify(checked)).digest('hex'),
    steps: checked,
  }
}

/** Checks the steps of one migration as they come out of its file. Errors name the place. */
class StepReader {
  constructor(private readonly migration: string) {}

  /** Throws an error that names the migration. */
  fail(message: string): never {
    throw new Error(`metastore: migration "${this.migration}": ${message}`)
  }

  /** One step, with only the properties a step of its kind has. `where` names it in errors. */
  step(step: unknown, where: string): DynamoMigrationStep {
    if (typeof step !== 'object' || step === null || Object.keys(step).length !== 1) {
      return this.fail(
        `${where} must be an object with one of createTable, createIndex, dropIndex, setTtl`
      )
    }
    const [kind, body] = Object.entries(step as Record<string, Record<string, unknown>>)[0]
    if (typeof body !== 'object' || body === null) {
      return this.fail(`${where}.${kind} must be an object`)
    }

    const table = this.text(body.table, `${where}.table`)
    switch (kind) {
      case 'createTable':
        return createTableStep(
          table,
          this.keySchema(body.key, `${where}.key`),
          this.indexes(body.indexes, `${where}.indexes`)
        )
      case 'createIndex':
        return {
          createIndex: {
            table,
            index: this.text(body.index, `${where}.index`),
            key: this.keySchema(body.key, `${where}.key`),
          },
        }
      case 'dropIndex':
        return { dropIndex: { table, index: this.text(body.index, `${where}.index`) } }
      case 'setTtl':
        return { setTtl: { table, attribute: this.text(body.attribute, `${where}.attribute`) } }
      default:
        return this.fail(`${where}: unknown step "${kind}"`)
    }
  }

  /** A string that is not empty. */
  private text(value: unknown, where: string): string {
    if (typeof value !== 'string' || !value) {
      return this.fail(`${where} must be a non-empty string`)
    }
    return value
  }

  /** A key attribute: `{ name, type }`. */
  private attribute(value: unknown, where: string): DynamoKeyAttribute {
    const candidate = value as Partial<DynamoKeyAttribute> | undefined
    if (
      !candidate ||
      typeof candidate.name !== 'string' ||
      !candidate.name ||
      (candidate.type !== 'S' && candidate.type !== 'N')
    ) {
      return this.fail(`${where} must be { name, type: "S" | "N" }`)
    }
    return { name: candidate.name, type: candidate.type }
  }

  /** A key: a partition attribute and, for a key of two columns, a sort attribute. */
  private keySchema(value: unknown, where: string): DynamoKeySchema {
    const candidate = value as Partial<DynamoKeySchema> | undefined
    if (!candidate || typeof candidate !== 'object') {
      return this.fail(`${where} must be { partition, sort? }`)
    }
    const partition = this.attribute(candidate.partition, `${where}.partition`)
    return candidate.sort === undefined
      ? { partition }
      : { partition, sort: this.attribute(candidate.sort, `${where}.sort`) }
  }

  /** The indexes a `createTable` step names, by index name. None when the step has none. */
  private indexes(value: unknown, where: string): Record<string, DynamoKeySchema> {
    const indexes: Record<string, DynamoKeySchema> = {}
    for (const [name, key] of Object.entries((value ?? {}) as Record<string, unknown>)) {
      indexes[name] = this.keySchema(key, `${where}.${name}`)
    }
    return indexes
  }
}

/** A `createTable` step. `indexes` is left out of it when there are none. */
function createTableStep(
  table: string,
  key: DynamoKeySchema,
  indexes: Record<string, DynamoKeySchema>
): DynamoMigrationStep {
  return { createTable: Object.keys(indexes).length > 0 ? { table, key, indexes } : { table, key } }
}

/** JSON with object keys in sorted order: the same value always gives the same text. */
function stableStringify(value: unknown): string {
  if (Array.isArray(value)) {
    return `[${value.map(stableStringify).join(',')}]`
  }
  if (typeof value === 'object' && value !== null) {
    const entries = Object.entries(value)
      .filter(([, item]) => item !== undefined)
      .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
    return `{${entries.map(([key, item]) => `${JSON.stringify(key)}:${stableStringify(item)}`).join(',')}}`
  }
  return JSON.stringify(value)
}

/** The key schema DynamoDB needs for the columns of a key or index. */
export function dynamoKeySchema(columns: readonly ResolvedColumn[]): DynamoKeySchema {
  const [partition, sort] = columns.map(
    (column): DynamoKeyAttribute => ({ name: column.name, type: keyType(column.def) })
  )
  return sort ? { partition, sort } : { partition }
}

/**
 * The steps that create a collection's table as it is declared now. A starting point for
 * a migration file, and what tests use to set their tables up.
 */
export function dynamoStepsFor(c: AnyCollection): DynamoMigrationStep[] {
  const layout = resolveLayout(c)
  const indexes: Record<string, DynamoKeySchema> = {}
  for (const [name, columns] of layout.indexes) {
    indexes[name] = dynamoKeySchema(columns)
  }

  const steps = [createTableStep(layout.table, dynamoKeySchema(layout.key), indexes)]
  if (layout.ttl) {
    steps.push({ setTtl: { table: layout.table, attribute: layout.ttl.name } })
  }
  return steps
}
