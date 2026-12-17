import { createHash } from 'node:crypto'
import { readdir, readFile } from 'node:fs/promises'
import path from 'node:path'
import type { AnyCollection, ColumnDef } from '../../client'
import { resolveColumns } from '../../client'
import { keyType } from './codec'

export interface DynamoKeyAttribute {
  name: string
  type: 'S' | 'N'
}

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
  const fail = (message: string): never => {
    throw new Error(`metastore: migration "${id}-${name}": ${message}`)
  }
  if (!Array.isArray(steps) || steps.length === 0) {
    return fail('must be a non-empty array of steps')
  }

  const attribute = (value: unknown, where: string): DynamoKeyAttribute => {
    const candidate = value as Partial<DynamoKeyAttribute> | undefined
    if (
      !candidate ||
      typeof candidate.name !== 'string' ||
      !candidate.name ||
      (candidate.type !== 'S' && candidate.type !== 'N')
    ) {
      return fail(`${where} must be { name, type: "S" | "N" }`)
    }
    return { name: candidate.name, type: candidate.type }
  }
  const keySchema = (value: unknown, where: string): DynamoKeySchema => {
    const candidate = value as Partial<DynamoKeySchema> | undefined
    if (!candidate || typeof candidate !== 'object') {
      return fail(`${where} must be { partition, sort? }`)
    }
    const partition = attribute(candidate.partition, `${where}.partition`)
    return candidate.sort === undefined
      ? { partition }
      : { partition, sort: attribute(candidate.sort, `${where}.sort`) }
  }
  const text = (value: unknown, where: string): string => {
    if (typeof value !== 'string' || !value) {
      return fail(`${where} must be a non-empty string`)
    }
    return value
  }

  const checked = steps.map((step, position): DynamoMigrationStep => {
    const where = `step ${position + 1}`
    if (typeof step !== 'object' || step === null || Object.keys(step).length !== 1) {
      return fail(
        `${where} must be an object with one of createTable, createIndex, dropIndex, setTtl`
      )
    }
    const [kind, body] = Object.entries(step as Record<string, Record<string, unknown>>)[0]
    if (typeof body !== 'object' || body === null) {
      return fail(`${where}.${kind} must be an object`)
    }

    switch (kind) {
      case 'createTable': {
        const indexes = body.indexes as Record<string, unknown> | undefined
        return {
          createTable: {
            table: text(body.table, `${where}.table`),
            key: keySchema(body.key, `${where}.key`),
            ...(indexes && Object.keys(indexes).length > 0
              ? {
                  indexes: Object.fromEntries(
                    Object.entries(indexes).map(([name, key]) => [
                      name,
                      keySchema(key, `${where}.indexes.${name}`),
                    ])
                  ),
                }
              : {}),
          },
        }
      }
      case 'createIndex':
        return {
          createIndex: {
            table: text(body.table, `${where}.table`),
            index: text(body.index, `${where}.index`),
            key: keySchema(body.key, `${where}.key`),
          },
        }
      case 'dropIndex':
        return {
          dropIndex: {
            table: text(body.table, `${where}.table`),
            index: text(body.index, `${where}.index`),
          },
        }
      case 'setTtl':
        return {
          setTtl: {
            table: text(body.table, `${where}.table`),
            attribute: text(body.attribute, `${where}.attribute`),
          },
        }
      default:
        return fail(`${where}: unknown step "${kind}"`)
    }
  })

  return {
    id,
    name,
    hash: createHash('sha256').update(stableStringify(checked)).digest('hex'),
    steps: checked,
  }
}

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

/** The key schema DynamoDB needs for a list of key or index columns of a collection. */
export function dynamoKeySchema(c: AnyCollection, columns: readonly string[]): DynamoKeySchema {
  const resolved = resolveColumns(c)
  const attribute = (prop: string): DynamoKeyAttribute => {
    const column = resolved.find((candidate) => candidate.prop === prop)
    if (!column) {
      throw new Error(`metastore: collection "${c.table}" has no column "${prop}"`)
    }
    return { name: column.name, type: keyType(column.def as ColumnDef) }
  }
  return columns.length > 1
    ? { partition: attribute(columns[0]), sort: attribute(columns[1]) }
    : { partition: attribute(columns[0]) }
}

/**
 * The steps that create a collection's table as it is declared now. A starting point for
 * a migration file, and what tests use to set their tables up.
 */
export function dynamoStepsFor(c: AnyCollection): DynamoMigrationStep[] {
  const indexes = Object.entries(c.indexes as Record<string, readonly string[]>)
  const steps: DynamoMigrationStep[] = [
    {
      createTable: {
        table: c.table,
        key: dynamoKeySchema(c, c.key),
        ...(indexes.length > 0
          ? {
              indexes: Object.fromEntries(
                indexes.map(([name, columns]) => [name, dynamoKeySchema(c, columns)])
              ),
            }
          : {}),
      },
    },
  ]

  if (c.ttl !== undefined) {
    const ttl = resolveColumns(c).find((column) => column.isTtl)
    steps.push({ setTtl: { table: c.table, attribute: ttl?.name as string } })
  }
  return steps
}
