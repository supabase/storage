import { randomBytes } from 'node:crypto'
import { type AnyRow, MetastoreValidationError, type Version } from './adapter'
import type { AnyCollection } from './collection'
import type { ColumnDef } from './columns'

/** Largest row the client accepts: the smallest item limit of the backends in scope. */
export const MAX_ROW_BYTES = 400_000

/** A fresh version token. 128 random bits: never repeats across writes or rows. */
export function newVersion(): Version {
  return randomBytes(16).toString('base64url') as Version
}

export interface ResolvedColumn {
  /** Property name on the row. */
  readonly prop: string
  /** Name in the backend. */
  readonly name: string
  readonly def: ColumnDef
  readonly isKey: boolean
  readonly isTtl: boolean
}

/** The columns of a collection with their backend names, key columns first, in key order. */
export function resolveColumns(
  c: AnyCollection,
  naming: (prop: string) => string = (prop) => prop
): ResolvedColumn[] {
  const columns = c.columns as Record<string, { def: ColumnDef }>
  const key = c.key as readonly string[]
  const order = [...key, ...Object.keys(columns).filter((prop) => !key.includes(prop))]
  const resolved = order.map((prop) => ({
    prop,
    name: columns[prop].def.name ?? naming(prop),
    def: columns[prop].def,
    isKey: key.includes(prop),
    isTtl: c.ttl === prop,
  }))

  const names = new Set<string>([c.versionColumn])
  for (const column of resolved) {
    if (names.has(column.name)) {
      throw new Error(
        `metastore: collection "${c.table}": backend column name "${column.name}" is used twice`
      )
    }
    names.add(column.name)
  }
  return resolved
}

export function camelToSnake(prop: string): string {
  return prop.replace(/[A-Z]/g, (letter, index: number) =>
    index === 0 ? letter.toLowerCase() : `_${letter.toLowerCase()}`
  )
}

function fail(c: AnyCollection, message: string): never {
  throw new MetastoreValidationError(`"${c.table}": ${message}`)
}

function isAbsent(value: unknown): boolean {
  return value === undefined || value === null
}

function checkValue(c: AnyCollection, name: string, def: ColumnDef, value: unknown): void {
  const wrong = (expected: string): never => fail(c, `column "${name}" must be ${expected}`)

  switch (def.kind) {
    case 'string':
      if (typeof value !== 'string') wrong('a string')
      if (def.max !== undefined && (value as string).length > def.max) {
        fail(c, `column "${name}" is longer than ${def.max} characters`)
      }
      return
    case 'number':
      if (typeof value !== 'number' || !Number.isFinite(value)) wrong('a finite number')
      return
    case 'bigint':
      if (typeof value !== 'bigint') wrong('a bigint')
      return
    case 'boolean':
      if (typeof value !== 'boolean') wrong('a boolean')
      return
    case 'timestamp':
      if (!(value instanceof Date) || Number.isNaN(value.getTime())) wrong('a valid Date')
      return
    case 'bytes':
      if (!(value instanceof Uint8Array)) wrong('a Uint8Array')
      if (def.max !== undefined && (value as Uint8Array).byteLength > def.max) {
        fail(c, `column "${name}" is longer than ${def.max} bytes`)
      }
      return
    case 'enum':
      if (typeof value !== 'string' || !def.values?.includes(value)) {
        wrong(`one of ${def.values?.join(', ')}`)
      }
      return
    case 'array':
      if (!Array.isArray(value)) wrong('an array')
      for (const element of value as unknown[]) {
        if (isAbsent(element)) wrong('an array without empty elements')
        checkValue(c, name, def.element as ColumnDef, element)
      }
      return
    case 'json':
      return
  }
}

function estimateBytes(value: unknown): number {
  if (typeof value === 'string') return Buffer.byteLength(value)
  if (value instanceof Uint8Array) return value.byteLength
  if (value instanceof Date || typeof value === 'number' || typeof value === 'boolean') return 8
  if (typeof value === 'bigint') return value.toString().length
  return Buffer.byteLength(JSON.stringify(value) ?? '')
}

/**
 * Checks a row against its collection and returns what the adapter stores: the declared
 * columns only, missing optional ones left out.
 */
export function toStoredRow(c: AnyCollection, columns: ResolvedColumn[], row: AnyRow): AnyRow {
  if (typeof row !== 'object' || row === null) {
    fail(c, 'row must be an object')
  }

  const stored: AnyRow = {}
  let bytes = 0
  for (const column of columns) {
    const value = row[column.prop]
    if (isAbsent(value)) {
      if (!column.def.absent) {
        fail(c, `column "${column.prop}" is required`)
      }
      continue
    }
    checkValue(c, column.prop, column.def, value)
    stored[column.prop] = value
    bytes += column.name.length + estimateBytes(value)
  }

  if (bytes > MAX_ROW_BYTES) {
    fail(c, `row is about ${bytes} bytes, over the ${MAX_ROW_BYTES} byte limit`)
  }
  return stored
}

/** Turns a row the adapter read into the row callers see: defaults and `null`s filled in. */
export function fromStoredRow(c: AnyCollection, columns: ResolvedColumn[], stored: AnyRow): AnyRow {
  const row: AnyRow = {}
  for (const column of columns) {
    const value = stored[column.prop]
    if (!isAbsent(value)) {
      row[column.prop] = value
    } else if (column.def.hasDefault) {
      row[column.prop] = column.def.default
    } else if (column.def.absent === 'null') {
      row[column.prop] = null
    } else if (!column.def.absent) {
      fail(c, `stored row lacks required column "${column.prop}"`)
    }
  }
  return row
}

/** The full key of a row or key object, checked. */
export function toKey(c: AnyCollection, columns: ResolvedColumn[], input: AnyRow): AnyRow {
  if (typeof input !== 'object' || input === null) {
    fail(c, 'key must be an object')
  }

  const key: AnyRow = {}
  for (const column of columns) {
    if (!column.isKey) continue
    const value = input[column.prop]
    if (isAbsent(value)) {
      fail(c, `key column "${column.prop}" is required`)
    }
    checkValue(c, column.prop, column.def, value)
    key[column.prop] = value
  }
  return key
}

/**
 * Checks an equality filter against the columns of a key or index: only those columns, the
 * first one always, and none skipped.
 */
export function toWhere(
  c: AnyCollection,
  columns: ResolvedColumn[],
  over: readonly string[],
  where: AnyRow
): AnyRow {
  if (typeof where !== 'object' || where === null) {
    fail(c, 'where must be an object')
  }
  for (const name of Object.keys(where)) {
    if (!over.includes(name) && where[name] !== undefined) {
      fail(c, `where names "${name}", which is not one of ${over.join(', ')}`)
    }
  }

  const checked: AnyRow = {}
  let ended = false
  for (const name of over) {
    const value = where[name]
    if (isAbsent(value)) {
      if (name === over[0]) {
        fail(c, `where must give "${name}"`)
      }
      ended = true
      continue
    }
    if (ended) {
      fail(c, `where gives "${name}" without the columns before it`)
    }
    const column = columns.find((candidate) => candidate.prop === name) as ResolvedColumn
    checkValue(c, name, column.def, value)
    checked[name] = value
  }
  return checked
}
