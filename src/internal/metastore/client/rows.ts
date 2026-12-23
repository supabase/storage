import { randomBytes } from 'node:crypto'
import { type AnyRow, MetastoreValidationError, type Version } from './adapter'
import type { AnyCollection } from './collection'
import type { ColumnDef } from './columns'

/** Largest row the client accepts: the smallest item limit of the backends in scope. */
export const MAX_ROW_BYTES = 400_000
/**
 * Longest key, the bytes of its columns together. Some backends join the key columns into
 * one id, and the shortest id limit among those worth keeping possible is 1,023 bytes.
 */
export const MAX_KEY_BYTES = 1023
/** Longest string in an index column: the limit of a DynamoDB index sort key. */
export const MAX_INDEX_VALUE_BYTES = 1024

/** Characters a key cannot hold: some backends read them as path separators in an id. */
const KEY_SEPARATORS = /[/\\]/
/** Backends agree on the order of strings only inside printable ASCII. */
const PRINTABLE_ASCII = /^[\x20-\x7e]*$/
/** The one character Postgres stores in neither text nor json. */
const NUL = '\u0000'

// The ranges every backend in scope stores: DynamoDB bounds numbers, Postgres bounds bigints.
const MAX_NUMBER = 9.999999999999999e125
const MIN_NUMBER = 1e-130
const MAX_BIGINT = 2n ** 63n - 1n
const MIN_BIGINT = -(2n ** 63n)
/** Deepest nesting of a json value: the limit of DynamoDB. */
const MAX_JSON_DEPTH = 32

/** A fresh version token. 128 random bits: never repeats across writes or rows. */
export function newVersion(): Version {
  return randomBytes(16).toString('base64url') as Version
}

/** One column of a collection, with what the collection's key and indexes make of it. */
export interface ResolvedColumn {
  /** Property name on the row. */
  readonly prop: string
  /** Name in the backend. */
  readonly name: string
  readonly def: ColumnDef
  readonly isKey: boolean
  readonly isTtl: boolean
  /** Part of the key or of an index: a backend keys on its value. */
  readonly isKeyed: boolean
  /** Part of an index. */
  readonly isIndexed: boolean
  /** Second column of the key or of an index: its values order the rows of a `list`. */
  readonly isSort: boolean
}

/**
 * The columns of a collection under their backend names, grouped the way reads and writes
 * use them. Built once per collection, so no call has to search or filter the columns.
 */
export interface Layout {
  readonly table: string
  /** Backend name of the column that holds the version token. */
  readonly version: string
  /** Every column, key columns first, in key order. */
  readonly columns: readonly ResolvedColumn[]
  readonly key: readonly ResolvedColumn[]
  /** The columns outside the key. */
  readonly values: readonly ResolvedColumn[]
  readonly ttl?: ResolvedColumn
  readonly indexes: ReadonlyMap<string, readonly ResolvedColumn[]>
}

/** Resolves a collection's layout. `naming` gives the backend name of a column without one. */
export function resolveLayout(
  c: AnyCollection,
  naming: (prop: string) => string = (prop) => prop
): Layout {
  const defs = c.columns as Record<string, { def: ColumnDef }>
  const keyProps = c.key as readonly string[]
  const indexProps = Object.entries(c.indexes as Record<string, readonly string[]>)
  const indexed = new Set<string>()
  const sort = new Set<string>(keyProps.slice(1))
  for (const [, props] of indexProps) {
    for (const prop of props) {
      indexed.add(prop)
    }
    if (props.length > 1) {
      sort.add(props[1])
    }
  }

  const byProp = new Map<string, ResolvedColumn>()
  const names = new Set<string>([c.versionColumn])
  const resolve = (prop: string): ResolvedColumn => {
    const def = defs[prop].def
    const column: ResolvedColumn = {
      prop,
      name: def.name ?? naming(prop),
      def,
      isKey: keyProps.includes(prop),
      isTtl: c.ttl === prop,
      isKeyed: keyProps.includes(prop) || indexed.has(prop),
      isIndexed: indexed.has(prop),
      isSort: sort.has(prop),
    }
    if (names.has(column.name)) {
      throw new Error(
        `metastore: collection "${c.table}": backend column name "${column.name}" is used twice`
      )
    }
    names.add(column.name)
    byProp.set(prop, column)
    return column
  }

  const key = keyProps.map(resolve)
  const values = Object.keys(defs)
    .filter((prop) => !byProp.has(prop))
    .map(resolve)
  const columnsOf = (props: readonly string[]) =>
    props.map((prop) => byProp.get(prop) as ResolvedColumn)

  return {
    table: c.table,
    version: c.versionColumn,
    columns: [...key, ...values],
    key,
    values,
    ttl: c.ttl === undefined ? undefined : byProp.get(c.ttl),
    indexes: new Map(indexProps.map(([name, props]) => [name, columnsOf(props)])),
  }
}

/** The columns a lookup goes through: those of the key, or of one declared index. */
export function lookupColumns(
  layout: Layout,
  index: string | undefined
): readonly ResolvedColumn[] {
  if (index === undefined) {
    return layout.key
  }
  const columns = layout.indexes.get(index)
  if (!columns) {
    throw new MetastoreValidationError(`"${layout.table}": unknown index "${index}"`)
  }
  return columns
}

/** `tenantId` to `tenant_id`: the name a column gets on a backend that uses snake case. */
export function camelToSnake(prop: string): string {
  return prop.replace(/[A-Z]/g, (letter, index: number) =>
    index === 0 ? letter.toLowerCase() : `_${letter.toLowerCase()}`
  )
}

/** Throws a validation error that names the collection's table. */
function fail(layout: Layout, message: string): never {
  throw new MetastoreValidationError(`"${layout.table}": ${message}`)
}

/** A column a row lacks: `null` and `undefined` both mean that. */
function isAbsent(value: unknown): boolean {
  return value === undefined || value === null
}

function isObject(value: unknown): value is AnyRow {
  return typeof value === 'object' && value !== null
}

/**
 * Throws unless `value` fits the column on every backend. Returns roughly the bytes the
 * value takes there, so one pass both checks a row and measures it.
 */
function checkValue(layout: Layout, column: ResolvedColumn, value: unknown): number {
  const bytes = checkType(layout, column.prop, column.def, value)
  if (column.isKeyed && typeof value === 'string') {
    checkKeyedString(layout, column, value, bytes)
  }
  return bytes
}

/**
 * The rules of a string a backend keys on. They hold from the first write: a rule added
 * later would refuse keys that are already stored.
 */
function checkKeyedString(
  layout: Layout,
  column: ResolvedColumn,
  value: string,
  bytes: number
): void {
  const { prop } = column
  if (value === '') {
    fail(layout, `column "${prop}" is part of a key or index and cannot be empty`)
  }
  if (column.isKey && KEY_SEPARATORS.test(value)) {
    fail(layout, `key column "${prop}" cannot contain "/" or "\\"`)
  }
  if (column.isSort && !PRINTABLE_ASCII.test(value)) {
    fail(layout, `column "${prop}" orders rows and can only hold printable ASCII`)
  }
  if (column.isIndexed && bytes > MAX_INDEX_VALUE_BYTES) {
    fail(layout, `column "${prop}" is indexed and is longer than ${MAX_INDEX_VALUE_BYTES} bytes`)
  }
}

/** Throws when the key columns together are longer than a key can be. */
function checkKeyBytes(layout: Layout, bytes: number): void {
  if (bytes > MAX_KEY_BYTES) {
    fail(layout, `key is ${bytes} bytes, over the ${MAX_KEY_BYTES} byte limit`)
  }
}

/**
 * Throws unless every backend stores the string as written. Postgres refuses a NUL, and
 * both backends replace half of a surrogate pair that stands alone, which would turn two
 * different strings into one. `what` names the string in the error.
 */
function checkText(layout: Layout, what: string, value: string): void {
  if (value.includes(NUL)) {
    fail(layout, `${what} cannot hold a NUL character`)
  }
  if (!value.isWellFormed()) {
    fail(layout, `${what} cannot hold half of a surrogate pair on its own`)
  }
}

/**
 * Throws unless `value` is of the column's type and within what every backend stores for
 * it. Returns roughly the bytes the value takes. An array checks each element against the
 * element's own definition.
 */
function checkType(layout: Layout, prop: string, def: ColumnDef, value: unknown): number {
  const wrong = (expected: string): never => fail(layout, `column "${prop}" must be ${expected}`)

  switch (def.kind) {
    case 'string':
      if (typeof value !== 'string') return wrong('a string')
      if (def.max !== undefined && value.length > def.max) {
        fail(layout, `column "${prop}" is longer than ${def.max} characters`)
      }
      checkText(layout, `column "${prop}"`, value)
      return Buffer.byteLength(value)
    case 'number':
      if (typeof value !== 'number' || !isStorableNumber(value)) {
        wrong(`a number that is zero or between ${MIN_NUMBER} and ${MAX_NUMBER} in size`)
      }
      return 8
    case 'integer':
      if (typeof value !== 'number' || !Number.isSafeInteger(value)) {
        wrong('a whole number within ±2^53')
      }
      return 8
    case 'bigint':
      if (typeof value !== 'bigint') return wrong('a bigint')
      if (value > MAX_BIGINT || value < MIN_BIGINT) wrong('a 64-bit integer')
      return 20
    case 'boolean':
      if (typeof value !== 'boolean') wrong('a boolean')
      return 8
    case 'timestamp':
      if (!(value instanceof Date) || Number.isNaN(value.getTime())) wrong('a valid Date')
      return 8
    case 'bytes':
      if (!(value instanceof Uint8Array)) return wrong('a Uint8Array')
      if (def.max !== undefined && value.byteLength > def.max) {
        fail(layout, `column "${prop}" is longer than ${def.max} bytes`)
      }
      return value.byteLength
    case 'enum':
      if (typeof value !== 'string' || !def.values?.includes(value)) {
        return wrong(`one of ${def.values?.join(', ')}`)
      }
      return Buffer.byteLength(value)
    case 'array': {
      if (!Array.isArray(value)) return wrong('an array')
      let bytes = 2
      for (const element of value) {
        if (isAbsent(element)) wrong('an array without empty elements')
        bytes += 1 + checkType(layout, prop, def.element as ColumnDef, element)
      }
      return bytes
    }
    case 'json':
      return checkJson(layout, prop, value, 1)
  }
}

/** Finite, and within the sizes DynamoDB stores. */
function isStorableNumber(value: number): boolean {
  const size = Math.abs(value)
  return size <= MAX_NUMBER && (size === 0 || size >= MIN_NUMBER)
}

/**
 * Checks one value inside a json column and returns roughly its bytes. Only what JSON has
 * a form for passes: a Date, a bigint or a class instance would be stored differently by
 * each backend, or not at all.
 */
function checkJson(layout: Layout, prop: string, value: unknown, depth: number): number {
  const wrong = (problem: string): never => fail(layout, `json column "${prop}" ${problem}`)

  switch (typeof value) {
    case 'string':
      checkText(layout, `json column "${prop}"`, value)
      return Buffer.byteLength(value)
    case 'boolean':
      return 4
    case 'number':
      if (!isStorableNumber(value)) wrong(`cannot hold the number ${value}`)
      return 8
    case 'undefined':
      // Inside an array, where JSON turns it into null.
      return 4
    case 'object':
      break
    default:
      return wrong(`cannot hold a ${typeof value}`)
  }
  if (value === null) {
    return 4
  }
  // Also what ends the walk of a value that refers to itself.
  if (depth > MAX_JSON_DEPTH) {
    wrong(`is nested deeper than ${MAX_JSON_DEPTH} levels`)
  }

  let bytes = 2
  if (Array.isArray(value)) {
    for (const item of value) {
      bytes += 1 + checkJson(layout, prop, item, depth + 1)
    }
  } else {
    const prototype = Object.getPrototypeOf(value)
    if (prototype !== Object.prototype && prototype !== null) {
      wrong(`cannot hold a ${prototype.constructor?.name ?? 'object'} that is not a plain object`)
    }
    for (const key in value as AnyRow) {
      const item = (value as AnyRow)[key]
      if (item === undefined) continue
      // DynamoDB keeps an object as a map, and a map takes no empty name.
      if (key === '') {
        wrong('cannot hold an object with an empty key')
      }
      checkText(layout, `a key in json column "${prop}"`, key)
      bytes += Buffer.byteLength(key) + 3 + checkJson(layout, prop, item, depth + 1)
    }
  }
  // Checked at every level, so the walk of an oversized value ends early.
  if (bytes > MAX_ROW_BYTES) {
    wrong(`is larger than the ${MAX_ROW_BYTES} byte limit of a row`)
  }
  return bytes
}

/**
 * The default of a column, for one row. A default that is an object is copied, so a caller
 * that changes it on a row leaves the collection's default as it was declared.
 */
function defaultOf(def: ColumnDef): unknown {
  const value = def.default
  return typeof value === 'object' && value !== null ? structuredClone(value) : value
}

/**
 * Throws when a collection declares a value that its own rules refuse: a default, or an
 * enum value. Left unchecked, such a value fails on the first write that meets it, and a
 * default is handed to readers without ever passing a check.
 */
export function checkDeclaredValues(layout: Layout): void {
  for (const column of layout.columns) {
    const { def, prop } = column
    if (def.kind === 'enum') {
      for (const value of def.values ?? []) {
        checkText(layout, `enum column "${prop}"`, value)
        checkValue(layout, column, value)
      }
    }
    if (def.hasDefault) {
      checkValue(layout, column, def.default)
    }
  }
}

/** The expiry time as backends keep it: whole seconds, rounded up. */
function toWholeSecond(time: Date): Date {
  const ms = time.getTime()
  return ms % 1000 === 0 ? time : new Date(Math.ceil(ms / 1000) * 1000)
}

/**
 * Checks a row against its collection and returns what the adapter stores: the declared
 * columns only, defaults filled in, missing optional ones left out, the expiry time in
 * whole seconds.
 */
export function toStoredRow(layout: Layout, row: AnyRow): AnyRow {
  if (!isObject(row)) {
    fail(layout, 'row must be an object')
  }

  const stored: AnyRow = {}
  let bytes = 0
  let keyBytes = 0
  for (const column of layout.columns) {
    let value = row[column.prop]
    if (isAbsent(value)) {
      if (column.def.hasDefault) {
        value = defaultOf(column.def)
      } else if (column.def.absent) {
        continue
      } else {
        fail(layout, `column "${column.prop}" is required`)
      }
    }
    const size = checkValue(layout, column, value)
    bytes += column.name.length + size
    if (column.isKey) {
      keyBytes += size
    }
    stored[column.prop] = column.isTtl ? toWholeSecond(value as Date) : value
  }

  checkKeyBytes(layout, keyBytes)
  if (bytes > MAX_ROW_BYTES) {
    fail(layout, `row is about ${bytes} bytes, over the ${MAX_ROW_BYTES} byte limit`)
  }
  return stored
}

/**
 * Turns a stored row into the row callers see, in place: defaults and `null`s fill the
 * columns it lacks.
 */
export function completeRow(layout: Layout, row: AnyRow): AnyRow {
  for (const column of layout.columns) {
    if (!isAbsent(row[column.prop])) continue
    if (column.def.hasDefault) {
      row[column.prop] = defaultOf(column.def)
    } else if (column.def.absent === 'null') {
      row[column.prop] = null
    } else if (!column.def.absent) {
      fail(layout, `stored row lacks required column "${column.prop}"`)
    }
  }
  return row
}

/** The full key of a row or key object, checked. */
export function toKey(layout: Layout, input: AnyRow): AnyRow {
  if (!isObject(input)) {
    fail(layout, 'key must be an object')
  }

  const key: AnyRow = {}
  let bytes = 0
  for (const column of layout.key) {
    const value = input[column.prop]
    if (isAbsent(value)) {
      fail(layout, `key column "${column.prop}" is required`)
    }
    bytes += checkValue(layout, column, value)
    key[column.prop] = value
  }
  checkKeyBytes(layout, bytes)
  return key
}

/**
 * Checks an equality filter against the columns of a key or index (`over`): only those
 * columns, the first one always, and none skipped. A column is left out by leaving it
 * undefined; `null` is not a value to look for.
 */
export function toWhere(layout: Layout, over: readonly ResolvedColumn[], where: AnyRow): AnyRow {
  if (!isObject(where)) {
    fail(layout, 'where must be an object')
  }
  for (const name in where) {
    if (where[name] !== undefined && !over.some((column) => column.prop === name)) {
      const allowed = over.map((column) => column.prop).join(', ')
      fail(layout, `where names "${name}", which is not one of ${allowed}`)
    }
  }

  const checked: AnyRow = {}
  let skipped = false
  for (const column of over) {
    const value = where[column.prop]
    if (value === undefined) {
      if (column === over[0]) {
        fail(layout, `where must give "${column.prop}"`)
      }
      skipped = true
      continue
    }
    if (skipped) {
      fail(layout, `where gives "${column.prop}" without the columns before it`)
    }
    checkValue(layout, column, value)
    checked[column.prop] = value
  }
  return checked
}
