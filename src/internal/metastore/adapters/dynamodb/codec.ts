import type { AttributeValue } from '@aws-sdk/client-dynamodb'
import { type ColumnDef, MetastoreValidationError } from '../../client'

/**
 * A portable value as a DynamoDB attribute. `ttl` marks the collection's expiry column:
 * DynamoDB's TTL reads epoch seconds, so that one column is stored in seconds, not ms.
 */
export function encodeValue(def: ColumnDef, value: unknown, ttl = false): AttributeValue {
  switch (def.kind) {
    case 'string':
    case 'enum':
      return { S: value as string }
    case 'number':
    case 'integer':
      return { N: String(value) }
    case 'bigint':
      return { N: (value as bigint).toString() }
    case 'boolean':
      return { BOOL: value as boolean }
    case 'timestamp': {
      const ms = (value as Date).getTime()
      return { N: String(ttl ? Math.ceil(ms / 1000) : ms) }
    }
    case 'bytes':
      return { B: value as Uint8Array }
    case 'array':
      return { L: (value as unknown[]).map((item) => encodeValue(def.element as ColumnDef, item)) }
    case 'json':
      return encodeJson(value)
  }
}

/** Undefined when the attribute is missing or not of the type the column stores. */
export function decodeValue(
  def: ColumnDef,
  attribute: AttributeValue | undefined,
  ttl = false
): unknown {
  if (!attribute) {
    return undefined
  }

  switch (def.kind) {
    case 'string':
    case 'enum':
      return attribute.S
    case 'number':
    case 'integer':
      return attribute.N === undefined ? undefined : Number(attribute.N)
    case 'bigint':
      return attribute.N === undefined ? undefined : BigInt(attribute.N)
    case 'boolean':
      return attribute.BOOL
    case 'timestamp':
      return attribute.N === undefined
        ? undefined
        : new Date(Number(attribute.N) * (ttl ? 1000 : 1))
    case 'bytes':
      return attribute.B
    case 'array':
      return attribute.L?.map((item) => decodeValue(def.element as ColumnDef, item))
    case 'json':
      return decodeJson(attribute)
  }
}

/**
 * A json value as a native attribute: objects as maps, arrays as lists. `undefined` in an
 * array becomes null and an undefined property is left out, as `JSON.stringify` does.
 */
function encodeJson(value: unknown): AttributeValue {
  if (value === null || value === undefined) return { NULL: true }
  if (typeof value === 'string') return { S: value }
  if (typeof value === 'boolean') return { BOOL: value }
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) {
      throw new MetastoreValidationError('a json column cannot hold NaN or an infinite number')
    }
    return { N: String(value) }
  }
  if (Array.isArray(value)) return { L: value.map(encodeJson) }
  if (typeof value === 'object') {
    const map: Record<string, AttributeValue> = {}
    for (const key in value) {
      const item = (value as Record<string, unknown>)[key]
      if (item !== undefined) {
        map[key] = encodeJson(item)
      }
    }
    return { M: map }
  }
  throw new MetastoreValidationError(`a json column cannot hold a ${typeof value}`)
}

/** The reverse of `encodeJson`. An attribute of a type it never writes reads as undefined. */
function decodeJson(attribute: AttributeValue): unknown {
  if (attribute.NULL) return null
  if (attribute.S !== undefined) return attribute.S
  if (attribute.BOOL !== undefined) return attribute.BOOL
  if (attribute.N !== undefined) return Number(attribute.N)
  if (attribute.L) return attribute.L.map(decodeJson)
  if (attribute.M) {
    const value: Record<string, unknown> = {}
    for (const key in attribute.M) {
      value[key] = decodeJson(attribute.M[key])
    }
    return value
  }
  return undefined
}

/** The key attribute type a column is stored as. */
export function keyType(def: ColumnDef): 'S' | 'N' {
  return def.kind === 'integer' ? 'N' : 'S'
}

/** Collects the name and value placeholders of one DynamoDB expression. */
export class Expression {
  /** Placeholder to attribute name, as the request takes it. Unset while there is none. */
  names?: Record<string, string>
  /** Placeholder to value, as the request takes it. Unset while there is none. */
  values?: Record<string, AttributeValue>

  private readonly placeholders = new Map<string, string>()
  private valueCount = 0

  /** Placeholder for an attribute name: every name goes through one, reserved word or not. */
  name(attribute: string): string {
    let placeholder = this.placeholders.get(attribute)
    if (!placeholder) {
      placeholder = `#n${this.placeholders.size}`
      this.placeholders.set(attribute, placeholder)
      this.names ??= {}
      this.names[placeholder] = attribute
    }
    return placeholder
  }

  /** Placeholder for a value. */
  value(value: AttributeValue): string {
    const placeholder = `:v${this.valueCount++}`
    this.values ??= {}
    this.values[placeholder] = value
    return placeholder
  }
}
