import {
  type AttributeValue,
  ConditionalCheckFailedException,
  DeleteItemCommand,
  type DynamoDBClient,
  GetItemCommand,
  PutItemCommand,
  QueryCommand,
  ScanCommand,
  UpdateItemCommand,
} from '@aws-sdk/client-dynamodb'
import {
  type AnyCollection,
  type AnyRow,
  type DeleteOptions,
  type DeleteResult,
  type GetOptions,
  type ListQuery,
  type MetastoreAdapter,
  MetastoreValidationError,
  newVersion,
  type Page,
  type PutOptions,
  type PutResult,
  type ResolvedColumn,
  resolveColumns,
  type ScanQuery,
  type SchemaManager,
  type Stored,
  type Version,
} from '../../client'
import { decodeValue, Expression, encodeValue } from './codec'
import { type DynamoMigrationOptions, DynamoSchemaManager } from './schema'

export interface DynamoAdapterOptions {
  client: DynamoDBClient
  /** Destroy the client on `close()`. Default true. */
  destroyClientOnClose?: boolean
  /** Where the migration files are and how they are applied. */
  migrations?: DynamoMigrationOptions
  /** Wall clock in ms, for row expiry. */
  now?: () => number
}

interface Mapping {
  readonly columns: ResolvedColumn[]
  readonly keys: ResolvedColumn[]
  readonly byProp: Map<string, ResolvedColumn>
  readonly ttl?: ResolvedColumn
  readonly version: string
}

type Item = Record<string, AttributeValue>

/**
 * DynamoDB adapter: one table per collection, columns as attributes, the version token in
 * a string attribute, indexes as global secondary indexes that project every attribute.
 *
 * Every call is one single-item request (or one page of a query). The conditional ones are
 * serialized by DynamoDB, so exactly one of two racing writers wins.
 */
export function dynamodb(options: DynamoAdapterOptions): MetastoreAdapter {
  return new DynamoAdapter(options)
}

class DynamoAdapter implements MetastoreAdapter {
  readonly name = 'dynamodb'
  readonly schema: SchemaManager

  private readonly client: DynamoDBClient
  private readonly destroyClientOnClose: boolean
  private readonly now: () => number
  private readonly mappings = new WeakMap<AnyCollection, Mapping>()

  constructor(options: DynamoAdapterOptions) {
    this.client = options.client
    this.destroyClientOnClose = options.destroyClientOnClose ?? true
    this.now = options.now ?? Date.now
    this.schema = new DynamoSchemaManager(options.client, options.migrations)
  }

  async close(): Promise<void> {
    if (this.destroyClientOnClose) {
      this.client.destroy()
    }
  }

  async get(
    c: AnyCollection,
    key: AnyRow,
    options: GetOptions
  ): Promise<Stored<AnyRow> | undefined> {
    const m = this.mapping(c)
    const result = await this.client.send(
      new GetItemCommand({
        TableName: c.table,
        Key: this.key(m, key),
        ConsistentRead: options.consistent === true,
      }),
      { abortSignal: options.signal }
    )
    return this.stored(m, result.Item)
  }

  async put(c: AnyCollection, row: AnyRow, options: PutOptions): Promise<PutResult<AnyRow>> {
    const m = this.mapping(c)
    const version = newVersion()
    const x = new Expression()

    try {
      if (options.expect === 'absent') {
        // A whole new item. An expired one still in the table counts as no item.
        let condition = `attribute_not_exists(${x.name(m.keys[0].name)})`
        if (m.ttl) {
          condition += ` OR ${x.name(m.ttl.name)} <= ${x.value(this.nowSeconds())}`
        }
        await this.client.send(
          new PutItemCommand({
            TableName: c.table,
            Item: this.item(m, row, version),
            ConditionExpression: condition,
            ExpressionAttributeNames: x.names,
            ExpressionAttributeValues: x.values,
            ReturnValuesOnConditionCheckFailure: 'ALL_OLD',
          }),
          { abortSignal: options.signal }
        )
        return { ok: true, version }
      }

      // Declared columns only: attributes the collection does not know stay as they are.
      const sets = [`${x.name(m.version)} = ${x.value({ S: version })}`]
      const removes: string[] = []
      for (const column of m.columns) {
        if (column.isKey) continue
        const value = row[column.prop]
        if (value === undefined) {
          removes.push(x.name(column.name))
        } else {
          sets.push(
            `${x.name(column.name)} = ${x.value(encodeValue(column.def, value, column.isTtl))}`
          )
        }
      }

      await this.client.send(
        new UpdateItemCommand({
          TableName: c.table,
          Key: this.key(m, row),
          UpdateExpression: `SET ${sets.join(', ')}${removes.length ? ` REMOVE ${removes.join(', ')}` : ''}`,
          ConditionExpression: options.expect && this.versionIs(m, x, options.expect.version),
          ExpressionAttributeNames: x.names,
          ExpressionAttributeValues: x.values,
          ReturnValuesOnConditionCheckFailure: 'ALL_OLD',
        }),
        { abortSignal: options.signal }
      )
      return { ok: true, version }
    } catch (e) {
      if (!(e instanceof ConditionalCheckFailedException)) {
        throw e
      }

      const current = await this.current(c, m, row, e.Item, options.signal)
      // A retried request whose first attempt was applied fails its own condition. The
      // token is unique to this call, so finding it on the row means the write is in.
      return current?.version === version ? { ok: true, version } : { ok: false, current }
    }
  }

  async delete(
    c: AnyCollection,
    key: AnyRow,
    options: DeleteOptions
  ): Promise<DeleteResult<AnyRow>> {
    const m = this.mapping(c)
    const x = new Expression()

    try {
      await this.client.send(
        new DeleteItemCommand({
          TableName: c.table,
          Key: this.key(m, key),
          ConditionExpression: options.expect && this.versionIs(m, x, options.expect.version),
          ExpressionAttributeNames: x.names,
          ExpressionAttributeValues: x.values,
          ReturnValuesOnConditionCheckFailure: 'ALL_OLD',
        }),
        { abortSignal: options.signal }
      )
      return { ok: true }
    } catch (e) {
      if (!(e instanceof ConditionalCheckFailedException)) {
        throw e
      }
      return { ok: false, current: await this.current(c, m, key, e.Item, options.signal) }
    }
  }

  async list(c: AnyCollection, query: ListQuery): Promise<Page<AnyRow>> {
    const m = this.mapping(c)
    const x = new Expression()
    const over = this.columnsOf(c, query.index)
    const conditions = over
      .filter((prop) => query.where[prop] !== undefined)
      .map((prop) => {
        const column = m.byProp.get(prop) as ResolvedColumn
        return `${x.name(column.name)} = ${x.value(encodeValue(column.def, query.where[prop]))}`
      })
    const filter = this.notExpired(m, x)

    const result = await this.client.send(
      new QueryCommand({
        TableName: c.table,
        IndexName: query.index,
        KeyConditionExpression: conditions.join(' AND '),
        FilterExpression: filter,
        ExpressionAttributeNames: x.names,
        ExpressionAttributeValues: x.values,
        Limit: query.limit,
        ExclusiveStartKey: decodeCursor(query.cursor),
        ScanIndexForward: query.order === 'asc',
        // An index can only be read eventually consistent.
        ConsistentRead: query.index === undefined && query.consistent === true,
      }),
      { abortSignal: query.signal }
    )
    return this.page(m, result.Items, result.LastEvaluatedKey)
  }

  async scan(c: AnyCollection, query: ScanQuery): Promise<Page<AnyRow>> {
    const m = this.mapping(c)
    const x = new Expression()
    this.columnsOf(c, query.index)
    const filter = this.notExpired(m, x)

    const result = await this.client.send(
      new ScanCommand({
        TableName: c.table,
        IndexName: query.index,
        FilterExpression: filter,
        ExpressionAttributeNames: x.names,
        ExpressionAttributeValues: x.values,
        Limit: query.limit,
        ExclusiveStartKey: decodeCursor(query.cursor),
      }),
      { abortSignal: query.signal }
    )
    return this.page(m, result.Items, result.LastEvaluatedKey)
  }

  private mapping(c: AnyCollection): Mapping {
    let mapping = this.mappings.get(c)
    if (!mapping) {
      const columns = resolveColumns(c)
      mapping = {
        columns,
        keys: columns.filter((column) => column.isKey),
        byProp: new Map(columns.map((column) => [column.prop, column])),
        ttl: columns.find((column) => column.isTtl),
        version: c.versionColumn,
      }
      this.mappings.set(c, mapping)
    }
    return mapping
  }

  private columnsOf(c: AnyCollection, index: string | undefined): readonly string[] {
    if (index === undefined) {
      return c.key
    }
    const columns = (c.indexes as Record<string, readonly string[]>)[index]
    if (!columns) {
      throw new MetastoreValidationError(`"${c.table}": unknown index "${index}"`)
    }
    return columns
  }

  private key(m: Mapping, row: AnyRow): Item {
    const key: Item = {}
    for (const column of m.keys) {
      key[column.name] = encodeValue(column.def, row[column.prop])
    }
    return key
  }

  private item(m: Mapping, row: AnyRow, version: Version): Item {
    const item: Item = { [m.version]: { S: version } }
    for (const column of m.columns) {
      const value = row[column.prop]
      if (value !== undefined) {
        item[column.name] = encodeValue(column.def, value, column.isTtl)
      }
    }
    return item
  }

  /** The row of an item. Undefined when there is no item or it is past its expiry. */
  private stored(m: Mapping, item: Item | undefined): Stored<AnyRow> | undefined {
    if (!item) {
      return undefined
    }
    if (m.ttl) {
      const expiry = item[m.ttl.name]?.N
      if (expiry !== undefined && Number(expiry) <= Math.floor(this.now() / 1000)) {
        return undefined
      }
    }

    const row: AnyRow = {}
    for (const column of m.columns) {
      const value = decodeValue(column.def, item[column.name], column.isTtl)
      if (value !== undefined) {
        row[column.prop] = value
      }
    }
    // An item written outside the metastore has no token yet: it reads as the empty one.
    return { row, version: (item[m.version]?.S ?? '') as Version }
  }

  /**
   * The row a refused write found. DynamoDB returns it with the refusal; a compatible
   * store that does not gets one consistent read instead.
   */
  private async current(
    c: AnyCollection,
    m: Mapping,
    key: AnyRow,
    item: Item | undefined,
    signal: AbortSignal | undefined
  ): Promise<Stored<AnyRow> | undefined> {
    if (item) {
      return this.stored(m, item)
    }
    return this.get(c, key, { consistent: true, signal })
  }

  private versionIs(m: Mapping, x: Expression, version: Version): string {
    const matches =
      version === ''
        ? `attribute_exists(${x.name(m.keys[0].name)}) AND attribute_not_exists(${x.name(m.version)})`
        : `${x.name(m.version)} = ${x.value({ S: version })}`
    const alive = this.notExpired(m, x)
    return alive ? `${matches} AND (${alive})` : matches
  }

  private notExpired(m: Mapping, x: Expression): string | undefined {
    if (!m.ttl) {
      return undefined
    }
    const ttl = x.name(m.ttl.name)
    return `attribute_not_exists(${ttl}) OR ${ttl} > ${x.value(this.nowSeconds())}`
  }

  private nowSeconds(): AttributeValue {
    return { N: String(Math.floor(this.now() / 1000)) }
  }

  private page(m: Mapping, items: Item[] | undefined, lastKey: Item | undefined): Page<AnyRow> {
    const rows: Stored<AnyRow>[] = []
    for (const item of items ?? []) {
      const stored = this.stored(m, item)
      if (stored) {
        rows.push(stored)
      }
    }
    return { rows, cursor: lastKey && encodeCursor(lastKey) }
  }
}

function encodeCursor(key: Item): string {
  return Buffer.from(JSON.stringify(key)).toString('base64url')
}

function decodeCursor(cursor: string | undefined): Item | undefined {
  if (cursor === undefined) {
    return undefined
  }
  try {
    const key = JSON.parse(Buffer.from(cursor, 'base64url').toString())
    if (typeof key === 'object' && key !== null && !Array.isArray(key)) {
      return key as Item
    }
  } catch {
    // Reported below.
  }
  throw new MetastoreValidationError('cursor is not one a list or scan returned')
}
