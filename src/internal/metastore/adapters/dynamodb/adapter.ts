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
  type Layout,
  type ListQuery,
  lookupColumns,
  type MetastoreAdapter,
  MetastoreValidationError,
  newVersion,
  type Page,
  type PutOptions,
  type PutResult,
  refused,
  resolveLayout,
  type ScanQuery,
  type SchemaManager,
  type Stored,
  type Version,
  WriteOutcomeUnknownError,
} from '../../client'
import { decodeValue, Expression, encodeValue } from './codec'
import { type DynamoMigrationOptions, DynamoSchemaManager } from './schema'

/** What the DynamoDB adapter is built from. */
export interface DynamoAdapterOptions {
  /** The client every call goes through. `createDynamoClient` makes one with short timeouts. */
  client: DynamoDBClient
  /** Destroy the client on `close()`. Default true. */
  destroyClientOnClose?: boolean
  /** Where the migration files are and how they are applied. */
  migrations?: DynamoMigrationOptions
  /**
   * Expiry attribute per table, for a collection that keeps its expiry in a plain column
   * and declares no `ttl`. The column is an integer of epoch seconds, which is what
   * DynamoDB reads there. No read looks at such a column, but `schema.verify()` still
   * checks that DynamoDB deletes rows on it.
   */
  expiryAttributes?: Record<string, string>
  /** Wall clock in ms, for row expiry. */
  now?: () => number
}

/** An item as the low-level client sends and returns it. */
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

/** The adapter behind `dynamodb()`. */
class DynamoAdapter implements MetastoreAdapter {
  readonly name = 'dynamodb'
  readonly schema: SchemaManager

  private readonly client: DynamoDBClient
  private readonly destroyClientOnClose: boolean
  private readonly now: () => number
  private readonly layouts = new WeakMap<AnyCollection, Layout>()

  constructor(options: DynamoAdapterOptions) {
    this.client = options.client
    this.destroyClientOnClose = options.destroyClientOnClose ?? true
    this.now = options.now ?? Date.now
    this.schema = new DynamoSchemaManager(
      options.client,
      options.migrations,
      options.expiryAttributes
    )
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
    const layout = this.layoutOf(c)
    const result = await this.client.send(
      new GetItemCommand({
        TableName: layout.table,
        Key: toKey(layout, key),
        ConsistentRead: options.consistent !== false,
      }),
      { abortSignal: options.signal }
    )
    return result.Item && this.toStored(layout, result.Item, this.nowSeconds())
  }

  async put(c: AnyCollection, row: AnyRow, options: PutOptions): Promise<PutResult<AnyRow>> {
    const layout = this.layoutOf(c)
    const version = newVersion()

    try {
      const { expect } = options
      if (expect === 'absent') {
        await this.create(layout, row, version, options.signal)
      } else {
        const expected = expect === 'any' ? undefined : expect.version
        await this.replace(layout, row, version, expected, options.signal)
      }
      return { ok: true, version }
    } catch (e) {
      const current = await this.blockingRow(e, c, row, options.signal)
      // A retried request whose first attempt was applied fails its own condition. The
      // token is unique to this call, so finding it on the row means the write is in.
      if (current?.version === version) {
        return { ok: true, version }
      }
      assertSentOnce(e, layout)
      return refused(options.expect, current)
    }
  }

  async delete(
    c: AnyCollection,
    key: AnyRow,
    options: DeleteOptions
  ): Promise<DeleteResult<AnyRow>> {
    const layout = this.layoutOf(c)
    const x = new Expression()

    try {
      await this.client.send(
        new DeleteItemCommand({
          TableName: layout.table,
          Key: toKey(layout, key),
          ConditionExpression:
            options.expect === 'any'
              ? undefined
              : this.versionIs(layout, x, options.expect.version),
          ExpressionAttributeNames: x.names,
          ExpressionAttributeValues: x.values,
          ReturnValuesOnConditionCheckFailure: 'ALL_OLD',
        }),
        { abortSignal: options.signal }
      )
      return { ok: true }
    } catch (e) {
      const current = await this.blockingRow(e, c, key, options.signal)
      assertSentOnce(e, layout)
      return refused(options.expect, current)
    }
  }

  async list(c: AnyCollection, query: ListQuery): Promise<Page<AnyRow>> {
    const layout = this.layoutOf(c)
    const x = new Expression()

    // `where` holds the leading columns of the key or index, none skipped.
    let keyCondition = ''
    for (const column of lookupColumns(layout, query.index)) {
      const value = query.where[column.prop]
      if (value === undefined) break
      const equals = `${x.name(column.name)} = ${x.value(encodeValue(column.def, value))}`
      keyCondition = keyCondition ? `${keyCondition} AND ${equals}` : equals
    }

    const result = await this.client.send(
      new QueryCommand({
        TableName: layout.table,
        IndexName: query.index,
        KeyConditionExpression: keyCondition,
        FilterExpression: this.notExpired(layout, x),
        ExpressionAttributeNames: x.names,
        ExpressionAttributeValues: x.values,
        Limit: query.limit,
        ExclusiveStartKey: decodeCursor(query.cursor),
        ScanIndexForward: query.order === 'asc',
        // An index can only be read eventually consistent.
        ConsistentRead: query.index === undefined && query.consistent !== false,
      }),
      { abortSignal: query.signal }
    )
    return this.toPage(layout, result.Items, result.LastEvaluatedKey)
  }

  async scan(c: AnyCollection, query: ScanQuery): Promise<Page<AnyRow>> {
    const layout = this.layoutOf(c)
    const x = new Expression()
    lookupColumns(layout, query.index)

    const result = await this.client.send(
      new ScanCommand({
        TableName: layout.table,
        IndexName: query.index,
        FilterExpression: this.notExpired(layout, x),
        ExpressionAttributeNames: x.names,
        ExpressionAttributeValues: x.values,
        Limit: query.limit,
        ExclusiveStartKey: decodeCursor(query.cursor),
      }),
      { abortSignal: query.signal }
    )
    return this.toPage(layout, result.Items, result.LastEvaluatedKey)
  }

  /** The layout of a collection under its attribute names, resolved once. */
  private layoutOf(c: AnyCollection): Layout {
    let layout = this.layouts.get(c)
    if (!layout) {
      layout = resolveLayout(c)
      this.layouts.set(c, layout)
    }
    return layout
  }

  /**
   * Writes a whole new item where there is none. An expired one still there counts as none,
   * and nothing of it is kept: not the attributes the collection does not declare either.
   */
  private async create(
    layout: Layout,
    row: AnyRow,
    version: Version,
    signal: AbortSignal | undefined
  ): Promise<void> {
    const x = new Expression()
    let condition = `attribute_not_exists(${x.name(layout.key[0].name)})`
    if (layout.ttl) {
      condition += ` OR ${x.name(layout.ttl.name)} <= ${x.value(toNumber(this.nowSeconds()))}`
    }

    const item: Item = { [layout.version]: { S: version } }
    for (const column of layout.columns) {
      const value = row[column.prop]
      if (value !== undefined) {
        item[column.name] = encodeValue(column.def, value, column.isTtl)
      }
    }

    await this.client.send(
      new PutItemCommand({
        TableName: layout.table,
        Item: item,
        ConditionExpression: condition,
        ExpressionAttributeNames: x.names,
        ExpressionAttributeValues: x.values,
        ReturnValuesOnConditionCheckFailure: 'ALL_OLD',
      }),
      { abortSignal: signal }
    )
  }

  /**
   * Sets the declared columns and the version, leaving attributes the collection does not
   * know as they are. With `expected` the item must exist under that version; without, a
   * missing item is created.
   */
  private async replace(
    layout: Layout,
    row: AnyRow,
    version: Version,
    expected: Version | undefined,
    signal: AbortSignal | undefined
  ): Promise<void> {
    const x = new Expression()
    let sets = `${x.name(layout.version)} = ${x.value({ S: version })}`
    let removes = ''
    for (const column of layout.values) {
      const value = row[column.prop]
      if (value === undefined) {
        removes += `${removes ? ', ' : ' REMOVE '}${x.name(column.name)}`
      } else {
        const encoded = encodeValue(column.def, value, column.isTtl)
        sets += `, ${x.name(column.name)} = ${x.value(encoded)}`
      }
    }

    await this.client.send(
      new UpdateItemCommand({
        TableName: layout.table,
        Key: toKey(layout, row),
        UpdateExpression: `SET ${sets}${removes}`,
        ConditionExpression:
          expected === undefined ? undefined : this.versionIs(layout, x, expected),
        ExpressionAttributeNames: x.names,
        ExpressionAttributeValues: x.values,
        ReturnValuesOnConditionCheckFailure: 'ALL_OLD',
      }),
      { abortSignal: signal }
    )
  }

  /**
   * The row that made a conditional write fail, from the error of that write. DynamoDB
   * returns the item with the refusal; when there was none to return, or the store does
   * not return it, one consistent read finds out. Any other error is thrown on.
   */
  private async blockingRow(
    error: unknown,
    c: AnyCollection,
    key: AnyRow,
    signal: AbortSignal | undefined
  ): Promise<Stored<AnyRow> | undefined> {
    if (!(error instanceof ConditionalCheckFailedException)) {
      throw error
    }
    if (error.Item) {
      return this.toStored(this.layoutOf(c), error.Item, this.nowSeconds())
    }
    return this.get(c, key, { consistent: true, signal })
  }

  /** Condition: the item exists under `version` and is not past its expiry. */
  private versionIs(layout: Layout, x: Expression, version: Version): string {
    // An item written outside the metastore has no token yet: it reads as the empty one.
    const matches =
      version === ''
        ? `attribute_exists(${x.name(layout.key[0].name)}) AND attribute_not_exists(${x.name(layout.version)})`
        : `${x.name(layout.version)} = ${x.value({ S: version })}`
    const alive = this.notExpired(layout, x)
    return alive ? `${matches} AND (${alive})` : matches
  }

  /** Condition: the item is not past its expiry. Undefined for a collection without one. */
  private notExpired(layout: Layout, x: Expression): string | undefined {
    if (!layout.ttl) {
      return undefined
    }
    const ttl = x.name(layout.ttl.name)
    return `attribute_not_exists(${ttl}) OR ${ttl} > ${x.value(toNumber(this.nowSeconds()))}`
  }

  /** The adapter's clock in whole seconds, the unit of the expiry attribute. */
  private nowSeconds(): number {
    return Math.floor(this.now() / 1000)
  }

  /** The row of an item. Undefined when the item is past its expiry. */
  private toStored(layout: Layout, item: Item, nowSeconds: number): Stored<AnyRow> | undefined {
    if (layout.ttl) {
      const expiry = item[layout.ttl.name]?.N
      if (expiry !== undefined && Number(expiry) <= nowSeconds) {
        return undefined
      }
    }

    const row: AnyRow = {}
    for (const column of layout.columns) {
      const value = decodeValue(column.def, item[column.name], column.isTtl)
      if (value !== undefined) {
        row[column.prop] = value
      }
    }
    // An item written outside the metastore has no token yet: it reads as the empty one.
    return { row, version: (item[layout.version]?.S ?? '') as Version }
  }

  /**
   * The page of a query or scan: the rows of its items, without those past their expiry,
   * and a cursor when DynamoDB says more may follow.
   */
  private toPage(
    layout: Layout,
    items: Item[] | undefined,
    lastKey: Item | undefined
  ): Page<AnyRow> {
    const rows: Stored<AnyRow>[] = []
    if (items) {
      const nowSeconds = this.nowSeconds()
      for (const item of items) {
        const stored = this.toStored(layout, item, nowSeconds)
        if (stored) {
          rows.push(stored)
        }
      }
    }
    return { rows, cursor: lastKey && encodeCursor(lastKey) }
  }
}

/**
 * Throws when a refused write went out more than once. An earlier attempt may then have
 * been applied and the row changed again before the attempt that was refused, so the
 * refusal does not say that this write changed nothing.
 */
function assertSentOnce(refusal: unknown, layout: Layout): void {
  if (((refusal as ConditionalCheckFailedException).$metadata?.attempts ?? 1) > 1) {
    throw new WriteOutcomeUnknownError(layout.table)
  }
}

/** The key of a row as attributes. */
function toKey(layout: Layout, row: AnyRow): Item {
  const key: Item = {}
  for (const column of layout.key) {
    key[column.name] = encodeValue(column.def, row[column.prop])
  }
  return key
}

function toNumber(value: number): AttributeValue {
  return { N: String(value) }
}

/** A cursor: the key DynamoDB reads on from. */
function encodeCursor(key: Item): string {
  return Buffer.from(JSON.stringify(key)).toString('base64url')
}

/**
 * The key a cursor holds. Throws for one that is not a set of key attributes, before the
 * client would fail on it with an error of its own.
 */
function decodeCursor(cursor: string | undefined): Item | undefined {
  if (cursor === undefined) {
    return undefined
  }
  try {
    const key = JSON.parse(Buffer.from(cursor, 'base64url').toString())
    if (typeof key === 'object' && key !== null && !Array.isArray(key)) {
      const attributes = Object.values(key)
      if (attributes.length > 0 && attributes.every(isKeyAttribute)) {
        return key as Item
      }
    }
  } catch {
    // Reported below.
  }
  throw new MetastoreValidationError('cursor is not one a list or scan returned')
}

/** Whether `value` is an attribute a key can hold: one string or one number. */
function isKeyAttribute(value: unknown): boolean {
  if (typeof value !== 'object' || value === null) {
    return false
  }
  const types = Object.keys(value)
  const [type] = types
  return (
    types.length === 1 &&
    (type === 'S' || type === 'N') &&
    typeof (value as Record<string, unknown>)[type] === 'string'
  )
}
