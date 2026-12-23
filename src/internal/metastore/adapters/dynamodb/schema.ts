import { randomUUID } from 'node:crypto'
import {
  type AttributeDefinition,
  ConditionalCheckFailedException,
  CreateTableCommand,
  DeleteItemCommand,
  DescribeTableCommand,
  DescribeTimeToLiveCommand,
  type DynamoDBClient,
  type GlobalSecondaryIndexDescription,
  type KeySchemaElement,
  PutItemCommand,
  ResourceInUseException,
  ResourceNotFoundException,
  ScanCommand,
  type TableDescription,
  UpdateItemCommand,
  UpdateTableCommand,
  UpdateTimeToLiveCommand,
  waitUntilTableExists,
} from '@aws-sdk/client-dynamodb'
import type { AnyCollection, Layout, SchemaDrift, SchemaManager } from '../../client'
import { resolveLayout } from '../../client'
import {
  type DynamoKeySchema,
  type DynamoMigration,
  type DynamoMigrationStep,
  dynamoKeySchema,
  loadDynamoMigrations,
} from './migrations'

/** Where the migrations of a DynamoDB metastore come from and how patiently they are applied. */
export interface DynamoMigrationOptions {
  /** Directory of the migration files. Unset and no `migrations`: `migrate()` does nothing. */
  directory?: string
  /** Migrations given directly, in place of a directory. */
  migrations?: DynamoMigration[]
  /** Table that records the applied migrations and holds the lock. */
  migrationsTable?: string
  /** Real table name per name used in the migration files, for deployments that rename one. */
  tables?: Record<string, string>
  /** How long the migration lock outlives its last renewal. */
  lockTtlMs?: number
  /**
   * How long to wait for another instance to finish migrating. Default: long enough for
   * that instance to wait `activeWaitMs` for a table or index.
   */
  lockWaitMs?: number
  /** How long to wait for a table or index to become active. */
  activeWaitMs?: number
}

export const DEFAULT_MIGRATIONS_TABLE = 'metastore_migrations'

const LOCK_ID = 'lock'
const POLL_MS = 250

/**
 * Schema work on DynamoDB: applies the migration files and compares collections with the
 * live tables.
 *
 * Applied files are recorded in a small table, one item each, next to one lock item. A run
 * takes the lock, reads what was applied, applies what is pending in order and records each
 * file once all its steps are in place. A file whose steps changed after it was applied is
 * an error.
 */
export class DynamoSchemaManager implements SchemaManager {
  private readonly migrationsTable: string
  private readonly lockTtlMs: number
  private readonly lockWaitMs: number
  private readonly activeWaitMs: number

  /**
   * `expiryAttributes` names, per table, the attribute DynamoDB must delete rows on when
   * the collection of that table declares no `ttl`: `verify()` checks it the same way.
   */
  constructor(
    private readonly client: DynamoDBClient,
    private readonly options: DynamoMigrationOptions = {},
    private readonly expiryAttributes: Readonly<Record<string, string>> = {}
  ) {
    this.migrationsTable = options.migrationsTable ?? DEFAULT_MIGRATIONS_TABLE
    this.lockTtlMs = options.lockTtlMs ?? 30_000
    this.activeWaitMs = options.activeWaitMs ?? 600_000
    this.lockWaitMs = options.lockWaitMs ?? this.activeWaitMs + 2 * this.lockTtlMs
  }

  /**
   * Applies the migrations that are not recorded yet, under a lock that keeps instances
   * starting together from doing it twice. Does nothing when there are no migrations.
   */
  async migrate(): Promise<void> {
    const migrations =
      this.options.migrations ??
      (this.options.directory ? await loadDynamoMigrations(this.options.directory) : [])
    if (migrations.length === 0) {
      return
    }

    await this.ensureTable(this.migrationsTable, { partition: { name: 'id', type: 'S' } })

    const owner = randomUUID()
    await this.lock(owner)
    // A renewal that fails is not acted on. Should the lock lapse and a second instance
    // start, both apply the same steps: each step leaves a change that is already in
    // place alone, and a file is recorded once.
    const renewal = setInterval(
      () => void this.renewLock(owner).catch(() => {}),
      Math.max(1, Math.floor(this.lockTtlMs / 3))
    )
    renewal.unref?.()

    try {
      await this.applyPending(migrations)
    } finally {
      clearInterval(renewal)
      await this.unlock(owner).catch(() => {})
    }
  }

  /** Applies, in order, the migrations that are not recorded yet. Called under the lock. */
  private async applyPending(migrations: DynamoMigration[]): Promise<void> {
    const applied = await this.appliedHashes()
    const pending: DynamoMigration[] = []
    for (const migration of migrations) {
      const hash = applied.get(migration.id)
      if (hash === undefined) {
        pending.push(migration)
      } else if (hash !== migration.hash) {
        throw new Error(
          `metastore: migration "${migration.id}-${migration.name}" changed after it was applied`
        )
      }
    }

    // An applied migration without a file is left alone: older code runs next to newer
    // code during a deploy and after a rollback.
    for (const migration of pending) {
      for (const step of migration.steps) {
        await this.apply(step)
      }
      await this.record(migration)
    }
  }

  /**
   * What the live tables lack next to the collections: the table, its key, an index, or
   * expiry on the right attribute. DynamoDB has no column types to compare.
   */
  async verify(collections: readonly AnyCollection[]): Promise<SchemaDrift[]> {
    const drift: SchemaDrift[] = []
    for (const c of collections) {
      await this.verifyCollection(c, drift)
    }
    return drift
  }

  /** Adds to `drift` what the table of one collection lacks. */
  private async verifyCollection(c: AnyCollection, drift: SchemaDrift[]): Promise<void> {
    const layout = resolveLayout(c)
    const report = (kind: SchemaDrift['kind'], message: string) => {
      drift.push({ table: layout.table, kind, message })
    }

    const table = await this.describe(layout.table)
    if (!table) {
      return report('missing-table', 'table does not exist')
    }
    if (!sameKey(table, table.KeySchema, dynamoKeySchema(layout.key))) {
      report('key-mismatch', `table key is not (${props(layout.key)})`)
    }

    for (const [name, columns] of layout.indexes) {
      const index = findIndex(table, name)
      if (!index) {
        report('missing-index', `index "${name}" does not exist`)
      } else if (!sameKey(table, index.KeySchema, dynamoKeySchema(columns))) {
        report('missing-index', `index "${name}" is not on (${props(columns)})`)
      } else if (!projectsEverything(index)) {
        report('missing-index', `index "${name}" does not project every attribute`)
      } else if (!isActive(index)) {
        report('index-not-ready', `index "${name}" is ${index.IndexStatus}`)
      }
    }

    const expiry = layout.ttl?.name ?? this.expiryAttributes[layout.table]
    if (expiry === undefined) {
      return
    }
    // The collection's own expiry column is stored in seconds. A plain column is stored
    // as its type says, and DynamoDB reads whatever is there as epoch seconds.
    if (!layout.ttl && !isIntegerColumn(layout, expiry)) {
      report('ttl', `expiry attribute "${expiry}" is not an integer column of epoch seconds`)
    }
    if ((await this.expiryAttribute(layout.table)) !== expiry) {
      report('ttl', `expiry is not enabled on "${expiry}"`)
    }
  }

  /** @internal Applies one step. Exposed for the tests of the steps themselves. */
  async apply(step: DynamoMigrationStep): Promise<void> {
    if ('createTable' in step) {
      const { table, key, indexes } = step.createTable
      await this.ensureTable(this.tableName(table), key, indexes)
    } else if ('createIndex' in step) {
      const { table, index, key } = step.createIndex
      await this.ensureIndex(this.tableName(table), index, key)
    } else if ('dropIndex' in step) {
      await this.dropIndex(this.tableName(step.dropIndex.table), step.dropIndex.index)
    } else {
      await this.ensureTtl(this.tableName(step.setTtl.table), step.setTtl.attribute)
    }
  }

  /** The real name of a table that a migration file names. */
  private tableName(name: string): string {
    return this.options.tables?.[name] ?? name
  }

  /** The description of a table. Undefined when it does not exist. */
  private async describe(table: string): Promise<TableDescription | undefined> {
    try {
      const result = await this.client.send(new DescribeTableCommand({ TableName: table }))
      return result.Table
    } catch (e) {
      if (e instanceof ResourceNotFoundException) {
        return undefined
      }
      throw e
    }
  }

  /**
   * Creates the table with its indexes, billed per request, and waits until it is active.
   * A table that is already there must have the same key, and gets the indexes it lacks.
   */
  private async ensureTable(
    table: string,
    key: DynamoKeySchema,
    indexes: Record<string, DynamoKeySchema> = {}
  ): Promise<void> {
    const existing = await this.describe(table)
    if (existing) {
      if (!sameKey(existing, existing.KeySchema, key)) {
        throw new Error(`metastore: table "${table}" exists with another key`)
      }
    } else {
      try {
        await this.client.send(
          new CreateTableCommand({
            TableName: table,
            AttributeDefinitions: attributeDefinitions(table, [key, ...Object.values(indexes)]),
            KeySchema: keyElements(key),
            BillingMode: 'PAY_PER_REQUEST',
            GlobalSecondaryIndexes:
              Object.keys(indexes).length > 0
                ? Object.entries(indexes).map(([name, indexKey]) => ({
                    IndexName: name,
                    KeySchema: keyElements(indexKey),
                    Projection: { ProjectionType: 'ALL' as const },
                  }))
                : undefined,
          })
        )
      } catch (e) {
        // Another instance created it in the meantime.
        if (!(e instanceof ResourceInUseException)) {
          throw e
        }
      }
    }

    await waitUntilTableExists(
      { client: this.client, maxWaitTime: this.activeWaitMs / 1000, minDelay: 0.25, maxDelay: 2 },
      { TableName: table }
    )

    // A table that was already there may lack some of the indexes named with it.
    for (const [name, indexKey] of Object.entries(indexes)) {
      await this.ensureIndex(table, name, indexKey)
    }
  }

  /**
   * Adds a global secondary index that projects every attribute, and waits until it is
   * active. An index of that name that is already there must have the same key and
   * project every attribute too: a read through it returns whole rows.
   */
  private async ensureIndex(table: string, index: string, key: DynamoKeySchema): Promise<void> {
    const description = await this.describe(table)
    if (!description) {
      throw new Error(`metastore: table "${table}" does not exist, cannot add index "${index}"`)
    }

    const existing = findIndex(description, index)
    if (existing) {
      if (!sameKey(description, existing.KeySchema, key)) {
        throw new Error(`metastore: index "${index}" of "${table}" exists with another key`)
      }
      if (!projectsEverything(existing)) {
        throw new Error(
          `metastore: index "${index}" of "${table}" exists and does not project every attribute`
        )
      }
    } else {
      try {
        await this.client.send(
          new UpdateTableCommand({
            TableName: table,
            AttributeDefinitions: attributeDefinitions(table, [key]),
            GlobalSecondaryIndexUpdates: [
              {
                Create: {
                  IndexName: index,
                  KeySchema: keyElements(key),
                  Projection: { ProjectionType: 'ALL' },
                },
              },
            ],
          })
        )
      } catch (e) {
        // Another instance, or an earlier attempt of this request, started the same create.
        if (!findIndex(await this.describe(table), index)) {
          throw e
        }
      }
    }

    await this.waitFor(`index "${index}" of "${table}" to become active`, async () => {
      const created = findIndex(await this.describe(table), index)
      return created !== undefined && isActive(created)
    })
  }

  /** Removes an index and waits until it is gone. Does nothing when there is none. */
  private async dropIndex(table: string, index: string): Promise<void> {
    const exists = async () => findIndex(await this.describe(table), index) !== undefined
    if (!(await exists())) {
      return
    }

    try {
      await this.client.send(
        new UpdateTableCommand({
          TableName: table,
          GlobalSecondaryIndexUpdates: [{ Delete: { IndexName: index } }],
        })
      )
    } catch (e) {
      // Already being removed by another instance or an earlier attempt of this request.
      const remaining = findIndex(await this.describe(table), index)
      if (remaining && remaining.IndexStatus !== 'DELETING') {
        throw e
      }
    }
    await this.waitFor(
      `index "${index}" of "${table}" to be removed`,
      async () => !(await exists())
    )
  }

  /** Turns expiry on for `attribute`. Throws when it is already on for another attribute. */
  private async ensureTtl(table: string, attribute: string): Promise<void> {
    const enabledOn = await this.expiryAttribute(table)
    if (enabledOn === attribute) {
      return
    }
    if (enabledOn !== undefined) {
      throw new Error(`metastore: expiry of "${table}" is on "${enabledOn}", not "${attribute}"`)
    }

    try {
      await this.client.send(
        new UpdateTimeToLiveCommand({
          TableName: table,
          TimeToLiveSpecification: { AttributeName: attribute, Enabled: true },
        })
      )
    } catch (e) {
      // DynamoDB refuses to enable what is already enabled: a retried request whose first
      // attempt was applied, or another instance, got there first.
      if ((await this.expiryAttribute(table)) !== attribute) {
        throw e
      }
    }
  }

  /** The attribute expiry is enabled on, or being enabled on. Undefined when it is off. */
  private async expiryAttribute(table: string): Promise<string | undefined> {
    const result = await this.client.send(new DescribeTimeToLiveCommand({ TableName: table }))
    const status = result.TimeToLiveDescription?.TimeToLiveStatus
    return status === 'ENABLED' || status === 'ENABLING'
      ? result.TimeToLiveDescription?.AttributeName
      : undefined
  }

  /** Polls `done` until it is true. Throws after `activeWaitMs`, naming `what` it waited for. */
  private async waitFor(what: string, done: () => Promise<boolean>): Promise<void> {
    const deadline = Date.now() + this.activeWaitMs
    for (;;) {
      if (await done()) return
      if (Date.now() >= deadline) {
        throw new Error(`metastore: timed out waiting for ${what}`)
      }
      await sleep(POLL_MS)
    }
  }

  /** Takes the migration lock, waiting for another instance to finish or its lock to lapse. */
  private async lock(owner: string): Promise<void> {
    const deadline = Date.now() + this.lockWaitMs
    for (;;) {
      const taken = await conditionHeld(
        this.client.send(
          new PutItemCommand({
            TableName: this.migrationsTable,
            Item: {
              id: { S: LOCK_ID },
              owner: { S: owner },
              expiresAt: { N: String(Date.now() + this.lockTtlMs) },
            },
            // Our own lock counts as free: a retried request whose first attempt was
            // applied finds it there.
            ConditionExpression:
              'attribute_not_exists(#id) OR #expiresAt < :now OR #owner = :owner',
            ExpressionAttributeNames: { '#id': 'id', '#expiresAt': 'expiresAt', '#owner': 'owner' },
            ExpressionAttributeValues: {
              ':now': { N: String(Date.now()) },
              ':owner': { S: owner },
            },
          })
        )
      )
      if (taken) {
        return
      }
      if (Date.now() >= deadline) {
        throw new Error('metastore: timed out waiting for the migration lock')
      }
      await sleep(POLL_MS)
    }
  }

  /** Pushes the lock's expiry forward while `owner` still holds it. Rejects when it does not. */
  private async renewLock(owner: string): Promise<void> {
    await this.client.send(
      new UpdateItemCommand({
        TableName: this.migrationsTable,
        Key: { id: { S: LOCK_ID } },
        UpdateExpression: 'SET #expiresAt = :expiresAt',
        ConditionExpression: '#owner = :owner',
        ExpressionAttributeNames: { '#owner': 'owner', '#expiresAt': 'expiresAt' },
        ExpressionAttributeValues: {
          ':owner': { S: owner },
          ':expiresAt': { N: String(Date.now() + this.lockTtlMs) },
        },
      })
    )
  }

  /** Deletes the lock when `owner` still holds it. */
  private async unlock(owner: string): Promise<void> {
    await conditionHeld(
      this.client.send(
        new DeleteItemCommand({
          TableName: this.migrationsTable,
          Key: { id: { S: LOCK_ID } },
          ConditionExpression: '#owner = :owner',
          ExpressionAttributeNames: { '#owner': 'owner' },
          ExpressionAttributeValues: { ':owner': { S: owner } },
        })
      )
    )
  }

  /** Hash by id of every recorded migration. */
  private async appliedHashes(): Promise<Map<string, string>> {
    const applied = new Map<string, string>()
    let startKey: Record<string, { S: string }> | undefined

    do {
      const page = await this.client.send(
        new ScanCommand({
          TableName: this.migrationsTable,
          ConsistentRead: true,
          ExclusiveStartKey: startKey,
        })
      )
      for (const item of page.Items ?? []) {
        const id = item.id?.S
        if (id !== undefined && id !== LOCK_ID) {
          applied.set(id, item.hash?.S ?? '')
        }
      }
      startKey = page.LastEvaluatedKey as typeof startKey
    } while (startKey)

    return applied
  }

  /** Records a migration as applied. A record that is already there is left as it is. */
  private async record(migration: DynamoMigration): Promise<void> {
    await conditionHeld(
      this.client.send(
        new PutItemCommand({
          TableName: this.migrationsTable,
          Item: {
            id: { S: migration.id },
            name: { S: migration.name },
            hash: { S: migration.hash },
            executedAt: { S: new Date().toISOString() },
          },
          ConditionExpression: 'attribute_not_exists(#id)',
          ExpressionAttributeNames: { '#id': 'id' },
        })
      )
    )
  }
}

/** Awaits a conditional write. False when its condition did not hold; other errors are thrown. */
async function conditionHeld(write: Promise<unknown>): Promise<boolean> {
  try {
    await write
    return true
  } catch (e) {
    if (e instanceof ConditionalCheckFailedException) {
      return false
    }
    throw e
  }
}

/** The global secondary index of that name. Undefined when the table has none. */
function findIndex(
  table: TableDescription | undefined,
  name: string
): GlobalSecondaryIndexDescription | undefined {
  return table?.GlobalSecondaryIndexes?.find((index) => index.IndexName === name)
}

/** DynamoDB Local reports no status for an index: it is usable at once. */
function isActive(index: GlobalSecondaryIndexDescription): boolean {
  return index.IndexStatus === undefined || index.IndexStatus === 'ACTIVE'
}

/** Whether a read through the index returns every attribute of a row. */
function projectsEverything(index: GlobalSecondaryIndexDescription): boolean {
  return index.Projection?.ProjectionType === 'ALL'
}

/** Whether the collection stores the attribute `name` as a whole number. */
function isIntegerColumn(layout: Layout, name: string): boolean {
  return layout.columns.some((column) => column.name === name && column.def.kind === 'integer')
}

/** The property names of columns, for a drift message. */
function props(columns: readonly { prop: string }[]): string {
  return columns.map((column) => column.prop).join(', ')
}

/** A key as the `KeySchema` of a request. */
function keyElements(key: DynamoKeySchema): KeySchemaElement[] {
  const elements: KeySchemaElement[] = [{ AttributeName: key.partition.name, KeyType: 'HASH' }]
  if (key.sort) {
    elements.push({ AttributeName: key.sort.name, KeyType: 'RANGE' })
  }
  return elements
}

/**
 * The attributes that the given keys use, each named once. Throws when two keys give one
 * attribute different types.
 */
function attributeDefinitions(table: string, keys: DynamoKeySchema[]): AttributeDefinition[] {
  const types = new Map<string, 'S' | 'N'>()
  for (const key of keys) {
    for (const attribute of [key.partition, key.sort]) {
      if (!attribute) continue
      const known = types.get(attribute.name)
      if (known !== undefined && known !== attribute.type) {
        throw new Error(
          `metastore: attribute "${attribute.name}" of "${table}" is keyed as both ${known} and ${attribute.type}`
        )
      }
      types.set(attribute.name, attribute.type)
    }
  }
  return [...types].map(([name, type]) => ({ AttributeName: name, AttributeType: type }))
}

/**
 * Whether a live key (`actual`, of the table or of one of its indexes) has the attributes
 * of `expected`, by name and type, and no sort attribute that `expected` lacks.
 */
function sameKey(
  table: TableDescription,
  actual: KeySchemaElement[] | undefined,
  expected: DynamoKeySchema
): boolean {
  const typeOf = (name: string | undefined) =>
    table.AttributeDefinitions?.find((definition) => definition.AttributeName === name)
      ?.AttributeType
  const partition = actual?.find((element) => element.KeyType === 'HASH')
  const sort = actual?.find((element) => element.KeyType === 'RANGE')

  if (
    partition?.AttributeName !== expected.partition.name ||
    typeOf(partition.AttributeName) !== expected.partition.type
  ) {
    return false
  }
  if (!expected.sort) {
    return sort === undefined
  }
  return (
    sort?.AttributeName === expected.sort.name && typeOf(sort.AttributeName) === expected.sort.type
  )
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}
