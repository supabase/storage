import { randomUUID } from 'node:crypto'
import {
  type AttributeDefinition,
  ConditionalCheckFailedException,
  CreateTableCommand,
  DeleteItemCommand,
  DescribeTableCommand,
  DescribeTimeToLiveCommand,
  type DynamoDBClient,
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
import type { AnyCollection, SchemaDrift, SchemaManager } from '../../client'
import { resolveColumns } from '../../client'
import {
  type DynamoKeySchema,
  type DynamoMigration,
  type DynamoMigrationStep,
  dynamoKeySchema,
  loadDynamoMigrations,
} from './migrations'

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
  /** How long to wait for another instance to finish migrating. */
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

  constructor(
    private readonly client: DynamoDBClient,
    private readonly options: DynamoMigrationOptions = {}
  ) {
    this.migrationsTable = options.migrationsTable ?? DEFAULT_MIGRATIONS_TABLE
    this.lockTtlMs = options.lockTtlMs ?? 30_000
    this.lockWaitMs = options.lockWaitMs ?? 120_000
    this.activeWaitMs = options.activeWaitMs ?? 600_000
  }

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
    const renewal = setInterval(
      () => void this.renewLock(owner).catch(() => {}),
      Math.max(1, Math.floor(this.lockTtlMs / 3))
    )
    renewal.unref?.()

    try {
      const applied = await this.applied()
      for (const migration of migrations) {
        const hash = applied.get(migration.id)
        if (hash === undefined) continue
        if (hash !== migration.hash) {
          throw new Error(
            `metastore: migration "${migration.id}-${migration.name}" changed after it was applied`
          )
        }
      }

      // An applied migration without a file is left alone: older code runs next to newer
      // code during a deploy and after a rollback.
      for (const migration of migrations) {
        if (applied.has(migration.id)) continue
        for (const step of migration.steps) {
          await this.apply(step)
        }
        await this.record(migration)
      }
    } finally {
      clearInterval(renewal)
      await this.unlock(owner).catch(() => {})
    }
  }

  async verify(collections: readonly AnyCollection[]): Promise<SchemaDrift[]> {
    const drift: SchemaDrift[] = []

    for (const c of collections) {
      const report = (kind: SchemaDrift['kind'], message: string) =>
        drift.push({ table: c.table, kind, message })

      const table = await this.describe(c.table)
      if (!table) {
        report('missing-table', 'table does not exist')
        continue
      }

      if (!sameKey(table, table.KeySchema, dynamoKeySchema(c, c.key))) {
        report('key-mismatch', `table key is not (${(c.key as string[]).join(', ')})`)
      }

      for (const [name, columns] of Object.entries(c.indexes as Record<string, string[]>)) {
        const index = table.GlobalSecondaryIndexes?.find((gsi) => gsi.IndexName === name)
        if (!index) {
          report('missing-index', `index "${name}" does not exist`)
        } else if (!sameKey(table, index.KeySchema, dynamoKeySchema(c, columns))) {
          report('missing-index', `index "${name}" is not on (${columns.join(', ')})`)
        } else if (index.IndexStatus !== undefined && index.IndexStatus !== 'ACTIVE') {
          report('index-not-ready', `index "${name}" is ${index.IndexStatus}`)
        }
      }

      if (c.ttl !== undefined) {
        const attribute = resolveColumns(c).find((column) => column.isTtl)?.name
        const ttl = await this.client.send(new DescribeTimeToLiveCommand({ TableName: c.table }))
        const status = ttl.TimeToLiveDescription?.TimeToLiveStatus
        const enabled = status === 'ENABLED' || status === 'ENABLING'
        if (!enabled || ttl.TimeToLiveDescription?.AttributeName !== attribute) {
          report('ttl', `expiry is not enabled on "${attribute}"`)
        }
      }
    }

    return drift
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

  private tableName(name: string): string {
    return this.options.tables?.[name] ?? name
  }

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

  private async ensureIndex(table: string, index: string, key: DynamoKeySchema): Promise<void> {
    const description = await this.describe(table)
    if (!description) {
      throw new Error(`metastore: table "${table}" does not exist, cannot add index "${index}"`)
    }

    const existing = description.GlobalSecondaryIndexes?.find((gsi) => gsi.IndexName === index)
    if (existing) {
      if (!sameKey(description, existing.KeySchema, key)) {
        throw new Error(`metastore: index "${index}" of "${table}" exists with another key`)
      }
    } else {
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
    }

    await this.waitFor(`index "${index}" of "${table}" to become active`, async () => {
      const current = await this.describe(table)
      const gsi = current?.GlobalSecondaryIndexes?.find(
        (candidate) => candidate.IndexName === index
      )
      return gsi !== undefined && (gsi.IndexStatus === undefined || gsi.IndexStatus === 'ACTIVE')
    })
  }

  private async dropIndex(table: string, index: string): Promise<void> {
    const has = async () => {
      const description = await this.describe(table)
      return description?.GlobalSecondaryIndexes?.some((gsi) => gsi.IndexName === index) ?? false
    }
    if (!(await has())) {
      return
    }

    await this.client.send(
      new UpdateTableCommand({
        TableName: table,
        GlobalSecondaryIndexUpdates: [{ Delete: { IndexName: index } }],
      })
    )
    await this.waitFor(`index "${index}" of "${table}" to be removed`, async () => !(await has()))
  }

  private async ensureTtl(table: string, attribute: string): Promise<void> {
    const current = await this.client.send(new DescribeTimeToLiveCommand({ TableName: table }))
    const status = current.TimeToLiveDescription?.TimeToLiveStatus
    if (status === 'ENABLED' || status === 'ENABLING') {
      if (current.TimeToLiveDescription?.AttributeName !== attribute) {
        throw new Error(
          `metastore: expiry of "${table}" is on "${current.TimeToLiveDescription?.AttributeName}", not "${attribute}"`
        )
      }
      return
    }

    await this.client.send(
      new UpdateTimeToLiveCommand({
        TableName: table,
        TimeToLiveSpecification: { AttributeName: attribute, Enabled: true },
      })
    )
  }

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

  private async lock(owner: string): Promise<void> {
    const deadline = Date.now() + this.lockWaitMs
    for (;;) {
      try {
        await this.client.send(
          new PutItemCommand({
            TableName: this.migrationsTable,
            Item: {
              id: { S: LOCK_ID },
              owner: { S: owner },
              expiresAt: { N: String(Date.now() + this.lockTtlMs) },
            },
            ConditionExpression: 'attribute_not_exists(#id) OR #expiresAt < :now',
            ExpressionAttributeNames: { '#id': 'id', '#expiresAt': 'expiresAt' },
            ExpressionAttributeValues: { ':now': { N: String(Date.now()) } },
          })
        )
        return
      } catch (e) {
        if (!(e instanceof ConditionalCheckFailedException)) {
          throw e
        }
      }

      if (Date.now() >= deadline) {
        throw new Error('metastore: timed out waiting for the migration lock')
      }
      await sleep(POLL_MS)
    }
  }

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

  private async unlock(owner: string): Promise<void> {
    try {
      await this.client.send(
        new DeleteItemCommand({
          TableName: this.migrationsTable,
          Key: { id: { S: LOCK_ID } },
          ConditionExpression: '#owner = :owner',
          ExpressionAttributeNames: { '#owner': 'owner' },
          ExpressionAttributeValues: { ':owner': { S: owner } },
        })
      )
    } catch (e) {
      if (!(e instanceof ConditionalCheckFailedException)) {
        throw e
      }
    }
  }

  /** Hash by id of every recorded migration. */
  private async applied(): Promise<Map<string, string>> {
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

  private async record(migration: DynamoMigration): Promise<void> {
    try {
      await this.client.send(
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
    } catch (e) {
      if (!(e instanceof ConditionalCheckFailedException)) {
        throw e
      }
    }
  }
}

function keyElements(key: DynamoKeySchema): KeySchemaElement[] {
  const elements: KeySchemaElement[] = [{ AttributeName: key.partition.name, KeyType: 'HASH' }]
  if (key.sort) {
    elements.push({ AttributeName: key.sort.name, KeyType: 'RANGE' })
  }
  return elements
}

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
