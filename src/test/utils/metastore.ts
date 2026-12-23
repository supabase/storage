import { randomBytes } from 'node:crypto'
import { DeleteTableCommand, DynamoDBClient } from '@aws-sdk/client-dynamodb'
import type { AnyCollection, MetastoreAdapter } from '@internal/metastore'
import type { ConformanceTarget } from '@internal/metastore/adapters/conformance'
import {
  DynamoSchemaManager,
  dynamodb,
  dynamoStepsFor,
} from '@internal/metastore/adapters/dynamodb'
import { pgQueryable, postgres, postgresDdl } from '@internal/metastore/adapters/postgres'
import { Pool } from 'pg'

/** DynamoDB Local from .docker/docker-compose-infra.yml (service "dynamodb"). */
export const dynamoTestEndpoint = process.env.TUS_LOCK_DYNAMODB_ENDPOINT || 'http://127.0.0.1:8100'

export function dynamoTestClient(): DynamoDBClient {
  return new DynamoDBClient({
    region: 'us-east-1',
    endpoint: dynamoTestEndpoint,
    credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
  })
}

const ITEM_WRITES = new Set(['PutItemCommand', 'UpdateItemCommand', 'DeleteItemCommand'])

/**
 * A client that can lose the answer of an item write. The store applies the write, `then`
 * runs, and the SDK is told that the request timed out, so it sends the write again.
 */
export function dynamoTestClientLosingAnswers() {
  const client = dynamoTestClient()
  let pending: (() => unknown) | undefined

  client.middlewareStack.add(
    (next, context) => async (args) => {
      const result = await next(args)
      if (pending && ITEM_WRITES.has(context.commandName ?? '')) {
        const then = pending
        pending = undefined
        await then()
        throw Object.assign(new Error('answer lost'), { name: 'TimeoutError' })
      }
      return result
    },
    { step: 'deserialize', name: 'loseAnswer' }
  )

  return {
    client,
    /** Loses the answer of the next item write, once `then` has run. */
    loseNextAnswer(then: () => unknown = () => {}) {
      pending = then
    },
  }
}

/** Any Postgres the tests can create a schema in: the multitenant database when there is one. */
export function postgresTestUrl(): string {
  const url = process.env.DATABASE_MULTITENANT_URL || process.env.DATABASE_URL
  if (!url) {
    throw new Error('metastore tests need DATABASE_MULTITENANT_URL or DATABASE_URL')
  }
  return url
}

/**
 * One backend the metastore tests run on: an adapter factory plus the table work its
 * migrations would do. Tables live under names of their own (DynamoDB) or in a schema of
 * their own (Postgres), and `destroy` removes whatever is left.
 */
export interface MetastoreTestBackend extends ConformanceTarget {
  create(): MetastoreAdapter
  destroy(): Promise<void>
}

export function dynamoTestBackend(): MetastoreTestBackend {
  const client = dynamoTestClient()
  const schema = new DynamoSchemaManager(client, { activeWaitMs: 20_000 })
  const created = new Set<string>()

  const teardown = async (collections: AnyCollection[]) => {
    for (const table of new Set(collections.map((c) => c.table))) {
      await client.send(new DeleteTableCommand({ TableName: table })).catch(() => {})
      created.delete(table)
    }
  }

  return {
    name: 'dynamodb',
    create: () => dynamodb({ client, destroyClientOnClose: false }),
    setup: async (collections) => {
      for (const c of collections) {
        created.add(c.table)
        for (const step of dynamoStepsFor(c)) {
          await schema.apply(step)
        }
      }
    },
    teardown,
    destroy: async () => {
      for (const table of created) {
        await client.send(new DeleteTableCommand({ TableName: table })).catch(() => {})
      }
      client.destroy()
    },
  }
}

export function postgresTestBackend(): MetastoreTestBackend {
  const schemaName = `metastore_test_${randomBytes(4).toString('hex')}`
  let pool: Pool | undefined
  let schemaCreated: Promise<unknown> | undefined

  const db = () => {
    pool ??= new Pool({ connectionString: postgresTestUrl(), max: 10 })
    return pool
  }
  const ensureSchema = () => {
    schemaCreated ??= db().query(`CREATE SCHEMA IF NOT EXISTS "${schemaName}"`)
    return schemaCreated
  }

  return {
    name: 'postgres',
    // An index shows a write as soon as it is made: nothing to wait for.
    indexLagMs: 0,
    create: () => postgres({ db: pgQueryable(db()), schema: schemaName }),
    setup: async (collections) => {
      await ensureSchema()
      for (const c of collections) {
        for (const statement of postgresDdl(c, { schema: schemaName })) {
          await db().query(statement)
        }
      }
    },
    teardown: async (collections) => {
      for (const table of new Set(collections.map((c) => c.table))) {
        await db().query(`DROP TABLE IF EXISTS "${schemaName}"."${table}"`)
      }
    },
    destroy: async () => {
      if (pool) {
        await pool.query(`DROP SCHEMA IF EXISTS "${schemaName}" CASCADE`)
        await pool.end()
        pool = undefined
      }
    },
  }
}
