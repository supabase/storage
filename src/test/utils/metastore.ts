import { randomBytes } from 'node:crypto'
import { DeleteTableCommand, DynamoDBClient } from '@aws-sdk/client-dynamodb'
import type {
  AnyCollection,
  AnyRow,
  DeleteOptions,
  DeleteResult,
  GetOptions,
  ListQuery,
  MetastoreAdapter,
  Page,
  PutOptions,
  PutResult,
  ScanQuery,
  SchemaManager,
  Stored,
} from '@internal/metastore'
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

export type LinkMode = 'ok' | 'down' | 'hang' | 'answer-lost' | 'writes-down'

/** `create` is a put that expects the row to be absent, `write` any other put. */
type CallName = 'get' | 'create' | 'write' | 'delete' | 'list' | 'scan'

/**
 * The network between one instance and the store, as an adapter around the real one.
 * `down` fails every call before it is sent, `hang` never answers, `answer-lost` applies
 * the call and then fails it, `writes-down` answers reads and fails every write before it
 * is sent.
 */
export class FaultyLink implements MetastoreAdapter {
  mode: LinkMode = 'ok'
  readonly calls: Partial<Record<CallName, number>> = {}
  readonly name: string
  readonly schema: SchemaManager

  constructor(private readonly inner: MetastoreAdapter) {
    this.name = inner.name
    this.schema = inner.schema
  }

  /** The wrapped adapter is shared between links and closed by its owner. */
  async close(): Promise<void> {}

  get(c: AnyCollection, key: AnyRow, options: GetOptions): Promise<Stored<AnyRow> | undefined> {
    return this.run('get', options.signal, () => this.inner.get(c, key, options))
  }

  put(c: AnyCollection, row: AnyRow, options: PutOptions): Promise<PutResult<AnyRow>> {
    const name = options.expect === 'absent' ? 'create' : 'write'
    return this.run(name, options.signal, () => this.inner.put(c, row, options))
  }

  delete(c: AnyCollection, key: AnyRow, options: DeleteOptions): Promise<DeleteResult<AnyRow>> {
    return this.run('delete', options.signal, () => this.inner.delete(c, key, options))
  }

  list(c: AnyCollection, query: ListQuery): Promise<Page<AnyRow>> {
    return this.run('list', query.signal, () => this.inner.list(c, query))
  }

  scan(c: AnyCollection, query: ScanQuery): Promise<Page<AnyRow>> {
    return this.run('scan', query.signal, async () => {
      if (!this.inner.scan) {
        throw new Error(`${this.inner.name} cannot scan`)
      }
      return this.inner.scan(c, query)
    })
  }

  private async run<T>(
    name: CallName,
    signal: AbortSignal | undefined,
    fn: () => Promise<T>
  ): Promise<T> {
    this.calls[name] = (this.calls[name] ?? 0) + 1
    const isRead = name === 'get' || name === 'list' || name === 'scan'

    if (this.mode === 'down' || (this.mode === 'writes-down' && !isRead)) {
      throw new Error(`${this.name} unreachable`)
    }
    if (this.mode === 'hang') {
      return new Promise<T>((_, reject) => {
        signal?.addEventListener('abort', () => reject(signal.reason), { once: true })
      })
    }

    const answerLost = this.mode === 'answer-lost'
    const result = await fn()
    if (answerLost) {
      throw new Error('answer lost')
    }
    return result
  }
}
