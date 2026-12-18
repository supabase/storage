import { randomBytes, randomUUID } from 'node:crypto'
import { DeleteTableCommand } from '@aws-sdk/client-dynamodb'
import {
  type Collection,
  createMetastore,
  defineCollections,
  type MetastoreAdapter,
  type Stored,
} from '@internal/metastore'
import { dynamodb } from '@internal/metastore/adapters/dynamodb'
import { pgQueryable, postgres } from '@internal/metastore/adapters/postgres'
import { Pool } from 'pg'
import { getConfig } from '../../config'
import { TUS_LOCKS_POSTGRES_SCHEMA, TUS_LOCKS_POSTGRES_TABLE } from '../../http/routes/tus/lockers'
import {
  type TusLockRow,
  type TusLocksCollection,
  tusLocksCollection,
} from '../../storage/protocols/tus/metastore-locker'
import { dynamoTestBackend, dynamoTestClient, FaultyLink, postgresTestBackend } from './metastore'

export { dynamoTestEndpoint as lockTestEndpoint } from './metastore'

export type LockTestBackend = 'dynamodb' | 'postgres'

export interface TestLockTable {
  tableName: string
  /** The lock collection past every link. */
  locks: Collection<TusLocksCollection>
  /** The lock collection as one instance sees it, through a link of its own. */
  link(): { link: FaultyLink; locks: Collection<TusLocksCollection> }
  record(key: string): Promise<Stored<TusLockRow> | undefined>
  recordCount(): Promise<number>
  drop(): Promise<void>
}

/**
 * A lock table of its own for one test file: a table on DynamoDB Local, or a table in a
 * schema of its own on Postgres.
 */
export async function createTestLockTable(
  backend: LockTestBackend = 'dynamodb'
): Promise<TestLockTable> {
  return backend === 'dynamodb' ? createDynamoLockTable() : createPostgresLockTable()
}

async function createDynamoLockTable(): Promise<TestLockTable> {
  const tableName = `storage-tus-locks-test-${randomUUID()}`
  const definition = tusLocksCollection(tableName)
  const backend = dynamoTestBackend()
  await backend.setup([definition])

  const client = dynamoTestClient()
  const adapter = dynamodb({ client, destroyClientOnClose: false })
  const table = lockTableOn(adapter, definition, async () => {
    // The service under test keeps its migration records next to the table.
    await client
      .send(new DeleteTableCommand({ TableName: `${tableName}-migrations` }))
      .catch(() => {})
    await backend.destroy()
    client.destroy()
  })

  // DynamoDB Local answers its first requests slowly.
  for (let i = 0; i < 20; i++) {
    const row = { id: `warmup-${i}`, owner: 'warmup', ttl: 0 }
    await table.locks.put(row, { expect: 'absent' })
    await table.locks.get(row, { consistent: true })
    await table.locks.delete(row, { expect: 'any' })
  }
  return table
}

async function createPostgresLockTable(): Promise<TestLockTable> {
  const definition = tusLocksCollection(`tus_locks_test_${randomBytes(4).toString('hex')}`)
  const backend = postgresTestBackend()
  await backend.setup([definition])

  return lockTableOn(backend.create(), definition, () => backend.destroy())
}

/**
 * The lock table of the service itself on Postgres (`TUS_LOCK_TYPE=postgres-v2`), as the
 * tenant migrations made it in the test database, emptied first. `drop` only lets go of it.
 */
export async function serviceLockTableOnPostgres(): Promise<TestLockTable> {
  const schema = TUS_LOCKS_POSTGRES_SCHEMA
  const pool = new Pool({ connectionString: getConfig().databaseURL, max: 2 })
  await pool.query(`DELETE FROM "${schema}"."${TUS_LOCKS_POSTGRES_TABLE}"`)

  return lockTableOn(
    postgres({ db: pgQueryable(pool), schema }),
    tusLocksCollection(TUS_LOCKS_POSTGRES_TABLE),
    () => pool.end()
  )
}

function lockTableOn(
  adapter: MetastoreAdapter,
  definition: TusLocksCollection,
  drop: () => Promise<void>
): TestLockTable {
  const collections = defineCollections({ locks: definition })
  const locks = createMetastore({ adapter, collections }).collection('locks')

  return {
    tableName: definition.table,
    locks,
    link: () => {
      const link = new FaultyLink(adapter)
      return { link, locks: createMetastore({ adapter: link, collections }).collection('locks') }
    },
    record: (key) => locks.get({ id: key }, { consistent: true }),
    recordCount: async () => {
      let count = 0
      let cursor: string | undefined
      do {
        const page = await locks.scan({ cursor })
        count += page.rows.length
        cursor = page.cursor
      } while (cursor !== undefined)
      return count
    },
    drop,
  }
}
