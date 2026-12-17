import { randomUUID } from 'node:crypto'
import { DeleteTableCommand } from '@aws-sdk/client-dynamodb'
import {
  type Collection,
  createMetastore,
  defineCollections,
  type MetastoreAdapter,
  type Stored,
} from '@internal/metastore'
import { dynamodb } from '@internal/metastore/adapters/dynamodb'
import {
  type TusLockRow,
  type TusLocksCollection,
  tusLocksCollection,
} from '../../storage/protocols/tus/metastore-locker'
import { dynamoTestBackend, dynamoTestClient, FaultyLink } from './metastore'

export { dynamoTestEndpoint as lockTestEndpoint } from './metastore'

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

/** A lock table of its own for one test file, created on DynamoDB Local. */
export async function createTestLockTable(): Promise<TestLockTable> {
  const tableName = `storage-tus-locks-test-${randomUUID()}`
  const definition = tusLocksCollection(tableName)
  const collections = defineCollections({ locks: definition })
  const backend = dynamoTestBackend()
  await backend.setup([definition])

  const client = dynamoTestClient()
  const adapter: MetastoreAdapter = dynamodb({ client, destroyClientOnClose: false })
  const locks = createMetastore({ adapter, collections }).collection('locks')

  // DynamoDB Local answers its first requests slowly.
  for (let i = 0; i < 20; i++) {
    const row = { id: `warmup-${i}`, owner: 'warmup', ttl: 0 }
    await locks.put(row, { expect: 'absent' })
    await locks.get(row, { consistent: true })
    await locks.delete(row)
  }

  return {
    tableName,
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
    drop: async () => {
      // The service under test keeps its migration records next to the table.
      await client
        .send(new DeleteTableCommand({ TableName: `${tableName}-migrations` }))
        .catch(() => {})
      await backend.destroy()
      client.destroy()
    },
  }
}
