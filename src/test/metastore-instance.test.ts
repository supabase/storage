import { randomUUID } from 'node:crypto'
import { SchemaDriftError } from '@internal/metastore'
import { closeMetastores, getDynamoMetastore } from '@internal/metastore/instance'
import { getConfig, mergeConfig } from '../config'
import { createTestLockTable, lockTestEndpoint, type TestLockTable } from './utils/tus-lock'

/** The metastore on DynamoDB as the service keeps it: one for the process. */
describe('metastore on DynamoDB, shared by the process', () => {
  let table: TestLockTable

  beforeAll(async () => {
    table = await createTestLockTable('dynamodb')
  })

  beforeEach(() => {
    getConfig({ reload: true })
    mergeConfig({
      tusLockDynamoTable: table.tableName,
      tusLockDynamoEndpoint: lockTestEndpoint,
      tusLockDynamoRegion: 'us-east-1',
      tusLockDynamoAccessKeyId: 'test',
      tusLockDynamoSecretAccessKey: 'test',
      // Applies the migration files: the test table then expires rows as the service's does.
      tusLockDynamoCreateTable: true,
      tusLockDynamoVerify: 'fail',
    })
  })

  afterEach(async () => {
    await closeMetastores()
  })

  afterAll(async () => {
    await table.drop()
  })

  it('is made once, on the configured table, however many callers ask for it', async () => {
    const [first, second] = await Promise.all([getDynamoMetastore(), getDynamoMetastore()])
    const id = `shared-${randomUUID()}`

    expect(second).toBe(first)
    expect(await getDynamoMetastore()).toBe(first)

    await first.collection('tusLocks').put({ id, owner: 'me', ttl: 0 }, { expect: 'absent' })
    expect((await table.record(id))?.row.owner).toBe('me')
  })

  it('is made again for the next caller once it was closed', async () => {
    const first = await getDynamoMetastore()
    const close = vi.spyOn(first.adapter, 'close')

    await closeMetastores()
    expect(close).toHaveBeenCalledTimes(1)
    // Nothing is left to close a second time.
    await closeMetastores()
    expect(close).toHaveBeenCalledTimes(1)

    expect(await getDynamoMetastore()).not.toBe(first)
  })

  it('does not keep a metastore that failed to start', async () => {
    mergeConfig({ tusLockDynamoTable: `missing-${randomUUID()}`, tusLockDynamoCreateTable: false })
    await expect(getDynamoMetastore()).rejects.toBeInstanceOf(SchemaDriftError)

    mergeConfig({ tusLockDynamoTable: table.tableName })
    const metastore = await getDynamoMetastore()
    expect(metastore.collection('tusLocks').def.table).toBe(table.tableName)
  })
})
