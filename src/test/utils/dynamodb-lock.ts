import { randomUUID } from 'node:crypto'
import {
  type AttributeValue,
  DeleteTableCommand,
  DynamoDBClient,
  GetItemCommand,
  ScanCommand,
} from '@aws-sdk/client-dynamodb'
import {
  DynamoLockStore,
  type LockStoreCallOptions,
} from '../../storage/protocols/tus/dynamodb-lock-store'

/** DynamoDB Local from .docker/docker-compose-infra.yml (service "dynamodb"). */
export const lockTestEndpoint = process.env.TUS_LOCK_DYNAMODB_ENDPOINT || 'http://127.0.0.1:8100'

export interface TestLockTable {
  client: DynamoDBClient
  store: DynamoLockStore
  tableName: string
  rawItem(key: string): Promise<Record<string, AttributeValue> | undefined>
  itemCount(): Promise<number>
  drop(): Promise<void>
}

/** A lock table of its own for one test file, created on DynamoDB Local. */
export async function createTestLockTable(): Promise<TestLockTable> {
  const tableName = `storage-tus-locks-test-${randomUUID()}`
  const client = new DynamoDBClient({
    region: 'us-east-1',
    endpoint: lockTestEndpoint,
    credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
  })
  const store = new DynamoLockStore({ client, tableName, destroyClientOnClose: false })
  await store.ensureTable()

  // DynamoDB Local answers its first requests slowly.
  for (let i = 0; i < 20; i++) {
    const key = `warmup-${i}`
    await store.acquire({ key, owner: 'warmup' })
    await store.read(key)
    await store.release({ key, owner: 'warmup' })
  }

  return {
    client,
    store,
    tableName,
    rawItem: async (key) => {
      const result = await client.send(
        new GetItemCommand({ TableName: tableName, Key: { pk: { S: key } }, ConsistentRead: true })
      )
      return result.Item
    },
    itemCount: async () => {
      const result = await client.send(
        new ScanCommand({ TableName: tableName, ConsistentRead: true, Select: 'COUNT' })
      )
      return result.Count ?? 0
    },
    drop: async () => {
      await client.send(new DeleteTableCommand({ TableName: tableName })).catch(() => {})
      client.destroy()
    },
  }
}

export type LinkMode = 'ok' | 'down' | 'hang' | 'answer-lost' | 'writes-down'

/**
 * The network between one instance and DynamoDB. `down` fails every call before it is
 * sent, `hang` never answers, `answer-lost` applies the call and then fails it,
 * `writes-down` answers reads and fails every write before it is sent.
 */
export class InstanceLink extends DynamoLockStore {
  mode: LinkMode = 'ok'
  readonly calls: Record<string, number> = {}

  constructor(table: Pick<TestLockTable, 'client' | 'tableName'>) {
    super({ client: table.client, tableName: table.tableName, destroyClientOnClose: false })
  }

  private async run<T>(
    name: string,
    signal: AbortSignal | undefined,
    fn: () => Promise<T>
  ): Promise<T> {
    this.calls[name] = (this.calls[name] ?? 0) + 1

    if (this.mode === 'down' || (this.mode === 'writes-down' && name !== 'read')) {
      throw new Error('DynamoDB unreachable')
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

  override acquire(
    input: Parameters<DynamoLockStore['acquire']>[0],
    options?: LockStoreCallOptions
  ) {
    return this.run('acquire', options?.signal, () => super.acquire(input, options))
  }

  override requestRelease(
    input: Parameters<DynamoLockStore['requestRelease']>[0],
    options?: LockStoreCallOptions
  ) {
    return this.run('requestRelease', options?.signal, () => super.requestRelease(input, options))
  }

  override read(key: string, options?: LockStoreCallOptions) {
    return this.run('read', options?.signal, () => super.read(key, options))
  }

  override heartbeat(
    input: Parameters<DynamoLockStore['heartbeat']>[0],
    options?: LockStoreCallOptions
  ) {
    return this.run('heartbeat', options?.signal, () => super.heartbeat(input, options))
  }

  override takeover(
    input: Parameters<DynamoLockStore['takeover']>[0],
    options?: LockStoreCallOptions
  ) {
    return this.run('takeover', options?.signal, () => super.takeover(input, options))
  }

  override release(
    input: Parameters<DynamoLockStore['release']>[0],
    options?: LockStoreCallOptions
  ) {
    return this.run('release', options?.signal, () => super.release(input, options))
  }

  override refreshTtl(
    input: Parameters<DynamoLockStore['refreshTtl']>[0],
    options?: LockStoreCallOptions
  ) {
    return this.run('refreshTtl', options?.signal, () => super.refreshTtl(input, options))
  }
}
