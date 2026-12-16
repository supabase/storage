import { randomUUID } from 'node:crypto'
import {
  type AttributeValue,
  DeleteTableCommand,
  DynamoDBClient,
  GetItemCommand,
  ScanCommand,
} from '@aws-sdk/client-dynamodb'
import { DynamoLockStore } from '../../storage/protocols/tus/dynamodb-lock-store'
import type { LockStore, LockStoreCallOptions } from '../../storage/protocols/tus/lock-store'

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

export type LinkMode = 'ok' | 'down' | 'hang' | 'answer-lost'

/**
 * The network between one instance and DynamoDB. `down` fails every call before it is
 * sent, `hang` never answers, `answer-lost` applies the call and then fails it.
 */
export class InstanceLink implements LockStore {
  mode: LinkMode = 'ok'
  readonly calls: Record<string, number> = {}

  constructor(private readonly inner: LockStore) {}

  private async run<T>(
    name: string,
    signal: AbortSignal | undefined,
    fn: () => Promise<T>
  ): Promise<T> {
    this.calls[name] = (this.calls[name] ?? 0) + 1

    if (this.mode === 'down') {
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

  acquire(input: Parameters<LockStore['acquire']>[0], options?: LockStoreCallOptions) {
    return this.run('acquire', options?.signal, () => this.inner.acquire(input, options))
  }

  requestRelease(
    input: Parameters<LockStore['requestRelease']>[0],
    options?: LockStoreCallOptions
  ) {
    return this.run('requestRelease', options?.signal, () =>
      this.inner.requestRelease(input, options)
    )
  }

  read(key: string, options?: LockStoreCallOptions) {
    return this.run('read', options?.signal, () => this.inner.read(key, options))
  }

  heartbeat(input: Parameters<LockStore['heartbeat']>[0], options?: LockStoreCallOptions) {
    return this.run('heartbeat', options?.signal, () => this.inner.heartbeat(input, options))
  }

  takeover(input: Parameters<LockStore['takeover']>[0], options?: LockStoreCallOptions) {
    return this.run('takeover', options?.signal, () => this.inner.takeover(input, options))
  }

  release(input: Parameters<LockStore['release']>[0], options?: LockStoreCallOptions) {
    return this.run('release', options?.signal, () => this.inner.release(input, options))
  }

  refreshTtl(input: Parameters<LockStore['refreshTtl']>[0], options?: LockStoreCallOptions) {
    return this.run('refreshTtl', options?.signal, () => this.inner.refreshTtl(input, options))
  }
}
