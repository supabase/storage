import * as http from 'node:http'
import * as https from 'node:https'
import {
  type AttributeValue,
  ConditionalCheckFailedException,
  CreateTableCommand,
  DeleteItemCommand,
  DynamoDBClient,
  GetItemCommand,
  PutItemCommand,
  ResourceInUseException,
  UpdateItemCommand,
  UpdateTimeToLiveCommand,
  waitUntilTableExists,
} from '@aws-sdk/client-dynamodb'
import { NodeHttpHandler } from '@smithy/node-http-handler'

export interface LockRecord {
  /** Token of the acquisition that currently holds the lock. */
  owner: string
  /** Counter the holder bumps to answer a release request. Starts at 0. */
  heartbeat: number
  /** A waiting request asked the holder to finish. Stays set until the item is replaced. */
  releaseRequested: boolean
}

export interface LockStoreCallOptions {
  signal?: AbortSignal
}

export type AcquireResult =
  | { acquired: true }
  /** `holder` is the item that blocked the acquire. Left out when DynamoDB did not return it. */
  | { acquired: false; holder?: LockRecord }

/**
 * - `released`: the item was held by `owner` and is now gone.
 * - `missing`: there was no item.
 * - `not-owner`: the item belongs to another owner and was left untouched.
 */
export type ReleaseResult = 'released' | 'missing' | 'not-owner'

/**
 * Outcome of a write that only the owner may make.
 * - `applied`: the item was held by `owner` and the write went through.
 * - `missing`: there was no item.
 * - `not-owner`: the item belongs to another owner and was left untouched.
 */
export type OwnerWriteResult = 'applied' | 'missing' | 'not-owner'

export const DEFAULT_LOCK_TTL_MS = 24 * 60 * 60 * 1000

// Every attribute goes through a name placeholder: `ttl` and `owner` are DynamoDB reserved words.
const NAMES = {
  '#pk': 'pk',
  '#owner': 'owner',
  '#heartbeat': 'heartbeat',
  '#releaseRequestedAt': 'releaseRequestedAt',
  '#ttl': 'ttl',
} as const

function names<K extends keyof typeof NAMES>(...keys: K[]): Record<K, string> {
  const picked = {} as Record<K, string>
  for (const key of keys) {
    picked[key] = NAMES[key]
  }
  return picked
}

export interface DynamoLockStoreOptions {
  client: DynamoDBClient
  tableName: string
  /**
   * How far ahead `ttl` is set on every write that carries it. Orphan collection only: a
   * live holder keeps pushing it forward, nothing reads it to decide who holds the lock.
   */
  ttlMs?: number
  /** Destroy the client on `close()`. Default true. */
  destroyClientOnClose?: boolean
}

/**
 * The lock table of the TUS upload locker (`DynamoLocker`): one DynamoDB table, `pk` string
 * hash key, TTL on `ttl`.
 *
 * Item: `pk`, `owner`, `heartbeat`, optional `releaseRequestedAt`, `ttl`, `tenant`.
 * Every method is one single-item request; the conditional ones are serialized by DynamoDB,
 * so exactly one of two racing writers wins.
 */
export class DynamoLockStore {
  private readonly client: DynamoDBClient
  private readonly tableName: string
  private readonly ttlMs: number
  private readonly destroyClientOnClose: boolean

  constructor(options: DynamoLockStoreOptions) {
    this.client = options.client
    this.tableName = options.tableName
    this.ttlMs = options.ttlMs ?? DEFAULT_LOCK_TTL_MS
    this.destroyClientOnClose = options.destroyClientOnClose ?? true
  }

  /** Creates the item with `heartbeat` 0 when none exists. */
  async acquire(
    input: { key: string; owner: string; tenant?: string },
    options?: LockStoreCallOptions
  ): Promise<AcquireResult> {
    try {
      await this.client.send(
        new PutItemCommand({
          TableName: this.tableName,
          Item: this.newItem(input),
          ConditionExpression: 'attribute_not_exists(#pk)',
          ExpressionAttributeNames: names('#pk'),
          ReturnValuesOnConditionCheckFailure: 'ALL_OLD',
        }),
        { abortSignal: options?.signal }
      )
      return { acquired: true }
    } catch (e) {
      if (e instanceof ConditionalCheckFailedException) {
        return { acquired: false, holder: toRecord(e.Item) }
      }
      throw e
    }
  }

  /**
   * Marks the item as "release requested" when it is held by `owner` and not marked yet.
   * Resolves true only when this call set the mark.
   */
  async requestRelease(
    input: { key: string; owner: string },
    options?: LockStoreCallOptions
  ): Promise<boolean> {
    return this.conditional(() =>
      this.client.send(
        new UpdateItemCommand({
          TableName: this.tableName,
          Key: { pk: { S: input.key } },
          UpdateExpression: 'SET #releaseRequestedAt = :now',
          ConditionExpression: '#owner = :owner AND attribute_not_exists(#releaseRequestedAt)',
          ExpressionAttributeNames: names('#owner', '#releaseRequestedAt'),
          ExpressionAttributeValues: {
            ':owner': { S: input.owner },
            ':now': { N: String(Date.now()) },
          },
        }),
        { abortSignal: options?.signal }
      )
    )
  }

  /** Strongly consistent read. Undefined when there is no item. */
  async read(key: string, options?: LockStoreCallOptions): Promise<LockRecord | undefined> {
    const result = await this.client.send(
      new GetItemCommand({
        TableName: this.tableName,
        Key: { pk: { S: key } },
        ConsistentRead: true,
        ProjectionExpression: '#owner, #heartbeat, #releaseRequestedAt',
        ExpressionAttributeNames: names('#owner', '#heartbeat', '#releaseRequestedAt'),
      }),
      { abortSignal: options?.signal }
    )

    return toRecord(result.Item)
  }

  /** Bumps `heartbeat` when the item is held by `owner`. */
  async heartbeat(
    input: { key: string; owner: string },
    options?: LockStoreCallOptions
  ): Promise<OwnerWriteResult> {
    return this.ownerWrite(() =>
      this.client.send(
        new UpdateItemCommand({
          TableName: this.tableName,
          Key: { pk: { S: input.key } },
          // The answer also pushes `ttl` forward: same write, no extra cost.
          UpdateExpression: 'ADD #heartbeat :one SET #ttl = :ttl',
          ConditionExpression: '#owner = :owner',
          ExpressionAttributeNames: names('#owner', '#heartbeat', '#ttl'),
          ExpressionAttributeValues: {
            ':owner': { S: input.owner },
            ':one': { N: '1' },
            ':ttl': { N: this.ttl() },
          },
          ReturnValuesOnConditionCheckFailure: 'ALL_OLD',
        }),
        { abortSignal: options?.signal }
      )
    )
  }

  /**
   * Replaces the item with a fresh one for `owner` (`heartbeat` 0, no release request) when
   * it is still exactly `(seenOwner, seenHeartbeat)`. False when it is not.
   */
  async takeover(
    input: {
      key: string
      owner: string
      tenant?: string
      seenOwner: string
      seenHeartbeat: number
    },
    options?: LockStoreCallOptions
  ): Promise<boolean> {
    return this.conditional(() =>
      this.client.send(
        new PutItemCommand({
          TableName: this.tableName,
          Item: this.newItem(input),
          ConditionExpression: '#owner = :seenOwner AND #heartbeat = :seenHeartbeat',
          ExpressionAttributeNames: names('#owner', '#heartbeat'),
          ExpressionAttributeValues: {
            ':seenOwner': { S: input.seenOwner },
            ':seenHeartbeat': { N: String(input.seenHeartbeat) },
          },
        }),
        { abortSignal: options?.signal }
      )
    )
  }

  /** Deletes the item when it is held by `owner`. */
  async release(
    input: { key: string; owner: string },
    options?: LockStoreCallOptions
  ): Promise<ReleaseResult> {
    try {
      await this.client.send(
        new DeleteItemCommand({
          TableName: this.tableName,
          Key: { pk: { S: input.key } },
          ConditionExpression: '#owner = :owner',
          ExpressionAttributeNames: names('#owner'),
          ExpressionAttributeValues: { ':owner': { S: input.owner } },
          ReturnValuesOnConditionCheckFailure: 'ALL_OLD',
        }),
        { abortSignal: options?.signal }
      )
      return 'released'
    } catch (e) {
      return notOwned(e)
    }
  }

  /** Pushes `ttl` forward when the item is held by `owner`. */
  async refreshTtl(
    input: { key: string; owner: string },
    options?: LockStoreCallOptions
  ): Promise<OwnerWriteResult> {
    return this.ownerWrite(() =>
      this.client.send(
        new UpdateItemCommand({
          TableName: this.tableName,
          Key: { pk: { S: input.key } },
          UpdateExpression: 'SET #ttl = :ttl',
          ConditionExpression: '#owner = :owner',
          ExpressionAttributeNames: names('#owner', '#ttl'),
          ExpressionAttributeValues: {
            ':owner': { S: input.owner },
            ':ttl': { N: this.ttl() },
          },
          ReturnValuesOnConditionCheckFailure: 'ALL_OLD',
        }),
        { abortSignal: options?.signal }
      )
    )
  }

  /**
   * Creates the table (on-demand, TTL on `ttl`) when it does not exist. For local
   * development, tests and self-hosted DynamoDB-compatible stores; in the platform the table
   * comes from infrastructure code and the service needs no `CreateTable` permission.
   */
  async ensureTable(): Promise<void> {
    try {
      await this.client.send(
        new CreateTableCommand({
          TableName: this.tableName,
          AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
          KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
          BillingMode: 'PAY_PER_REQUEST',
        })
      )
    } catch (e) {
      if (!(e instanceof ResourceInUseException)) {
        throw e
      }
    }

    await waitUntilTableExists(
      { client: this.client, maxWaitTime: 60 },
      { TableName: this.tableName }
    )

    try {
      await this.client.send(
        new UpdateTimeToLiveCommand({
          TableName: this.tableName,
          TimeToLiveSpecification: { AttributeName: 'ttl', Enabled: true },
        })
      )
    } catch (e) {
      // "TimeToLive is already enabled" is reported as a validation error.
      if (!(e instanceof Error) || e.name !== 'ValidationException') {
        throw e
      }
    }
  }

  close(): void {
    if (this.destroyClientOnClose) {
      this.client.destroy()
    }
  }

  private newItem(input: {
    key: string
    owner: string
    tenant?: string
  }): Record<string, AttributeValue> {
    const item: Record<string, AttributeValue> = {
      pk: { S: input.key },
      owner: { S: input.owner },
      heartbeat: { N: '0' },
      ttl: { N: this.ttl() },
    }
    if (input.tenant) {
      item.tenant = { S: input.tenant }
    }
    return item
  }

  private ttl(): string {
    return String(Math.floor((Date.now() + this.ttlMs) / 1000))
  }

  private async conditional(write: () => Promise<unknown>): Promise<boolean> {
    try {
      await write()
      return true
    } catch (e) {
      if (e instanceof ConditionalCheckFailedException) {
        return false
      }
      throw e
    }
  }

  private async ownerWrite(write: () => Promise<unknown>): Promise<OwnerWriteResult> {
    try {
      await write()
      return 'applied'
    } catch (e) {
      return notOwned(e)
    }
  }
}

/** Why an owner-only write was refused. Rethrows anything that is not a failed condition. */
function notOwned(e: unknown): 'missing' | 'not-owner' {
  if (e instanceof ConditionalCheckFailedException) {
    // No item comes back when there was none to compare against.
    return toRecord(e.Item) ? 'not-owner' : 'missing'
  }
  throw e
}

function toRecord(item: Record<string, AttributeValue> | undefined): LockRecord | undefined {
  const owner = item?.owner?.S
  if (!item || !owner) {
    return undefined
  }

  return {
    owner,
    heartbeat: Number(item.heartbeat?.N ?? 0),
    releaseRequested: item.releaseRequestedAt !== undefined,
  }
}

export interface DynamoLockClientOptions {
  region?: string
  /** Local or DynamoDB-compatible endpoint. Unset → the regional AWS endpoint. */
  endpoint?: string
  /** Static credentials. Unset → the AWS default credential chain. */
  credentials?: { accessKeyId: string; secretAccessKey: string }
  maxSockets?: number
  /** Ceiling of one HTTP attempt. The locker sets a tighter deadline per call. */
  requestTimeoutMs?: number
  connectionTimeoutMs?: number
}

/**
 * DynamoDB client for the lock table: own keep-alive agents so lock traffic never queues
 * behind object uploads, and short timeouts so a slow call fails while the answer still matters.
 */
export function createDynamoLockClient(options: DynamoLockClientOptions = {}): DynamoDBClient {
  const agentOptions = {
    keepAlive: true,
    maxSockets: options.maxSockets ?? 256,
  }

  return new DynamoDBClient({
    region: options.region,
    endpoint: options.endpoint,
    credentials: options.credentials,
    maxAttempts: 3,
    requestHandler: new NodeHttpHandler({
      httpAgent: new http.Agent(agentOptions),
      httpsAgent: new https.Agent(agentOptions),
      connectionTimeout: options.connectionTimeoutMs ?? 1000,
      requestTimeout: options.requestTimeoutMs ?? 2000,
    }),
  })
}
