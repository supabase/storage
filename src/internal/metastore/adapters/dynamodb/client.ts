import * as http from 'node:http'
import * as https from 'node:https'
import { DynamoDBClient } from '@aws-sdk/client-dynamodb'
import { NodeHttpHandler } from '@smithy/node-http-handler'

export interface DynamoClientOptions {
  region?: string
  /** Local or DynamoDB-compatible endpoint. Unset → the regional AWS endpoint. */
  endpoint?: string
  /** Static credentials. Unset → the AWS default credential chain. */
  credentials?: { accessKeyId: string; secretAccessKey: string }
  maxSockets?: number
  /** Ceiling of one HTTP attempt. Callers set tighter deadlines per call with a signal. */
  requestTimeoutMs?: number
  connectionTimeoutMs?: number
  maxAttempts?: number
}

/**
 * A DynamoDB client of its own: keep-alive agents that nothing else shares, so its calls
 * never queue behind other traffic, and short timeouts so a slow call fails while the
 * answer still matters.
 */
export function createDynamoClient(options: DynamoClientOptions = {}): DynamoDBClient {
  const agentOptions = {
    keepAlive: true,
    maxSockets: options.maxSockets ?? 256,
  }

  return new DynamoDBClient({
    region: options.region,
    endpoint: options.endpoint,
    credentials: options.credentials,
    maxAttempts: options.maxAttempts ?? 3,
    requestHandler: new NodeHttpHandler({
      httpAgent: new http.Agent(agentOptions),
      httpsAgent: new https.Agent(agentOptions),
      connectionTimeout: options.connectionTimeoutMs ?? 1000,
      requestTimeout: options.requestTimeoutMs ?? 2000,
    }),
  })
}
