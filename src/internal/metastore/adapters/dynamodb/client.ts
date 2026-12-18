import * as http from 'node:http'
import * as https from 'node:https'
import { DynamoDBClient } from '@aws-sdk/client-dynamodb'
import { NodeHttpHandler } from '@smithy/node-http-handler'

/** Where the client connects and how long it waits. */
export interface DynamoClientOptions {
  region?: string
  /** Local or DynamoDB-compatible endpoint. Unset → the regional AWS endpoint. */
  endpoint?: string
  /** Static credentials. Unset → the AWS default credential chain. */
  credentials?: { accessKeyId: string; secretAccessKey: string }
  /** Most connections open at once. Default 256. */
  maxSockets?: number
  /**
   * Ceiling of one HTTP attempt: past it the attempt fails and the SDK sends the request
   * again, up to `maxAttempts`. Callers set tighter deadlines per call with a signal.
   * Default 2000.
   */
  requestTimeoutMs?: number
  /** How long to wait for a connection. Default 1000. */
  connectionTimeoutMs?: number
  /** How many times one request is sent at most, the first attempt included. Default 3. */
  maxAttempts?: number
}

/**
 * A DynamoDB client of its own: keep-alive agents that nothing else shares, so its calls
 * never queue behind other traffic, and short timeouts so a slow call fails while the
 * answer still matters. That holds for calls made without a signal too, such as the schema
 * work at startup.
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
      // Without this the handler only logs that the time has passed and waits on.
      throwOnRequestTimeout: true,
    }),
  })
}
