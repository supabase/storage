import type * as http from 'node:http'
import type * as https from 'node:https'
import { S3Client } from '@aws-sdk/client-s3'
import { PubSub } from '@internal/database'
import { NodeHttpHandler } from '@smithy/node-http-handler'
import type { Locker } from '@tus/server'
import { getConfig } from '../../../../config'
import { LockNotifier } from '../postgres-locker'
import { S3Locker } from '../s3-locker'
import type { LockDriver, LockRequest } from './driver'

/** Keep-alive agents for the lock client. The TUS routes share theirs with it. */
export type HttpAgents = { httpsAgent: https.Agent; httpAgent: http.Agent }

/**
 * `s3`: an object in the storage bucket (`S3Locker`). A waiting request asks the holder to
 * finish over pub/sub.
 */
export class S3LockDriver implements LockDriver {
  private readonly bucket = getConfig().storageS3Bucket

  private constructor(
    private readonly client: S3Client,
    private readonly notifier: LockNotifier
  ) {}

  static async start(agents: HttpAgents): Promise<S3LockDriver> {
    const notifier = new LockNotifier(PubSub)
    await notifier.start()
    return new S3LockDriver(createTusLockS3Client(agents), notifier)
  }

  forRequest(request: Pick<LockRequest, 'tenantId'>): Locker {
    return new S3Locker({
      bucket: this.bucket,
      keyPrefix: `__tus_locks/${request.tenantId}/`,
      logger: console,
      lockTtlMs: 15 * 1000,
      maxRetries: 10,
      retryDelayMs: 250,
      renewalIntervalMs: 10 * 1000,
      s3Client: this.client,
      notifier: this.notifier,
    })
  }

  // The client runs on agents it does not own, so it is not destroyed here.
  close(): Promise<void> {
    return this.notifier.stop()
  }
}

/** The S3 client of the lock objects, with a short connect timeout. */
export function createTusLockS3Client(agents: HttpAgents): S3Client {
  const { tusS3ClientTimeout, storageS3Region, storageS3Endpoint, storageS3ForcePathStyle } =
    getConfig()
  const client = new S3Client({
    requestHandler: new NodeHttpHandler({
      ...agents,
      connectionTimeout: 5000,
      socketTimeout: tusS3ClientTimeout,
    }),
    region: storageS3Region,
    endpoint: storageS3Endpoint,
    forcePathStyle: storageS3ForcePathStyle,
  })
  client.middlewareStack.remove('loggerMiddleware')
  return client
}
