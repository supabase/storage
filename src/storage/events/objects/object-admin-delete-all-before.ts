import { logger } from '@internal/monitoring'
import type { BasePayload, StorageJob } from '@internal/queue'
import type { SubscribeOptions } from '@internal/queue/manager'
import { QueueHandler } from '@internal/queue/manager'
import { metadataSize, type Obj, objectsFreed } from '@storage/schemas'
import { getConfig } from '../../../config'
import { Storage } from '../../index'
import { MAX_OBJECTS_PER_DELETE_BATCH } from '../../limits'
import { getObjectDeletionKeys } from '../../locator'
import { deleteBackendObjects, deleteObjectContent } from '../../object-cleanup'
import { createStorage, storageEvent } from '../base'
import { ObjectRemoved } from '../webhooks/lifecycle-events'

const DELETE_JOB_TIME_LIMIT_MS = 10_000
// How long one page's webhooks and CDN purges may take when the queue is down and they run
// in-process. Events still waiting when it runs out are dropped (and logged).
const NOTIFY_TIMEOUT_MS = 10_000

export interface ObjectDeleteAllBeforeEvent extends BasePayload {
  before: string
  bucketId: string
}

const { storageS3Bucket, pgQueueConcurrentTasksPerQueue } = getConfig()

export const ADMIN_DELETE_QUEUE_OPTIONS: SubscribeOptions = {
  prefetch: pgQueueConcurrentTasksPerQueue * 2,
  parallelism: pgQueueConcurrentTasksPerQueue,
  pollIdleIntervalMs: 1_000,
  consumeTimeout: 25_000, // bounds the ~10s DELETE_JOB_TIME_LIMIT_MS loop plus its last page's notifications (NOTIFY_TIMEOUT_MS); under the queue's pgboss expireInSeconds: 30
}

export async function runBatchedObjectDelete<T extends BasePayload>(options: {
  jobId: string
  data: T
  bucketId: string
  eventName: string
  failureLabel: string
  fetchBatch: (storage: Storage, limit: number) => Promise<Obj[]>
  scheduleNext: () => Promise<unknown>
}): Promise<void> {
  let storage: Storage | undefined
  const tenantId = options.data.tenant.ref
  const { bucketId } = options

  try {
    storage = await createStorage(options.data)
    const batchLimit = MAX_OBJECTS_PER_DELETE_BATCH

    let moreObjectsToDelete = false
    const start = Date.now()
    while (Date.now() - start < DELETE_JOB_TIME_LIMIT_MS) {
      moreObjectsToDelete = false
      const objects = await options.fetchBatch(storage, batchLimit + 1)

      const backend = storage.backend
      if (objects && objects.length > 0) {
        if (objects.length > batchLimit) {
          objects.pop()
          moreObjectsToDelete = true
        }

        const deleted = await storage.db.deleteObjects(
          bucketId,
          objects.map(({ id: objectId }) => objectId!),
          'id'
        )

        const committedAt = Date.now()

        const prefixes = getObjectDeletionKeys(storage.location, {
          tenantId,
          bucketId,
          objects: deleted,
        })

        try {
          await deleteObjectContent(
            {
              tenant: options.data.tenant,
              bucketId,
              objects: deleted.map(({ name, version }) => ({ name, version })),
              reqId: options.data.reqId,
              sbReqId: options.data.sbReqId,
            },
            () => deleteBackendObjects(backend, storageS3Bucket, prefixes)
          )
        } finally {
          const notifySignal = AbortSignal.timeout(NOTIFY_TIMEOUT_MS)
          await ObjectRemoved.notifyBatch(
            deleted.map((object) => ({
              payload: {
                tenant: options.data.tenant,
                name: object.name,
                bucketId,
                reqId: options.data.reqId,
                sbReqId: options.data.sbReqId,
                version: object.version ?? null,
                metadata: object.metadata,
                bytesChanged: -metadataSize(object.metadata) || 0,
                objectsChanged: -objectsFreed(object) || 0,
              },
              applyTime: committedAt,
            })),
            { purgeCache: true, signal: notifySignal }
          )
        }
      }

      if (!moreObjectsToDelete) {
        break
      }
    }

    if (moreObjectsToDelete) {
      await options.scheduleNext()
    }
  } catch (e) {
    logger.error(
      {
        error: e,
        jobId: options.jobId,
        type: 'event',
        event: options.eventName,
        payload: JSON.stringify(options.data),
        objectPath: options.failureLabel,
        tenantId,
        project: tenantId,
        reqId: options.data.reqId,
        sbReqId: options.data.sbReqId,
      },
      `[Admin]: ${options.eventName} ${options.failureLabel} - FAILED`
    )
    throw e
  } finally {
    if (storage) {
      storage.db.destroyConnection()
    }
  }
}

export class ObjectAdminDeleteAllBefore extends storageEvent<ObjectDeleteAllBeforeEvent>({
  type: 'ObjectAdminDeleteAllBefore',
  // v1 singletonKey — on the queue's `singleton` policy, one job per (tenant, bucket) queued.
  idempotencyKey: (data) => `${data.tenant.ref}/${data.bucketId}`,
}) {}

export class ObjectAdminDeleteAllBeforeHandler extends QueueHandler(ObjectAdminDeleteAllBefore) {
  override readonly options: SubscribeOptions = ADMIN_DELETE_QUEUE_OPTIONS

  async handle(ctx: StorageJob<ObjectDeleteAllBeforeEvent>): Promise<void> {
    const { id, data } = ctx.message
    const before = new Date(data.before)

    await runBatchedObjectDelete({
      jobId: id,
      data,
      bucketId: data.bucketId,
      eventName: 'ObjectAdminDeleteAllBefore',
      failureLabel: `${data.bucketId} ${before.toUTCString()}`,
      fetchBatch: (storage, limit) =>
        storage.db.listObjects(data.bucketId, 'id, name', limit, before),
      scheduleNext: () =>
        ObjectAdminDeleteAllBefore.send({
          before: before.toISOString(),
          bucketId: data.bucketId,
          tenant: data.tenant,
          reqId: data.reqId,
          sbReqId: data.sbReqId,
        }),
    })
  }
}
