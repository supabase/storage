import type { BasePayload, StorageJob } from '@internal/queue'
import type { SubscribeOptions } from '@internal/queue/manager'
import { QueueHandler } from '@internal/queue/manager'
import { storageEvent } from '../base'
import {
  ADMIN_DELETE_QUEUE_OPTIONS,
  runBatchedObjectDelete,
} from './object-admin-delete-all-before'

export interface ObjectDeleteByPrefixEvent extends BasePayload {
  before: string
  bucketId: string
  prefix: string
}

export class ObjectAdminDeleteByPrefix extends storageEvent<ObjectDeleteByPrefixEvent>({
  type: 'ObjectAdminDeleteByPrefix',
  idempotencyKey: (data) => `${data.tenant.ref}/${data.bucketId}/${data.prefix}`,
}) {}

export class ObjectAdminDeleteByPrefixHandler extends QueueHandler(ObjectAdminDeleteByPrefix) {
  override readonly options: SubscribeOptions = ADMIN_DELETE_QUEUE_OPTIONS

  async handle(ctx: StorageJob<ObjectDeleteByPrefixEvent>): Promise<void> {
    const { id, data } = ctx.message
    const before = new Date(data.before)

    await runBatchedObjectDelete({
      jobId: id,
      data,
      bucketId: data.bucketId,
      eventName: 'ObjectAdminDeleteByPrefix',
      failureLabel: `${data.bucketId}/${data.prefix} ${before.toUTCString()}`,
      fetchBatch: (storage, limit) =>
        storage.db.listObjects(data.bucketId, 'id, name', limit, before, undefined, undefined, {
          prefix: data.prefix,
        }),
      scheduleNext: () =>
        ObjectAdminDeleteByPrefix.send({
          before: before.toISOString(),
          bucketId: data.bucketId,
          prefix: data.prefix,
          tenant: data.tenant,
          reqId: data.reqId,
          sbReqId: data.sbReqId,
        }),
    })
  }
}
