import { randomUUID } from 'node:crypto'
import { logger, logSchema } from '@internal/monitoring'
import { type BasePayload, isSyncDispatch, type StorageJob } from '@internal/queue'
import type { SubscribeOptions } from '@internal/queue/manager'
import { QueueHandler } from '@internal/queue/manager'
import { CdnCacheManager, PurgeCacheInput } from '@storage/cdn/cdn-cache-manager'
import { getConfig } from '../../../config'
import { storageEvent } from '../base'

const { pgQueueConcurrentTasksPerQueue } = getConfig()

export interface PurgeCdnCachePayload extends BasePayload {
  purgeOptions: PurgeCacheInput
  purgeId?: string
}

const cdnCacheManager = new CdnCacheManager()

export class PurgeCdnCache extends storageEvent<PurgeCdnCachePayload>({
  type: 'PurgeCdnCache',
  // Never gated by per-tenant disableEvents: skipping it would skip cache invalidation
  // keeps the produce path off the tenant-config lookup, whose failure would drop the purge
  disableKeys: () => [],
  // v1 singletonKey — on pg-boss's `exclusive` policy, one purge per cache scope queued. A
  // purge with a `purgeId` (every per-object purge a write sends) is unique and never deduped.
  // On SQS the queue is a standard one, which ignores the key.
  // v1 also sent with priority 10; the queue carries no per-message priority.
  idempotencyKey: ({ purgeOptions, purgeId }) =>
    [
      purgeOptions.type,
      purgeOptions.tenant,
      'bucket' in purgeOptions ? purgeOptions.bucket : undefined,
      'objectName' in purgeOptions ? purgeOptions.objectName : undefined,
      'versionId' in purgeOptions ? purgeOptions.versionId : undefined,
      purgeId,
    ]
      .filter(Boolean)
      .join('/'),
}) {}

export interface PurgeableObject {
  readonly tenant: { readonly ref: string; readonly host: string }
  readonly bucketId: string
  readonly name: string
  readonly sbReqId?: string
  readonly versionId?: string
}

const toPurgeOptions = (object: PurgeableObject): PurgeCdnCachePayload => ({
  tenant: object.tenant,
  sbReqId: object.sbReqId,
  purgeId: randomUUID(),
  purgeOptions: object.versionId
    ? {
        type: 'object-version',
        tenant: object.tenant.ref,
        bucket: object.bucketId,
        objectName: object.name,
        versionId: object.versionId,
      }
    : {
        type: 'object',
        tenant: object.tenant.ref,
        bucket: object.bucketId,
        objectName: object.name,
      },
})

/**
 * Purges one object's CDN cache: for Smart CDN V2 tenants this is the only invalidation
 * signal there is, since V2 removes the V1 edge KV and purges the cache directly.
 * Opt-in (CDN_ACTIVE_PURGE_ENABLED), so deployments that don't set it behave as before.
 * Best-effort: failures are logged, never thrown, so a purge failure can't fail the write
 * that triggered it.
 */
export async function purgeObjectCache(object: PurgeableObject): Promise<void> {
  if (!getConfig().cdnActivePurgeEnabled) return
  try {
    await PurgeCdnCache.send(toPurgeOptions(object))
  } catch (error) {
    logSchema.error(logger, 'Failed to purge object cache', {
      type: 'cdn',
      project: object.tenant.ref,
      sbReqId: object.sbReqId,
      error,
    })
  }
}

export async function purgeObjectCacheBatch(
  objects: readonly PurgeableObject[],
  options?: { readonly signal?: AbortSignal }
): Promise<void> {
  if (objects.length === 0 || !getConfig().cdnActivePurgeEnabled) return
  try {
    const payloads = objects.map(toPurgeOptions)
    await PurgeCdnCache.batchSend(payloads, options)
  } catch (error) {
    for (const object of objects) {
      logSchema.error(logger, 'Failed to purge object cache', {
        type: 'cdn',
        project: object.tenant.ref,
        sbReqId: object.sbReqId,
        error,
      })
    }
  }
}

export class PurgeCdnCacheHandler extends QueueHandler(PurgeCdnCache) {
  override readonly options: SubscribeOptions = {
    prefetch: pgQueueConcurrentTasksPerQueue * 2,
    parallelism: pgQueueConcurrentTasksPerQueue,
    pollIdleIntervalMs: 1_000,
    consumeTimeout: 15_000, // above the purge client's 10s abort budget
  }

  async handle(ctx: StorageJob<PurgeCdnCachePayload>): Promise<void> {
    const { data } = ctx.message

    // A deployment that never opted in to active purge and has no endpoint has no CDN to
    // purge (a bucket purge is still sent regardless of the flag): nothing to do. Once the
    // flag is set, a missing endpoint is a misconfiguration and must not look like a
    // success: the message would be acked (or the in-process fallback would "succeed")
    // and the purge silently lost. Falling through makes `purge` throw, so the queue retries
    // the job, and a message that outlasts its retries is dead-lettered where it can be
    // replayed once the endpoint is configured.
    if (!cdnCacheManager.isConfigured() && !getConfig().cdnActivePurgeEnabled) {
      return
    }

    try {
      await cdnCacheManager.purge(data.purgeOptions)
    } catch (e) {
      logSchema.error(logger, '[CDN] Failed to purge cache', {
        type: 'cdn',
        error: e,
        project: data.tenant.ref,
        sbReqId: data.sbReqId,
        metadata: JSON.stringify({
          ...data.purgeOptions,
          // Run in-process on the producer (the queue could not take it) rather than from the
          // queue: nothing redelivers it, so this failure is the producer's to see.
          syncDispatch: isSyncDispatch(ctx.message),
          attempt: ctx.message.attempt,
        }),
      })
      throw e
    }
  }
}

/**
 * Warns at startup when active purge is on but this node has no purge endpoint. Every purge
 * this node sends, or consumes, or runs in-process when the queue cannot take it, would fail
 * (see `PurgeCdnCacheHandler.handle`). API and worker nodes are configured separately, so
 * each has to check its own: an API node without the endpoint cannot fall back to purging
 * in-process during a queue outage.
 */
export function warnIfActivePurgeMisconfigured(): void {
  if (!getConfig().cdnActivePurgeEnabled || cdnCacheManager.isConfigured()) return
  logSchema.error(
    logger,
    '[CDN] CDN_ACTIVE_PURGE_ENABLED is set but CDN_PURGE_ENDPOINT_URL is not: CDN purges will fail',
    { type: 'cdn' }
  )
}
