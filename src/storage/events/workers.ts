import type { HandlerFor } from '@internal/queue/manager'
import { getConfig } from '../../config'
import { PurgeCdnCacheHandler } from './cdn/purge-cdn-cache'
import { ReplayDeadLettersHandler } from './dead-letters/replay-dead-letters'
import { DeleteIcebergResourcesHandler } from './iceberg/delete-iceberg-resources'
import { ReclaimIcebergShardSlotsHandler } from './iceberg/reclaim-shard-slots'
import { ReconcileIcebergCatalogHandler } from './iceberg/reconcile-catalog'
import { JwksCreateSigningSecretHandler } from './jwks/jwks-create-signing-secret'
import { JwksRollUrlSigningKeyHandler } from './jwks/jwks-roll-url-signing-key'
import { BucketCreatedHandler } from './lifecycle/bucket-created'
import { BucketDeletedHandler } from './lifecycle/bucket-deleted'
import { LifecycleBucketRunHandler } from './lifecycle-rules/bucket-run'
import { LifecycleTenantRunHandler } from './lifecycle-rules/tenant-run'
import { ResetMigrationsHandler } from './migrations/reset-migrations'
import { RunMigrationsHandler } from './migrations/run-migrations'
import { BackupObjectHandler } from './objects/backup-object'
import { ObjectAdminDeleteHandler } from './objects/object-admin-delete'
import { ObjectAdminDeleteAllBeforeHandler } from './objects/object-admin-delete-all-before'
import { ObjectAdminDeleteByPrefixHandler } from './objects/object-admin-delete-by-prefix'
import { ObjectAdminDeleteBatchHandler } from './objects/object-admin-delete-batch'
import type { StorageQueues } from './registry'
import { MoveJobsV10ToV12Handler, MoveJobsV12ToV10Handler } from './upgrades/move-jobs'
import { MoveJobsV10ToSqsHandler } from './upgrades/move-jobs-sqs'
import { SyncCatalogIdsHandler } from './upgrades/sync-catalog-ids'
import { WebhookHandler } from './webhooks/webhook'

/** Every registered worker (v1 `registerWorkers()`), constructed fresh per queue instance.
 * Single-message workers default to the streaming flow; handlers declare `flow` only to
 * deviate (or, like RunMigrationsHandler, to pin a load-bearing default). */
export function buildHandlers(): ReadonlyArray<HandlerFor<StorageQueues>> {
  return [
    new WebhookHandler(),
    new PurgeCdnCacheHandler(),
    new ObjectAdminDeleteHandler(),
    new ObjectAdminDeleteAllBeforeHandler(),
    new ObjectAdminDeleteByPrefixHandler(),
    new ObjectAdminDeleteBatchHandler(),
    new BackupObjectHandler(),
    new RunMigrationsHandler(),
    new ResetMigrationsHandler(),
    new JwksCreateSigningSecretHandler(),
    new JwksRollUrlSigningKeyHandler(),
    new ReconcileIcebergCatalogHandler(),
    new ReclaimIcebergShardSlotsHandler(),
    new DeleteIcebergResourcesHandler(),
    new SyncCatalogIdsHandler(),
    new BucketCreatedHandler(),
    new BucketDeletedHandler(),
    new MoveJobsV10ToV12Handler(),
    new MoveJobsV12ToV10Handler(),
    new MoveJobsV10ToSqsHandler(),
    new ReplayDeadLettersHandler(),
    ...(!getConfig().storageLifecyclePaused
      ? [new LifecycleTenantRunHandler(), new LifecycleBucketRunHandler()]
      : []),
  ]
}
