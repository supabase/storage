import { defineQueues, type QueueMapOf, queue, type RetryPolicy } from '@internal/queue/manager'
import {
  LIFECYCLE_BUCKET_LIVENESS_TIMEOUT_MS,
  LIFECYCLE_BUCKET_MAX_DELIVERY_MS,
  LIFECYCLE_TENANT_LEASE_MS,
} from '../lifecycle/timings'
import { LONG_JOB_EXPIRE_SECONDS } from './base'
import { PurgeCdnCache } from './cdn/purge-cdn-cache'
import { ReplayDeadLetters } from './dead-letters/replay-dead-letters'
import { DeleteIcebergResources } from './iceberg/delete-iceberg-resources'
import { ReclaimIcebergShardSlots } from './iceberg/reclaim-shard-slots'
import { ReconcileIcebergCatalog } from './iceberg/reconcile-catalog'
import { JwksCreateSigningSecret } from './jwks/jwks-create-signing-secret'
import { JwksRollUrlSigningKey } from './jwks/jwks-roll-url-signing-key'
import { BucketCreatedEvent } from './lifecycle/bucket-created'
import { BucketDeleted } from './lifecycle/bucket-deleted'
import { LifecycleBucketRun } from './lifecycle-rules/bucket-run'
import { LifecycleTenantRun } from './lifecycle-rules/tenant-run'
import { ResetMigrationsOnTenant } from './migrations/reset-migrations'
import { MIGRATION_MAX_RUNTIME_SECONDS, RunMigrationsOnTenants } from './migrations/run-migrations'
import { BackupObjectEvent } from './objects/backup-object'
import { ObjectAdminDelete } from './objects/object-admin-delete'
import { ObjectAdminDeleteAllBefore } from './objects/object-admin-delete-all-before'
import { ObjectAdminDeleteBatch } from './objects/object-admin-delete-batch'
import { ObjectAdminDeleteByPrefix } from './objects/object-admin-delete-by-prefix'
import { MoveJobsV10ToV12, MoveJobsV12ToV10 } from './upgrades/move-jobs'
import { MoveJobsV10ToSqs } from './upgrades/move-jobs-sqs'
import { SyncCatalogIds } from './upgrades/sync-catalog-ids'
import { Webhook } from './webhooks/webhook'

/**
 * The queue names: v1 queue names with colons hyphenated (pg-boss v12 forbids `:`).
 * Webhook-facing `event.type` strings are an external contract and are NOT affected, only
 * internal queue naming changes.
 */
export const QUEUES = {
  webhooks: 'webhooks',
  objectAdminDelete: 'object-admin-delete',
  objectAdminDeleteAllBefore: 'object-admin-delete-all-before',
  objectAdminDeleteBatch: 'object-admin-delete-batch',
  objectAdminDeleteByPrefix: 'object-admin-delete-by-prefix',
  backupObject: 'backup-object',
  runMigrations: 'tenants-migrations-v2',
  resetMigrations: 'tenants-migrations-reset-v2',
  jwksCreateSigningSecret: 'tenants-jwks-create-v2',
  jwksRollUrlSigningKey: 'tenants-jwks-roll-url-signing-key-v1',
  reconcileIcebergCatalog: 'reconcile-iceberg-catalog',
  reclaimIcebergShardSlots: 'reclaim-iceberg-shard-slots',
  deleteIcebergResources: 'delete-iceberg-resources',
  syncCatalogIds: 'sync-iceberg-catalog-ids',
  bucketCreated: 'bucket-created',
  bucketDeleted: 'bucket-deleted',
  purgeCdnCache: 'cdn-purge-cache',
  lifecycleTenantRun: 'lifecycle-tenant-run-v1',
  lifecycleBucketRun: 'lifecycle-bucket-run-v1',
  moveJobsV10ToV12: 'move-jobs-v10-to-v12',
  moveJobsV12ToV10: 'move-jobs-v12-to-v10',
  moveJobsV10ToSqs: 'move-jobs-v10-to-sqs',
  replayDeadLetters: 'replay-dead-letters',
} as const

export const deadLetterQueueOf = <T extends string>(name: T): `${T}-dead-letter` =>
  `${name}-dead-letter`

/**
 * v1's global retry posture (retryLimit 20 with exponential backoff): worker queues that
 * declared nothing. The delay doubles from 1s and is capped at about 9 hours, so a message
 * is retried over roughly 2.3 days before it is dead-lettered: long enough to ride out a
 * webhook receiver or object-store outage.
 */
export const defaultRetry = (name: string): RetryPolicy => ({
  maxAttempts: 21,
  backoff: 'exponential',
  backoffMs: 1_000,
  maxBackoffMs: 32_768_000,
  deadLetter: deadLetterQueueOf(name),
})

/** The system-event posture (v1 retryLimit 3, retryDelay 5): migration resets, jwks, iceberg. */
export const systemRetry = (name: string): RetryPolicy => ({
  maxAttempts: 4,
  backoffMs: 5_000,
  deadLetter: deadLetterQueueOf(name),
})

/**
 * Tenant migrations. A fleet fan-out names the migration it targets, and a worker on an older
 * release fails a job whose target it does not know (see RunMigrationsHandler). The retries
 * have to outlast a rollout, so that the job is still there when a worker of the new release
 * can take it: the delay doubles from 5s up to 5 minutes, about 20 minutes over ten attempts.
 */
export const migrationRetry = (name: string): RetryPolicy => ({
  maxAttempts: 10,
  backoff: 'exponential',
  backoffMs: 5_000,
  maxBackoffMs: 300_000,
  deadLetter: deadLetterQueueOf(name),
})

/** v1 ReclaimIcebergShardSlots: retryLimit 3, retryDelay 30. */
export const reclaimRetry = (name: string): RetryPolicy => ({
  maxAttempts: 4,
  backoffMs: 30_000,
  deadLetter: deadLetterQueueOf(name),
})

/** v1 BackupObjectEvent: retryLimit 5, retryDelay 5. */
export const backupRetry = (name: string): RetryPolicy => ({
  maxAttempts: 6,
  backoffMs: 5_000,
  deadLetter: deadLetterQueueOf(name),
})

/**
 * CDN purges. Smart CDN V2 has no other invalidation signal, so a purge that is dead-lettered
 * leaves stale bytes cached until someone replays it. Its failures are the purge endpoint being
 * unreachable or deploying, which clears in seconds to minutes, so the delay starts short and
 * is capped low (2s, doubling to 2 minutes): a purge is retried often for hours rather than
 * rarely for days. Jittered, so a backlog parked by an outage does not return to the endpoint
 * as one burst.
 *
 * 120 attempts is about three hours of retries (jitter shortens each delay by a quarter on
 * average) before the message is dead-lettered. On an SQS queue in `verify` provisioning the
 * queue's `maxReceiveCount` is set outside this code (the storage-api Pulumi stack), and must
 * match `maxAttempts`.
 */
const purgeRetry = (name: string): RetryPolicy => ({
  maxAttempts: 120,
  backoff: 'exponential',
  backoffMs: 2_000,
  maxBackoffMs: 120_000,
  jitter: true,
  deadLetter: deadLetterQueueOf(name),
})

/**
 * Backend cleanup (deleting object content whose metadata is gone). Its failures are mostly
 * the object store throttling (S3 `SlowDown`), which takes minutes to clear, and a retry that
 * comes back within seconds only adds to the load on the throttled prefix. So the delay
 * starts at 30s and doubles up to 6 hours, and is jittered: one backend call fails a whole
 * batch of messages, which must not all come back at the same moment.
 *
 * The same 21 attempts as {@link defaultRetry}, so an SQS queue's `maxReceiveCount` (set
 * outside this code in `verify` provisioning) stays valid. A message is dead-lettered after
 * about 2 days on average (at least 1.4, at most 2.9); its first six retries take 15 to 30
 * minutes, where the default spends about one.
 */
const cleanupRetry = (name: string): RetryPolicy => ({
  maxAttempts: 21,
  backoff: 'exponential',
  backoffMs: 30_000,
  maxBackoffMs: 6 * 60 * 60_000,
  jitter: true,
  deadLetter: deadLetterQueueOf(name),
})

/**
 * Dead-letter replay rounds. A replay is a chain of rounds, and a round that runs out of
 * attempts ends it. Rounds fail on outages (the database or SQS unreachable, throttling), so
 * the retries cover about as long as a default replay runs: the delay doubles from 5s up to 10
 * minutes, about 50 minutes over 12 attempts. That cannot keep a shorter replay alive: a round
 * that comes back after its replay's deadline moves nothing and ends it.
 *
 * Each retry measures the queue again before it moves anything, and starts from what the
 * replay has counted. A redrive that moves some dead letters and then fails reports them
 * instead of failing, so a retry never takes them from the replay's limit a second time.
 *
 * On SQS in `verify` provisioning the queue's `maxReceiveCount` is set outside this code, and
 * must match `maxAttempts`.
 */
const replayRetry = (name: string): RetryPolicy => ({
  maxAttempts: 12,
  backoff: 'exponential',
  backoffMs: 5_000,
  maxBackoffMs: 10 * 60_000,
  deadLetter: deadLetterQueueOf(name),
})

/** Retry a lifecycle delivery once; the scheduler handles later recovery. */
const lifecycleRetry = (name: string): RetryPolicy => ({
  maxAttempts: 2,
  backoffMs: 30_000,
  deadLetter: deadLetterQueueOf(name),
})

/** A dead-letter queue: v1 gave DLQs a 30-day window for inspection. SQS keeps a message 14
 * days at most, which is what every SQS queue is created with (see instance.ts). On SQS a FIFO
 * queue's dead-letter queue must be FIFO as well. */
function deadLetterQueue(options: { fifo?: boolean } = {}) {
  return queue<unknown>({
    pgboss: { retentionSeconds: 30 * 86_400, deleteAfterSeconds: 30 * 86_400 },
    ...(options.fifo ? { sqs: DEDUP } : {}),
  })
}

/**
 * SQS dedup, for the queues whose message class declares a dedup WINDOW (`idempotencyTtlMs`):
 * a FIFO queue, with SQS's fixed five-minute window whatever the declared one.
 *
 * Queues that only dedupe while a job is queued or running (pg-boss `exclusive`/`singleton`
 * with no window) stay standard on SQS: a FIFO queue would also drop a legitimate re-send for
 * five minutes after the first one finished (the next page of a delete, a second CDN purge).
 * On a standard SQS queue an idempotency key is ignored.
 */
const DEDUP = { fifo: true } as const

const TWO_HOURS = LONG_JOB_EXPIRE_SECONDS

/**
 * The storage queue registry: every v1 queue, with its policy/expiry mapped to pg-boss v12
 * vocabulary. `exclusive` (v1 `exactly_once`) queues dedupe by each message class's
 * `idempotencyKey` (v1 `singletonKey`) over its `idempotencyTtlMs` (v1 `singletonHours`).
 * Per-event middleware config (`allowSync`/`disableKeys`) lives on the bound message class
 * (see `storageEvent` in `base.ts`).
 *
 * Each queue also declares its policy here: `retry` (budget, backoff, dead-letter queue) and,
 * where the 5-minute default does not fit, `livenessTimeoutMs`: how long a delivery may go
 * without a settle or heartbeat before it is taken over. Keep it short: it bounds CRASH
 * takeover, not run length; long handlers heartbeat (`heartbeatIntervalMs`).
 */
export const storageQueues = defineQueues({
  [QUEUES.lifecycleTenantRun]: queue(LifecycleTenantRun, {
    retry: lifecycleRetry(QUEUES.lifecycleTenantRun),
    livenessTimeoutMs: LIFECYCLE_TENANT_LEASE_MS,
    pgboss: { policy: 'exclusive', expireInSeconds: LIFECYCLE_TENANT_LEASE_MS / 1000 },
  }),
  [QUEUES.lifecycleBucketRun]: queue(LifecycleBucketRun, {
    retry: lifecycleRetry(QUEUES.lifecycleBucketRun),
    livenessTimeoutMs: LIFECYCLE_BUCKET_LIVENESS_TIMEOUT_MS,
    pgboss: {
      policy: 'exclusive',
      expireInSeconds: LIFECYCLE_BUCKET_MAX_DELIVERY_MS / 1000,
    },
  }),
  [QUEUES.webhooks]: queue(Webhook, {
    retry: defaultRetry(QUEUES.webhooks),
    livenessTimeoutMs: 3 * 60_000,
    pgboss: { expireInSeconds: 30 },
  }),
  [QUEUES.objectAdminDelete]: queue(ObjectAdminDelete, {
    retry: cleanupRetry(QUEUES.objectAdminDelete),
    livenessTimeoutMs: 3 * 60_000,
    pgboss: { expireInSeconds: 30 },
  }),
  [QUEUES.objectAdminDeleteAllBefore]: queue(ObjectAdminDeleteAllBefore, {
    retry: defaultRetry(QUEUES.objectAdminDeleteAllBefore),
    livenessTimeoutMs: 3 * 60_000,
    pgboss: { policy: 'singleton', expireInSeconds: 30 },
  }),
  [QUEUES.objectAdminDeleteByPrefix]: queue(ObjectAdminDeleteByPrefix, {
    retry: defaultRetry(QUEUES.objectAdminDeleteByPrefix),
    livenessTimeoutMs: 3 * 60_000,
    pgboss: { policy: 'singleton', expireInSeconds: 30 },
  }),
  [QUEUES.objectAdminDeleteBatch]: queue(ObjectAdminDeleteBatch, {
    retry: cleanupRetry(QUEUES.objectAdminDeleteBatch),
    livenessTimeoutMs: 3 * 60_000,
    pgboss: { expireInSeconds: 30 },
  }),
  [QUEUES.backupObject]: queue(BackupObjectEvent, {
    retry: backupRetry(QUEUES.backupObject),
    livenessTimeoutMs: 10 * 60_000,
    pgboss: { policy: 'exclusive' },
  }),
  [QUEUES.runMigrations]: queue(RunMigrationsOnTenants, {
    retry: migrationRetry(QUEUES.runMigrations),
    livenessTimeoutMs: 10 * 60_000,
    // v1 carried expireInMinutes: 10 here, which expired any migration outliving it (pgboss
    // expiry is a hard cap from started_on — touch does not extend it) and let the retry ack
    // through the LockTimeout path while the real run continued unsupervised. Sized to the
    // handler's consumeTimeout instead; liveness failure is the fast detector (heartbeats,
    // see RunMigrationsHandler).
    pgboss: { policy: 'exclusive', expireInSeconds: MIGRATION_MAX_RUNTIME_SECONDS },
    sqs: DEDUP,
  }),
  [QUEUES.resetMigrations]: queue(ResetMigrationsOnTenant, {
    retry: systemRetry(QUEUES.resetMigrations),
    pgboss: { policy: 'exclusive', expireInSeconds: TWO_HOURS },
  }),
  [QUEUES.jwksCreateSigningSecret]: queue(JwksCreateSigningSecret, {
    retry: systemRetry(QUEUES.jwksCreateSigningSecret),
    pgboss: { policy: 'exclusive', expireInSeconds: TWO_HOURS },
  }),
  [QUEUES.jwksRollUrlSigningKey]: queue(JwksRollUrlSigningKey, {
    retry: systemRetry(QUEUES.jwksRollUrlSigningKey),
    pgboss: { policy: 'exclusive', expireInSeconds: TWO_HOURS },
  }),
  [QUEUES.reconcileIcebergCatalog]: queue(ReconcileIcebergCatalog, {
    retry: systemRetry(QUEUES.reconcileIcebergCatalog),
    pgboss: { policy: 'exclusive', expireInSeconds: TWO_HOURS },
    sqs: DEDUP,
  }),
  [QUEUES.reclaimIcebergShardSlots]: queue(ReclaimIcebergShardSlots, {
    retry: reclaimRetry(QUEUES.reclaimIcebergShardSlots),
    pgboss: { policy: 'exclusive', expireInSeconds: 15 * 60 },
  }),
  [QUEUES.deleteIcebergResources]: queue(DeleteIcebergResources, {
    retry: systemRetry(QUEUES.deleteIcebergResources),
    pgboss: { policy: 'exclusive', expireInSeconds: TWO_HOURS },
    sqs: DEDUP,
  }),
  [QUEUES.syncCatalogIds]: queue(SyncCatalogIds, {
    retry: systemRetry(QUEUES.syncCatalogIds),
    pgboss: { policy: 'exclusive', expireInSeconds: TWO_HOURS },
    sqs: DEDUP,
  }),
  [QUEUES.bucketCreated]: queue(BucketCreatedEvent, { retry: defaultRetry(QUEUES.bucketCreated) }),
  [QUEUES.bucketDeleted]: queue(BucketDeleted, { retry: defaultRetry(QUEUES.bucketDeleted) }),
  [QUEUES.purgeCdnCache]: queue(PurgeCdnCache, {
    retry: purgeRetry(QUEUES.purgeCdnCache),
    livenessTimeoutMs: 60_000,
    pgboss: { policy: 'exclusive' },
  }),
  // pg-boss schema-generation drains (see upgrades/move-jobs.ts). No idempotency window on
  // purpose: a move must stay re-runnable, and concurrent drains split the backlog.
  [QUEUES.moveJobsV10ToV12]: queue(MoveJobsV10ToV12, {
    retry: systemRetry(QUEUES.moveJobsV10ToV12),
    pgboss: { expireInSeconds: TWO_HOURS },
  }),
  [QUEUES.moveJobsV12ToV10]: queue(MoveJobsV12ToV10, {
    retry: systemRetry(QUEUES.moveJobsV12ToV10),
    pgboss: { expireInSeconds: TWO_HOURS },
  }),
  // The cutover drain into SQS (see upgrades/move-jobs-sqs.ts): a lane is a chain of short
  // jobs, each sending the next with a delay, so the queue must stay a standard one on SQS.
  [QUEUES.moveJobsV10ToSqs]: queue(MoveJobsV10ToSqs, {
    retry: systemRetry(QUEUES.moveJobsV10ToSqs),
    pgboss: { expireInSeconds: TWO_HOURS },
  }),
  // Dead-letter replays (see dead-letters/replay-dead-letters.ts): like the SQS move, a chain
  // of short jobs that each send the next with a delay, so the queue stays a standard one.
  [QUEUES.replayDeadLetters]: queue(ReplayDeadLetters, {
    retry: replayRetry(QUEUES.replayDeadLetters),
    pgboss: { expireInSeconds: 15 * 60 },
  }),

  // Dead-letter queues, declared so they carry the 30-day inspection window instead of the
  // adapter-wide defaults (they would otherwise be auto-provisioned on subscribe).
  [deadLetterQueueOf(QUEUES.webhooks)]: deadLetterQueue(),
  [deadLetterQueueOf(QUEUES.lifecycleTenantRun)]: deadLetterQueue(),
  [deadLetterQueueOf(QUEUES.lifecycleBucketRun)]: deadLetterQueue(),
  [deadLetterQueueOf(QUEUES.objectAdminDelete)]: deadLetterQueue(),
  [deadLetterQueueOf(QUEUES.objectAdminDeleteAllBefore)]: deadLetterQueue(),
  [deadLetterQueueOf(QUEUES.objectAdminDeleteBatch)]: deadLetterQueue(),
  [deadLetterQueueOf(QUEUES.objectAdminDeleteByPrefix)]: deadLetterQueue(),
  [deadLetterQueueOf(QUEUES.backupObject)]: deadLetterQueue(),
  [deadLetterQueueOf(QUEUES.runMigrations)]: deadLetterQueue({ fifo: true }),
  [deadLetterQueueOf(QUEUES.resetMigrations)]: deadLetterQueue(),
  [deadLetterQueueOf(QUEUES.jwksCreateSigningSecret)]: deadLetterQueue(),
  [deadLetterQueueOf(QUEUES.jwksRollUrlSigningKey)]: deadLetterQueue(),
  [deadLetterQueueOf(QUEUES.reconcileIcebergCatalog)]: deadLetterQueue({ fifo: true }),
  [deadLetterQueueOf(QUEUES.reclaimIcebergShardSlots)]: deadLetterQueue(),
  [deadLetterQueueOf(QUEUES.deleteIcebergResources)]: deadLetterQueue({ fifo: true }),
  [deadLetterQueueOf(QUEUES.syncCatalogIds)]: deadLetterQueue({ fifo: true }),
  [deadLetterQueueOf(QUEUES.bucketCreated)]: deadLetterQueue(),
  [deadLetterQueueOf(QUEUES.bucketDeleted)]: deadLetterQueue(),
  [deadLetterQueueOf(QUEUES.purgeCdnCache)]: deadLetterQueue(),
  [deadLetterQueueOf(QUEUES.moveJobsV10ToV12)]: deadLetterQueue(),
  [deadLetterQueueOf(QUEUES.moveJobsV12ToV10)]: deadLetterQueue(),
  [deadLetterQueueOf(QUEUES.moveJobsV10ToSqs)]: deadLetterQueue(),
  [deadLetterQueueOf(QUEUES.replayDeadLetters)]: deadLetterQueue(),
})

/** The declared queue map: what `HandlerFor`/`getQueue` constrain on. */
export type StorageQueues = QueueMapOf<typeof storageQueues>
