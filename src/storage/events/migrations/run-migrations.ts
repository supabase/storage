import { deleteTenantConfig, getTenantConfig, TenantMigrationStatus } from '@internal/database'
import {
  areMigrationsUpToDate,
  DBMigration,
  isDBMigrationName,
  lastLocalMigrationName,
  runMigrationsOnTenant,
  updateTenantMigrationsState,
} from '@internal/database/migrations'
import { ERRORS, ErrorCode, StorageBackendError } from '@internal/errors'
import { logger, logSchema } from '@internal/monitoring'
import type { BasePayload, StorageJob } from '@internal/queue'
import type { SubscribeOptions } from '@internal/queue/manager'
import { QueueHandler } from '@internal/queue/manager'
import { getConfig } from '../../../config'
import { DEDUP_TTL_1H, storageEvent } from '../base'
import { migrationRetry, QUEUES } from '../registry'

const { pgQueueConcurrentTasksPerQueue, queueAdapter } = getConfig()

export interface RunMigrationsPayload extends BasePayload {
  tenantId: string
  upToMigration?: keyof typeof DBMigration
}

/**
 * Worst-case wall clock for ONE migration attempt on a large tenant (~12h observed, +1h
 * headroom). Read in two places that must stay in lockstep: the handler's `consumeTimeout`
 * below, and the queue's pgboss `expireInSeconds` (registry.ts) — pgboss expiry is a hard cap
 * from `started_on` that heartbeats do NOT extend, so it must outlast a legitimate run.
 */
export const MIGRATION_MAX_RUNTIME_SECONDS = 13 * 3600

/**
 * SQS takes a delivery back twelve hours after it was received, whatever heartbeats ask for,
 * and hands it to another worker. The attempt has to give the delivery up before that, so on
 * SQS it is cut half an hour short of the limit. A migration that needs longer than this does
 * not fit in one attempt on SQS.
 */
const SQS_MAX_RUNTIME_SECONDS = 11.5 * 3600

/** How long one attempt may hold its delivery on the given queue engine. */
export const migrationAttemptLimitSeconds = (adapter: string): number =>
  adapter === 'sqs'
    ? Math.min(MIGRATION_MAX_RUNTIME_SECONDS, SQS_MAX_RUNTIME_SECONDS)
    : MIGRATION_MAX_RUNTIME_SECONDS

/** One run per tenant and target migration; `latest` is a job that names no target. */
export const migrationIdempotencyKey = (data: RunMigrationsPayload): string =>
  `migrations_${data.tenantId}_${data.upToMigration ?? 'latest'}`

export class RunMigrationsOnTenants extends storageEvent<RunMigrationsPayload>({
  type: 'RunMigrationsOnTenants',
  // The target migration is part of the key: a job sent by a newer release, for a migration
  // the tenant does not have yet, is not deduplicated against the run of an earlier release
  // in the same window.
  idempotencyKey: (data) => migrationIdempotencyKey(data),
  idempotencyTtlMs: DEDUP_TTL_1H,
  // A fleet-wide fan-out: never gated per tenant, so sending one loads no tenant config.
  disableKeys: () => [],
  // v1: never runs in-process; skipped when the queue is disabled.
  allowSync: false,
}) {}

export class RunMigrationsHandler extends QueueHandler(RunMigrationsOnTenants) {
  // An instance field (not a module-level const): deferred to construction, like `options`
  // below, rather than evaluated at import time — safe regardless of import order relative to
  // `../registry`.
  private readonly retryPolicy = migrationRetry(QUEUES.runMigrations)
  override readonly options: SubscribeOptions = {
    prefetch: pgQueueConcurrentTasksPerQueue,
    parallelism: pgQueueConcurrentTasksPerQueue,
    // A migration may hold its delivery for hours. The batched flow would gate every other
    // tenant's settle and the next pull behind the slowest run in its batch; streaming keeps
    // pulling around the busy lane. Also the default for single-message workers, pinned
    // here because it is load-bearing, not a throughput choice.
    flow: 'streaming',
    // Renews the lease of active jobs (pg-boss touch, SQS visibility) so the queue's short
    // liveness window (registry.ts: it bounds crash takeover, not run length) never fires
    // on a live run.
    heartbeatIntervalMs: 60_000,
    // The hard per-attempt bound heartbeatIntervalMs requires: past it the invocation's
    // signal aborts and the delivery counts as a failed attempt, redelivered after the retry
    // backoff.
    consumeTimeout: migrationAttemptLimitSeconds(queueAdapter) * 1000,
  }

  async handle(ctx: StorageJob<RunMigrationsPayload>): Promise<void> {
    const { data } = ctx.message
    const tenantId = data.tenant.ref
    const { sbReqId, upToMigration: requested } = data

    // During a rollout a worker on an older release can pick up a job from a newer one.
    // Fail it without touching tenant state so a retry can land on a worker that knows the migration.
    if (requested && !isDBMigrationName(requested)) {
      logSchema.warning(logger, `[Migrations] job targets an unknown migration, retrying`, {
        type: 'migrations',
        project: tenantId,
        sbReqId,
        metadata: JSON.stringify({ upToMigration: requested }),
      })
      throw ERRORS.InternalError(undefined, `Migration ${requested} is unknown to this release`)
    }

    const latest = await lastLocalMigrationName()
    const upToMigration =
      requested && DBMigration[requested] < DBMigration[latest] ? requested : latest

    // The attempt limit only gives the delivery up: the run below is not interrupted. Say so,
    // because the redelivery then finds the tenant locked and is acked as done.
    const onAbort = () => {
      const { reason } = ctx.signal
      if (!(reason instanceof DOMException) || reason.name !== 'TimeoutError') return
      logSchema.warning(
        logger,
        `[Migrations] run for tenant ${tenantId} outlived its attempt limit, delivery given up`,
        {
          type: 'migrations',
          project: tenantId,
          sbReqId,
          metadata: JSON.stringify({
            queueAdapter,
            limitSeconds: migrationAttemptLimitSeconds(queueAdapter),
          }),
        }
      )
    }
    ctx.signal.addEventListener('abort', onAbort, { once: true })

    try {
      await this.migrate(ctx, upToMigration)
    } finally {
      ctx.signal.removeEventListener('abort', onAbort)
    }
  }

  private async migrate(
    ctx: StorageJob<RunMigrationsPayload>,
    upToMigration: keyof typeof DBMigration
  ): Promise<void> {
    const { data, attempt } = ctx.message
    const tenantId = data.tenant.ref
    const { sbReqId } = data

    deleteTenantConfig(tenantId)
    const tenant = await getTenantConfig(tenantId)

    const migrationsUpToDate = await areMigrationsUpToDate(tenantId)

    if (migrationsUpToDate) {
      return
    }

    try {
      logSchema.info(logger, `[Migrations] running for tenant ${tenantId}`, {
        type: 'migrations',
        project: tenantId,
        sbReqId,
      })
      await runMigrationsOnTenant({
        databaseUrl: tenant.databaseUrl,
        tenantId,
        waitForLock: false,
        upToMigration,
      })
      await updateTenantMigrationsState(tenantId, {
        migration: upToMigration,
        state: TenantMigrationStatus.COMPLETED,
      })

      logSchema.info(logger, `[Migrations] completed for tenant ${tenantId}`, {
        type: 'migrations',
        project: tenantId,
        sbReqId,
      })
    } catch (e) {
      if (e instanceof StorageBackendError && e.code === ErrorCode.LockTimeout) {
        logSchema.info(logger, `[Migrations] lock timeout for tenant ${tenantId}`, {
          type: 'migrations',
          project: tenantId,
          sbReqId,
        })
        return
      }

      logSchema.error(logger, `[Migrations] failed for tenant ${tenantId}`, {
        type: 'migrations',
        error: e,
        project: tenantId,
        sbReqId,
      })

      // v1: retryCount === retryLimit ⇒ FAILED_STALE. A message's `attempt` counts deliveries
      // (attempt - 1 === retryCount), so the last budgeted delivery is maxAttempts.
      if (attempt >= this.retryPolicy.maxAttempts) {
        await updateTenantMigrationsState(tenantId, { state: TenantMigrationStatus.FAILED_STALE })
      } else {
        await updateTenantMigrationsState(tenantId, { state: TenantMigrationStatus.FAILED })
      }

      // v1 worked around the fork letting a created + retry job coexist per singleton key
      // (`deleteIfActiveExists`). v12's `exclusive` unique index spans created..active, so
      // that state is unrepresentable and the workaround is gone.
      throw e
    }
  }
}
