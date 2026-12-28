import { randomUUID } from 'node:crypto'
import {
  DeleteObjectCommand,
  GetObjectCommand,
  ListObjectsV2Command,
  PutObjectCommand,
  S3Client,
} from '@aws-sdk/client-s3'
import { ERRORS } from '@internal/errors'
import { Lock, Locker, RequestRelease } from '@tus/server'
import { LockNotifier } from './postgres-locker'

export interface S3LockerOptions {
  s3Client: S3Client
  bucket: string
  notifier: LockNotifier
  keyPrefix?: string
  lockTtlMs?: number
  renewalIntervalMs?: number
  maxRetries?: number
  retryDelayMs?: number
  logger?: Pick<Console, 'log' | 'warn' | 'error'>
}

interface LockMetadata {
  lockId: string
  ownerId: string
  expiresAt: number
  createdAt: number
  renewedAt: number
}

interface LockLease {
  ownerId: string
  etag?: string
  expiresAt: number
  monotonicExpiresAt: number
}

type LockerError = {
  name?: string
  message?: string
  $metadata?: {
    httpStatusCode?: number
  }
}

export class S3Locker implements Locker {
  private readonly s3Client: S3Client
  private readonly bucket: string
  private readonly keyPrefix: string
  private readonly lockTtlMs: number
  private readonly renewalIntervalMs: number
  private readonly maxRetries: number
  private readonly retryDelayMs: number
  private readonly logger: Pick<Console, 'log' | 'warn' | 'error'>
  private readonly notifier: LockNotifier

  constructor(options: S3LockerOptions) {
    this.s3Client = options.s3Client
    this.bucket = options.bucket
    this.notifier = options.notifier
    this.keyPrefix = options.keyPrefix || 'tus-locks/'
    this.lockTtlMs = options.lockTtlMs || 30000 // 30 seconds
    this.renewalIntervalMs = options.renewalIntervalMs || 10000 // 10 seconds
    this.maxRetries = options.maxRetries || 10
    this.retryDelayMs = options.retryDelayMs || 500
    this.logger = options.logger || console

    // Validate configuration
    if (this.renewalIntervalMs >= this.lockTtlMs) {
      throw new Error('Renewal interval must be less than lock TTL')
    }
  }

  newLock(id: string): Lock {
    return new S3Lock(id, this, this.notifier)
  }

  // Internal methods for S3Lock to access properties
  getRenewalInterval(): number {
    return this.renewalIntervalMs
  }

  getLockTtl(): number {
    return this.lockTtlMs
  }

  getLogger(): Pick<Console, 'log' | 'warn' | 'error'> {
    return this.logger
  }

  async acquireLock(id: string, signal: AbortSignal): Promise<boolean> {
    const lease = await this.acquireLockLease(id, signal)
    if (!lease) {
      return false
    }

    if (signal.aborted || isLeaseExpired(lease)) {
      await this.releaseAcquiredLock(id, lease)
      return false
    }

    return true
  }

  /** @internal */
  async acquireLockLease(id: string, signal: AbortSignal): Promise<LockLease | null> {
    const lockKey = this.getLockKey(id)

    for (let attempt = 0; attempt < this.maxRetries && !signal.aborted; attempt++) {
      const lockMetadata = this.createLockMetadata(id)
      const monotonicExpiresAt = performance.now() + this.lockTtlMs

      try {
        // Try to create the lock with conditional put (IfNoneMatch)
        const response = await this.s3Client.send(
          new PutObjectCommand({
            Bucket: this.bucket,
            Key: lockKey,
            Body: JSON.stringify(lockMetadata),
            ContentType: 'application/json',
            IfNoneMatch: '*', // Only succeed if object doesn't exist
            Metadata: {
              lockId: id,
              expiresAt: lockMetadata.expiresAt.toString(),
            },
          })
        )
        return {
          ownerId: lockMetadata.ownerId,
          etag: response.ETag,
          expiresAt: lockMetadata.expiresAt,
          monotonicExpiresAt,
        }
      } catch (error: unknown) {
        if (signal.aborted) {
          return null
        }

        // If lock already exists, check if it's expired or zombie
        if (hasErrorName(error, 'PreconditionFailed') || getHttpStatusCode(error) === 412) {
          const isExpired = await this.checkAndCleanupExpiredLock(lockKey, signal)
          await this.notifier.release(id)

          if (isExpired) {
            continue // Retry acquisition after cleanup
          }

          // Lock exists and is valid, request release and wait before retrying
          if (attempt < this.maxRetries - 1) {
            await this.sleep(this.retryDelayMs * (attempt + 1), signal)
          }
          continue
        }

        this.logger.error(`Lock acquisition failed for ${id}:`, getErrorMessage(error))
        throw error
      }
    }

    return null
  }

  async renewLockLease(
    id: string,
    signal: AbortSignal,
    previousLease: LockLease
  ): Promise<LockLease | null> {
    const lockKey = this.getLockKey(id)
    const requestOptions = { abortSignal: signal }

    try {
      // Get current lock to verify ownership
      const response = await this.s3Client.send(
        new GetObjectCommand({
          Bucket: this.bucket,
          Key: lockKey,
        }),
        requestOptions
      )

      if (!response.Body) {
        return null
      }

      const body = await response.Body.transformToString()
      const currentLock: LockMetadata = JSON.parse(body)

      if (
        id !== currentLock.lockId ||
        currentLock.ownerId !== previousLease.ownerId ||
        !response.ETag
      ) {
        return null
      }

      // Update expiration time
      const now = Date.now()
      const monotonicNow = performance.now()
      const nextExpiresAt = now + this.lockTtlMs
      // Bound monotonic expiry by the wall-clock advance so a rollback cannot extend the local
      // watchdog past the stored lease if the clock recovers. Cumulative backward steps exceeding
      // half a renewal interval fail closed to avoid spinning renewals with shrinking headroom.
      const monotonicExpiresAt = Math.min(
        monotonicNow + this.lockTtlMs,
        previousLease.monotonicExpiresAt + (nextExpiresAt - previousLease.expiresAt)
      )
      const minRemainingTtl = this.lockTtlMs - this.renewalIntervalMs / 2
      if (
        isLeaseExpired(previousLease, now, monotonicNow) ||
        nextExpiresAt < previousLease.expiresAt ||
        monotonicExpiresAt - monotonicNow < minRemainingTtl
      ) {
        return null
      }
      const updatedLock: LockMetadata = {
        ...currentLock,
        expiresAt: nextExpiresAt,
        renewedAt: now,
      }

      // Update the lock with new expiration (if it exists)
      const putResponse = await this.s3Client.send(
        new PutObjectCommand({
          Bucket: this.bucket,
          Key: lockKey,
          Body: JSON.stringify(updatedLock),
          IfMatch: response.ETag,
          ContentType: 'application/json',
          Metadata: {
            lockId: id,
            expiresAt: updatedLock.expiresAt.toString(),
          },
        }),
        requestOptions
      )
      return {
        ownerId: previousLease.ownerId,
        etag: putResponse.ETag,
        expiresAt: updatedLock.expiresAt,
        monotonicExpiresAt,
      }
    } catch (error: unknown) {
      if (hasErrorName(error, 'NoSuchKey') || hasErrorName(error, 'PreconditionFailed')) {
        return null
      }
      throw error
    }
  }

  async releaseLock(id: string, etag?: string): Promise<void> {
    await this.deleteLock(this.getLockKey(id), etag)
  }

  async releaseOwnedLock(id: string, ownerId: string): Promise<void> {
    const key = this.getLockKey(id)
    try {
      // A renewal may have committed even if its acknowledgement was aborted.
      const response = await this.s3Client.send(
        new GetObjectCommand({ Bucket: this.bucket, Key: key })
      )
      if (!response.Body) return
      const current: LockMetadata = JSON.parse(await response.Body.transformToString())
      if (response.ETag && current.lockId === id && current.ownerId === ownerId) {
        await this.deleteLock(key, response.ETag)
      }
    } catch (error) {
      if (!hasErrorName(error, 'NoSuchKey')) throw error
    }
  }

  private async deleteLock(lockKey: string, etag?: string): Promise<void> {
    try {
      await this.s3Client.send(
        new DeleteObjectCommand({
          Bucket: this.bucket,
          Key: lockKey,
          ...(etag ? { IfMatch: etag } : {}),
        })
      )
    } catch (error: unknown) {
      // If lock doesn't exist or was already replaced by another owner, that's fine
      const isNotFound =
        hasErrorName(error, 'NoSuchKey') ||
        (getHttpStatusCode(error) === 404 && !hasErrorName(error, 'NoSuchBucket'))
      const isPreconditionFailed =
        Boolean(etag) &&
        (hasErrorName(error, 'PreconditionFailed') || getHttpStatusCode(error) === 412)
      if (!isNotFound && !isPreconditionFailed) {
        throw error
      }
    }
  }

  /** @internal */
  async releaseAcquiredLock(id: string, lease: LockLease): Promise<void> {
    // Without an ETag, a delayed DELETE could remove the next holder's lock.
    if (!lease.etag || isLeaseExpired(lease)) {
      return
    }

    await this.releaseLock(id, lease.etag).catch((error) => {
      this.logger.error('Failed to release S3 lock:', error)
    })
  }

  public async cleanupZombieLocks(): Promise<void> {
    try {
      let continuationToken: string | undefined

      do {
        const response = await this.s3Client.send(
          new ListObjectsV2Command({
            Bucket: this.bucket,
            Prefix: this.keyPrefix,
            ContinuationToken: continuationToken,
            MaxKeys: 1000,
          })
        )

        if (response.Contents) {
          // Check each lock for expiration
          for (const object of response.Contents) {
            if (!object.Key) continue

            try {
              const lockResponse = await this.s3Client.send(
                new GetObjectCommand({
                  Bucket: this.bucket,
                  Key: object.Key,
                })
              )

              if (lockResponse.Body) {
                const body = await lockResponse.Body.transformToString()
                const lockMetadata: LockMetadata = JSON.parse(body)

                // Check if lock has expired
                if (lockResponse.ETag && Date.now() > lockMetadata.expiresAt) {
                  await this.deleteLock(object.Key, lockResponse.ETag)
                }
              }
            } catch (error: unknown) {
              if (!hasErrorName(error, 'NoSuchKey')) {
                this.logger.warn('Failed to clean up S3 lock:', getSafeErrorSummary(error))
              }
            }
          }
        }

        continuationToken = response.NextContinuationToken
      } while (continuationToken)
    } catch (error) {
      this.logger.error(error)
    }
  }

  private getLockKey(id: string): string {
    return `${this.keyPrefix}${id}.lock`
  }

  private createLockMetadata(lockId: string): LockMetadata {
    const now = Date.now()
    return {
      lockId,
      ownerId: randomUUID(),
      expiresAt: now + this.lockTtlMs,
      createdAt: now,
      renewedAt: now,
    }
  }

  private async checkAndCleanupExpiredLock(lockKey: string, signal: AbortSignal): Promise<boolean> {
    if (signal.aborted) {
      return false
    }

    try {
      const response = await this.s3Client.send(
        new GetObjectCommand({
          Bucket: this.bucket,
          Key: lockKey,
        })
      )

      if (!response.Body) {
        return true // Lock doesn't exist, can proceed
      }

      const body = await response.Body.transformToString()
      const lockMetadata: LockMetadata = JSON.parse(body)

      // Check if lock has expired
      if (Date.now() > lockMetadata.expiresAt) {
        if (!response.ETag) return false
        await this.deleteLock(lockKey, response.ETag)
        return true
      }

      return false // Lock is still valid
    } catch (error: unknown) {
      if (hasErrorName(error, 'NoSuchKey')) {
        return true // Lock doesn't exist
      }
      throw error
    }
  }

  private sleep(ms: number, signal: AbortSignal): Promise<void> {
    return new Promise((resolve, reject) => {
      if (signal.aborted) {
        reject(new Error('Aborted'))
        return
      }

      const timeout = setTimeout(resolve, ms)
      const onAbort = () => {
        clearTimeout(timeout)
        signal.removeEventListener('abort', onAbort)
        reject(new Error('Aborted'))
      }
      signal.addEventListener('abort', onAbort, { once: true })
    })
  }
}

function hasErrorName(error: unknown, name: string): error is LockerError {
  return !!error && typeof error === 'object' && 'name' in error && error.name === name
}

function getHttpStatusCode(error: unknown): number | undefined {
  if (!error || typeof error !== 'object') {
    return undefined
  }

  return (error as LockerError).$metadata?.httpStatusCode
}

function getErrorMessage(error: unknown): string {
  if (error instanceof Error) {
    return error.message
  }

  if (error && typeof error === 'object' && typeof (error as LockerError).message === 'string') {
    return (error as LockerError).message as string
  }

  return String(error)
}

function getSafeErrorSummary(error: unknown): string {
  const name =
    error &&
    typeof error === 'object' &&
    'name' in error &&
    typeof error.name === 'string' &&
    error.name.length > 0
      ? error.name
      : 'UnknownError'
  const statusCode = getHttpStatusCode(error)
  return statusCode !== undefined ? `${name} (HTTP ${statusCode})` : name
}

function isLeaseExpired(
  lease: LockLease,
  now: number = Date.now(),
  monotonicNow: number = performance.now()
): boolean {
  return now >= lease.expiresAt || monotonicNow >= lease.monotonicExpiresAt
}

export class S3Lock implements Lock {
  private renewalTimer?: NodeJS.Timeout
  private expiryTimer?: NodeJS.Timeout
  private renewalAbortController?: AbortController
  private lease?: LockLease
  private removeListeners?: () => void

  constructor(
    private readonly id: string,
    private readonly locker: S3Locker,
    private readonly notifier: LockNotifier
  ) {}

  async lock(stopSignal: AbortSignal, cancelReq: RequestRelease): Promise<void> {
    const lease = await this.locker.acquireLockLease(this.id, stopSignal)
    if (!lease) {
      throw ERRORS.LockTimeout()
    }

    if (stopSignal.aborted || isLeaseExpired(lease)) {
      await this.locker.releaseAcquiredLock(this.id, lease)
      throw ERRORS.LockTimeout()
    }

    const onRelease = () => {
      void this.cancelRequest(cancelReq)
    }
    const onAbort = () => this.cleanup()
    this.notifier.onRelease(this.id, onRelease)
    stopSignal.addEventListener('abort', onAbort, { once: true })
    this.removeListeners = () => {
      this.notifier.unsubscribe(this.id, onRelease)
      stopSignal.removeEventListener('abort', onAbort)
    }

    this.startRenewal(lease, cancelReq)
  }

  async unlock(): Promise<void> {
    const lease = this.lease
    if (!lease) {
      return
    }

    this.lease = undefined
    this.cleanup()

    try {
      if (lease.etag) {
        await this.locker.releaseLock(this.id, lease.etag)
      } else {
        await this.locker.releaseOwnedLock(this.id, lease.ownerId)
      }
    } catch (error) {
      this.locker.getLogger().error('Failed to release S3 lock:', error)
    }
  }

  private startRenewal(lease: LockLease, cancelReq: RequestRelease): void {
    this.stopRenewal()
    const abortController = new AbortController()
    this.renewalAbortController = abortController
    this.armLeaseTimers(lease, abortController.signal, cancelReq)
  }

  private armLeaseTimers(lease: LockLease, signal: AbortSignal, cancelReq: RequestRelease): void {
    this.lease = lease
    clearTimeout(this.expiryTimer)

    const lockTtl = this.locker.getLockTtl()
    const renewalInterval = this.locker.getRenewalInterval()
    const remainingTtl = Math.max(
      0,
      Math.min(lease.expiresAt - Date.now(), lease.monotonicExpiresAt - performance.now())
    )
    const renewalDelay = Math.max(0, remainingTtl - (lockTtl - renewalInterval))

    this.expiryTimer = setTimeout(() => {
      this.expiryTimer = undefined
      this.stopRenewal()
      this.locker.getLogger().warn('S3 lock lease expired before renewal completed')
      void this.cancelRequest(cancelReq)
    }, remainingTtl)

    this.renewalTimer = setTimeout(() => {
      this.renewalTimer = undefined
      void this.runRenewal(lease, signal, cancelReq)
    }, renewalDelay)
  }

  private async runRenewal(
    previousLease: LockLease,
    signal: AbortSignal,
    cancelReq: RequestRelease
  ): Promise<void> {
    let renewedLease: LockLease | null = null
    if (!isLeaseExpired(previousLease)) {
      try {
        this.lease = { ...previousLease, etag: undefined }
        renewedLease = await this.locker.renewLockLease(this.id, signal, previousLease)
      } catch (error) {
        if (signal.aborted) {
          return
        }
        this.stopRenewal()
        this.locker.getLogger().error('Failed to renew S3 lock:', getSafeErrorSummary(error))
        await this.cancelRequest(cancelReq)
        return
      }
    }

    if (signal.aborted) {
      return
    }

    if (!renewedLease || isLeaseExpired(previousLease)) {
      this.stopRenewal()
      this.locker.getLogger().warn('Failed to renew S3 lock, lock may have been stolen or expired')
      await this.cancelRequest(cancelReq)
      return
    }

    this.armLeaseTimers(renewedLease, signal, cancelReq)
  }

  private async cancelRequest(cancelReq: RequestRelease): Promise<void> {
    try {
      await cancelReq()
    } catch (error) {
      this.locker
        .getLogger()
        .error('Failed to cancel request for S3 lock:', getSafeErrorSummary(error))
    }
  }

  private stopRenewal(): void {
    if (this.renewalTimer) {
      clearTimeout(this.renewalTimer)
      this.renewalTimer = undefined
    }
    if (this.expiryTimer) {
      clearTimeout(this.expiryTimer)
      this.expiryTimer = undefined
    }
    if (this.renewalAbortController) {
      this.renewalAbortController.abort()
      this.renewalAbortController = undefined
    }
  }

  private cleanup(): void {
    this.stopRenewal()
    this.removeListeners?.()
    this.removeListeners = undefined
  }
}
