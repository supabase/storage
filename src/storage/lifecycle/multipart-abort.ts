import { createConcurrencyLimiter } from '@internal/concurrency'
import { StorageBackendError } from '@internal/errors'
import { isMissingBackendMultipartUpload } from '../backend/adapter'
import { LIFECYCLE_DEFAULT_MULTIPART_ABORT_CONCURRENCY } from '../schemas/lifecycle'
import type { Storage } from '../storage'

export interface LifecycleMultipartUploadTarget {
  bucketId: string
  /** Object key from `storage.s3_multipart_uploads.key`. */
  key: string
  uploadId: string
  /** Version from `storage.s3_multipart_uploads.version`; must match the live upload's physical key. */
  version: string
}

export interface AbortLifecycleMultipartUploadsInput<
  T extends LifecycleMultipartUploadTarget = LifecycleMultipartUploadTarget,
> {
  storage: {
    backend: Pick<Storage['backend'], 'abortMultipartUpload'>
    location: Storage['location']
  }
  tenantId: string
  uploads: readonly T[]
  signal: AbortSignal
  concurrency?: number
}

export interface AbortLifecycleMultipartUploadsResult<
  T extends LifecycleMultipartUploadTarget = LifecycleMultipartUploadTarget,
> {
  /**
   * Backend has no open upload at this key and version (aborted now, already absent via S3 404
   * NoSuchUpload, or completed). Do not infer reclaimed parts/bytes from this list alone.
   */
  aborted: T[]
  /** Abort failed due to a backend, transport, or location error (not caller cancellation). */
  failed: T[]
  /**
   * Skipped before dispatch or interrupted in flight because `signal` fired.
   * Interrupted uploads may already be gone on the backend; retrying is safe.
   * A batch is complete only when both `failed` and `cancelled` are empty.
   */
  cancelled: T[]
  /** First failure message in input order; otherwise the cancellation reason when any upload was cancelled. */
  error?: string
}

type AbortOutcome =
  | { status: 'ABORTED' }
  | { status: 'FAILED'; error: string }
  | { status: 'CANCELLED' }

/**
 * Aborts a batch of multipart uploads with bounded concurrency.
 *
 * Cancellation is cooperative: once `signal` fires, queued uploads are skipped as slots free,
 * and the returned promise resolves only after already-dispatched calls settle.
 */
export async function abortLifecycleMultipartUploads<T extends LifecycleMultipartUploadTarget>({
  storage,
  tenantId,
  uploads,
  signal,
  concurrency = LIFECYCLE_DEFAULT_MULTIPART_ABORT_CONCURRENCY,
}: AbortLifecycleMultipartUploadsInput<T>): Promise<AbortLifecycleMultipartUploadsResult<T>> {
  const limit = createConcurrencyLimiter(concurrency)
  if (uploads.length === 0) {
    return { aborted: [], failed: [], cancelled: [] }
  }
  if (signal.aborted) {
    return { aborted: [], failed: [], cancelled: [...uploads], error: errorMessage(signal.reason) }
  }

  const rootLocation = storage.location.getRootLocation()

  async function abortOne(upload: T): Promise<AbortOutcome> {
    if (signal.aborted) {
      return { status: 'CANCELLED' }
    }
    try {
      const keyLocation = storage.location.getKeyLocation({
        tenantId,
        bucketId: upload.bucketId,
        objectName: upload.key,
      })
      await storage.backend.abortMultipartUpload(
        rootLocation,
        keyLocation,
        upload.uploadId,
        upload.version,
        { signal }
      )
      return { status: 'ABORTED' }
    } catch (err) {
      if (isMissingBackendMultipartUpload(err)) {
        return { status: 'ABORTED' }
      }
      if (isCallerAbort(err, signal)) {
        return { status: 'CANCELLED' }
      }
      return { status: 'FAILED', error: errorMessage(err) }
    }
  }

  const outcomes = await Promise.all(uploads.map((upload) => limit(() => abortOne(upload))))

  const aborted: T[] = []
  const failed: T[] = []
  const cancelled: T[] = []
  let error: string | undefined

  outcomes.forEach((outcome, index) => {
    const upload = uploads[index]
    if (outcome.status === 'ABORTED') {
      aborted.push(upload)
    } else if (outcome.status === 'FAILED') {
      failed.push(upload)
      error ??= outcome.error
    } else {
      cancelled.push(upload)
    }
  })

  if (cancelled.length > 0) error ??= errorMessage(signal.reason)
  return { aborted, failed, cancelled, error }
}

function isCallerAbort(error: unknown, signal: AbortSignal): boolean {
  if (!signal.aborted) return false
  if (error === signal.reason) return true
  const cause = error instanceof StorageBackendError ? error.getOriginalError() : error
  return (
    cause === signal.reason ||
    (cause instanceof Error && cause.name === 'AbortError' && cause.cause === signal.reason)
  )
}

function errorMessage(error: unknown): string {
  if (error == null) return 'Unknown error'
  if (typeof error === 'object') {
    const { message, code, name } = error as {
      message?: unknown
      code?: unknown
      name?: unknown
    }
    if (typeof message === 'string' && message.length > 0) return message
    if (typeof code === 'string' && code.length > 0) return code
    if (typeof name === 'string' && name.length > 0) return name
    return 'Unknown error'
  }
  if (typeof error === 'function') return 'Unknown error'
  return String(error) || 'Unknown error'
}
