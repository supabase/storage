import { Readable } from 'node:stream'
import { ERRORS, ErrorCode, isS3Error, StorageBackendError } from '@internal/errors'
import { createAgent, InstrumentedAgent } from '@internal/http'
import { monitorStream } from '@internal/streams'
import { hasInvalidXmlCharacters } from '@internal/xml'
import {
  type DeleteObjectsOutput,
  type GetObjectRequest,
  S3Client,
  type S3ClientOptions as S3ClientConfig,
  S3ServiceError,
  type UploadProgress,
} from '@platformatic/fast-s3'
import { BackupObjectInfo, ObjectBackup } from '@storage/backend/s3/backup'
import { MAX_KEYS_PER_S3_DELETE } from '@storage/limits'
import { normalizeContentEncoding } from '@storage/validators/content-encoding'
import { getConfig } from '../../../config'
import {
  AbortMultipartUploadOptions,
  BrowserCacheHeaders,
  CopyObjectOptions,
  DeleteObjectDetailedResult,
  HeadObjectOptions,
  MAX_S3_KEY_BYTES,
  ObjectMetadata,
  ObjectResponse,
  StorageBackendAdapter,
  UploadPart,
  withOptionalVersion,
} from './../adapter'

const {
  storageS3UploadPartSize,
  storageS3UploadQueueSize,
  tracingFeatures,
  storageS3MaxSockets,
  tracingEnabled,
  storageS3RequestChecksumCalculation,
  storageS3ResponseChecksumValidation,
} = getConfig()

export const MAX_PUT_OBJECT_SIZE = 5 * 1024 * 1024 * 1024 // 5GB
const MISSING_OBJECT_CONFIRMATION_TIMEOUT_MS = 5000
const AMBIGUOUS_DELETE_ERROR_CODES = new Set([
  'InternalError',
  'ServiceUnavailable',
  'SlowDown',
  'SlowDownWrite',
  'InsufficientWriteQuorum',
  'RequestTimeout',
  'RequestTimeoutException',
  'TimeoutError',
])

type DeleteEntry = { index: number; key: string }

export interface S3ClientOptions {
  endpoint?: string
  privateAssetEndpoint?: string
  region?: string
  forcePathStyle?: boolean
  role?: string
  httpAgent?: InstrumentedAgent
  socketTimeout?: number
}

function encodeCopySource(bucket: string, key: string, version?: string | null) {
  return encodeURIComponent(`${bucket}/${withOptionalVersion(key, version)}`)
}

/**
 * S3Backend
 * Interacts with a s3-compatible file system with this S3Adapter
 */
export class S3Backend implements StorageBackendAdapter {
  client: S3Client
  private privateAssetClient: S3Client
  agent: InstrumentedAgent

  constructor(options: S3ClientOptions) {
    this.agent =
      options.httpAgent ??
      createAgent('s3_default', {
        maxSockets: storageS3MaxSockets,
      })

    if (tracingEnabled) {
      this.agent.monitor()
    }

    // Default client for API operations
    this.client = this.createS3Client({
      ...options,
      name: 's3_default',
      httpAgent: this.agent,
    })

    this.privateAssetClient = options.privateAssetEndpoint
      ? this.createS3Client({
          ...options,
          endpoint: options.privateAssetEndpoint,
          name: 's3_private_asset',
          httpAgent: this.agent,
        })
      : this.client
  }

  /**
   * Gets an object body and metadata
   * @param bucketName
   * @param key
   * @param version
   * @param headers
   * @param signal
   */
  async getObject(
    bucketName: string,
    key: string,
    version: string | null | undefined,
    headers?: BrowserCacheHeaders,
    signal?: AbortSignal
  ): Promise<ObjectResponse> {
    const input: GetObjectRequest = {
      Bucket: bucketName,
      IfMatch: headers?.ifMatch,
      IfNoneMatch: headers?.ifNoneMatch,
      Key: withOptionalVersion(key, version),
      Range: headers?.range,
    }
    if (headers?.ifModifiedSince && !Number.isNaN(Date.parse(headers.ifModifiedSince))) {
      input.IfModifiedSince = new Date(headers.ifModifiedSince)
    }
    if (headers?.ifUnmodifiedSince && !Number.isNaN(Date.parse(headers.ifUnmodifiedSince))) {
      input.IfUnmodifiedSince = new Date(headers.ifUnmodifiedSince)
    }
    const data = await this.client.getObject(input, { signal })

    return {
      metadata: {
        cacheControl: data.CacheControl || 'no-cache',
        contentEncoding: normalizeContentEncoding(data.ContentEncoding),
        mimetype: data.ContentType || 'application/octet-stream',
        eTag: data.ETag || '',
        lastModified: data.LastModified,
        contentRange: data.ContentRange,
        contentLength: data.ContentLength || 0,
        size: data.ContentLength || 0,
        httpStatusCode: data.$metadata.httpStatusCode || 200,
      },
      httpStatusCode: data.$metadata.httpStatusCode || 200,
      body: data.Body,
    }
  }

  /**
   * Uploads and store an object
   * Max 5GB
   * @param bucketName
   * @param key
   * @param version
   * @param body
   * @param contentType
   * @param cacheControl
   * @param signal
   * @param contentLength
   */
  async uploadObject(
    bucketName: string,
    key: string,
    version: string | null | undefined,
    body: Readable,
    contentType: string,
    cacheControl: string,
    signal?: AbortSignal,
    contentLength?: number,
    contentEncoding?: string
  ): Promise<ObjectMetadata> {
    if (signal?.aborted) {
      throw ERRORS.Aborted('Upload was aborted')
    }

    if (typeof contentLength !== 'number' || contentLength > MAX_PUT_OBJECT_SIZE) {
      // Use multipart when the length is unknown or exceeds S3's 5GB single-request limit.
      return this.bufferedMultipartUpload(
        bucketName,
        key,
        version,
        body,
        contentType,
        cacheControl,
        signal,
        contentEncoding
      )
    }

    // Use PutObject directly when content-length is known and within S3's single-object limit (5GB).
    // This avoids the buffering overhead of the Upload class which buffers each part in memory.
    return this.putObject(
      bucketName,
      key,
      version,
      body,
      contentType,
      cacheControl,
      signal,
      contentLength,
      contentEncoding
    )
  }

  protected async putObject(
    bucketName: string,
    key: string,
    version: string | null | undefined,
    body: Readable,
    contentType: string,
    cacheControl: string,
    signal: AbortSignal | undefined,
    contentLength: number,
    contentEncoding?: string
  ): Promise<ObjectMetadata> {
    const monitoredStream = tracingFeatures?.upload ? monitorStream(body) : undefined

    try {
      const data = await this.client.putObject(
        {
          Bucket: bucketName,
          Key: withOptionalVersion(key, version),
          Body: monitoredStream ?? body,
          ContentType: contentType,
          CacheControl: cacheControl,
          ContentEncoding: contentEncoding,
          ContentLength: contentLength,
        },
        { signal }
      )

      return {
        httpStatusCode: data.$metadata.httpStatusCode || 200,
        cacheControl,
        contentEncoding,
        eTag: data.ETag || '',
        mimetype: contentType,
        contentLength,
        // PutObject does not return LastModified; keep the fast path single-request and use the local completion time.
        lastModified: new Date(),
        size: contentLength,
        contentRange: undefined,
      }
    } catch (err) {
      monitoredStream?.destroy()
      if (isAbortError(err, signal)) {
        throw ERRORS.AbortedTerminate('Upload was aborted', err)
      }
      throw StorageBackendError.fromError(untagStreamError(err))
    }
  }

  protected async bufferedMultipartUpload(
    bucketName: string,
    key: string,
    version: string | null | undefined,
    body: Readable,
    contentType: string,
    cacheControl: string,
    signal?: AbortSignal,
    contentEncoding?: string
  ): Promise<ObjectMetadata> {
    const dataStream = tracingFeatures?.upload ? monitorStream(body) : body

    let hasUploadedBytes = false
    const onProgress = (progress: UploadProgress) => {
      if (!hasUploadedBytes && progress.loaded > 0) {
        hasUploadedBytes = true
      }
      if (tracingFeatures?.upload) {
        dataStream.emit('s3_progress', JSON.stringify(progress))
      }
    }

    try {
      const data = await this.client.upload(
        {
          Bucket: bucketName,
          Key: withOptionalVersion(key, version),
          Body: dataStream,
          ContentType: contentType,
          CacheControl: cacheControl,
          ContentEncoding: contentEncoding,
        },
        {
          partSize: storageS3UploadPartSize,
          queueSize: storageS3UploadQueueSize,
          signal,
          onProgress,
        }
      )

      const metadata: ObjectMetadata = hasUploadedBytes
        ? await this.headObject(bucketName, key, version)
        : {
            httpStatusCode: 200,
            cacheControl,
            contentEncoding,
            eTag: data.ETag || '',
            mimetype: contentType,
            lastModified: new Date(),
            size: 0,
            contentLength: 0,
            contentRange: undefined,
          }

      return {
        httpStatusCode: data.$metadata.httpStatusCode || metadata.httpStatusCode,
        cacheControl,
        contentEncoding: metadata.contentEncoding,
        eTag: metadata.eTag,
        mimetype: metadata.mimetype,
        contentLength: metadata.contentLength,
        lastModified: metadata.lastModified,
        size: metadata.size,
        contentRange: metadata.contentRange,
      }
    } catch (err) {
      if (isAbortError(err, signal)) {
        throw ERRORS.AbortedTerminate('Upload was aborted', err)
      }
      // Allow the body stream's size limit error to keep its own status
      if (err instanceof StorageBackendError && err.code === ErrorCode.EntityTooLarge) {
        throw err
      }
      throw StorageBackendError.fromError(err)
    }
  }

  /**
   * Deletes an object
   * @param bucket
   * @param key
   * @param version
   */
  async deleteObject(
    bucket: string,
    key: string,
    version: string | null | undefined
  ): Promise<void> {
    await this.client.deleteObject({
      Bucket: bucket,
      Key: withOptionalVersion(key, version),
    })
  }

  /**
   * Copies an existing object to the given location
   * @param bucket
   * @param source
   * @param version
   * @param destination
   * @param destinationVersion
   * @param metadata
   * @param conditions
   */
  async copyObject(
    bucket: string,
    source: string,
    version: string | null | undefined,
    destination: string,
    destinationVersion: string | null | undefined,
    metadata?: { cacheControl?: string; contentEncoding?: string; mimetype?: string },
    conditions?: {
      ifMatch?: string
      ifNoneMatch?: string
      ifModifiedSince?: Date
      ifUnmodifiedSince?: Date
    },
    options?: CopyObjectOptions
  ): Promise<Pick<ObjectMetadata, 'httpStatusCode' | 'eTag' | 'lastModified'>> {
    try {
      // Moves call backend copy without metadata; preserve source metadata for that path.
      const copyMetadata = options?.copyMetadata ?? !metadata
      const data = await this.client.copyObject({
        Bucket: bucket,
        CopySource: encodeCopySource(bucket, source, version),
        Key: withOptionalVersion(destination, destinationVersion),
        CopySourceIfMatch: conditions?.ifMatch,
        CopySourceIfNoneMatch: conditions?.ifNoneMatch,
        CopySourceIfModifiedSince: conditions?.ifModifiedSince,
        CopySourceIfUnmodifiedSince: conditions?.ifUnmodifiedSince,
        ContentType: copyMetadata ? undefined : metadata?.mimetype,
        CacheControl: copyMetadata ? undefined : metadata?.cacheControl,
        ContentEncoding: copyMetadata ? undefined : metadata?.contentEncoding,
        MetadataDirective: copyMetadata ? 'COPY' : 'REPLACE',
      })
      return {
        httpStatusCode: data.$metadata.httpStatusCode || 200,
        eTag: data.CopyObjectResult?.ETag || '',
        lastModified: data.CopyObjectResult?.LastModified,
      }
    } catch (e) {
      const error = StorageBackendError.fromError(e)
      if (isS3Error(e) && e.name === 'PreconditionFailed') {
        error.code = ErrorCode.PreconditionFailed
      }
      throw error
    }
  }

  async list(
    bucket: string,
    options?: {
      prefix?: string
      delimiter?: string
      nextToken?: string
      startAfter?: string
      beforeDate?: Date
    }
  ): Promise<{ keys: { name: string; size: number }[]; nextToken?: string }> {
    try {
      const data = await this.client.listObjectsV2({
        Bucket: bucket,
        Prefix: options?.prefix,
        Delimiter: options?.delimiter,
        ContinuationToken: options?.nextToken || undefined,
        StartAfter: options?.startAfter,
      })
      const keys: { name: string; size: number }[] = []

      for (const ele of data.Contents || []) {
        if (!ele.Key) {
          continue
        }

        if (options?.beforeDate && (!ele.LastModified || ele.LastModified >= options.beforeDate)) {
          continue
        }

        if (options?.prefix) {
          keys.push({
            // remove prefix and leading slash if present
            name: ele.Key.replace(options.prefix, '').replace(/^\//, ''),
            size: ele.Size as number,
          })
        } else {
          keys.push({ name: ele.Key, size: ele.Size as number })
        }
      }

      return {
        keys,
        nextToken: data.NextContinuationToken,
      }
    } catch (e) {
      throw StorageBackendError.fromError(e)
    }
  }

  /**
   * Deletes multiple objects
   * @param bucket
   * @param prefixes
   */
  async deleteObjects(bucket: string, prefixes: string[]): Promise<void> {
    try {
      const { batches } = await this.deleteObjectBatches(bucket, prefixes)
      const failure = batches.find(({ result }) => result.status === 'rejected')
      if (failure?.result.status === 'rejected') throw failure.result.reason
    } catch (error) {
      throw StorageBackendError.fromError(error)
    }
  }

  async deleteObjectsDetailed(
    bucket: string,
    keys: string[],
    options?: { signal?: AbortSignal }
  ): Promise<DeleteObjectDetailedResult[]> {
    const { batches, skipped } = await this.deleteObjectBatches(bucket, keys, options?.signal)
    const outcomes = new Array<DeleteObjectDetailedResult>(keys.length)
    for (const { index, key } of skipped) {
      outcomes[index] = { key, outcome: 'DELETED' }
    }
    for (const { entries, result } of batches) {
      if (result.status === 'rejected') {
        const error = StorageBackendError.fromError(result.reason)
        const { httpStatusCode } = error
        // After a retry, rejection does not prove non-deletion: an earlier attempt
        // may have deleted the object before its response was lost.
        const rejectedByS3 =
          isS3Error(result.reason) &&
          result.reason.$metadata.attempts === 1 &&
          !AMBIGUOUS_DELETE_ERROR_CODES.has(result.reason.name) &&
          httpStatusCode >= 400 &&
          httpStatusCode < 500 &&
          httpStatusCode !== 408 &&
          httpStatusCode !== 429
        for (const { index, key } of entries) {
          outcomes[index] = {
            key,
            outcome: rejectedByS3 ? 'FAILED' : 'UNKNOWN',
            error: {
              code: error.code,
              message: error.message,
              httpStatusCode: error.httpStatusCode,
            },
          }
        }
        continue
      }

      const deleted = new Set(
        (result.value.Deleted ?? []).flatMap((entry) =>
          typeof entry.Key === 'string' ? [entry.Key] : []
        )
      )
      const errors = new Map(
        (result.value.Errors ?? []).flatMap((entry) =>
          typeof entry.Key === 'string' ? [[entry.Key, entry] as const] : []
        )
      )
      for (const { index, key } of entries) {
        const error = errors.get(key)
        if (error && deleted.has(key)) {
          outcomes[index] = {
            key,
            outcome: 'UNKNOWN',
            error: {
              message: 'S3 delete response contained conflicting results for this requested key',
            },
          }
          continue
        }
        if (error?.Code === 'NoSuchKey') {
          outcomes[index] = { key, outcome: 'DELETED' }
          continue
        }
        if (error) {
          const ambiguous = AMBIGUOUS_DELETE_ERROR_CODES.has(error.Code ?? '')
          outcomes[index] = {
            key,
            outcome: result.value.$metadata.attempts === 1 && !ambiguous ? 'FAILED' : 'UNKNOWN',
            error: { code: error.Code, message: error.Message },
          }
          continue
        }
        if (deleted.has(key)) {
          outcomes[index] = { key, outcome: 'DELETED' }
          continue
        }
        outcomes[index] = {
          key,
          outcome: 'UNKNOWN',
          error: { message: 'S3 delete response did not contain this requested key' },
        }
      }
    }
    return outcomes
  }

  private async deleteObjectBatches(bucket: string, keys: string[], signal?: AbortSignal) {
    const requests: Array<{
      entries: DeleteEntry[]
      request: Promise<DeleteObjectsOutput>
    }> = []
    const skipped: DeleteEntry[] = []
    let chunk: DeleteEntry[] = []
    const flush = () => {
      if (chunk.length === 0) return
      requests.push({
        entries: chunk,
        request: this.client.deleteObjects(
          {
            Bucket: bucket,
            Delete: { Objects: chunk.map(({ key }) => ({ Key: key })), Quiet: false },
          },
          { signal }
        ),
      })
      chunk = []
    }
    for (let index = 0; index < keys.length; index++) {
      const key = keys[index]
      if (Buffer.byteLength(key) > MAX_S3_KEY_BYTES) {
        // An oversized key cannot exist in S3 and can cause the entire batch to fail.
        // Treat it as deleted without splitting the batch.
        skipped.push({ index, key })
        continue
      }
      if (!hasInvalidXmlCharacters(key)) {
        chunk.push({ index, key })
        if (chunk.length === MAX_KEYS_PER_S3_DELETE) flush()
        continue
      }
      flush() // problematic key with invalid XML characters, handle separately
      requests.push({
        entries: [{ index, key }],
        request: this.client.deleteObject({ Bucket: bucket, Key: key }, { signal }).then(
          (output) => ({ Deleted: [{ Key: key }], $metadata: output.$metadata }),
          (error) => {
            if (isS3Error(error) && error.name === 'NoSuchKey') {
              return { Deleted: [{ Key: key }], $metadata: error.$metadata }
            }
            throw error
          }
        ),
      })
    }
    flush()

    const results = await Promise.allSettled(requests.map(({ request }) => request))
    return {
      batches: results.map((result, index) => ({ entries: requests[index].entries, result })),
      skipped,
    }
  }

  /**
   * Returns metadata information of a specific object
   * @param bucket
   * @param key
   * @param version
   */
  async headObject(
    bucket: string,
    key: string,
    version: string | null | undefined,
    options?: HeadObjectOptions
  ): Promise<ObjectMetadata> {
    try {
      const data = await this.client.headObject(
        {
          Bucket: bucket,
          Key: withOptionalVersion(key, version),
        },
        { signal: options?.signal }
      )
      return {
        cacheControl: data.CacheControl || 'no-cache',
        contentEncoding: normalizeContentEncoding(data.ContentEncoding),
        mimetype: data.ContentType || 'application/octet-stream',
        eTag: data.ETag || '',
        lastModified: data.LastModified,
        contentLength: data.ContentLength || 0,
        httpStatusCode: data.$metadata.httpStatusCode || 200,
        size: data.ContentLength || 0,
      }
    } catch (e) {
      if (
        options?.confirmMissing &&
        isS3Error(e) &&
        e.$metadata.httpStatusCode === 404 &&
        e.name !== 'NoSuchKey' &&
        e.name !== 'NoSuchBucket'
      ) {
        // HEAD has no error body. A missing bucket and a missing object can both
        // appear as NotFound, so destructive callers need GET's structured error.
        await this.confirmMissingObject(bucket, withOptionalVersion(key, version), options?.signal)
      }
      throw StorageBackendError.fromError(e)
    }
  }

  private async confirmMissingObject(
    bucket: string,
    key: string,
    signal?: AbortSignal
  ): Promise<void> {
    const timeout = AbortSignal.timeout(MISSING_OBJECT_CONFIRMATION_TIMEOUT_MS)
    try {
      const response = await this.client.getObject(
        { Bucket: bucket, Key: key, Range: 'bytes=0-0' },
        { signal: signal ? AbortSignal.any([signal, timeout]) : timeout }
      )
      // The connection is only reused once the body is consumed or destroyed.
      response.Body?.on('error', () => {}).destroy()
    } catch (error) {
      if (
        isS3Error(error) &&
        error.$metadata.httpStatusCode === 404 &&
        (error.name === 'NoSuchKey' || error.name === 'NoSuchBucket')
      ) {
        throw StorageBackendError.fromError(error)
      }
      // Inconclusive confirmation leaves the original HEAD error intact.
    }
  }

  async listParts(
    bucket: string,
    key: string,
    uploadId?: string,
    maxParts?: number,
    marker?: string
  ) {
    try {
      const result = await this.client.listParts({
        Bucket: bucket,
        Key: key,
        UploadId: uploadId as string,
        PartNumberMarker: marker,
        MaxParts: maxParts,
      })

      return {
        parts: result.Parts || [],
        nextPartNumberMarker: result.NextPartNumberMarker,
        isTruncated: result.IsTruncated || false,
        httpStatusCode: result.$metadata.httpStatusCode || 200,
      }
    } catch (e) {
      throw StorageBackendError.fromError(e)
    }
  }

  /**
   * Returns a private url that can only be accessed internally by the system
   * @param bucket
   * @param key
   * @param version
   */
  async privateAssetUrl(
    bucket: string,
    key: string,
    version: string | null | undefined
  ): Promise<string> {
    return this.privateAssetClient.presign(
      'getObject',
      { Bucket: bucket, Key: withOptionalVersion(key, version) },
      { expiresIn: 600 }
    )
  }

  async createMultiPartUpload(
    bucketName: string,
    key: string,
    version: string | null | undefined,
    contentType: string,
    cacheControl: string,
    metadata?: Record<string, string>,
    contentEncoding?: string
  ) {
    const resp = await this.client.createMultipartUpload({
      Bucket: bucketName,
      Key: withOptionalVersion(key, version),
      CacheControl: cacheControl,
      ContentEncoding: contentEncoding,
      ContentType: contentType,
      Metadata: metadata
        ? {
            ...metadata,
            Version: version || '',
          }
        : undefined,
    })

    if (!resp.UploadId) {
      throw ERRORS.InvalidUploadId()
    }

    return resp.UploadId
  }

  async uploadPart(
    bucketName: string,
    key: string,
    version: string,
    uploadId: string,
    partNumber: number,
    body?: string | Uint8Array | Buffer | Readable,
    length?: number,
    signal?: AbortSignal
  ) {
    try {
      const resp = await this.client.uploadPart(
        {
          Bucket: bucketName,
          Key: withOptionalVersion(key, version),
          UploadId: uploadId,
          PartNumber: partNumber,
          Body: body,
          ContentLength: length,
        },
        { signal }
      )

      return {
        version,
        ETag: resp.ETag,
      }
    } catch (e) {
      if (isAbortError(e, signal)) {
        throw ERRORS.AbortedTerminate('Upload was aborted', e)
      }

      throw StorageBackendError.fromError(untagStreamError(e))
    }
  }

  async completeMultipartUpload(
    bucketName: string,
    key: string,
    uploadId: string,
    version: string,
    parts: UploadPart[],
    opts?: { removePrefix?: boolean }
  ) {
    const keyParts = key.split('/')

    if (parts.length === 0) {
      const partsResponse = await this.client.listParts({
        Bucket: bucketName,
        Key: withOptionalVersion(key, version),
        UploadId: uploadId,
      })
      parts = partsResponse.Parts || []
    }

    const response = await this.client.completeMultipartUpload({
      Bucket: bucketName,
      Key: withOptionalVersion(key, version),
      UploadId: uploadId,
      MultipartUpload:
        parts.length === 0
          ? undefined
          : {
              Parts: parts,
            },
    })

    let location = key
    let bucket = bucketName

    if (opts?.removePrefix) {
      const locationParts = key.split('/')
      locationParts.shift() // tenant-id

      bucket = keyParts.shift() || ''
      location = keyParts.join('/')
    }

    return {
      version,
      location,
      bucket,
      ...response,
    }
  }

  async abortMultipartUpload(
    bucketName: string,
    key: string,
    uploadId: string,
    version?: string | null,
    options?: AbortMultipartUploadOptions
  ): Promise<void> {
    options?.signal?.throwIfAborted()
    await this.client.abortMultipartUpload(
      {
        Bucket: bucketName,
        Key: withOptionalVersion(key, version),
        UploadId: uploadId,
      },
      { signal: options?.signal }
    )
  }

  async uploadPartCopy(
    storageS3Bucket: string,
    key: string,
    version: string,
    UploadId: string,
    PartNumber: number,
    sourceKey: string,
    sourceKeyVersion?: string | null,
    bytesRange?: { fromByte: number; toByte: number }
  ) {
    const part = await this.client.uploadPartCopy({
      Bucket: storageS3Bucket,
      Key: withOptionalVersion(key, version),
      UploadId,
      PartNumber,
      CopySource: encodeCopySource(storageS3Bucket, sourceKey, sourceKeyVersion),
      CopySourceRange: bytesRange ? `bytes=${bytesRange.fromByte}-${bytesRange.toByte}` : undefined,
    })

    return {
      eTag: part.CopyPartResult?.ETag,
      lastModified: part.CopyPartResult?.LastModified,
    }
  }

  async backup(backupInfo: BackupObjectInfo) {
    return new ObjectBackup(this.client, backupInfo).backup()
  }

  close() {
    return this.agent.close()
  }

  protected createS3Client(options: S3ClientOptions & { name: string }) {
    const params: S3ClientConfig = {
      region: options.region,
      dispatcher: options.httpAgent?.dispatcher,
      // 0 disables the timeout: a large upload must not be cut while its body is still being sent.
      headersTimeout: options.socketTimeout ?? 0,
      bodyTimeout: options.socketTimeout ?? 0,
    }
    if (options.endpoint) {
      params.endpoint = options.endpoint
    }
    if (options.forcePathStyle) {
      params.forcePathStyle = true
    }

    if (storageS3RequestChecksumCalculation) {
      params.requestChecksumCalculation = storageS3RequestChecksumCalculation
    }
    if (storageS3ResponseChecksumValidation) {
      params.responseChecksumValidation = storageS3ResponseChecksumValidation
    }
    return new S3Client(params)
  }
}

// An aborted request rejects with the reason of its signal, which is not always an AbortError.
function isAbortError(error: unknown, signal?: AbortSignal) {
  return (
    (error instanceof Error && error.name === 'AbortError') ||
    (signal?.aborted === true && error === signal.reason)
  )
}

/**
 * fast-s3 adds `$metadata` to every failed request, including one that failed because its body
 * stream did (a size limit, a client reset). The AWS SDK left those errors untouched and the
 * callers still own them, so they must not start looking like S3 errors.
 */
function untagStreamError(error: unknown) {
  if (
    error instanceof Error &&
    !(error instanceof S3ServiceError) &&
    isS3Error(error) &&
    error.$metadata.httpStatusCode === undefined
  ) {
    delete (error as { $metadata?: unknown }).$metadata
  }
  return error
}
