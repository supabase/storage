import { Readable } from 'node:stream'
import {
  AbortMultipartUploadCommand,
  CompleteMultipartUploadCommand,
  CopyObjectCommand,
  CreateMultipartUploadCommand,
  DeleteObjectCommand,
  DeleteObjectsCommand,
  DeleteObjectsCommandOutput,
  GetObjectCommand,
  GetObjectCommandInput,
  HeadObjectCommand,
  ListObjectsV2Command,
  ListPartsCommand,
  PutObjectCommand,
  S3Client,
  S3ClientConfig,
  UploadPartCommand,
  UploadPartCopyCommand,
} from '@aws-sdk/client-s3'
import { Progress, Upload } from '@aws-sdk/lib-storage'
import { getSignedUrl } from '@aws-sdk/s3-request-presigner'
import { ERRORS, ErrorCode, isS3Error, StorageBackendError } from '@internal/errors'
import { createAgent, InstrumentedAgent } from '@internal/http'
import { monitorStream } from '@internal/streams'
import { hasInvalidXmlCharacters } from '@internal/xml'
import { NodeHttpHandler } from '@smithy/node-http-handler'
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
import { getAwsChunkedEncodingStream } from './aws-chunked-stream'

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
// CopyObject rejects larger sources; they have to be copied part by part.
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html
const MAX_COPY_OBJECT_SIZE = 5 * 1024 * 1024 * 1024
const MULTIPART_COPY_PART_SIZE = 1024 * 1024 * 1024
const MULTIPART_COPY_MAX_PARTS = 10000
const MULTIPART_COPY_CONCURRENCY = 4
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
  accessKey?: string
  secretKey?: string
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

    if (this.agent.httpsAgent && tracingEnabled) {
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
    const input: GetObjectCommandInput = {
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
    const command = new GetObjectCommand(input)
    const data = await this.client.send(command, {
      abortSignal: signal,
    })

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

    const command = new PutObjectCommand({
      Bucket: bucketName,
      Key: withOptionalVersion(key, version),
      Body: monitoredStream ?? body,
      ContentType: contentType,
      CacheControl: cacheControl,
      ContentEncoding: contentEncoding,
      ContentLength: contentLength,
    })

    try {
      const data = await this.client.send(command, {
        abortSignal: signal,
      })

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
      if (err instanceof Error && err.name === 'AbortError') {
        throw ERRORS.AbortedTerminate('Upload was aborted', err)
      }
      throw StorageBackendError.fromError(err)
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

    const upload = new Upload({
      client: this.client,
      partSize: storageS3UploadPartSize,
      queueSize: storageS3UploadQueueSize,
      params: {
        Bucket: bucketName,
        Key: withOptionalVersion(key, version),
        Body: dataStream,
        ContentType: contentType,
        CacheControl: cacheControl,
        ContentEncoding: contentEncoding,
      },
    })

    signal?.addEventListener('abort', () => upload.abort(), { once: true })

    let hasUploadedBytes = false
    const progressHandler = (progress: Progress) => {
      if (!hasUploadedBytes && progress.loaded && progress.loaded > 0) {
        hasUploadedBytes = true
      }
      if (tracingFeatures?.upload) {
        dataStream.emit('s3_progress', JSON.stringify(progress))
      }
    }
    upload.on('httpUploadProgress', progressHandler)

    try {
      const data = await upload.done()

      upload.off('httpUploadProgress', progressHandler)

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
      upload.off('httpUploadProgress', progressHandler)

      if (err instanceof Error && err.name === 'AbortError') {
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
    const command = new DeleteObjectCommand({
      Bucket: bucket,
      Key: withOptionalVersion(key, version),
    })
    await this.client.send(command)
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

      if (options?.sourceSize !== undefined && options.sourceSize > MAX_COPY_OBJECT_SIZE) {
        const copied = await this.multipartCopyObject(
          bucket,
          source,
          version,
          destination,
          destinationVersion,
          options.sourceSize,
          copyMetadata ? undefined : metadata || {},
          conditions
        )
        if (copied) {
          return copied
        }
      }

      const command = new CopyObjectCommand({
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
      const data = await this.client.send(command)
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
      const command = new ListObjectsV2Command({
        Bucket: bucket,
        Prefix: options?.prefix,
        Delimiter: options?.delimiter,
        ContinuationToken: options?.nextToken || undefined,
        StartAfter: options?.startAfter,
      })
      const data = await this.client.send(command)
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
      request: Promise<DeleteObjectsCommandOutput>
    }> = []
    const skipped: DeleteEntry[] = []
    let chunk: DeleteEntry[] = []
    const flush = () => {
      if (chunk.length === 0) return
      requests.push({
        entries: chunk,
        request: this.client.send(
          new DeleteObjectsCommand({
            Bucket: bucket,
            Delete: { Objects: chunk.map(({ key }) => ({ Key: key })), Quiet: false },
          }),
          { abortSignal: signal }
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
        request: this.client
          .send(new DeleteObjectCommand({ Bucket: bucket, Key: key }), { abortSignal: signal })
          .then(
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
      const command = new HeadObjectCommand({
        Bucket: bucket,
        Key: withOptionalVersion(key, version),
      })
      const data = await this.client.send(command, { abortSignal: options?.signal })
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
      const response = await this.client.send(
        new GetObjectCommand({ Bucket: bucket, Key: key, Range: 'bytes=0-0' }),
        { abortSignal: signal ? AbortSignal.any([signal, timeout]) : timeout }
      )
      if (response.Body instanceof Readable) response.Body.destroy()
      else if (response.Body instanceof ReadableStream) await response.Body.cancel()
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
      const command = new ListPartsCommand({
        Bucket: bucket,
        Key: key,
        UploadId: uploadId,
        PartNumberMarker: marker,
        MaxParts: maxParts,
      })

      const result = await this.client.send(command)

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
    const input: GetObjectCommandInput = {
      Bucket: bucket,
      Key: withOptionalVersion(key, version),
    }

    const command = new GetObjectCommand(input)
    return getSignedUrl(this.privateAssetClient, command, { expiresIn: 600 })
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
    const createMultiPart = new CreateMultipartUploadCommand({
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

    const resp = await this.client.send(createMultiPart)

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
      const paralellUploadS3 = new UploadPartCommand({
        Bucket: bucketName,
        Key: withOptionalVersion(key, version),
        UploadId: uploadId,
        PartNumber: partNumber,
        Body: body,
        ContentLength: length,
      })

      const resp = await this.client.send(paralellUploadS3, {
        abortSignal: signal,
      })

      return {
        version,
        ETag: resp.ETag,
      }
    } catch (e) {
      if (e instanceof Error && e.name === 'AbortError') {
        throw ERRORS.AbortedTerminate('Upload was aborted', e)
      }

      throw StorageBackendError.fromError(e)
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
      const listPartsInput = new ListPartsCommand({
        Bucket: bucketName,
        Key: withOptionalVersion(key, version),
        UploadId: uploadId,
      })

      const partsResponse = await this.client.send(listPartsInput)
      parts = partsResponse.Parts || []
    }

    const completeUpload = new CompleteMultipartUploadCommand({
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

    const response = await this.client.send(completeUpload)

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
    const abortUpload = new AbortMultipartUploadCommand({
      Bucket: bucketName,
      Key: withOptionalVersion(key, version),
      UploadId: uploadId,
    })
    await this.client.send(abortUpload, { abortSignal: options?.signal })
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
    const uploadPartCopy = new UploadPartCopyCommand({
      Bucket: storageS3Bucket,
      Key: withOptionalVersion(key, version),
      UploadId,
      PartNumber,
      CopySource: encodeCopySource(storageS3Bucket, sourceKey, sourceKeyVersion),
      CopySourceRange: bytesRange ? `bytes=${bytesRange.fromByte}-${bytesRange.toByte}` : undefined,
    })

    const part = await this.client.send(uploadPartCopy)

    return {
      eTag: part.CopyPartResult?.ETag,
      lastModified: part.CopyPartResult?.LastModified,
    }
  }

  /**
   * Copies a source too large for CopyObject with UploadPartCopy.
   * Without replacement metadata the source's content headers and user metadata
   * are carried over, matching the COPY metadata directive.
   */
  private async multipartCopyObject(
    bucket: string,
    source: string,
    version: string | null | undefined,
    destination: string,
    destinationVersion: string | null | undefined,
    sourceSize: number,
    metadata: { cacheControl?: string; contentEncoding?: string; mimetype?: string } | undefined,
    conditions?: {
      ifMatch?: string
      ifNoneMatch?: string
      ifModifiedSince?: Date
      ifUnmodifiedSince?: Date
    }
  ): Promise<Pick<ObjectMetadata, 'httpStatusCode' | 'eTag' | 'lastModified'> | undefined> {
    const key = withOptionalVersion(destination, destinationVersion)
    const copySource = encodeCopySource(bucket, source, version)

    // The ranges come from the stored size, so a stale row size must not truncate the copy.
    const head = await this.client.send(
      new HeadObjectCommand({ Bucket: bucket, Key: withOptionalVersion(source, version) })
    )
    if (head.ContentLength !== undefined) {
      sourceSize = head.ContentLength
    }

    const objectHeaders = metadata
      ? {
          ContentType: metadata.mimetype,
          CacheControl: metadata.cacheControl,
          ContentEncoding: metadata.contentEncoding,
        }
      : {
          ContentType: head.ContentType,
          CacheControl: head.CacheControl,
          ContentEncoding: head.ContentEncoding,
          ContentDisposition: head.ContentDisposition,
          ContentLanguage: head.ContentLanguage,
          Metadata: head.Metadata,
        }

    const partSize = Math.max(
      MULTIPART_COPY_PART_SIZE,
      Math.ceil(sourceSize / MULTIPART_COPY_MAX_PARTS)
    )
    const partCount = Math.ceil(sourceSize / partSize)

    // A source that shrank to zero bytes after the size check cannot use UploadPartCopy
    // (CopySourceRange cannot address it); the caller copies it with CopyObject instead.
    if (partCount === 0) {
      return undefined
    }

    const created = await this.client.send(
      new CreateMultipartUploadCommand({ Bucket: bucket, Key: key, ...objectHeaders })
    )
    const uploadId = created.UploadId
    if (!uploadId) {
      throw ERRORS.InternalError(undefined, 'Failed to start the multipart copy')
    }

    const parts: { ETag?: string; PartNumber: number }[] = []

    try {
      let nextPart = 1
      let failed = false
      const copyParts = async () => {
        while (!failed && nextPart <= partCount) {
          const partNumber = nextPart++
          const start = (partNumber - 1) * partSize
          const end = Math.min(start + partSize, sourceSize) - 1
          const part = await this.client
            .send(
              new UploadPartCopyCommand({
                Bucket: bucket,
                Key: key,
                UploadId: uploadId,
                PartNumber: partNumber,
                CopySource: copySource,
                CopySourceRange: `bytes=${start}-${end}`,
                CopySourceIfMatch: conditions?.ifMatch,
                CopySourceIfNoneMatch: conditions?.ifNoneMatch,
                CopySourceIfModifiedSince: conditions?.ifModifiedSince,
                CopySourceIfUnmodifiedSince: conditions?.ifUnmodifiedSince,
              })
            )
            .catch((e) => {
              failed = true
              throw e
            })
          if (!part.CopyPartResult?.ETag) {
            throw ERRORS.InternalError(undefined, 'The multipart copy part response has no ETag')
          }
          parts.push({ ETag: part.CopyPartResult.ETag, PartNumber: partNumber })
        }
      }

      // Let in-flight parts settle before the abort below.
      const results = await Promise.allSettled(
        Array.from({ length: Math.min(MULTIPART_COPY_CONCURRENCY, partCount) }, copyParts)
      )
      const rejected = results.find((result) => result.status === 'rejected')
      if (rejected) {
        throw rejected.reason
      }

      parts.sort((a, b) => a.PartNumber - b.PartNumber)
      const completed = await this.client.send(
        new CompleteMultipartUploadCommand({
          Bucket: bucket,
          Key: key,
          UploadId: uploadId,
          MultipartUpload: { Parts: parts },
        })
      )

      // CompleteMultipartUpload does not return the object's timestamps, so read
      // them back from the destination. A failed readback falls back to now.
      const destination = await this.client
        .send(new HeadObjectCommand({ Bucket: bucket, Key: key }))
        .catch(() => undefined)

      return {
        httpStatusCode: completed.$metadata.httpStatusCode || 200,
        eTag: completed.ETag || destination?.ETag || '',
        lastModified: destination?.LastModified ?? new Date(),
      }
    } catch (e) {
      await this.client
        .send(new AbortMultipartUploadCommand({ Bucket: bucket, Key: key, UploadId: uploadId }))
        .catch(() => undefined)
      throw e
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
      runtime: 'node',
      // Smithy's buffer drains the source even when the socket stops accepting writes.
      requestStreamBufferSize: false,
      getAwsChunkedEncodingStream,
      requestHandler: new NodeHttpHandler({
        httpAgent: options.httpAgent?.httpAgent,
        httpsAgent: options.httpAgent?.httpsAgent,
        connectionTimeout: 5000,
        socketTimeout: options.socketTimeout,
      }),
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
    const client = new S3Client(params)
    client.middlewareStack.remove('loggerMiddleware')
    return client
  }
}
