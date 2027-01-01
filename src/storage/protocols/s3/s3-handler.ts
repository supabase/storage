import {
  AbortMultipartUploadCommandInput,
  CompleteMultipartUploadCommandInput,
  CopyObjectCommandInput,
  CreateMultipartUploadCommandInput,
  DeleteObjectCommandInput,
  DeleteObjectsCommandInput,
  GetObjectAttributesCommandInput,
  GetObjectCommandInput,
  GetObjectTaggingCommandInput,
  HeadObjectCommandInput,
  ListBucketsCommandInput,
  ListMultipartUploadsCommandInput,
  ListObjectsCommandInput,
  ListObjectsV2CommandInput,
  ListObjectsV2Output,
  ListPartsCommandInput,
  PutObjectCommandInput,
  UploadPartCommandInput,
  UploadPartCopyCommandInput,
} from '@aws-sdk/client-s3'
import { decrypt, encrypt } from '@internal/auth'
import { ERRORS, ErrorCode, isS3Error, isStorageError } from '@internal/errors'
import { isDefinitiveCommitRollbackError } from '@internal/errors/database-error'
import { getActiveContentHeaders } from '@internal/http/active-content'
import { matchesETag, toSeconds } from '@internal/http/conditional'
import { withOpaqueContentEncoding } from '@internal/http/content-encoding'
import { formatExpiresHeader, readStoredExpires } from '@internal/http/expires'
import { isValidHeader } from '@internal/http/header'
import { logger, logSchema } from '@internal/monitoring'
import { ByteCounterStream } from '@internal/streams'
import { PassThrough, Readable } from 'stream'
import stream from 'stream/promises'
import { getConfig } from '../../../config'
import {
  isMissingBackendMultipartUpload,
  isMissingBackendObject,
  type ObjectMetadata,
  type ObjectResponse,
} from '../../backend'
import { validCopySourceDate } from '../../backend/copy-source-preconditions'
import type { Database } from '../../database'
import {
  assertLifecycleWriteReady,
  LifecycleConfigurationValidationError,
  lifecycleConfigurationToS3,
  normalizeS3LifecycleConfiguration,
} from '../../lifecycle'
import { getFileSizeLimit, mustBeValidBucketName, mustBeValidKey } from '../../limits'
import { readObjectContent } from '../../object-read'
import {
  normalizeS3RangeHeader,
  parseCopySourceRangeHeader,
  parseS3RangeHeader,
  upstreamInvalidRangeError,
} from '../../range'
import { Obj, S3MultipartUpload, S3PartUpload, S3PartUploadSize } from '../../schemas'
import { parseMetadataNumber, parseObjectSize } from '../../schemas/object'
import { Storage } from '../../storage'
import { Uploader } from '../../uploader'
import {
  normalizeContentEncoding,
  validateContentEncoding,
} from '../../validators/content-encoding'
import { validateMimeType } from '../../validators/mime-type'
import { encodeRFC3986URIComponent } from './signature-v4'

const { storageS3Region, storageS3Bucket } = getConfig()

const RESPONSE_OVERRIDES = [
  ['content-disposition', 'ResponseContentDisposition'],
  ['content-type', 'ResponseContentType'],
  ['cache-control', 'ResponseCacheControl'],
  ['content-encoding', 'ResponseContentEncoding'],
  ['content-language', 'ResponseContentLanguage'],
] as const

function applyResponseOverrides(
  headers: Record<string, string>,
  command: GetObjectCommandInput | HeadObjectCommandInput
) {
  for (const [header, key] of RESPONSE_OVERRIDES) {
    const value = command[key]
    if (value && isValidHeader(header, value)) {
      headers[header] = value
    }
  }
  const responseExpires = formatExpiresHeader(command.ResponseExpires)
  if (responseExpires) {
    headers.expires = responseExpires
  }
}

/** Finishes the headers of a HeadObject response in the same order as GetObject does. */
function finishHeadObjectHeaders(
  headers: Record<string, string>,
  command: HeadObjectCommandInput,
  storedContentType: string | undefined,
  options: { notModified?: boolean; opaqueContentEncoding?: boolean }
) {
  applyResponseOverrides(headers, command)

  // After the overrides, since response-content-type can turn any object into active content.
  // Also on a 304: a cache replaces the headers of its stored copy with the ones it carries.
  Object.assign(headers, getActiveContentHeaders(headers['content-type'] || storedContentType))

  // S3 leaves Content-Type out of a 304, even with a response-content-type override
  if (options.notModified) {
    delete headers['content-type']
  }

  return withOpaqueContentEncoding(headers, options.opaqueContentEncoding)
}

function encodeListResponseValue(value: string | undefined, encodingType: string | undefined) {
  return value !== undefined && encodingType === 'url' ? encodeRFC3986URIComponent(value) : value
}

// S3's maximum page size, also used by default with prefix or continuation-token.
export const MAX_BUCKETS = 10000

function encodeBucketContinuationToken(bucketName: string) {
  return Buffer.from(bucketName).toString('base64')
}

function decodeBucketContinuationToken(token: string) {
  const bucketName = Buffer.from(token, 'base64').toString()
  if (bucketName.includes('\u0000') || encodeBucketContinuationToken(bucketName) !== token) {
    throw ERRORS.InvalidParameter('continuation token')
  }
  return bucketName
}

function assertMultipartUploadIdentity(
  upload: Pick<S3MultipartUpload, 'bucket_id' | 'key'>,
  bucket: string | undefined,
  key: string | undefined,
  uploadId: string
) {
  if (upload.bucket_id !== bucket || upload.key !== key) {
    throw ERRORS.NoSuchUpload(uploadId)
  }
}

export function assertPartsAscending(parts: { PartNumber?: number }[]) {
  for (let i = 1; i < parts.length; i++) {
    if ((parts[i].PartNumber ?? 0) <= (parts[i - 1].PartNumber ?? 0)) {
      throw ERRORS.InvalidPartOrder()
    }
  }
}

/**
 * Version-addressed S3 operations are not supported yet. Silently acting on
 * the current version instead of the requested one serves or deletes the
 * wrong data, so a request that names a versionId is rejected outright.
 */
function rejectVersionId(versionId: string | undefined) {
  if (versionId) {
    throw ERRORS.NotSupported('S3 object versioning (versionId)')
  }
}

/** S3 answers 400 when a request asks for both a part and a range. */
function rejectPartNumberWithRange(command: { PartNumber?: number; Range?: string }) {
  if (command.PartNumber !== undefined && command.Range) {
    throw ERRORS.InvalidRequest('Cannot specify both Range header and partNumber query parameter')
  }
}

function getPartHeaders(part: ObjectMetadata): Record<string, string> {
  return {
    'content-length': String(part.contentLength),
    ...(part.contentRange ? { 'content-range': part.contentRange } : {}),
    ...(part.partsCount ? { 'x-amz-mp-parts-count': String(part.partsCount) } : {}),
  }
}

function copySourceConditions(command: CopyObjectCommandInput | UploadPartCopyCommandInput) {
  const ifMatch = command.CopySourceIfMatch
  const ifNoneMatch = command.CopySourceIfNoneMatch
  const ifModifiedSince = validCopySourceDate(command.CopySourceIfModifiedSince)
  const ifUnmodifiedSince = validCopySourceDate(command.CopySourceIfUnmodifiedSince)
  if (
    ifMatch === undefined &&
    ifNoneMatch === undefined &&
    !ifModifiedSince &&
    !ifUnmodifiedSince
  ) {
    return undefined
  }
  return { ifMatch, ifNoneMatch, ifModifiedSince, ifUnmodifiedSince }
}

function copySourceError(error: unknown, sourceKey: string) {
  return isMissingBackendObject(error)
    ? ERRORS.NoSuchKey(sourceKey, error instanceof Error ? error : undefined)
    : error
}

/** The only query S3 allows on x-amz-copy-source is ?versionId=. */
function rejectVersionedCopySource(copySource: string | undefined) {
  if (copySource?.includes('?versionId=')) {
    throw ERRORS.NotSupported('S3 object versioning (versionId)')
  }
}

/**
 * Whether a PutObject or CompleteMultipartUpload is create-only. S3 accepts only
 * `If-None-Match: *` on writes: write the key only if it has no live object (a
 * current delete marker counts as none), which is what a non-upsert upload does.
 */
function isCreateOnlyWrite(ifNoneMatch: string | undefined) {
  if (ifNoneMatch === undefined) {
    return false
  }

  if (ifNoneMatch !== '*') {
    throw ERRORS.InvalidArgument('If-None-Match only accepts * on writes')
  }

  return true
}

/**
 * A non-upsert upload over a live object fails with KeyAlreadyExists, which an S3
 * conditional write reports as 412 PreconditionFailed.
 */
function asPreconditionFailed(e: unknown) {
  return isStorageError(ErrorCode.KeyAlreadyExists, e) ? ERRORS.PreconditionFailed(e) : e
}

function withLifecycleErrorMapping<T>(fn: () => T): T {
  try {
    return fn()
  } catch (error) {
    if (error instanceof LifecycleConfigurationValidationError) {
      if (error.category === 'INVALID_ARGUMENT') throw ERRORS.InvalidArgument(error.message, error)
      if (error.category === 'INVALID_REQUEST') throw ERRORS.InvalidRequest(error.message, error)
      throw ERRORS.MalformedXML(error.message, error)
    }
    throw error
  }
}

export const MAX_PART_SIZE = 5 * 1024 * 1024 * 1024 // 5GB

/**
 * Decodes a single URL-encoded segment of the x-amz-copy-source header.
 *
 * Object keys never contain "%", so a malformed escape cannot match a stored
 * object. Keep the raw segment so the request fails as not found instead of
 * throwing a URIError.
 */
function decodeCopySourceSegment(segment: string) {
  try {
    return decodeURIComponent(segment)
  } catch {
    return segment
  }
}

/**
 * Splits the x-amz-copy-source header into its source bucket and source key.
 *
 * Reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html
 * Decode before splitting the bucket from the key because the bucket separator
 * can also be encoded. Decode each segment separately to preserve the fallback
 * for malformed escapes without preventing valid segments from being decoded.
 */
export function parseCopySource(copySource: string) {
  const decodedPath = copySource.split('/').map(decodeCopySourceSegment).join('/')
  const path = decodedPath.startsWith('/') ? decodedPath.slice(1) : decodedPath
  const separator = path.indexOf('/')

  return {
    bucket: separator < 0 ? path : path.slice(0, separator),
    key: separator < 0 ? '' : path.slice(separator + 1),
  }
}

export class S3ProtocolHandler {
  constructor(
    protected readonly storage: Storage,
    protected readonly tenantId: string,
    protected readonly owner?: string
  ) {}

  /**
   * Returns the versioning state of a bucket. A bucket that never had
   * versioning configured returns an empty configuration, as S3 does.
   *
   * Reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketVersioning.html
   */
  async getBucketVersioning(bucket: string) {
    const bucketRecord = await this.storage.db
      .asSuperUser()
      .findBucketById(bucket, 'versioning_status')
    const versioningStatus = bucketRecord.versioning_status ?? 'DISABLED'

    return {
      responseBody: {
        VersioningConfiguration:
          versioningStatus === 'DISABLED'
            ? ''
            : { Status: versioningStatus === 'ENABLED' ? 'Enabled' : 'Suspended' },
      },
    }
  }

  /**
   * Sets the versioning state of a bucket to Enabled or Suspended.
   *
   * The configuration is checked as S3 checks it: a Status is required, it
   * must be exactly Enabled or Suspended, MfaDelete must be Enabled or
   * Disabled, and the element may hold nothing but Status and MfaDelete.
   *
   * Reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketVersioning.html
   */
  async putBucketVersioning(bucket: string, configuration: Record<string, unknown> | string) {
    const malformed = () =>
      ERRORS.MalformedXML(
        'The XML you provided was not well-formed or did not validate against our published schema'
      )

    let status: unknown
    let mfaDelete: unknown
    if (typeof configuration === 'string') {
      // An element without attributes: empty, or text content.
      if (configuration.trim() !== '') {
        throw malformed()
      }
    } else {
      for (const [name, value] of Object.entries(configuration)) {
        if (name === 'Status') {
          status = value
        } else if (name === 'MfaDelete') {
          mfaDelete = value
        } else if (name === '$') {
          // The element's attributes, such as xmlns.
        } else if (name === '_' && typeof value === 'string' && value.trim() === '') {
          // Whitespace around the child elements.
        } else {
          throw malformed()
        }
      }
    }

    if (mfaDelete !== undefined && mfaDelete !== 'Enabled' && mfaDelete !== 'Disabled') {
      throw malformed()
    }
    if (mfaDelete === 'Enabled') {
      throw ERRORS.NotSupported('MFA delete')
    }
    if (status === undefined) {
      throw ERRORS.IllegalVersioningConfiguration('The Versioning element must be specified')
    }
    if (status !== 'Enabled' && status !== 'Suspended') {
      throw malformed()
    }

    await this.storage.updateBucket(bucket, {
      versioning_status: status === 'Enabled' ? 'ENABLED' : 'SUSPENDED',
    })

    return {}
  }

  async getBucketLifecycle(bucketId: string) {
    const configuration = await this.storage.getBucketLifecycle(bucketId)
    if (!configuration) {
      throw ERRORS.NoSuchLifecycleConfiguration(bucketId)
    }

    return {
      responseBody: lifecycleConfigurationToS3(configuration),
    }
  }

  async putBucketLifecycle(bucketId: string, input: unknown) {
    await assertLifecycleWriteReady(this.storage.db, bucketId)
    await this.storage.putBucketLifecycle(
      bucketId,
      withLifecycleErrorMapping(() => normalizeS3LifecycleConfiguration(input))
    )
    return { statusCode: 200 }
  }

  async deleteBucketLifecycle(bucketId: string) {
    await this.storage.deleteBucketLifecycle(bucketId)
    return { statusCode: 204 }
  }

  /**
   * Returns the Region the bucket resides in
   *
   * Reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketLocation.html
   */
  async getBucketLocation() {
    return {
      responseBody: {
        LocationConstraint: storageS3Region === 'us-east-1' ? '' : (storageS3Region ?? ''),
      },
    }
  }

  /**
   * Returns a list of all buckets owned by the authenticated sender of the request
   *
   * Reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListBuckets.html
   */
  async listBuckets(command: ListBucketsCommandInput = {}) {
    const prefix = command.Prefix
    const continuationToken = command.ContinuationToken
    const bucketRegion = command.BucketRegion

    // Every bucket lives in the configured region, so like a regional S3 endpoint we reject any
    // other region (including an empty one) instead of returning an empty list
    if (
      storageS3Region &&
      bucketRegion !== undefined &&
      bucketRegion.toLowerCase() !== storageS3Region.toLowerCase()
    ) {
      throw ERRORS.InvalidArgument(
        'Requests with bucket-region specified must be made to the corresponding regional endpoint'
      )
    }

    // Any ListBuckets parameter switches to the paginated response, which also carries BucketRegion
    const paginated =
      prefix !== undefined ||
      continuationToken !== undefined ||
      command.MaxBuckets !== undefined ||
      bucketRegion !== undefined
    const maxBuckets = command.MaxBuckets ?? (paginated ? MAX_BUCKETS : undefined)

    const buckets = await this.storage.listBuckets('name,created_at', {
      prefix,
      startAfter: continuationToken ? decodeBucketContinuationToken(continuationToken) : undefined,
      sortColumn: 'name',
      sortOrder: 'asc',
      limit: maxBuckets === undefined ? undefined : maxBuckets + 1,
    })

    const hasMore = maxBuckets !== undefined && buckets.length > maxBuckets
    const page = hasMore ? buckets.slice(0, maxBuckets) : buckets

    return {
      responseBody: {
        ListAllMyBucketsResult: {
          Buckets: {
            Bucket: page.map((bucket) => ({
              Name: bucket.name,
              CreationDate: bucket.created_at
                ? new Date(bucket.created_at || '').toISOString()
                : undefined,
              ...(paginated && storageS3Region ? { BucketRegion: storageS3Region } : {}),
            })),
          },
          ...(hasMore
            ? { ContinuationToken: encodeBucketContinuationToken(page[page.length - 1].name) }
            : {}),
          ...(prefix !== undefined ? { Prefix: prefix } : {}),
        },
      },
    }
  }

  /**
   * Creates a new S3 bucket.
   *
   * Reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CreateBucket.html
   *
   * @param Bucket
   * @param isPublic
   */
  async createBucket(Bucket: string, isPublic: boolean) {
    mustBeValidBucketName(Bucket || '')

    try {
      await this.storage.createBucket({
        name: Bucket,
        id: Bucket,
        public: isPublic,
        owner: this.owner,
      })
    } catch (e) {
      if (isStorageError(ErrorCode.BucketAlreadyExists, e)) {
        throw ERRORS.S3BucketAlreadyOwnedByYou(Bucket, e)
      }
      throw e
    }

    return {
      headers: {
        Location: `/${Bucket}`,
      },
    }
  }

  /**
   * Deletes the S3 bucket. All objects in the bucket must be deleted before the bucket itself can be deleted.
   *
   * Reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteBucket.html
   *
   * @param name
   */
  async deleteBucket(name: string) {
    try {
      await this.storage.deleteBucket(name)
    } catch (e) {
      if (isStorageError(ErrorCode.ResourceNotEmpty, e)) {
        throw ERRORS.S3BucketNotEmpty(name, e)
      }
      throw e
    }

    return {
      statusCode: 204,
    }
  }

  /**
   * You can use this operation to determine if a bucket exists and if you have permission to access it. The action returns a 200 OK if the bucket exists and you have permission to access it.
   *
   * Reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadBucket.html
   *
   * @param name
   */
  async headBucket(name: string) {
    await this.storage.findBucket(name)
    return {
      statusCode: 200,
      headers: {
        'x-amz-bucket-region': storageS3Region,
      },
    }
  }

  /**
   * Returns some or all (up to 1,000) of the objects in a bucket.
   *
   * Reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjects.html
   * @param command
   */
  async listObjects(command: ListObjectsCommandInput) {
    const list = await this.listObjectsV2({
      Bucket: command.Bucket,
      Delimiter: command.Delimiter,
      EncodingType: command.EncodingType,
      MaxKeys: command.MaxKeys,
      Prefix: command.Prefix,
      StartAfter: command.Marker,
      cursorV1: true,
    })

    const v2Result = list.responseBody.ListBucketResult

    return {
      responseBody: {
        ListBucketResult: {
          Name: v2Result.Name,
          Prefix: v2Result.Prefix,
          Delimiter: v2Result.Delimiter,
          Marker: v2Result.StartAfter,
          ...(v2Result.IsTruncated && v2Result.NextContinuationToken && command.Delimiter
            ? { NextMarker: v2Result.NextContinuationToken }
            : {}),
          MaxKeys: v2Result.MaxKeys,
          IsTruncated: v2Result.IsTruncated,
          Contents: v2Result.Contents,
          CommonPrefixes: v2Result.CommonPrefixes,
          EncodingType: v2Result.EncodingType,
        },
      },
    }
  }

  /**
   * List objects in a bucket, implements the ListObjectsV2Command
   *
   * Reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html
   *
   * @param command
   */
  async listObjectsV2(command: ListObjectsV2CommandInput & { cursorV1?: boolean }) {
    if (!command.Bucket) {
      throw ERRORS.MissingParameter('Bucket')
    }

    await this.storage.asSuperUser().findBucket(command.Bucket)

    const continuationToken = command.ContinuationToken
    const startAfter = command.StartAfter
    const encodingType = command.EncodingType
    const delimiter = command.Delimiter
    const prefix = command.Prefix || ''
    const maxKeys = command.MaxKeys
    const bucket = command.Bucket

    const limit = Math.min(maxKeys ?? 1000, 1000)

    const results =
      limit === 0
        ? {
            folders: [],
            objects: [],
            hasNext: false,
            nextCursor: undefined,
            nextCursorKey: undefined,
          }
        : await this.storage.from(bucket).listObjectsV2({
            prefix,
            delimiter,
            maxKeys: limit,
            cursor: continuationToken,
            startAfter,
            s3Compatible: true,
          })

    const commonPrefixes: { Prefix: string }[] = []
    for (const object of results.folders) {
      commonPrefixes.push({
        Prefix: encodeListResponseValue(object.name, encodingType) as string,
      })
    }

    const contents: NonNullable<ListObjectsV2Output['Contents']> = []
    for (const o of results.objects) {
      contents.push({
        Key: encodeListResponseValue(o.name, encodingType),
        LastModified: (o.updated_at ? new Date(o.updated_at).toISOString() : undefined) as
          | Date
          | undefined,
        ETag: o.metadata?.eTag as string,
        Size: (o.metadata?.size as number) || 0,
        StorageClass: 'STANDARD' as const,
      })
    }

    const response: { ListBucketResult: ListObjectsV2Output } = {
      ListBucketResult: {
        Name: bucket,
        Prefix: encodeListResponseValue(prefix, encodingType),
        ContinuationToken: continuationToken,
        StartAfter: encodeListResponseValue(startAfter, encodingType),
        Contents: contents,
        IsTruncated: results.hasNext,
        MaxKeys: limit,
        Delimiter: encodeListResponseValue(delimiter, encodingType),
        EncodingType: encodingType,
        KeyCount: results.objects.length + results.folders.length,
        CommonPrefixes: commonPrefixes,
      },
    }

    if (results.nextCursor) {
      if (command.cursorV1) {
        response.ListBucketResult.NextContinuationToken = encodeListResponseValue(
          results.nextCursorKey,
          encodingType
        )
      } else {
        response.ListBucketResult.NextContinuationToken = results.nextCursor
      }
    }

    return {
      responseBody: response,
    }
  }

  /**
   * This operation lists in-progress multipart uploads in a bucket.
   *
   * Reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListMultipartUploads.html
   *
   * @param command
   */
  async listMultipartUploads(command: ListMultipartUploadsCommandInput) {
    if (!command.Bucket) {
      throw ERRORS.MissingParameter('Bucket')
    }

    const limit = command.MaxUploads ?? 1000
    if (!Number.isInteger(limit) || limit < 1 || limit > 1000) {
      throw ERRORS.InvalidParameter('MaxUploads')
    }

    await this.storage.asSuperUser().findBucket(command.Bucket)

    const keyContinuationToken = command.KeyMarker
    const uploadContinuationToken = command.UploadIdMarker

    const encodingType = command.EncodingType
    const delimiter = command.Delimiter
    const prefix = command.Prefix || ''
    const bucket = command.Bucket

    const multipartUploads = await this.storage.db.listMultipartUploads(bucket, {
      prefix,
      deltimeter: delimiter,
      maxKeys: limit + 1,
      nextUploadKeyToken: keyContinuationToken,
      nextUploadToken: uploadContinuationToken,
    })

    let results: Partial<S3MultipartUpload & { isFolder: boolean }>[] = multipartUploads
    let prevPrefix = ''

    if (delimiter) {
      const delimitedResults: Partial<S3MultipartUpload & { isFolder: boolean }>[] = []
      for (const object of multipartUploads) {
        let idx = object.key.slice(prefix.length).indexOf(delimiter)

        if (idx >= 0) {
          idx = prefix.length + idx + delimiter.length
          const currPrefix = object.key.substring(0, idx)
          if (currPrefix === prevPrefix) {
            continue
          }
          prevPrefix = currPrefix
          delimitedResults.push({
            isFolder: true,
            id: object.id,
            key: currPrefix,
            bucket_id: bucket,
          })
          continue
        }

        delimitedResults.push(object)
      }
      results = delimitedResults
    }

    const isTruncated = results.length > limit
    const resultCount = isTruncated ? limit : results.length

    const commonPrefixes: { Prefix: string | undefined }[] = []
    const uploads: {
      Key: string | undefined
      Initiated: string | undefined
      UploadId: string | undefined
      StorageClass: 'STANDARD'
    }[] = []

    for (let index = 0; index < resultCount; index++) {
      const object = results[index]

      if (object.isFolder) {
        commonPrefixes.push({
          Prefix: encodeListResponseValue(object.key, encodingType),
        })
      } else {
        uploads.push({
          Key: encodeListResponseValue(object.key, encodingType),
          Initiated: object.created_at ? new Date(object.created_at).toISOString() : undefined,
          UploadId: object.id,
          StorageClass: 'STANDARD',
        })
      }
    }

    let keyNextContinuationToken: string | undefined
    let uploadNextContinuationToken: string | undefined

    if (isTruncated) {
      const lastItem = results[resultCount - 1]
      keyNextContinuationToken = encodeListResponseValue(lastItem.key, encodingType)
      uploadNextContinuationToken = lastItem.id
    }

    const response = {
      ListMultipartUploadsResult: {
        Bucket: bucket,
        Prefix: encodeListResponseValue(prefix, encodingType),
        KeyMarker: encodeListResponseValue(keyContinuationToken, encodingType),
        UploadIdMarker: uploadContinuationToken,
        NextKeyMarker: keyNextContinuationToken,
        NextUploadIdMarker: uploadNextContinuationToken,
        Upload: uploads,
        IsTruncated: isTruncated,
        MaxUploads: limit,
        Delimiter: encodeListResponseValue(delimiter, encodingType),
        EncodingType: encodingType,
        CommonPrefixes: commonPrefixes,
      },
    }

    return {
      responseBody: response,
    }
  }

  /**
   * This action initiates a multipart upload and returns an upload ID
   *
   * Reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CreateMultipartUpload.html
   *
   * @param command
   */
  async createMultiPartUpload(command: CreateMultipartUploadCommandInput) {
    const uploader = new Uploader(this.storage.backend, this.storage.db, this.storage.location)
    const { Bucket, Key } = command
    const contentEncoding = validateContentEncoding(command.ContentEncoding)
    const expires = formatExpiresHeader(command.Expires)
    const metadata = {
      mimetype: command.ContentType,
      contentEncoding,
      ...(expires ? { expires } : {}),
    }

    mustBeValidBucketName(Bucket)
    mustBeValidKey(Key)

    const bucket = await this.storage.asSuperUser().findBucket(Bucket, 'id,allowed_mime_types')

    if (command.ContentType && bucket.allowed_mime_types && bucket.allowed_mime_types.length > 0) {
      validateMimeType(command.ContentType, bucket.allowed_mime_types || [])
    }

    // Create Multi Part Upload
    const version = await uploader.prepareUpload({
      bucketId: command.Bucket as string,
      objectName: command.Key as string,
      isUpsert: true,
      owner: this.owner,
      userMetadata: command.Metadata,
      metadata,
      uploadType: 's3',
    })

    const uploadId = await this.storage.backend.createMultiPartUpload(
      storageS3Bucket,
      this.storage.location.getKeyLocation({
        bucketId: command.Bucket as string,
        objectName: command.Key as string,
        tenantId: this.tenantId,
      }),
      version,
      command.ContentType || '',
      command.CacheControl || '',
      undefined,
      contentEncoding
    )

    if (!uploadId) {
      throw ERRORS.InvalidUploadId(uploadId)
    }

    const signature = this.uploadSignature({ in_progress_size: 0 })
    await this.storage.db
      .asSuperUser()
      .createMultipartUpload(
        uploadId,
        Bucket,
        Key,
        version,
        signature,
        this.owner,
        command.Metadata,
        metadata
      )

    return {
      responseBody: {
        InitiateMultipartUploadResult: {
          Bucket: command.Bucket,
          Key: `${command.Key}`,
          UploadId: uploadId,
        },
      },
    }
  }

  /**
   * Completes a multipart upload by assembling previously uploaded parts.
   *
   * Reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html
   *
   * @param command
   */
  async completeMultiPartUpload(command: CompleteMultipartUploadCommandInput) {
    const uploader = new Uploader(this.storage.backend, this.storage.db, this.storage.location)
    const { Bucket, Key, UploadId } = command

    if (!UploadId) {
      throw ERRORS.InvalidUploadId()
    }

    const createOnly = isCreateOnlyWrite(command.IfNoneMatch)

    const multiPartUpload = await this.storage.db
      .asSuperUser()
      .findMultipartUpload(UploadId, 'id,version,user_metadata,metadata,bucket_id,key')

    assertMultipartUploadIdentity(multiPartUpload, Bucket, Key, UploadId)

    try {
      await uploader.canUpload({
        bucketId: Bucket as string,
        objectName: Key as string,
        isUpsert: !createOnly,
        owner: this.owner,
        userMetadata: multiPartUpload.user_metadata || undefined,
        metadata: multiPartUpload.metadata || undefined,
      })
    } catch (e) {
      // The parts are not assembled yet, so the upload stays open for a retry or an abort
      throw createOnly ? asPreconditionFailed(e) : e
    }

    const parts = command.MultipartUpload?.Parts || []

    assertPartsAscending(parts)

    // Older schemas have no locked bucket read in completeUpload. Resolve their
    // limit before consuming the upload so a failed lookup remains retryable.
    const bucket = (await this.storage.db.hasMigration('object-versioning-core'))
      ? undefined
      : await this.storage.db.asSuperUser().findBucketById(Bucket as string, 'file_size_limit')
    const maxFileSize = await getFileSizeLimit(this.storage.db.tenantId, bucket?.file_size_limit)

    if (parts.length === 0) {
      const allParts = await this.storage.db.asSuperUser().listParts(UploadId, {
        maxParts: 10000,
      })

      parts.push(
        ...allParts.map((part) => ({
          PartNumber: part.part_number,
          ETag: part.etag,
        }))
      )
    }

    const resp = await this.storage.backend.completeMultipartUpload(
      storageS3Bucket,
      this.storage.location.getKeyLocation({
        bucketId: Bucket as string,
        objectName: Key as string,
        tenantId: this.tenantId,
      }),
      UploadId as string,
      multiPartUpload.version,
      parts,
      { removePrefix: true }
    )

    const metadata = await this.storage.backend.headObject(
      storageS3Bucket,
      this.storage.location.getKeyLocation({
        bucketId: Bucket as string,
        objectName: Key as string,
        tenantId: this.tenantId,
      }),
      resp.version
    )

    const storedExpires = readStoredExpires(multiPartUpload.metadata)
    if (storedExpires) {
      metadata.expires = storedExpires
    }

    try {
      await uploader.completeUpload({
        bucketId: Bucket as string,
        objectName: Key as string,
        version: resp.version,
        isUpsert: !createOnly,
        uploadType: 's3',
        objectMetadata: metadata,
        owner: this.owner,
        userMetadata: multiPartUpload.user_metadata || undefined,
        maxFileSize,
        uniqueVersion: resp.version !== multiPartUpload.version,
      })
    } catch (e) {
      const lostCreate = createOnly && isStorageError(ErrorCode.KeyAlreadyExists, e)
      if (lostCreate || isStorageError(ErrorCode.EntityTooLarge, e)) {
        // The backend has consumed the upload and completeUpload discarded any
        // uncommitted bytes it assembled, so the upload can't be completed again:
        // remove it instead of leaving it listed as open.
        try {
          await this.storage.db.asSuperUser().deleteMultipartUpload(UploadId)
        } catch (cleanupError) {
          logSchema.error(logger, 'Failed to remove a consumed multipart upload', {
            type: 's3',
            error: cleanupError,
          })
        }
        throw lostCreate ? ERRORS.PreconditionFailed(e) : e
      }
      throw e
    }

    await this.storage.db.asSuperUser().deleteMultipartUpload(UploadId)

    return {
      responseBody: {
        CompleteMultipartUploadResult: {
          Location: `${Bucket}/${Key}`,
          Bucket,
          Key,
          ChecksumCRC32: resp.ChecksumCRC32,
          ChecksumCRC32C: resp.ChecksumCRC32C,
          ChecksumSHA1: resp.ChecksumSHA1,
          ChecksumSHA256: resp.ChecksumSHA256,
          ETag: resp.ETag,
        },
      },
    }
  }

  /**
   * Uploads a part in a multipart upload.
   *
   * Reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_UploadPart.html
   * @param command
   * @param signal
   */
  async uploadPart(command: UploadPartCommandInput, { signal }: { signal?: AbortSignal }) {
    if (signal?.aborted) {
      throw ERRORS.AbortedTerminate('UploadPart aborted')
    }

    const { Bucket, PartNumber, UploadId, Key, Body, ContentLength } = command

    if (!UploadId) {
      throw ERRORS.InvalidUploadId()
    }

    if (!Bucket) {
      throw ERRORS.MissingParameter('Bucket')
    }

    if (typeof ContentLength === 'undefined') {
      throw ERRORS.MissingContentLength()
    }

    const multipartData = await this.storage.db
      .asSuperUser()
      .findMultipartUpload(UploadId, 'version,user_metadata,metadata,bucket_id,key')

    assertMultipartUploadIdentity(multipartData, Bucket, Key, UploadId)

    const bucket = await this.storage.asSuperUser().findBucket(Bucket, 'file_size_limit')
    const maxFileSize = await getFileSizeLimit(this.storage.db.tenantId, bucket?.file_size_limit)

    const uploader = new Uploader(this.storage.backend, this.storage.db, this.storage.location)

    await uploader.canUpload({
      bucketId: Bucket as string,
      objectName: Key as string,
      owner: this.owner,
      isUpsert: true,
      userMetadata: multipartData.user_metadata || undefined,
      metadata: multipartData.metadata || undefined,
    })

    const replacedPartId = await this.shouldAllowPartUpload(
      UploadId,
      PartNumber || 0,
      ContentLength,
      maxFileSize
    )

    if (signal?.aborted) {
      await this.releasePartUploadProgress(UploadId, ContentLength)
      throw ERRORS.AbortedTerminate('UploadPart aborted')
    }

    const proxy = new PassThrough()

    if (Body instanceof Readable) {
      proxy.on('error', () => {
        Body.unpipe(proxy)
      })

      Body.on('error', (err) => {
        if (!proxy.closed) {
          proxy.destroy(err)
        }
      })
    }

    const body = Body instanceof Readable ? Body.pipe(proxy) : Readable.from(Body as Buffer)

    let uploaded = false
    try {
      const uploadPart = await stream.pipeline(
        body,
        new ByteCounterStream(ContentLength, ContentLength),
        async (stream, options) => {
          return this.storage.backend.uploadPart(
            storageS3Bucket,
            this.storage.location.getKeyLocation({
              bucketId: Bucket as string,
              objectName: Key as string,
              tenantId: this.tenantId,
            }),
            multipartData.version,
            UploadId,
            PartNumber || 0,
            stream as Readable,
            ContentLength,
            options?.signal
          )
        },
        { signal }
      )
      uploaded = true

      await this.recordUploadPart(
        {
          upload_id: UploadId,
          version: multipartData.version,
          part_number: PartNumber || 0,
          size: ContentLength,
          etag: uploadPart.ETag || '',
          key: Key as string,
          bucket_id: Bucket,
          owner_id: this.owner,
        },
        replacedPartId
      )

      return {
        headers: {
          etag: uploadPart.ETag || '',
          'Access-Control-Expose-Headers': 'etag',
        },
      }
    } catch (e) {
      if (!uploaded) {
        await this.releasePartUploadProgress(UploadId, ContentLength)
      }

      if (e instanceof Error && e.name === 'AbortError') {
        throw ERRORS.AbortedTerminate('UploadPart aborted')
      }

      throw e
    }
  }

  /**
   * Adds an object to a bucket.
   *
   * Reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html
   *
   * @param command
   * @param options
   */
  async putObject(
    command: PutObjectCommandInput,
    options: {
      signal?: AbortSignal
      isTruncated: () => boolean
      declaredContentLength?: number
    }
  ) {
    const uploader = new Uploader(this.storage.backend, this.storage.db, this.storage.location)
    const contentEncoding = validateContentEncoding(command.ContentEncoding)

    mustBeValidBucketName(command.Bucket)
    mustBeValidKey(command.Key)
    const createOnly = isCreateOnlyWrite(command.IfNoneMatch)

    try {
      const upload = await uploader.upload({
        bucketId: command.Bucket as string,
        file: {
          body: command.Body as Readable,
          cacheControl: command.CacheControl!,
          expires: formatExpiresHeader(command.Expires),
          contentEncoding,
          mimeType: command.ContentType!,
          contentLength: command.ContentLength,
          declaredContentLength: options.declaredContentLength,
          isTruncated: options.isTruncated,
        },
        objectName: command.Key as string,
        userMetadata: command.Metadata,
        owner: this.owner,
        isUpsert: !createOnly,
        uploadType: 's3',
        signal: options.signal,
      })

      return {
        headers: {
          etag: upload.metadata.eTag,
        },
      }
    } catch (e) {
      throw createOnly ? asPreconditionFailed(e) : e
    }
  }

  /**
   * This operation aborts a multipart upload
   *
   * Reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_AbortMultipartUpload.html
   *
   * @param command
   */
  async abortMultipartUpload(command: AbortMultipartUploadCommandInput) {
    const { Bucket, Key, UploadId } = command

    if (!UploadId) {
      throw ERRORS.InvalidUploadId()
    }

    if (!Bucket) {
      throw ERRORS.MissingParameter('Bucket')
    }

    if (!Key) {
      throw ERRORS.MissingParameter('Key')
    }

    const multipart = await this.storage.db
      .asSuperUser()
      .findMultipartUpload(UploadId, 'id,version,user_metadata,metadata,bucket_id,key')

    assertMultipartUploadIdentity(multipart, Bucket, Key, UploadId)

    const uploader = new Uploader(this.storage.backend, this.storage.db, this.storage.location)
    await uploader.canUpload({
      bucketId: Bucket,
      objectName: Key,
      owner: this.owner,
      isUpsert: true,
      userMetadata: multipart.user_metadata || undefined,
      metadata: multipart.metadata || undefined,
    })

    try {
      await this.storage.backend.abortMultipartUpload(
        storageS3Bucket,
        this.storage.location.getKeyLocation({
          bucketId: Bucket,
          objectName: Key,
          tenantId: this.tenantId,
        }),
        UploadId,
        multipart.version
      )
    } catch (e) {
      if (!isMissingBackendMultipartUpload(e)) {
        throw e
      }
    }

    await this.storage.db.asSuperUser().deleteMultipartUpload(UploadId)

    return { statusCode: 204 }
  }

  async headObject(command: HeadObjectCommandInput, options?: { opaqueContentEncoding?: boolean }) {
    const { Bucket, Key } = command

    if (!Bucket) {
      throw ERRORS.MissingParameter('Bucket')
    }

    if (!Key) {
      throw ERRORS.MissingParameter('Key')
    }

    rejectVersionId(command.VersionId)
    rejectPartNumberWithRange(command)

    const isPart = command.PartNumber !== undefined
    const r = await this.storage.backend.headObject(Bucket, Key, undefined, {
      partNumber: command.PartNumber,
    })
    const cacheControl = r.cacheControl || ''
    const contentEncoding = r.contentEncoding || ''
    const eTag = r.eTag || ''
    const lastModified = r.lastModified?.toUTCString() || ''

    if (
      isNotModifiedByConditions({
        ifMatch: command.IfMatch,
        ifNoneMatch: command.IfNoneMatch,
        ifModifiedSince: command.IfModifiedSince,
        ifUnmodifiedSince: command.IfUnmodifiedSince,
        eTag,
        lastModified: r.lastModified,
      })
    ) {
      return {
        statusCode: 304,
        headers: finishHeadObjectHeaders(
          {
            'cache-control': cacheControl,
            'content-encoding': contentEncoding,
            etag: eTag,
            'last-modified': lastModified,
          },
          command,
          r.mimetype,
          { notModified: true, opaqueContentEncoding: options?.opaqueContentEncoding }
        ),
      }
    }

    const size = parseObjectSize(r.contentLength)
    const range =
      command.Range && size !== undefined ? parseS3RangeHeader(command.Range, size) : undefined

    return {
      ...(range ? { statusCode: 206 } : {}),
      ...(isPart ? { statusCode: r.httpStatusCode } : {}),
      headers: finishHeadObjectHeaders(
        {
          ...(range ? { 'content-range': `bytes ${range.fromByte}-${range.toByte}/${size}` } : {}),
          'cache-control': cacheControl,
          'content-encoding': contentEncoding,
          'content-length': String(range?.size ?? size ?? 0),
          ...(isPart ? getPartHeaders(r) : {}),
          'content-type': r.mimetype || '',
          etag: eTag,
          'last-modified': lastModified,
        },
        command,
        r.mimetype,
        { opaqueContentEncoding: options?.opaqueContentEncoding }
      ),
    }
  }

  async getObjectAttributes(
    command: Omit<GetObjectAttributesCommandInput, 'ObjectAttributes'> & {
      ObjectAttributes?: string[]
    },
    options?: { iceberg?: boolean }
  ) {
    const { Bucket, Key, ObjectAttributes } = command
    if (!Bucket) throw ERRORS.MissingParameter('Bucket')
    if (!Key) throw ERRORS.MissingParameter('Key')
    if (!ObjectAttributes?.length) throw ERRORS.MissingParameter('x-amz-object-attributes')
    if (command.VersionId !== undefined) {
      throw ERRORS.NotSupported('S3 object versioning (versionId)')
    }

    const allowed = new Set(['ETag', 'ObjectSize', 'StorageClass', 'Checksum', 'ObjectParts'])
    if (ObjectAttributes.some((attribute) => !allowed.has(attribute))) {
      throw ERRORS.InvalidArgument('Invalid object attribute')
    }

    let size: number | undefined
    let etag: string | undefined
    let lastModified: string | undefined
    let versionId: string | undefined
    if (options?.iceberg) {
      const object = await this.storage.backend.headObject(Bucket, Key, undefined)
      size = object.size
      etag = object.eTag
      lastModified = object.lastModified?.toUTCString()
    } else {
      const object = await this.storage
        .from(Bucket)
        .findObject(Key, 'metadata,updated_at,version,is_versioned')
      if (!object) throw ERRORS.NoSuchKey(Key)
      size = parseMetadataNumber(object.metadata?.size)
      etag = typeof object.metadata?.eTag === 'string' ? object.metadata.eTag : undefined
      lastModified = object.updated_at ? new Date(object.updated_at).toUTCString() : undefined
      versionId = object.is_versioned ? object.version : undefined
    }

    return {
      headers: {
        ...(lastModified ? { 'last-modified': lastModified } : {}),
        ...(versionId ? { 'x-amz-version-id': versionId } : {}),
      },
      responseBody: {
        GetObjectAttributesResponse: {
          ...(ObjectAttributes.includes('ETag') && etag !== undefined
            ? { ETag: etag.replace(/^"|"$/g, '') }
            : {}),
          ...(ObjectAttributes.includes('StorageClass') ? { StorageClass: 'STANDARD' } : {}),
          ...(ObjectAttributes.includes('ObjectSize') && size !== undefined
            ? { ObjectSize: size }
            : {}),
        },
      },
    }
  }

  /**
   * The HEAD operation retrieves metadata from an object without returning the object itself. This operation is useful if you're interested only in an object's metadata.
   *
   * Reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html
   *
   * @param command
   * @param opts
   */
  async dbHeadObject(
    command: HeadObjectCommandInput,
    options?: {
      opaqueContentEncoding?: boolean
      /**
       * Returns the signal that cancels a read from the storage backend. Called only when the
       * handler makes that read, so other requests allocate no abort controller.
       */
      signal?: () => AbortSignal
    },
    retryMissingPart = true
  ): Promise<{ statusCode?: number; headers: ReturnType<typeof finishHeadObjectHeaders> }> {
    const { Bucket, Key } = command

    if (!Bucket) {
      throw ERRORS.MissingParameter('Bucket')
    }

    if (!Key) {
      throw ERRORS.MissingParameter('Key')
    }

    rejectVersionId(command.VersionId)
    rejectPartNumberWithRange(command)

    const object = await this.storage
      .from(Bucket)
      .findObject(Key, 'version,metadata,user_metadata,created_at,updated_at')

    if (!object) {
      throw ERRORS.NoSuchKey(Key)
    }

    const cacheControl = (object.metadata?.cacheControl as string) || ''
    const contentEncoding = (object.metadata?.contentEncoding as string) || ''
    const expires = readStoredExpires(object.metadata) || ''
    const eTag = (object.metadata?.eTag as string) || ''
    const lastModified = object.updated_at ? new Date(object.updated_at) : undefined
    const lastModifiedHeader =
      lastModified && !Number.isNaN(lastModified.getTime()) ? lastModified.toUTCString() : ''
    // metadata is a jsonb column: a type that is not a string is not sent
    const contentType =
      typeof object.metadata?.mimetype === 'string' ? object.metadata.mimetype : ''

    // updated_at is written after the backend object and moves on every row update, so it is
    // never earlier than the Last-Modified that GetObject reports. It can show that
    // If-Unmodified-Since holds, but not that it fails. Before answering 412 on it, ask the
    // backend for its own Last-Modified, so a date taken from GetObject gives the same answer
    // on HEAD. If the backend cannot answer, updated_at decides.
    let ifUnmodifiedSince = command.IfUnmodifiedSince
    if (failsIfUnmodifiedSince({ ifMatch: command.IfMatch, ifUnmodifiedSince, lastModified })) {
      const backendLastModified = await this.backendLastModified(
        Bucket,
        Key,
        object.version,
        options?.signal?.()
      )
      if (
        backendLastModified &&
        !failsIfUnmodifiedSince({ ifUnmodifiedSince, lastModified: backendLastModified })
      ) {
        ifUnmodifiedSince = undefined
      }
    }

    if (
      isNotModifiedByConditions({
        ifMatch: command.IfMatch,
        ifNoneMatch: command.IfNoneMatch,
        ifModifiedSince: command.IfModifiedSince,
        ifUnmodifiedSince,
        eTag,
        lastModified,
      })
    ) {
      return {
        statusCode: 304,
        headers: finishHeadObjectHeaders(
          {
            'cache-control': cacheControl,
            'content-encoding': contentEncoding,
            expires,
            etag: eTag,
            'last-modified': lastModifiedHeader,
          },
          command,
          contentType,
          { notModified: true, opaqueContentEncoding: options?.opaqueContentEncoding }
        ),
      }
    }

    let metadataHeaders: Record<string, unknown> = {}

    if (object.user_metadata) {
      metadataHeaders = toAwsMetadataHeaders(object.user_metadata)
    }

    const size = parseObjectSize(object.metadata?.size)
    const range =
      command.Range && size !== undefined ? parseS3RangeHeader(command.Range, size) : undefined

    // The database does not store part sizes, so only the backend can describe a part
    let part: ObjectMetadata | undefined
    if (command.PartNumber !== undefined) {
      const signal = options?.signal?.()
      try {
        part = await this.storage.backend.headObject(
          this.storage.location.getRootLocation(),
          this.storage.location.getKeyLocation({
            bucketId: Bucket,
            objectName: Key,
            tenantId: this.tenantId,
          }),
          object.version,
          { partNumber: command.PartNumber, confirmMissing: true, signal }
        )
      } catch (error) {
        if (!retryMissingPart || !isMissingBackendObject(error)) {
          throw error
        }
        signal?.throwIfAborted()
        // An overwrite removed this version after the lookup, so start again from the current row
        return this.dbHeadObject(command, options, false)
      }
    }

    return {
      ...(range ? { statusCode: 206 } : {}),
      ...(part ? { statusCode: part.httpStatusCode } : {}),
      headers: finishHeadObjectHeaders(
        {
          ...(range ? { 'content-range': `bytes ${range.fromByte}-${range.toByte}/${size}` } : {}),
          'created-at': (object.created_at as string) || '',
          'cache-control': cacheControl,
          'content-encoding': contentEncoding,
          expires,
          'content-length': String(range?.size ?? size ?? ''),
          ...(part ? getPartHeaders(part) : {}),
          'content-type': contentType,
          etag: eTag,
          'last-modified': lastModifiedHeader,
          ...metadataHeaders,
        },
        command,
        contentType,
        { opaqueContentEncoding: options?.opaqueContentEncoding }
      ),
    }
  }

  async getObjectTagging(command: GetObjectTaggingCommandInput) {
    const { Bucket, Key } = command

    if (!Bucket) {
      throw ERRORS.MissingParameter('Bucket')
    }

    if (!Key) {
      throw ERRORS.MissingParameter('Key')
    }

    await this.withBucketCheckOnNoSuchKey(Bucket, () =>
      this.storage.from(Bucket).findObject(Key, 'id')
    )

    // TODO: implement tagging when supported
    return {
      responseBody: {
        Tagging: {
          TagSet: null,
        },
      },
    }
  }

  /**
   * Reads Last-Modified from the storage backend for an object the database already resolved.
   * Returns undefined when the backend cannot answer, so the caller keeps the database value.
   */
  private async backendLastModified(
    bucket: string,
    key: string,
    version: string | undefined,
    signal?: AbortSignal
  ): Promise<Date | undefined> {
    const root = this.storage.location.getRootLocation()
    const location = this.storage.location.getKeyLocation({
      bucketId: bucket,
      objectName: key,
      tenantId: this.tenantId,
    })

    try {
      const { lastModified } = await this.storage.backend.headObject(root, location, version, {
        signal,
      })
      return lastModified && !Number.isNaN(lastModified.getTime()) ? lastModified : undefined
    } catch {
      return undefined
    }
  }

  /**
   * Retrieves an object from Amazon S3.
   *
   * Reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html
   *
   * @param command
   * @param options
   */
  async getObject(
    command: GetObjectCommandInput,
    options?: { skipDbCheck?: boolean; signal?: AbortSignal; opaqueContentEncoding?: boolean }
  ) {
    rejectVersionId(command.VersionId)
    rejectPartNumberWithRange(command)
    const bucket = command.Bucket as string
    const key = command.Key as string

    type StoredObject = Partial<Pick<Obj, 'version' | 'user_metadata' | 'metadata'>>
    const resolveObject = options?.skipDbCheck
      ? undefined
      : (): Promise<StoredObject> =>
          this.withBucketCheckOnNoSuchKey(bucket, () =>
            this.storage.from(bucket).findObject(key, 'version,user_metadata,metadata')
          )
    let object: StoredObject = resolveObject ? await resolveObject() : {}

    const range = normalizeS3RangeHeader(command.Range)

    let response: ObjectResponse | undefined
    let upstream304: Record<string, string> | undefined
    try {
      response = await readObjectContent({
        object,
        resolveObject,
        signal: options?.signal,
        read: (current) => {
          object = current
          return this.storage.backend.getObject(
            this.storage.location.getRootLocation(),
            this.storage.location.getKeyLocation({
              bucketId: bucket,
              objectName: key,
              tenantId: this.tenantId,
            }),
            current.version,
            {
              ifMatch: command.IfMatch,
              ifModifiedSince: command.IfModifiedSince?.toISOString(),
              ifNoneMatch: command.IfNoneMatch,
              ifUnmodifiedSince: command.IfUnmodifiedSince?.toISOString(),
              range,
              rangeMode: range ? 's3' : undefined,
              partNumber: command.PartNumber,
            },
            options?.signal
          )
        },
      })
    } catch (error) {
      // With partNumber, a 416 means that the part does not exist
      if (
        isS3Error(error) &&
        error.$metadata.httpStatusCode === 416 &&
        command.PartNumber === undefined
      ) {
        throw upstreamInvalidRangeError(error, object.metadata?.size, error.message)
      }
      // The S3 SDK rejects on a 304; the file backend returns it as a value.
      if (!isS3Error(error) || error.$metadata.httpStatusCode !== 304) {
        throw error
      }
      upstream304 = error.$response?.headers
    }

    // Some S3-compatible backends (e.g. RustFS) answer a positive suffix range on a
    // 0-byte object with 206 and `bytes 0--1/0` instead of ignoring Range.
    const ignoredEmptySuffix206 =
      response?.httpStatusCode === 206 && response.metadata.contentRange?.endsWith('/0')

    const headers: Record<string, string> = response
      ? {
          'cache-control': response.metadata.cacheControl,
          'content-encoding': response.metadata.contentEncoding || '',
          'content-length':
            (response.httpStatusCode === 304
              ? response.metadata.size
              : response.metadata.contentLength
            )?.toString() || '0',
          'content-range': ignoredEmptySuffix206
            ? ''
            : response.metadata.contentRange?.toString() || '',
          ...(response.metadata.partsCount
            ? { 'x-amz-mp-parts-count': String(response.metadata.partsCount) }
            : {}),
          'content-type': response.metadata.mimetype,
          etag: response.metadata.eTag,
          'last-modified': response.metadata.lastModified?.toUTCString() || '',
          ...(object.user_metadata ? toAwsMetadataHeaders(object.user_metadata) : {}),
        }
      : {
          'cache-control': upstream304?.['cache-control'] || '',
          'content-encoding': normalizeContentEncoding(upstream304?.['content-encoding']) || '',
          etag: upstream304?.etag || '',
          'last-modified': upstream304?.['last-modified'] || '',
        }

    const expires = readStoredExpires(object.metadata)
    if (expires) {
      headers.expires = expires
    }

    applyResponseOverrides(headers, command)

    // After the overrides, since response-content-type can turn any object into active content
    const activeContentType = response
      ? headers['content-type']
      : (headers['content-type'] ?? object.metadata?.mimetype)
    Object.assign(headers, getActiveContentHeaders(activeContentType, Boolean(response?.body)))

    // S3 leaves Content-Type out of a 304, even with a response-content-type override
    const statusCode = response ? (ignoredEmptySuffix206 ? 200 : response.httpStatusCode) : 304
    if (statusCode === 304) {
      delete headers['content-type']
    }

    return {
      headers: withOpaqueContentEncoding(headers, options?.opaqueContentEncoding),
      responseBody: response?.body,
      statusCode,
    }
  }

  /**
   * Removes an object from a bucket.
   *
   * Reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html
   *
   * @param command
   */
  async deleteObject(command: DeleteObjectCommandInput) {
    const { Bucket, Key } = command

    if (!Bucket) {
      throw ERRORS.MissingParameter('Bucket')
    }

    if (!Key) {
      throw ERRORS.MissingParameter('Key')
    }

    rejectVersionId(command.VersionId)

    try {
      await this.storage.from(Bucket).deleteObject(Key, undefined, { owner: this.owner })
    } catch (e) {
      if (!isStorageError(ErrorCode.NoSuchKey, e)) {
        throw e
      }

      await this.storage.asSuperUser().findBucket(Bucket)
    }

    return {
      statusCode: 204,
    }
  }

  /**
   * This operation enables you to delete multiple objects from a bucket using a single HTTP request.
   *
   * Reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html
   *
   * @param command
   */
  async deleteObjects(command: DeleteObjectsCommandInput) {
    const { Bucket, Delete } = command

    if (!Bucket) {
      throw ERRORS.MissingParameter('Bucket')
    }

    if (!Delete) {
      throw ERRORS.MissingParameter('Delete')
    }

    if (!Array.isArray(Delete.Objects)) {
      throw ERRORS.InvalidParameter('Objects')
    }

    if (Delete.Objects.length === 0) {
      await this.storage.asSuperUser().findBucket(Bucket)
      return { responseBody: { DeleteResult: { Deleted: [], Error: [] } } }
    }

    const requestedKeys: string[] = []
    for (const object of Delete.Objects) {
      rejectVersionId(object.VersionId)
      if (object.Key !== undefined) {
        requestedKeys.push(object.Key || '')
      }
    }

    const deletedObjects = await this.storage
      .from(Bucket)
      .deleteObjects(requestedKeys, { owner: this.owner })
    const deletedNames = new Set<string>()
    for (const object of deletedObjects) {
      deletedNames.add(object.name)
    }

    const unresolvedKeys: string[] = []
    for (const key of requestedKeys) {
      if (!deletedNames.has(key)) {
        unresolvedKeys.push(key)
      }
    }

    const remainingObjects =
      unresolvedKeys.length > 0
        ? await this.storage.asSuperUser().from(Bucket).findObjects(unresolvedKeys, 'name')
        : []

    if (deletedObjects.length === 0 && remainingObjects.length === 0) {
      await this.storage.asSuperUser().findBucket(Bucket)
    }

    const remainingNames = new Set<string>()
    for (const object of remainingObjects) {
      remainingNames.add(object.name)
    }

    const deleted: { Key: string }[] = []
    const errors: { Key?: string; Code: string; Message: string }[] = []

    for (const object of Delete.Objects) {
      if (
        object.Key !== undefined &&
        (deletedNames.has(object.Key) || !remainingNames.has(object.Key))
      ) {
        deleted.push({ Key: object.Key })
      } else {
        errors.push({
          Key: object.Key,
          Code: 'AccessDenied',
          Message: 'Access Denied',
        })
      }
    }

    return {
      responseBody: {
        DeleteResult: {
          Deleted: Delete.Quiet ? [] : deleted,
          Error: errors,
        },
      },
    }
  }

  /**
   * Creates a copy of an object that is already stored in Amazon S3.
   *
   * Reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html
   *
   * @param command
   */
  async copyObject(command: CopyObjectCommandInput) {
    const { Bucket, Key, CopySource, MetadataDirective = 'COPY' } = command

    if (!Bucket) {
      throw ERRORS.MissingParameter('Bucket')
    }

    if (!Key) {
      throw ERRORS.MissingParameter('Key')
    }

    if (!CopySource) {
      throw ERRORS.MissingParameter('CopySource')
    }

    rejectVersionedCopySource(CopySource)

    const { bucket: sourceBucket, key: sourceKey } = parseCopySource(CopySource)

    if (!sourceBucket) {
      throw ERRORS.InvalidBucketName('')
    }

    if (!sourceKey) {
      throw ERRORS.MissingParameter('CopySource')
    }

    const copyResult = await this.withBucketCheckOnNoSuchKey(sourceBucket, () =>
      this.storage.from(sourceBucket).copyObject({
        sourceKey,
        destinationBucket: Bucket,
        destinationKey: Key,
        owner: this.owner,
        upsert: true,
        conditions: copySourceConditions(command),
        metadata: {
          cacheControl: command.CacheControl,
          contentEncoding: command.ContentEncoding,
          expires: formatExpiresHeader(command.Expires),
          mimetype: command.ContentType,
        },
        userMetadata: command.Metadata,
        copyMetadata: MetadataDirective === 'COPY',
        uploadType: 's3',
      })
    )

    return {
      responseBody: {
        CopyObjectResult: {
          ETag: copyResult.eTag,
          LastModified: copyResult.lastModified?.toISOString(),
        },
      },
    }
  }

  /**
   * Lists the parts that have been uploaded for a specific multipart upload.
   *
   * Reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListParts.html
   *
   * @param command
   */
  async listParts(command: ListPartsCommandInput) {
    if (!command.UploadId) {
      throw ERRORS.MissingParameter('UploadId')
    }

    const multipart = await this.storage.db
      .asSuperUser()
      .findMultipartUpload(command.UploadId, 'id,bucket_id,key')

    assertMultipartUploadIdentity(multipart, command.Bucket, command.Key, command.UploadId)

    const maxParts = Math.min(command.MaxParts || 1000, 1000)

    const result = await this.storage.db.listParts(command.UploadId, {
      afterPart: command.PartNumberMarker,
      maxParts: maxParts + 1,
    })

    const isTruncated = result.length > maxParts
    const resultCount = isTruncated ? maxParts : result.length
    const nextPartNumberMarker = isTruncated ? result[resultCount - 1].part_number : undefined

    const parts: {
      PartNumber: number
      Size: number
      LastModified: string | undefined
      ETag: string | undefined
    }[] = []
    for (let index = 0; index < resultCount; index++) {
      const part = result[index]
      parts.push({
        PartNumber: part.part_number,
        Size: part.size ?? 0,
        LastModified: part.created_at ? new Date(part.created_at).toISOString() : undefined,
        ETag: part.etag,
      })
    }

    return {
      responseBody: {
        ListPartsResult: {
          Bucket: command.Bucket,
          Key: command.Key,
          UploadId: command.UploadId,
          PartNumberMarker: command.PartNumberMarker,
          NextPartNumberMarker: nextPartNumberMarker,
          MaxParts: maxParts,
          IsTruncated: isTruncated,
          Part: parts,
        },
      },
    }
  }

  /**
   * Uploads a part by copying data from an existing object as data source. To specify the data source, you add the request header x-amz-copy-source in your request. To specify a byte range, you add the request header x-amz-copy-source-range in your request.
   * Reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_UploadPartCopy.html
   *
   * @param command UploadPartCopyCommandInput
   */
  async uploadPartCopy(command: UploadPartCopyCommandInput) {
    const { Bucket, Key, UploadId, PartNumber, CopySource, CopySourceRange } = command

    if (!UploadId) {
      throw ERRORS.MissingParameter('UploadId')
    }

    if (!Bucket) {
      throw ERRORS.MissingParameter('Bucket')
    }

    if (!Key) {
      throw ERRORS.MissingParameter('Key')
    }

    if (!PartNumber) {
      throw ERRORS.MissingParameter('PartNumber')
    }

    if (!CopySource) {
      throw ERRORS.MissingParameter('CopySource')
    }

    rejectVersionedCopySource(CopySource)

    const { bucket: sourceBucketName, key: sourceKey } = parseCopySource(CopySource)

    if (!sourceBucketName) {
      throw ERRORS.NoSuchBucket('')
    }

    if (!sourceKey) {
      throw ERRORS.NoSuchKey('')
    }

    const multipartData = await this.storage.db
      .asSuperUser()
      .findMultipartUpload(UploadId, 'version,user_metadata,metadata,bucket_id,key')

    assertMultipartUploadIdentity(multipartData, Bucket, Key, UploadId)

    // Check if copy source exists
    const copySource = await this.storage
      .from(sourceBucketName)
      .findObject(sourceKey, 'id,name,version,metadata')

    const sourceSize = Number(copySource.metadata?.size ?? 0)
    let copySize = sourceSize
    let rangeBytes: { fromByte: number; toByte: number } | undefined = undefined

    if (CopySourceRange) {
      const range = parseCopySourceRangeHeader(CopySourceRange, sourceSize)
      rangeBytes = range
      copySize = range.size
    }

    const uploader = new Uploader(this.storage.backend, this.storage.db, this.storage.location)

    const [destinationBucket] = await this.storage.db.asSuperUser().withTransaction(async (db) => {
      return Promise.all([
        db.findBucketById(Bucket, 'file_size_limit'),
        db.findBucketById(sourceBucketName, 'id'),
      ])
    })
    const maxFileSize = await getFileSizeLimit(
      this.storage.db.tenantId,
      destinationBucket?.file_size_limit
    )

    await uploader.canUpload({
      bucketId: Bucket,
      objectName: Key,
      owner: this.owner,
      isUpsert: true,
      userMetadata: multipartData.user_metadata || undefined,
      metadata: multipartData.metadata || undefined,
    })

    const sourceKeyLocation = this.storage.location.getKeyLocation({
      bucketId: sourceBucketName,
      objectName: copySource.name,
      tenantId: this.tenantId,
    })
    const conditions = copySourceConditions(command)
    // Reject failed conditions before reserving multipart bytes.
    if (conditions) {
      try {
        await this.storage.backend.checkCopySourcePreconditions(
          storageS3Bucket,
          sourceKeyLocation,
          copySource.version,
          conditions
        )
      } catch (e) {
        throw copySourceError(e, sourceKey)
      }
    }

    const replacedPartId = await this.shouldAllowPartUpload(
      UploadId,
      PartNumber,
      copySize,
      maxFileSize
    )

    let uploadPart: Awaited<ReturnType<typeof this.storage.backend.uploadPartCopy>>
    try {
      uploadPart = await this.storage.backend.uploadPartCopy(
        storageS3Bucket,
        this.storage.location.getKeyLocation({
          bucketId: Bucket,
          objectName: Key,
          tenantId: this.tenantId,
        }),
        multipartData.version,
        UploadId,
        PartNumber,
        sourceKeyLocation,
        copySource.version,
        rangeBytes,
        conditions
      )
    } catch (e) {
      await this.releasePartUploadProgress(UploadId, copySize)
      throw copySourceError(e, sourceKey)
    }

    await this.recordUploadPart(
      {
        upload_id: UploadId,
        version: multipartData.version,
        part_number: PartNumber,
        size: copySize,
        etag: uploadPart.eTag || '',
        key: Key,
        bucket_id: Bucket,
        owner_id: this.owner,
      },
      replacedPartId
    )

    return {
      responseBody: {
        CopyPartResult: {
          ETag: uploadPart.eTag || '',
          LastModified: uploadPart.lastModified?.toISOString(),
        },
      },
    }
  }

  parseMetadataHeaders(headers: Record<string, unknown>): Record<string, string> | undefined {
    let metadata: Record<string, string> | undefined
    const metadataPrefix = 'x-amz-meta-'

    for (const key in headers) {
      if (!key.startsWith(metadataPrefix)) {
        continue
      }

      if (!Object.prototype.hasOwnProperty.call(headers, key)) {
        continue
      }

      const value = headers[key]
      if (typeof value !== 'string') {
        continue
      }

      if (!metadata) {
        metadata = {}
      }

      metadata[key.slice(metadataPrefix.length)] = value
    }

    return metadata
  }

  protected uploadSignature({ in_progress_size }: { in_progress_size: number }) {
    return `${encrypt('progress:' + in_progress_size.toString())}`
  }

  protected decryptUploadSignature(signature: string) {
    const originalSignature = decrypt(signature)
    const [, value] = originalSignature.split(':')

    return {
      progress: parseInt(value, 10),
    }
  }

  protected hasValidUploadSignature(
    multipart: Pick<S3MultipartUpload, 'in_progress_size' | 'upload_signature'>
  ) {
    try {
      const { progress } = this.decryptUploadSignature(multipart.upload_signature)
      return progress === multipart.in_progress_size
    } catch {
      return false
    }
  }

  private multipartLogContext(uploadId: string) {
    return {
      type: 's3',
      tenantId: this.tenantId,
      project: this.tenantId,
      metadata: JSON.stringify({ uploadId }),
    }
  }

  private async decrementMultipartProgress(
    db: Pick<Database, 'updateMultipartUploadProgress'>,
    uploadId: string,
    multipart: Pick<S3MultipartUpload, 'in_progress_size' | 'upload_signature'>,
    releaseBytes: number,
    minRemainingBytes = 0
  ) {
    if (releaseBytes <= 0) {
      return
    }

    if (!this.hasValidUploadSignature(multipart)) {
      logSchema.warning(
        logger,
        'Skipped releasing multipart upload progress: invalid signature',
        this.multipartLogContext(uploadId)
      )
      return
    }

    if (multipart.in_progress_size < releaseBytes + minRemainingBytes) {
      logSchema.warning(
        logger,
        'Skipped releasing multipart upload progress: progress lower than expected',
        this.multipartLogContext(uploadId)
      )
      return
    }

    const progress = multipart.in_progress_size - releaseBytes
    const signature = this.uploadSignature({ in_progress_size: progress })
    await db.updateMultipartUploadProgress(uploadId, progress, signature)
  }

  private async releasePartUploadProgress(uploadId: string, contentLength: number): Promise<void> {
    if (contentLength <= 0) {
      return
    }

    try {
      await this.storage.db.asSuperUser().withTransaction(async (db) => {
        const multipart = await db.findMultipartUpload(
          uploadId,
          'in_progress_size,upload_signature',
          { forNoKeyUpdate: true }
        )
        await this.decrementMultipartProgress(db, uploadId, multipart, contentLength)
      })
    } catch (e) {
      logSchema.error(logger, 'Failed to update multipart upload progress', {
        ...this.multipartLogContext(uploadId),
        error: e,
      })
    }
  }

  private computeReplacedPartRelease(
    deletedParts: S3PartUploadSize[],
    expectedReplacedPartId: string | undefined,
    newPartSize: number
  ) {
    const expected = deletedParts.find((deleted) => deleted.id === expectedReplacedPartId)
    if (expected) {
      return {
        releaseBytes: Math.max(0, Number(expected.size)),
        minRemainingBytes: newPartSize,
      }
    }

    // Overlapping writer won first: keep at least max(deleted, new) reserved
    // since either write may have won on the backend.
    if (deletedParts.length !== 1) {
      return { releaseBytes: 0, minRemainingBytes: 0 }
    }

    const deletedSize = Math.max(0, Number(deletedParts[0].size))
    return {
      releaseBytes: Math.min(deletedSize, newPartSize),
      minRemainingBytes: Math.max(deletedSize, newPartSize),
    }
  }

  protected async recordUploadPart(part: S3PartUpload, expectedReplacedPartId?: string) {
    const newPartSize = Number(part.size ?? 0)
    let commitAttempted = false

    try {
      const hasPartsIndex = await this.storage.db.hasMigration('s3-multipart-uploads-parts-index')

      await this.storage.db.asSuperUser().withTransaction(async (db) => {
        if (!hasPartsIndex) {
          await db.insertUploadPart(part)
        } else {
          // FOR NO KEY UPDATE avoids deadlocking with deleteBucket's FK check (40P01).
          const multipart = await db.findMultipartUpload(
            part.upload_id,
            'in_progress_size,upload_signature',
            { forNoKeyUpdate: true }
          )
          const deletedParts = await db.replaceUploadPart(part)
          if (deletedParts.length > 0) {
            const { releaseBytes, minRemainingBytes } = this.computeReplacedPartRelease(
              deletedParts,
              expectedReplacedPartId,
              newPartSize
            )
            await this.decrementMultipartProgress(
              db,
              part.upload_id,
              multipart,
              releaseBytes,
              minRemainingBytes
            )
          }
        }
        commitAttempted = true
      })
    } catch (e) {
      if (!commitAttempted || isDefinitiveCommitRollbackError(e)) {
        await this.releasePartUploadProgress(part.upload_id, newPartSize)
      }
      throw e
    }
  }

  protected async shouldAllowPartUpload(
    uploadId: string,
    partNumber: number,
    contentLength: number,
    maxFileSize: number
  ): Promise<string | undefined> {
    const hasPartsIndex = await this.storage.db.hasMigration('s3-multipart-uploads-parts-index')

    return this.storage.db.asSuperUser().withTransaction(async (db) => {
      const multipart = await db.findMultipartUpload(
        uploadId,
        'in_progress_size,upload_signature',
        {
          forNoKeyUpdate: true,
        }
      )

      if (!this.hasValidUploadSignature(multipart)) {
        throw ERRORS.InvalidUploadSignature()
      }

      if (contentLength > maxFileSize) {
        throw ERRORS.EntityTooLarge()
      }

      const replacedPart =
        hasPartsIndex && multipart.in_progress_size > 0
          ? await db.findUploadPart(uploadId, partNumber)
          : undefined
      const replacedSize = Math.max(0, Number(replacedPart?.size ?? 0))
      const currentProgress = multipart.in_progress_size + contentLength

      if (multipart.in_progress_size - replacedSize + contentLength > maxFileSize) {
        throw ERRORS.EntityTooLarge()
      }

      const signature = this.uploadSignature({ in_progress_size: currentProgress })
      await db.updateMultipartUploadProgress(uploadId, currentProgress, signature)
      return replacedPart?.id
    })
  }

  private async withBucketCheckOnNoSuchKey<T>(bucket: string, fn: () => Promise<T>): Promise<T> {
    try {
      return await fn()
    } catch (e) {
      if (isStorageError(ErrorCode.NoSuchKey, e)) {
        await this.storage.asSuperUser().findBucket(bucket)
      }
      throw e
    }
  }
}

function toAwsMetadataHeaders(records: Record<string, unknown>) {
  const metadataHeaders: Record<string, unknown> = {}
  let missingCount = 0

  for (const key in records) {
    if (!Object.prototype.hasOwnProperty.call(records, key)) {
      continue
    }

    if (key.length === 0) {
      missingCount++
      continue
    }

    const value = records[key]
    const headerName = 'x-amz-meta-' + key.toLowerCase()
    if (typeof value === 'string' && isUSASCII(value)) {
      const previousValue = metadataHeaders[headerName]
      const headerValue = previousValue === undefined ? value : `${previousValue},${value}`
      if (isValidHeader(headerName, headerValue)) {
        metadataHeaders[headerName] = headerValue
        continue
      }
    }
    missingCount++
  }

  if (missingCount > 0) {
    metadataHeaders['x-amz-missing-meta'] = missingCount
  }

  return metadataHeaders
}

function isUSASCII(str: string): boolean {
  for (let i = 0; i < str.length; i++) {
    if (str.charCodeAt(i) > 127) {
      return false
    }
  }
  return true
}

function failsIfUnmodifiedSince({
  ifMatch,
  ifUnmodifiedSince,
  lastModified,
}: {
  ifMatch?: string
  ifUnmodifiedSince?: Date
  lastModified?: Date
}): boolean {
  // RFC 9110 13.1.4: If-Unmodified-Since is ignored when If-Match is present.
  return (
    ifMatch === undefined &&
    ifUnmodifiedSince !== undefined &&
    !Number.isNaN(ifUnmodifiedSince.getTime()) &&
    lastModified !== undefined &&
    !Number.isNaN(lastModified.getTime()) &&
    toSeconds(lastModified) > toSeconds(ifUnmodifiedSince)
  )
}

function isNotModifiedByConditions({
  ifMatch,
  ifNoneMatch,
  ifModifiedSince,
  ifUnmodifiedSince,
  eTag = '',
  lastModified,
}: {
  ifMatch?: string
  ifNoneMatch?: string
  ifModifiedSince?: Date
  ifUnmodifiedSince?: Date
  eTag?: string
  lastModified?: Date
}): boolean {
  const validLastModified =
    lastModified && !Number.isNaN(lastModified.getTime()) ? lastModified : undefined

  // RFC 9110 13.1.4: If-Unmodified-Since is ignored when If-Match is present.
  if (ifMatch !== undefined) {
    const matched =
      ifMatch.trim() === '*' ||
      (Boolean(eTag) && matchesETag(ifMatch, eTag, { comparison: 'strong' }))
    if (!matched) {
      throw ERRORS.PreconditionFailed()
    }
  } else if (failsIfUnmodifiedSince({ ifUnmodifiedSince, lastModified: validLastModified })) {
    throw ERRORS.PreconditionFailed()
  }

  // RFC 9110 13.1.3: If-Modified-Since is ignored when If-None-Match is present.
  if (ifNoneMatch !== undefined) {
    return ifNoneMatch.trim() === '*' || (Boolean(eTag) && matchesETag(ifNoneMatch, eTag))
  }

  if (
    ifModifiedSince !== undefined &&
    !Number.isNaN(ifModifiedSince.getTime()) &&
    validLastModified !== undefined &&
    toSeconds(validLastModified) <= toSeconds(ifModifiedSince)
  ) {
    return true
  }

  return false
}
