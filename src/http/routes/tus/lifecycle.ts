import { SIGNED_URL_SCOPE_UPLOAD } from '@internal/auth'
import type { TenantConnection } from '@internal/database'
import { ERRORS, ErrorCode, isRenderableError, StorageBackendError } from '@internal/errors'
import { logSchema, RequestLogContext } from '@internal/monitoring'
import type { Database } from '@storage/database'
import { UploadId } from '@storage/protocols/tus'
import type { Bucket } from '@storage/schemas'
import { Storage } from '@storage/storage'
import {
  type CommitPhase,
  checkCommittedVersion,
  cleanupUncommittedObject,
  Uploader,
} from '@storage/uploader'
import { validateContentEncoding } from '@storage/validators/content-encoding'
import { validateMimeType } from '@storage/validators/mime-type'
import { DataStore, Metadata, ERRORS as TUS_ERRORS, Upload } from '@tus/server'
import { randomUUID } from 'crypto'
import type { FastifyBaseLogger } from 'fastify'
import http from 'http'
import type { ServerRequest as Request } from 'srvx'

import { getConfig } from '../../../config'

const { storageS3Bucket, tusPath, requestAllowXForwardedPrefix, storagePublicUrl, dbServiceRole } =
  getConfig()
const parsedPublicUrl = storagePublicUrl ? new URL(storagePublicUrl) : undefined
const reExtractFileID = /([^/]+)\/?$/

export const SIGNED_URL_SUFFIX = '/sign'

/**
 * Validates that the request object exists and returns it
 * @throws {Error} If the request object is missing
 */
function getNodeRequest(rawReq: Request): MultiPartRequest {
  const req = rawReq.runtime?.node?.req as MultiPartRequest

  if (!req) {
    throw ERRORS.InternalError(undefined, 'Request object is missing')
  }

  return req
}

const TUS_UPLOAD_BUCKET_COLUMNS = 'id, file_size_limit, allowed_mime_types'

type TusUploadBucket = Pick<Bucket, 'id' | 'file_size_limit' | 'allowed_mime_types'>

export type MultiPartRequest = http.IncomingMessage & {
  executionError?: Error
  log: FastifyBaseLogger
  upload: RequestLogContext & {
    tenantId: string
    storage: Storage
    db: TenantConnection
    owner?: string
    isUpsert: boolean
    isSigned: boolean
    signatureVerified?: boolean
    signedMaxSize?: number
    signedContentType?: string
    bucket?: TusUploadBucket
    resources?: string[]
  }
}

type TusError = { status_code: number; body: string }

function getTusError(error: { render(): { statusCode: string; message: string } }): TusError {
  const renderedError = error.render()
  return {
    status_code: parseInt(renderedError.statusCode, 10),
    body: renderedError.message,
  }
}

export async function verifySignedUploadRequest(req: MultiPartRequest, uploadID: UploadId) {
  if (!req.upload.isSigned) {
    return false
  }

  if (req.upload.signatureVerified) {
    return true
  }

  const signature = req.headers['x-signature']
  if (!signature || typeof signature !== 'string') {
    throw ERRORS.InvalidSignature('Missing x-signature header')
  }

  const payload = await req.upload.storage
    .from(uploadID.bucket)
    .verifyObjectSignature(signature, uploadID.objectName, SIGNED_URL_SCOPE_UPLOAD)

  req.upload.owner = payload?.owner
  req.upload.isUpsert = payload?.upsert ?? false
  req.upload.signedMaxSize = payload?.maxSize
  req.upload.signedContentType = payload?.contentType
  req.upload.signatureVerified = true
  return true
}

export async function findUploadBucket(
  req: MultiPartRequest,
  bucketId: string
): Promise<TusUploadBucket> {
  if (req.upload.bucket?.id === bucketId) {
    return req.upload.bucket
  }

  const bucket = await req.upload.storage
    .asSuperUser()
    .findBucket(bucketId, TUS_UPLOAD_BUCKET_COLUMNS)

  req.upload.bucket = bucket
  return bucket
}

/**
 * Runs on every TUS incoming request
 */
export async function onIncomingRequest(rawReq: Request, id: string, datastore: DataStore) {
  const req = getNodeRequest(rawReq)
  const uploadID = UploadId.fromString(id)

  req.upload.resources = [`${uploadID.bucket}/${uploadID.objectName}`]

  if (await verifySignedUploadRequest(req, uploadID)) {
    return
  }

  // Options and HEAD request don't need to be authorized
  if (rawReq.method === 'OPTIONS' || req.method === 'HEAD') {
    return
  }

  // All other requests need to be authorized if they have permission to upload
  const isUpsert = req.upload.isUpsert
  const uploader = new Uploader(
    req.upload.storage.backend,
    req.upload.storage.db,
    req.upload.storage.location
  )

  let contentType: string | undefined
  let contentEncoding: string | undefined
  let contentLength: number | undefined
  let rawMetadata: string | null | undefined

  if (req.method === 'POST') {
    const uploadMetadataHeader = req.headers['upload-metadata']
    if (uploadMetadataHeader && typeof uploadMetadataHeader === 'string') {
      try {
        const parsedMetadata = Metadata.parse(uploadMetadataHeader)
        contentType = parsedMetadata?.contentType ?? undefined
        contentEncoding = parsedMetadata?.contentEncoding ?? undefined
        rawMetadata = parsedMetadata?.metadata
      } catch (e) {
        logSchema.warning(req.log, 'Failed to parse upload metadata', {
          type: 'tus',
          tenantId: req.upload.tenantId,
          project: req.upload.tenantId,
          reqId: req.upload.reqId,
          sbReqId: req.upload.sbReqId,
          error: e,
        })
        throw ERRORS.InvalidParameter('upload-metadata', {
          error: e as Error,
          message: 'Invalid Upload-Metadata header',
        })
      }
    }
    const uploadLength = req.headers['upload-length']
    contentLength = uploadLength ? Number(uploadLength) : undefined
    contentEncoding = validateContentEncoding(contentEncoding)
  } else {
    const upload = await datastore.getUpload(id)
    contentType = upload.metadata?.contentType ?? undefined
    contentEncoding = upload.metadata?.contentEncoding ?? undefined
    contentLength = upload.size ?? undefined
    rawMetadata = upload.metadata?.metadata
  }

  let customMd: Record<string, string> | undefined
  if (rawMetadata) {
    try {
      customMd = JSON.parse(rawMetadata)
    } catch (e) {
      logSchema.warning(req.log, 'Failed to parse user metadata', {
        type: 'tus',
        tenantId: req.upload.tenantId,
        project: req.upload.tenantId,
        reqId: req.upload.reqId,
        sbReqId: req.upload.sbReqId,
        error: ERRORS.InvalidRequest('Failed to parse metadata', e as Error),
      })
    }
  }

  await uploader.canUpload({
    owner: req.upload.owner,
    bucketId: uploadID.bucket,
    objectName: uploadID.objectName,
    isUpsert,
    userMetadata: customMd,
    metadata: {
      mimetype: contentType,
      contentLength,
      contentEncoding,
    },
  })
}

/**
 * Generate URL for TUS upload, it encodes the uploadID to base64url
 */
export function generateUrl(
  rawReq: Request,
  { proto, host, path, id }: { proto: string; host: string; path: string; id: string }
) {
  const req = getNodeRequest(rawReq)

  if (!req.url) {
    throw ERRORS.InvalidParameter('url')
  }

  if (parsedPublicUrl) {
    proto = parsedPublicUrl.protocol.replace(':', '')
    host = parsedPublicUrl.host
  }

  // Force https in production. This overrides both forwarded headers and
  // STORAGE_PUBLIC_URL - production deployments must use HTTPS.
  proto = process.env.NODE_ENV === 'production' ? 'https' : proto

  let basePath = path

  const forwardedPath = req.headers['x-forwarded-prefix']
  if (requestAllowXForwardedPrefix && typeof forwardedPath === 'string') {
    // Remove trailing slash from forwardedPath to avoid double slashes
    basePath = forwardedPath.replace(/\/+$/, '') + path
  }

  const fullPath = req.upload.isSigned ? `${basePath}${SIGNED_URL_SUFFIX}` : basePath

  if (!parsedPublicUrl && req.headers['x-forwarded-host']) {
    const port = req.headers['x-forwarded-port']

    if (typeof port === 'string' && port && !['443', '80'].includes(port)) {
      if (!host.includes(':')) {
        host += `:${req.headers['x-forwarded-port']}`
      } else {
        host = host.replace(/:\d+$/, `:${req.headers['x-forwarded-port']}`)
      }
    }
  }

  // remove the tenant-id from the url, since we'll be using the tenant-id from the request
  id = id.split('/').slice(1).join('/')
  id = Buffer.from(id, 'utf-8').toString('base64url')
  return `${proto}://${host}${fullPath}/${id}`
}

/**
 * Extract the uploadId from the request and decodes it from base64url
 */
export function getFileIdFromRequest(rawReq: Request) {
  const req = getNodeRequest(rawReq)

  const match = reExtractFileID.exec(req.url as string)

  if (!match || tusPath.includes(match[1])) {
    return
  }

  const idMatch = Buffer.from(match[1], 'base64url').toString('utf-8')
  return req.upload.tenantId + '/' + idMatch
}

/**
 * Generate the uploadId for the TUS upload
 * the URL structure is as follows:
 *
 * /tenant-id/bucket-name/object-name/version
 */
export function namingFunction(rawReq: Request, metadata?: Record<string, string | null>) {
  const req = getNodeRequest(rawReq)

  if (!req.url) {
    throw new Error('no url set')
  }

  if (!metadata) {
    throw ERRORS.MetadataRequired()
  }

  return new UploadId({
    tenant: req.upload.tenantId,
    bucket: metadata.bucketName || '',
    objectName: metadata.objectName || '',
    version: randomUUID(),
  }).toString()
}

/**
 * Runs before the upload URL is created
 */
export async function onCreate(
  rawReq: Request,
  upload: Upload
): Promise<{ metadata?: Upload['metadata'] }> {
  const uploadID = UploadId.fromString(upload.id)

  const req = getNodeRequest(rawReq)

  const bucket = await findUploadBucket(req, uploadID.bucket)

  const metadata = {
    ...(upload.metadata ? upload.metadata : {}),
  }

  if (/^-?\d+$/.test(metadata.cacheControl || '')) {
    metadata.cacheControl = `max-age=${metadata.cacheControl}`
  } else {
    metadata.cacheControl = 'no-cache'
  }

  if (metadata?.contentType && bucket.allowed_mime_types?.length) {
    validateMimeType(metadata.contentType, bucket.allowed_mime_types)
  }

  if (req.upload.signedContentType) {
    if (!metadata?.contentType) {
      throw ERRORS.InvalidMimeType('')
    }
    validateMimeType(metadata.contentType, [req.upload.signedContentType])
  }

  const contentEncoding = validateContentEncoding(metadata.contentEncoding ?? undefined)
  if (contentEncoding) {
    metadata.contentEncoding = contentEncoding
  } else {
    delete metadata.contentEncoding
  }

  return { metadata }
}

type FinishedUploadStore = {
  removeFinishedUpload(id: string): Promise<void>
  markCleanupPending(id: string): Promise<void>
}

type HeadUploadStore = {
  hasFinishedUpload(id: string): Promise<boolean>
  isCleanupPending(id: string): Promise<boolean>
  removeFinishedUpload(id: string): Promise<void>
}

function findUploadedVersion(db: Database, id: UploadId) {
  return db.findObject(
    id.bucket,
    id.objectName,
    'id',
    { dontErrorOnEmpty: true, excludeDeleteMarkers: true },
    id.version
  )
}

function findCallerUploadedVersion(db: Database, id: UploadId) {
  return findUploadedVersion(db, id).catch((error: unknown) => {
    if (error instanceof StorageBackendError && error.code === ErrorCode.AccessDenied) {
      return undefined
    }
    throw error
  })
}

function setUploadedVersionHeaders(
  response: { headers: Pick<Headers, 'set'> },
  version: string,
  objectId?: string | null
) {
  if (objectId) {
    response.headers.set('Supabase-Object-Id', objectId)
    response.headers.set('Supabase-Object-Version-Id', version)
  }
}

function buildCompletionHeaders(version: string, objectId?: string | null) {
  const headers: Record<string, string> = {
    'Tus-Complete': '1',
    'Supabase-Object-Version-Id': version,
  }
  if (objectId) {
    headers['Supabase-Object-Id'] = objectId
  }
  return headers
}

function withTusErrorFields(error: unknown) {
  return isRenderableError(error) ? Object.assign(error, getTusError(error)) : error
}

function logTusUploadError(
  req: MultiPartRequest,
  message: string,
  resourceId: UploadId,
  error: unknown
) {
  logSchema.error(req.log, message, {
    type: 'tus',
    error,
    tenantId: req.upload.tenantId,
    project: req.upload.tenantId,
    reqId: req.upload.reqId,
    sbReqId: req.upload.sbReqId,
    metadata: JSON.stringify({
      bucketId: resourceId.bucket,
      objectName: resourceId.objectName,
      version: resourceId.version,
    }),
  })
}

async function deleteFinishedUpload(
  req: MultiPartRequest,
  uploadId: string,
  resourceId: UploadId,
  datastore: Pick<FinishedUploadStore, 'removeFinishedUpload'>
): Promise<boolean> {
  const { bucket, objectName, version } = resourceId
  try {
    await datastore.removeFinishedUpload(uploadId)
    return true
  } catch (e) {
    logTusUploadError(
      req,
      'Failed to remove a TUS upload after its finalization failed',
      resourceId,
      e
    )
    await cleanupUncommittedObject(req.upload.storage.db, bucket, objectName, version)
    return false
  }
}

async function removeUncommittedUpload(
  req: MultiPartRequest,
  uploadId: string,
  resourceId: UploadId,
  datastore: FinishedUploadStore,
  verifyCommit: boolean
) {
  if (!verifyCommit) {
    await deleteFinishedUpload(req, uploadId, resourceId, datastore)
    return
  }
  const { bucket, objectName, version } = resourceId
  const status = await checkCommittedVersion(req.upload.storage.db, bucket, objectName, version)
  if (status === 'uncommitted') {
    await deleteFinishedUpload(req, uploadId, resourceId, datastore)
  } else if (status === 'unknown' && req.method !== 'POST') {
    await datastore.markCleanupPending(uploadId).catch((e) => {
      logTusUploadError(
        req,
        'Failed to mark an uncertain TUS upload for deferred cleanup',
        resourceId,
        e
      )
    })
  }
}

export async function onUploadFinish(
  rawReq: Request,
  upload: Upload & { wasCompleted?: boolean },
  datastore: FinishedUploadStore
) {
  const req = getNodeRequest(rawReq)

  const resourceId = UploadId.fromString(upload.id)

  // Finish the DB write and any cleanup even if the client disconnects.
  req.upload.storage.db.connection?.setAbortSignal(new AbortController().signal)

  // S3 can reach the final offset and still need this PATCH to complete the multipart upload.
  if (req.method === 'PATCH' && upload.wasCompleted) {
    try {
      const committed = await findUploadedVersion(req.upload.storage.db.asSuperUser(), resourceId)
      if (!committed) {
        throw ERRORS.ResourceLocked()
      }
      return { headers: buildCompletionHeaders(resourceId.version, committed.id) }
    } catch (e) {
      throw withTusErrorFields(e)
    }
  }

  const commitState: { phase: CommitPhase } = { phase: 'before-commit' }
  try {
    const s3Key = req.upload.storage.location.getKeyLocation({
      tenantId: req.upload.tenantId,
      bucketId: resourceId.bucket,
      objectName: resourceId.objectName,
    })
    const metadata = await req.upload.storage.backend.headObject(
      storageS3Bucket,
      s3Key,
      resourceId.version
    )

    if (req.upload.signedMaxSize !== undefined && metadata.size > req.upload.signedMaxSize) {
      throw ERRORS.EntityTooLarge()
    }
    if (req.upload.signedContentType) {
      const resolvedMimeType = upload.metadata?.contentType ?? metadata.mimetype
      validateMimeType(resolvedMimeType || '', [req.upload.signedContentType])
    }

    const uploader = new Uploader(
      req.upload.storage.backend,
      req.upload.storage.db,
      req.upload.storage.location
    )
    let customMd: undefined | Record<string, string> = undefined
    if (upload.metadata?.metadata) {
      try {
        customMd = JSON.parse(upload.metadata.metadata)
      } catch {
        // no-op
      }
    }

    const { obj } = await uploader.completeUpload({
      version: resourceId.version,
      bucketId: resourceId.bucket,
      objectName: resourceId.objectName,
      objectMetadata: metadata,
      isUpsert: req.upload.isUpsert,
      uploadType: 'resumable',
      owner: req.upload.owner,
      userMetadata: customMd,
      cleanupOnError: false,
      commitState,
    })

    return { headers: buildCompletionHeaders(resourceId.version, obj.id) }
  } catch (e) {
    if (commitState.phase !== 'committed') {
      await removeUncommittedUpload(
        req,
        upload.id,
        resourceId,
        datastore,
        // A failing POST never sends Location, so its fresh upload ID cannot be replayed or HEAD-recovered.
        req.method !== 'POST' || commitState.phase === 'committing'
      )
    }
    throw withTusErrorFields(e)
  }
}

export async function onUploadHead(
  rawReq: Request,
  response: { ok: boolean; headers: Pick<Headers, 'get' | 'set'> },
  datastore: HeadUploadStore
) {
  const length = response.headers.get('Upload-Length')
  if (!response.ok || length === null || response.headers.get('Upload-Offset') !== length) {
    return
  }

  const req = getNodeRequest(rawReq)
  const id = getFileIdFromRequest(rawReq)
  if (!id) {
    return
  }

  const resourceId = UploadId.fromString(id)
  const db = req.upload.storage.db
  const obj = await findCallerUploadedVersion(db, resourceId)
  if (obj) {
    setUploadedVersionHeaders(response, resourceId.version, obj.id)
    return
  }

  // Verify the version for INSERT-only callers without exposing object identifiers.
  const isServiceRole = req.upload.isSigned || db.role === dbServiceRole
  try {
    if (!isServiceRole && (await findUploadedVersion(db.asSuperUser(), resourceId))) {
      return
    }
  } catch (error) {
    logTusUploadError(req, 'Failed to look up a committed TUS upload', resourceId, error)
    throw ERRORS.ResourceLocked()
  }

  // Only restart when the store confirms the write is unfinished.
  const finished = await datastore.hasFinishedUpload(id).catch((error: unknown) => {
    logTusUploadError(req, 'Failed to check whether a TUS upload is finished', resourceId, error)
    throw ERRORS.ResourceLocked()
  })
  if (!finished) {
    throw TUS_ERRORS.FILE_NOT_FOUND
  }

  const cleanupPending = await datastore.isCleanupPending(id).catch((error: unknown) => {
    logTusUploadError(
      req,
      'Failed to check whether a TUS upload cleanup is pending',
      resourceId,
      error
    )
    throw ERRORS.ResourceLocked()
  })
  if (!cleanupPending) {
    // Commit happens after unlock. A 200 here would signal success to tus-js-client.
    throw ERRORS.ResourceLocked()
  }

  const status = await checkCommittedVersion(
    db,
    resourceId.bucket,
    resourceId.objectName,
    resourceId.version
  )
  if (status === 'committed') {
    const committed = await findCallerUploadedVersion(db, resourceId).catch((error: unknown) => {
      logTusUploadError(req, 'Failed to look up a committed TUS upload', resourceId, error)
      return undefined
    })
    setUploadedVersionHeaders(response, resourceId.version, committed?.id)
    return
  }
  if (status === 'uncommitted' && (await deleteFinishedUpload(req, id, resourceId, datastore))) {
    throw TUS_ERRORS.FILE_NOT_FOUND
  }
  throw ERRORS.ResourceLocked()
}

/**
 * Runs when there is an error on the TUS upload
 */
export function onResponseError(rawReq: Request, e: TusError | Error) {
  const req = getNodeRequest(rawReq)

  // Keep the original request error when cancellation causes a secondary failure.
  if (e instanceof Error) {
    req.executionError ??= e
  } else {
    req.executionError ??= ERRORS.TusError(e.body, e.status_code).withMetadata(e)
  }

  if (isRenderableError(e)) {
    return getTusError(e)
  }
}
