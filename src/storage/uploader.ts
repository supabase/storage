import type { MultipartFile } from '@fastify/multipart'
import { ERRORS, ErrorCode, isStorageError, StorageBackendError } from '@internal/errors'
import { logger, logSchema } from '@internal/monitoring'
import { recordUploadStarted, recordUploadSuccess } from '@internal/monitoring/metrics'
import { ByteCounterStream } from '@internal/streams'
import { StorageObjectLocator } from '@storage/locator'
import { validateContentEncoding } from '@storage/validators/content-encoding'
import { randomUUID } from 'crypto'
import { FastifyRequest } from 'fastify'
import { Readable, Transform } from 'stream'
import { getConfig } from '../config'
import { ObjectMetadata, StorageBackendAdapter } from './backend'
import { Database, replacedContent } from './database'
import {
  ObjectAdminDelete,
  ObjectCreatedPostEvent,
  ObjectCreatedPutEvent,
  replacedObjectField,
} from './events'
import { getFileSizeLimit, isEmptyFolder } from './limits'
import { metadataSize, objectsFreed } from './schemas'
import { validateMimeType } from './validators/mime-type'
import { validateXRobotsTag } from './validators/x-robots-tag'

const { storageS3Bucket, uploadFileSizeLimitStandard } = getConfig()

type UploadType = 'standard' | 's3' | 'resumable'

interface FileUpload {
  body: Readable
  mimeType: string
  cacheControl: string
  expires?: string
  contentEncoding?: string
  contentLength?: number
  declaredContentLength?: number
  /** Estimated lower bound of file size when declaredContentLength includes multipart framing. */
  minContentLength?: number
  isTruncated: () => boolean
  xRobotsTag?: string
}

export interface UploadRequest {
  bucketId: string
  objectName: string
  file: FileUpload
  userMetadata?: Record<string, unknown>
  owner?: string
  isUpsert?: boolean
  uploadType: UploadType
  signal?: AbortSignal
}

export type CanUploadMetadata = Partial<
  Pick<ObjectMetadata, 'mimetype' | 'contentLength' | 'expires'>
> &
  Record<string, unknown>

export interface CanUploadOptions {
  bucketId: string
  objectName: string
  owner: string | undefined
  isUpsert: boolean | undefined
  userMetadata: Record<string, unknown> | undefined
  metadata: CanUploadMetadata | undefined
  /**
   * Whether the key's current row is a delete marker. A non-upsert upload over
   * a delete marker is authorized as an upsert, since the object is logically
   * deleted. Callers that already hold the current row pass it; otherwise
   * canUpload looks it up.
   */
  currentObjectIsDeleteMarker?: boolean
}

const MAX_CUSTOM_METADATA_SIZE = 1024 * 1024
// Allowance for multipart boundaries, part headers, and small form fields.
const MULTIPART_FRAMING_ALLOWANCE = 8 * 1024
const CLOSE_CONNECTION_ON_ERROR = Symbol('closeConnectionOnError')

type UploadBodyProxy = Transform & {
  [CLOSE_CONNECTION_ON_ERROR]?: boolean
}

type UploadBodySource = FastifyRequest['raw']

/**
 * Uploader
 * Handles the upload of a multi-part request or binary body
 */
export class Uploader {
  constructor(
    private readonly backend: StorageBackendAdapter,
    private readonly db: Database,
    private readonly location: StorageObjectLocator
  ) {}

  async authorizeUpload(db: Database, options: CanUploadOptions) {
    await db.testPermission((permissionDb) => {
      const object = {
        bucket_id: options.bucketId,
        name: options.objectName,
        // A shared version can deadlock concurrent create/upsert probes on the version index.
        version: randomUUID(),
        owner: options.owner,
        metadata: options.metadata,
        user_metadata: options.userMetadata,
      }

      // The upsert probe is status independent; a plain INSERT keeps reporting
      // KeyAlreadyExists for non-upsert uploads over a live object.
      return !options.isUpsert && !options.currentObjectIsDeleteMarker
        ? permissionDb.createObject(object)
        : permissionDb.upsertObject(object, { currentVersion: true })
    })
  }

  async canUpload(options: CanUploadOptions) {
    if (options.isUpsert || options.currentObjectIsDeleteMarker !== undefined) {
      return this.authorizeUpload(this.db, options)
    }

    try {
      return await this.authorizeUpload(this.db, { ...options, currentObjectIsDeleteMarker: false })
    } catch (e) {
      // The INSERT probe conflicts with any current row. When that row is a delete
      // marker the object is logically deleted, so authorize the upload over it.
      // Looking the row up only after a conflict keeps a new key to one probe, and
      // reads the row after the conflict rather than racing a concurrent delete.
      if (
        !isStorageError(ErrorCode.KeyAlreadyExists, e) ||
        !(await this.isCurrentObjectDeleteMarker(options))
      ) {
        throw e
      }

      return this.authorizeUpload(this.db, { ...options, currentObjectIsDeleteMarker: true })
    }
  }

  private async isCurrentObjectDeleteMarker({
    bucketId,
    objectName,
  }: Pick<CanUploadOptions, 'bucketId' | 'objectName'>) {
    if (!(await this.db.hasMigration('object-versioning-core'))) {
      return false
    }

    const currentObject = await this.db
      .asSuperUser()
      .findObject(bucketId, objectName, 'is_delete_marker', { dontErrorOnEmpty: true })

    return currentObject?.is_delete_marker === true
  }

  /**
   * Returns the upload version for the incoming file.
   * We check RLS policies before proceeding
   * @param options
   */
  async prepareUpload(options: CanUploadOptions & { uploadType: UploadType }) {
    await this.canUpload(options)
    recordUploadStarted(options.uploadType)

    return randomUUID()
  }

  /**
   * Extracts file information from the request and upload the buffer
   * to the remote storage
   * @param request
   * @param options
   */
  async upload(request: UploadRequest) {
    const file = request.file
    const authorize = (contentLength: number | undefined) =>
      this.prepareUpload({
        bucketId: request.bucketId,
        objectName: request.objectName,
        owner: request.owner,
        isUpsert: request.isUpsert,
        userMetadata: request.userMetadata,
        metadata: {
          mimetype: file.mimeType,
          contentLength,
          contentEncoding: file.contentEncoding,
          expires: file.expires,
        },
        uploadType: request.uploadType,
      })

    const version = await authorize(file.declaredContentLength ?? file.contentLength).catch((e) => {
      // A multipart Content-Length includes form framing so
      // a size policy can deny a file that fits.
      // Retry once with a conservative lower bound,
      // completeUpload still enforces the real file size.
      if (file.minContentLength === undefined || !isStorageError(ErrorCode.AccessDenied, e)) {
        throw e
      }
      return authorize(file.minContentLength)
    })

    try {
      const s3Key = this.location.getKeyLocation({
        tenantId: this.db.tenantId,
        bucketId: request.bucketId,
        objectName: request.objectName,
      })

      const objectMetadata = await this.backend.uploadObject(
        storageS3Bucket,
        s3Key,
        version,
        file.body,
        file.mimeType,
        file.cacheControl,
        request.signal,
        file.contentLength,
        file.contentEncoding
      )

      if (file.expires) {
        objectMetadata.expires = file.expires
      }

      if (request.file.xRobotsTag) {
        objectMetadata.xRobotsTag = request.file.xRobotsTag
      }

      if (file.isTruncated()) {
        throw ERRORS.EntityTooLarge()
      }

      return this.completeUpload({
        ...request,
        version,
        objectMetadata,
        userMetadata: { ...request.userMetadata },
        uniqueVersion: true,
      })
    } catch (e) {
      await cleanupUncommittedObject(this.db, request.bucketId, request.objectName, version)
      throw shouldCloseConnectionAfterResponse(file.body) ? withConnectionClose(e) : e
    }
  }

  /**
   * Completes the upload process by updating the object metadata
   * @param version
   * @param bucketId
   * @param objectName
   * @param owner
   * @param objectMetadata
   * @param uploadType
   * @param isUpsert
   * @param userMetadata
   */
  async completeUpload({
    version,
    bucketId,
    objectName,
    owner,
    objectMetadata,
    uploadType,
    isUpsert,
    userMetadata,
    maxFileSize,
    cleanupOnError = true,
    uniqueVersion = false,
    commitState = { phase: 'before-commit' as CommitPhase },
  }: Omit<UploadRequest, 'file'> & {
    objectMetadata: ObjectMetadata
    version: string
    emitEvent?: boolean
    userMetadata?: Record<string, unknown>
    maxFileSize?: number
    /** Set false when the caller removes the uncommitted content itself. */
    cleanupOnError?: boolean
    /** True when `version` is fresh to this call and cannot be committed by a concurrent replay. */
    uniqueVersion?: boolean
    /** Updated as the write reaches COMMIT and finishes it, for callers managing their own cleanup. */
    commitState?: { phase: CommitPhase }
  }) {
    setCommitPhase(commitState, 'before-commit')
    try {
      const hasVersioning = await this.db.hasMigration('object-versioning-core')
      // Since we have finished uploading the file,
      // even if the request is aborted now, we want to complete the DB transaction
      const abController = new AbortController()
      this.db.connection.setAbortSignal(abController.signal)

      // Keep one outer superuser transaction. The final caller-policy probe
      // shares its locks and rolls back only its savepoint, since the row and
      // metadata may have changed after the pre-upload authorization.
      const written = await this.db.asSuperUser().withTransaction(async (db) => {
        await db.waitObjectLock(bucketId, objectName, undefined, {
          timeout: 5000,
        })

        // Lock order shared by every writer: advisory key lock, then the
        // bucket's shared status lock, then row locks.
        const bucket = hasVersioning
          ? await db.findBucketById(
              bucketId,
              maxFileSize === undefined ? 'versioning_status' : 'versioning_status,file_size_limit',
              { forShare: true }
            )
          : undefined
        const versioningStatus = bucket?.versioning_status ?? 'DISABLED'

        const currentObj = await db.findObject(
          bucketId,
          objectName,
          'id, version, metadata, is_delete_marker, is_versioned',
          {
            forUpdate: true,
            dontErrorOnEmpty: true,
          }
        )

        if (currentObj?.version === version) {
          // A replayed completion of a version that already committed, for
          // example a retried final TUS PATCH. The row is in place and its
          // bytes are the live object: report it as done rather than reject
          // it as a duplicate key or write it again, both of which end in
          // the catch below removing the current object's content.
          return { obj: currentObj, isNew: false, replayed: true, committedAt: Date.now() }
        }

        if (
          maxFileSize !== undefined &&
          objectMetadata.size > Math.min(maxFileSize, bucket?.file_size_limit ?? maxFileSize)
        ) {
          throw ERRORS.EntityTooLarge()
        }

        if (!isUpsert && currentObj && !currentObj.is_delete_marker) {
          throw ERRORS.KeyAlreadyExists(objectName)
        }

        await this.authorizeUpload(db.asCaller(), {
          bucketId,
          objectName,
          owner,
          isUpsert,
          userMetadata,
          metadata: objectMetadata,
          currentObjectIsDeleteMarker: currentObj?.is_delete_marker === true,
        })

        const isNew = !currentObj

        // update object
        const newObject = await db.upsertObject(
          {
            bucket_id: bucketId,
            name: objectName,
            metadata: objectMetadata,
            user_metadata: userMetadata,
            version,
            owner,
          },
          { versioningStatus }
        )

        commitState.phase = 'committing'
        return { obj: newObject, isNew, replayed: false, committedAt: Date.now() }
      })
      commitState.phase = 'committed'

      if (!written.replayed) {
        const events: Promise<unknown>[] = []

        // The write reported the row it replaced in place (the DISABLED
        // current row or the SUSPENDED null-version row, current or
        // archived); its previous bytes are unreferenced now. The queued
        // delete of those bytes is only sent here, after the transaction
        // committed: a rollback must never leave a delete in flight for a
        // row that is still the live object. If the send itself fails the
        // replaced bytes are merely orphaned, which is recoverable, so the
        // failure is logged rather than left to abort the completion below
        // and report an already-committed upload as failed.
        const replaced = replacedContent(written.obj)
        if (replaced) {
          events.push(
            ObjectAdminDelete.send({
              name: objectName,
              bucketId,
              tenant: this.db.tenant(),
              version: replaced.version ?? undefined,
              reqId: this.db.reqId,
              sbReqId: this.db.sbReqId,
            }).catch((e) => {
              logSchema.error(logger, 'Failed to queue replaced object bytes for deletion', {
                type: 'event',
                error: e,
                project: this.db.tenantId,
                sbReqId: this.db.sbReqId,
                metadata: JSON.stringify({
                  name: objectName,
                  bucketId,
                  version: replaced.version,
                }),
              })
            })
          )
        }

        const isOverwrite = isUpsert && !written.isNew
        const event = isOverwrite ? ObjectCreatedPutEvent : ObjectCreatedPostEvent

        events.push(
          event.notify(
            {
              tenant: this.db.tenant(),
              name: objectName,
              version,
              bucketId,
              metadata: objectMetadata,
              bytesChanged: objectMetadata.size - metadataSize(replaced?.metadata),
              objectsChanged: 1 - objectsFreed(replaced),
              ...replacedObjectField(replaced),
              reqId: this.db.reqId,
              sbReqId: this.db.sbReqId,
              uploadType,
            },
            written.committedAt,
            { purgeCache: isOverwrite || Boolean(replaced) }
          )
        )

        await Promise.all(events)

        recordUploadSuccess(uploadType)
      }

      return { obj: written.obj, isNew: written.isNew, metadata: objectMetadata }
    } catch (e) {
      if (cleanupOnError && commitState.phase !== 'committed') {
        await cleanupUncommittedObject(this.db, bucketId, objectName, version, {
          verifyCommit: !uniqueVersion || commitState.phase === 'committing',
        })
      }
      throw e
    }
  }
}

export type CommitPhase = 'before-commit' | 'committing' | 'committed'

function setCommitPhase(state: { phase: CommitPhase }, phase: CommitPhase) {
  state.phase = phase
}

const COMMITTED_VERSION_LOCK_TIMEOUT_MS = 5000

type CommittedVersionStatus = 'committed' | 'uncommitted' | 'unknown'

/**
 * Checks whether a committed row already references this version's content.
 *
 * A failed write removes the bytes it produced, which is only right while no
 * row points at them. A local success/failure flag isn't safe for this: the
 * database can commit and still surface an error to the client (an
 * acknowledgement lost after COMMIT, for instance), so a caller that trusts
 * its own promise resolution can delete a live row's content. A replayed
 * completion (a retried final TUS PATCH, for instance) can also fail against
 * a row its first run already committed.
 *
 * Every writer holds the key's transaction-scoped advisory lock until its
 * COMMIT finishes (including deferred triggers and synchronous standby waits),
 * and PostgreSQL makes the commit visible before releasing that lock. Waiting
 * for that lock before reading inside an explicit READ COMMITTED transaction
 * prevents cleanup from missing a row whose COMMIT is still in flight on a
 * dropped connection, even if the database defaults to a stricter isolation
 * level. When acquiring the lock or reading the row fails (including a lock
 * timeout), the outcome is reported as `'unknown'` so callers keep the bytes:
 * an orphaned version is recoverable, a current version without content is not.
 */
export async function checkCommittedVersion(
  db: Database,
  bucketId: string,
  objectName: string,
  version: string
): Promise<CommittedVersionStatus> {
  try {
    const superUserDb = db.asSuperUser()
    // Cleanup must not inherit an aborted request signal (e.g. copy/move disconnect).
    superUserDb.connection.setAbortSignal(new AbortController().signal)

    const found = await superUserDb.withTransaction(
      async (tx) => {
        await tx.waitObjectLock(bucketId, objectName, undefined, {
          timeout: COMMITTED_VERSION_LOCK_TIMEOUT_MS,
        })
        const row = await tx.findObject(
          bucketId,
          objectName,
          'id',
          { dontErrorOnEmpty: true },
          version
        )
        return row !== undefined
      },
      { isolation: 'read committed' }
    )
    return found ? 'committed' : 'uncommitted'
  } catch (lookupError) {
    logSchema.error(
      logger,
      'Could not verify whether a version is committed, keeping its content',
      {
        type: 'storage',
        error: lookupError,
        project: db.tenantId,
        sbReqId: db.sbReqId,
        metadata: JSON.stringify({ bucketId, objectName, version }),
      }
    )
    return 'unknown'
  }
}

/**
 * Best-effort cleanup of uncommitted object content after a failed write.
 * Logs and swallows failures so the original write error reaches the caller,
 * including pre-dispatch failures that never reach the queue fallback or handler.
 */
export async function cleanupUncommittedObject(
  db: Database,
  bucketId: string,
  objectName: string,
  version: string,
  options?: { verifyCommit?: boolean }
) {
  if (
    options?.verifyCommit &&
    (await checkCommittedVersion(db, bucketId, objectName, version)) !== 'uncommitted'
  ) {
    return
  }

  await ObjectAdminDelete.send({
    name: objectName,
    bucketId,
    tenant: db.tenant(),
    version,
    reqId: db.reqId,
    sbReqId: db.sbReqId,
  }).catch((cleanupError) => {
    logSchema.error(logger, 'Failed to queue uncommitted object bytes for deletion', {
      type: 'event',
      error: cleanupError,
      project: db.tenantId,
      reqId: db.reqId,
      sbReqId: db.sbReqId,
      metadata: JSON.stringify({
        name: objectName,
        bucketId,
        version,
      }),
    })
  })
}

function getKnownRequestContentLength(request: FastifyRequest): number | undefined {
  // Only authenticated aws-chunked S3 requests get a verified decoded length.
  const contentLengthHeader = request.streamingSignatureV4
    ? request.headers['x-amz-decoded-content-length']
    : request.headers['content-length']
  const contentLength = Number(contentLengthHeader)

  if (!Number.isFinite(contentLength) || contentLength < 0) {
    return undefined
  }

  return contentLength
}

export function createUploadBodyProxy<T extends Transform>(
  body: UploadBodySource,
  proxy: T,
  options?: { closeConnectionOnError?: boolean }
): T {
  const trackedProxy = proxy as UploadBodyProxy
  let bodyEnded = false

  if (options?.closeConnectionOnError) {
    const destroy = trackedProxy.destroy.bind(trackedProxy)
    trackedProxy.destroy = ((error?: Error) => {
      if (error) {
        trackedProxy[CLOSE_CONNECTION_ON_ERROR] = true
      }

      return destroy(error)
    }) as typeof trackedProxy.destroy
  }

  const onBodyError = (err: Error) => {
    if (!proxy.destroyed) {
      proxy.destroy(err)
    }
  }

  const onBodyEnd = () => {
    bodyEnded = true
  }

  const onBodyClose = () => {
    if (!bodyEnded && !body.readableEnded && !proxy.destroyed) {
      proxy.destroy(new Error('Request stream closed before upload could complete'))
    }
  }

  const onProxyError = () => {
    body.unpipe(proxy)
  }

  const cleanup = () => {
    body.unpipe(proxy)
    body.off('aborted', onBodyClose)
    body.off('close', onBodyClose)
    body.off('end', onBodyEnd)
    body.off('error', onBodyError)
    proxy.off('error', onProxyError)
    proxy.off('close', cleanup)
  }

  body.on('aborted', onBodyClose)
  body.on('close', onBodyClose)
  body.on('end', onBodyEnd)
  body.on('error', onBodyError)
  proxy.on('error', onProxyError)
  proxy.on('close', cleanup)
  body.pipe(proxy)

  return proxy
}

function shouldCloseConnectionAfterResponse(body: Readable) {
  return Boolean((body as UploadBodyProxy)[CLOSE_CONNECTION_ON_ERROR])
}

function withConnectionClose(error: unknown) {
  if (error instanceof StorageBackendError) {
    return error.withConnectionClose()
  }

  return StorageBackendError.fromError(error).withConnectionClose()
}

/**
 * Extracts the file information from the request
 * @param request
 * @param options
 */
export async function fileUploadFromRequest(
  request: FastifyRequest,
  options: {
    fileSizeLimit?: number | null
    allowedMimeTypes?: string[]
    requiredMimeTypes?: string[]
    objectName: string
    // Defaults to an unbounded proxy. With 'none', callers must isolate request.raw before piping.
    bodyProxy?: 'unbounded' | 'limit' | 'none'
  }
): Promise<
  FileUpload & {
    mimeType: string
    maxFileSize: number
    userMetadata: Record<string, unknown> | undefined
    contentLength: number | undefined
    declaredContentLength: number | undefined
    minContentLength: number | undefined
  }
> {
  const contentType = request.headers['content-type']
  const xRobotsTag = request.headers['x-robots-tag'] as string | undefined

  if (xRobotsTag) {
    validateXRobotsTag(xRobotsTag)
  }

  let body: Readable
  let userMetadata: Record<string, unknown> | undefined
  let mimeType: string
  let isTruncated: () => boolean
  let fileContentLength: number | undefined
  let multipartOverhead: number | undefined
  let maxFileSize = 0

  // When is an empty folder we restrict it to 0 bytes
  if (!isEmptyFolder(options.objectName)) {
    maxFileSize = await getStandardMaxFileSizeLimit(request.tenantId, options?.fileSizeLimit)
  }

  let cacheControl: string
  let contentEncoding: string | undefined
  if (contentType?.startsWith('multipart/form-data')) {
    try {
      const contentEncodings: unknown[] = []
      let formData: MultipartFile | undefined
      // Like S3 POST, ignore a contentEncoding after the file instead of depending on arrival timing.
      for await (const part of request.parts({ limits: { fileSize: maxFileSize } })) {
        if (part.type === 'file') {
          formData = part
          break
        }
        if (part.fieldname === 'contentEncoding') {
          contentEncodings.push(part.value)
        }
      }

      if (!formData) {
        throw ERRORS.NoContentProvided()
      }

      // Multipart fields must precede the file: https://github.com/fastify/fastify-multipart/issues/162
      const cacheControlFields = formData.fields.cacheControl
      // Older storage-js versions append a second cacheControl to caller FormData.
      const cacheControlField = Array.isArray(cacheControlFields)
        ? cacheControlFields[0]
        : cacheControlFields
      const cacheTime = cacheControlField?.type === 'field' ? cacheControlField.value : undefined
      // A second value is ambiguous and a file part under this name would become the object
      // body; both could mislabel or replace the upload, so reject rather than guess.
      if (formData.fieldname === 'contentEncoding' || contentEncodings.length > 1) {
        throw ERRORS.InvalidParameter('contentEncoding')
      }
      contentEncoding = validateContentEncoding(contentEncodings[0])
      const file = formData.file
      body = file
      // multipart/form-data content-length includes boundary overhead and cannot be trusted as file size,
      // so we intentionally leave fileContentLength undefined and let the backend stream via multipart upload.
      /* @ts-expect-error: https://github.com/aws/aws-sdk-js-v3/issues/2085 */
      const customMd = formData.fields.metadata?.value ?? formData.fields.userMetadata?.value
      /* @ts-expect-error: https://github.com/aws/aws-sdk-js-v3/issues/2085 */
      mimeType = formData.fields.contentType?.value || formData.mimetype
      cacheControl = cacheTime ? `max-age=${cacheTime}` : 'no-cache'
      // Store file reference to avoid capturing entire formData object in closure
      isTruncated = () => file.truncated
      multipartOverhead = MULTIPART_FRAMING_ALLOWANCE

      if (!isEmptyFolder(options.objectName)) {
        if (options.allowedMimeTypes && options.allowedMimeTypes.length > 0) {
          validateMimeType(mimeType, options.allowedMimeTypes)
        }
        if (options.requiredMimeTypes && options.requiredMimeTypes.length > 0) {
          validateMimeType(mimeType, options.requiredMimeTypes)
        }
      }

      if (typeof customMd === 'string') {
        const customMdBytes = Buffer.byteLength(customMd, 'utf8')
        if (customMdBytes > MAX_CUSTOM_METADATA_SIZE) {
          throw ERRORS.EntityTooLarge(undefined, 'user_metadata')
        }
        multipartOverhead += customMdBytes

        try {
          userMetadata = JSON.parse(customMd)
        } catch {
          // no-op
        }
      } else if (customMd !== undefined) {
        // @fastify/multipart parses application/json fields into JS values
        // so count their serialized bytes.
        multipartOverhead += Math.min(
          MAX_CUSTOM_METADATA_SIZE,
          Buffer.byteLength(JSON.stringify(customMd), 'utf8')
        )
      }
    } catch (e) {
      if (e instanceof StorageBackendError) {
        throw e
      }
      throw ERRORS.NoContentProvided(e as Error)
    }
  } else {
    // just assume it's a binary file
    if (!request.raw || request.raw.closed || request.raw.destroyed || request.raw.readableEnded) {
      throw ERRORS.NoContentProvided(new Error('Request stream closed before upload could begin'))
    }

    mimeType = request.headers['content-type'] || 'application/octet-stream'
    cacheControl = request.headers['cache-control'] ?? 'no-cache'
    contentEncoding = validateContentEncoding(request.headers['content-encoding'])

    if (!isEmptyFolder(options.objectName)) {
      if (options.allowedMimeTypes && options.allowedMimeTypes.length > 0) {
        validateMimeType(mimeType, options.allowedMimeTypes)
      }
      if (options.requiredMimeTypes && options.requiredMimeTypes.length > 0) {
        validateMimeType(mimeType, options.requiredMimeTypes)
      }
    }

    const customMd = request.headers['x-metadata']

    if (typeof customMd === 'string') {
      userMetadata = parseUserMetadata(customMd)
    }

    fileContentLength = getKnownRequestContentLength(request)
    if (typeof fileContentLength === 'number' && fileContentLength > maxFileSize) {
      throw ERRORS.EntityTooLarge()
    }

    // Known-size binary uploads are rejected before
    // reaching the backend when they exceed the limit.
    // Unknown-size binary uploads do not have a later truncation signal.
    //
    // Keep the declared request size separate from the backend upload size:
    // request-backed uploads should continue using multipart upstream writes
    // instead of direct PutObject, even when the client sent Content-Length.
    isTruncated = () => false
    body =
      options.bodyProxy === 'none'
        ? request.raw
        : createUploadBodyProxy(
            request.raw,
            new ByteCounterStream(
              options.bodyProxy === 'limit' ? maxFileSize : Number.POSITIVE_INFINITY
            ),
            { closeConnectionOnError: true }
          )
    fileContentLength = undefined
  }

  // Capture the declared content-length for RLS metadata purposes.
  // Request-backed uploads never forward this value to the backend upload path.
  const declaredContentLength = getKnownRequestContentLength(request)
  const minContentLength =
    multipartOverhead !== undefined && declaredContentLength !== undefined
      ? Math.max(1, declaredContentLength - multipartOverhead)
      : undefined

  // Detect if the request stream closed before we could pass it to the storage backend
  // Without this check, the storage backend (S3) would throw a 500 "Premature close" error
  // when attempting to read from the closed stream. We catch this early and return 400.
  if (!body || body.closed || body.destroyed || body.readableEnded) {
    throw ERRORS.NoContentProvided(new Error('Request stream closed before upload could begin'))
  }

  return {
    body,
    mimeType,
    cacheControl,
    contentEncoding,
    contentLength: fileContentLength,
    declaredContentLength,
    minContentLength,
    isTruncated,
    userMetadata,
    maxFileSize,
    xRobotsTag,
  }
}

export function parseUserMetadata(metadata: string) {
  try {
    const json = Buffer.from(metadata, 'base64').toString('utf8')
    return JSON.parse(json) as Record<string, string>
  } catch {
    // no-op
    return undefined
  }
}

export async function getStandardMaxFileSizeLimit(
  tenantId: string,
  bucketSizeLimit?: number | null
) {
  let globalFileSizeLimit = await getFileSizeLimit(tenantId)

  if (typeof bucketSizeLimit === 'number') {
    globalFileSizeLimit = Math.min(bucketSizeLimit, globalFileSizeLimit)
  }

  if (uploadFileSizeLimitStandard && uploadFileSizeLimitStandard > 0) {
    globalFileSizeLimit = Math.min(uploadFileSizeLimitStandard, globalFileSizeLimit)
  }

  return globalFileSizeLimit
}
