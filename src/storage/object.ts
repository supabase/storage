import { randomUUID } from 'node:crypto'
import {
  isDownloadScopedToken,
  isUploadScopedToken,
  SIGNED_URL_SCOPE_DOWNLOAD,
  SIGNED_URL_SCOPE_UPLOAD,
  SignedToken,
  SignedUploadToken,
  SignedUrlScope,
  signJWT,
  verifySignedUrlJWT,
} from '@internal/auth'
import { getJwtSecret } from '@internal/database'
import { ERRORS, StorageBackendError } from '@internal/errors'
import { readStoredExpires } from '@internal/http/expires'
import { getObjectDeletionKeys, StorageObjectLocator } from '@storage/locator'
import {
  BucketVersioningStatus,
  metadataSize,
  OBJECT_LISTING_FILTER_MODES,
  Obj,
  ObjectListEntry,
  ObjectListingFilterMode,
  objectsFreed,
} from '@storage/schemas'
import { FastifyRequest } from 'fastify/types/request'
import { ObjectMetadata, StorageBackendAdapter } from './backend'
import {
  Database,
  DeleteMarkerOptions,
  FindObjectFilters,
  PermissionProbeDatabase,
  replacedContent,
  SearchObjectOption,
  WrittenObject,
  wasNoncurrentVersion,
} from './database'
import {
  ObjectAdminDelete,
  ObjectCreatedCopyEvent,
  ObjectCreatedMove,
  ObjectPromoted,
  ObjectPromotedMove,
  ObjectRemoved,
  ObjectRemovedMove,
  replacedObjectField,
} from './events'
import {
  isValidKey,
  MAX_OBJECTS_PER_DELETE_BATCH,
  MAX_OBJECTS_PER_LOOKUP_BATCH,
  mustBeValidKey,
} from './limits'
import { deleteBackendObjects, deleteObjectContent } from './object-cleanup'
import {
  CanUploadMetadata,
  cleanupUncommittedObject,
  fileUploadFromRequest,
  isCommittedVersion,
  Uploader,
  UploadRequest,
} from './uploader'
import { validateContentEncoding } from './validators/content-encoding'
import { normalizeAllowedMimeTypes } from './validators/mime-type'

/**
 * How long a bulk delete waits on its webhooks and CDN purges. When the queue is down they run
 * in-process, one by one, inside the request. Events still waiting when it runs out are dropped
 * (and logged), so it is generous: it is there to stop a very large batch holding the request
 * open for minutes, not to cut a normal one short.
 */
const DELETE_NOTIFY_TIMEOUT_MS = 30_000

interface CopyObjectParams {
  sourceKey: string
  sourceVersionId?: string
  destinationBucket: string
  destinationKey: string
  owner?: string
  copyMetadata?: boolean
  preserveUnspecifiedFileMetadata?: boolean
  upsert?: boolean
  uploadType: 'standard' | 's3' | 'resumable'
  metadata?: {
    cacheControl?: string
    contentEncoding?: string
    expires?: string
    mimetype?: string
  }
  userMetadata?: Record<string, unknown>
  conditions?: {
    ifMatch?: string
    ifNoneMatch?: string
    ifModifiedSince?: Date
    ifUnmodifiedSince?: Date
  }
}
export type DeleteObjectEntry = string | { path: string; versionId: string }

interface DeleteTargets {
  plainNames: string[]
  versionedEntries: { name: string; version: string }[]
}

interface LockedDeleteTargets {
  targets: DeleteTargets
  versioningStatus: BucketVersioningStatus
  /** Current row of each plain name that exists (possibly a delete marker). */
  plainObjects: Map<string, Obj>
  /** Exact rows of the version entries that exist. */
  versionedObjects: Obj[]
  missingPlainNames: string[]
}

interface AuthorizedDeleteTargets {
  plainNames: string[]
  versioned: { name: string; version: string }[]
}

interface AppliedDeletes {
  plain: Obj[]
  versioned: Obj[]
  promoted: Obj[]
}

type FreedObject = { name: string; version: string | null | undefined }

interface MoveTarget {
  sourceObjectName: string
  destinationBucket: string
  destinationObjectName: string
  newVersion: string
  owner?: string
}

interface MoveVersioningStatuses {
  source: BucketVersioningStatus
  destination: BucketVersioningStatus
}

/**
 * Columns read for the pre-copy move permission check. `metadata` and
 * `user_metadata` are optional on `Obj` and omitted on unversioned non-noop moves.
 */
type MovePermissionSource = Pick<Obj, 'id' | 'version' | 'metadata' | 'user_metadata'>

type CopyResult = Awaited<ReturnType<StorageBackendAdapter['copyObject']>>

/** Carry DB-only stored metadata fields onto backend-derived metadata. */
function withStoredDbMetadata(metadata: ObjectMetadata, source: Obj['metadata']): ObjectMetadata {
  const expires = readStoredExpires(source)
  const xRobotsTag =
    typeof source?.xRobotsTag === 'string' && source.xRobotsTag ? source.xRobotsTag : undefined
  if (!expires && !xRobotsTag) {
    return metadata
  }
  return {
    ...metadata,
    ...(expires ? { expires } : {}),
    ...(xRobotsTag ? { xRobotsTag } : {}),
  }
}

/** The object store no longer holds the bytes a copy was asked to read. */
function isMissingSourceError(error: unknown): boolean {
  if (error instanceof StorageBackendError) {
    return error.httpStatusCode === 404
  }
  return (error as { code?: string } | undefined)?.code === 'ENOENT'
}

function versionKey(name: string, version: string) {
  return `${name}\0${version}`
}

function toVersionTarget(object: Pick<Obj, 'name' | 'version'>) {
  return { name: object.name, version: object.version as string }
}

function partitionDeleteEntries(entries: DeleteObjectEntry[]): DeleteTargets {
  const plainNames: string[] = []
  const versionedEntries: { name: string; version: string }[] = []
  const seenPlainNames = new Set<string>()
  const seenVersions = new Set<string>()

  for (const entry of entries) {
    if (typeof entry === 'string') {
      if (!seenPlainNames.has(entry)) {
        seenPlainNames.add(entry)
        plainNames.push(entry)
      }
    } else {
      const key = versionKey(entry.path, entry.versionId)
      if (!seenVersions.has(key)) {
        seenVersions.add(key)
        versionedEntries.push({ name: entry.path, version: entry.versionId })
      }
    }
  }

  return { plainNames, versionedEntries }
}

export interface ListObjectsV2Result {
  folders: ObjectListEntry[]
  objects: ObjectListEntry[]
  hasNext: boolean
  nextCursor?: string
  nextCursorKey?: string
}

/**
 * ObjectStorage
 * interact with remote objects and database state
 */
export class ObjectStorage {
  protected readonly uploader: Uploader

  constructor(
    private readonly backend: StorageBackendAdapter,
    private readonly db: Database,
    private readonly location: StorageObjectLocator,
    private readonly bucketId: string
  ) {
    this.uploader = new Uploader(backend, db, location)
  }

  /**
   * Runs the RLS checks a move needs against the given (rolled back) database.
   * A versioned move is checked as an INSERT at the destination plus a DELETE
   * of the source, which is what the write path performs; an unversioned move
   * is checked as the in-place UPDATE it performs.
   */
  private async authorizeMove(
    db: PermissionProbeDatabase,
    move: MoveTarget,
    sourceObject: MovePermissionSource,
    statuses: MoveVersioningStatuses,
    isVersionedMove: boolean,
    metadata = sourceObject.metadata,
    userMetadata = sourceObject.user_metadata
  ) {
    if (!isVersionedMove) {
      return db.updateObject(
        this.bucketId,
        move.sourceObjectName,
        {
          name: move.destinationObjectName,
          version: move.newVersion,
          bucket_id: move.destinationBucket,
          owner: move.owner,
        },
        sourceObject.version ?? undefined
      )
    }

    // The source removal is probed first: a same-path move on a SUSPENDED
    // bucket rewrites the null-version row in place, so the destination write
    // would leave nothing under the source version.
    const { deleted: authorizedDelete } = await db.deleteObject(
      this.bucketId,
      move.sourceObjectName,
      sourceObject.version,
      { skipPromotion: true, versioningStatus: statuses.source, owner: move.owner }
    )
    if (!authorizedDelete) {
      // A policy filter and a row that vanished in the meantime both delete
      // nothing; only the former is an authorization failure.
      const stillThere = await db
        .asSuperUser()
        .findObject(
          this.bucketId,
          move.sourceObjectName,
          'id',
          { dontErrorOnEmpty: true },
          sourceObject.version ?? null
        )
      if (!stillThere) {
        throw ERRORS.NoSuchKey(move.sourceObjectName)
      }
      throw ERRORS.AccessDenied('Access denied')
    }

    await db.upsertObject(
      {
        bucket_id: move.destinationBucket,
        name: move.destinationObjectName,
        owner: move.owner,
        metadata,
        user_metadata: userMetadata,
        version: move.newVersion,
      },
      { versioningStatus: statuses.destination, currentVersion: true }
    )
    return authorizedDelete
  }

  /**
   * Reads a bucket's versioning status under its shared lock, so the writes
   * that follow in the same transaction can pass it as a hint and a status
   * transition waits for them. Buckets on a schema without versioning are
   * DISABLED.
   */
  private async lockVersioningStatus(
    superUserDb: Database,
    bucketId: string
  ): Promise<BucketVersioningStatus> {
    if (!(await superUserDb.hasMigration('object-versioning-core'))) {
      return 'DISABLED'
    }
    const bucket = await superUserDb.findBucketById(bucketId, 'versioning_status', {
      forShare: true,
    })
    return bucket.versioning_status ?? 'DISABLED'
  }

  /**
   * Copies the source bytes to a new version. The source row is read without
   * a lock, so a concurrent hard delete or in-place overwrite can remove those
   * bytes first: the row is resolved again and the copy retried once against
   * the row it points at now (the callback receives that row, so the retry
   * works from its version and metadata); a source that is gone is reported
   * as missing.
   */
  private async copySourceContent<T extends Pick<Obj, 'version'>>(params: {
    source: T
    resolveSource: () => Promise<T | undefined>
    sourceKey: string
    copy: (source: T) => Promise<CopyResult>
  }): Promise<{ result: CopyResult; source: T }> {
    try {
      return { result: await params.copy(params.source), source: params.source }
    } catch (error) {
      if (!isMissingSourceError(error)) {
        throw error
      }
      const current = await params.resolveSource()
      if (!current || current.version === params.source.version) {
        throw ERRORS.NoSuchKey(params.sourceKey, error as Error)
      }
      try {
        return { result: await params.copy(current), source: current }
      } catch (retryError) {
        if (isMissingSourceError(retryError)) {
          throw ERRORS.NoSuchKey(params.sourceKey, retryError as Error)
        }
        throw retryError
      }
    }
  }

  /**
   * Reads the versioning status of the move's buckets in one statement.
   * With forShare the rows stay share-locked for the rest of the transaction,
   * so a status transition waits for the move and the writes can reuse the
   * status instead of locking again.
   */
  private async readMoveVersioningStatuses(
    superUserDb: Pick<Database, 'findBucketsById'>,
    destinationBucket: string,
    filters: { forShare: boolean }
  ): Promise<MoveVersioningStatuses> {
    const buckets = await superUserDb.findBucketsById(
      [this.bucketId, destinationBucket],
      'id,versioning_status',
      filters
    )
    const statusOf = (bucketId: string): BucketVersioningStatus =>
      buckets.find((bucket) => bucket.id === bucketId)?.versioning_status ?? 'DISABLED'

    return { source: statusOf(this.bucketId), destination: statusOf(destinationBucket) }
  }

  /**
   * Impersonate any subsequent chained operations
   * as superUser bypassing RLS rules
   */
  asSuperUser() {
    return new ObjectStorage(this.backend, this.db.asSuperUser(), this.location, this.bucketId)
  }

  async uploadFromRequest(
    request: FastifyRequest,
    file: {
      objectName: string
      owner?: string
      isUpsert: boolean
      signal?: AbortSignal
      maxSize?: number
      allowedMimeTypes?: string[]
    }
  ) {
    const bucket = await this.db
      .asSuperUser()
      .findBucketById(this.bucketId, 'id, file_size_limit, allowed_mime_types')

    const fileSizeLimit =
      typeof file.maxSize === 'number'
        ? typeof bucket.file_size_limit === 'number'
          ? Math.min(bucket.file_size_limit, file.maxSize)
          : file.maxSize
        : bucket.file_size_limit

    const uploadRequest = await fileUploadFromRequest(request, {
      objectName: file.objectName,
      fileSizeLimit,
      allowedMimeTypes: bucket.allowed_mime_types || [],
      requiredMimeTypes: file.allowedMimeTypes,
      bodyProxy: 'limit',
    })

    return this.uploadNewObject({
      file: uploadRequest,
      objectName: file.objectName,
      owner: file.owner,
      isUpsert: Boolean(file.isUpsert),
      signal: file.signal,
      userMetadata: uploadRequest.userMetadata,
    })
  }

  /**
   * Upload a new object to a storage
   * @param request
   */
  async uploadNewObject(request: Omit<UploadRequest, 'bucketId' | 'uploadType'>) {
    mustBeValidKey(request.objectName)

    const path = `${this.bucketId}/${request.objectName}`

    const { metadata, obj } = await this.uploader.upload({
      ...request,
      bucketId: this.bucketId,
      uploadType: 'standard',
    })

    return { objectMetadata: metadata, path, id: obj.id, version: obj.version }
  }

  /**
   * Deletes an object from the remote storage
   * and the database
   * @param objectName
   * @param versionId
   */
  async deleteObject(objectName: string, versionId?: string, options: DeleteMarkerOptions = {}) {
    const { eventObject, freed, isMarkerWrite, promoted, wasNoncurrent, committedAt } =
      await this.db.withTransaction((db) =>
        db.asSuperUser().withTransaction(async (superUserDb) => {
          const { obj, versioningStatus } = await this.lockObjectForDelete(
            superUserDb,
            objectName,
            versionId
          )

          // Every delete is governed by the DELETE policy; the marker writes the
          // superuser performs below are system bookkeeping, like archiving. An
          // existing key is probed as the delete of its current row. A missing
          // key on a versioned bucket still writes a marker (S3 parity) and the
          // caller must hold DELETE permission over the key: a DELETE policy
          // only evaluates against rows, so the probe materializes the marker as
          // superuser inside the rolled-back transaction and asks whether the
          // caller may delete it.
          const authorized = await db.testPermission(async (permissionDb) => {
            if (obj || versioningStatus === 'DISABLED') {
              const { deleted } = await permissionDb.deleteObject(
                this.bucketId,
                objectName,
                obj?.version,
                {
                  skipPromotion: true,
                  versioningStatus,
                  owner: options.owner,
                }
              )
              return deleted
            }

            const { deleted: candidate } = await permissionDb
              .asSuperUser()
              .deleteObject(this.bucketId, objectName, undefined, {
                versioningStatus,
                owner: options.owner,
              })
            if (!candidate) {
              return undefined
            }
            const { deleted: deletable } = await permissionDb.deleteObjectVersions(
              this.bucketId,
              [{ name: objectName, version: candidate.version as string }],
              { skipPromotion: true }
            )
            return deletable.length > 0 ? candidate : undefined
          })

          if (!authorized) {
            if (!obj) {
              throw ERRORS.NoSuchKey(objectName)
            }
            throw ERRORS.AccessDenied('Access denied')
          }

          const { deleted, promoted } = await superUserDb.deleteObject(
            this.bucketId,
            objectName,
            versionId,
            {
              versioningStatus,
              owner: options.owner,
            }
          )

          if (!deleted) {
            throw ERRORS.AccessDenied('Access denied')
          }

          // A delete marker keeps every versioned row; the only bytes it frees
          // are those of the null-version row it replaced in place (SUSPENDED).
          // A hard delete frees the bytes of the row it removed.
          const isMarkerWrite = deleted.is_delete_marker && deleted.version !== obj?.version
          const freed = isMarkerWrite ? replacedContent(deleted) : obj

          return {
            eventObject: obj ?? deleted,
            freed,
            isMarkerWrite,
            promoted,
            wasNoncurrent: wasNoncurrentVersion(deleted),
            committedAt: Date.now(),
          }
        })
      )

    try {
      if (freed) {
        await this.deleteFreedContent([{ name: objectName, version: freed.version }])
      }
    } finally {
      // The metadata delete already committed, so every observer below must
      // still be told even if the backend cleanup above failed and rethrew.
      await Promise.allSettled([
        ObjectRemoved.notify(
          {
            tenant: this.db.tenant(),
            name: objectName,
            version: eventObject.version ?? null,
            bucketId: this.bucketId,
            reqId: this.db.reqId,
            sbReqId: this.db.sbReqId,
            metadata: eventObject.metadata,
            bytesChanged: -metadataSize(freed?.metadata) || 0,
            objectsChanged: -objectsFreed(freed) || 0,
            // A marker's bytes are freed from the null-version row its insert
            // reused in place, which can differ from eventObject when the key has
            // prior history under both SUSPENDED and ENABLED versioning.
            ...replacedObjectField(isMarkerWrite ? freed : undefined),
          },
          committedAt,
          { purgeCache: true, purgeCacheVersionId: wasNoncurrent ? versionId : undefined }
        ),
        // An older row silently became current for this key.
        // No bytes changed, but this should be logged and CDN must be invalidated
        ...(promoted
          ? [
              ObjectPromoted.notify(
                {
                  tenant: this.db.tenant(),
                  name: objectName,
                  bucketId: this.bucketId,
                  reqId: this.db.reqId,
                  sbReqId: this.db.sbReqId,
                  version: promoted.version ?? null,
                  metadata: promoted.metadata,
                  bytesChanged: 0,
                  objectsChanged: 0,
                },
                // +1 to ensure this event is applied after the remove above
                committedAt + 1,
                { purgeCache: true }
              ),
            ]
          : []),
      ])
    }
  }

  private deleteFreedContent(objects: FreedObject[]) {
    return deleteObjectContent(
      {
        tenant: this.db.tenant(),
        bucketId: this.bucketId,
        objects,
        reqId: this.db.reqId,
        sbReqId: this.db.sbReqId,
      },
      () => {
        const keys = getObjectDeletionKeys(this.location, {
          tenantId: this.db.tenantId,
          bucketId: this.bucketId,
          objects,
        })
        return deleteBackendObjects(this.backend, this.location.getRootLocation(), keys)
      }
    )
  }

  /**
   * Takes the advisory lock a delete needs and reads the row it acts on.
   *
   * Deleting the current row (no versionId, or the versionId of the current
   * version) locks the key: writing a delete marker or promoting the next
   * version changes what is current, and every writer serializes on that
   * lock. Deleting a non-current version locks only that version, since
   * nothing the current row depends on changes and other writes to the key
   * can proceed. The lock scope is decided from an unlocked read and
   * verified once the row is locked.
   */
  private async lockObjectForDelete(
    superUserDb: Database,
    objectName: string,
    versionId?: string
  ): Promise<{ obj: Obj | undefined; versioningStatus: BucketVersioningStatus }> {
    const lockAndRead = async (lockVersion?: string) => {
      await superUserDb.waitObjectLock(this.bucketId, objectName, lockVersion, { timeout: 5000 })
      const versioningStatus = await this.lockVersioningStatus(superUserDb, this.bucketId)
      const obj = await superUserDb.findObject(
        this.bucketId,
        objectName,
        'id,version,metadata,is_delete_marker,is_versioned,archived_at',
        { forUpdate: true, dontErrorOnEmpty: true },
        versionId
      )
      return { obj, versioningStatus }
    }

    if (versionId === undefined) {
      const locked = await lockAndRead()
      if (!locked.obj && !isValidKey(objectName)) {
        throw ERRORS.NoSuchKey(objectName)
      }
      return locked
    }

    const peeked = await superUserDb.findObject(
      this.bucketId,
      objectName,
      'archived_at',
      { dontErrorOnEmpty: true },
      versionId
    )
    if (!peeked) {
      throw ERRORS.NoSuchKey(objectName)
    }

    const isCurrent = !peeked.archived_at
    const locked = await lockAndRead(isCurrent ? undefined : versionId)
    if (!locked.obj) {
      throw ERRORS.NoSuchKey(objectName)
    }
    if (!locked.obj.archived_at !== isCurrent) {
      throw ERRORS.ResourceLocked(
        new Error('Object version changed state while acquiring its lock')
      )
    }

    return locked
  }

  /**
   * Deletes multiple objects from the remote storage
   * and the database. Each entry is either a bare path (delete whichever
   * row is currently at that path) or a {path, versionId} pair (delete that
   * exact version only).
   *
   * Each batch takes its locks in the same order as uploads and moves:
   * advisory locks on every key, then the bucket's shared status lock, then
   * row locks on the targeted rows.
   * @param entries
   */
  async deleteObjects(entries: DeleteObjectEntry[], options: DeleteMarkerOptions = {}) {
    const results: Obj[] = []

    for (let i = 0; i < entries.length; i += MAX_OBJECTS_PER_DELETE_BATCH) {
      const targets = partitionDeleteEntries(entries.slice(i, i + MAX_OBJECTS_PER_DELETE_BATCH))

      const { locked, applied, committedAt } = await this.db.withTransaction((db) =>
        db.asSuperUser().withTransaction(async (superUserDb) => {
          const locked = await this.lockDeleteTargets(superUserDb, targets)
          const authorized = await this.authorizeDeleteTargets(db, locked, options)
          const applied = await this.applyDeleteTargets(superUserDb, locked, authorized, options)
          return { locked, applied, committedAt: Date.now() }
        })
      )

      await this.cleanupDeletedObjects(locked, applied, committedAt)
      results.push(...applied.plain, ...applied.versioned)
    }

    return results
  }

  /**
   * Locks every targeted key and reads the rows the batch will act on: the
   * current row of each plain name and the exact row of each version entry.
   */
  private async lockDeleteTargets(
    superUserDb: Database,
    targets: DeleteTargets
  ): Promise<LockedDeleteTargets> {
    const names = [
      ...new Set([...targets.plainNames, ...targets.versionedEntries.map((entry) => entry.name)]),
    ]
    await superUserDb.waitObjectLocks(
      names.map((objectName) => ({ bucketId: this.bucketId, objectName })),
      { timeout: 5000 }
    )

    // Hold the bucket's shared status lock for the rest of the transaction so
    // the writes below can skip their own and a status transition has to wait.
    const bucket = (await superUserDb.hasMigration('object-versioning-core'))
      ? await superUserDb.findBucketById(this.bucketId, 'id,versioning_status', {
          forShare: true,
          dontErrorOnEmpty: true,
        })
      : undefined
    const versioningStatus: BucketVersioningStatus = bucket?.versioning_status ?? 'DISABLED'

    const rows = await superUserDb.findObjectTargets(
      this.bucketId,
      { names: targets.plainNames, versions: targets.versionedEntries },
      'name,version,metadata,is_delete_marker,is_versioned,archived_at',
      { forUpdate: true }
    )

    const plainNames = new Set(targets.plainNames)
    const versionKeys = new Set(
      targets.versionedEntries.map((entry) => versionKey(entry.name, entry.version))
    )
    const plainObjects = new Map<string, Obj>()
    const versionedObjects: Obj[] = []
    for (const row of rows) {
      if (!row.archived_at && plainNames.has(row.name)) {
        plainObjects.set(row.name, row)
      }
      if (row.version && versionKeys.has(versionKey(row.name, row.version))) {
        versionedObjects.push(row)
      }
    }

    return {
      targets,
      versioningStatus,
      plainObjects,
      versionedObjects,
      missingPlainNames: targets.plainNames.filter(
        (name) => !plainObjects.has(name) && isValidKey(name)
      ),
    }
  }

  /**
   * Runs the RLS permission probes for the locked targets and returns the
   * subset the caller may delete.
   */
  private async authorizeDeleteTargets(
    db: Database,
    locked: LockedDeleteTargets,
    options: DeleteMarkerOptions
  ): Promise<AuthorizedDeleteTargets> {
    const { versioningStatus } = locked
    const existingPlainNames = [...locked.plainObjects.keys()]
    const authorizedPlainObjects =
      existingPlainNames.length > 0
        ? await db.testPermission((permissionDb) =>
            permissionDb.deleteObjects(this.bucketId, existingPlainNames, 'name', {
              skipDeleteMarkers: true,
            })
          )
        : []
    const authorizedPlainNames = new Set(authorizedPlainObjects.map((object) => object.name))

    if (versioningStatus !== 'DISABLED' && locked.missingPlainNames.length > 0) {
      for (const name of await this.authorizeDeleteMarkers(
        db,
        locked.missingPlainNames,
        versioningStatus,
        options
      )) {
        authorizedPlainNames.add(name)
      }
    }

    const authorizedVersionedObjects =
      locked.versionedObjects.length > 0
        ? (
            await db.testPermission((permissionDb) =>
              permissionDb.deleteObjectVersions(
                this.bucketId,
                locked.versionedObjects.map(toVersionTarget),
                { skipPromotion: true }
              )
            )
          ).deleted
        : []

    return {
      plainNames: locked.targets.plainNames.filter((name) => authorizedPlainNames.has(name)),
      versioned: authorizedVersionedObjects.map(toVersionTarget),
    }
  }

  /**
   * Deleting a missing key on a versioned bucket still writes a delete marker
   * (S3 parity), and the caller must hold DELETE permission over the key —
   * the same policy that governs every other delete. A DELETE policy only
   * evaluates against rows, so the probe materializes the markers as
   * superuser inside the rolled-back transaction and asks, in one filtered
   * statement, which of them the caller may delete: per-name verdicts in a
   * constant number of statements, and no INSERT policy involved.
   */
  private async authorizeDeleteMarkers(
    db: Database,
    names: string[],
    versioningStatus: 'ENABLED' | 'SUSPENDED',
    options: DeleteMarkerOptions
  ): Promise<string[]> {
    return db.testPermission(async (permissionDb) => {
      const candidates = await permissionDb
        .asSuperUser()
        .deleteObjects(this.bucketId, names, 'name', { versioningStatus, owner: options.owner })
      const { deleted: deletable } = await permissionDb.deleteObjectVersions(
        this.bucketId,
        candidates.map((marker) => ({ name: marker.name, version: marker.version as string })),
        { skipPromotion: true }
      )
      return deletable.map((marker) => marker.name)
    })
  }

  private async applyDeleteTargets(
    superUserDb: Database,
    locked: LockedDeleteTargets,
    authorized: AuthorizedDeleteTargets,
    options: DeleteMarkerOptions
  ): Promise<AppliedDeletes> {
    const plain =
      authorized.plainNames.length > 0
        ? await superUserDb.deleteObjects(this.bucketId, authorized.plainNames, 'name', {
            versioningStatus: locked.versioningStatus,
            owner: options.owner,
          })
        : []
    const { deleted: versioned, promoted } =
      authorized.versioned.length > 0
        ? await superUserDb.deleteObjectVersions(this.bucketId, authorized.versioned)
        : { deleted: [], promoted: [] }

    return { plain, versioned, promoted }
  }

  /**
   * Removes the backend content that nothing preserves any more and emits the
   * removal webhooks after commit. A delete marker hides the row that was current before
   * it, so that row is what gets reported and, unless versioning preserves
   * it, physically removed.
   */
  private async cleanupDeletedObjects(
    locked: LockedDeleteTargets,
    applied: AppliedDeletes,
    committedAt: number
  ) {
    if (applied.plain.length === 0 && applied.versioned.length === 0) {
      return
    }

    const priorPlainObject = (deleted: Obj) =>
      deleted.is_delete_marker ? locked.plainObjects.get(deleted.name) : undefined
    const removalEvents = [
      ...applied.plain.map((deleted) => {
        if (!deleted.is_delete_marker) {
          // DISABLED: the deleted row's own bytes are freed.
          return {
            object: deleted,
            bytesChanged: -metadataSize(deleted.metadata) || 0,
            objectsChanged: -objectsFreed(deleted) || 0,
            purgeCacheVersionId: undefined,
          }
        }
        // A marker frees only the bytes of the null-version row it replaced in place (SUSPENDED)
        // otherwise it archives the current row without freeing anything.
        // That row can differ from the one this event otherwise describes (the key's prior current row)
        const replaced = replacedContent(deleted)
        return {
          object: priorPlainObject(deleted) ?? deleted,
          bytesChanged: -metadataSize(replaced?.metadata) || 0,
          objectsChanged: -objectsFreed(replaced) || 0,
          purgeCacheVersionId: undefined,
          ...replacedObjectField(replaced),
        }
      }),
      ...applied.versioned.map((deleted) => ({
        object: deleted,
        bytesChanged: -metadataSize(deleted.metadata) || 0,
        objectsChanged: -objectsFreed(deleted) || 0,
        // `applied.versioned` entries are deletes of a caller-named exact
        // version, which can still have been the current row
        // only narrow the purge when the row removed was confirmed already noncurrent.
        purgeCacheVersionId: wasNoncurrentVersion(deleted) ? deleted.version : undefined,
      })),
    ]

    const freedContent: FreedObject[] = []
    for (const deleted of applied.plain) {
      if (!deleted.is_delete_marker) {
        freedContent.push({ name: deleted.name, version: deleted.version })
        continue
      }
      // A marker frees only the bytes of the null-version row it replaced in
      // place (SUSPENDED); versioned rows keep theirs.
      const replaced = replacedContent(deleted)
      if (replaced) {
        freedContent.push({ name: deleted.name, version: replaced.version })
      }
    }
    for (const deleted of applied.versioned) {
      freedContent.push({ name: deleted.name, version: deleted.version })
    }

    try {
      await this.deleteFreedContent(freedContent)
    } finally {
      // The metadata delete already committed, so every observer below must
      // still be told even if the backend cleanup above failed and rethrew.
      // One send to the queue per event type, not one per object.
      const notifySignal = AbortSignal.timeout(DELETE_NOTIFY_TIMEOUT_MS)
      await Promise.allSettled([
        ObjectRemoved.notifyBatch(
          removalEvents.map((event) => ({
            payload: {
              tenant: this.db.tenant(),
              name: event.object.name,
              bucketId: this.bucketId,
              reqId: this.db.reqId,
              sbReqId: this.db.sbReqId,
              version: event.object.version ?? null,
              metadata: event.object.metadata,
              bytesChanged: event.bytesChanged,
              objectsChanged: event.objectsChanged,
              ...('replacedObject' in event && event.replacedObject
                ? { replacedObject: event.replacedObject }
                : {}),
            },
            applyTime: committedAt,
            purgeCacheVersionId: event.purgeCacheVersionId,
          })),
          { purgeCache: true, signal: notifySignal }
        ),
        // An older row silently became current for each of these keys.
        // No bytes changed, but this should be logged and CDN must be invalidated.
        ObjectPromoted.notifyBatch(
          applied.promoted.map((object) => ({
            payload: {
              tenant: this.db.tenant(),
              name: object.name,
              bucketId: this.bucketId,
              reqId: this.db.reqId,
              sbReqId: this.db.sbReqId,
              version: object.version ?? null,
              metadata: object.metadata,
              bytesChanged: 0,
              objectsChanged: 0,
            },
            // +1 to ensure this event is applied after the remove above
            applyTime: committedAt + 1,
          })),
          { purgeCache: true, signal: notifySignal }
        ),
      ])
    }
  }

  /**
   * Updates the owner of an object in the database
   * @param objectName
   * @param owner
   */
  updateObjectOwner(objectName: string, owner?: string) {
    return this.db.updateObjectOwner(this.bucketId, objectName, owner)
  }

  /**
   * Finds an object by name, optionally pinned to a specific version id
   * @param objectName
   * @param columns
   * @param filters
   * @param version
   */
  async findObject(
    objectName: string,
    columns = 'id',
    filters?: FindObjectFilters,
    version?: string
  ) {
    mustBeValidKey(objectName)

    return this.db.findObject(
      this.bucketId,
      objectName,
      columns,
      { ...filters, excludeDeleteMarkers: true },
      version
    )
  }

  /**
   * Find multiple objects by name
   * @param objectNames
   * @param columns
   */
  async findObjects(objectNames: string[], columns = 'id') {
    return this.db.findObjects(this.bucketId, objectNames, columns, {
      excludeDeleteMarkers: true,
    })
  }

  /**
   * Copies an existing remote object to a given location
   * @param sourceKey
   * @param destinationBucket
   * @param destinationKey
   * @param owner
   * @param conditions
   * @param copyMetadata
   * @param preserveUnspecifiedFileMetadata
   * @param upsert
   * @param fileMetadata
   * @param userMetadata
   */
  async copyObject({
    sourceKey,
    sourceVersionId,
    destinationBucket,
    destinationKey,
    owner,
    conditions,
    copyMetadata = true,
    preserveUnspecifiedFileMetadata,
    upsert,
    uploadType,
    metadata: fileMetadata,
    userMetadata,
  }: CopyObjectParams) {
    mustBeValidKey(destinationKey)

    const newVersion = randomUUID()
    const s3SourceKey = this.location.getKeyLocation({
      tenantId: this.db.tenantId,
      bucketId: this.bucketId,
      objectName: sourceKey,
    })
    const s3DestinationKey = this.location.getKeyLocation({
      tenantId: this.db.tenantId,
      bucketId: destinationBucket,
      objectName: destinationKey,
    })

    // We check if the user has permission to copy the object to the destination key
    const originObject = await this.findObject(
      sourceKey,
      'bucket_id,metadata,user_metadata,version',
      undefined,
      sourceVersionId
    )

    const deriveDestination = (source: Pick<Obj, 'metadata' | 'user_metadata'>) => {
      const destinationMetadata = { ...(source.metadata || {}) }

      if (!copyMetadata) {
        if (!preserveUnspecifiedFileMetadata) {
          delete destinationMetadata.cacheControl
          delete destinationMetadata.contentEncoding
          delete destinationMetadata.expires
          delete destinationMetadata.mimetype
        }

        if (fileMetadata?.cacheControl !== undefined) {
          destinationMetadata.cacheControl = fileMetadata.cacheControl
        }
        if (fileMetadata?.mimetype !== undefined) {
          destinationMetadata.mimetype = fileMetadata.mimetype
        }
        if (fileMetadata?.contentEncoding !== undefined) {
          destinationMetadata.contentEncoding = validateContentEncoding(
            fileMetadata.contentEncoding
          )
        }
        if (fileMetadata?.expires) {
          destinationMetadata.expires = fileMetadata.expires
        }
      }

      const normalizedExpires = readStoredExpires(destinationMetadata)
      if (normalizedExpires) {
        destinationMetadata.expires = normalizedExpires
      } else {
        delete destinationMetadata.expires
      }

      return {
        destinationMetadata,
        destinationUserMetadata: copyMetadata ? source.user_metadata : userMetadata,
      }
    }

    let { destinationMetadata, destinationUserMetadata } = deriveDestination(originObject)

    await this.uploader.canUpload({
      bucketId: destinationBucket,
      objectName: destinationKey,
      owner,
      isUpsert: upsert,
      userMetadata: destinationUserMetadata || undefined,
      metadata: destinationMetadata,
    })

    try {
      const { result: copyResult } = await this.copySourceContent({
        source: originObject,
        sourceKey,
        resolveSource: () =>
          this.db.findObject(
            this.bucketId,
            sourceKey,
            'bucket_id,metadata,user_metadata,version',
            { dontErrorOnEmpty: true, excludeDeleteMarkers: true },
            sourceVersionId
          ),
        copy: (source) => {
          // A retry copies a re-resolved source row: re-derive the destination
          // metadata from it so the backend copy and the row written below
          // both describe the bytes actually copied, not the vanished ones.
          ;({ destinationMetadata, destinationUserMetadata } = deriveDestination(source))
          return this.backend.copyObject(
            this.location.getRootLocation(),
            s3SourceKey,
            source.version,
            s3DestinationKey,
            newVersion,
            destinationMetadata,
            conditions,
            { copyMetadata }
          )
        },
      })

      const metadata = await this.backend.headObject(
        this.location.getRootLocation(),
        s3DestinationKey,
        newVersion
      )

      // The final caller-policy probe shares the superuser transaction's
      // locks and checks the destination and metadata actually being written,
      // including metadata refreshed by a backend copy retry.
      const {
        object: destinationObject,
        committedAt,
        wasOverwrite,
      } = await this.db.asSuperUser().withTransaction(async (db) => {
        await db.waitObjectLock(destinationBucket, destinationKey, undefined, {
          timeout: 3000,
        })
        const versioningStatus = await this.lockVersioningStatus(db, destinationBucket)

        const existingDestObject = await db.findObject(
          destinationBucket,
          destinationKey,
          'id,name,metadata,version,bucket_id,is_delete_marker,is_versioned',
          {
            dontErrorOnEmpty: true,
            forUpdate: true,
          }
        )

        if (!upsert && existingDestObject && !existingDestObject.is_delete_marker) {
          throw ERRORS.KeyAlreadyExists(destinationKey)
        }

        await this.uploader.authorizeUpload(db.asCaller(), {
          bucketId: destinationBucket,
          objectName: destinationKey,
          owner,
          isUpsert: upsert,
          userMetadata: destinationUserMetadata ?? undefined,
          metadata: destinationMetadata,
          currentObjectIsDeleteMarker: existingDestObject?.is_delete_marker === true,
        })

        const object = await db.upsertObject(
          {
            bucket_id: destinationBucket,
            name: destinationKey,
            owner,
            metadata: {
              ...destinationMetadata,
              lastModified: copyResult.lastModified,
              eTag: copyResult.eTag,
            },
            user_metadata: destinationUserMetadata,
            version: newVersion,
          },
          { versioningStatus }
        )

        return {
          object,
          committedAt: Date.now(),
          // ENABLED versioning archives the destination's prior current row
          // instead of replacing it in place, so replacedContent() below
          // never sees it - check what the destination key pointed to
          // before this write instead of what got physically overwritten.
          wasOverwrite: Boolean(existingDestObject && !existingDestObject.is_delete_marker),
        }
      })

      // Only after the transaction committed: a rollback must never leave a
      // delete in flight for the row it restored, and a failed send merely
      // orphans the replaced bytes, which is recoverable (the send logs its
      // own failures).
      const replaced = replacedContent(destinationObject)
      if (replaced) {
        await ObjectAdminDelete.send({
          name: destinationKey,
          bucketId: destinationBucket,
          tenant: this.db.tenant(),
          version: replaced.version ?? undefined,
          reqId: this.db.reqId,
          sbReqId: this.db.sbReqId,
        }).catch(() => undefined)
      }

      const eventMetadata = withStoredDbMetadata(metadata, destinationMetadata)

      await ObjectCreatedCopyEvent.notify(
        {
          tenant: this.db.tenant(),
          name: destinationKey,
          version: newVersion,
          bucketId: destinationBucket,
          metadata: eventMetadata,
          uploadType,
          bytesChanged: metadataSize(eventMetadata) - metadataSize(replaced?.metadata),
          objectsChanged: 1 - objectsFreed(replaced),
          ...replacedObjectField(replaced),
          reqId: this.db.reqId,
          sbReqId: this.db.sbReqId,
        },
        committedAt,
        { purgeCache: wasOverwrite || Boolean(replaced) }
      )

      return {
        destObject: destinationObject,
        httpStatusCode: copyResult.httpStatusCode,
        eTag: copyResult.eTag,
        lastModified: copyResult.lastModified,
      }
    } catch (e) {
      // The copied destination bytes are unreferenced only while no row
      // points at them. A local success/failure flag isn't safe here: the
      // transaction can commit and still surface an error to this catch (an
      // acknowledgement lost after COMMIT, for instance), which would delete
      // a live row's content. Check the database directly instead.
      if (!(await isCommittedVersion(this.db, destinationBucket, destinationKey, newVersion))) {
        await cleanupUncommittedObject(this.db, destinationBucket, destinationKey, newVersion)
      }
      throw e
    }
  }

  /**
   * Moves an existing remote object to a given location
   * @param sourceObjectName
   * @param destinationBucket
   * @param destinationObjectName
   * @param owner
   */
  async moveObject(
    sourceObjectName: string,
    destinationBucket: string,
    destinationObjectName: string,
    uploadType: 'standard' | 's3' | 'resumable',
    owner?: string,
    sourceVersionId?: string
  ) {
    mustBeValidKey(destinationObjectName)

    const move: MoveTarget = {
      sourceObjectName,
      destinationBucket,
      destinationObjectName,
      newVersion: randomUUID(),
      owner,
    }
    const s3SourceKey = this.location.getKeyLocation({
      tenantId: this.db.tenantId,
      bucketId: this.bucketId,
      objectName: sourceObjectName,
    })

    const s3DestinationKey = this.location.getKeyLocation({
      tenantId: this.db.tenantId,
      bucketId: destinationBucket,
      objectName: destinationObjectName,
    })
    const isSamePath =
      this.bucketId === destinationBucket && sourceObjectName === destinationObjectName
    const isSamePathNoop = isSamePath && sourceVersionId === undefined
    const objectKeys = [
      { bucketId: this.bucketId, objectName: sourceObjectName },
      { bucketId: destinationBucket, objectName: destinationObjectName },
    ]

    // Authorize before copying backend data. Nothing stays locked across the
    // copy: the advisory locks below die with this rolled-back transaction,
    // and the pass after the copy re-reads everything under the final locks
    // and reauthorizes the source actually copied, including a retry's
    // replacement, against the caller's policies.
    const { statuses, sourceForPermCheck } = await this.db.testPermission(async (db) => {
      // The RLS probes below take row locks (source, then destination).
      // Taking the objects' advisory locks first — the same
      // deterministic-order gate every writer uses before touching rows —
      // keeps two opposite concurrent moves (or a move and a batch delete)
      // from deadlocking on inverted row-lock order.
      await db.waitObjectLocks(objectKeys, { timeout: 5000 })

      const superUserDb = db.asSuperUser()
      const statuses = await this.readMoveVersioningStatuses(superUserDb, destinationBucket, {
        forShare: false,
      })
      const isVersionedMove = statuses.source !== 'DISABLED' || statuses.destination !== 'DISABLED'
      const needsSourceMetadata = isVersionedMove || isSamePathNoop

      const sourceForPermCheck: MovePermissionSource = await db.findObject(
        this.bucketId,
        sourceObjectName,
        needsSourceMetadata ? 'id, version, metadata, user_metadata' : 'id, version',
        { excludeDeleteMarkers: true },
        sourceVersionId
      )

      const destinationForPermCheck = await superUserDb.findObject(
        destinationBucket,
        destinationObjectName,
        'is_delete_marker',
        { dontErrorOnEmpty: true }
      )
      if (destinationForPermCheck && !destinationForPermCheck.is_delete_marker && !isSamePath) {
        throw ERRORS.KeyAlreadyExists(destinationObjectName)
      }

      await this.authorizeMove(
        db,
        move,
        sourceForPermCheck,
        statuses,
        isVersionedMove && !isSamePathNoop
      )

      return { statuses, sourceForPermCheck }
    })

    if (isSamePathNoop) {
      return {
        destObject: {
          ...sourceForPermCheck,
          name: sourceObjectName,
          bucket_id: this.bucketId,
        },
      }
    }

    let sourceObj = await this.db
      .asSuperUser()
      .findObject(
        this.bucketId,
        sourceObjectName,
        'id, version,user_metadata',
        { excludeDeleteMarkers: true },
        sourceVersionId
      )

    try {
      const copied = await this.copySourceContent({
        source: sourceObj,
        sourceKey: sourceObjectName,
        resolveSource: () =>
          this.db
            .asSuperUser()
            .findObject(
              this.bucketId,
              sourceObjectName,
              'id, version,user_metadata',
              { dontErrorOnEmpty: true, excludeDeleteMarkers: true },
              sourceVersionId
            ),
        copy: (source) =>
          this.backend.copyObject(
            this.location.getRootLocation(),
            s3SourceKey,
            source.version,
            s3DestinationKey,
            move.newVersion
          ),
      })
      sourceObj = copied.source

      const metadata = await this.backend.headObject(
        this.location.getRootLocation(),
        s3DestinationKey,
        move.newVersion
      )

      // Keep one outer superuser transaction. Revalidate that its locked
      // source describes the copied bytes, then check the actual move under
      // the caller's policies in a rolled-back savepoint on this transaction.
      const moved = await this.db.asSuperUser().withTransaction(async (superUserDb) => {
        // Lock object keys before bucket rows, matching the write path's lock order.
        await superUserDb.waitObjectLocks(objectKeys, { timeout: 5000 })

        const lockedStatuses = await this.readMoveVersioningStatuses(
          superUserDb,
          destinationBucket,
          { forShare: true }
        )
        const lockedVersionedMove =
          lockedStatuses.source !== 'DISABLED' || lockedStatuses.destination !== 'DISABLED'

        // Revalidate the status snapshot the pre-copy authorization was
        // granted against.
        if (
          lockedStatuses.source !== statuses.source ||
          lockedStatuses.destination !== statuses.destination
        ) {
          throw ERRORS.ResourceLocked(
            new Error('Bucket versioning status changed while preparing the move')
          )
        }

        const sourceObject = await superUserDb.findObject(
          this.bucketId,
          sourceObjectName,
          'id,version,metadata,user_metadata,is_versioned',
          {
            forUpdate: true,
            dontErrorOnEmpty: false,
            excludeDeleteMarkers: true,
          },
          sourceVersionId
        )

        if (sourceObject.id !== sourceObj.id || sourceObject.version !== sourceObj.version) {
          throw ERRORS.ResourceLocked(new Error('Source object changed while preparing the move'))
        }

        const existingDestObject = await superUserDb.findObject(
          destinationBucket,
          destinationObjectName,
          'name,bucket_id,version,is_delete_marker,is_versioned',
          {
            dontErrorOnEmpty: true,
            forUpdate: true,
          }
        )

        if (existingDestObject && !existingDestObject.is_delete_marker && !isSamePath) {
          throw ERRORS.KeyAlreadyExists(destinationObjectName)
        }

        const destinationMetadata = withStoredDbMetadata(metadata, sourceObject.metadata)

        await superUserDb
          .asCaller()
          .testPermission((permissionDb) =>
            this.authorizeMove(
              permissionDb,
              move,
              sourceObject,
              lockedStatuses,
              lockedVersionedMove,
              destinationMetadata,
              sourceObj.user_metadata
            )
          )

        let destObject: WrittenObject
        let shouldDeleteSourceContent = true
        let sourceBytesFreed = metadataSize(sourceObject.metadata)
        let sourceObjectsFreed = 1
        let sourceReplacedObject: ReturnType<typeof replacedContent>
        let promotedSource: Obj | undefined
        let wasNoncurrentSource = false
        const wasOverwrite = Boolean(existingDestObject && !existingDestObject.is_delete_marker)
        const freedContent: { name: string; bucketId: string; version?: string }[] = []
        let replacedDestination: ReturnType<typeof replacedContent>

        if (!lockedVersionedMove) {
          await superUserDb.updateObject(
            this.bucketId,
            sourceObjectName,
            {
              name: destinationObjectName,
              bucket_id: destinationBucket,
              version: move.newVersion,
              owner,
              metadata: destinationMetadata,
              user_metadata: sourceObj.user_metadata,
            },
            sourceVersionId
          )

          destObject = {
            ...sourceObject,
            name: destinationObjectName,
            bucket_id: destinationBucket,
            version: move.newVersion,
            owner,
            metadata: destinationMetadata,
          }
        } else {
          // Move is copy-then-delete: the source removal (deleteObject) runs
          // before the destination write (upsertObject). It must go first
          // because on a same-path move it can target the exact row the
          // upsert is about to overwrite in place - and it skips promotion
          // for the same reason, since the upsert unconditionally reclaims
          // this key's current slot, superseding whatever the delete would
          // otherwise have promoted.
          const { deleted: deletedSource, promoted: deletedSourcePromoted } =
            await superUserDb.deleteObject(this.bucketId, sourceObjectName, sourceVersionId, {
              versioningStatus: lockedStatuses.source,
              owner,
              skipPromotion: isSamePath,
            })
          promotedSource = deletedSourcePromoted

          // The source row is locked and was just authorized, and the delete
          // runs before the destination write touches anything, so a delete
          // that removed nothing can only mean a trigger rejected it.
          if (!deletedSource) {
            throw ERRORS.AccessDenied('Object write was rejected by a database trigger')
          }

          wasNoncurrentSource = wasNoncurrentVersion(deletedSource)

          const isMarkerWrite =
            deletedSource?.is_delete_marker && deletedSource.version !== sourceObject.version
          if (deletedSource && isMarkerWrite) {
            // A delete marker keeps every versioned row; it frees only the
            // bytes of the null-version row it replaced in place (SUSPENDED).
            shouldDeleteSourceContent = false
            const freed = replacedContent(deletedSource)
            sourceBytesFreed = metadataSize(freed?.metadata)
            sourceObjectsFreed = objectsFreed(freed)
            sourceReplacedObject = freed
            if (freed) {
              freedContent.push({
                name: sourceObjectName,
                bucketId: this.bucketId,
                version: freed.version ?? undefined,
              })
            }
          }

          destObject = await superUserDb.upsertObject(
            {
              bucket_id: destinationBucket,
              name: destinationObjectName,
              owner,
              metadata: destinationMetadata,
              user_metadata: sourceObj.user_metadata,
              version: move.newVersion,
            },
            { versioningStatus: lockedStatuses.destination }
          )

          // The destination write reports the row it replaced in place.
          replacedDestination = replacedContent(destObject)
          if (replacedDestination) {
            freedContent.push({
              name: destinationObjectName,
              bucketId: destinationBucket,
              version: replacedDestination.version ?? undefined,
            })
          }
        }

        if (shouldDeleteSourceContent) {
          freedContent.push({
            name: sourceObjectName,
            bucketId: this.bucketId,
            version: sourceObj.version ?? undefined,
          })
        }

        return {
          destObject,
          destinationMetadata,
          freedContent,
          sourceVersion: sourceObject.version,
          sourceMetadata: sourceObject.metadata,
          sourceBytesFreed,
          sourceObjectsFreed,
          sourceReplacedObject,
          promotedSource,
          wasNoncurrentSource,
          wasOverwrite,
          replacedDestination,
          committedAt: Date.now(),
        }
      })
      const { committedAt } = moved

      // Only after the transaction committed: a rollback must never leave a
      // delete in flight for rows it restored. A failed send merely orphans
      // bytes, which is recoverable (the sends log their own failures).
      await Promise.allSettled(
        moved.freedContent.map((content) =>
          ObjectAdminDelete.send({
            name: content.name,
            bucketId: content.bucketId,
            tenant: this.db.tenant(),
            version: content.version,
            reqId: this.db.reqId,
            sbReqId: this.db.sbReqId,
          })
        )
      )

      await Promise.allSettled([
        ObjectRemovedMove.notify(
          {
            tenant: this.db.tenant(),
            name: sourceObjectName,
            bucketId: this.bucketId,
            reqId: this.db.reqId,
            sbReqId: this.db.sbReqId,
            version: moved.sourceVersion ?? null,
            metadata: moved.sourceMetadata,
            bytesChanged: -moved.sourceBytesFreed || 0,
            objectsChanged: -moved.sourceObjectsFreed || 0,
            // The marker reused the null-version row's slot in place (SUSPENDED),
            // which can differ from the source version this event otherwise describes
            ...replacedObjectField(moved.sourceReplacedObject),
          },
          committedAt,
          {
            purgeCache: true,
            purgeCacheVersionId: moved.wasNoncurrentSource ? sourceVersionId : undefined,
          }
        ),
        ObjectCreatedMove.notify(
          {
            tenant: this.db.tenant(),
            name: destinationObjectName,
            version: move.newVersion,
            bucketId: destinationBucket,
            metadata: moved.destinationMetadata,
            uploadType,
            // A same-path move under SUSPENDED versioning can overwrite the
            // destination's current row (e.g. version restore)
            // report its size here rather than reporting it as a separate event
            bytesChanged:
              metadataSize(moved.destinationMetadata) -
              metadataSize(moved.replacedDestination?.metadata),
            objectsChanged: 1 - objectsFreed(moved.replacedDestination),
            ...replacedObjectField(moved.replacedDestination),
            oldObject: {
              name: sourceObjectName,
              bucketId: this.bucketId,
              version: moved.sourceVersion ?? null,
              metadata: moved.sourceMetadata,
            },
            reqId: this.db.reqId,
            sbReqId: this.db.sbReqId,
          },
          // +1 over the paired ObjectRemovedMove above
          // a same-path move puts both on the same key and this one is the key's actual final state
          // Harmless when the keys differ, since nothing else compares applyTime across different keys
          committedAt + 1,
          { purgeCache: Boolean(moved.replacedDestination) || moved.wasOverwrite }
        ),
        // An older row silently became current at the source path.
        // No bytes changed, but this should be logged and CDN must be invalidated
        ...(moved.promotedSource
          ? [
              ObjectPromotedMove.notify(
                {
                  tenant: this.db.tenant(),
                  name: sourceObjectName,
                  bucketId: this.bucketId,
                  reqId: this.db.reqId,
                  sbReqId: this.db.sbReqId,
                  version: moved.promotedSource.version ?? null,
                  metadata: moved.promotedSource.metadata,
                  bytesChanged: 0,
                  objectsChanged: 0,
                },
                // +1 to ensure this event is applied last
                committedAt + 1,
                { purgeCache: true }
              ),
            ]
          : []),
      ])

      return { destObject: moved.destObject }
    } catch (e) {
      // The copied destination bytes are unreferenced only while no row
      // points at them. A local success/failure flag isn't safe here: the
      // transaction can commit and still surface an error to this catch (an
      // acknowledgement lost after COMMIT, for instance), which would delete
      // a live row's content. Check the database directly instead.
      if (
        !(await isCommittedVersion(
          this.db,
          destinationBucket,
          destinationObjectName,
          move.newVersion
        ))
      ) {
        await cleanupUncommittedObject(
          this.db,
          destinationBucket,
          destinationObjectName,
          move.newVersion
        )
      }
      throw e
    }
  }

  /**
   * Search objects by prefix
   * @param prefix
   * @param options
   */
  async searchObjects(prefix: string, options: SearchObjectOption) {
    if (!options.exactMatch && prefix.length > 0 && !prefix.endsWith('/')) {
      // assuming prefix is always a folder - exactMatch means the caller
      // wants this literal key, not a folder, so skip the normalization.
      prefix = `${prefix}/`
    }

    return this.db.searchObjects(this.bucketId, prefix, options)
  }

  async listObjectsV2(options?: {
    prefix?: string
    delimiter?: string
    cursor?: string
    startAfter?: string
    maxKeys?: number
    sortBy?: {
      column: 'name' | 'created_at' | 'updated_at'
      order?: string
    }
    noncurrentVersions?: ObjectListingFilterMode
    deleteMarkers?: ObjectListingFilterMode
    exactMatch?: boolean
    // Set by the S3-compatible route, which has no request field for
    // noncurrentVersions/deleteMarkers, this way we can reject a cursor that tries
    // to adds them in instead of silently trusting it.
    s3Compatible?: boolean
  }): Promise<ListObjectsV2Result> {
    const limit = Math.min(options?.maxKeys || 1000, 1000)
    const prefix = options?.prefix || ''
    const delimiter = options?.delimiter

    const cursor = options?.cursor
      ? decodeContinuationToken(
          options.cursor,
          options.s3Compatible ? S3_ALLOWED_CONTINUATION_TOKEN_KEYS : undefined,
          options.s3Compatible ? S3_ALLOWED_CONTINUATION_TOKEN_VALUES : undefined
        )
      : undefined

    const noncurrentVersions = resolveLockedListParam(
      'noncurrentVersions',
      cursor,
      options?.noncurrentVersions
    )
    const deleteMarkers = resolveLockedListParam('deleteMarkers', cursor, options?.deleteMarkers)
    const exactMatch =
      resolveLockedListParam('exactMatch', cursor, options?.exactMatch?.toString()) === 'true'
    if (
      exactMatch &&
      cursor &&
      options?.prefix !== undefined &&
      options.prefix !== cursor.startAfter
    ) {
      throw ERRORS.InvalidParameter('prefix', {
        message: `prefix must match the value used to obtain this continuation token (expected "${cursor.startAfter}")`,
      })
    }
    const multiRow = noncurrentVersions === 'only' || noncurrentVersions === 'include'
    let searchResult = await this.db.listObjectsV2(this.bucketId, {
      prefix: options?.prefix,
      delimiter: options?.delimiter,
      maxKeys: limit + 1,
      nextToken: cursor?.startAfter,
      startAfter: cursor?.startAfter || options?.startAfter,
      s3Compatible: options?.s3Compatible,
      sortBy: {
        // Sort order keeps its existing behavior of silently preferring the cursor value.
        order: cursor?.sortOrder || options?.sortBy?.order,
        column: cursor?.sortColumn || options?.sortBy?.column,
        after: cursor?.sortColumnAfter,
        afterVersion: cursor?.afterVersion,
        afterArchivedAt: cursor?.afterArchivedAt,
      },
      noncurrentVersions,
      deleteMarkers,
      exactMatch,
    })

    let prevPrefix = ''

    // exactMatch has no folders to collapse into - a single key can't be
    // split by the delimiter into a folder entry, it's returned as-is.
    if (delimiter && !exactMatch) {
      const delimitedResults: ObjectListEntry[] = []
      for (const object of searchResult) {
        let idx = object.name.slice(prefix.length).indexOf(delimiter)

        if (idx >= 0) {
          idx = prefix.length + idx + delimiter.length
          const currPrefix = object.name.substring(0, idx)
          if (currPrefix === prevPrefix) {
            continue
          }
          prevPrefix = currPrefix
          delimitedResults.push({
            id: null,
            name: currPrefix,
            bucket_id: this.bucketId,
            updated_at: object.updated_at,
            created_at: object.created_at,
            last_accessed_at: object.last_accessed_at,
          })
          continue
        }

        delimitedResults.push(object)
      }
      searchResult = delimitedResults
    }

    const isTruncated = searchResult.length > limit
    const resultCount = isTruncated ? limit : searchResult.length

    const folders: ObjectListEntry[] = []
    const objects: ObjectListEntry[] = []
    for (let index = 0; index < resultCount; index++) {
      const obj = searchResult[index]
      if (obj.id === null) {
        folders.push(
          delimiter && !obj.name.endsWith(delimiter) ? { ...obj, name: obj.name + delimiter } : obj
        )
      } else {
        objects.push(obj)
      }
    }

    let nextContinuationToken: string | undefined
    let nextCursorKey: string | undefined

    if (isTruncated) {
      const lastObject = searchResult[resultCount - 1]
      const sortColumn = (cursor?.sortColumn || options?.sortBy?.column) as
        | 'name'
        | 'created_at'
        | 'updated_at'
        | undefined

      // Only an explicit non-name sortColumn needs a sortColumnAfter cursor -
      // the name-sort-with-multiRow case resumes via afterArchivedAt/afterVersion
      // below instead, since archived_at (not created_at) is the tiebreak
      // that actually governs version order for that case.
      const needsTiebreak = sortColumn && sortColumn !== 'name'

      nextContinuationToken = encodeContinuationToken({
        startAfter: lastObject.name,
        sortOrder: cursor?.sortOrder || options?.sortBy?.order,
        sortColumn,
        sortColumnAfter:
          needsTiebreak && lastObject[sortColumn]
            ? new Date(lastObject[sortColumn]).toISOString()
            : undefined,
        afterVersion: multiRow ? (lastObject.version ?? undefined) : undefined,
        afterArchivedAt: multiRow
          ? lastObject.archived_at
            ? new Date(lastObject.archived_at).toISOString()
            : 'infinity'
          : undefined,
        noncurrentVersions,
        deleteMarkers,
        exactMatch: exactMatch ? 'true' : undefined,
      })
      nextCursorKey = lastObject.name
    }

    return {
      hasNext: isTruncated,
      nextCursor: nextContinuationToken,
      nextCursorKey,
      folders,
      objects,
    }
  }

  /**
   * Generates a signed url for accessing an object securely
   * @param objectName
   * @param expiresIn seconds
   * @param metadata
   */
  async signObjectUrl(
    objectName: string,
    expiresIn: number,
    metadata?: Record<string, string | object | undefined>,
    versionId?: string
  ) {
    await this.findObject(objectName, 'id', undefined, versionId)

    metadata = metadata || {}
    for (const key in metadata) {
      if (!Object.prototype.hasOwnProperty.call(metadata, key)) {
        continue
      }

      if (!metadata[key]) {
        delete metadata[key]
      }
    }

    // security-in-depth: as signObjectUrl could be used as a signing oracle,
    // make sure it's never able to specify a role JWT claim, nor the claims that
    // identify an upload token (upsert/owner) — otherwise a download token could
    // be crafted to satisfy the upload-endpoint's legacy compatibility check.
    delete metadata['role']
    delete metadata['upsert']
    delete metadata['owner']

    const urlToSign = `${this.bucketId}/${objectName}`
    const { urlSigningKey } = await getJwtSecret(this.db.tenantId)
    // `url`, `scope`, and `versionId` are spread last so attacker-controlled
    // metadata can never override the intended object path, token scope, or
    // pinned version (token-forgery defense)
    const token = await signJWT(
      {
        ...metadata,
        url: urlToSign,
        scope: SIGNED_URL_SCOPE_DOWNLOAD,
        ...(versionId ? { versionId } : {}),
      },
      urlSigningKey,
      expiresIn
    )

    let urlPath = 'object'

    if (metadata?.transformations) {
      urlPath = 'render/image'
    }

    return `/${urlPath}/sign/${encodeQuestionMarks(urlToSign)}?token=${token}`
  }

  /**
   * Generates multiple signed urls
   * @param paths
   * @param expiresIn
   */
  async signObjectUrls(paths: string[], expiresIn: number) {
    let results: { name: string }[]

    if (paths.length <= MAX_OBJECTS_PER_LOOKUP_BATCH) {
      results = await this.findObjects(paths, 'name')
    } else {
      results = []

      for (let i = 0; i < paths.length; i += MAX_OBJECTS_PER_LOOKUP_BATCH) {
        const pathsSubset = paths.slice(i, i + MAX_OBJECTS_PER_LOOKUP_BATCH)

        const objects = await this.findObjects(pathsSubset, 'name')
        results.push(...objects)
      }
    }

    const nameSet = new Set<string>()
    for (const { name } of results) {
      nameSet.add(name)
    }

    const { urlSigningKey } = await getJwtSecret(this.db.tenantId)

    return Promise.all(
      paths.map(async (path) => {
        let error = null
        let signedURL = null
        if (nameSet.has(path)) {
          const urlToSign = `${this.bucketId}/${path}`
          const token = await signJWT(
            { url: urlToSign, scope: SIGNED_URL_SCOPE_DOWNLOAD },
            urlSigningKey,
            expiresIn
          )
          signedURL = `/object/sign/${encodeQuestionMarks(urlToSign)}?token=${token}`
        } else {
          error = 'Either the object does not exist or you do not have access to it'
        }
        return {
          error,
          path,
          signedURL,
        }
      })
    )
  }

  /**
   * Generates a signed url for uploading an object
   * @param objectName
   * @param url
   * @param expiresIn seconds
   * @param owner
   * @param options
   */
  async signUploadObjectUrl(
    objectName: string,
    url: string,
    expiresIn: number,
    owner?: string,
    options?: {
      upsert?: boolean
      userMetadata?: Record<string, unknown>
      metadata?: CanUploadMetadata
      maxSize?: number
      contentType?: string
    }
  ) {
    let normalizedContentType: string | undefined
    if (options?.contentType !== undefined) {
      normalizedContentType = normalizeAllowedMimeTypes([options.contentType])[0]
    }

    if (
      options?.maxSize !== undefined &&
      (!Number.isSafeInteger(options.maxSize) || options.maxSize < 0)
    ) {
      throw ERRORS.InvalidParameter('maxSize')
    }

    const concreteContentType =
      normalizedContentType !== undefined && !normalizedContentType.includes('*')
        ? normalizedContentType
        : undefined

    const canUploadMetadata: CanUploadMetadata | undefined =
      options?.metadata || concreteContentType !== undefined
        ? {
            ...options?.metadata,
            ...(concreteContentType !== undefined ? { mimetype: concreteContentType } : {}),
          }
        : undefined

    // check if user has INSERT permissions
    await this.uploader.canUpload({
      bucketId: this.bucketId,
      objectName,
      owner,
      isUpsert: options?.upsert ?? false,
      userMetadata: options?.userMetadata,
      metadata: canUploadMetadata,
    })

    const { urlSigningKey } = await getJwtSecret(this.db.tenantId)
    const token = await signJWT(
      {
        owner,
        url,
        upsert: Boolean(options?.upsert),
        scope: SIGNED_URL_SCOPE_UPLOAD,
        ...(options?.maxSize !== undefined ? { maxSize: options.maxSize } : {}),
        ...(normalizedContentType !== undefined ? { contentType: normalizedContentType } : {}),
      },
      urlSigningKey,
      expiresIn
    )

    return { url: `/object/upload/sign/${encodeQuestionMarks(url)}?token=${token}`, token }
  }

  /**
   * Verify a signed-URL token for a specific object, enforcing that it was issued
   * for the requested action. This is the single place that validates a signed
   * token: signature, scope, object-path binding, and expiry.
   * @param token
   * @param objectName
   * @param scope the action the token must be authorized for (download or upload)
   */
  async verifyObjectSignature<Scope extends SignedUrlScope>(
    token: string,
    objectName: string,
    scope: Scope
  ): Promise<Scope extends typeof SIGNED_URL_SCOPE_UPLOAD ? SignedUploadToken : SignedToken> {
    const { secret: jwtSecret, urlSigningJwks } = await getJwtSecret(this.db.tenantId)

    let payload: SignedToken | SignedUploadToken
    try {
      payload = await verifySignedUrlJWT<SignedToken | SignedUploadToken>(
        token,
        jwtSecret,
        urlSigningJwks
      )
    } catch (e) {
      const err = e as Error
      throw ERRORS.InvalidJWT(err)
    }

    const hasValidScope =
      scope === SIGNED_URL_SCOPE_UPLOAD
        ? isUploadScopedToken(payload)
        : isDownloadScopedToken(payload)
    if (!hasValidScope) {
      throw ERRORS.InvalidSignature(`Token is not scoped for ${scope}`)
    }

    if (payload.url !== `${this.bucketId}/${objectName}`) {
      throw ERRORS.InvalidSignature()
    }

    if (typeof payload.exp !== 'number' || !Number.isFinite(payload.exp * 1000)) {
      throw ERRORS.InvalidSignature()
    }

    if (payload.exp * 1000 < Date.now()) {
      throw ERRORS.ExpiredSignature()
    }

    if (scope === SIGNED_URL_SCOPE_UPLOAD) {
      const uploadPayload = payload as SignedUploadToken
      if (
        uploadPayload.maxSize !== undefined &&
        (typeof uploadPayload.maxSize !== 'number' ||
          !Number.isSafeInteger(uploadPayload.maxSize) ||
          uploadPayload.maxSize < 0)
      ) {
        throw ERRORS.InvalidSignature()
      }
      if (
        uploadPayload.contentType !== undefined &&
        typeof uploadPayload.contentType !== 'string'
      ) {
        throw ERRORS.InvalidSignature()
      }
    }

    // the scope check above guarantees the payload matches the requested scope;
    // TS can't correlate the runtime value with the conditional return type.
    return payload as Scope extends typeof SIGNED_URL_SCOPE_UPLOAD ? SignedUploadToken : SignedToken
  }
}

interface ContinuationToken {
  startAfter: string
  sortOrder?: string // 'asc' | 'desc'
  sortColumn?: string
  sortColumnAfter?: string
  afterVersion?: string
  afterArchivedAt?: string
  noncurrentVersions?: string
  deleteMarkers?: string
  exactMatch?: string // 'true' | 'false'
}

const S3_CONTINUATION_TOKEN_PART_MAP = {
  l: 'startAfter',
  // Accept legacy o:asc tokens. TODO: remove after old tokens expire.
  o: 'sortOrder',
} satisfies Record<string, keyof ContinuationToken>

const CONTINUATION_TOKEN_PART_MAP: Record<string, keyof ContinuationToken> = {
  ...S3_CONTINUATION_TOKEN_PART_MAP,
  c: 'sortColumn',
  a: 'sortColumnAfter',
  v: 'afterVersion',
  r: 'afterArchivedAt',
  n: 'noncurrentVersions',
  d: 'deleteMarkers',
  e: 'exactMatch',
}

const CONTINUATION_TOKEN_DEFAULTS = {
  // Keep default-valued fields out of newly issued tokens so an older pod can
  // decode tokens produced during a rolling deployment.
  sortOrder: 'asc',
  sortColumn: 'name',
  noncurrentVersions: 'exclude',
  deleteMarkers: 'exclude',
  exactMatch: 'false',
} satisfies Partial<Record<keyof ContinuationToken, string>>

// Sort options silently prefer cursor values instead of rejecting changed request values.
type StrictListParam = Exclude<keyof typeof CONTINUATION_TOKEN_DEFAULTS, 'sortOrder' | 'sortColumn'>

const isDefaultTokenParam = (
  key: keyof ContinuationToken
): key is keyof typeof CONTINUATION_TOKEN_DEFAULTS => key in CONTINUATION_TOKEN_DEFAULTS

/**
 * Locks noncurrentVersions/deleteMarkers/exactMatch to whatever a continuation
 * token already carries, since afterVersion/afterArchivedAt only mean "resume
 * mid-key" under the mode that produced them, and an exact-match listing must
 * not widen into a prefix scan once the key's versions are exhausted. The
 * cursor is undefined on the first page because no token exists yet; decoded
 * cursors restore omitted defaults before reaching this helper. `requested`
 * must be read before any default is applied, or an omitted filter becomes
 * indistinguishable from an explicitly resent default.
 *
 * @param name the locked option, also used in the thrown error's message
 * @param cursor the decoded continuation token, if any
 * @param requested the raw value from the caller's request, read before any default is applied
 */
function resolveLockedListParam<T extends string>(
  name: StrictListParam,
  cursor: ContinuationToken | undefined,
  requested: T | undefined
): T {
  const stored = cursor?.[name]
  if (stored === undefined) {
    return (requested ?? CONTINUATION_TOKEN_DEFAULTS[name]) as T
  }

  if (requested !== undefined && requested !== stored) {
    throw ERRORS.InvalidParameter(name, {
      message: `${name} must match the value used to obtain this continuation token (expected "${stored}")`,
    })
  }

  return stored as T
}

function encodeContinuationToken(tokenInfo: ContinuationToken) {
  let result = ''
  for (const [k, v] of Object.entries(CONTINUATION_TOKEN_PART_MAP)) {
    const value = tokenInfo[v]
    if (value && !(isDefaultTokenParam(v) && value === CONTINUATION_TOKEN_DEFAULTS[v])) {
      result += `${k}:${value}\n`
    }
  }
  return Buffer.from(result.slice(0, -1)).toString('base64')
}

const CONTINUATION_TOKEN_TRI_STATE_VALUES: ReadonlySet<string> = new Set(
  OBJECT_LISTING_FILTER_MODES
)
const CONTINUATION_TOKEN_BOOLEAN_VALUES: ReadonlySet<string> = new Set(['true', 'false'])
const CONTINUATION_TOKEN_SORT_ORDER_VALUES: ReadonlySet<string> = new Set(['asc', 'desc'])
const CONTINUATION_TOKEN_SORT_COLUMN_VALUES: ReadonlySet<string> = new Set([
  'name',
  'created_at',
  'updated_at',
])
const CONTINUATION_TOKEN_ALLOWED_VALUES: Partial<Record<string, ReadonlySet<string>>> = {
  o: CONTINUATION_TOKEN_SORT_ORDER_VALUES,
  c: CONTINUATION_TOKEN_SORT_COLUMN_VALUES,
  n: CONTINUATION_TOKEN_TRI_STATE_VALUES,
  d: CONTINUATION_TOKEN_TRI_STATE_VALUES,
  e: CONTINUATION_TOKEN_BOOLEAN_VALUES,
}

const S3_ALLOWED_CONTINUATION_TOKEN_KEYS = new Set(Object.keys(S3_CONTINUATION_TOKEN_PART_MAP))
const S3_ALLOWED_CONTINUATION_TOKEN_VALUES: Partial<Record<string, ReadonlySet<string>>> = {
  o: new Set(['asc']),
}

function decodeContinuationToken(
  token: string,
  allowedKeys?: ReadonlySet<string>,
  routeAllowedValues?: Partial<Record<string, ReadonlySet<string>>>
): ContinuationToken {
  const decodedParts = Buffer.from(token, 'base64').toString().split('\n')
  const result: ContinuationToken = {
    ...CONTINUATION_TOKEN_DEFAULTS,
    startAfter: '',
  }
  for (const part of decodedParts) {
    const partMatch = part.match(/^(\S):(.*)/)
    if (!partMatch || partMatch.length !== 3 || !(partMatch[1] in CONTINUATION_TOKEN_PART_MAP)) {
      throw ERRORS.InvalidParameter('continuation token')
    }
    if (allowedKeys && !allowedKeys.has(partMatch[1])) {
      throw ERRORS.InvalidParameter('continuation token')
    }
    const routeValues = routeAllowedValues?.[partMatch[1]]
    if (routeValues && !routeValues.has(partMatch[2])) {
      throw ERRORS.InvalidParameter('continuation token')
    }
    const allowedValues = CONTINUATION_TOKEN_ALLOWED_VALUES[partMatch[1]]
    if (allowedValues && !allowedValues.has(partMatch[2])) {
      throw ERRORS.InvalidParameter('continuation token')
    }
    result[CONTINUATION_TOKEN_PART_MAP[partMatch[1]]] = partMatch[2]
  }
  return result
}

/**
 * Percent-encodes the `?` of an object path so it does not end the path of a signed URL.
 * Every other character is left as is, so the URL of a key without one stays the same
 * for clients that pass it through `encodeURI`.
 */
function encodeQuestionMarks(path: string) {
  return path.replaceAll('?', '%3F')
}
