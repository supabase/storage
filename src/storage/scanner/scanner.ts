import { randomBytes } from 'node:crypto'
import { createConcurrencyLimiter, mergeAsyncGenerators } from '@internal/concurrency'
import { ERRORS } from '@internal/errors'
import { logger, logSchema } from '@internal/monitoring'
import {
  isMissingBackendObject,
  PATH_SEPARATOR,
  SEPARATOR,
  splitOptionalVersion,
  withOptionalVersion,
} from '@storage/backend'
import { BackupObjectEvent, type BackupObjectEventPayload } from '@storage/events'
import { Storage } from '@storage/storage'
import { getConfig } from '../../config'

const { storageS3Bucket } = getConfig()

const S3_KEYS_TMP_TABLE_NAME = 'storage._s3_remote_keys'
const INFO_HEAD_CONCURRENCY = 10

// Keep both the unqualified table name (54 bytes) and PostgreSQL's implicit `<name>_pkey`
// index (59 bytes) within the 63-byte NAMEDATALEN - 1 identifier limit.
function createS3KeysTmpTableName(): string {
  return `${S3_KEYS_TMP_TABLE_NAME}_${Date.now()}_${randomBytes(12).toString('hex')}`
}

interface OrphanObject {
  name: string
  size: number
  version?: string
}

interface CachedS3Key {
  key: string
  name: string
  version?: string
  size: number
}

function parseCachedS3Key(entry: { key: string; size: number }): CachedS3Key {
  const { key: name, version } = splitOptionalVersion(entry.key)
  return { key: entry.key, name, version: version ?? undefined, size: entry.size }
}

function toOrphanObject(obj: CachedS3Key): OrphanObject {
  return obj.name && obj.version !== undefined
    ? { name: obj.name, version: obj.version, size: obj.size }
    : { name: obj.key, size: obj.size }
}

/**
 * ObjectScanner is a utility class to scan and compare objects in the database and S3
 * it traverses all objects in the database and S3 and yields orphaned keys
 */
export class ObjectScanner {
  constructor(private readonly storage: Storage) {}

  /**
   * List all orphaned objects in the database and S3
   * @param bucket
   * @param options
   */
  async *listOrphaned(
    bucket: string,
    options: { before?: Date; keepTmpTable?: boolean; signal: AbortSignal }
  ) {
    const tmpTable = createS3KeysTmpTableName()
    const prefix = `${this.storage.db.tenantId}/${bucket}`

    const localDBKeys = this.syncS3KeysToDB(tmpTable, prefix, options)

    try {
      for await (const _ of localDBKeys) {
        // await all of the operation finished
        if (options.signal.aborted) {
          throw ERRORS.Aborted('Operation was aborted')
        }
      }

      const s3Keys = this.listS3Orphans(tmpTable, {
        bucket,
        prefix,
        signal: options.signal,
      })

      const dbKeys = this.listDBOrphans(tmpTable, {
        bucket,
        prefix,
        before: options.before,
        signal: options.signal,
      })

      for await (const orphan of mergeAsyncGenerators({
        s3Orphans: s3Keys,
        dbOrphans: dbKeys,
      })) {
        if (options.signal.aborted) {
          throw ERRORS.Aborted('Operation was aborted')
        }
        yield orphan
      }
    } finally {
      if (!options.keepTmpTable) {
        await this.storage.db.dropS3KeysTempTable(tmpTable)
      }
    }
  }

  /**
   * Delete orphaned objects in the database and S3
   *
   * @param bucket
   * @param options
   */
  async *deleteOrphans(
    bucket: string,
    options: {
      before?: Date
      deleteDbKeys?: boolean
      deleteS3Keys?: boolean
      tmpTable?: string
      signal: AbortSignal
    }
  ) {
    const prefix = `${this.storage.db.tenantId}/${bucket}`
    const tmpTable = options.tmpTable || createS3KeysTmpTableName()

    try {
      const iterators = {} as {
        dbOrphans: AsyncGenerator<OrphanObject[]> | undefined
        s3Orphans: AsyncGenerator<OrphanObject[]> | undefined
      }

      if (!options.tmpTable) {
        const s3LocalCache = this.syncS3KeysToDB(tmpTable, prefix, options)

        for await (const _ of s3LocalCache) {
          // await all of the operation finished
          if (options.signal.aborted) {
            throw ERRORS.Aborted('Operation was aborted')
          }
        }
      }

      if (options.deleteDbKeys) {
        iterators['dbOrphans'] = this.deleteDBOrphans(tmpTable, {
          ...options,
          bucket,
          prefix,
        })
      }

      if (options.deleteS3Keys) {
        iterators['s3Orphans'] = this.deleteS3Orphans(tmpTable, {
          ...options,
          bucket,
          prefix,
        })
      }

      const iterator = mergeAsyncGenerators({
        dbOrphans: iterators.dbOrphans || (async function* () {})(),
        s3Orphans: iterators.s3Orphans || (async function* () {})(),
      })

      for await (const result of iterator) {
        yield result
      }
    } finally {
      await this.storage.db.dropS3KeysTempTable(tmpTable)
    }
  }

  /**
   * List all objects in the database for a given bucket
   * yields max 1000 keys at a time
   *
   * @param bucket
   * @param options
   */
  protected async *listAllDbObjects(
    bucket: string,
    options: { before?: Date; signal: AbortSignal }
  ) {
    let nextToken: string | undefined = undefined
    let nextTokenVersion: string | null | undefined = undefined

    for (; !options.signal.aborted; ) {
      const storageObjects = await this.storage.db.listObjects(
        bucket,
        'id,name,version,metadata',
        1000,
        options.before,
        nextToken,
        nextTokenVersion,
        { noncurrentVersions: 'include', deleteMarkers: 'exclude' }
      )

      const dbKeys = storageObjects.map(({ name, version, metadata }) => {
        if (version) {
          return { name: `${name}`, version, size: (metadata?.size as number) || 0 }
        }
        return { name, size: (metadata?.size as number) || 0 }
      })

      if (storageObjects.length === 0) {
        break
      }

      yield dbKeys

      if (storageObjects.length < 1000) {
        break
      }

      const lastObj = storageObjects[storageObjects.length - 1]

      nextToken = lastObj.name
      nextTokenVersion = lastObj.version
    }
  }

  protected async *listAllCacheS3Keys(tableName: string, nextItem: string, signal: AbortSignal) {
    for (; !signal.aborted; ) {
      const result = await this.storage.db.listS3KeysFromTempTable(tableName, nextItem, 1000)

      if (result.length === 1000) {
        nextItem = result[result.length - 1].key
      }

      if (result.length === 0) {
        break
      }

      yield result.map(parseCachedS3Key)

      if (result.length < 1000) {
        break
      }
    }
  }

  protected async findCacheS3KeysById(
    table: string,
    keys: string[]
    // { before }: { before?: Date }
  ) {
    return this.storage.db.findS3KeysInTempTable(table, keys)
  }

  protected async *syncS3KeysToDB(
    tmpTable: string,
    bucket: string,
    { signal, before }: { signal: AbortSignal; before?: Date }
  ) {
    await this.storage.db.createS3KeysTempTable(tmpTable)

    const s3ObjectsStream = this.listAllS3Objects(bucket, {
      before,
      signal,
    })

    for await (const s3ObjectKeys of s3ObjectsStream) {
      await this.storage.db.insertS3KeysIntoTempTable(
        tmpTable,
        s3ObjectKeys.map((k) => ({
          key: k.name,
          size: k.size,
        }))
      )

      yield undefined
    }
  }

  /**
   * List all objects in the S3 bucket for a given prefix
   * yields max 1000 keys at a time
   *
   * yields at each iteration
   *
   * @param prefix
   * @param options
   * @protected
   */
  protected async *listAllS3Objects(
    prefix: string,
    options: { before?: Date; signal: AbortSignal }
  ) {
    let nextToken: string | undefined = undefined

    for (; !options.signal.aborted; ) {
      const result = await this.storage.backend.list(storageS3Bucket, {
        prefix: prefix + '/',
        nextToken,
        beforeDate: options.before,
      })

      nextToken = result.nextToken

      const keys = result.keys.filter((k) => {
        return k.name && !k.name.endsWith('.info')
      })

      if (keys.length > 0) {
        yield keys
      }

      if (!nextToken) {
        break
      }
    }
  }

  private async *deleteS3Orphans(
    tmpTable: string,
    options: {
      bucket: string
      prefix: string
      signal: AbortSignal
    }
  ) {
    const s3Keys = this.listS3OrphanKeys(tmpTable, options)

    for await (const s3Objects of s3Keys) {
      if (options.signal.aborted) {
        break
      }

      const { db } = this.storage
      const tenant = db.tenant()
      const jobs: BackupObjectEventPayload[] = []
      const queued: OrphanObject[] = []
      for (const obj of s3Objects) {
        // Older workers copy name/version but delete with the configured separator.
        if (!obj.version || SEPARATOR !== PATH_SEPARATOR) continue

        jobs.push({
          deleteOriginal: true,
          key: obj.key,
          name: obj.name,
          bucketId: options.bucket,
          tenant,
          version: obj.version,
          size: obj.size,
          reqId: db.reqId,
          sbReqId: db.sbReqId,
        })
        queued.push(toOrphanObject(obj))
      }

      const skipped = s3Objects.length - jobs.length
      if (skipped > 0) {
        logSchema.warning(
          logger,
          '[Orphan] Skipped deletions incompatible with older backup workers',
          {
            type: 'orphan',
            tenantId: db.tenantId,
            project: db.tenantId,
            reqId: db.reqId,
            sbReqId: db.sbReqId,
            metadata: JSON.stringify({ bucketId: options.bucket, skipped }),
          }
        )
      }
      if (jobs.length === 0) continue

      await BackupObjectEvent.batchSend(jobs)
      yield queued
    }
  }

  private async *listS3Orphans(
    tmpTable: string,
    options: {
      bucket: string
      prefix: string
      signal: AbortSignal
    }
  ): AsyncGenerator<OrphanObject[]> {
    for await (const s3OrphanedKeys of this.listS3OrphanKeys(tmpTable, options)) {
      yield s3OrphanedKeys.map(toOrphanObject)
    }
  }

  private async *listS3OrphanKeys(
    tmpTable: string,
    options: {
      bucket: string
      prefix: string
      signal: AbortSignal
    }
  ): AsyncGenerator<CachedS3Key[]> {
    const s3Keys = this.listAllCacheS3Keys(tmpTable, '', options.signal)

    for await (const tmpS3Objects of s3Keys) {
      if (options.signal.aborted) {
        break
      }
      if (tmpS3Objects.length === 0) {
        continue
      }

      const versionedCandidates = tmpS3Objects.flatMap((k) =>
        k.name && k.version !== undefined ? [{ name: k.name, version: k.version }] : []
      )

      const dbObjects =
        versionedCandidates.length > 0
          ? await this.storage.db.findObjectVersions(
              options.bucket,
              versionedCandidates,
              'name,version'
            )
          : []

      const dbObjectKeys = new Set(dbObjects.map((dbKey) => `${dbKey.name}\0${dbKey.version}`))
      const unmatchedKeys = tmpS3Objects.filter(
        (key) => key.version === undefined || !dbObjectKeys.has(`${key.name}\0${key.version}`)
      )

      if (unmatchedKeys.length === 0) {
        continue
      }

      if (options.signal.aborted) {
        break
      }

      // Objects uploaded before versions existed are stored at their plain name,
      // so the last path segment is part of the name and not a version.
      const legacyObjects = await this.storage.db.findLegacyObjects(
        options.bucket,
        unmatchedKeys.map((key) => key.key)
      )
      if (options.signal.aborted) {
        break
      }
      const legacyNames = new Set(legacyObjects.map(({ name }) => name))
      const s3OrphanedKeys = unmatchedKeys.filter((key) => !legacyNames.has(key.key))

      if (s3OrphanedKeys.length > 0) {
        yield s3OrphanedKeys
      }
    }
  }

  private async *listDBOrphans(
    tmpTable: string,
    options: {
      bucket: string
      prefix: string
      before?: Date
      signal: AbortSignal
    }
  ) {
    const dbS3Objects = this.listAllDbObjects(options.bucket, {
      before: options.before,
      signal: options.signal,
    })

    for await (const dbObjects of dbS3Objects) {
      if (options.signal.aborted) {
        break
      }
      if (dbObjects.length === 0) {
        continue
      }
      const tmpS3List = await this.findCacheS3KeysById(
        tmpTable,
        dbObjects.map((o) => {
          return withOptionalVersion(o.name, o.version)
        })
      )
      const presentS3Keys = new Set(tmpS3List.map((tmpKey) => tmpKey.key))

      const unmatched = dbObjects.filter(
        (key) => !presentS3Keys.has(withOptionalVersion(key.name, key.version))
      )
      const dbOrphans = await this.filterExistingInfoObjects(
        unmatched,
        options.prefix,
        options.signal
      )

      if (options.signal.aborted) {
        break
      }

      if (dbOrphans.length > 0) {
        yield dbOrphans
      }
    }
  }

  private async filterExistingInfoObjects(
    candidates: OrphanObject[],
    prefix: string,
    signal: AbortSignal
  ): Promise<OrphanObject[]> {
    const hasInfoCandidate = candidates.some((obj) =>
      withOptionalVersion(obj.name, obj.version).endsWith('.info')
    )
    if (!hasInfoCandidate) {
      return candidates
    }

    // listAllS3Objects skips `.info` keys so TUS upload sidecars do not enter the
    // scratch table; confirm unmatched `.info` rows directly against the backend.
    const controller = new AbortController()
    const headSignal = AbortSignal.any([signal, controller.signal])
    const limit = createConcurrencyLimiter(INFO_HEAD_CONCURRENCY)

    try {
      const missing = await Promise.all(
        candidates.map((obj) => {
          const s3Key = withOptionalVersion(obj.name, obj.version)
          if (!s3Key.endsWith('.info')) {
            return true
          }
          return limit(async () => {
            if (headSignal.aborted) {
              return false
            }
            try {
              await this.storage.backend.headObject(
                storageS3Bucket,
                `${prefix}/${s3Key}`,
                undefined,
                {
                  confirmMissing: true,
                  signal: headSignal,
                }
              )
              return false
            } catch (error) {
              if (isMissingBackendObject(error)) {
                return true
              }
              controller.abort(error)
              throw error
            }
          })
        })
      )

      return candidates.filter((_, index) => missing[index])
    } finally {
      controller.abort()
    }
  }

  private async *deleteDBOrphans(
    tmpTable: string,
    options: {
      bucket: string
      prefix: string
      before?: Date
      signal: AbortSignal
    }
  ) {
    const orphans = this.listDBOrphans(tmpTable, {
      ...options,
      before: options.before,
    })
    for await (const dbObjects of orphans) {
      if (dbObjects.length > 0) {
        const objectVersions = dbObjects.filter((o) => o.version) as {
          name: string
          version: string
        }[]

        if (objectVersions.length > 0) {
          await this.storage.db.deleteObjectVersions(options.bucket, objectVersions)
        }

        yield dbObjects
      }
    }
  }
}
