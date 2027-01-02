import { randomUUID } from 'node:crypto'
import {
  type DatabaseExecutor,
  type DatabaseStatement,
  type DatabaseTransaction,
  nextSavepointName,
  quoteIdentifier,
  quoteQualifiedIdentifier,
  type TenantConnection,
  type TransactionOptions,
  type User,
} from '@internal/database'
import { DBMigration, tenantHasMigrations } from '@internal/database/migrations'
import { ERRORS, ErrorCode, isStorageError, StorageBackendError } from '@internal/errors'
import { hashStringToInt } from '@internal/hashing'
import { logger, logSchema } from '@internal/monitoring'
import { dbQueryPerformance } from '@internal/monitoring/metrics'
import { ObjectMetadata } from '@storage/backend'
import {
  advanceLifecycleBatch,
  assertLifecycleSchemaReady,
  compileLifecycleEvaluationRules,
  decodeLifecycleContinuation,
  lifecycleArtifactKeys,
  lifecycleConfigurationsEqual,
} from '@storage/lifecycle'
import {
  type LifecycleDeletedObjectRow,
  lifecycleDeletionCounters,
} from '@storage/lifecycle/counters'
import { DatabaseError, QueryResultRow } from 'pg'
import { DatabaseEngine, getConfig } from '../../config'
import { isUuid } from '../limits'
import {
  Bucket,
  BucketLifecycleConfiguration,
  BucketVersioningStatus,
  EvaluateNoncurrentLifecyclePageInput,
  IcebergCatalog,
  LIFECYCLE_MAX_DELETE_BATCH_SIZE,
  LifecycleArmAttemptInput,
  LifecycleArmAttemptResult,
  LifecycleBucket,
  LifecycleBucketDispatch,
  LifecycleClaimIdentity,
  LifecycleClaimInput,
  LifecycleCompleteRunInput,
  LifecycleDispatchBucketsInput,
  LifecycleDispatchState,
  LifecycleEvaluationPage,
  LifecycleReleaseClaimInput,
  LifecycleState,
  Obj,
  ObjectListEntry,
  ObjectListingFilterMode,
  S3MultipartUpload,
  S3PartUpload,
  S3PartUploadSize,
} from '../schemas'
import {
  Database,
  DeleteMarkerOptions,
  FindBucketFilters,
  FindObjectFilters,
  ListBucketOptions,
  ObjectIdentity,
  ObjectLockKey,
  ObjectTargets,
  PermissionProbeDatabase,
  ScannerS3Key,
  SearchObjectOption,
  UpsertObjectOptions,
  VersioningStatusHint,
  WrittenObject,
} from './adapter'
import { SelectColumnPolicy, selectColumns } from './columns'
import { DBError, mapPgTransactionAbortedError, PgErrorContext } from './errors'
import {
  buildEvaluateNoncurrentLifecyclePageStatement,
  type LifecycleEvaluationResultRow,
  lifecycleRuleParameters,
  mapLifecycleEvaluationPage,
  timestampParameter,
} from './lifecycle'

const STORAGE_SAVEPOINT_PREFIX = 'storage_pg_query'

const { databaseEngine, databaseStatementTimeout, isMultitenant, databaseHealthcheckUnscoped } =
  getConfig()
// Scanner cache tables are unlogged scratch tables, not session temp tables.
// They must survive across pooled pg clients used by separate unscoped queries.
const S3_KEYS_SCRATCH_TABLE_SCHEMA = 'storage'
const S3_KEYS_SCRATCH_TABLE_PREFIX = '_s3_remote_keys_'
const S3_KEYS_SCRATCH_TABLE_MAX_AGE_MS = 24 * 60 * 60 * 1000
const S3_KEYS_SCRATCH_TABLE_PATTERN = `^${S3_KEYS_SCRATCH_TABLE_PREFIX}([0-9]{13})(?:_[A-Za-z0-9_]+)?$`
export const S3_KEYS_SCRATCH_TABLE_QUALIFIED_PATTERN = `^${S3_KEYS_SCRATCH_TABLE_SCHEMA}\\.${S3_KEYS_SCRATCH_TABLE_PATTERN.slice(1)}`
const S3_KEYS_SCRATCH_TABLE_QUALIFIED_REGEX = new RegExp(S3_KEYS_SCRATCH_TABLE_QUALIFIED_PATTERN)
// Keep direct search queries aligned with the cap enforced by storage.search.
const SEARCH_OBJECTS_MAX_LIMIT = 1500

function quoteS3KeysScratchTable(tableName: string): string {
  if (!S3_KEYS_SCRATCH_TABLE_QUALIFIED_REGEX.test(tableName)) {
    throw ERRORS.InvalidParameter('tmpTable')
  }

  return quoteQualifiedIdentifier(tableName)
}

export function escapeLike(str: string) {
  return str.replace(/\\/g, '\\\\').replace(/([%_])/g, '\\$1')
}

function buildCCollationUpperBound(prefix: string): string | undefined {
  const codePoints = Array.from(prefix)
  for (let i = codePoints.length - 1; i >= 0; i--) {
    const cp = codePoints[i].codePointAt(0)!
    if (cp < 0x10ffff) {
      const nextCp = cp === 0xd7ff ? 0xe000 : cp + 1
      return codePoints.slice(0, i).join('') + String.fromCodePoint(nextCp)
    }
  }
  return undefined
}

function buildRangeCondition(prefix: string, values: unknown[]): string {
  const lowerPlaceholder = values.push(prefix)
  const upperBound = buildCCollationUpperBound(prefix)
  if (upperBound === undefined) {
    return `name COLLATE "C" >= $${lowerPlaceholder}`
  }
  const upperPlaceholder = values.push(upperBound)
  return `(name COLLATE "C" >= $${lowerPlaceholder} AND name COLLATE "C" < $${upperPlaceholder})`
}

function buildPrefixCondition(prefix: string, values: unknown[]): string {
  if (prefix.endsWith('/')) {
    return buildRangeCondition(prefix, values)
  }

  const slashPrefix = `${prefix}/`
  const upperBound = buildCCollationUpperBound(slashPrefix)
  const exactPlaceholder = values.push(prefix)
  const slashPlaceholder = values.push(slashPrefix)
  if (upperBound === undefined) {
    return `(name COLLATE "C" >= $${exactPlaceholder} AND (name COLLATE "C" = $${exactPlaceholder} OR name COLLATE "C" >= $${slashPlaceholder}))`
  }
  const upperPlaceholder = values.push(upperBound)
  return `(name COLLATE "C" >= $${exactPlaceholder} AND name COLLATE "C" < $${upperPlaceholder} AND (name COLLATE "C" = $${exactPlaceholder} OR name COLLATE "C" >= $${slashPlaceholder}))`
}

function buildVersioningConditions(
  noncurrentVersions: ObjectListingFilterMode,
  deleteMarkers: ObjectListingFilterMode
): string[] {
  const conditions: string[] = []
  if (noncurrentVersions === 'exclude') {
    conditions.push('archived_at IS NULL')
  } else if (noncurrentVersions === 'only') {
    conditions.push('archived_at IS NOT NULL')
  }
  if (deleteMarkers === 'exclude') {
    conditions.push('NOT is_delete_marker')
  } else if (deleteMarkers === 'only') {
    conditions.push('is_delete_marker')
  }
  return conditions
}

/**
 * Role scope currently applied to a transaction through TenantConnection.setScope.
 * One holder is created with the transaction and shared, through the options,
 * by every StoragePgDB bound to it, so nested units and superuser queries only
 * switch scope when the transaction is scoped to another role instead of
 * re-applying and restoring it around every statement. A transaction supplied
 * from outside has no holder: its scope is unknown and treated conservatively.
 */
interface TransactionScope {
  applied?: TenantConnection
}

interface PgDatabaseOptions {
  tenantId: string
  reqId?: string
  sbReqId?: string
  latestMigration?: keyof typeof DBMigration
  databaseEngine?: DatabaseEngine
  host: string
  tnx?: DatabaseTransaction
  parentTnx?: DatabaseTransaction
  parentConnection?: TenantConnection
  /** Original request connection, retained across role changes. */
  callerConnection?: TenantConnection
  scope?: TransactionScope
  /** True inside a rolled-back `testPermission` probe transaction. */
  isPermissionProbe?: boolean
}

interface UnscopedQueryOptions {
  readonly timeoutMs?: number
}

const HEALTHCHECK_SQL = 'SELECT id from storage.buckets limit 1'
const HEALTHCHECK_QUERY_OPTIONS: UnscopedQueryOptions = Object.freeze({
  timeoutMs: databaseStatementTimeout,
})

function recordDbQueryDuration(queryName: string, startTime: number): void {
  dbQueryPerformance.record((performance.now() - startTime) / 1000, { name: queryName })
}
const LIFECYCLE_LOCK_TIMEOUT_MS = 5000
const LIFECYCLE_BUCKET_MATCH = `bucket.type = 'STANDARD'`
const LIFECYCLE_CLAIM_IDENTITY = `state.bucket_id = $1 AND state.claim_id = $2::uuid`
const LIFECYCLE_BUCKET_COLUMNS = [
  'id',
  'name',
  'type',
  'versioning_status',
  'lifecycle_configuration',
  'lifecycle_configuration_generation',
].join(',')

interface LifecycleStateRow extends QueryResultRow {
  bucket_id: string
  next_run_at: Date | string | null
  claim_id: string | null
  claim_until: Date | string | null
  continuation: unknown | null
  failure_count: number
}

async function executeQuery<T extends QueryResultRow = QueryResultRow>(
  db: DatabaseExecutor,
  statement: string | DatabaseStatement,
  signal?: AbortSignal
) {
  try {
    return await db.query<T>(statement, { signal })
  } catch (error) {
    throw mapPgError(error, typeof statement === 'string' ? statement : statement.text)
  }
}

function healthcheckProbe(db: DatabaseExecutor, signal?: AbortSignal) {
  return executeQuery(db, HEALTHCHECK_SQL, signal)
}

class TestPermissionRollbackError extends Error {
  constructor() {
    super('Rollback test permission transaction')
    this.name = 'TestPermissionRollbackError'
    Object.setPrototypeOf(this, TestPermissionRollbackError.prototype)
  }
}

const testPermissionRollbackError = new TestPermissionRollbackError()
testPermissionRollbackError.stack = undefined
Object.freeze(testPermissionRollbackError)

/**
 * Pg-backed storage metadata adapter.
 */
export class StoragePgDB implements Database {
  public readonly tenantHost: string
  public readonly tenantId: string
  public readonly reqId: string | undefined
  public readonly sbReqId: string | undefined
  public readonly role?: string
  public readonly latestMigration?: keyof typeof DBMigration
  private readonly objectColumnPolicy: SelectColumnPolicy | undefined
  private readonly multipartColumnPolicy: SelectColumnPolicy
  private readonly bucketColumnPolicy: SelectColumnPolicy | undefined
  private readonly supportsCustomMetadataColumns: boolean
  private readonly supportsMultipartMetadataColumn: boolean

  constructor(
    public readonly connection: TenantConnection,
    private readonly options: PgDatabaseOptions
  ) {
    this.tenantHost = options.host
    this.tenantId = options.tenantId
    this.reqId = options.reqId
    this.sbReqId = options.sbReqId
    this.role = connection.role
    this.latestMigration = options.latestMigration

    const migrationOrdinal = this.latestMigration ? DBMigration[this.latestMigration] : undefined
    this.supportsCustomMetadataColumns =
      !this.latestMigration ||
      (migrationOrdinal !== undefined && migrationOrdinal >= DBMigration['custom-metadata'])
    this.supportsMultipartMetadataColumn =
      !this.latestMigration ||
      (migrationOrdinal !== undefined &&
        migrationOrdinal >= DBMigration['s3-multipart-uploads-metadata'])
    this.objectColumnPolicy =
      migrationOrdinal === undefined
        ? this.latestMigration
          ? SelectColumnPolicy.objectWithoutUserMetadataOrVersioning
          : undefined
        : this.objectColumnPolicyForMigrations(
            migrationOrdinal >= DBMigration['custom-metadata'],
            migrationOrdinal >= DBMigration['object-versioning-core']
          )
    this.bucketColumnPolicy =
      migrationOrdinal === undefined
        ? undefined
        : migrationOrdinal < DBMigration['iceberg-catalog-flag-on-buckets']
          ? SelectColumnPolicy.bucketWithoutTypeOrVersioningStatus
          : migrationOrdinal < DBMigration['object-versioning-core']
            ? SelectColumnPolicy.bucketWithoutVersioningStatus
            : SelectColumnPolicy.none

    if (this.supportsCustomMetadataColumns) {
      this.multipartColumnPolicy = this.supportsMultipartMetadataColumn
        ? SelectColumnPolicy.none
        : SelectColumnPolicy.multipartWithoutMetadata
    } else {
      this.multipartColumnPolicy = this.supportsMultipartMetadataColumn
        ? SelectColumnPolicy.multipartWithoutUserMetadata
        : SelectColumnPolicy.multipartWithoutUserOrMultipartMetadata
    }
  }

  async withTransaction<T>(
    fn: (db: StoragePgDB) => Promise<T>,
    opts?: TransactionOptions
  ): Promise<T> {
    const parentTnx = this.options.tnx
    const tnx = parentTnx ?? (await this.connection.transaction(opts))
    const savepoint = parentTnx ? nextSavepointName(tnx, STORAGE_SAVEPOINT_PREFIX) : undefined
    const scope: TransactionScope = parentTnx ? (this.options.scope ?? {}) : {}
    const scopeAtEntry = parentTnx ? scope.applied : undefined
    let savepointEstablished = false
    let scopeToRestore: TenantConnection | undefined

    try {
      if (savepoint) {
        await createSavepoint(tnx, savepoint)
        savepointEstablished = true
      }

      // A nested unit only switches scope when the transaction is scoped to another
      // role (or to an unknown one). Queries issued through the child then run
      // without per-statement scope switching until the unit ends.
      if (!parentTnx || !scopeAtEntry || scopeAtEntry.role !== this.connection.role) {
        scopeToRestore = parentTnx ? this.scopeToRestoreAfterSwitch(scope) : undefined
        await this.applyScope(tnx, scope)
      }

      const storageWithTnx = new StoragePgDB(this.connection, {
        ...this.options,
        tnx,
        scope,
      })

      const result = await fn(storageWithTnx)

      if (savepoint) {
        if (scopeToRestore) {
          // Keep scope restoration inside the savepoint. If it fails, rolling back
          // the nested unit is preferable to leaking elevated scope into the parent transaction.
          await this.applyScope(tnx, scope, scopeToRestore)
        }

        await tnx.query(`RELEASE SAVEPOINT ${savepoint}`)
      } else {
        await tnx.commit()
      }

      return result
    } catch (e) {
      if (savepointEstablished && savepoint && !tnx.isCompleted()) {
        try {
          await rollbackSavepoint(tnx, savepoint)
          // Rolling back to the savepoint also reverts transaction-local settings.
          scope.applied = scopeAtEntry
        } catch (rollbackError) {
          scope.applied = undefined
          logSchema.warning(logger, '[StoragePgDB] Failed to rollback savepoint', {
            type: 'db',
            tenantId: this.tenantId,
            project: this.tenantId,
            reqId: this.reqId,
            sbReqId: this.sbReqId,
            error: rollbackError,
            metadata: JSON.stringify({ originalError: String(e), savepoint }),
          })
        }
      } else if (!savepoint) {
        try {
          await tnx.rollback()
        } catch (rollbackError) {
          logSchema.warning(logger, '[StoragePgDB] Failed to rollback transaction', {
            type: 'db',
            tenantId: this.tenantId,
            project: this.tenantId,
            reqId: this.reqId,
            sbReqId: this.sbReqId,
            error: rollbackError,
            metadata: JSON.stringify({ originalError: String(e) }),
          })
        }
      }

      throw mapPgError(e)
    }
  }

  tenant() {
    return {
      ref: this.tenantId,
      host: this.tenantHost,
    }
  }

  private objectColumnPolicyForMigrations(
    hasCustomMetadata: boolean,
    hasVersioning: boolean
  ): SelectColumnPolicy {
    if (hasCustomMetadata) {
      return hasVersioning ? SelectColumnPolicy.none : SelectColumnPolicy.objectWithoutVersioning
    }
    return hasVersioning
      ? SelectColumnPolicy.objectWithoutUserMetadata
      : SelectColumnPolicy.objectWithoutUserMetadataOrVersioning
  }

  private async getObjectColumnPolicy() {
    if (this.objectColumnPolicy !== undefined) {
      return this.objectColumnPolicy
    }

    const [hasCustomMetadata, hasVersioning] = await Promise.all([
      this.hasMigration('custom-metadata'),
      this.hasMigration('object-versioning-core'),
    ])
    return this.objectColumnPolicyForMigrations(hasCustomMetadata, hasVersioning)
  }

  async hasMigration(migration: keyof typeof DBMigration): Promise<boolean> {
    const reportedOrdinal = this.latestMigration ? DBMigration[this.latestMigration] : undefined
    if (reportedOrdinal !== undefined) {
      return reportedOrdinal >= DBMigration[migration]
    }

    return tenantHasMigrations(this.tenantId, migration)
  }

  private async applyScope(
    tnx: DatabaseTransaction,
    scope: TransactionScope,
    connection: TenantConnection = this.connection
  ): Promise<void> {
    await connection.setScope(tnx)
    scope.applied = connection
  }

  private hasDifferentScopeThanParent(): boolean {
    return Boolean(
      this.options.parentConnection?.role &&
        this.connection.role !== this.options.parentConnection.role
    )
  }

  /**
   * Whether a query on this database must switch the transaction scope first.
   * When the applied scope is unknown (transaction created outside StoragePgDB),
   * fall back to comparing roles with the parent connection, which is what an
   * external caller would have scoped it to.
   */
  private scopeSwitchNeeded(scope: TransactionScope | undefined): boolean {
    const applied = scope?.applied
    return applied ? applied.role !== this.connection.role : this.hasDifferentScopeThanParent()
  }

  private scopeToRestoreAfterSwitch(
    scope: TransactionScope | undefined
  ): TenantConnection | undefined {
    return (
      scope?.applied ??
      (this.hasDifferentScopeThanParent() ? this.options.parentConnection : undefined)
    )
  }

  asCaller() {
    const callerConnection = this.options.callerConnection ?? this.connection
    return new StoragePgDB(callerConnection, {
      ...this.options,
      callerConnection,
      parentConnection: this.connection,
      parentTnx: this.options.tnx,
    })
  }

  asSuperUser() {
    return new StoragePgDB(this.connection.asSuperUser(), {
      ...this.options,
      callerConnection: this.options.callerConnection ?? this.connection,
      tnx: this.options.tnx,
      parentConnection: this.options.parentConnection ?? this.connection,
      parentTnx: this.options.tnx,
    })
  }

  asUser(user: User) {
    if (this.options.tnx) {
      throw ERRORS.InternalError(undefined, 'asUser cannot be called inside an active transaction')
    }
    const userConnection = this.connection.asUser(user)
    return new StoragePgDB(userConnection, {
      ...this.options,
      callerConnection: userConnection,
      parentConnection: undefined,
      parentTnx: undefined,
    })
  }

  private get isPermissionProbe(): boolean {
    return this.options.isPermissionProbe === true
  }

  private async deleteReturningColumns(mayPromote: boolean): Promise<string> {
    if (!this.isPermissionProbe) {
      return '*'
    }
    return mayPromote && (await this.hasMigration('object-versioning-core'))
      ? 'name, version, archived_at'
      : 'name, version'
  }

  async testPermission<T>(
    fn: (db: PermissionProbeDatabase) => T | Promise<T>
  ): Promise<Awaited<T>> {
    let result: Awaited<T>
    try {
      await this.withTransaction(async (db) => {
        const probeDb = db.isPermissionProbe
          ? db
          : new StoragePgDB(db.connection, { ...db.options, isPermissionProbe: true })
        result = await fn(probeDb as unknown as PermissionProbeDatabase)
        throw testPermissionRollbackError
      })
    } catch (e) {
      if (e === testPermissionRollbackError) {
        return result!
      }
      throw e
    }

    return result!
  }

  deleteAnalyticsBucket(id: string, opts?: { soft: boolean }): Promise<IcebergCatalog> {
    return this.runQuery('DeleteAnalyticsBucket', async (db, signal) => {
      const result = opts?.soft
        ? await this.query<IcebergCatalog>(
            db,
            {
              text: `
                UPDATE storage.buckets_analytics
                SET deleted_at = now()
                WHERE id = $1
                  AND deleted_at IS NULL
                RETURNING *
              `,
              values: [id],
            },
            signal
          )
        : await this.query<IcebergCatalog>(
            db,
            {
              text: `
                DELETE FROM storage.buckets_analytics
                WHERE id = $1
                RETURNING *
              `,
              values: [id],
            },
            signal
          )

      const deleted = result.rows[0]
      if (!deleted) {
        throw ERRORS.NoSuchBucket(id)
      }

      return deleted
    })
  }

  listAnalyticsBuckets(
    columns: string,
    options: ListBucketOptions | undefined
  ): Promise<IcebergCatalog[]> {
    const selectedColumns = selectColumns(columns)

    return this.runQuery('ListIcebergBuckets', async (db, signal) => {
      const values: unknown[] = []
      const conditions = ['deleted_at IS NULL']

      if (options?.search !== undefined && options.search.length > 0) {
        values.push(`%${escapeLike(options.search)}%`)
        conditions.push(`name LIKE $${values.length}`)
      }

      const orderBy = options?.sortColumn
        ? `${quoteIdentifier(options.sortColumn)} ${normalizeSortOrder(options.sortOrder)}`
        : `"name" ASC`

      let pagination = ''
      if (options?.limit !== undefined) {
        values.push(options.limit)
        pagination += ` LIMIT $${values.length}`
      }
      if (options?.offset !== undefined) {
        values.push(options.offset)
        pagination += ` OFFSET $${values.length}`
      }

      const result = await this.query<IcebergCatalog>(
        db,
        {
          text: `
            SELECT ${selectedColumns}
            FROM storage.buckets_analytics
            WHERE ${conditions.join(' AND ')}
            ORDER BY ${orderBy}
            ${pagination}
          `,
          values,
        },
        signal
      )

      return result.rows
    })
  }

  findAnalyticsBucketByName(name: string): Promise<IcebergCatalog> {
    return this.runQuery('FindAnalyticsBucketByName', async (db, signal) => {
      const result = await this.query<IcebergCatalog>(
        db,
        {
          text: `
            SELECT *
            FROM storage.buckets_analytics
            WHERE name = $1
              AND deleted_at IS NULL
            LIMIT 1
          `,
          values: [name],
        },
        signal
      )

      const bucket = result.rows[0]
      if (!bucket) {
        throw ERRORS.NoSuchBucket(name)
      }

      return bucket
    })
  }

  createAnalyticsBucket(data: Pick<Bucket, 'name'>): Promise<IcebergCatalog> {
    return this.runQuery('CreateAnalyticsBucket', async (db, signal) => {
      const result = await this.query<IcebergCatalog>(
        db,
        {
          text: `
            INSERT INTO storage.buckets_analytics (name)
            VALUES ($1)
            ON CONFLICT (name) WHERE deleted_at IS NULL DO NOTHING
            RETURNING *
          `,
          values: [data.name],
        },
        signal
      )

      const bucket = result.rows[0]
      if (!bucket) {
        throw ERRORS.ResourceAlreadyExists()
      }

      return bucket
    })
  }

  async createBucket(
    data: Pick<
      Bucket,
      | 'id'
      | 'name'
      | 'public'
      | 'owner'
      | 'file_size_limit'
      | 'allowed_mime_types'
      | 'type'
      | 'versioning_status'
    >
  ) {
    const bucketData: Bucket = {
      id: data.id,
      name: data.name,
      owner: isUuid(data.owner || '') ? data.owner : undefined,
      owner_id: data.owner,
      public: data.public,
      allowed_mime_types: data.allowed_mime_types,
      file_size_limit: data.file_size_limit,
    }

    if (await this.hasMigration('iceberg-catalog-flag-on-buckets')) {
      bucketData.type = 'STANDARD'
    }

    if (await this.hasMigration('object-versioning-core')) {
      if (data.versioning_status === 'SUSPENDED') {
        throw ERRORS.InvalidParameter('versioning_status', {
          message: 'Cannot suspend versioning on a bucket that has never had it enabled',
        })
      }
      bucketData.versioning_status = data.versioning_status ?? 'DISABLED'
    }

    try {
      const result = await this.runQuery('CreateBucket', async (db, signal) => {
        const insert = buildInsert(bucketData as Record<string, unknown>)

        return this.query(
          db,
          {
            text: `
              INSERT INTO storage.buckets (${insert.columns})
              VALUES (${insert.placeholders})
            `,
            values: insert.values,
          },
          signal
        )
      })

      if (!result.rowCount) {
        throw ERRORS.NoSuchBucket(data.id)
      }

      return bucketData
    } catch (e) {
      if (isStorageError(ErrorCode.ResourceAlreadyExists, e)) {
        throw ERRORS.BucketAlreadyExists(data.id, e)
      }
      throw e
    }
  }

  private async getBucketColumnPolicy(): Promise<SelectColumnPolicy> {
    if (this.bucketColumnPolicy !== undefined) {
      return this.bucketColumnPolicy
    }

    const hasBucketType = await this.hasMigration('iceberg-catalog-flag-on-buckets')
    const hasVersioningStatus = await this.hasMigration('object-versioning-core')
    return !hasBucketType
      ? SelectColumnPolicy.bucketWithoutTypeOrVersioningStatus
      : !hasVersioningStatus
        ? SelectColumnPolicy.bucketWithoutVersioningStatus
        : SelectColumnPolicy.none
  }

  async findBucketById(bucketId: string, columns = 'id', filters?: FindBucketFilters) {
    const selectedColumns = selectColumns(columns, await this.getBucketColumnPolicy())

    const result = await this.runQuery('FindBucketById', async (db, signal) => {
      const conditions = ['id = $1']
      const values: unknown[] = [bucketId]

      if (typeof filters?.isPublic !== 'undefined') {
        values.push(filters.isPublic)
        conditions.push(`public = $${values.length}`)
      }

      const result = await this.query<Bucket>(
        db,
        {
          text: `
            SELECT ${selectedColumns}
            FROM storage.buckets
            WHERE ${conditions.join(' AND ')}
            LIMIT 1
            ${lockClause(filters)}
          `,
          values,
        },
        signal
      )

      return result.rows[0]
    })

    if (!result && !filters?.dontErrorOnEmpty) {
      throw ERRORS.NoSuchBucket(bucketId)
    }

    return result
  }

  /**
   * Finds several buckets in one statement, returned in ascending id order.
   * A locking read (forShare/forUpdate) therefore locks the rows in that same
   * order, so callers locking overlapping bucket sets cannot deadlock each other.
   */
  async findBucketsById(bucketIds: string[], columns = 'id', filters?: FindBucketFilters) {
    const uniqueIds = [...new Set(bucketIds)]
    if (uniqueIds.length === 0) {
      return []
    }

    const selectedColumns = selectColumns(columns, await this.getBucketColumnPolicy())

    const buckets = await this.runQuery('FindBucketsById', async (db, signal) => {
      const conditions = ['id = ANY($1::text[])']
      const values: unknown[] = [uniqueIds]

      if (typeof filters?.isPublic !== 'undefined') {
        values.push(filters.isPublic)
        conditions.push(`public = $${values.length}`)
      }

      const result = await this.query<Bucket>(
        db,
        {
          text: `
            SELECT ${selectedColumns}
            FROM storage.buckets
            WHERE ${conditions.join(' AND ')}
            ORDER BY id
            ${lockClause(filters)}
          `,
          values,
        },
        signal
      )

      return result.rows
    })

    if (!filters?.dontErrorOnEmpty && buckets.length < uniqueIds.length) {
      const found = new Set(buckets.map((bucket) => bucket.id))
      throw ERRORS.NoSuchBucket(uniqueIds.find((id) => !found.has(id)) ?? uniqueIds.join(','))
    }

    return buckets
  }

  async findLifecycleBucket(bucketId: string): Promise<LifecycleBucket> {
    await assertLifecycleSchemaReady(this, bucketId)

    const bucket = await this.findBucketById(bucketId, LIFECYCLE_BUCKET_COLUMNS)
    assertStandardLifecycleBucket(bucket)

    return bucket as LifecycleBucket
  }

  async putLifecycleConfiguration(
    bucketId: string,
    configuration: BucketLifecycleConfiguration
  ): Promise<LifecycleBucket> {
    return this.mutateLifecycleConfiguration({
      bucketId,
      queryName: 'PutLifecycleConfiguration',
      unchanged: (locked) =>
        lifecycleConfigurationsEqual(locked.lifecycle_configuration, configuration),
      write: (unchanged) => ({
        text: `
                  UPDATE storage.buckets
                  SET lifecycle_configuration = $2::jsonb,
                      lifecycle_configuration_generation = $3::uuid
                  WHERE id = $1
                  RETURNING ${selectColumns(LIFECYCLE_BUCKET_COLUMNS)}
                `,
        values: [
          bucketId,
          JSON.stringify(unchanged ? unchanged.lifecycle_configuration : configuration),
          unchanged ? unchanged.lifecycle_configuration_generation : randomUUID(),
        ],
      }),
    })
  }

  async deleteLifecycleConfiguration(bucketId: string): Promise<LifecycleBucket> {
    return this.mutateLifecycleConfiguration({
      bucketId,
      queryName: 'DeleteLifecycleConfiguration',
      unchanged: (locked) => locked.lifecycle_configuration === null,
      write: () => ({
        text: `
                  UPDATE storage.buckets
                  SET lifecycle_configuration = NULL,
                      lifecycle_configuration_generation = NULL
                  WHERE id = $1
                  RETURNING ${selectColumns(LIFECYCLE_BUCKET_COLUMNS)}
                `,
        values: [bucketId],
      }),
    })
  }

  async countObjectsInBucket(bucketId: string, limit?: number, prefix?: string): Promise<number> {
    if (limit !== undefined) {
      const result = await this.runQuery('CountObjectsInBucketWithLimit', async (db, signal) => {
        const values: unknown[] = [bucketId]
        const prefixCondition = prefix ? ` AND ${buildPrefixCondition(prefix, values)}` : ''
        const limitPlaceholder = values.push(limit)
        return this.query<{ count: number }>(
          db,
          {
            text: `
              SELECT COUNT(*)::int AS count
              FROM (
                SELECT 1
                FROM storage.objects
                WHERE bucket_id = $1${prefixCondition}
                LIMIT $${limitPlaceholder}
              ) AS limited
            `,
            values,
          },
          signal
        )
      })

      return result.rows[0]?.count || 0
    }

    const result = await this.runQuery('CountObjectsInBucket', async (db, signal) => {
      const values: unknown[] = [bucketId]
      const prefixCondition = prefix ? ` AND ${buildPrefixCondition(prefix, values)}` : ''
      return this.query<{ count: number }>(
        db,
        {
          text: `
            SELECT COUNT(*)::int AS count
            FROM storage.objects
            WHERE bucket_id = $1${prefixCondition}
          `,
          values,
        },
        signal
      )
    })

    return result.rows[0]?.count || 0
  }

  async listObjects(
    bucketId: string,
    columns = 'id',
    limit = 10,
    before?: Date,
    nextToken?: string,
    nextTokenVersion?: string | null,
    filters?: {
      noncurrentVersions?: ObjectListingFilterMode
      deleteMarkers?: ObjectListingFilterMode
      prefix?: string
    }
  ) {
    const selectedColumns = selectColumns(columns)
    const hasVersioning =
      filters?.noncurrentVersions || filters?.deleteMarkers
        ? await this.hasMigration('object-versioning-core')
        : false

    const result = await this.runQuery('ListObjects', async (db, signal) => {
      const conditions = ['bucket_id = $1']
      const values: unknown[] = [bucketId]

      if (hasVersioning && filters) {
        conditions.push(
          ...buildVersioningConditions(
            filters.noncurrentVersions ?? 'include',
            filters.deleteMarkers ?? 'include'
          )
        )
      }

      if (filters?.prefix) {
        conditions.push(buildPrefixCondition(filters.prefix, values))
      }

      if (before) {
        values.push(before.toISOString())
        conditions.push(`created_at < $${values.length}`)
      }

      if (nextToken) {
        values.push(nextToken)
        const namePlaceholder = values.length

        if (nextTokenVersion === null) {
          conditions.push(`name COLLATE "C" > $${namePlaceholder}`)
        } else if (nextTokenVersion !== undefined) {
          values.push(nextTokenVersion)
          conditions.push(`name COLLATE "C" >= $${namePlaceholder}`)
          conditions.push(
            `((name COLLATE "C", version) > ($${namePlaceholder}, $${values.length}) OR (name COLLATE "C" = $${namePlaceholder} AND version IS NULL))`
          )
        } else {
          conditions.push(`name COLLATE "C" > $${namePlaceholder}`)
        }
      }

      values.push(limit)

      return this.query<Obj>(
        db,
        {
          text: `
            SELECT ${selectedColumns}
            FROM storage.objects
            WHERE ${conditions.join(' AND ')}
            ORDER BY name COLLATE "C", version
            LIMIT $${values.length}
          `,
          values,
        },
        signal
      )
    })

    return result.rows
  }

  async listObjectNamesByPrefixes(
    bucketId: string,
    prefixes: string[],
    limit?: number
  ): Promise<string[]> {
    const normalized = [...new Set(prefixes.filter((p) => p.length > 0))]
    if (normalized.length === 0) {
      return []
    }

    const hasVersioning = await this.hasMigration('object-versioning-core')

    const result = await this.runQuery('ListObjectNamesByPrefixes', async (db, signal) => {
      const values: unknown[] = [bucketId]
      const versioningConditions = hasVersioning
        ? ['archived_at IS NULL', 'NOT is_delete_marker']
        : []

      if (normalized.length === 1) {
        const prefixClause = buildPrefixCondition(normalized[0], values)
        const conditions = ['bucket_id = $1', prefixClause, ...versioningConditions]
        const limitClause = limit !== undefined ? `LIMIT $${values.push(limit)}` : ''

        return this.query<{ name: string }>(
          db,
          {
            text: `
              SELECT name
              FROM storage.objects
              WHERE ${conditions.join(' AND ')}
              ORDER BY name COLLATE "C"
              ${limitClause}
            `,
            values,
          },
          signal
        )
      }

      const limitPlaceholder = limit !== undefined ? `$${values.push(limit)}` : undefined
      const armLimitClause = limitPlaceholder !== undefined ? `LIMIT ${limitPlaceholder}` : ''
      const unionArms = normalized.map((prefix) => {
        const prefixClause = buildPrefixCondition(prefix, values)
        const conditions = ['bucket_id = $1', prefixClause, ...versioningConditions]
        return `(
          SELECT name
          FROM storage.objects
          WHERE ${conditions.join(' AND ')}
          ORDER BY name COLLATE "C"
          ${armLimitClause}
        )`
      })

      return this.query<{ name: string }>(
        db,
        {
          text: `
            SELECT name
            FROM (
              ${unionArms.join('\nUNION\n')}
            ) AS matched
            ORDER BY name COLLATE "C"
            ${armLimitClause}
          `,
          values,
        },
        signal
      )
    })

    return result.rows.map((row) => row.name)
  }

  async listObjectsV2(
    bucketId: string,
    options?: {
      prefix?: string
      delimiter?: string
      nextToken?: string
      maxKeys?: number
      startAfter?: string
      s3Compatible?: boolean
      sortBy?: {
        order?: string
        column?: string
        after?: string
        afterVersion?: string
        afterArchivedAt?: string
      }
      noncurrentVersions?: ObjectListingFilterMode
      deleteMarkers?: ObjectListingFilterMode
      exactMatch?: boolean
    }
  ) {
    let useNewSearchVersion2 = true
    let hasSortSupport = false

    if (options?.delimiter) {
      if (isMultitenant) {
        useNewSearchVersion2 = await this.hasMigration('search-v2')
      }

      if (useNewSearchVersion2 && options.delimiter === '/') {
        hasSortSupport =
          (await this.hasMigration('add-search-v2-sort-support')) ||
          (await this.hasMigration('search-v2-optimised'))
      }
    }

    const hasVersioningStatus = await this.hasMigration('list-objects-with-versions')
    const noncurrentVersions = hasVersioningStatus
      ? (options?.noncurrentVersions ?? 'exclude')
      : 'exclude'
    const deleteMarkers = hasVersioningStatus ? (options?.deleteMarkers ?? 'exclude') : 'exclude'
    const multiRow = noncurrentVersions === 'only' || noncurrentVersions === 'include'

    return this.runQuery('ListObjectsV2', async (db, signal) => {
      if (!options?.delimiter || options?.exactMatch) {
        const values: unknown[] = [bucketId, options?.maxKeys || 100]
        const conditions = ['bucket_id = $1']

        if (hasVersioningStatus) {
          conditions.push(...buildVersioningConditions(noncurrentVersions, deleteMarkers))
        }

        const allowedSortColumns = new Set(['updated_at', 'created_at'])
        const allowedSortOrders = new Set(['asc', 'desc'])
        const sortColumn =
          options?.sortBy?.column && allowedSortColumns.has(options.sortBy.column)
            ? options.sortBy.column
            : undefined
        const sortColumnExpression = sortColumn
          ? `COALESCE(date_trunc('milliseconds', ${quoteIdentifier(sortColumn)}), 'epoch'::timestamptz)`
          : undefined
        const sortOrder =
          options?.sortBy?.order && allowedSortOrders.has(options.sortBy.order)
            ? options.sortBy.order
            : 'asc'
        const pageOperator = sortOrder === 'asc' ? '>' : '<'

        if (options?.exactMatch) {
          values.push(options.nextToken ?? options.prefix ?? '')
          conditions.push(`name COLLATE "C" = $${values.length}`)
        } else if (options?.prefix) {
          values.push(`${escapeLike(options.prefix)}%`)
          conditions.push(`name COLLATE "C" LIKE $${values.length}`)
        }

        if (options?.startAfter && !options?.nextToken) {
          values.push(options.startAfter)
          conditions.push(`name COLLATE "C" ${pageOperator} $${values.length}`)
        }

        if (options?.nextToken) {
          if (sortColumn) {
            values.push(options.sortBy?.after ?? null, options.nextToken)
            const tsPlaceholder = values.length - 1
            const namePlaceholder = values.length
            let storedVersionClause = "''"
            let cursorVersionClause = "''"
            if (multiRow) {
              storedVersionClause = "COALESCE(version, '')"
              values.push(options.sortBy?.afterVersion || '')
              cursorVersionClause = `$${values.length}`
            }
            conditions.push(
              `ROW(${sortColumnExpression}, name COLLATE "C", ${storedVersionClause}) ${pageOperator} ROW(date_trunc('milliseconds', COALESCE(NULLIF($${tsPlaceholder}, '')::timestamptz, 'epoch'::timestamptz)), $${namePlaceholder}, ${cursorVersionClause})`
            )
          } else if (multiRow) {
            values.push(
              options.nextToken,
              options.sortBy?.afterArchivedAt || '',
              options.sortBy?.afterVersion || ''
            )
            const namePlaceholder = values.length - 2
            const tsPlaceholder = values.length - 1
            const versionPlaceholder = values.length
            const archivedAt =
              "COALESCE(date_trunc('milliseconds', archived_at), 'infinity'::timestamptz)"
            conditions.push(
              `name COLLATE "C" ${pageOperator === '>' ? '>=' : '<='} $${namePlaceholder}`
            )
            conditions.push(
              `(name COLLATE "C" ${pageOperator} $${namePlaceholder} OR (name COLLATE "C" = $${namePlaceholder} AND (NULLIF($${tsPlaceholder}, '') IS NULL OR ${archivedAt} < NULLIF($${tsPlaceholder}, '')::timestamptz OR (${archivedAt} = NULLIF($${tsPlaceholder}, '')::timestamptz AND COALESCE(version, '') > $${versionPlaceholder}))))`
            )
          } else {
            values.push(options.nextToken)
            conditions.push(`name COLLATE "C" ${pageOperator} $${values.length}`)
          }
        }

        const result = await this.query<ObjectListEntry>(
          db,
          {
            text: `
              SELECT id, name, metadata, updated_at, created_at, last_accessed_at
                ${hasVersioningStatus ? ', version, archived_at, is_delete_marker, is_versioned' : ''}
              FROM storage.objects
              WHERE ${conditions.join(' AND ')}
              ORDER BY ${sortColumnExpression ? `${sortColumnExpression} ${sortOrder}, ` : ''}
                name COLLATE "C" ${sortOrder}${!sortColumn && multiRow ? ", COALESCE(date_trunc('milliseconds', archived_at), 'infinity'::timestamptz) DESC, COALESCE(version, '') ASC" : ''}${sortColumn && multiRow ? `, COALESCE(version, '') ${sortOrder}` : ''}
              LIMIT $2
            `,
            values,
          },
          signal
        )

        return result.rows
      }

      // Only the versioned functions expect a folder position to include its delimiter.
      // list_objects_with_delimiter advances folder cursors with chr(ascii(last_char) + 1),
      // which throws in Postgres for U+D7FF (surrogate) and U+10FFFF (above max scalar).
      const prefix = options.prefix || ''
      let startAfter = options.startAfter || ''
      if (
        options.s3Compatible &&
        hasVersioningStatus &&
        options.nextToken === undefined &&
        startAfter.startsWith(prefix) &&
        !options.delimiter.endsWith('\uD7FF') &&
        !options.delimiter.endsWith('\u{10FFFF}')
      ) {
        const delimiterIndex = startAfter.indexOf(options.delimiter, prefix.length)
        if (delimiterIndex >= 0) {
          startAfter = startAfter.slice(0, delimiterIndex + options.delimiter.length)
        }
      }

      if (useNewSearchVersion2 && options?.delimiter === '/') {
        const sortParams: (string | null)[] = []

        // Versioning parameters occupy positions after the sort parameters in
        // search_v2's signature, so include the sort defaults even if a
        // non-linear migration state reports versioning without sort support.
        if (hasSortSupport || hasVersioningStatus) {
          sortParams.push(
            options?.sortBy?.order || 'asc',
            options?.sortBy?.column || 'name',
            options?.sortBy?.after || null
          )
        }

        const versioningParams: (string | boolean | null)[] = []
        if (hasVersioningStatus) {
          versioningParams.push(
            noncurrentVersions,
            deleteMarkers,
            options?.sortBy?.afterArchivedAt || null,
            options?.sortBy?.afterVersion || '',
            options?.nextToken !== undefined
          )
        }

        const levels = !options?.prefix ? 1 : options.prefix.split('/').length
        const searchParams = [
          prefix,
          bucketId,
          options?.maxKeys || 1000,
          levels,
          startAfter,
          ...sortParams,
          ...versioningParams,
        ]
        const paramPlaceholders = searchParams.map((_, index) => `$${index + 1}`).join(',')

        const result = await this.query<ObjectListEntry>(
          db,
          {
            text: `select * from storage.search_v2(${paramPlaceholders})`,
            values: searchParams,
          },
          signal
        )

        return result.rows
      }

      const listParamPlaceholders = hasVersioningStatus
        ? '$1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11'
        : '$1,$2,$3,$4,$5,$6'
      const listValues: unknown[] = [
        bucketId,
        options?.prefix,
        options?.delimiter,
        options?.maxKeys,
        startAfter,
        options?.nextToken || '',
      ]
      if (hasVersioningStatus) {
        listValues.push(
          options?.sortBy?.order || 'asc',
          noncurrentVersions,
          deleteMarkers,
          options?.sortBy?.afterArchivedAt || null,
          options?.sortBy?.afterVersion || ''
        )
      }

      const result = await this.query<ObjectListEntry>(
        db,
        {
          text: `select * from storage.list_objects_with_delimiter(${listParamPlaceholders})`,
          values: listValues,
        },
        signal
      )

      return result.rows
    })
  }

  async deleteBucket(bucketId: string | string[]) {
    const result = await this.runQuery('DeleteBucket', async (db, signal) => {
      return this.query(
        db,
        {
          text: `
            DELETE FROM storage.buckets
            WHERE id = ANY($1::text[])
          `,
          values: [Array.isArray(bucketId) ? bucketId : [bucketId]],
        },
        signal
      )
    })

    return result.rowCount || 0
  }

  async listBuckets(columns = 'id', options?: ListBucketOptions) {
    if (
      options?.startAfter !== undefined &&
      (options.sortColumn !== 'name' || normalizeSortOrder(options.sortOrder) !== 'ASC')
    ) {
      throw ERRORS.InvalidParameter('startAfter', {
        message: 'startAfter requires sorting by name in ascending order',
      })
    }

    const selectedColumns = selectColumns(columns, SelectColumnPolicy.syntheticBucket)

    return this.runQuery('ListBuckets', async (db, signal) => {
      const conditions: string[] = []
      const values: unknown[] = []

      if (options?.search !== undefined && options.search.length > 0) {
        values.push(`%${escapeLike(options.search)}%`)
        conditions.push(`name ILIKE $${values.length}`)
      }

      if (options?.prefix) {
        values.push(`${escapeLike(options.prefix)}%`)
        conditions.push(`name COLLATE "C" LIKE $${values.length}`)
      }

      if (options?.startAfter) {
        // Same collation as ORDER BY name, so pages neither skip nor repeat a bucket
        values.push(options.startAfter)
        conditions.push(`name > $${values.length}`)
      }

      const orderBy = options?.sortColumn
        ? ` ORDER BY ${quoteIdentifier(options.sortColumn)} ${normalizeSortOrder(
            options.sortOrder
          )}`
        : ''

      let pagination = ''
      if (options?.limit !== undefined) {
        values.push(options.limit)
        pagination += ` LIMIT $${values.length}`
      }
      if (options?.offset !== undefined) {
        values.push(options.offset)
        pagination += ` OFFSET $${values.length}`
      }

      const result = await this.query<Bucket>(
        db,
        {
          text: `
            SELECT ${selectedColumns}
            FROM storage.buckets
            ${conditions.length ? `WHERE ${conditions.join(' AND ')}` : ''}
            ${orderBy}
            ${pagination}
          `,
          values,
        },
        signal
      )

      return result.rows
    })
  }

  async listMultipartUploads(
    bucketId: string,
    options?: {
      prefix?: string
      deltimeter?: string
      nextUploadToken?: string
      nextUploadKeyToken?: string
      maxKeys?: number
    }
  ) {
    const hasRawPrefixParam = options?.deltimeter
      ? await this.hasMigration('list-objects-with-versions')
      : false

    return this.runQuery('ListMultipartsUploads', async (db, signal) => {
      if (!options?.deltimeter) {
        const conditions = ['bucket_id = $1']
        const values: unknown[] = [bucketId]

        if (options?.prefix) {
          values.push(`${escapeLike(options.prefix)}%`)
          conditions.push(`key COLLATE "C" LIKE $${values.length}`)
        }

        if (options?.nextUploadKeyToken) {
          values.push(options.nextUploadKeyToken)
          const keyMarkerIndex = values.length

          if (options.nextUploadToken) {
            // Upload IDs do not follow creation order. A missing marker repeats
            // the remaining same-key uploads instead of skipping them.
            values.push(options.nextUploadToken)
            conditions.push(
              `(key COLLATE "C" > $${keyMarkerIndex} OR (key COLLATE "C" = $${keyMarkerIndex} AND COALESCE((created_at, id COLLATE "C") > (
                SELECT marker.created_at, marker.id COLLATE "C"
                FROM storage.s3_multipart_uploads AS marker
                WHERE marker.bucket_id = $1
                  AND marker.key COLLATE "C" = $${keyMarkerIndex}
                  AND marker.id = $${values.length}
              ), TRUE)))`
            )
          } else {
            conditions.push(`key COLLATE "C" > $${keyMarkerIndex}`)
          }
        }

        values.push(options?.maxKeys || 100)

        const result = await this.query<S3MultipartUpload>(
          db,
          {
            text: `
              SELECT id, key, created_at
              FROM storage.s3_multipart_uploads
              WHERE ${conditions.join(' AND ')}
              ORDER BY key COLLATE "C", created_at, id COLLATE "C"
              LIMIT $${values.length}
            `,
            values,
          },
          signal
        )

        return result.rows
      }

      const result = await this.query<S3MultipartUpload>(
        db,
        {
          text: `select * from storage.list_multipart_uploads_with_delimiter($1,$2,$3,$4,$5,$6${hasRawPrefixParam ? ',$7' : ''})`,
          values: [
            bucketId,
            options?.prefix ? escapeLike(options.prefix) : options?.prefix,
            options?.deltimeter,
            options?.maxKeys,
            options?.nextUploadKeyToken || '',
            options.nextUploadToken || '',
            ...(hasRawPrefixParam ? [options?.prefix ?? ''] : []),
          ],
        },
        signal
      )

      return result.rows
    })
  }

  async updateBucket(
    bucketId: string,
    fields: Pick<Bucket, 'public' | 'file_size_limit' | 'allowed_mime_types' | 'versioning_status'>
  ) {
    const entries = Object.entries(fields).filter(([, value]) => value !== undefined)

    if (entries.length === 0) {
      return
    }

    if (
      fields.versioning_status === undefined ||
      !(await this.hasMigration('object-versioning-core'))
    ) {
      return this.updateBucketFields(bucketId, entries)
    }

    return this.withTransaction(async (db) => {
      const currentBucket = await db.findBucketById(bucketId, 'versioning_status', {
        forUpdate: true,
      })
      const previousStatus = currentBucket.versioning_status ?? 'DISABLED'
      const nextStatus = fields.versioning_status

      if (
        nextStatus !== previousStatus &&
        (nextStatus === 'DISABLED' || (previousStatus === 'DISABLED' && nextStatus === 'SUSPENDED'))
      ) {
        throw ERRORS.InvalidParameter('versioning_status', {
          message: `Cannot transition bucket versioning status from ${previousStatus} to ${nextStatus}`,
        })
      }

      return db.updateBucketFields(bucketId, entries)
    })
  }

  private async updateBucketFields(bucketId: string, entries: [string, unknown][]) {
    const result = await this.runQuery('UpdateBucket', async (db, signal) => {
      const values = entries.map(([, value]) => value)
      const setClause = entries
        .map(([column], index) => `${quoteIdentifier(column)} = $${index + 1}`)
        .join(', ')
      const idParam = `$${entries.length + 1}`

      return this.query<Pick<Bucket, 'public'>>(
        db,
        {
          text: `
            WITH previous_bucket AS (
              SELECT public FROM storage.buckets WHERE id = ${idParam}
            )
            UPDATE storage.buckets
            SET ${setClause}
            WHERE id = ${idParam}
            RETURNING (SELECT public FROM previous_bucket) AS public
          `,
          values: [...values, bucketId],
        },
        signal
      )
    })

    if (result.rowCount === 0) {
      throw ERRORS.NoSuchBucket(bucketId)
    }

    return { previous: { public: result.rows[0].public } }
  }

  /**
   * Reads the bucket's versioning_status and runs fn against a transaction
   * that holds a shared lock on the bucket row for the duration. Concurrent
   * object writes can share this lock, while a versioning-status update must
   * wait until every write using the old status has completed.
   */
  private async withLockedVersioningStatus<T>(
    bucketId: string,
    fn: (db: StoragePgDB, versioningStatus: BucketVersioningStatus) => Promise<T>,
    knownStatus?: BucketVersioningStatus
  ): Promise<T> {
    if (knownStatus !== undefined) {
      // The caller read the status under the bucket's shared lock earlier in
      // this transaction, so the row is already held until it ends.
      return fn(this, knownStatus)
    }

    if (!(await this.hasMigration('object-versioning-core'))) {
      return fn(this, 'DISABLED')
    }

    return this.withTransaction(async (db) => {
      const statusDb = db.asSuperUser()
      const bucket = await statusDb.findBucketById(bucketId, 'versioning_status', {
        forShare: true,
      })

      return fn(db, bucket.versioning_status ?? 'DISABLED')
    })
  }

  /**
   * Writes the new current row for a key, using the strategy appropriate for
   * the bucket's versioning status. Shared by real uploads (upsertObject) and
   * "delete without a versionId" (which just writes a delete-marker as the
   * new current row instead of physically deleting anything).
   */
  private async writeCurrentVersion(
    operationName: string,
    bucketId: string,
    name: string,
    versioningStatus: BucketVersioningStatus,
    row: {
      owner?: string
      metadata?: Record<string, unknown> | null
      user_metadata?: Record<string, unknown> | null
      version: string
      is_delete_marker: boolean
    },
    probe = false
  ): Promise<WrittenObject> {
    const hasVersioning = await this.hasMigration('object-versioning-core')
    const objectData = this.normalizeRecordColumns({
      name,
      bucket_id: bucketId,
      owner: isUuid(row.owner || '') ? row.owner : undefined,
      owner_id: row.owner,
      metadata: row.metadata,
      user_metadata: row.user_metadata,
      version: row.version,
      ...(hasVersioning
        ? {
            is_delete_marker: row.is_delete_marker,
            // A probe row is versioned so it can only conflict with the
            // current-version arbiter, never with the null-version index.
            is_versioned: probe || versioningStatus === 'ENABLED',
          }
        : {}),
    })
    const insert = buildInsert(objectData)
    const updateRecord = objectData as Record<string, unknown>
    const updateClauses = Object.keys(updateRecord)
      .filter(
        (column) =>
          updateRecord[column] !== undefined && column !== 'name' && column !== 'bucket_id'
      )
      .map((column) => `${quoteIdentifier(column)} = EXCLUDED.${quoteIdentifier(column)}`)

    // A probe's DO UPDATE must leave the versioning flags of the current row
    // alone: flipping is_versioned on it would collide with the key's
    // null-version row on idx_objects_null_version.
    const probeUpdateClauses = updateClauses.filter(
      (clause) => !clause.startsWith('"is_versioned"') && !clause.startsWith('"is_delete_marker"')
    )

    let conflictClause = ''
    if (versioningStatus === 'SUSPENDED') {
      conflictClause = `
        ON CONFLICT (bucket_id, name COLLATE "C") WHERE NOT is_versioned
        DO UPDATE SET ${[...updateClauses, 'archived_at = NULL'].join(', ')}
      `
    } else if (versioningStatus === 'DISABLED') {
      const conflictTarget = (await this.hasMigration('objects-current-version-index'))
        ? 'ON CONFLICT (bucket_id, name COLLATE "C") WHERE archived_at IS NULL'
        : 'ON CONFLICT (name, bucket_id)'
      conflictClause = `${conflictTarget} DO UPDATE SET ${(probe ? probeUpdateClauses : updateClauses).join(', ')}`
    }

    const trimReturning = this.isPermissionProbe
    const readReplaced = !trimReturning && versioningStatus !== 'ENABLED'
    const returningClause = trimReturning
      ? 'bucket_id, name, version'
      : readReplaced
        ? `*, ${replacedRowColumns(hasVersioning)}`
        : '*'

    const result = await this.runQuery(operationName, async (db, signal) => {
      if (versioningStatus !== 'DISABLED') {
        await this.archiveCurrentVersions(db, bucketId, [name], versioningStatus, signal)
      }

      const written = await this.query<ReplacedRowColumns>(
        db,
        {
          text: `
            INSERT INTO storage.objects (${insert.columns})
            VALUES (${insert.placeholders})
            ${conflictClause}
            RETURNING ${returningClause}
          `,
          values: insert.values,
        },
        signal
      )
      assertObjectWriteCount(written.rows.length, 1)
      // A trigger that rewrites the key or version stores the row away from the bytes it describes
      assertStoredIdentity(written.rows[0], { bucket_id: bucketId, name, version: row.version })

      return written
    })

    return readReplaced ? withReplacedRow(result.rows[0]) : (result.rows[0] as Obj)
  }

  private async archiveCurrentVersions(
    db: DatabaseExecutor,
    bucketId: string,
    names: string[],
    versioningStatus: 'ENABLED' | 'SUSPENDED',
    signal?: AbortSignal
  ) {
    // archived_at orders a key's versions (listings, promotion), so it
    // must follow the order in which writers held the key lock. now() is
    // the transaction start, which precedes the lock and can be older
    // than a write that already committed; clock_timestamp() is the
    // moment this statement runs, after the lock was taken.
    const current = `
      bucket_id = $1
        AND name COLLATE "C" = ANY($2::text[])
        AND archived_at IS NULL
        ${versioningStatus === 'SUSPENDED' ? 'AND is_versioned' : ''}
    `
    const result = await this.query<{ expected: number; actual: number }>(
      db,
      {
        text: `
          WITH archived AS (
            UPDATE storage.objects SET archived_at = clock_timestamp()
            WHERE ${current}
            RETURNING 1
          )
          SELECT
            (SELECT count(*) FROM storage.objects WHERE ${current})::int AS expected,
            (SELECT count(*) FROM archived)::int AS actual
        `,
        values: [bucketId, names],
      },
      signal
    )
    const { expected, actual } = result.rows[0]
    assertObjectWriteCount(actual, expected)
  }

  private async assertVersionsPromoted(
    db: DatabaseExecutor,
    bucketId: string,
    names: string[],
    promoted: number,
    signal?: AbortSignal
  ) {
    if (promoted >= names.length) {
      return
    }

    const result = await this.query<{ remaining: number }>(
      db,
      {
        text: `
          SELECT count(DISTINCT name)::int AS remaining
          FROM storage.objects
          WHERE bucket_id = $1 AND name COLLATE "C" = ANY($2::text[])
        `,
        values: [bucketId, names],
      },
      signal
    )
    assertObjectWriteCount(promoted, result.rows[0].remaining)
  }

  async upsertObject(
    data: Pick<Obj, 'name' | 'owner' | 'bucket_id' | 'metadata' | 'user_metadata' | 'version'>,
    options: UpsertObjectOptions = {}
  ): Promise<WrittenObject> {
    const bucketId = data.bucket_id as string
    const row = {
      owner: data.owner,
      metadata: data.metadata,
      user_metadata: data.user_metadata,
      version: data.version as string,
      is_delete_marker: false,
    }

    if (options.currentVersion) {
      // The DISABLED shape is a single INSERT ... ON CONFLICT (current row) DO
      // UPDATE: it checks the INSERT and UPDATE policies for the key, needs no
      // bucket status lock, archives nothing and resolves a race with a
      // concurrent writer by waiting for its row instead of failing.
      return this.writeCurrentVersion(
        'UpsertObjectProbe',
        bucketId,
        data.name,
        'DISABLED',
        row,
        true
      )
    }

    return this.withLockedVersioningStatus(
      bucketId,
      (db, versioningStatus) =>
        db.writeCurrentVersion('UpsertObject', bucketId, data.name, versioningStatus, row),
      options.versioningStatus
    )
  }

  async updateObject(
    bucketId: string,
    name: string,
    data: Pick<Obj, 'owner' | 'metadata' | 'version' | 'name' | 'bucket_id' | 'user_metadata'>,
    currentVersion?: string
  ) {
    const objectData = this.normalizeRecordColumns({
      name: data.name,
      bucket_id: data.bucket_id,
      owner: isUuid(data.owner || '') ? data.owner : undefined,
      owner_id: data.owner,
      metadata: data.metadata,
      user_metadata: data.user_metadata,
      version: data.version,
    })

    const update = buildUpdate(objectData)
    const conditions = [
      `bucket_id = $${update.values.length + 1}`,
      `name COLLATE "C" = $${update.values.length + 2}`,
    ]
    const values = [...update.values, bucketId, name]

    if (currentVersion !== undefined) {
      values.push(currentVersion)
      conditions.push(`version = $${values.length}`)
    } else if (await this.hasMigration('object-versioning-core')) {
      conditions.push('archived_at IS NULL')
    }

    const where = conditions.join(' AND ')
    const result = await this.runQuery('UpdateObject', async (db, signal) => {
      const updated = await this.query<ObjectIdentity & { selected_count: number }>(
        db,
        {
          text: `
            WITH target AS (
              SELECT 1 FROM storage.objects WHERE ${where} FOR UPDATE
            ),
            updated AS (
              UPDATE storage.objects
              SET ${update.setClause}
              WHERE ${where}
              RETURNING id, bucket_id, name, version
            )
            SELECT (SELECT count(*)::int FROM target) AS selected_count, updated.*
            FROM (SELECT 1) AS one
            LEFT JOIN updated ON true
          `,
          values,
        },
        signal
      )

      const row = updated.rows[0]
      if (row.id === null) {
        if (row.selected_count > 0) {
          throw objectWriteRejected()
        }
        throw ERRORS.NoSuchKey(name)
      }
      // A trigger that returns the old row or rewrites the key or version leaves the moved bytes without a row
      assertStoredIdentity(row, data)

      return updated
    })

    const { selected_count: _selectedCount, ...object } = result.rows[0]
    return object
  }

  async createObject(
    data: Pick<Obj, 'name' | 'owner' | 'bucket_id' | 'metadata' | 'version' | 'user_metadata'>
  ) {
    try {
      const object = this.normalizeRecordColumns({
        name: data.name,
        owner: isUuid(data.owner || '') ? data.owner : undefined,
        owner_id: data.owner,
        bucket_id: data.bucket_id,
        metadata: data.metadata,
        version: data.version,
        user_metadata: data.user_metadata,
      })

      await this.runQuery('CreateObject', async (db, signal) => {
        const insert = buildInsert(object)
        const result = await this.query(
          db,
          {
            text: `
              INSERT INTO storage.objects (${insert.columns})
              VALUES (${insert.placeholders})
            `,
            values: insert.values,
          },
          signal
        )
        assertObjectWriteCount(result.rowCount ?? 0, 1)

        return result
      })

      return object as Obj
    } catch (e) {
      if (isStorageError(ErrorCode.ResourceAlreadyExists, e)) {
        throw ERRORS.KeyAlreadyExists(data.name, e)
      }
      throw e
    }
  }

  async deleteObject(
    bucketId: string,
    objectName: string,
    version?: string | null,
    options: DeleteMarkerOptions & { skipPromotion?: boolean } & VersioningStatusHint = {}
  ): Promise<{ deleted: Obj | undefined; promoted?: Obj }> {
    if (version === undefined) {
      const marker = await this.withLockedVersioningStatus(
        bucketId,
        async (db, versioningStatus) => {
          if (versioningStatus === 'DISABLED') {
            return undefined
          }
          return db.writeCurrentVersion('DeleteObject', bucketId, objectName, versioningStatus, {
            owner: options.owner,
            version: randomUUID(),
            is_delete_marker: true,
            metadata: null,
            user_metadata: null,
          })
        },
        options.versioningStatus
      )

      if (marker !== undefined) {
        return { deleted: marker }
      }
    }

    const conditions = ['name COLLATE "C" = $1', 'bucket_id = $2']
    const values: unknown[] = [objectName, bucketId]

    if (version === null) {
      conditions.push('version IS NULL')
    } else if (version !== undefined) {
      values.push(version)
      conditions.push(`version = $${values.length}`)
    } else if (await this.hasMigration('object-versioning-core')) {
      conditions.push('archived_at IS NULL')
    }

    const returningColumns = await this.deleteReturningColumns(
      !options.skipPromotion && version !== undefined
    )

    return this.runQuery('Delete Object', async (db, signal) => {
      const deleted = await this.query<Obj>(
        db,
        {
          text: `
            DELETE FROM storage.objects
            WHERE ${conditions.join(' AND ')}
            RETURNING ${returningColumns}
          `,
          values,
        },
        signal
      )

      const object = deleted.rows[0]
      let promoted: Obj | undefined
      // Promotion locks its candidate row: a candidate hard-deleted by a
      // concurrent transaction is skipped in favour of the next one instead of
      // the UPDATE matching nothing and leaving the key without a current row.
      if (
        object?.archived_at === null &&
        version !== undefined &&
        !options.skipPromotion &&
        (await this.hasMigration('object-versioning-core'))
      ) {
        const promotedResult = await this.query<Obj>(
          db,
          {
            text: `
              UPDATE storage.objects
              SET archived_at = NULL
              WHERE id = (
                SELECT id
                FROM storage.objects
                WHERE bucket_id = $1 AND name COLLATE "C" = $2
                ORDER BY archived_at DESC NULLS LAST, created_at DESC, version DESC
                LIMIT 1
                FOR UPDATE
              )
              RETURNING *
            `,
            values: [bucketId, objectName],
          },
          signal
        )
        assertPromotedRows(promotedResult.rows, bucketId, [objectName])
        await this.assertVersionsPromoted(
          db,
          bucketId,
          [objectName],
          promotedResult.rowCount ?? 0,
          signal
        )
        promoted = promotedResult.rows[0]
      }

      return { deleted: object, promoted }
    })
  }

  /**
   * Batched equivalent of writeCurrentVersion's delete-marker path - used by
   * bulk deleteObjects (by: 'name') under ENABLED/SUSPENDED, never by the
   * admin by: 'id' sweep, which always hard-deletes regardless of versioning
   * status.
   */
  private async writeDeleteMarkers(
    bucketId: string,
    names: string[],
    versioningStatus: 'ENABLED' | 'SUSPENDED',
    owner?: string
  ) {
    const uniqueNames = [...new Set(names)]
    const versions = uniqueNames.map(() => randomUUID())
    const ownerUuid = isUuid(owner || '') ? owner : null

    const trimReturning = this.isPermissionProbe
    const readReplaced = !trimReturning && versioningStatus !== 'ENABLED'
    const returningClause = trimReturning
      ? 'bucket_id, name, version'
      : readReplaced
        ? `*, ${replacedRowColumns(true)}`
        : '*'

    const result = await this.runQuery('DeleteObjectsWriteMarkers', async (db, signal) => {
      await this.archiveCurrentVersions(db, bucketId, uniqueNames, versioningStatus, signal)

      const markers = await this.query<ReplacedRowColumns>(
        db,
        {
          text: `
            INSERT INTO storage.objects (bucket_id, name, version, is_delete_marker, is_versioned, owner, owner_id)
            SELECT $1, t.name, t.version, true, $4, $5::uuid, $6::text
            FROM unnest($2::text[], $3::text[]) AS t(name, version)
            ${
              versioningStatus === 'SUSPENDED'
                ? `ON CONFLICT (bucket_id, name COLLATE "C") WHERE NOT is_versioned
                   DO UPDATE SET
                     version = EXCLUDED.version,
                     is_delete_marker = true,
                     metadata = NULL,
                     user_metadata = NULL,
                     owner = EXCLUDED.owner,
                     owner_id = EXCLUDED.owner_id,
                     archived_at = NULL`
                : ''
            }
            RETURNING ${returningClause}
          `,
          values: [
            bucketId,
            uniqueNames,
            versions,
            versioningStatus === 'ENABLED',
            ownerUuid,
            owner ?? null,
          ],
        },
        signal
      )
      assertObjectWriteCount(markers.rows.length, uniqueNames.length)
      // A trigger that rewrites a marker's key would leave the key it was meant to hide visible
      const markerVersions = new Map(uniqueNames.map((name, i) => [name, versions[i]]))
      for (const marker of markers.rows) {
        const version = markerVersions.get(marker.name)
        if (version === undefined) {
          throw objectWriteRejected()
        }
        assertStoredIdentity(marker, { bucket_id: bucketId, name: marker.name, version })
      }

      return markers
    })

    return readReplaced ? result.rows.map(withReplacedRow) : (result.rows as WrittenObject[])
  }

  async deleteObjects(
    bucketId: string,
    objectNames: string[],
    by: keyof Obj = 'name',
    options: DeleteMarkerOptions & { skipDeleteMarkers?: boolean } & VersioningStatusHint = {}
  ) {
    if (objectNames.length === 0) {
      return []
    }

    if (by === 'name' && !options.skipDeleteMarkers) {
      const markers = await this.withLockedVersioningStatus(
        bucketId,
        async (db, versioningStatus) => {
          if (versioningStatus === 'DISABLED') {
            return undefined
          }
          return db.writeDeleteMarkers(bucketId, objectNames, versioningStatus, options.owner)
        },
        options.versioningStatus
      )

      if (markers !== undefined) {
        return markers
      }
    }

    const targetColumn = by === 'name' ? 'name COLLATE "C"' : quoteIdentifier(String(by))
    const conditions = ['bucket_id = $1', `${targetColumn} = ANY($2)`]
    const versioned = await this.hasMigration('object-versioning-core')

    if (by === 'name' && versioned) {
      conditions.push('archived_at IS NULL')
    }

    const orderedLock =
      by === 'id'
        ? `WITH locked AS MATERIALIZED (
              SELECT id FROM storage.objects
              WHERE ${conditions.join(' AND ')}
              ORDER BY name COLLATE "C"${versioned ? ', version COLLATE "C"' : ''}
              FOR UPDATE
            )`
        : ''

    const returningColumns = this.isPermissionProbe
      ? by === 'name'
        ? 'name'
        : `${quoteIdentifier(String(by))}, name`
      : '*'

    const result = await this.runQuery('DeleteObjects', async (db, signal) => {
      return this.query<Obj>(
        db,
        {
          text: `
            ${orderedLock}
            DELETE FROM storage.objects
            WHERE ${orderedLock ? 'id IN (SELECT id FROM locked)' : conditions.join(' AND ')}
            RETURNING ${returningColumns}
          `,
          values: [bucketId, objectNames],
        },
        signal
      )
    })

    return result.rows
  }

  async deleteObjectVersions(
    bucketId: string,
    objectNames: { name: string; version: string }[],
    options: { skipPromotion?: boolean } = {}
  ): Promise<{ deleted: Obj[]; promoted: Obj[] }> {
    if (objectNames.length === 0) {
      return { deleted: [], promoted: [] }
    }

    const returningColumns = await this.deleteReturningColumns(!options.skipPromotion)

    return this.runQuery('DeleteObjects', async (db, signal) => {
      const names = objectNames.map((entry) => entry.name)
      const versions = objectNames.map((entry) => entry.version)

      const deleted = await this.query<Obj>(
        db,
        {
          text: `
            DELETE FROM storage.objects
            WHERE bucket_id = $1
              AND (name COLLATE "C", version) IN (SELECT * FROM unnest($2::text[], $3::text[]))
            RETURNING ${returningColumns}
          `,
          values: [bucketId, names, versions],
        },
        signal
      )

      let promoted: Obj[] = []
      if (
        !options.skipPromotion &&
        deleted.rows.some((object) => object.archived_at === null) &&
        (await this.hasMigration('object-versioning-core'))
      ) {
        const namesToPromote = [
          ...new Set(
            deleted.rows
              .filter((object) => object.archived_at === null)
              .map((object) => object.name)
          ),
        ]

        const promotedResult = await this.query<Obj>(
          db,
          {
            text: `
              UPDATE storage.objects AS target
              SET archived_at = NULL
              FROM unnest($2::text[]) AS promoted(name)
              CROSS JOIN LATERAL (
                SELECT candidate.id
                FROM storage.objects AS candidate
                WHERE candidate.bucket_id = $1 AND candidate.name COLLATE "C" = promoted.name
                ORDER BY candidate.archived_at DESC NULLS LAST, candidate.created_at DESC, candidate.version DESC
                LIMIT 1
                FOR UPDATE
              ) AS next_version
              WHERE target.id = next_version.id
              RETURNING target.*
            `,
            values: [bucketId, namesToPromote],
          },
          signal
        )
        assertPromotedRows(promotedResult.rows, bucketId, namesToPromote)
        await this.assertVersionsPromoted(
          db,
          bucketId,
          namesToPromote,
          promotedResult.rowCount ?? 0,
          signal
        )
        promoted = promotedResult.rows
      }

      return { deleted: deleted.rows, promoted }
    })
  }

  async updateObjectOwner(bucketId: string, objectName: string, owner?: string) {
    const conditions = ['bucket_id = $3', 'name COLLATE "C" = $4']
    if (await this.hasMigration('object-versioning-core')) {
      conditions.push('archived_at IS NULL')
    }

    const result = await this.runQuery('UpdateObjectOwner', async (db, signal) => {
      return this.query<Obj>(
        db,
        {
          text: `
            UPDATE storage.objects
            SET
              last_accessed_at = now(),
              owner = $1,
              owner_id = $2
            WHERE ${conditions.join(' AND ')}
            RETURNING *
          `,
          values: [isUuid(owner || '') ? owner : null, owner, bucketId, objectName],
        },
        signal
      )
    })

    const object = result.rows[0]
    if (!object) {
      throw ERRORS.NoSuchKey(objectName)
    }

    return object
  }

  async findObject(
    bucketId: string,
    objectName: string,
    columns = 'id',
    filters?: FindObjectFilters,
    version?: string | null
  ) {
    const selectedColumns = selectColumns(columns, await this.getObjectColumnPolicy())
    const conditions = ['name COLLATE "C" = $1', 'bucket_id = $2']
    const values: unknown[] = [objectName, bucketId]

    const hasVersioning = await this.hasMigration('object-versioning-core')
    if (version === null) {
      conditions.push('version IS NULL')
    } else if (version !== undefined) {
      values.push(version)
      conditions.push(`version = $${values.length}`)
    } else if (hasVersioning && !filters?.includeNoncurrent) {
      conditions.push('archived_at IS NULL')
    }
    if (hasVersioning && filters?.excludeDeleteMarkers) {
      conditions.push('is_delete_marker = false')
    }
    if (hasVersioning && filters?.isVersioned !== undefined) {
      values.push(filters.isVersioned)
      conditions.push(`is_versioned = $${values.length}`)
    }

    const result = await this.runQuery('FindObject', async (db, signal) => {
      return this.query<Obj>(
        db,
        {
          text: `
            SELECT ${selectedColumns}
            FROM storage.objects
            WHERE ${conditions.join(' AND ')}
            LIMIT 1
            ${objectLockClause(filters)}
          `,
          values,
        },
        signal
      )
    })

    const object = result.rows[0]
    if (!object && !filters?.dontErrorOnEmpty) {
      throw ERRORS.NoSuchKey(objectName)
    }

    return object
  }

  async findObjects(
    bucketId: string,
    objectNames: string[],
    columns = 'id',
    filters: FindObjectFilters = {}
  ) {
    if (objectNames.length === 0) {
      return []
    }

    const selectedColumns = selectColumns(columns, await this.getObjectColumnPolicy())
    const conditions = ['bucket_id = $1', 'name COLLATE "C" = ANY($2::text[])']
    const shouldLock = filters.forUpdate || filters.forShare || filters.forKeyShare

    if (await this.hasMigration('object-versioning-core')) {
      conditions.push('archived_at IS NULL')
      if (filters.excludeDeleteMarkers) {
        conditions.push('is_delete_marker = false')
      }
    }

    const result = await this.runQuery('FindObjects', async (db, signal) => {
      return this.query<Obj>(
        db,
        {
          text: `
            SELECT ${selectedColumns}
            FROM storage.objects
            WHERE ${conditions.join(' AND ')}
            ${shouldLock ? 'ORDER BY name COLLATE "C"' : ''}
            ${objectLockClause(filters)}
          `,
          values: [bucketId, objectNames],
        },
        signal
      )
    })

    return result.rows
  }

  /**
   * Finds the current row for each name and the exact row for each
   * (name, version) pair in one statement. Rows are ordered by (name, version)
   * so a locking read acquires its row locks in one deterministic order across
   * both target forms.
   */
  async findObjectTargets(
    bucketId: string,
    targets: ObjectTargets,
    columns = 'id',
    filters: FindObjectFilters = {}
  ) {
    const names = [...new Set(targets.names)]
    const versionKeys = new Set<string>()
    const versions = targets.versions.filter((target) => {
      const key = `${target.name}\0${target.version}`
      if (versionKeys.has(key)) {
        return false
      }
      versionKeys.add(key)
      return true
    })

    if (names.length === 0 && versions.length === 0) {
      return []
    }

    const selectedColumns = selectColumns(columns, await this.getObjectColumnPolicy())
    const hasVersioning = await this.hasMigration('object-versioning-core')
    const shouldLock = filters.forUpdate || filters.forShare || filters.forKeyShare
    const values: unknown[] = [bucketId]
    const targetPredicates: string[] = []

    if (names.length > 0) {
      values.push(names)
      targetPredicates.push(
        `(name COLLATE "C" = ANY($${values.length}::text[])${
          hasVersioning ? ' AND archived_at IS NULL' : ''
        })`
      )
    }
    if (versions.length > 0) {
      values.push(
        versions.map((target) => target.name),
        versions.map((target) => target.version)
      )
      targetPredicates.push(
        `(name COLLATE "C", version) IN (SELECT * FROM unnest($${values.length - 1}::text[], $${values.length}::text[]))`
      )
    }

    // Postgres cannot BitmapOr an OR whose arm contains a subquery join, so a
    // batch mixing both target forms degrades to walking every row of the
    // bucket (measured: 301k buffers vs 74 on a 300k-row bucket). Resolving
    // each form in its own subquery keeps each on its intended index
    // (idx_objects_current_version / objects_bucket_id_name_version_key) and
    // locks the union by id; single-form batches have no OR and stay as-is.
    const targetCondition =
      targetPredicates.length > 1
        ? `id IN (${targetPredicates
            .map(
              (predicate) => `SELECT id FROM storage.objects WHERE bucket_id = $1 AND ${predicate}`
            )
            .join(' UNION ALL ')})`
        : targetPredicates[0]
    const conditions = ['bucket_id = $1', targetCondition]
    if (hasVersioning && filters.excludeDeleteMarkers) {
      conditions.push('is_delete_marker = false')
    }

    const result = await this.runQuery('FindObjectTargets', async (db, signal) => {
      return this.query<Obj>(
        db,
        {
          text: `
            SELECT ${selectedColumns}
            FROM storage.objects
            WHERE ${conditions.join(' AND ')}
            ${shouldLock ? 'ORDER BY name COLLATE "C", version' : ''}
            ${objectLockClause(filters)}
          `,
          values,
        },
        signal
      )
    })

    return result.rows
  }

  async findObjectVersions(
    bucketId: string,
    obj: { name: string; version: string }[],
    columns = 'name, version',
    filters: FindObjectFilters = {}
  ) {
    if (obj.length === 0) {
      return []
    }

    const selectedColumns = selectColumns(columns, await this.getObjectColumnPolicy())
    const shouldLock = filters.forUpdate || filters.forShare || filters.forKeyShare
    const result = await this.runQuery('FindObjectVersions', async (db, signal) => {
      const { placeholders, values } = buildTupleValues(obj)

      return this.query<Obj>(
        db,
        {
          text: `
            SELECT ${selectedColumns}
            FROM storage.objects
            WHERE bucket_id = $1
              AND (name COLLATE "C", version) IN (${placeholders})
            ${shouldLock ? 'ORDER BY name COLLATE "C", version' : ''}
            ${objectLockClause(filters)}
          `,
          values: [bucketId, ...values],
        },
        signal
      )
    })

    return result.rows
  }

  async findLegacyObjects(bucketId: string, objectNames: string[]) {
    if (objectNames.length === 0) {
      return []
    }

    const result = await this.runQuery('FindLegacyObjects', async (db, signal) => {
      return this.query<Pick<Obj, 'name'>>(
        db,
        {
          text: `
            SELECT name
            FROM storage.objects
            WHERE bucket_id = $1
              AND name COLLATE "C" = ANY($2::text[])
              AND version IS NULL
          `,
          values: [bucketId, objectNames],
        },
        signal
      )
    })

    return result.rows
  }

  async mustLockObject(bucketId: string, objectName: string, version?: string) {
    return this.runQuery('MustLockObject', async (db, signal) => {
      const hash = objectLockHash(bucketId, objectName, version)
      const result = await this.query<{ pg_try_advisory_xact_lock: boolean }>(
        db,
        {
          text: 'SELECT pg_try_advisory_xact_lock($1)',
          values: [hash],
        },
        signal
      )
      const lockAcquired = result.rows[0]?.pg_try_advisory_xact_lock || false

      if (!lockAcquired) {
        throw ERRORS.ResourceLocked()
      }

      return true
    })
  }

  async waitObjectLock(
    bucketId: string,
    objectName: string,
    version?: string,
    opts?: { timeout: number }
  ) {
    return this.runQuery('WaitObjectLock', async (db, signal) => {
      const hash = objectLockHash(bucketId, objectName, version)
      const lockTimeout = opts?.timeout

      if (lockTimeout && lockTimeout > 0) {
        if (this.isMultigresDatabase()) {
          await this.waitObjectLockWithTopLevelLockTimeout(
            db,
            { text: 'SELECT pg_advisory_xact_lock($1) OFFSET 1', values: [hash] },
            lockTimeout,
            signal
          )
          return true
        }

        // Single round-trip: read current -> set new -> acquire -> restore.
        // MATERIALIZED forces each CTE to materialize before the next scans,
        // which sequences the side-effecting set_config and pg_advisory_xact_lock
        // calls in dependency order. Without MATERIALIZED the optimizer could
        // inline and reorder volatile-function evaluation.
        const query = `
          WITH previous_lock_timeout AS MATERIALIZED (
            SELECT current_setting('lock_timeout') AS value
          ),
          set_lock_timeout AS MATERIALIZED (
            SELECT
              set_config('lock_timeout', $2, true) AS applied_timeout,
              value
            FROM previous_lock_timeout
          ),
          acquire_lock AS MATERIALIZED (
            SELECT
              pg_advisory_xact_lock($1),
              applied_timeout,
              value
            FROM set_lock_timeout
          ),
          restore_lock_timeout AS MATERIALIZED (
            SELECT set_config('lock_timeout', value, true) AS restored_timeout
            FROM acquire_lock
          )
          SELECT true AS locked
          FROM restore_lock_timeout
          OFFSET 1
        `

        try {
          await db.query(
            {
              text: query,
              values: [hash, `${lockTimeout}ms`],
            },
            { signal }
          )
        } catch (e) {
          if (isPgLockTimeoutError(e)) {
            throw ERRORS.LockTimeout(e)
          }

          throw mapPgError(e, 'WaitObjectLock CTE')
        }

        return true
      }

      try {
        await db.query(
          {
            text: 'SELECT pg_advisory_xact_lock($1) OFFSET 1',
            values: [hash],
          },
          { signal }
        )
      } catch (e) {
        if (isPgLockTimeoutError(e)) {
          throw ERRORS.LockTimeout(e)
        }

        throw mapPgError(e, 'SELECT pg_advisory_xact_lock($1)')
      }

      return true
    })
  }

  /**
   * Acquires the advisory locks for every key in one statement. Keys are
   * deduplicated and locked in ascending hash order, so any two callers that
   * lock overlapping sets through this method cannot deadlock each other.
   * lock_timeout applies to each lock wait individually.
   */
  async waitObjectLocks(keys: ObjectLockKey[], opts?: { timeout?: number }) {
    const hashes = [
      ...new Set(keys.map((key) => objectLockHash(key.bucketId, key.objectName, key.version))),
    ].sort((left, right) => left - right)

    if (hashes.length === 0) {
      return true
    }

    return this.runQuery('WaitObjectLocks', async (db, signal) => {
      const lockTimeout = opts?.timeout
      const lockStatement = {
        text: 'SELECT pg_advisory_xact_lock(t.key) FROM unnest($1::bigint[]) AS t(key)',
        values: [hashes],
      }

      if (lockTimeout && lockTimeout > 0) {
        if (this.isMultigresDatabase()) {
          await this.waitObjectLockWithTopLevelLockTimeout(db, lockStatement, lockTimeout, signal)
          return true
        }

        // Same shape as waitObjectLock's CTE. unnest yields keys in array order,
        // and the aggregate forces every lock to be acquired before the
        // lock_timeout is restored.
        const query = `
          WITH previous_lock_timeout AS MATERIALIZED (
            SELECT current_setting('lock_timeout') AS value
          ),
          set_lock_timeout AS MATERIALIZED (
            SELECT set_config('lock_timeout', $2, true) AS applied_timeout
            FROM previous_lock_timeout
          ),
          acquire_locks AS MATERIALIZED (
            SELECT pg_advisory_xact_lock(t.key) AS locked
            FROM set_lock_timeout, unnest($1::bigint[]) AS t(key)
          ),
          locked_keys AS MATERIALIZED (
            SELECT count(*) AS locked_count
            FROM acquire_locks
          ),
          restore_lock_timeout AS MATERIALIZED (
            SELECT
              set_config('lock_timeout', (SELECT value FROM previous_lock_timeout), true) AS restored_timeout,
              locked_count
            FROM locked_keys
          )
          SELECT locked_count
          FROM restore_lock_timeout
        `

        let lockedCount: number
        try {
          const result = await db.query<{ locked_count: string | number }>(
            {
              text: query,
              values: [hashes, `${lockTimeout}ms`],
            },
            { signal }
          )
          lockedCount = Number(result.rows[0]?.locked_count ?? 0)
        } catch (e) {
          if (isPgLockTimeoutError(e)) {
            throw ERRORS.LockTimeout(e)
          }

          throw mapPgError(e, 'WaitObjectLocks CTE')
        }

        assertLockedCount(lockedCount, hashes.length)
        return true
      }

      try {
        const result = await db.query(lockStatement, { signal })
        assertLockedCount(result.rowCount ?? 0, hashes.length)
      } catch (e) {
        if (isPgLockTimeoutError(e)) {
          throw ERRORS.LockTimeout(e)
        }

        throw mapPgError(e, lockStatement.text)
      }

      return true
    })
  }

  private isMultigresDatabase(): boolean {
    return (this.options.databaseEngine ?? databaseEngine) === 'multigres'
  }

  private async waitObjectLockWithTopLevelLockTimeout(
    db: DatabaseExecutor,
    lockStatement: DatabaseStatement,
    lockTimeout: number,
    signal?: AbortSignal
  ): Promise<void> {
    let previousLockTimeout: string

    try {
      const currentLockTimeout = await db.query<{ value: string }>(
        {
          text: `SELECT current_setting('lock_timeout') AS value`,
          values: [],
        },
        { signal }
      )

      previousLockTimeout = currentLockTimeout.rows[0]?.value ?? '0'

      await db.query(
        {
          text: `SELECT set_config('lock_timeout', $1, true) OFFSET 1`,
          values: [`${lockTimeout}ms`],
        },
        { signal }
      )
    } catch (e) {
      throw mapPgError(e, 'WaitObjectLock Multigres setup')
    }

    try {
      await db.query(lockStatement, { signal })
    } catch (e) {
      if (isPgLockTimeoutError(e)) {
        throw ERRORS.LockTimeout(e)
      }

      throw mapPgError(e, 'WaitObjectLock Multigres lock')
    }

    try {
      await db.query(
        {
          text: `SELECT set_config('lock_timeout', $1, true) OFFSET 1`,
          values: [previousLockTimeout],
        },
        { signal }
      )
    } catch (e) {
      throw mapPgError(e, 'WaitObjectLock Multigres restore')
    }
  }

  async searchObjects(bucketId: string, prefix: string, options: SearchObjectOption) {
    // An un-migrated tenant's deployed storage.search doesn't have the
    // noncurrent_versions/delete_markers parameters at all.
    const hasVersioningStatus = await this.hasMigration('list-objects-with-versions')
    const noncurrentVersions = hasVersioningStatus
      ? (options.noncurrentVersions ?? 'exclude')
      : 'exclude'
    const deleteMarkers = hasVersioningStatus ? (options.deleteMarkers ?? 'exclude') : 'exclude'

    // A single exact key has nothing to fold into folders and no need for
    // storage.search's LIKE/level-based prefix matching - bypass it entirely
    // with a direct query, same approach as listObjectsV2's exactMatch path.
    if (options.exactMatch) {
      return this.runQuery('SearchObjectsExactMatch', async (db, signal) => {
        const conditions = ['bucket_id = $1', 'name COLLATE "C" = $2']
        const values: unknown[] = [bucketId, prefix]

        if (hasVersioningStatus) {
          conditions.push(...buildVersioningConditions(noncurrentVersions, deleteMarkers))
        }

        if (options.search) {
          values.push(`%${escapeLike(options.search)}%`)
          conditions.push(`name ILIKE $${values.length}`)
        }

        const sortColumn = quoteIdentifier(options.sortBy?.column ?? 'name')
        const sortOrder = normalizeSortOrder(options.sortBy?.order)

        values.push(Math.min(options.limit || 100, SEARCH_OBJECTS_MAX_LIMIT))
        const limitPlaceholder = values.length
        values.push(options.offset || 0)
        const offsetPlaceholder = values.length

        const versionTiebreak = hasVersioningStatus
          ? `, archived_at DESC, COALESCE(version, '') ASC`
          : ''

        const result = await this.query<ObjectListEntry>(
          db,
          {
            text: `
              SELECT id, name, metadata, updated_at, created_at, last_accessed_at
                ${hasVersioningStatus ? ', version, archived_at, is_delete_marker, is_versioned' : ''}
              FROM storage.objects
              WHERE ${conditions.join(' AND ')}
              ORDER BY ${sortColumn} ${sortOrder}${versionTiebreak}
              LIMIT $${limitPlaceholder}
              OFFSET $${offsetPlaceholder}
            `,
            values,
          },
          signal
        )

        return result.rows
      })
    }

    return this.runQuery('SearchObjects', async (db, signal) => {
      const sortColumn = options.sortBy?.column ?? 'name'
      const shouldEscapePattern = sortColumn !== 'name'
      const safePrefix = shouldEscapePattern ? escapeLike(prefix) : prefix
      const safeSearch = shouldEscapePattern
        ? escapeLike(options.search || '')
        : options.search || ''

      const values: unknown[] = [
        safePrefix,
        bucketId,
        options.limit || 100,
        (safePrefix + safeSearch).split('/').length,
        options.offset || 0,
        safeSearch,
        sortColumn,
        options.sortBy?.order ?? 'asc',
      ]
      const paramPlaceholders = ['$1', '$2', '$3', '$4', '$5', '$6', '$7', '$8']
      const columns = ['name', 'id', 'updated_at', 'created_at', 'last_accessed_at', 'metadata']
      if (hasVersioningStatus) {
        values.push(noncurrentVersions, deleteMarkers)
        paramPlaceholders.push('$9', '$10')
        columns.push('version', 'archived_at', 'is_delete_marker', 'is_versioned')
      }

      const result = await this.query<ObjectListEntry>(
        db,
        {
          text: `select ${columns.join(',')} from storage.search(${paramPlaceholders.join(',')})`,
          values,
        },
        signal
      )

      return result.rows
    })
  }

  async createMultipartUpload(
    uploadId: string,
    bucketId: string,
    objectName: string,
    version: string,
    signature: string,
    owner?: string,
    userMetadata?: Record<string, string | null>,
    metadata?: Partial<ObjectMetadata>
  ) {
    return this.runQuery('CreateMultipartUpload', async (db, signal) => {
      const data: Record<string, unknown> = {
        id: uploadId,
        bucket_id: bucketId,
        key: objectName,
        version,
        upload_signature: signature,
        owner_id: owner,
        user_metadata: userMetadata,
      }

      if (this.hasMultipartMetadataColumn()) {
        data.metadata = metadata
      }

      const insert = buildInsert(this.normalizeRecordColumns(data))
      const result = await this.query<S3MultipartUpload>(
        db,
        {
          text: `
            INSERT INTO storage.s3_multipart_uploads (${insert.columns})
            VALUES (${insert.placeholders})
            RETURNING *
          `,
          values: insert.values,
        },
        signal
      )

      return result.rows[0]
    })
  }

  async findMultipartUpload(
    uploadId: string,
    columns = 'id',
    options?: { forUpdate?: boolean; forNoKeyUpdate?: boolean }
  ) {
    const selectedColumns = selectColumns(columns, this.multipartColumnPolicy)
    const lock = options?.forUpdate
      ? 'FOR UPDATE'
      : options?.forNoKeyUpdate
        ? 'FOR NO KEY UPDATE'
        : ''

    const result = await this.runQuery('FindMultipartUpload', async (db, signal) => {
      return this.query<S3MultipartUpload>(
        db,
        {
          text: `
            SELECT ${selectedColumns}
            FROM storage.s3_multipart_uploads
            WHERE id = $1
            LIMIT 1
            ${lock}
          `,
          values: [uploadId],
        },
        signal
      )
    })

    const multipart = result.rows[0]
    if (!multipart) {
      throw ERRORS.NoSuchUpload(uploadId)
    }

    return multipart
  }

  async updateMultipartUploadProgress(uploadId: string, progress: number, signature: string) {
    return this.runQuery('UpdateMultipartUploadProgress', async (db, signal) => {
      await this.query(
        db,
        {
          text: `
            UPDATE storage.s3_multipart_uploads
            SET
              in_progress_size = $1,
              upload_signature = $2
            WHERE id = $3
          `,
          values: [progress, signature, uploadId],
        },
        signal
      )
    })
  }

  async deleteMultipartUpload(uploadId: string) {
    return this.runQuery('DeleteMultipartUpload', async (db, signal) => {
      await this.query(
        db,
        {
          text: `
            DELETE FROM storage.s3_multipart_uploads
            WHERE id = $1
          `,
          values: [uploadId],
        },
        signal
      )
    })
  }

  async insertUploadPart(part: S3PartUpload) {
    return this.runQuery('InsertUploadPart', async (db, signal) => {
      const insert = buildInsert(part as Record<string, unknown>)
      const result = await this.query<S3PartUpload>(
        db,
        {
          text: `
            INSERT INTO storage.s3_multipart_uploads_parts (${insert.columns})
            VALUES (${insert.placeholders})
            RETURNING *
          `,
          values: insert.values,
        },
        signal
      )

      return result.rows[0]
    })
  }

  async findUploadPart(
    uploadId: string,
    partNumber: number
  ): Promise<S3PartUploadSize | undefined> {
    const result = await this.runQuery('FindUploadPart', async (db, signal) => {
      return this.query<S3PartUploadSize>(
        db,
        {
          text: `
            SELECT id, size
            FROM storage.s3_multipart_uploads_parts
            WHERE upload_id = $1 AND part_number = $2
            ORDER BY created_at DESC
            LIMIT 1
          `,
          values: [uploadId, partNumber],
        },
        signal
      )
    })

    return result.rows[0]
  }

  async replaceUploadPart(part: S3PartUpload): Promise<S3PartUploadSize[]> {
    const result = await this.runQuery('ReplaceUploadPart', async (db, signal) => {
      const insert = buildInsert(part as Record<string, unknown>)
      const uploadIdIndex = insert.values.length + 1
      const partNumberIndex = insert.values.length + 2
      return this.query<S3PartUploadSize>(
        db,
        {
          text: `
            WITH deleted AS (
              DELETE FROM storage.s3_multipart_uploads_parts
              WHERE upload_id = $${uploadIdIndex} AND part_number = $${partNumberIndex}
              RETURNING id, size
            ),
            inserted AS (
              INSERT INTO storage.s3_multipart_uploads_parts (${insert.columns})
              VALUES (${insert.placeholders})
            )
            SELECT id, size FROM deleted
          `,
          values: [...insert.values, part.upload_id, part.part_number],
        },
        signal
      )
    })

    return result.rows
  }

  async listParts(
    uploadId: string,
    options: { afterPart?: string; maxParts: number }
  ): Promise<S3PartUpload[]> {
    const result = await this.runQuery('ListParts', async (db, signal) => {
      const conditions = ['upload_id = $1']
      const values: unknown[] = [uploadId]

      if (options.afterPart) {
        values.push(options.afterPart)
        conditions.push(`part_number > $${values.length}`)
      }

      values.push(options.maxParts)

      // Uploading a part number again replaces the earlier part, so only the
      // latest row for each part number is listed.
      return this.query<S3PartUpload>(
        db,
        {
          text: `
            SELECT DISTINCT ON (part_number) etag, part_number, size, upload_id, created_at
            FROM storage.s3_multipart_uploads_parts
            WHERE ${conditions.join(' AND ')}
            ORDER BY part_number, created_at DESC
            LIMIT $${values.length}
          `,
          values,
        },
        signal
      )
    })

    return result.rows
  }

  async createS3KeysTempTable(tableName: string): Promise<void> {
    await this.runUnscopedQuery('CreateS3KeysTempTable', async (db, signal) => {
      await this.dropStaleS3KeysScratchTables(db, signal)
      await this.query(
        db,
        `
          CREATE UNLOGGED TABLE IF NOT EXISTS ${quoteS3KeysScratchTable(tableName)} (
            key TEXT COLLATE "C" PRIMARY KEY,
            size BIGINT NOT NULL
          )
        `,
        signal
      )
    })
  }

  private async dropStaleS3KeysScratchTables(
    db: DatabaseExecutor,
    signal?: AbortSignal
  ): Promise<void> {
    const staleBefore = Date.now() - S3_KEYS_SCRATCH_TABLE_MAX_AGE_MS
    const result = await this.query<{ table_name: string }>(
      db,
      {
        text: `
          SELECT c.relname AS table_name
          FROM pg_class c
          INNER JOIN pg_namespace n ON n.oid = c.relnamespace
          WHERE n.nspname = $1
            AND c.relkind = 'r'
            AND c.relpersistence = 'u'
            AND c.relname ~ $2
            AND (regexp_match(c.relname, $2))[1]::bigint < $3
        `,
        values: [S3_KEYS_SCRATCH_TABLE_SCHEMA, S3_KEYS_SCRATCH_TABLE_PATTERN, staleBefore],
      },
      signal
    )

    for (const { table_name } of result.rows) {
      await this.query(
        db,
        `DROP TABLE IF EXISTS ${quoteQualifiedIdentifier(
          `${S3_KEYS_SCRATCH_TABLE_SCHEMA}.${table_name}`
        )}`,
        signal
      )
    }
  }

  async dropS3KeysTempTable(tableName: string): Promise<void> {
    await this.runUnscopedQuery('DropS3KeysTempTable', async (db, signal) => {
      await this.query(db, `DROP TABLE IF EXISTS ${quoteS3KeysScratchTable(tableName)}`, signal)
    })
  }

  async listS3KeysFromTempTable(
    tableName: string,
    nextItem: string,
    limit: number
  ): Promise<ScannerS3Key[]> {
    const result = await this.runUnscopedQuery('ListS3KeysFromTempTable', async (db, signal) => {
      const conditions: string[] = []
      const values: unknown[] = []

      if (nextItem) {
        values.push(nextItem)
        conditions.push(`key > $${values.length}`)
      }

      values.push(limit)

      return this.query<ScannerS3Key>(
        db,
        {
          text: `
            SELECT key, size
            FROM ${quoteS3KeysScratchTable(tableName)}
            ${conditions.length ? `WHERE ${conditions.join(' AND ')}` : ''}
            ORDER BY key ASC
            LIMIT $${values.length}
          `,
          values,
        },
        signal
      )
    })

    return result.rows
  }

  async findS3KeysInTempTable(
    tableName: string,
    keys: string[]
  ): Promise<Pick<ScannerS3Key, 'key'>[]> {
    if (keys.length === 0) {
      return []
    }

    const result = await this.runUnscopedQuery('FindS3KeysInTempTable', async (db, signal) => {
      return this.query<Pick<ScannerS3Key, 'key'>>(
        db,
        {
          text: `
            SELECT key
            FROM ${quoteS3KeysScratchTable(tableName)}
            WHERE key = ANY($1::text[])
          `,
          values: [keys],
        },
        signal
      )
    })

    return result.rows
  }

  async insertS3KeysIntoTempTable(tableName: string, keys: ScannerS3Key[]): Promise<void> {
    if (keys.length === 0) {
      return
    }

    await this.runUnscopedQuery('InsertS3KeysIntoTempTable', async (db, signal) => {
      const values: (string | number)[] = []
      const placeholders: string[] = []

      for (let index = 0; index < keys.length; index++) {
        const key = keys[index]
        placeholders.push(`($${index * 2 + 1}, $${index * 2 + 2})`)
        values.push(key.key, key.size)
      }

      await this.query(
        db,
        {
          text: `
            INSERT INTO ${quoteS3KeysScratchTable(tableName)} (key, size)
            VALUES ${placeholders.join(', ')}
            ON CONFLICT DO NOTHING
          `,
          values,
        },
        signal
      )
    })
  }

  async healthcheck() {
    if (databaseHealthcheckUnscoped) {
      await this.runUnscopedQuery('Healthcheck', healthcheckProbe, HEALTHCHECK_QUERY_OPTIONS)
    } else {
      await this.runQuery('Healthcheck', healthcheckProbe)
    }
  }

  destroyConnection(): void {
    this.connection.dispose()
  }

  /**
   * Excludes columns selection if a specific migration wasn't run.
   */
  protected normalizeRecordColumns<T extends Record<string, unknown>>(columns: T): T {
    if (this.supportsCustomMetadataColumns) {
      return columns
    }

    const normalizedColumns: Record<string, unknown> = {}
    for (const column in columns) {
      if (column === 'user_metadata' || !Object.hasOwn(columns, column)) {
        continue
      }

      normalizedColumns[column] = columns[column]
    }

    return normalizedColumns as T
  }

  protected hasMultipartMetadataColumn(): boolean {
    return this.supportsMultipartMetadataColumn
  }

  protected async runQuery<T>(
    queryName: string,
    fn: (db: DatabaseExecutor, signal?: AbortSignal) => Promise<T>
  ): Promise<T> {
    const startTime = performance.now()
    const abortSignal = this.connection.getAbortSignal()

    let tnx = this.options.tnx
    const needsNewTransaction = !tnx
    const restoreParentTransactionScope = needsNewTransaction && this.hasDifferentScopeThanParent()
    // A transaction opened here is private to this query, so its scope holder is too.
    const scope: TransactionScope = needsNewTransaction ? {} : (this.options.scope ?? {})
    let scopeAtEntry: TenantConnection | undefined
    let scopeToRestore: TenantConnection | undefined
    let savepoint: string | undefined
    let savepointEstablished = false

    try {
      if (needsNewTransaction) {
        tnx = await this.connection.transaction()
      }

      if (!tnx) {
        throw ERRORS.InternalError(undefined, 'Could not create transaction')
      }

      if (needsNewTransaction) {
        await this.applyScope(tnx, scope)
      } else if (this.scopeSwitchNeeded(this.options.scope)) {
        // A single statement issued under another role than the transaction is
        // scoped to: switch inside a savepoint and restore before releasing it.
        scopeAtEntry = scope.applied
        scopeToRestore = scopeAtEntry ?? this.options.parentConnection
        savepoint = nextSavepointName(tnx, STORAGE_SAVEPOINT_PREFIX)
        await createSavepoint(tnx, savepoint)
        savepointEstablished = true
        await this.applyScope(tnx, scope)
      }

      const result = await fn(tnx, abortSignal)

      if (needsNewTransaction) {
        await tnx.commit()
      } else if (savepoint) {
        // Keep scope restoration inside the savepoint. If it fails, rolling back
        // the nested unit is preferable to leaking elevated scope into the parent transaction.
        if (scopeToRestore) {
          await this.applyScope(tnx, scope, scopeToRestore)
        }
        await tnx.query(`RELEASE SAVEPOINT ${savepoint}`)
      }

      return result
    } catch (e) {
      if (savepointEstablished && savepoint && tnx && !tnx.isCompleted()) {
        try {
          await rollbackSavepoint(tnx, savepoint)
          // Rolling back to the savepoint also reverts transaction-local settings.
          scope.applied = scopeAtEntry
        } catch (rollbackError) {
          scope.applied = undefined
          logSchema.warning(logger, '[StoragePgDB] Failed to rollback savepoint', {
            type: 'db',
            tenantId: this.tenantId,
            project: this.tenantId,
            reqId: this.reqId,
            sbReqId: this.sbReqId,
            error: rollbackError,
            metadata: JSON.stringify({
              queryName,
              savepoint,
            }),
          })
        }
      } else if (needsNewTransaction && tnx && !tnx.isCompleted()) {
        try {
          await tnx.rollback()
        } catch (rollbackError) {
          logSchema.warning(logger, '[StoragePgDB] Failed to rollback transaction', {
            type: 'db',
            tenantId: this.tenantId,
            project: this.tenantId,
            reqId: this.reqId,
            sbReqId: this.sbReqId,
            error: rollbackError,
            metadata: JSON.stringify({
              queryName,
              originalError: String(e),
            }),
          })
        }
      }
      throw mapPgErrorWithQueryName(e, queryName)
    } finally {
      try {
        if (restoreParentTransactionScope) {
          await this.restoreParentScopeSafely(queryName)
        }
      } finally {
        recordDbQueryDuration(queryName, startTime)
      }
    }
  }

  private async restoreParentScopeSafely(queryName: string): Promise<void> {
    const parentConnection = this.options.parentConnection
    const parentTnx = this.options.parentTnx

    if (!parentConnection || !parentTnx || parentTnx.isCompleted()) {
      return
    }

    try {
      await parentConnection.setScope(parentTnx)
      if (this.options.scope) {
        this.options.scope.applied = parentConnection
      }
    } catch (error) {
      logSchema.error(logger, '[StoragePgDB] Failed to restore parent transaction scope', {
        type: 'db',
        tenantId: this.tenantId,
        project: this.tenantId,
        reqId: this.reqId,
        sbReqId: this.sbReqId,
        error,
        metadata: JSON.stringify({
          queryName,
          role: this.connection.role,
          parentRole: parentConnection.role,
          errorName: error instanceof Error ? error.name : undefined,
          errorMessage: error instanceof Error ? error.message : String(error),
          errorCode: error instanceof Error ? (error as { code?: unknown }).code : undefined,
        }),
      })
    }
  }

  protected async runUnscopedQuery<T>(
    queryName: string,
    fn: (db: DatabaseExecutor, signal?: AbortSignal) => Promise<T>,
    options?: UnscopedQueryOptions
  ): Promise<T> {
    const startTime = performance.now()
    const requestAbortSignal = this.connection.getAbortSignal()
    const timeoutMs = normalizeTimeoutMs(options?.timeoutMs)

    let controller: AbortController | undefined
    let timer: NodeJS.Timeout | undefined
    let onRequestAbort: (() => void) | undefined

    if (timeoutMs !== undefined) {
      controller = new AbortController()
      timer = setTimeout(abortFromTimer, timeoutMs, controller)
      timer.unref()

      if (requestAbortSignal?.aborted) {
        controller.abort()
      } else if (requestAbortSignal) {
        const timedController = controller
        onRequestAbort = () => timedController.abort()
        requestAbortSignal.addEventListener('abort', onRequestAbort, { once: true })
      }
    }

    try {
      return await fn(this.connection, controller?.signal ?? requestAbortSignal)
    } catch (e) {
      throw mapPgErrorWithQueryName(e, queryName)
    } finally {
      if (timer !== undefined) {
        clearTimeout(timer)
      }
      if (onRequestAbort) {
        requestAbortSignal?.removeEventListener('abort', onRequestAbort)
      }
      recordDbQueryDuration(queryName, startTime)
    }
  }

  protected query<T extends QueryResultRow = QueryResultRow>(
    db: DatabaseExecutor,
    statement: string | DatabaseStatement,
    signal?: AbortSignal
  ) {
    return executeQuery<T>(db, statement, signal)
  }

  private async mutateLifecycleConfiguration(options: {
    bucketId: string
    queryName: string
    unchanged: (locked: LifecycleBucket) => boolean
    write: (unchanged?: LifecycleBucket) => DatabaseStatement
  }): Promise<LifecycleBucket> {
    if (!this.options.tnx) {
      return this.withTransaction((database) => database.mutateLifecycleConfiguration(options))
    }

    const { bucketId } = options
    await assertLifecycleSchemaReady(this, bucketId)

    const visible = await this.findBucketById(bucketId, 'id,type')
    assertStandardLifecycleBucket(visible)

    const serviceDatabase = this.asSuperUser()
    const locked = (await serviceDatabase.findBucketById(bucketId, LIFECYCLE_BUCKET_COLUMNS, {
      forUpdate: true,
    })) as LifecycleBucket
    const unchanged = options.unchanged(locked)
    // Equivalent PUTs, including reorders, retain the stored order and generation. Probe the exact
    // row we would persist, including the same generated UUID for changed PUTs.
    const statement = options.write(unchanged ? locked : undefined)
    await this.testLifecycleWritePermission(statement)

    if (unchanged) {
      if (await serviceDatabase.hasMigration('lifecycle-writer-coordination')) {
        await serviceDatabase.runQuery('ReconcileLifecycleState', (db, signal) =>
          serviceDatabase.query(
            db,
            {
              text: 'SELECT storage.reconcile_lifecycle_state($1, false)',
              values: [bucketId],
            },
            signal
          )
        )
      }
      return locked
    }

    const result = await serviceDatabase.runQuery(options.queryName, async (db, signal) =>
      serviceDatabase.query<LifecycleBucket>(db, statement, signal)
    )

    const bucket = result.rows[0]
    if (!bucket) throw ERRORS.NoSuchBucket(bucketId)
    return bucket
  }

  private async testLifecycleWritePermission(statement: DatabaseStatement): Promise<void> {
    try {
      await this.testPermission(async (database) => {
        const pgDb = database as unknown as StoragePgDB
        await pgDb.runQuery('TestLifecycleWritePermission', async (db, signal) => {
          const result = await pgDb.query(db, statement, signal)
          if (result.rowCount !== 1)
            throw ERRORS.AccessDenied('Bucket lifecycle update not permitted')
        })
      })
    } catch (error) {
      const cause = error instanceof StorageBackendError ? error.originalError : error
      // This AFTER-trigger rejection proves caller RLS passed. testPermission
      // has rolled back the probe; every other error must still deny the write.
      if (
        !(cause instanceof DatabaseError) ||
        cause.code !== 'PST01' ||
        cause.schema !== 'storage' ||
        cause.table !== 'buckets' ||
        cause.constraint !== 'protect_bucket_control_update_role'
      ) {
        throw error
      }
    }
  }

  private async lockLifecycleObjects(
    bucketId: string,
    objects: Array<{ id: string; name: string; version: string | null }>
  ): Promise<{ bucket: LifecycleBucket; lockedIds: string[] }> {
    if (!this.options.tnx) {
      throw ERRORS.InvalidRequest('Lifecycle object locks require a transaction')
    }

    await this.runQuery('SetLifecycleLockTimeout', (db, signal) =>
      db.query(
        {
          text: `SELECT set_config('lock_timeout', $1, true) OFFSET 1`,
          values: [`${LIFECYCLE_LOCK_TIMEOUT_MS}ms`],
        },
        { signal }
      )
    )

    try {
      await this.waitObjectLocks(objects.map(({ name }) => ({ bucketId, objectName: name })))
      const bucket = await this.findBucketById(bucketId, LIFECYCLE_BUCKET_COLUMNS, {
        forShare: true,
      })
      assertStandardLifecycleBucket(bucket)
      // Row locks also serialize current promotions with the metadata delete.
      // Eligibility is checked in the next statement after any writer has committed.
      const locked = await this.runQuery('LockLifecycleObjects', (db, signal) =>
        this.query<{ id: string }>(
          db,
          {
            text: `SELECT object_row.id
                   FROM unnest($2::uuid[], $3::text[], $4::text[]) AS target(id, name, version)
                   JOIN storage.objects AS object_row ON object_row.id = target.id
                   WHERE object_row.bucket_id = $1
                     AND (object_row.name, object_row.version)
                         IS NOT DISTINCT FROM (target.name, target.version)
                   ORDER BY object_row.name COLLATE "C", object_row.version COLLATE "C"
                   FOR UPDATE OF object_row`,
            values: [
              bucketId,
              objects.map(({ id }) => id),
              objects.map(({ name }) => name),
              objects.map(({ version }) => version),
            ],
          },
          signal
        )
      )
      return {
        bucket: bucket as LifecycleBucket,
        lockedIds: locked.rows.map((row) => row.id),
      }
    } catch (error) {
      if (isStorageError(ErrorCode.ResourceLocked, error)) {
        throw ERRORS.LockTimeout(error.originalError as Error | undefined)
      }
      throw error
    }
  }

  // Queued and running buckets count toward the limit. Queued buckets have a claim ID but
  // no lease and can be redispatched after redispatchMs. Running buckets set next_run_at
  // when leasing, keeping the count within a bounded index range. Concurrent dispatches
  // can briefly exceed the limit.
  async dispatchDueLifecycleBuckets(
    input: LifecycleDispatchBucketsInput
  ): Promise<LifecycleBucketDispatch[]> {
    const { limit, redispatchMs, leaseMs, maxDispatches = limit } = input
    const result = await this.runQuery('DispatchDueLifecycleBuckets', async (db, signal) =>
      this.query<{ bucket_id: string; claim_id: string }>(
        db,
        {
          text: `WITH due AS (
                 SELECT state.bucket_id
                 FROM storage.bucket_lifecycle_states AS state
                 JOIN storage.buckets AS bucket ON bucket.id = state.bucket_id
                   AND ${LIFECYCLE_BUCKET_MATCH}
                 WHERE state.next_run_at <= statement_timestamp()
                   AND (state.claim_until IS NULL OR state.claim_until < statement_timestamp())
                 ORDER BY state.next_run_at, state.bucket_id
                 LIMIT GREATEST(0, LEAST($4::integer, $1 - (
                   SELECT count(*) FROM storage.bucket_lifecycle_states AS busy
                   WHERE busy.next_run_at > statement_timestamp() - $3::bigint * interval '1 millisecond'
                     AND busy.next_run_at <= statement_timestamp() + $2::bigint * interval '1 millisecond'
                     AND busy.claim_id IS NOT NULL
                     AND (
                       busy.claim_until >= statement_timestamp()
                       OR (busy.claim_until IS NULL AND busy.next_run_at > statement_timestamp())
                     )
                 )))
                 FOR UPDATE OF state SKIP LOCKED
               )
               UPDATE storage.bucket_lifecycle_states AS state
               SET claim_id = CASE
                     WHEN state.claim_id IS NOT NULL AND state.claim_until IS NULL THEN state.claim_id
                     ELSE gen_random_uuid()
                   END,
                   claim_until = NULL,
                   next_run_at = statement_timestamp() + $2::bigint * interval '1 millisecond',
                   updated_at = clock_timestamp()
               FROM due
               WHERE state.bucket_id = due.bucket_id
               RETURNING state.bucket_id, state.claim_id`,
          values: [limit, redispatchMs, leaseMs, maxDispatches],
        },
        signal
      )
    )
    return result.rows.map((row) => ({ bucketId: row.bucket_id, dispatchId: row.claim_id }))
  }

  async releaseDispatchedLifecycleBuckets(
    dispatches: LifecycleBucketDispatch[],
    signal?: AbortSignal
  ): Promise<void> {
    if (dispatches.length === 0) return
    await this.runQuery('ReleaseDispatchedLifecycleBuckets', (db, connectionSignal) =>
      this.query(
        db,
        {
          text: `UPDATE storage.bucket_lifecycle_states AS state
                 SET claim_id = NULL,
                     next_run_at = clock_timestamp(),
                     updated_at = clock_timestamp()
                 FROM unnest($1::text[], $2::uuid[]) AS target(bucket_id, claim_id)
                 WHERE state.bucket_id = target.bucket_id
                   AND state.claim_id = target.claim_id
                   AND state.claim_until IS NULL
                   AND state.next_run_at IS NOT NULL`,
          values: [
            dispatches.map(({ bucketId }) => bucketId),
            dispatches.map(({ dispatchId }) => dispatchId),
          ],
        },
        signal && connectionSignal
          ? AbortSignal.any([signal, connectionSignal])
          : (signal ?? connectionSignal)
      )
    )
  }

  async findLifecycleDispatchState(options: {
    runBudgetMs: number
  }): Promise<LifecycleDispatchState> {
    const result = await this.runQuery('FindLifecycleDispatchState', async (db, signal) => {
      return this.query<{
        next_dispatch_at: Date | null
        max_failure_count: number
        oldest_in_flight_started_at: Date | null
        has_abandoned_artifacts: boolean
        quiet_ms: string | number | null
      }>(
        db,
        {
          text: `
            SELECT MIN(CASE
                     WHEN state.claim_until IS NOT NULL THEN GREATEST(
                       state.next_run_at,
                       LEAST(
                         state.claim_until,
                         CASE
                           WHEN state.last_started_at + $1::bigint * interval '1 millisecond' > statement_timestamp()
                             THEN state.last_started_at + $1::bigint * interval '1 millisecond'
                           ELSE statement_timestamp() + $1::bigint * interval '1 millisecond'
                         END
                       )
                     )
                     -- Dispatched but not yet claimed: revisit when its run would have ended.
                     WHEN state.claim_id IS NOT NULL THEN LEAST(
                       state.next_run_at,
                       statement_timestamp() + $1::bigint * interval '1 millisecond'
                     )
                     ELSE state.next_run_at
                   END) FILTER (WHERE state.next_run_at IS NOT NULL) AS next_dispatch_at,
                   COALESCE(MAX(state.failure_count), 0) AS max_failure_count,
                   (SELECT MIN(attempted_at) FROM storage.lifecycle_abandoned_artifacts)
                     AS oldest_in_flight_started_at,
                   EXISTS (SELECT 1 FROM storage.lifecycle_abandoned_artifacts)
                     AS has_abandoned_artifacts,
                   EXTRACT(EPOCH FROM statement_timestamp() - MAX(state.updated_at)) * 1000
                     AS quiet_ms
            FROM storage.bucket_lifecycle_states AS state
            JOIN storage.buckets AS bucket
              ON bucket.id = state.bucket_id
             AND ${LIFECYCLE_BUCKET_MATCH}
          `,
          values: [options.runBudgetMs],
        },
        signal
      )
    })

    const row = result.rows[0]
    return {
      nextDispatchAt: row.next_dispatch_at,
      maxFailureCount: row.max_failure_count,
      oldestInFlightStartedAt: row.oldest_in_flight_started_at?.toISOString() ?? null,
      hasAbandonedArtifacts: row.has_abandoned_artifacts,
      quietMs: row.quiet_ms === null ? null : Math.max(0, Number(row.quiet_ms)),
    }
  }

  async claimLifecycleBucket(input: LifecycleClaimInput): Promise<LifecycleState | undefined> {
    const result = await this.runQuery('ClaimLifecycleBucket', async (db, signal) => {
      return this.query<LifecycleStateRow>(
        db,
        {
          text: `
            UPDATE storage.bucket_lifecycle_states AS state
            SET claim_id = $2::uuid,
                claim_until = clock_timestamp() + $3::bigint * interval '1 millisecond',
                next_run_at = clock_timestamp(),
                last_started_at = clock_timestamp(),
                updated_at = clock_timestamp()
            FROM storage.buckets AS bucket
            WHERE state.bucket_id = $1
              AND (state.claim_until IS NULL OR state.claim_until < clock_timestamp())
              AND (
                state.next_run_at <= clock_timestamp()
                OR (state.claim_id IS NOT NULL AND state.claim_until IS NULL)
              )
              AND bucket.id = state.bucket_id
              AND ${LIFECYCLE_BUCKET_MATCH}
            RETURNING state.*
          `,
          values: [input.bucketId, input.claimId, input.leaseMs],
        },
        signal
      )
    })

    const row = result.rows[0]
    if (!row) return undefined
    try {
      return mapLifecycleState(row)
    } catch (error) {
      throw Object.assign(error as Error, { failureCount: row.failure_count })
    }
  }

  async revalidateLifecycleClaim(
    input: LifecycleClaimIdentity
  ): Promise<LifecycleState | undefined> {
    const result = await this.runQuery('RevalidateLifecycleClaim', async (db, signal) => {
      return this.query<LifecycleStateRow>(
        db,
        {
          text: `
            SELECT state.*
            FROM storage.bucket_lifecycle_states AS state
            JOIN storage.buckets AS bucket
              ON bucket.id = state.bucket_id
             AND ${LIFECYCLE_BUCKET_MATCH}
            WHERE ${LIFECYCLE_CLAIM_IDENTITY}
              AND state.claim_until > clock_timestamp()
          `,
          values: lifecycleClaimIdentityValues(input),
        },
        signal
      )
    })

    return result.rows[0] ? mapLifecycleState(result.rows[0]) : undefined
  }

  async evaluateNoncurrentLifecyclePage(
    input: EvaluateNoncurrentLifecyclePageInput
  ): Promise<LifecycleEvaluationPage> {
    const statement = buildEvaluateNoncurrentLifecyclePageStatement(input)
    const result = await this.runQuery('EvaluateNoncurrentLifecyclePage', (db, signal) =>
      this.query<LifecycleEvaluationResultRow>(db, statement, signal)
    )

    const row = result.rows[0]
    if (!row) throw ERRORS.InternalError(undefined, 'Lifecycle evaluation returned no result')
    return mapLifecycleEvaluationPage(row, input.pageSize)
  }

  async armLifecycleAttempt(input: LifecycleArmAttemptInput): Promise<LifecycleArmAttemptResult> {
    if (!this.options.tnx) {
      return this.withTransaction((db) => db.armLifecycleAttempt(input))
    }
    const continuation = decodeLifecycleContinuation(input.continuation)
    const { batch } = input
    if (batch.versions.length === 0) {
      throw ERRORS.InvalidParameter('lifecycle attempt batch')
    }
    if (batch.versions.length > LIFECYCLE_MAX_DELETE_BATCH_SIZE) {
      throw ERRORS.InvalidParameter(
        `lifecycle delete batch exceeds ${LIFECYCLE_MAX_DELETE_BATCH_SIZE} versions`
      )
    }

    const serviceDatabase = this.asSuperUser()
    const { bucket, lockedIds } = await serviceDatabase.lockLifecycleObjects(
      input.bucketId,
      batch.versions
    )
    const rules =
      bucket.lifecycle_configuration === null
        ? []
        : compileLifecycleEvaluationRules(
            bucket.lifecycle_configuration,
            new Date(continuation.snapshotAt)
          )

    const { cutoffs, newerCounts, maximumNewerProbe } = lifecycleRuleParameters(rules)

    // Recheck the exact archived rows and policy under the writer locks before deleting.
    const result = await this.runQuery('ArmLifecycleAttempt', (db, signal) =>
      this.query<LifecycleStateRow>(
        db,
        {
          text: `
            WITH targets AS MATERIALIZED (
              SELECT *
              FROM unnest($13::uuid[], $5::text[], $6::text[], $7::boolean[])
                AS target(id, name, version, is_delete_marker)
            ),
            rules(cutoff_at, newer_noncurrent_versions) AS MATERIALIZED (
              SELECT * FROM unnest($8::timestamptz[], $9::integer[])
            ),
            eligible_targets AS MATERIALIZED (
              SELECT count(*)::integer AS eligible_count
              FROM targets AS target
              JOIN storage.objects AS object_row ON object_row.id = target.id
              WHERE object_row.id = ANY($12::uuid[])
                AND object_row.bucket_id = $1
                AND (object_row.name, object_row.version)
                    IS NOT DISTINCT FROM (target.name, target.version)
                AND object_row.archived_at IS NOT NULL
                AND object_row.is_delete_marker = target.is_delete_marker
                AND object_row.archived_at <= $10::timestamptz
                AND EXISTS (
                  SELECT 1 FROM rules
                  WHERE object_row.archived_at < rules.cutoff_at
                    AND (rules.newer_noncurrent_versions IS NULL OR (
                      SELECT count(*) FROM (
                        SELECT 1 FROM storage.objects AS newer
                        WHERE newer.bucket_id = $1
                          AND newer.name COLLATE "C" = object_row.name COLLATE "C"
                          AND newer.archived_at > object_row.archived_at
                          AND newer.archived_at <= $10::timestamptz
                        ORDER BY newer.archived_at LIMIT $11::integer
                      ) AS bounded_newer
                    ) >= rules.newer_noncurrent_versions)
                )

            )
            UPDATE storage.bucket_lifecycle_states AS state
            SET claim_id = CASE WHEN eligible_targets.eligible_count = cardinality($5::text[])
                                THEN state.claim_id ELSE NULL END,
                claim_until = CASE WHEN eligible_targets.eligible_count = cardinality($5::text[])
                                   THEN clock_timestamp() + $4::bigint * interval '1 millisecond'
                                   ELSE NULL END,
                next_run_at = clock_timestamp(),
                continuation = $14::jsonb,
                updated_at = clock_timestamp()
            FROM storage.buckets AS bucket, eligible_targets
            WHERE ${LIFECYCLE_CLAIM_IDENTITY}
              AND state.claim_until > clock_timestamp()
              AND bucket.id = state.bucket_id
              AND ${LIFECYCLE_BUCKET_MATCH}
              AND bucket.versioning_status <> 'DISABLED'
              AND bucket.lifecycle_configuration_generation = $3::uuid
            RETURNING state.*
          `,
          values: [
            ...lifecycleClaimIdentityValues(input),
            continuation.generation,
            input.leaseMs,
            batch.versions.map((version) => version.name),
            batch.versions.map((version) => version.version),
            batch.versions.map((version) => version.artifacts.length === 0),
            cutoffs,
            newerCounts,
            timestampParameter(continuation.snapshotAt),
            maximumNewerProbe,
            lockedIds,
            batch.versions.map((version) => version.id),
            JSON.stringify(continuation),
          ],
        },
        signal
      )
    )

    if (!result.rows[0]) return { status: 'fenced' }
    if (!result.rows[0].claim_id) return { status: 'ineligible' }

    // The metadata delete, outbox rows and cursor advance commit together.
    // No new foreign-key reference can be added after this transaction commits.
    const deleted = await serviceDatabase.runQuery('DeleteLifecycleMetadata', (db, signal) =>
      serviceDatabase.query<LifecycleDeletedObjectRow & { id: string }>(
        db,
        { text: 'SELECT * FROM storage.delete_lifecycle_objects($1::uuid[])', values: [lockedIds] },
        signal
      )
    )
    const deletedIds = new Set(deleted.rows.map((row) => row.id))
    const versions = batch.versions.filter((version) => deletedIds.has(version.id))
    const vetoed = batch.versions.length - versions.length
    if (vetoed > 0) {
      logSchema.warning(
        logger,
        '[LifecycleRule] Kept archived versions whose deletion was vetoed',
        {
          type: 'lifecycle-rule',
          tenantId: this.tenantId,
          project: this.tenantId,
          metadata: JSON.stringify({ bucketId: input.bucketId, vetoed }),
        }
      )
    }
    const artifacts = versions.flatMap(({ name, version, artifacts }) =>
      artifacts.length === 0
        ? []
        : lifecycleArtifactKeys(name, version).map((key) => ({
            bucketId: input.bucketId,
            key,
            name,
            version,
          }))
    )
    const next = advanceLifecycleBatch(
      continuation,
      batch,
      lifecycleDeletionCounters(deleted.rows, {
        tenantId: this.tenantId,
        bucketId: input.bucketId,
      })
    )
    const saved = await serviceDatabase.runQuery('SaveLifecycleMetadataDeletions', (db, signal) =>
      serviceDatabase.query<LifecycleStateRow>(
        db,
        {
          text: `WITH outbox AS (
                   INSERT INTO storage.lifecycle_abandoned_artifacts (bucket_id, key, name, version)
                   SELECT $1, artifact.key, artifact.name, artifact.version
                   FROM unnest($5::text[], $6::text[], $7::text[]) AS artifact(key, name, version)
                   ON CONFLICT (bucket_id, key) DO NOTHING
                 )
                 UPDATE storage.bucket_lifecycle_states AS state
                 SET continuation = $3::jsonb,
                     claim_until = clock_timestamp() + $4::bigint * interval '1 millisecond',
                     updated_at = clock_timestamp()
                 WHERE ${LIFECYCLE_CLAIM_IDENTITY}
                 RETURNING state.*`,
          values: [
            ...lifecycleClaimIdentityValues(input),
            JSON.stringify(next),
            input.leaseMs,
            artifacts.map(({ key }) => key),
            artifacts.map(({ name }) => name),
            artifacts.map(({ version }) => version),
          ],
        },
        signal
      )
    )
    if (!saved.rows[0])
      throw new Error('Lifecycle claim disappeared while arming metadata deletions')
    const metadataById = new Map(deleted.rows.map((row) => [row.id, row]))
    return {
      status: 'armed',
      state: mapLifecycleState(saved.rows[0]),
      artifacts,
      deleted: versions.map(({ id, name, version }) => ({
        name,
        version,
        isDeleteMarker: metadataById.get(id)!.is_delete_marker,
        metadata: metadataById.get(id)!.metadata,
      })),
    }
  }

  async listLifecycleAbandonedArtifacts(
    attemptedBefore: string,
    limit: number
  ): Promise<{ bucketId: string; key: string; live: boolean }[]> {
    const serviceDatabase = this.asSuperUser()
    const result = await serviceDatabase.runQuery('ListLifecycleAbandonedArtifacts', (db, signal) =>
      serviceDatabase.query<{ bucket_id: string; key: string; live: boolean }>(
        db,
        {
          text: `
            WITH page AS (
              SELECT bucket_id, key, name, version, attempted_at
              FROM storage.lifecycle_abandoned_artifacts
              WHERE attempted_at < $1::timestamptz
              ORDER BY attempted_at
              LIMIT $2
            ),
            checked AS (
              SELECT page.bucket_id, page.key, page.attempted_at,
                CASE
                  WHEN page.version IS NOT NULL THEN EXISTS (
                    SELECT 1 FROM storage.objects o
                    WHERE o.bucket_id = page.bucket_id
                      AND o.name COLLATE "C" = page.name
                      AND o.version = page.version
                  )
                  ELSE EXISTS (
                    SELECT 1 FROM storage.objects o
                    WHERE o.bucket_id = page.bucket_id
                      AND o.name COLLATE "C" = page.name
                      AND o.version IS NULL
                  )
                END AS live
              FROM page
            ),
            dropped AS (
              DELETE FROM storage.lifecycle_abandoned_artifacts AS artifact
              USING checked
              WHERE checked.live
                AND artifact.bucket_id = checked.bucket_id
                AND artifact.key = checked.key
            )
            SELECT bucket_id, key, live FROM checked ORDER BY attempted_at
          `,
          values: [attemptedBefore, limit],
        },
        signal
      )
    )
    return result.rows.map((row) => ({ bucketId: row.bucket_id, key: row.key, live: row.live }))
  }

  async resolveLifecycleAbandonedArtifacts(
    deleted: { bucketId: string; key: string }[],
    failed: { bucketId: string; key: string }[]
  ): Promise<void> {
    const serviceDatabase = this.asSuperUser()
    await serviceDatabase.runQuery('ResolveLifecycleAbandonedArtifacts', (db, signal) =>
      serviceDatabase.query(
        db,
        {
          text: `
            WITH deleted AS (
              DELETE FROM storage.lifecycle_abandoned_artifacts AS artifact
              USING unnest($1::text[], $2::text[]) AS target(bucket_id, key)
              WHERE artifact.bucket_id = target.bucket_id AND artifact.key = target.key
            )
            UPDATE storage.lifecycle_abandoned_artifacts AS artifact
            SET attempted_at = clock_timestamp()
            FROM unnest($3::text[], $4::text[]) AS target(bucket_id, key)
            WHERE artifact.bucket_id = target.bucket_id AND artifact.key = target.key
          `,
          values: [
            deleted.map((artifact) => artifact.bucketId),
            deleted.map((artifact) => artifact.key),
            failed.map((artifact) => artifact.bucketId),
            failed.map((artifact) => artifact.key),
          ],
        },
        signal
      )
    )
  }

  async releaseLifecycleClaim(input: LifecycleReleaseClaimInput): Promise<boolean> {
    const { continuation } = input
    if (continuation === undefined && input.nextRunAt === null) {
      throw ERRORS.InvalidParameter('lifecycle release without a schedule')
    }
    const result = await this.runQuery('ReleaseLifecycleClaim', (db, signal) =>
      this.query(
        db,
        {
          text: `
            UPDATE storage.bucket_lifecycle_states AS state
            SET continuation = CASE WHEN $6::boolean THEN $3::jsonb ELSE continuation END,
                next_run_at = $4::timestamptz,
                claim_id = NULL,
                claim_until = NULL,
                last_completed_at = clock_timestamp(),
                failure_count = CASE WHEN $5::jsonb IS NOT NULL THEN failure_count + 1 ELSE 0 END,
                last_error = COALESCE($5::jsonb, last_error),
                updated_at = clock_timestamp()
            WHERE ${LIFECYCLE_CLAIM_IDENTITY}
              AND (
                NOT $6::boolean
                OR state.continuation IS NULL
                OR state.continuation @> '{"continuationVersion":1}'::jsonb
              )
          `,
          values: [
            ...lifecycleClaimIdentityValues(input),
            continuation == null ? null : JSON.stringify(continuation),
            input.nextRunAt,
            input.error === undefined ? null : JSON.stringify(input.error),
            continuation !== undefined,
          ],
        },
        signal
      )
    )
    return result.rowCount === 1
  }

  async completeLifecycleRun(
    input: LifecycleCompleteRunInput,
    lastResult: Record<string, unknown>,
    nextRunAt: string
  ): Promise<boolean> {
    if (typeof input.generation !== 'string' || !input.generation) {
      throw ERRORS.InvalidParameter('lifecycle run generation')
    }
    const result = await this.runQuery('CompleteLifecycleRun', (db, signal) =>
      this.query(
        db,
        {
          text: `
            UPDATE storage.bucket_lifecycle_states AS state
            SET continuation = NULL,
                next_run_at = CASE
                  WHEN bucket.lifecycle_configuration_generation = $5::uuid
                    THEN $3::timestamptz
                  ELSE clock_timestamp()
                END,
                claim_id = NULL,
                claim_until = NULL,
                last_completed_at = clock_timestamp(),
                last_success_at = clock_timestamp(),
                last_result = $4::jsonb,
                failure_count = 0,
                last_error = NULL,
                updated_at = clock_timestamp()
            FROM storage.buckets AS bucket
            WHERE ${LIFECYCLE_CLAIM_IDENTITY}
              AND bucket.id = state.bucket_id
              AND (
                state.continuation IS NULL
                OR state.continuation @> '{"continuationVersion":1}'::jsonb
              )
          `,
          values: [
            ...lifecycleClaimIdentityValues(input),
            nextRunAt,
            JSON.stringify(lastResult),
            input.generation,
          ],
        },
        signal
      )
    )
    return result.rowCount === 1
  }
}

function normalizeTimeoutMs(timeoutMs: number | undefined): number | undefined {
  if (timeoutMs === undefined || !Number.isFinite(timeoutMs) || timeoutMs <= 0) {
    return undefined
  }

  return timeoutMs
}

// Static setTimeout callback taking the controller as an argument
// so arming the deadline allocates no closure.
function abortFromTimer(controller: AbortController): void {
  controller.abort()
}

function normalizeSortOrder(sortOrder?: string): 'ASC' | 'DESC' {
  return sortOrder?.toLowerCase() === 'desc' ? 'DESC' : 'ASC'
}

function buildInsert(data: Record<string, unknown>): {
  columns: string
  placeholders: string
  values: unknown[]
} {
  const columns: string[] = []
  const placeholders: string[] = []
  const values: unknown[] = []

  for (const column in data) {
    if (!Object.prototype.hasOwnProperty.call(data, column)) {
      continue
    }

    const value = data[column]
    if (value === undefined) {
      continue
    }

    values.push(value)
    columns.push(quoteIdentifier(column))
    placeholders.push(`$${values.length}`)
  }

  if (values.length === 0) {
    throw ERRORS.NoContentProvided()
  }

  return {
    columns: columns.join(', '),
    placeholders: placeholders.join(', '),
    values,
  }
}

function buildUpdate(data: Record<string, unknown>): {
  setClause: string
  values: unknown[]
} {
  const setClauses: string[] = []
  const values: unknown[] = []

  for (const column in data) {
    if (!Object.prototype.hasOwnProperty.call(data, column)) {
      continue
    }

    const value = data[column]
    if (value === undefined) {
      continue
    }

    values.push(value)
    setClauses.push(`${quoteIdentifier(column)} = $${values.length}`)
  }

  if (values.length === 0) {
    throw ERRORS.NoContentProvided()
  }

  return {
    setClause: setClauses.join(', '),
    values,
  }
}

function buildTupleValues(values: { name: string; version: string }[]): {
  placeholders: string
  values: string[]
} {
  const placeholders: string[] = []
  const queryValues: string[] = []

  for (let index = 0; index < values.length; index++) {
    const { name, version } = values[index]
    placeholders.push(`($${index * 2 + 2}, $${index * 2 + 3})`)
    queryValues.push(name, version)
  }

  return {
    placeholders: placeholders.join(', '),
    values: queryValues,
  }
}

function assertStandardLifecycleBucket(bucket: Bucket | LifecycleBucket): void {
  if (bucket.type !== 'STANDARD') {
    throw ERRORS.LifecycleRequiresStandardBucket()
  }
}

type ReplacedRowColumns = Obj & {
  replaced_id: string | null
  replaced_version: string | null
  replaced_was_marker: boolean | null
  replaced_metadata: Obj['metadata'] | null
}

/**
 * RETURNING columns that describe the row an INSERT ... ON CONFLICT DO UPDATE
 * replaced. A scalar subquery in RETURNING sees the statement's snapshot, so
 * it reads the row as it was before the update and finds nothing for a fresh
 * insert.
 */
function replacedRowColumns(hasVersioning: boolean): string {
  const previous = (column: string) =>
    `(SELECT o.${column} FROM storage.objects o WHERE o.id = storage.objects.id)`
  return [
    `${previous('id')} AS replaced_id`,
    `${previous('version')} AS replaced_version`,
    `${hasVersioning ? previous('is_delete_marker') : 'false'} AS replaced_was_marker`,
    `${previous('metadata')} AS replaced_metadata`,
  ].join(', ')
}

function withReplacedRow(row: ReplacedRowColumns): WrittenObject {
  const { replaced_id, replaced_version, replaced_was_marker, replaced_metadata, ...object } = row
  if (!replaced_id) {
    return object
  }
  return {
    ...object,
    replaced: {
      id: replaced_id,
      version: replaced_version,
      isDeleteMarker: replaced_was_marker === true,
      metadata: replaced_metadata,
    },
  }
}

function objectLockHash(bucketId: string, objectName: string, version?: string): number {
  return hashStringToInt(`${bucketId}/${objectName}${version ? `/${version}` : ''}`)
}

function objectWriteRejected() {
  return ERRORS.AccessDenied('Object write was rejected by a database trigger')
}

function assertStoredIdentity(
  stored: { bucket_id?: string; name?: string; version?: string | null },
  expected: { bucket_id?: string; name?: string; version?: string }
): void {
  if (
    stored.bucket_id !== expected.bucket_id ||
    stored.name !== expected.name ||
    (expected.version !== undefined && stored.version !== expected.version)
  ) {
    throw objectWriteRejected()
  }
}

type PromotedRow = { bucket_id?: string; name: string; archived_at?: string | null }

function assertPromotedRows(promoted: PromotedRow[], bucketId: string, names: string[]): void {
  // A trigger that leaves the row archived or rewrites its key leaves the key without a current version
  for (const row of promoted) {
    if (row.archived_at !== null || row.bucket_id !== bucketId || !names.includes(row.name)) {
      throw objectWriteRejected()
    }
  }
}

function assertObjectWriteCount(actual: number, expected: number): void {
  if (actual < expected) {
    throw objectWriteRejected()
  }
}

function assertLockedCount(locked: number, expected: number): void {
  if (locked !== expected) {
    throw ERRORS.InternalError(
      undefined,
      `Expected ${expected} advisory locks to be acquired, got ${locked}`
    )
  }
}

function lockClause(filters?: FindBucketFilters): string {
  if (filters?.forUpdate) {
    return 'FOR UPDATE'
  }

  if (filters?.forShare) {
    return 'FOR SHARE'
  }

  return ''
}

function objectLockClause(filters?: FindObjectFilters): string {
  const lock = filters?.forUpdate
    ? 'FOR UPDATE'
    : filters?.forShare
      ? 'FOR SHARE'
      : filters?.forKeyShare
        ? 'FOR KEY SHARE'
        : ''

  if (!lock) {
    return ''
  }

  return filters?.noWait ? `${lock} NOWAIT` : lock
}

function mapPgError(error: unknown, context?: string | PgErrorContext): unknown {
  if (error instanceof DatabaseError) {
    return DBError.fromDBError(error, context)
  }

  return error
}

function mapPgErrorWithQueryName(error: unknown, queryName: string): unknown {
  return ensurePgErrorQueryName(mapPgError(error), queryName)
}

function ensurePgErrorQueryName(error: unknown, queryName: string): unknown {
  if (!(error instanceof StorageBackendError) || !(error.originalError instanceof DatabaseError)) {
    return error
  }

  const metadata = error.metadata
  if (!metadata) {
    error.metadata = { queryName }
  } else if (metadata.queryName === undefined) {
    metadata.queryName = queryName
  }

  return error
}

function isPgLockTimeoutError(error: unknown): error is DatabaseError {
  return error instanceof DatabaseError && error.code === '55P03'
}

async function createSavepoint(tnx: DatabaseTransaction, savepoint: string): Promise<void> {
  const query = `SAVEPOINT ${savepoint}`

  try {
    await tnx.query(query)
  } catch (error) {
    throw mapPgTransactionAbortedError(error, query)
  }
}

async function rollbackSavepoint(tnx: DatabaseTransaction, savepoint: string): Promise<void> {
  await tnx.query(`ROLLBACK TO SAVEPOINT ${savepoint}`)
  await tnx.query(`RELEASE SAVEPOINT ${savepoint}`)
}

function mapLifecycleState(row: LifecycleStateRow): LifecycleState {
  return {
    bucketId: row.bucket_id,
    claimId: row.claim_id,
    continuation: row.continuation === null ? null : decodeLifecycleContinuation(row.continuation),
    failureCount: row.failure_count,
  }
}

function lifecycleClaimIdentityValues(input: LifecycleClaimIdentity): unknown[] {
  return [input.bucketId, input.claimId]
}
