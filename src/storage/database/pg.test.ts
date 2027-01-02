import {
  type DatabaseExecutor,
  type DatabaseTransaction,
  PgPoolExecutor,
  PgTenantConnection,
} from '@internal/database'
import * as migrations from '@internal/database/migrations'
import { DBMigration } from '@internal/database/migrations'
import { normalizeRawError } from '@internal/errors'
import { dbQueryPerformance } from '@internal/monitoring/metrics'
import { EventEmitter } from 'events'
import { DatabaseError, type Pool, type PoolClient } from 'pg'
import { vi } from 'vitest'
import { batchOf, newContinuation } from '../../test/utils/lifecycle-continuation'
import type { BucketLifecycleConfiguration, LifecycleBucket } from '../schemas'
import type { Database, PermissionProbeDatabase } from './adapter'
import { DBError } from './errors'
import { escapeLike, StoragePgDB } from './pg'

class TestStoragePgDB extends StoragePgDB {
  runMetricProbe(): Promise<string> {
    return this.runUnscopedQuery('MetricWithoutTenantAttribute', async () => 'ok')
  }

  runScopedMetricProbe(): Promise<string> {
    return this.runQuery('ScopedMetricDuration', async () => 'ok')
  }

  runErrorMappingProbe(): Promise<unknown> {
    return this.runQuery('FindBucketById', (db) => {
      return this.query(db, 'SELECT * FROM storage.buckets WHERE id = $1')
    })
  }

  runUnscopedErrorMappingProbe(): Promise<string> {
    return this.runUnscopedQuery('CreateS3KeysTempTable', async (db) => {
      await db.query('SELECT 1')
      return 'ok'
    })
  }
}

/**
 * Answers a write the way an untouched database would: with the rows that
 * were asked for, so the identity checks see what the statement stored.
 */
function echoWrittenRows(query: { text: string; values: unknown[] }): Record<string, unknown>[] {
  const { text, values } = query

  const insert = text.match(/INSERT INTO storage\.objects \(([^)]*)\)\s+VALUES/)
  if (insert) {
    const columns = insert[1].split(',').map((column) => column.trim().replaceAll('"', ''))
    return [{ id: 'row', ...Object.fromEntries(columns.map((c, i) => [c, values[i]])) }]
  }

  if (/INSERT INTO storage\.objects \(bucket_id, name, version[^)]*\)\s+SELECT/.test(text)) {
    const [bucketId, names, versions] = values as [string, string[], string[]]
    return names.map((name, i) => ({ id: 'row', bucket_id: bucketId, name, version: versions[i] }))
  }

  if (/SET archived_at = NULL/.test(text) && /RETURNING/.test(text)) {
    const [bucketId, names] = values as [string, string | string[]]
    return [names].flat().map((name) => ({ bucket_id: bucketId, name, archived_at: null }))
  }

  return [{ id: 'row' }]
}

function createQueryCaptureStorage(latestMigration?: keyof typeof DBMigration | null | string) {
  const transaction = {
    commit: vi.fn(),
    rollback: vi.fn(),
    isCompleted: vi.fn().mockReturnValue(false),
    query: vi.fn(
      async (query: {
        text: string
        values: unknown[]
      }): Promise<{ rows: Record<string, unknown>[]; rowCount?: number }> => {
        if (typeof (query as unknown) === 'string') {
          return { rows: [], rowCount: 0 }
        }
        const rows = echoWrittenRows(query)
        return { rows, rowCount: rows.length }
      }
    ),
  }
  const createConnection = (role: string): PgTenantConnection =>
    ({
      role,
      getAbortSignal: vi.fn().mockReturnValue(undefined),
      transaction: vi.fn().mockResolvedValue(transaction),
      setScope: vi.fn(),
      asSuperUser: vi.fn(() => superUserConnection),
    }) as unknown as PgTenantConnection
  const superUserConnection = createConnection('service_role')
  const connection = createConnection('authenticated')
  const storage = new StoragePgDB(connection, {
    tenantId: 'column-selection-tenant',
    host: 'localhost',
    latestMigration,
  } as ConstructorParameters<typeof StoragePgDB>[1])

  return { storage, transaction }
}

describe('escapeLike', () => {
  test('escapes SQL wildcard characters', () => {
    expect(escapeLike('%_abc')).toBe('\\%\\_abc')
    expect(escapeLike('a%b_c')).toBe('a\\%b\\_c')
    expect(escapeLike('plain-text')).toBe('plain-text')
  })

  test('escapes backslashes before SQL wildcard characters', () => {
    expect(escapeLike('path\\name')).toBe(String.raw`path\\name`)
    expect(escapeLike(String.raw`a\%b_c`)).toBe(String.raw`a\\\%b\_c`)
  })
})

describe('StoragePgDB listObjectsV2', () => {
  test.each([
    ['list-objects-with-versions', '/', '/', 'photos/2024/'],
    ['list-objects-with-versions', '-', '-', 'photos-2024-'],
    ['list-objects-with-versions', '--', '--', 'photos--2024--'],
    ['list-objects-with-versions', 'U+D7FE', '\uD7FE', 'photos\uD7FE2024\uD7FE'],
    ['list-objects-with-versions', 'U+10FFFE', '\u{10FFFE}', 'photos\u{10FFFE}2024\u{10FFFE}'],
    ['list-objects-with-versions', 'U+D7FF-', '\uD7FF-', 'photos\uD7FF-2024\uD7FF-'],
    ['search-v2-optimised', '/', '/', 'photos/2024/jan/01.jpg'],
    ['search-v2-optimised', '-', '-', 'photos-2024-jan-01.jpg'],
  ])(
    'uses the %s startAfter format with delimiter %s',
    async (migration, _label, delimiter, expected) => {
      const { storage, transaction } = createQueryCaptureStorage(migration)

      await storage.listObjectsV2('bucket', {
        prefix: `photos${delimiter}`,
        delimiter,
        startAfter: `photos${delimiter}2024${delimiter}jan${delimiter}01.jpg`,
        s3Compatible: true,
      })

      const query = transaction.query.mock.calls[0]?.[0]
      expect(query.values[4]).toBe(expected)
    }
  )

  test.each([
    ['U+D7FF', '\uD7FF'],
    [':U+D7FF', ':\uD7FF'],
    ['U+10FFFF', '\u{10FFFF}'],
    [':U+10FFFF', ':\u{10FFFF}'],
  ])(
    'keeps a literal startAfter when delimiter %s cannot be incremented in Postgres',
    async (_label, delimiter) => {
      const { storage, transaction } = createQueryCaptureStorage('list-objects-with-versions')
      const startAfter = `a${delimiter}leaf`

      await storage.listObjectsV2('bucket', {
        prefix: '',
        delimiter,
        startAfter,
        s3Compatible: true,
      })

      const query = transaction.query.mock.calls[0]?.[0]
      expect(query.values[4]).toBe(startAfter)
    }
  )

  test('keeps a literal startAfter when a continuation token is present', async () => {
    const { storage, transaction } = createQueryCaptureStorage('list-objects-with-versions')

    await storage.listObjectsV2('bucket', {
      prefix: 'photos/',
      delimiter: '/',
      nextToken: 'photos/2024/jan.jpg',
      startAfter: 'photos/2024/jan.jpg',
      s3Compatible: true,
    })

    const query = transaction.query.mock.calls[0]?.[0]
    expect(query.values[4]).toBe('photos/2024/jan.jpg')
  })

  test('keeps a literal startAfter for non-S3 listings', async () => {
    const { storage, transaction } = createQueryCaptureStorage('list-objects-with-versions')

    await storage.listObjectsV2('bucket', {
      prefix: 'photos/',
      delimiter: '/',
      startAfter: 'photos/2024/jan.jpg',
      sortBy: { column: 'name', order: 'desc' },
    })

    const query = transaction.query.mock.calls[0]?.[0]
    expect(query.values[4]).toBe('photos/2024/jan.jpg')
  })

  test('keeps the cursor key for exact-match pagination', async () => {
    const { storage, transaction } = createQueryCaptureStorage('list-objects-with-versions')

    await storage.listObjectsV2('bucket', {
      prefix: 'cursor-key',
      nextToken: 'cursor-key',
      exactMatch: true,
      noncurrentVersions: 'include',
    })

    const query = transaction.query.mock.calls[0]?.[0]
    expect(query.text).toContain('name COLLATE "C" = $3')
    expect(query.values[2]).toBe('cursor-key')
  })

  test('keeps timestamp pagination when the cursor timestamp is absent', async () => {
    const { storage, transaction } = createQueryCaptureStorage('list-objects-with-versions')

    await storage.listObjectsV2('bucket', {
      nextToken: 'cursor-name',
      sortBy: { column: 'created_at', order: 'asc' },
    })

    const query = transaction.query.mock.calls[0]?.[0]
    expect(query.text).toContain(
      'ROW(COALESCE(date_trunc(\'milliseconds\', "created_at"), \'epoch\'::timestamptz), name COLLATE "C"'
    )
    expect(query.text).not.toContain('name COLLATE "C" > $3')
    expect(query.values).toEqual(['bucket', 100, null, 'cursor-name'])
  })
})

describe('StoragePgDB findObjectTargets', () => {
  test('resolves a mixed batch as a UNION ALL of per-form subqueries, not an OR', async () => {
    const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')

    await storage.findObjectTargets(
      'bucket',
      { names: ['a.txt'], versions: [{ name: 'b.txt', version: 'v1' }] },
      'id',
      { forUpdate: true }
    )

    const query = transaction.query.mock.calls[0]?.[0]
    expect(query.text).toContain('id IN (SELECT id FROM storage.objects')
    expect(query.text).toContain('UNION ALL')
    expect(query.text).not.toContain(' OR ')
    expect(query.text).toContain('name COLLATE "C" = ANY($2::text[])')
    expect(query.text).toContain(
      '(name COLLATE "C", version) IN (SELECT * FROM unnest($3::text[], $4::text[]))'
    )
    expect(query.text).toContain('ORDER BY name COLLATE "C", version')
    expect(query.values).toEqual(['bucket', ['a.txt'], ['b.txt'], ['v1']])
  })

  test('keeps the direct predicate for a single-form batch', async () => {
    const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')

    await storage.findObjectTargets('bucket', { names: ['a.txt'], versions: [] }, 'id', {
      forUpdate: true,
    })

    const query = transaction.query.mock.calls[0]?.[0]
    expect(query.text).not.toContain('UNION ALL')
    expect(query.text).toContain('name COLLATE "C" = ANY($2::text[])')
  })
})

describe('StoragePgDB listMultipartUploads', () => {
  test.each([
    {
      name: 'continues after the key marker when it is provided alone',
      options: { nextUploadKeyToken: 'key-marker' },
      condition: 'key COLLATE "C" > $2',
      values: ['bucket', 'key-marker', 100],
    },
    {
      name: 'continues after the key and upload markers when both are provided',
      options: {
        nextUploadKeyToken: 'key-marker',
        nextUploadToken: 'upload-marker',
      },
      condition: 'COALESCE((created_at, id COLLATE "C") > (',
      values: ['bucket', 'key-marker', 'upload-marker', 100],
    },
    {
      name: 'ignores an upload marker without a key marker',
      options: { nextUploadToken: 'upload-marker' },
      condition: undefined,
      values: ['bucket', 100],
    },
  ])('$name', async ({ options, condition, values }) => {
    const { storage, transaction } = createQueryCaptureStorage()

    await storage.listMultipartUploads('bucket', options)

    const query = transaction.query.mock.calls[0]?.[0]
    if (condition) {
      expect(query.text).toContain(condition)
    } else {
      expect(query.text).not.toContain('id COLLATE "C" >')
    }
    expect(query.values).toEqual(values)
  })

  test('passes escaped and raw prefixes to the migrated delimiter function', async () => {
    const { storage, transaction } = createQueryCaptureStorage('list-objects-with-versions')

    await storage.listMultipartUploads('bucket', {
      prefix: 'prefix_%\\',
      deltimeter: '/',
    })

    const query = transaction.query.mock.calls[0]?.[0]
    expect(query.text).toContain(
      'storage.list_multipart_uploads_with_delimiter($1,$2,$3,$4,$5,$6,$7)'
    )
    expect(query.values).toEqual([
      'bucket',
      'prefix\\_\\%\\\\',
      '/',
      undefined,
      '',
      '',
      'prefix_%\\',
    ])
  })

  test('keeps the legacy delimiter signature before the migration', async () => {
    const { storage, transaction } = createQueryCaptureStorage('mark-filename-immutable')

    await storage.listMultipartUploads('bucket', {
      prefix: 'prefix_%\\',
      deltimeter: '/',
    })

    const query = transaction.query.mock.calls[0]?.[0]
    expect(query.text).toContain('storage.list_multipart_uploads_with_delimiter($1,$2,$3,$4,$5,$6)')
    expect(query.values).toEqual(['bucket', 'prefix\\_\\%\\\\', '/', undefined, '', ''])
  })
})

describe('StoragePgDB searchObjects', () => {
  test('caps exact-match results at the storage.search limit', async () => {
    const { storage, transaction } = createQueryCaptureStorage('list-objects-with-versions')

    await storage.searchObjects('bucket', 'object.txt', {
      exactMatch: true,
      limit: 2000,
    })

    const query = transaction.query.mock.calls[0]?.[0]
    expect(query.values).toEqual(['bucket', 'object.txt', 1500, 0])
  })
})

describe('StoragePgDB migration context', () => {
  const connection = {} as PgTenantConnection

  test('uses the supplied request migration version', async () => {
    const storage = new StoragePgDB(connection, {
      tenantId: 'tenant-with-request-context',
      host: 'localhost',
      latestMigration: 'search-v2',
    })

    await expect(storage.hasMigration('custom-metadata')).resolves.toBe(true)
    await expect(storage.hasMigration('add-search-v2-sort-support')).resolves.toBe(false)
  })

  test.each([null, 'unknown-migration'])(
    'probes the tenant for an unusable reported migration: %s',
    async (latestMigration) => {
      const tenantHasMigrations = vi
        .spyOn(migrations, 'tenantHasMigrations')
        .mockResolvedValueOnce(true)
      const storage = new StoragePgDB(connection, {
        tenantId: 'tenant-with-unusable-request-context',
        host: 'localhost',
        latestMigration,
      } as ConstructorParameters<typeof StoragePgDB>[1])

      await expect(storage.hasMigration('iceberg-catalog-flag-on-buckets')).resolves.toBe(true)
      expect(tenantHasMigrations).toHaveBeenCalledWith(
        'tenant-with-unusable-request-context',
        'iceberg-catalog-flag-on-buckets'
      )
    }
  )
})

describe('StoragePgDB versioning migration compatibility', () => {
  test('uses name and version as the internal object-list cursor', async () => {
    const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')

    await storage.listObjects('bucket', 'name,version', 1000, undefined, 'deep-key', 'version-0999')

    const query = transaction.query.mock.calls[0]?.[0]
    expect(query.text).toContain(`name COLLATE "C" >= $2`)
    expect(query.text).toContain(`(name COLLATE "C", version) > ($2, $3)`)
    expect(query.text).toContain(`name COLLATE "C" = $2 AND version IS NULL`)
    expect(query.text).toContain(`ORDER BY name COLLATE "C", version`)
    expect(query.values).toEqual(['bucket', 'deep-key', 'version-0999', 1000])
  })

  test('advances to the next name after an internal null-version cursor', async () => {
    const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')

    await storage.listObjects('bucket', 'name,version', 1000, undefined, 'legacy-key', null)

    const query = transaction.query.mock.calls[0]?.[0]
    expect(query.text).toContain(`name COLLATE "C" > $2`)
    expect(query.text).toContain(`ORDER BY name COLLATE "C", version`)
    expect(query.text).not.toContain('version IS NULL')
    expect(query.values).toEqual(['bucket', 'legacy-key', 1000])
  })

  test('uses an exact null-version predicate for legacy delete authorization', async () => {
    const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')

    await storage.deleteObject('bucket', 'legacy-key', null, { skipPromotion: true })

    const query = transaction.query.mock.calls[0]?.[0]
    expect(query.text).toContain('version IS NULL')
    expect(query.values).toEqual(['legacy-key', 'bucket'])
  })

  test('filters internal object lists using versioning options', async () => {
    const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')

    await storage.listObjects('bucket', 'name,version', 1000, undefined, undefined, undefined, {
      noncurrentVersions: 'include',
      deleteMarkers: 'exclude',
    })

    const query = transaction.query.mock.calls[0]?.[0]
    expect(query.text).toContain('NOT is_delete_marker')
    expect(query.text).not.toContain('archived_at IS NULL')
  })

  test('ignores internal object-list versioning options before the migration', async () => {
    const { storage, transaction } = createQueryCaptureStorage('mark-filename-immutable')

    await storage.listObjects('bucket', 'name,version', 1000, undefined, undefined, undefined, {
      noncurrentVersions: 'include',
      deleteMarkers: 'exclude',
    })

    const query = transaction.query.mock.calls[0]?.[0]
    expect(query.text).not.toContain('is_delete_marker')
    expect(query.text).not.toContain('archived_at')
  })

  test('omits versioning columns from upserts before object-versioning-core', async () => {
    const { storage, transaction } = createQueryCaptureStorage('mark-filename-immutable')

    await storage.upsertObject({
      bucket_id: 'bucket',
      name: 'object.txt',
      metadata: null,
      user_metadata: null,
      version: 'v1',
    })

    const query = transaction.query.mock.calls[0]?.[0]
    expect(query.text).not.toContain('is_versioned')
    expect(query.text).not.toContain('is_delete_marker')
    expect(query.text).toContain('ON CONFLICT (name, bucket_id)')
  })

  test('findBucketById uses a shared bucket lock for version-aware object writes', async () => {
    const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
    transaction.query.mockResolvedValueOnce({
      rows: [{ versioning_status: 'ENABLED' }],
      rowCount: 1,
    })

    await expect(
      storage.findBucketById('bucket', 'versioning_status', { forShare: true })
    ).resolves.toEqual({ versioning_status: 'ENABLED' })

    expect(transaction.query.mock.calls[0]?.[0].text).toContain('FOR SHARE')
  })

  test('findBucketById rejects a missing migrated bucket', async () => {
    const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
    transaction.query.mockResolvedValueOnce({ rows: [], rowCount: 0 })

    await expect(storage.findBucketById('missing', 'versioning_status')).rejects.toMatchObject({
      code: 'NoSuchBucket',
    })
  })

  test('does not filter delete markers before object-versioning-core', async () => {
    const { storage, transaction } = createQueryCaptureStorage('mark-filename-immutable')

    await storage.findObject('bucket', 'object.txt', 'id', {
      dontErrorOnEmpty: true,
      excludeDeleteMarkers: true,
    })

    expect(transaction.query.mock.calls[0]?.[0].text).not.toContain('is_delete_marker')
  })

  test('synthesizes requested versioning columns before object-versioning-core', async () => {
    const { storage, transaction } = createQueryCaptureStorage('mark-filename-immutable')

    await storage.findObject(
      'bucket',
      'object.txt',
      'id,archived_at,is_delete_marker,is_versioned',
      { dontErrorOnEmpty: true }
    )

    const query = transaction.query.mock.calls[0]?.[0].text
    expect(query).toContain(
      'SELECT "id", NULL::timestamptz AS "archived_at", false AS "is_delete_marker", false AS "is_versioned"'
    )
  })

  test('filters delete markers without changing selected columns after object-versioning-core', async () => {
    const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')

    await storage.findObject('bucket', 'object.txt', 'id', {
      dontErrorOnEmpty: true,
      excludeDeleteMarkers: true,
    })

    const query = transaction.query.mock.calls[0]?.[0].text
    expect(query).toContain('SELECT "id"')
    expect(query).toContain('is_delete_marker = false')
  })
})

function createTestPermissionFixture() {
  const transaction = {
    commit: vi.fn().mockResolvedValue(undefined),
    rollback: vi.fn().mockResolvedValue(undefined),
  }
  const transactionMock = vi.fn().mockResolvedValue(transaction)
  const connection = {
    role: 'anon',
    transaction: transactionMock,
    setScope: vi.fn().mockResolvedValue(undefined),
  } as unknown as PgTenantConnection
  const storage = new StoragePgDB(connection, {
    tenantId: 'test-permission-tenant',
    host: 'localhost',
  })

  return { connection, storage, transaction, transactionMock }
}

function createNestedTestPermissionFixture() {
  const transaction = {
    commit: vi.fn().mockResolvedValue(undefined),
    rollback: vi.fn().mockResolvedValue(undefined),
    isCompleted: vi.fn().mockReturnValue(false),
    query: vi.fn().mockResolvedValue({ rows: [] }),
  }
  const connection = {
    role: 'anon',
    transaction: vi.fn(),
    setScope: vi.fn().mockResolvedValue(undefined),
  } as unknown as PgTenantConnection
  const storage = new StoragePgDB(connection, {
    tenantId: 'nested-test-permission-tenant',
    host: 'localhost',
    tnx: transaction as unknown as DatabaseTransaction,
  })

  return { connection, storage, transaction }
}

describe('StoragePgDB testPermission', () => {
  test('returns the callback result after rolling back the transaction', async () => {
    const { connection, storage, transaction } = createTestPermissionFixture()

    const result = await storage.testPermission(async (transactionStorage) => {
      expect(transactionStorage).toBeInstanceOf(StoragePgDB)
      expect(transactionStorage).not.toBe(storage)
      return 'allowed'
    })

    expect(result).toBe('allowed')
    expect(connection.transaction).toHaveBeenCalledWith(undefined)
    expect(connection.setScope).toHaveBeenCalledWith(transaction)
    expect(transaction.rollback).toHaveBeenCalledTimes(1)
    expect(transaction.commit).not.toHaveBeenCalled()
  })

  test('rethrows callback failures without wrapping them', async () => {
    const { storage, transaction } = createTestPermissionFixture()
    const error = new Error('permission denied')

    await expect(
      storage.testPermission(async () => {
        throw error
      })
    ).rejects.toBe(error)

    expect(transaction.rollback).toHaveBeenCalledTimes(1)
    expect(transaction.commit).not.toHaveBeenCalled()
  })

  test('keeps concurrent callback results isolated while rollbacks interleave', async () => {
    const {
      storage,
      transaction: firstTransaction,
      transactionMock,
    } = createTestPermissionFixture()
    const firstRollbackStarted = Promise.withResolvers<void>()
    const releaseFirstRollback = Promise.withResolvers<void>()
    const secondTransaction = {
      commit: vi.fn().mockResolvedValue(undefined),
      rollback: vi.fn().mockResolvedValue(undefined),
    }

    firstTransaction.rollback.mockImplementationOnce(async () => {
      firstRollbackStarted.resolve()
      await releaseFirstRollback.promise
      return undefined
    })
    transactionMock.mockResolvedValueOnce(firstTransaction).mockResolvedValueOnce(secondTransaction)

    const firstResult = storage.testPermission(async () => 'first')
    await firstRollbackStarted.promise
    const secondResult = storage.testPermission(async () => 'second')

    await expect(secondResult).resolves.toBe('second')
    releaseFirstRollback.resolve()
    await expect(firstResult).resolves.toBe('first')
    expect(firstTransaction.rollback).toHaveBeenCalledTimes(1)
    expect(secondTransaction.rollback).toHaveBeenCalledTimes(1)
  })

  test('rolls back successful nested permission tests to a savepoint', async () => {
    const { connection, storage, transaction } = createNestedTestPermissionFixture()

    await expect(storage.testPermission(async () => 'allowed')).resolves.toBe('allowed')

    expect(connection.transaction).not.toHaveBeenCalled()
    expect(transaction.query).toHaveBeenCalledTimes(3)
    expect(transaction.query).toHaveBeenNthCalledWith(1, 'SAVEPOINT "storage_pg_query_1"')
    expect(transaction.query).toHaveBeenNthCalledWith(
      2,
      'ROLLBACK TO SAVEPOINT "storage_pg_query_1"'
    )
    expect(transaction.query).toHaveBeenNthCalledWith(3, 'RELEASE SAVEPOINT "storage_pg_query_1"')
    expect(transaction.rollback).not.toHaveBeenCalled()
    expect(transaction.commit).not.toHaveBeenCalled()
  })

  test('rolls back a nested savepoint and rethrows callback failures unchanged', async () => {
    const { connection, storage, transaction } = createNestedTestPermissionFixture()
    const error = new Error('nested permission denied')

    await expect(
      storage.testPermission(async () => {
        throw error
      })
    ).rejects.toBe(error)

    expect(connection.transaction).not.toHaveBeenCalled()
    expect(transaction.query).toHaveBeenCalledTimes(3)
    expect(transaction.query).toHaveBeenNthCalledWith(1, 'SAVEPOINT "storage_pg_query_1"')
    expect(transaction.query).toHaveBeenNthCalledWith(
      2,
      'ROLLBACK TO SAVEPOINT "storage_pg_query_1"'
    )
    expect(transaction.query).toHaveBeenNthCalledWith(3, 'RELEASE SAVEPOINT "storage_pg_query_1"')
    expect(transaction.rollback).not.toHaveBeenCalled()
    expect(transaction.commit).not.toHaveBeenCalled()
  })
})

describe('StoragePgDB permission probe RETURNING projections', () => {
  const upsertData = {
    bucket_id: 'bucket',
    name: 'a.txt',
    owner: undefined,
    metadata: { size: 123 },
    user_metadata: { huge: 'payload' },
    version: 'v1',
  }
  const updateData = { ...upsertData, name: 'b.txt', version: 'v2' }
  const replacedColumnsPattern = /^\*, .*replaced_id/

  async function captureWriteReturnings(
    run: (storage: StoragePgDB) => Promise<unknown>,
    latestMigration: keyof typeof DBMigration = 'unlock-object-versioning'
  ): Promise<string[]> {
    const { storage, transaction } = createQueryCaptureStorage(latestMigration)
    const defaultQuery = transaction.query.getMockImplementation()!
    const returnings: string[] = []

    transaction.query.mockImplementation(async (statement) => {
      if (typeof (statement as unknown) !== 'string') {
        const { text } = statement
        if (text.includes('WITH archived AS')) {
          return { rows: [{ expected: 0, actual: 0 }], rowCount: 1 }
        }
        const match = text.match(/RETURNING\s+([^\n]+)/)
        if (match) {
          returnings.push(match[1].trim())
        }
        if (text.includes('AS selected_count')) {
          return {
            rows: [
              { selected_count: 1, id: 'row', bucket_id: 'bucket', name: 'b.txt', version: 'v2' },
            ],
            rowCount: 1,
          }
        }
        if (text.includes('FROM storage.buckets')) {
          return { rows: [{ versioning_status: 'ENABLED' }], rowCount: 1 }
        }
      }
      return defaultQuery(statement)
    })

    await run(storage)
    return returnings
  }

  test.each<{
    name: string
    runProbe: (storage: StoragePgDB) => Promise<unknown>
    runCommitted: (storage: StoragePgDB) => Promise<unknown>
    probeReturning: string
    committedReturning: string | RegExp
  }>([
    {
      name: 'upsertObject (currentVersion inside testPermission vs committed)',
      runProbe: (s) =>
        s.testPermission((db) => db.upsertObject(upsertData, { currentVersion: true })),
      runCommitted: (s) => s.upsertObject(upsertData, { versioningStatus: 'DISABLED' }),
      probeReturning: 'bucket_id, name, version',
      committedReturning: replacedColumnsPattern,
    },
    {
      name: 'upsertObject (plain upsert inside testPermission vs committed)',
      runProbe: (s) =>
        s.testPermission((db) => db.upsertObject(upsertData, { versioningStatus: 'DISABLED' })),
      runCommitted: (s) => s.upsertObject(upsertData, { versioningStatus: 'DISABLED' }),
      probeReturning: 'bucket_id, name, version',
      committedReturning: replacedColumnsPattern,
    },
    {
      name: 'upsertObject (versioned ENABLED)',
      runProbe: (s) =>
        s.testPermission((db) =>
          db.asSuperUser().upsertObject(upsertData, { versioningStatus: 'ENABLED' })
        ),
      runCommitted: (s) => s.upsertObject(upsertData, { versioningStatus: 'ENABLED' }),
      probeReturning: 'bucket_id, name, version',
      committedReturning: '*',
    },
    {
      name: 'upsertObject (versioned SUSPENDED)',
      runProbe: (s) =>
        s.testPermission((db) =>
          db.asSuperUser().upsertObject(upsertData, { versioningStatus: 'SUSPENDED' })
        ),
      runCommitted: (s) => s.upsertObject(upsertData, { versioningStatus: 'SUSPENDED' }),
      probeReturning: 'bucket_id, name, version',
      committedReturning: replacedColumnsPattern,
    },
    {
      name: 'updateObject (always identity columns)',
      runProbe: (s) => s.testPermission((db) => db.updateObject('bucket', 'a.txt', updateData)),
      runCommitted: (s) => s.updateObject('bucket', 'a.txt', updateData),
      probeReturning: 'id, bucket_id, name, version',
      committedReturning: 'id, bucket_id, name, version',
    },
    {
      name: 'deleteObject (hard delete, skipPromotion)',
      runProbe: (s) =>
        s.testPermission((db) => db.deleteObject('bucket', 'a.txt', 'v1', { skipPromotion: true })),
      runCommitted: (s) => s.deleteObject('bucket', 'a.txt', 'v1', { skipPromotion: true }),
      probeReturning: 'name, version',
      committedReturning: '*',
    },
    {
      name: 'deleteObject (hard delete, promotion enabled)',
      runProbe: (s) => s.testPermission((db) => db.deleteObject('bucket', 'a.txt', 'v1')),
      runCommitted: (s) => s.deleteObject('bucket', 'a.txt', 'v1'),
      probeReturning: 'name, version, archived_at',
      committedReturning: '*',
    },
    {
      name: 'deleteObject (versioned delete marker, ENABLED)',
      runProbe: (s) =>
        s.testPermission((db) =>
          db
            .asSuperUser()
            .deleteObject('bucket', 'missing.txt', undefined, { versioningStatus: 'ENABLED' })
        ),
      runCommitted: (s) =>
        s.deleteObject('bucket', 'missing.txt', undefined, { versioningStatus: 'ENABLED' }),
      probeReturning: 'bucket_id, name, version',
      committedReturning: '*',
    },
    {
      name: 'deleteObject (versioned delete marker, SUSPENDED)',
      runProbe: (s) =>
        s.testPermission((db) =>
          db
            .asSuperUser()
            .deleteObject('bucket', 'missing.txt', undefined, { versioningStatus: 'SUSPENDED' })
        ),
      runCommitted: (s) =>
        s.deleteObject('bucket', 'missing.txt', undefined, { versioningStatus: 'SUSPENDED' }),
      probeReturning: 'bucket_id, name, version',
      committedReturning: replacedColumnsPattern,
    },
    {
      name: 'deleteObjects (by name, skipDeleteMarkers)',
      runProbe: (s) =>
        s.testPermission((db) =>
          db.deleteObjects('bucket', ['a.txt', 'b.txt'], 'name', { skipDeleteMarkers: true })
        ),
      runCommitted: (s) =>
        s.deleteObjects('bucket', ['a.txt', 'b.txt'], 'name', { skipDeleteMarkers: true }),
      probeReturning: 'name',
      committedReturning: '*',
    },
    {
      name: 'deleteObjects (by id)',
      runProbe: (s) => s.testPermission((db) => db.deleteObjects('bucket', ['id-1'], 'id')),
      runCommitted: (s) => s.deleteObjects('bucket', ['id-1'], 'id'),
      probeReturning: '"id", name',
      committedReturning: '*',
    },
    {
      name: 'deleteObjects (versioned delete markers, ENABLED)',
      runProbe: (s) =>
        s.testPermission((db) =>
          db.asSuperUser().deleteObjects('bucket', ['missing-a.txt', 'missing-b.txt'], 'name', {
            versioningStatus: 'ENABLED',
          })
        ),
      runCommitted: (s) =>
        s.deleteObjects('bucket', ['missing-a.txt', 'missing-b.txt'], 'name', {
          versioningStatus: 'ENABLED',
        }),
      probeReturning: 'bucket_id, name, version',
      committedReturning: '*',
    },
    {
      name: 'deleteObjects (versioned delete markers, SUSPENDED)',
      runProbe: (s) =>
        s.testPermission((db) =>
          db.asSuperUser().deleteObjects('bucket', ['missing-a.txt', 'missing-b.txt'], 'name', {
            versioningStatus: 'SUSPENDED',
          })
        ),
      runCommitted: (s) =>
        s.deleteObjects('bucket', ['missing-a.txt', 'missing-b.txt'], 'name', {
          versioningStatus: 'SUSPENDED',
        }),
      probeReturning: 'bucket_id, name, version',
      committedReturning: replacedColumnsPattern,
    },
    {
      name: 'deleteObjectVersions (skipPromotion)',
      runProbe: (s) =>
        s.testPermission((db) =>
          db.deleteObjectVersions('bucket', [{ name: 'a.txt', version: 'v1' }], {
            skipPromotion: true,
          })
        ),
      runCommitted: (s) =>
        s.deleteObjectVersions('bucket', [{ name: 'a.txt', version: 'v1' }], {
          skipPromotion: true,
        }),
      probeReturning: 'name, version',
      committedReturning: '*',
    },
    {
      name: 'deleteObjectVersions (promotion enabled)',
      runProbe: (s) =>
        s.testPermission((db) =>
          db.deleteObjectVersions('bucket', [{ name: 'a.txt', version: 'v1' }])
        ),
      runCommitted: (s) => s.deleteObjectVersions('bucket', [{ name: 'a.txt', version: 'v1' }]),
      probeReturning: 'name, version, archived_at',
      committedReturning: '*',
    },
  ])('$name', async ({ runProbe, runCommitted, probeReturning, committedReturning }) => {
    expect(await captureWriteReturnings(runProbe)).toEqual([probeReturning])
    expect(await captureWriteReturnings(runCommitted)).toEqual([
      committedReturning instanceof RegExp
        ? expect.stringMatching(committedReturning)
        : committedReturning,
    ])
  })

  test('omits archived_at from delete probe projections before object-versioning-core', async () => {
    const returnings = await captureWriteReturnings(
      (storage) =>
        storage.testPermission(async (probeDb) => {
          await probeDb.deleteObject('bucket', 'a.txt', 'v1')
          await probeDb.deleteObjectVersions('bucket', [{ name: 'a.txt', version: 'v1' }])
        }),
      'custom-metadata'
    )

    expect(returnings).toEqual(['name, version', 'name, version'])
  })

  test('preserves probe trimming across nested transactions and withLockedVersioningStatus without leaking', async () => {
    const returnings = await captureWriteReturnings((storage) =>
      storage.asSuperUser().withTransaction(async (superUserDb) => {
        await superUserDb.asCaller().testPermission(async (probeDb) => {
          await probeDb.testPermission((nestedProbeDb) => {
            expect(nestedProbeDb).toBeInstanceOf(StoragePgDB)
            return nestedProbeDb.deleteObject('bucket', 'missing.txt')
          })
        })
        await superUserDb.deleteObjects('bucket', ['a.txt'], 'name', { skipDeleteMarkers: true })
      })
    )

    expect(returnings).toEqual(['bucket_id, name, version', '*'])
  })

  test('enforces narrow PermissionProbeDatabase types at compile time', async () => {
    const { storage } = createQueryCaptureStorage('unlock-object-versioning')
    const fullDb: Database = storage

    // @ts-expect-error full Database must not be assignable to PermissionProbeDatabase
    const asProbe: PermissionProbeDatabase = fullDb
    void asProbe

    // @ts-expect-error currentVersion probe option is only accepted on PermissionProbeDatabase
    const offProbeUpsert = () => fullDb.upsertObject(upsertData, { currentVersion: true })
    void offProbeUpsert

    await storage.testPermission(async (probeDb) => {
      // @ts-expect-error probe handle must not widen back to Database
      const widened: Database = probeDb
      void widened

      // @ts-expect-error role-switched probe handle must not widen back to Database
      const widenedSuper: Database = probeDb.asSuperUser()
      void widenedSuper

      const upserted = await probeDb.upsertObject(upsertData, { currentVersion: true })
      void upserted.bucket_id
      void upserted.name
      void upserted.version
      // @ts-expect-error metadata is not projected on probe upserts
      void upserted.metadata
      // @ts-expect-error replaced is not projected on probe upserts
      void upserted.replaced

      const { deleted } = await probeDb.deleteObject('bucket', 'a.txt', 'v1', {
        skipPromotion: true,
      })
      void deleted?.name
      void deleted?.version
      // @ts-expect-error metadata is not projected on probe deletes
      void deleted?.metadata

      const plainDeleted = await probeDb.deleteObjects('bucket', ['a.txt'], 'name', {
        skipDeleteMarkers: true,
      })
      void plainDeleted[0]?.name
      // @ts-expect-error version is not projected on hard-delete probes
      void plainDeleted[0]?.version

      const unversionedDeleted = await probeDb.deleteObjects('bucket', ['a.txt'], 'name')
      void unversionedDeleted[0]?.name
      // @ts-expect-error version is not guaranteed without ENABLED/SUSPENDED versioningStatus
      void unversionedDeleted[0]?.version

      const markers = await probeDb
        .asSuperUser()
        .deleteObjects('bucket', ['missing.txt'], 'name', { versioningStatus: 'ENABLED' })
      void markers[0]?.bucket_id
      void markers[0]?.name
      void markers[0]?.version
      // @ts-expect-error metadata is not projected on marker probes
      void markers[0]?.metadata

      const { deleted: versionedDeleted } = await probeDb.deleteObjectVersions(
        'bucket',
        [{ name: 'a.txt', version: 'v1' }],
        { skipPromotion: true }
      )
      void versionedDeleted[0]?.name
      void versionedDeleted[0]?.version
      // @ts-expect-error metadata is not projected on versioned delete probes
      void versionedDeleted[0]?.metadata
    })

    // @ts-expect-error testPermission callback must not accept full Database
    const invalidCallback = () => storage.testPermission((_db: Database) => undefined)
    void invalidCallback
  })
})

function createScopeTrackingFixture() {
  const log: string[] = []
  const savepointStatements: string[] = []
  const transaction = {
    commit: vi.fn(async () => {
      log.push('COMMIT')
    }),
    rollback: vi.fn(async () => {
      log.push('ROLLBACK')
    }),
    isCompleted: vi.fn().mockReturnValue(false),
    query: vi.fn(async (statement: string | { text: string }) => {
      const text = (typeof statement === 'string' ? statement : statement.text).trim()
      if (text.includes('SAVEPOINT')) {
        savepointStatements.push(text)
      }
      if (text.startsWith('ROLLBACK TO SAVEPOINT')) {
        log.push('ROLLBACK TO SAVEPOINT')
      } else if (text.startsWith('RELEASE SAVEPOINT')) {
        log.push('RELEASE SAVEPOINT')
      } else if (text.startsWith('SAVEPOINT')) {
        log.push('SAVEPOINT')
      } else {
        log.push('QUERY')
      }
      return { rows: [], rowCount: 0 }
    }),
  }
  const createConnection = (
    role: string,
    userPayload?: { role?: string; sub?: string }
  ): PgTenantConnection =>
    ({
      role,
      userPayload,
      getAbortSignal: vi.fn().mockReturnValue(undefined),
      transaction: vi.fn(async () => {
        log.push('BEGIN')
        return transaction
      }),
      setScope: vi.fn(async () => {
        log.push(`SCOPE ${role}${userPayload?.sub ? `:${userPayload.sub}` : ''}`)
      }),
      asSuperUser: vi.fn(() => createConnection('service_role')),
      asUser: vi.fn((user: { payload: { role?: string; sub?: string } }) =>
        createConnection(user.payload.role || 'anon', user.payload)
      ),
    }) as unknown as PgTenantConnection
  const storage = new StoragePgDB(createConnection('authenticated'), {
    tenantId: 'scope-tracking-tenant',
    host: 'localhost',
    latestMigration: 'unlock-object-versioning',
  })
  const probe = (db: Pick<StoragePgDB, 'findBucketById'>) =>
    db.findBucketById('bucket', 'id', { dontErrorOnEmpty: true })

  return { log, probe, savepointStatements, storage }
}

describe('StoragePgDB batched lookups and status hints', () => {
  test('findBucketsById reads every bucket in id order with the requested lock', async () => {
    const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
    transaction.query.mockResolvedValueOnce({
      rows: [
        { id: 'a', versioning_status: 'ENABLED' },
        { id: 'b', versioning_status: 'DISABLED' },
      ],
      rowCount: 2,
    })

    await expect(
      storage.findBucketsById(['b', 'a', 'b'], 'id,versioning_status', { forShare: true })
    ).resolves.toEqual([
      { id: 'a', versioning_status: 'ENABLED' },
      { id: 'b', versioning_status: 'DISABLED' },
    ])

    const query = transaction.query.mock.calls[0]?.[0] as { text: string; values: unknown[] }
    expect(query.text).toMatch(/WHERE id = ANY\(\$1::text\[\]\)\s+ORDER BY id\s+FOR SHARE/)
    expect(query.values).toEqual([['b', 'a']])
  })

  test('findBucketsById reports the first missing bucket', async () => {
    const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
    transaction.query.mockResolvedValueOnce({ rows: [{ id: 'b' }], rowCount: 1 })

    await expect(storage.findBucketsById(['a', 'b'], 'id')).rejects.toMatchObject({
      code: 'NoSuchBucket',
    })
  })

  test('findBucketsById tolerates missing buckets when asked to', async () => {
    const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
    transaction.query.mockResolvedValueOnce({ rows: [], rowCount: 0 })

    await expect(storage.findBucketsById(['a'], 'id', { dontErrorOnEmpty: true })).resolves.toEqual(
      []
    )
    await expect(storage.findBucketsById([], 'id')).resolves.toEqual([])
    expect(transaction.query).toHaveBeenCalledTimes(1)
  })

  test('findObjectTargets combines current-name and exact-version targets in one locking read', async () => {
    const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')

    await storage.findObjectTargets(
      'bucket',
      {
        names: ['b.txt', 'a.txt', 'a.txt'],
        versions: [
          { name: 'c.txt', version: 'v1' },
          { name: 'c.txt', version: 'v1' },
          { name: 'd.txt', version: 'v2' },
        ],
      },
      'name,version',
      { forUpdate: true }
    )

    const query = transaction.query.mock.calls[0]?.[0] as { text: string; values: unknown[] }
    expect(query.text).toContain(`(name COLLATE "C" = ANY($2::text[]) AND archived_at IS NULL)`)
    expect(query.text).toContain(
      `(name COLLATE "C", version) IN (SELECT * FROM unnest($3::text[], $4::text[]))`
    )
    expect(query.text).toMatch(/ORDER BY name COLLATE "C", version\s+FOR UPDATE/)
    expect(query.values).toEqual(['bucket', ['b.txt', 'a.txt'], ['c.txt', 'd.txt'], ['v1', 'v2']])
  })

  test('findObjectTargets only emits the predicate for the target form it was given', async () => {
    const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')

    await storage.findObjectTargets('bucket', { names: ['a.txt'], versions: [] }, 'id')
    await storage.findObjectTargets(
      'bucket',
      { names: [], versions: [{ name: 'a.txt', version: 'v1' }] },
      'id'
    )
    await storage.findObjectTargets('bucket', { names: [], versions: [] }, 'id')

    const [namesOnly, versionsOnly] = transaction.query.mock.calls.map(
      (call) => call[0] as { text: string; values: unknown[] }
    )
    expect(namesOnly.text).not.toContain('unnest')
    expect(namesOnly.text).not.toContain('ORDER BY')
    expect(namesOnly.values).toEqual(['bucket', ['a.txt']])
    expect(versionsOnly.text).not.toContain('= ANY(')
    expect(versionsOnly.text).toContain('unnest($2::text[], $3::text[])')
    expect(versionsOnly.values).toEqual(['bucket', ['a.txt'], ['v1']])
    expect(transaction.query).toHaveBeenCalledTimes(2)
  })

  test('findObjectTargets does not filter on archived_at before the versioning schema', async () => {
    const { storage, transaction } = createQueryCaptureStorage('iceberg-catalog-flag-on-buckets')

    await storage.findObjectTargets('bucket', { names: ['a.txt'], versions: [] }, 'id')

    const query = transaction.query.mock.calls[0]?.[0] as { text: string }
    expect(query.text).not.toContain('archived_at')
  })

  test.each([
    ['ENABLED', /UPDATE storage\.objects SET archived_at = clock_timestamp\(\)/],
    ['SUSPENDED', /UPDATE storage\.objects SET archived_at = clock_timestamp\(\)/],
    ['DISABLED', /INSERT INTO storage\.objects/],
  ] as const)(
    'upsertObject with a %s status hint skips the bucket status lock',
    async (status, firstStatement) => {
      const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')

      await storage.upsertObject(
        {
          bucket_id: 'bucket',
          name: 'a.txt',
          version: 'v1',
          owner: undefined,
          metadata: null,
          user_metadata: null,
        },
        { versioningStatus: status }
      )

      const statements = transaction.query.mock.calls.map((call) => {
        const statement = call[0] as string | { text: string }
        return (typeof statement === 'string' ? statement : statement.text).replace(/\s+/g, ' ')
      })
      expect(statements.some((text) => text.includes('storage.buckets'))).toBe(false)
      expect(statements[0]).toMatch(firstStatement)
    }
  )

  test.each(['ENABLED', 'DISABLED'] as const)(
    'deleteObjects with a %s status hint skips the bucket status lock',
    async (status) => {
      const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')

      await storage.deleteObjects('bucket', ['a.txt'], 'name', { versioningStatus: status })

      const statements = transaction.query.mock.calls.map((call) => {
        const statement = call[0] as string | { text: string }
        return (typeof statement === 'string' ? statement : statement.text).replace(/\s+/g, ' ')
      })
      expect(statements.some((text) => text.includes('storage.buckets'))).toBe(false)
      if (status === 'ENABLED') {
        expect(statements[0]).toContain(
          'UPDATE storage.objects SET archived_at = clock_timestamp()'
        )
        expect(statements[1]).toContain('INSERT INTO storage.objects')
      } else {
        expect(statements[0]).toContain('DELETE FROM storage.objects')
      }
    }
  )

  test('deleteObject with a status hint writes the delete marker without reading the bucket', async () => {
    const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')

    await storage.deleteObject('bucket', 'a.txt', undefined, { versioningStatus: 'ENABLED' })

    const statements = transaction.query.mock.calls.map((call) => {
      const statement = call[0] as string | { text: string }
      return (typeof statement === 'string' ? statement : statement.text).replace(/\s+/g, ' ')
    })
    expect(statements.some((text) => text.includes('storage.buckets'))).toBe(false)
    expect(statements[0]).toContain('UPDATE storage.objects SET archived_at = clock_timestamp()')
    expect(statements[1]).toContain('INSERT INTO storage.objects')
  })

  describe('writes skipped by a BEFORE row trigger', () => {
    const deniedByTrigger = {
      code: 'AccessDenied',
      httpStatusCode: 403,
      message: 'Object write was rejected by a database trigger',
    }

    test.each([
      { versioningStatus: 'DISABLED' },
      { versioningStatus: 'ENABLED' },
      { versioningStatus: 'SUSPENDED' },
      { versioningStatus: 'DISABLED', currentVersion: true },
    ] as const)(
      'upsertObject is denied and rolled back when no row is returned: %o',
      async (options) => {
        const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
        transaction.query.mockResolvedValue({ rows: [], rowCount: 0 })
        if (options.versioningStatus !== 'DISABLED') {
          transaction.query.mockResolvedValueOnce({ rows: [{ expected: 1, actual: 1 }] })
        }

        await expect(
          storage.upsertObject(
            { bucket_id: 'bucket', name: 'a.txt', owner: undefined, metadata: {}, version: 'v1' },
            options
          )
        ).rejects.toMatchObject(deniedByTrigger)
        expect(transaction.rollback).toHaveBeenCalled()
        expect(transaction.commit).not.toHaveBeenCalled()
      }
    )

    describe('archiving the current version before a versioned write', () => {
      const archiveStatement = (transaction: { query: { mock: { calls: unknown[][] } } }) =>
        transaction.query.mock.calls[0]?.[0] as { text: string; values: unknown[] }

      test.each([
        { versioningStatus: 'ENABLED', filtersVersioned: false },
        { versioningStatus: 'SUSPENDED', filtersVersioned: true },
      ] as const)(
        'upsertObject archives one name for a $versioningStatus bucket',
        async ({ versioningStatus, filtersVersioned }) => {
          const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
          transaction.query.mockResolvedValueOnce({ rows: [{ expected: 1, actual: 1 }] })

          await storage.upsertObject(
            { bucket_id: 'bucket', name: 'a.txt', owner: undefined, metadata: {}, version: 'v1' },
            { versioningStatus }
          )

          const archive = archiveStatement(transaction)
          expect(archive.text).toContain('WITH archived AS')
          expect(archive.text).toContain('name COLLATE "C" = ANY($2::text[])')
          expect(archive.text.includes('AND is_versioned')).toBe(filtersVersioned)
          expect(archive.values).toEqual(['bucket', ['a.txt']])
          expect(transaction.query.mock.calls[1]?.[0].text).toContain('INSERT INTO storage.objects')
          expect(transaction.commit).toHaveBeenCalled()
        }
      )

      test('upsertObject does not archive anything for a DISABLED bucket', async () => {
        const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')

        await storage.upsertObject(
          { bucket_id: 'bucket', name: 'a.txt', owner: undefined, metadata: {}, version: 'v1' },
          { versioningStatus: 'DISABLED' }
        )

        expect(archiveStatement(transaction).text).toContain('INSERT INTO storage.objects')
        expect(transaction.query).toHaveBeenCalledTimes(1)
      })

      test.each(['ENABLED', 'SUSPENDED'] as const)(
        'upsertObject writes a new key with no current version on a %s bucket',
        async (versioningStatus) => {
          const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
          transaction.query.mockResolvedValueOnce({ rows: [{ expected: 0, actual: 0 }] })

          await expect(
            storage.upsertObject(
              { bucket_id: 'bucket', name: 'a.txt', owner: undefined, metadata: {}, version: 'v1' },
              { versioningStatus }
            )
          ).resolves.toBeDefined()
          expect(transaction.query).toHaveBeenCalledTimes(2)
          expect(transaction.commit).toHaveBeenCalled()
        }
      )

      test('deleteObject is denied before inserting when the archive update is skipped', async () => {
        const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
        transaction.query.mockResolvedValueOnce({ rows: [{ expected: 1, actual: 0 }] })

        await expect(
          storage.deleteObject('bucket', 'a.txt', undefined, { versioningStatus: 'ENABLED' })
        ).rejects.toMatchObject(deniedByTrigger)
        expect(transaction.query).toHaveBeenCalledTimes(1)
        expect(transaction.rollback).toHaveBeenCalled()
      })

      test.each([
        { versioningStatus: 'ENABLED', filtersVersioned: false },
        { versioningStatus: 'SUSPENDED', filtersVersioned: true },
      ] as const)(
        'deleteObjects archives each unique name once for a $versioningStatus bucket',
        async ({ versioningStatus, filtersVersioned }) => {
          const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
          transaction.query.mockResolvedValueOnce({ rows: [{ expected: 1, actual: 1 }] })

          await storage.deleteObjects('bucket', ['a.txt', 'a.txt', 'b.txt'], 'name', {
            versioningStatus,
          })

          const archive = archiveStatement(transaction)
          expect(archive.values).toEqual(['bucket', ['a.txt', 'b.txt']])
          expect(archive.text.includes('AND is_versioned')).toBe(filtersVersioned)
          expect(transaction.commit).toHaveBeenCalled()
        }
      )
    })

    test.each(['ENABLED', 'SUSPENDED'] as const)(
      'upsertObject is denied before inserting when the %s archive update is skipped',
      async (versioningStatus) => {
        const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
        transaction.query.mockResolvedValueOnce({ rows: [{ expected: 1, actual: 0 }] })

        await expect(
          storage.upsertObject(
            { bucket_id: 'bucket', name: 'a.txt', owner: undefined, metadata: {}, version: 'v1' },
            { versioningStatus }
          )
        ).rejects.toMatchObject(deniedByTrigger)
        expect(transaction.query).toHaveBeenCalledTimes(1)
        expect(transaction.rollback).toHaveBeenCalled()
        expect(transaction.commit).not.toHaveBeenCalled()
      }
    )

    test.each(['ENABLED', 'SUSPENDED'] as const)(
      'deleteObjects is denied before inserting when a %s archive update is skipped',
      async (versioningStatus) => {
        const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
        transaction.query.mockResolvedValueOnce({ rows: [{ expected: 2, actual: 1 }] })

        await expect(
          storage.deleteObjects('bucket', ['a.txt', 'b.txt'], 'name', { versioningStatus })
        ).rejects.toMatchObject(deniedByTrigger)
        expect(transaction.query).toHaveBeenCalledTimes(1)
        expect(transaction.rollback).toHaveBeenCalled()
        expect(transaction.commit).not.toHaveBeenCalled()
      }
    )

    test.each(['ENABLED', 'SUSPENDED'] as const)(
      'deleteObjects is denied and rolled back when a %s delete marker is skipped',
      async (versioningStatus) => {
        const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
        transaction.query.mockResolvedValue({ rows: [{ id: 'row' }], rowCount: 1 })

        await expect(
          storage.deleteObjects('bucket', ['a.txt', 'b.txt'], 'name', { versioningStatus })
        ).rejects.toMatchObject(deniedByTrigger)
        expect(transaction.rollback).toHaveBeenCalled()
        expect(transaction.commit).not.toHaveBeenCalled()
      }
    )

    test('createObject is denied and rolled back when the insert affects no rows', async () => {
      const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
      transaction.query.mockResolvedValue({ rows: [], rowCount: 0 })

      await expect(
        storage.createObject({
          bucket_id: 'bucket',
          name: 'a.txt',
          owner: undefined,
          metadata: {},
          version: 'v1',
          user_metadata: null,
        })
      ).rejects.toMatchObject(deniedByTrigger)
      expect(transaction.rollback).toHaveBeenCalled()
      expect(transaction.commit).not.toHaveBeenCalled()
    })

    describe('updateObject with no row updated', () => {
      const data = {
        name: 'b.txt',
        bucket_id: 'bucket',
        owner: undefined,
        metadata: {},
        user_metadata: null,
        version: 'v2',
      }

      const stored = { id: 'row', bucket_id: 'bucket', name: 'b.txt', version: 'v2' }

      function setup(row: Record<string, unknown>) {
        const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
        transaction.query.mockResolvedValueOnce({ rows: [row], rowCount: 1 })
        return { storage, transaction }
      }

      test('is denied and rolled back when the row was selected but the update was skipped', async () => {
        const { storage, transaction } = setup({ selected_count: 1, id: null })

        await expect(storage.updateObject('bucket', 'a.txt', data)).rejects.toMatchObject(
          deniedByTrigger
        )
        expect(transaction.rollback).toHaveBeenCalled()
        expect(transaction.commit).not.toHaveBeenCalled()
      })

      test('is not found when the caller could not select the row', async () => {
        const { storage } = setup({ selected_count: 0, id: null })

        await expect(storage.updateObject('bucket', 'a.txt', data)).rejects.toMatchObject({
          code: 'NoSuchKey',
        })
      })

      test('returns the updated row without the selected count', async () => {
        const { storage } = setup({ selected_count: 1, ...stored })

        const object = await storage.updateObject('bucket', 'a.txt', data)

        expect(object).toEqual(stored)
      })

      test.each([
        ['name', { name: 'a.txt' }],
        ['bucket', { bucket_id: 'other' }],
        ['version', { version: 'v1' }],
      ])(
        'is denied and rolled back when the stored %s differs from the requested one',
        async (_, changed) => {
          const { storage, transaction } = setup({ selected_count: 1, ...stored, ...changed })

          await expect(storage.updateObject('bucket', 'a.txt', data)).rejects.toMatchObject(
            deniedByTrigger
          )
          expect(transaction.rollback).toHaveBeenCalled()
          expect(transaction.commit).not.toHaveBeenCalled()
        }
      )

      test('selects and updates the same current row in one statement as the caller', async () => {
        const { storage, transaction } = setup({ selected_count: 1, ...stored })

        await storage.updateObject('bucket', 'a.txt', data)

        expect(transaction.query).toHaveBeenCalledTimes(1)
        const query = transaction.query.mock.calls[0][0] as { text: string; values: unknown[] }
        expect(query.text).toContain('FOR UPDATE')
        expect(query.text).toContain('UPDATE storage.objects')
        expect(query.text.match(/archived_at IS NULL/g)).toHaveLength(2)
      })

      test('targets the source version in both parts of the statement', async () => {
        const { storage, transaction } = setup({ selected_count: 1, ...stored })

        await storage.updateObject('bucket', 'a.txt', data, 'v1')

        const query = transaction.query.mock.calls[0][0] as { text: string; values: unknown[] }
        expect(query.text.match(/version = \$/g)).toHaveLength(2)
        expect(query.values).toContain('v1')
      })
    })

    test('createObject returns the object when the insert succeeds', async () => {
      const { storage } = createQueryCaptureStorage('unlock-object-versioning')

      await expect(
        storage.createObject({
          bucket_id: 'bucket',
          name: 'a.txt',
          owner: undefined,
          metadata: {},
          version: 'v1',
          user_metadata: null,
        })
      ).resolves.toMatchObject({ name: 'a.txt', bucket_id: 'bucket' })
    })
  })

  test('deleteObject records the deleting owner on the delete marker it writes', async () => {
    const owner = '2f9b0c1e-0d5a-4f5e-9d7a-3c1f8b2a6e41'
    const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')

    await storage.deleteObject('bucket', 'a.txt', undefined, { versioningStatus: 'ENABLED', owner })

    const insert = transaction.query.mock.calls[1]?.[0] as { text: string; values: unknown[] }
    expect(insert.text).toContain('INSERT INTO storage.objects')
    expect(insert.text).toMatch(/"owner"/)
    expect(insert.text).toMatch(/"owner_id"/)
    expect(insert.values).toEqual(expect.arrayContaining([owner]))
    expect(insert.values.filter((value) => value === owner)).toHaveLength(2)
  })

  test.each(['ENABLED', 'SUSPENDED'] as const)(
    'deleteObjects records the deleting owner on every %s delete marker',
    async (status) => {
      const owner = '2f9b0c1e-0d5a-4f5e-9d7a-3c1f8b2a6e41'
      const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')

      await storage.deleteObjects('bucket', ['a.txt', 'b.txt'], 'name', {
        versioningStatus: status,
        owner,
      })

      const insert = transaction.query.mock.calls[1]?.[0] as { text: string; values: unknown[] }
      expect(insert.text.replace(/\s+/g, ' ')).toContain(
        'INSERT INTO storage.objects (bucket_id, name, version, is_delete_marker, is_versioned, owner, owner_id)'
      )
      expect(insert.values.slice(4)).toEqual([owner, owner])
      if (status === 'SUSPENDED') {
        expect(insert.text).toContain('owner = EXCLUDED.owner')
        expect(insert.text).toContain('owner_id = EXCLUDED.owner_id')
      }
    }
  )

  test('deleteObjects stores a non-uuid owner only in owner_id', async () => {
    const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')

    await storage.deleteObjects('bucket', ['a.txt'], 'name', {
      versioningStatus: 'ENABLED',
      owner: 'service-account',
    })

    const insert = transaction.query.mock.calls[1]?.[0] as { values: unknown[] }
    expect(insert.values.slice(4)).toEqual([null, 'service-account'])
  })
})

describe('StoragePgDB version promotion', () => {
  test('locks the promotion candidate when a current version is hard-deleted', async () => {
    const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
    transaction.query.mockResolvedValueOnce({
      rows: [{ id: 'row', name: 'a.txt', version: 'v2', archived_at: null }],
      rowCount: 1,
    })

    await storage.deleteObject('bucket', 'a.txt', 'v2')

    const promotion = transaction.query.mock.calls[1]?.[0] as { text: string; values: unknown[] }
    expect(promotion.text.replace(/\s+/g, ' ')).toContain('LIMIT 1 FOR UPDATE )')
    expect(promotion.values).toEqual(['bucket', 'a.txt'])
  })

  test('locks each promotion candidate when current versions are bulk hard-deleted', async () => {
    const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
    transaction.query.mockResolvedValueOnce({
      rows: [
        { id: 'row-a', name: 'a.txt', version: 'v2', archived_at: null },
        { id: 'row-b', name: 'b.txt', version: 'v1', archived_at: '2026-01-01T00:00:00Z' },
      ],
      rowCount: 2,
    })

    await storage.deleteObjectVersions('bucket', [
      { name: 'a.txt', version: 'v2' },
      { name: 'b.txt', version: 'v1' },
    ])

    const promotion = transaction.query.mock.calls[1]?.[0] as { text: string; values: unknown[] }
    const text = promotion.text.replace(/\s+/g, ' ')
    expect(text).toContain('FROM unnest($2::text[]) AS promoted(name) CROSS JOIN LATERAL (')
    expect(text).toContain('LIMIT 1 FOR UPDATE ) AS next_version')
    expect(promotion.values).toEqual(['bucket', ['a.txt']])
  })

  describe('when the promotion update changes fewer rows than expected', () => {
    const deniedByTrigger = { code: 'AccessDenied', httpStatusCode: 403 }
    const currentRow = (name: string) => ({
      id: `row-${name}`,
      name,
      version: 'v2',
      archived_at: null,
    })

    test('deleteObject is denied and rolled back when an older version was left unpromoted', async () => {
      const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
      transaction.query
        .mockResolvedValueOnce({ rows: [currentRow('a.txt')], rowCount: 1 })
        .mockResolvedValueOnce({ rows: [], rowCount: 0 })
        .mockResolvedValueOnce({ rows: [{ remaining: 1 }], rowCount: 1 })

      await expect(storage.deleteObject('bucket', 'a.txt', 'v2')).rejects.toMatchObject(
        deniedByTrigger
      )

      const remaining = transaction.query.mock.calls[2]?.[0] as { text: string; values: unknown[] }
      expect(remaining.text).toContain('SELECT count(DISTINCT name)')
      expect(remaining.values).toEqual(['bucket', ['a.txt']])
      expect(transaction.rollback).toHaveBeenCalled()
      expect(transaction.commit).not.toHaveBeenCalled()
    })

    test('deleteObject succeeds when the deleted version was the last one', async () => {
      const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
      transaction.query
        .mockResolvedValueOnce({ rows: [currentRow('a.txt')], rowCount: 1 })
        .mockResolvedValueOnce({ rows: [], rowCount: 0 })
        .mockResolvedValueOnce({ rows: [{ remaining: 0 }], rowCount: 1 })

      await expect(storage.deleteObject('bucket', 'a.txt', 'v2')).resolves.toMatchObject({
        deleted: { name: 'a.txt' },
      })
      expect(transaction.commit).toHaveBeenCalled()
    })

    test('deleteObject does not look for remaining versions when one was promoted', async () => {
      const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
      transaction.query
        .mockResolvedValueOnce({ rows: [currentRow('a.txt')], rowCount: 1 })
        .mockResolvedValueOnce({ rows: [], rowCount: 1 })

      await storage.deleteObject('bucket', 'a.txt', 'v2')

      expect(transaction.query).toHaveBeenCalledTimes(2)
    })

    test('deleteObjectVersions is denied and rolled back when a version was left unpromoted', async () => {
      const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
      transaction.query
        .mockResolvedValueOnce({ rows: [currentRow('a.txt'), currentRow('b.txt')], rowCount: 2 })
        .mockResolvedValueOnce({ rows: [], rowCount: 1 })
        .mockResolvedValueOnce({ rows: [{ remaining: 2 }], rowCount: 1 })

      await expect(
        storage.deleteObjectVersions('bucket', [
          { name: 'a.txt', version: 'v2' },
          { name: 'b.txt', version: 'v2' },
        ])
      ).rejects.toMatchObject(deniedByTrigger)

      const remaining = transaction.query.mock.calls[2]?.[0] as { text: string; values: unknown[] }
      expect(remaining.text).toContain('SELECT count(DISTINCT name)')
      expect(remaining.values).toEqual(['bucket', ['a.txt', 'b.txt']])
      expect(transaction.rollback).toHaveBeenCalled()
      expect(transaction.commit).not.toHaveBeenCalled()
    })

    test('deleteObjectVersions succeeds when the names without a promotion have no versions left', async () => {
      const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
      transaction.query
        .mockResolvedValueOnce({ rows: [currentRow('a.txt'), currentRow('b.txt')], rowCount: 2 })
        .mockResolvedValueOnce({ rows: [], rowCount: 1 })
        .mockResolvedValueOnce({ rows: [{ remaining: 1 }], rowCount: 1 })

      const result = await storage.deleteObjectVersions('bucket', [
        { name: 'a.txt', version: 'v2' },
        { name: 'b.txt', version: 'v2' },
      ])
      expect(result.deleted).toHaveLength(2)
      expect(transaction.commit).toHaveBeenCalled()
    })
  })

  test('skips promotion when the deleted version was not current', async () => {
    const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
    transaction.query.mockResolvedValueOnce({
      rows: [{ id: 'row', name: 'a.txt', version: 'v1', archived_at: '2026-01-01T00:00:00Z' }],
      rowCount: 1,
    })

    await storage.deleteObject('bucket', 'a.txt', 'v1')

    expect(transaction.query).toHaveBeenCalledTimes(1)
  })
})

describe('StoragePgDB rows a trigger altered', () => {
  const deniedByTrigger = { code: 'AccessDenied', httpStatusCode: 403 }
  const object = {
    bucket_id: 'bucket',
    name: 'a.txt',
    version: 'v1',
    owner: undefined,
    metadata: null,
    user_metadata: null,
  }

  function expectRolledBack(transaction: { rollback: unknown; commit: unknown }) {
    expect(transaction.rollback).toHaveBeenCalled()
    expect(transaction.commit).not.toHaveBeenCalled()
  }

  describe('upsertObject', () => {
    test.each([
      ['name', { name: 'a.txt-renamed' }],
      ['bucket', { bucket_id: 'other' }],
      ['version', { version: 'old-version' }],
    ])(
      'is denied and rolled back when the stored %s differs from the written one',
      async (_, changed) => {
        const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
        transaction.query.mockResolvedValueOnce({
          rows: [{ id: 'row', ...object, ...changed }],
          rowCount: 1,
        })

        await expect(
          storage.upsertObject(object, { versioningStatus: 'DISABLED' })
        ).rejects.toMatchObject(deniedByTrigger)
        expectRolledBack(transaction)
      }
    )

    test('returns the row when the stored identity matches', async () => {
      const { storage } = createQueryCaptureStorage('unlock-object-versioning')

      await expect(
        storage.upsertObject(object, { versioningStatus: 'DISABLED' })
      ).resolves.toMatchObject({ name: 'a.txt', version: 'v1' })
    })
  })

  describe('delete markers', () => {
    const names = ['a.txt', 'b.txt']

    test('are denied and rolled back when a marker was written under another name', async () => {
      const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
      transaction.query
        .mockResolvedValueOnce({ rows: [{ expected: 0, actual: 0 }] })
        .mockImplementationOnce(async (query: { values?: unknown[] }) => {
          const [bucketId, , written] = query.values as [string, string[], string[]]
          return {
            rows: [
              { id: '1', bucket_id: bucketId, name: 'a.txt', version: written[0] },
              { id: '2', bucket_id: bucketId, name: 'b.txt-renamed', version: written[1] },
            ],
            rowCount: 2,
          }
        })

      await expect(
        storage.deleteObjects('bucket', names, 'name', { versioningStatus: 'ENABLED' })
      ).rejects.toMatchObject(deniedByTrigger)
      expectRolledBack(transaction)
    })

    test('are denied when a marker was written with another version', async () => {
      const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
      transaction.query
        .mockResolvedValueOnce({ rows: [{ expected: 0, actual: 0 }] })
        .mockResolvedValueOnce({
          rows: [{ id: '1', bucket_id: 'bucket', name: 'a.txt', version: 'not-the-written-one' }],
          rowCount: 1,
        })

      await expect(
        storage.deleteObjects('bucket', ['a.txt'], 'name', { versioningStatus: 'ENABLED' })
      ).rejects.toMatchObject(deniedByTrigger)
      expectRolledBack(transaction)
    })

    test('are written when every marker keeps its name and version', async () => {
      const { storage } = createQueryCaptureStorage('unlock-object-versioning')

      await expect(
        storage.deleteObjects('bucket', names, 'name', { versioningStatus: 'ENABLED' })
      ).resolves.toHaveLength(2)
    })
  })

  describe('promotion', () => {
    const promoted = (overrides: Record<string, unknown> = {}) => ({
      bucket_id: 'bucket',
      name: 'a.txt',
      archived_at: null,
      ...overrides,
    })
    const current = { id: 'row', name: 'a.txt', version: 'v2', archived_at: null }

    test.each([
      ['left archived', { archived_at: '2026-01-01T00:00:00Z' }],
      ['renamed', { name: 'a.txt-renamed' }],
      ['moved to another bucket', { bucket_id: 'other' }],
    ])(
      'deleteObject is denied and rolled back when the promoted row was %s',
      async (_, changed) => {
        const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
        transaction.query
          .mockResolvedValueOnce({ rows: [current], rowCount: 1 })
          .mockResolvedValueOnce({ rows: [promoted(changed)], rowCount: 1 })

        await expect(storage.deleteObject('bucket', 'a.txt', 'v2')).rejects.toMatchObject(
          deniedByTrigger
        )
        expectRolledBack(transaction)
      }
    )

    test.each([
      ['left archived', { archived_at: '2026-01-01T00:00:00Z' }],
      ['renamed', { name: 'b.txt-renamed' }],
    ])(
      'deleteObjectVersions is denied and rolled back when a promoted row was %s',
      async (_, changed) => {
        const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
        transaction.query
          .mockResolvedValueOnce({
            rows: [current, { ...current, id: 'row-b', name: 'b.txt' }],
            rowCount: 2,
          })
          .mockResolvedValueOnce({
            rows: [promoted(), promoted({ name: 'b.txt', ...changed })],
            rowCount: 2,
          })

        await expect(
          storage.deleteObjectVersions('bucket', [
            { name: 'a.txt', version: 'v2' },
            { name: 'b.txt', version: 'v2' },
          ])
        ).rejects.toMatchObject(deniedByTrigger)
        expectRolledBack(transaction)
      }
    )

    test('deleteObject and deleteObjectVersions commit when the promoted rows are current', async () => {
      const single = createQueryCaptureStorage('unlock-object-versioning')
      single.transaction.query
        .mockResolvedValueOnce({ rows: [current], rowCount: 1 })
        .mockResolvedValueOnce({ rows: [promoted()], rowCount: 1 })
      await single.storage.deleteObject('bucket', 'a.txt', 'v2')
      expect(single.transaction.commit).toHaveBeenCalled()

      const bulk = createQueryCaptureStorage('unlock-object-versioning')
      bulk.transaction.query
        .mockResolvedValueOnce({ rows: [current], rowCount: 1 })
        .mockResolvedValueOnce({ rows: [promoted()], rowCount: 1 })
      await bulk.storage.deleteObjectVersions('bucket', [{ name: 'a.txt', version: 'v2' }])
      expect(bulk.transaction.commit).toHaveBeenCalled()
    })

    test('the promotion statement returns every column the checks need', async () => {
      const { storage, transaction } = createQueryCaptureStorage('unlock-object-versioning')
      transaction.query.mockResolvedValueOnce({ rows: [current], rowCount: 1 })

      await storage.deleteObject('bucket', 'a.txt', 'v2')
      await storage.deleteObjectVersions('bucket', [{ name: 'a.txt', version: 'v2' }])

      // The promotion statement returns every column (bucket_id, name,
      // archived_at included) rather than an explicit list, so the checks
      // above can never silently lose the columns they depend on.
      const texts = transaction.query.mock.calls.map(([query]) => (query as { text: string }).text)
      expect(texts.some((t) => t.includes('RETURNING *'))).toBe(true)
    })
  })
})

describe('StoragePgDB transaction scope tracking', () => {
  test('numbers savepoints within the transaction so pg_stat_statements sees fixed statements', async () => {
    const { probe, savepointStatements, storage } = createScopeTrackingFixture()

    await storage.withTransaction(async (db) => {
      await db.withTransaction(async (nested) => {
        await probe(nested)
        await nested.withTransaction((deeper) => probe(deeper))
      })
      await probe(db.asSuperUser())
    })

    expect(savepointStatements).toEqual([
      'SAVEPOINT "storage_pg_query_1"',
      'SAVEPOINT "storage_pg_query_2"',
      'RELEASE SAVEPOINT "storage_pg_query_2"',
      'RELEASE SAVEPOINT "storage_pg_query_1"',
      'SAVEPOINT "storage_pg_query_3"',
      'RELEASE SAVEPOINT "storage_pg_query_3"',
    ])
  })

  test('a nested unit under the same role does not re-apply the scope', async () => {
    const { log, probe, storage } = createScopeTrackingFixture()

    await storage.withTransaction(async (db) => {
      await probe(db)
      await db.withTransaction((nested) => probe(nested))
    })

    expect(log).toEqual([
      'BEGIN',
      'SCOPE authenticated',
      'QUERY',
      'SAVEPOINT',
      'QUERY',
      'RELEASE SAVEPOINT',
      'COMMIT',
    ])
  })

  test('a superuser unit switches scope once and restores it before releasing its savepoint', async () => {
    const { log, probe, storage } = createScopeTrackingFixture()

    await storage.withTransaction(async (db) => {
      await db.asSuperUser().withTransaction(async (superUserDb) => {
        await probe(superUserDb)
        await probe(superUserDb)
        await superUserDb.withTransaction((nested) => probe(nested))
      })
      await probe(db)
    })

    expect(log).toEqual([
      'BEGIN',
      'SCOPE authenticated',
      'SAVEPOINT',
      'SCOPE service_role',
      'QUERY',
      'QUERY',
      'SAVEPOINT',
      'QUERY',
      'RELEASE SAVEPOINT',
      'SCOPE authenticated',
      'RELEASE SAVEPOINT',
      'QUERY',
      'COMMIT',
    ])
  })

  test('a standalone superuser query inside a scoped unit still isolates its switch', async () => {
    const { log, probe, storage } = createScopeTrackingFixture()

    await storage.withTransaction(async (db) => {
      await probe(db.asSuperUser())
      await probe(db)
    })

    expect(log).toEqual([
      'BEGIN',
      'SCOPE authenticated',
      'SAVEPOINT',
      'SCOPE service_role',
      'QUERY',
      'SCOPE authenticated',
      'RELEASE SAVEPOINT',
      'QUERY',
      'COMMIT',
    ])
  })

  test('rolling back a permission probe restores the enclosing superuser scope without a statement', async () => {
    const { log, probe, storage } = createScopeTrackingFixture()

    await storage.withTransaction((db) =>
      db.asSuperUser().withTransaction(async (superUserDb) => {
        await probe(superUserDb)
        await db.testPermission((permissionDb) => probe(permissionDb))
        await probe(superUserDb)
      })
    )

    expect(log).toEqual([
      'BEGIN',
      'SCOPE authenticated',
      'SAVEPOINT',
      'SCOPE service_role',
      'QUERY',
      'SAVEPOINT',
      'SCOPE authenticated',
      'QUERY',
      'ROLLBACK TO SAVEPOINT',
      'RELEASE SAVEPOINT',
      'QUERY',
      'SCOPE authenticated',
      'RELEASE SAVEPOINT',
      'COMMIT',
    ])
  })

  test('a doubly elevated unit restores the caller scope instead of leaking it', async () => {
    const { log, probe, storage } = createScopeTrackingFixture()

    await storage.withTransaction(async (db) => {
      await db
        .asSuperUser()
        .asSuperUser()
        .withTransaction((superUserDb) => probe(superUserDb))
      await probe(db)
    })

    expect(log).toEqual([
      'BEGIN',
      'SCOPE authenticated',
      'SAVEPOINT',
      'SCOPE service_role',
      'QUERY',
      'SCOPE authenticated',
      'RELEASE SAVEPOINT',
      'QUERY',
      'COMMIT',
    ])
  })

  test('caller rebinding retains the original connection across repeated role changes', () => {
    const { storage } = createScopeTrackingFixture()
    const elevated = storage.asSuperUser().asSuperUser()

    expect(elevated.asCaller().connection).toBe(storage.connection)
    expect(elevated.asCaller().asCaller().connection).toBe(storage.connection)
    expect(elevated.asCaller().asSuperUser().asCaller().connection).toBe(storage.connection)
  })

  test('caller rebinding uses the request connection rather than the enclosing role', () => {
    const { storage } = createScopeTrackingFixture()
    const db = new StoragePgDB(storage.connection, {
      tenantId: storage.tenantId,
      host: 'localhost',
      parentConnection: storage.asSuperUser().connection,
    })

    expect(db.asSuperUser().asCaller().connection).toBe(storage.connection)
  })

  test('asUser rebinds callerConnection for superuser probes and rejects mid-transaction calls', async () => {
    const { log, probe, storage } = createScopeTrackingFixture()
    const originalConnection = storage.connection
    const superDb = storage.asSuperUser()

    const userDb = superDb.asUser({
      payload: { role: 'authenticated', sub: 'user-1' },
      jwt: '',
    })

    expect(userDb.role).toBe('authenticated')
    expect(userDb.asSuperUser().asCaller().role).toBe('authenticated')
    expect(storage.role).toBe('authenticated')
    expect(storage.connection).toBe(originalConnection)
    expect(superDb.asCaller().connection).toBe(originalConnection)
    expect(superDb.asCaller().connection).not.toBe(userDb.connection)

    await userDb.asSuperUser().withTransaction(async (txDb) => {
      await txDb.asCaller().testPermission(async (probeDb) => {
        expect(probeDb.role).toBe('authenticated')
        await probe(probeDb)
      })
    })

    expect(log).toEqual([
      'BEGIN',
      'SCOPE service_role',
      'SAVEPOINT',
      'SCOPE authenticated:user-1',
      'QUERY',
      'ROLLBACK TO SAVEPOINT',
      'RELEASE SAVEPOINT',
      'COMMIT',
    ])

    await userDb.withTransaction(async (txDb) => {
      expect(() =>
        txDb.asUser({ payload: { role: 'authenticated', sub: 'user-2' }, jwt: '' })
      ).toThrow('asUser cannot be called inside an active transaction')
    })
  })

  test.each([false, true])(
    'a caller probe inside an outer superuser transaction restores its scope (denied: %s)',
    async (denied) => {
      const { log, probe, storage } = createScopeTrackingFixture()
      const error = new Error('permission denied')

      await storage.asSuperUser().withTransaction(async (superUserDb) => {
        await probe(superUserDb)
        const permission = superUserDb.asCaller().testPermission(async (callerDb) => {
          expect(callerDb.connection).toBe(storage.connection)
          await probe(callerDb)
          if (denied) throw error
          return 'allowed'
        })
        if (denied) {
          await expect(permission).rejects.toBe(error)
        } else {
          await expect(permission).resolves.toBe('allowed')
        }
        await probe(superUserDb)
      })

      expect(log).toEqual([
        'BEGIN',
        'SCOPE service_role',
        'QUERY',
        'SAVEPOINT',
        'SCOPE authenticated',
        'QUERY',
        'ROLLBACK TO SAVEPOINT',
        'RELEASE SAVEPOINT',
        'QUERY',
        'COMMIT',
      ])
    }
  )

  test('a failed nested unit resets the tracked scope to the savepoint state', async () => {
    const { log, probe, storage } = createScopeTrackingFixture()

    await storage.withTransaction(async (db) => {
      await db
        .asSuperUser()
        .withTransaction(async (superUserDb) => {
          await probe(superUserDb)
          throw new Error('boom')
        })
        .catch(() => undefined)
      await probe(db)
    })

    expect(log).toEqual([
      'BEGIN',
      'SCOPE authenticated',
      'SAVEPOINT',
      'SCOPE service_role',
      'QUERY',
      'ROLLBACK TO SAVEPOINT',
      'RELEASE SAVEPOINT',
      'QUERY',
      'COMMIT',
    ])
  })
})

describe('StoragePgDB lifecycle mutation permissions', () => {
  const configuration: BucketLifecycleConfiguration = {
    rules: [
      {
        id: 'expire-history',
        status: 'Enabled',
        filter: {},
        noncurrentVersionExpiration: { noncurrentDays: 30 },
      },
    ],
  }

  function createLifecycleMutationFixture(
    lifecycleConfiguration: BucketLifecycleConfiguration | null,
    inTransaction = true
  ) {
    const bucket: LifecycleBucket = {
      id: 'bucket',
      name: 'bucket',
      type: 'STANDARD',
      versioning_status: 'DISABLED',
      lifecycle_configuration: lifecycleConfiguration,
      lifecycle_configuration_generation: lifecycleConfiguration === null ? null : 'generation',
    }
    const transaction = {
      commit: vi.fn(),
      rollback: vi.fn(),
      isCompleted: vi.fn().mockReturnValue(false),
      query: vi.fn(async (_statement: string | { text: string }) => ({
        rows: [bucket],
        rowCount: 1,
      })),
    }
    const connectionMethods = {
      role: 'service_role',
      asSuperUser: vi.fn(),
      getAbortSignal: vi.fn().mockReturnValue(undefined),
      setScope: vi.fn(),
      transaction: vi.fn().mockResolvedValue(transaction),
    }
    connectionMethods.asSuperUser.mockReturnValue(connectionMethods)
    const connection = connectionMethods as unknown as PgTenantConnection
    const storage = new StoragePgDB(connection, {
      tenantId: 'lifecycle-mutation-tenant',
      host: 'localhost',
      latestMigration: 'lifecycle-writer-coordination',
      tnx: inTransaction ? (transaction as unknown as DatabaseTransaction) : undefined,
    })
    const testPermission = vi.spyOn(storage, 'testPermission').mockResolvedValue(undefined)

    return { bucket, connectionMethods, storage, testPermission, transaction }
  }

  test.each(['PUT', 'DELETE'])(
    'opens and commits one transaction for a standalone %s',
    async (method) => {
      const { connectionMethods, storage, transaction } = createLifecycleMutationFixture(
        method === 'PUT' ? null : configuration,
        false
      )

      const result =
        method === 'PUT'
          ? await storage.putLifecycleConfiguration('bucket', configuration)
          : await storage.deleteLifecycleConfiguration('bucket')

      expect(result.id).toBe('bucket')
      expect(connectionMethods.transaction).toHaveBeenCalledTimes(1)
      expect(transaction.commit).toHaveBeenCalledTimes(1)
      expect(transaction.rollback).not.toHaveBeenCalled()
      expect(transaction.query).toHaveBeenCalledWith(
        expect.stringMatching(/^ROLLBACK TO SAVEPOINT/)
      )
    }
  )

  test('reads as the request role, then locks as the service role, then probes permission', async () => {
    const { connectionMethods, storage, testPermission, transaction } =
      createLifecycleMutationFixture(null)

    await storage.putLifecycleConfiguration('bucket', configuration)

    const [visibilityRead, lock] = transaction.query.mock.calls.map((call) => call[0])
    expect(visibilityRead).toMatchObject({ text: expect.not.stringMatching(/FOR UPDATE/) })
    expect(lock).toMatchObject({ text: expect.stringMatching(/FOR UPDATE/) })
    const [readOrder, lockOrder] = transaction.query.mock.invocationCallOrder
    const superUserOrder = connectionMethods.asSuperUser.mock.invocationCallOrder[0]
    expect(readOrder).toBeLessThan(superUserOrder)
    expect(superUserOrder).toBeLessThan(lockOrder)
    expect(lockOrder).toBeLessThan(testPermission.mock.invocationCallOrder[0])
  })

  test('checks request-role permission before a service-owned PUT', async () => {
    const { storage, testPermission, transaction } = createLifecycleMutationFixture(null)

    await expect(storage.putLifecycleConfiguration('bucket', configuration)).resolves.toMatchObject(
      {
        id: 'bucket',
      }
    )
    expect(testPermission).toHaveBeenCalledTimes(1)
    expect(transaction.query).toHaveBeenCalledWith(
      expect.objectContaining({ text: expect.stringContaining('UPDATE storage.buckets') }),
      expect.anything()
    )
  })

  test.each([
    {
      code: 'PST01',
      schema: 'storage',
      table: 'buckets',
      constraint: 'protect_bucket_control_update_role',
      accepted: true,
    },
    {
      code: '42501',
      schema: 'storage',
      table: 'buckets',
      constraint: 'protect_bucket_control_update_role',
      accepted: false,
    },
    {
      code: 'PST01',
      schema: 'public',
      table: 'buckets',
      constraint: 'protect_bucket_control_update_role',
      accepted: false,
    },
    {
      code: 'PST01',
      schema: 'storage',
      table: 'objects',
      constraint: 'protect_bucket_control_update_role',
      accepted: false,
    },
    {
      code: 'PST01',
      schema: 'storage',
      table: 'buckets',
      constraint: 'another_trigger',
      accepted: false,
    },
    { code: 'PST01', schema: undefined, table: undefined, constraint: undefined, accepted: false },
  ])('accepts only the lifecycle AFTER guard signal %#', async ({ accepted, ...fields }) => {
    const { storage, testPermission, transaction } = createLifecycleMutationFixture(null)
    const cause = Object.assign(new DatabaseError('role guard', 0, 'error'), fields)
    const error = DBError.fromDBError(cause)
    testPermission.mockRejectedValue(error)

    const write = storage.putLifecycleConfiguration('bucket', configuration)
    if (accepted) {
      await expect(write).resolves.toMatchObject({ id: 'bucket' })
    } else {
      await expect(write).rejects.toBe(error)
      expect(
        transaction.query.mock.calls.some(
          ([statement]) =>
            typeof statement !== 'string' && /UPDATE storage.buckets/.test(statement.text)
        )
      ).toBe(false)
    }
  })

  test('probes and persists the same lifecycle configuration and generated UUID', async () => {
    const { storage, testPermission, transaction } = createLifecycleMutationFixture(null)
    testPermission.mockImplementation(async (fn) =>
      fn(storage as unknown as PermissionProbeDatabase)
    )

    await storage.putLifecycleConfiguration('bucket', configuration)

    const updates = transaction.query.mock.calls
      .map(([statement]) => statement)
      .filter(
        (statement) =>
          typeof statement !== 'string' && /UPDATE storage.buckets/.test(statement.text)
      )
    expect(transaction.query).toHaveBeenCalledTimes(4)
    expect(updates).toHaveLength(2)
    expect(updates[0]).toMatchObject({
      values: ['bucket', JSON.stringify(configuration), expect.stringMatching(/^[0-9a-f-]{36}$/)],
    })
    expect(updates[1]).toBe(updates[0])
  })

  test('runs the rollback-only permission check before an equivalent PUT returns', async () => {
    const { storage, testPermission, transaction } = createLifecycleMutationFixture(configuration)

    await expect(storage.putLifecycleConfiguration('bucket', configuration)).resolves.toMatchObject(
      {
        id: 'bucket',
      }
    )
    expect(testPermission).toHaveBeenCalledTimes(1)
    expect(transaction.query).not.toHaveBeenCalledWith(
      expect.objectContaining({ text: expect.stringContaining('UPDATE storage.buckets') }),
      expect.anything()
    )
  })

  test.each([
    {
      label: 'combined noncurrent + multipart rule',
      stored: {
        rules: [
          {
            id: 'expire-history',
            status: 'Enabled' as const,
            filter: {},
            noncurrentVersionExpiration: { noncurrentDays: 30 },
            abortIncompleteMultipartUpload: { daysAfterInitiation: 7 },
          },
        ],
      },
    },
    {
      label: 'multipart-only rule with matching ID',
      stored: {
        rules: [
          {
            id: 'expire-history',
            status: 'Enabled' as const,
            filter: {},
            abortIncompleteMultipartUpload: { daysAfterInitiation: 30 },
          },
        ],
      },
    },
  ])('persists a noncurrent-only PUT replacing a stored $label', async ({ stored }) => {
    const { storage, testPermission, transaction } = createLifecycleMutationFixture(stored)

    await expect(storage.putLifecycleConfiguration('bucket', configuration)).resolves.toMatchObject(
      { id: 'bucket' }
    )
    expect(testPermission).toHaveBeenCalledTimes(1)
    expect(transaction.query).toHaveBeenCalledWith(
      expect.objectContaining({ text: expect.stringContaining('UPDATE storage.buckets') }),
      expect.anything()
    )
  })

  test('checks request-role permission before a service-owned DELETE', async () => {
    const { storage, testPermission, transaction } = createLifecycleMutationFixture(configuration)

    await expect(storage.deleteLifecycleConfiguration('bucket')).resolves.toMatchObject({
      id: 'bucket',
    })
    expect(testPermission).toHaveBeenCalledTimes(1)
    expect(transaction.query).toHaveBeenCalledWith(
      expect.objectContaining({ text: expect.stringContaining('UPDATE storage.buckets') }),
      expect.anything()
    )
  })

  test.each([new Error('lifecycle write failed'), undefined])(
    'propagates a lifecycle PUT failure unchanged %#',
    async (writeError) => {
      const { bucket, storage, transaction } = createLifecycleMutationFixture(null)
      transaction.query
        .mockResolvedValueOnce({ rows: [bucket], rowCount: 1 })
        .mockResolvedValueOnce({ rows: [bucket], rowCount: 1 })
        .mockRejectedValueOnce(writeError)

      await expect(storage.putLifecycleConfiguration('bucket', configuration)).rejects.toBe(
        writeError
      )
      expect(transaction.query).toHaveBeenCalledTimes(3)
    }
  )

  test('runs the rollback-only permission check before an already-empty DELETE returns', async () => {
    const { storage, testPermission, transaction } = createLifecycleMutationFixture(null)

    await expect(storage.deleteLifecycleConfiguration('bucket')).resolves.toMatchObject({
      id: 'bucket',
    })
    expect(testPermission).toHaveBeenCalledTimes(1)
    expect(transaction.query).not.toHaveBeenCalledWith(
      expect.objectContaining({ text: expect.stringContaining('UPDATE storage.buckets') }),
      expect.anything()
    )
  })
})

describe('StoragePgDB lifecycle reads', () => {
  test.each([
    ['reads', (storage: StoragePgDB) => storage.findLifecycleBucket('bucket')],
    ['puts', (storage: StoragePgDB) => storage.putLifecycleConfiguration('bucket', { rules: [] })],
    ['deletes', (storage: StoragePgDB) => storage.deleteLifecycleConfiguration('bucket')],
  ] as const)(
    'rejects lifecycle %s before writer coordination is installed',
    async (_, operation) => {
      const { storage, transaction } = createQueryCaptureStorage(
        'noncurrent-lifecycle-archived-due-index'
      )

      await expect(operation(storage)).rejects.toMatchObject({ code: 'FeatureNotEnabled' })
      expect(transaction.query).not.toHaveBeenCalled()
    }
  )

  test('returns the persisted normalized lifecycle configuration', async () => {
    const storedConfiguration: BucketLifecycleConfiguration = {
      rules: [
        {
          id: 'expire-history',
          status: 'Enabled',
          filter: {},
          noncurrentVersionExpiration: { noncurrentDays: 30 },
        },
      ],
    }
    const fixture = createQueryCaptureStorage('lifecycle-writer-coordination')
    const { storage, transaction } = fixture
    transaction.query.mockResolvedValueOnce({
      rows: [
        {
          id: 'bucket',
          name: 'bucket',
          type: 'STANDARD',
          lifecycle_configuration: storedConfiguration,
          lifecycle_configuration_generation: 'generation',
        },
      ],
      rowCount: 1,
    })

    const bucket = await storage.findLifecycleBucket('bucket')

    expect(bucket.lifecycle_configuration).toBe(storedConfiguration)
  })

  test('fences cleanly when armLifecycleAttempt observes a multipart-only policy', async () => {
    const { storage, transaction } = createQueryCaptureStorage('lifecycle-writer-coordination')
    const multipartConfiguration: BucketLifecycleConfiguration = {
      rules: [
        {
          id: 'abort-multipart',
          status: 'Enabled',
          filter: {},
          abortIncompleteMultipartUpload: { daysAfterInitiation: 7 },
        },
      ],
    }
    const objectId = '00000000-0000-4000-8000-000000000001'
    transaction.query.mockImplementation(async (statement: string | { text: string }) => {
      if (typeof statement === 'string') return { rows: [], rowCount: 0 }
      if (statement.text.includes('pg_advisory_xact_lock')) {
        return { rows: [{ locked_count: 1 }], rowCount: 1 }
      }
      if (statement.text.includes('FOR SHARE')) {
        return {
          rows: [
            {
              id: 'bucket',
              name: 'bucket',
              type: 'STANDARD',
              versioning_status: 'ENABLED',
              lifecycle_configuration: multipartConfiguration,
              lifecycle_configuration_generation: '00000000-0000-4000-8000-000000000099',
            },
          ],
          rowCount: 1,
        }
      }
      if (statement.text.includes('FOR UPDATE OF object_row')) {
        return { rows: [{ id: objectId }], rowCount: 1 }
      }
      return { rows: [], rowCount: 0 }
    })

    await expect(
      storage.armLifecycleAttempt({
        bucketId: 'bucket',
        claimId: '00000000-0000-4000-8000-000000000002',
        leaseMs: 60_000,
        continuation: newContinuation('00000000-0000-4000-8000-000000000004', {
          snapshotAt: '2026-08-06T00:00:00.000Z',
        }),
        batch: batchOf(
          [
            {
              id: objectId,
              name: 'a.txt',
              version: '00000000-0000-4000-8000-000000000005',
              isDeleteMarker: false,
            },
          ],
          { name: 'a.txt', archivedAt: '2026-08-01T00:00:00.000Z' }
        ),
      })
    ).resolves.toEqual({ status: 'fenced' })

    const armCall = transaction.query.mock.calls.find(
      ([statement]) =>
        typeof statement !== 'string' &&
        statement.text.includes('UPDATE storage.bucket_lifecycle_states')
    )?.[0]
    expect(armCall?.values?.[7]).toEqual([])
    expect(armCall?.values?.[8]).toEqual([])
  })
})

describe('StoragePgDB column selection', () => {
  test.each([
    ['operation-function', /SELECT "id", "name"\s+FROM/],
    ['iceberg-catalog-flag-on-buckets', /SELECT "id", "type", "name"\s+FROM/],
  ] as const)(
    'uses the precomputed bucket policy for recognized migration %s',
    async (latestMigration, expectedSqlPattern) => {
      const { storage, transaction } = createQueryCaptureStorage(latestMigration)
      const hasMigration = vi.spyOn(storage, 'hasMigration')

      await storage.findBucketById('bucket', 'id,type,name')

      expect(hasMigration).not.toHaveBeenCalled()
      expect(transaction.query.mock.calls[0]?.[0]).toMatchObject({
        text: expect.stringMatching(expectedSqlPattern),
      })
    }
  )

  test.each([undefined, null, 'unknown-migration'])(
    'retains the bucket migration probe for unusable snapshot %s',
    async (latestMigration) => {
      const { storage, transaction } = createQueryCaptureStorage(latestMigration)
      const hasMigration = vi.spyOn(storage, 'hasMigration').mockResolvedValue(false)

      await storage.findBucketById('bucket', 'id,type,name')

      expect(hasMigration).toHaveBeenCalledWith('iceberg-catalog-flag-on-buckets')
      expect(hasMigration).toHaveBeenCalledWith('object-versioning-core')
      expect(transaction.query.mock.calls[0]?.[0]).toMatchObject({
        text: expect.stringMatching(/SELECT "id", "name"\s+FROM/),
      })
    }
  )

  test('synthesizes disabled status before the bucket versioning migration', async () => {
    const { storage, transaction } = createQueryCaptureStorage('iceberg-catalog-flag-on-buckets')

    await storage.findBucketById('bucket', 'versioning_status')

    expect(transaction.query.mock.calls[0]?.[0]).toMatchObject({
      text: expect.stringMatching(/SELECT 'DISABLED' AS "versioning_status"\s+FROM/),
    })
  })

  test('probes object column migrations when the request has no migration snapshot', async () => {
    const { storage, transaction } = createQueryCaptureStorage()
    const hasMigration = vi.spyOn(storage, 'hasMigration').mockImplementation(async (migration) => {
      return migration === 'custom-metadata'
    })

    await storage.findObject(
      'bucket',
      'object',
      'id,user_metadata,archived_at,is_delete_marker,is_versioned'
    )

    expect(hasMigration).toHaveBeenCalledWith('custom-metadata')
    expect(hasMigration).toHaveBeenCalledWith('object-versioning-core')
    expect(transaction.query.mock.calls[0]?.[0]).toMatchObject({
      text: expect.stringMatching(
        /SELECT "id", "user_metadata", NULL::timestamptz AS "archived_at", false AS "is_delete_marker", false AS "is_versioned"\s+FROM/
      ),
    })
  })

  test('keeps all requested object columns when their migrations are available', async () => {
    const { storage, transaction } = createQueryCaptureStorage()

    await storage.findObject('bucket', 'object', 'id,user_metadata,metadata')

    expect(transaction.query.mock.calls[0]?.[0]).toMatchObject({
      text: expect.stringMatching(/SELECT "id", "user_metadata", "metadata"\s+FROM/),
    })
  })

  test('strips unavailable object columns directly while compiling the SELECT list', async () => {
    const { storage, transaction } = createQueryCaptureStorage('initialmigration')

    await storage.findObject('bucket', 'object', 'id,user_metadata,metadata')

    expect(transaction.query.mock.calls[0]?.[0]).toMatchObject({
      text: expect.stringMatching(/SELECT "id", "metadata"\s+FROM/),
    })
    expect((transaction.query.mock.calls[0]?.[0] as { text: string })?.text).not.toContain(
      '"user_metadata"'
    )
  })

  test('treats an unrecognized migration snapshot conservatively', async () => {
    const { storage, transaction } = createQueryCaptureStorage('unknown-migration')

    await storage.findObject('bucket', 'object', 'id,user_metadata,metadata')
    await storage.findMultipartUpload('upload', 'id,user_metadata,metadata')

    expect(transaction.query.mock.calls[0]?.[0]).toMatchObject({
      text: expect.stringMatching(/SELECT "id", "metadata"\s+FROM/),
    })
    expect(transaction.query.mock.calls[1]?.[0]).toMatchObject({
      text: expect.stringMatching(/SELECT "id"\s+FROM/),
    })
    expect((transaction.query.mock.calls[1]?.[0] as { text: string })?.text).not.toContain(
      '"user_metadata"'
    )
    expect((transaction.query.mock.calls[1]?.[0] as { text: string })?.text).not.toContain(
      '"metadata"'
    )
  })

  test('strips only multipart metadata after custom metadata is available', async () => {
    const { storage, transaction } = createQueryCaptureStorage('custom-metadata')

    await storage.findMultipartUpload('upload', 'id,user_metadata,metadata')

    expect(transaction.query.mock.calls[0]?.[0]).toMatchObject({
      text: expect.stringMatching(/SELECT "id", "user_metadata"\s+FROM/),
    })
    expect((transaction.query.mock.calls[0]?.[0] as { text: string })?.text).not.toContain(
      '"metadata"'
    )
  })

  test('queries, locks, and replaces multipart upload parts by exact upload_id and part_number', async () => {
    const { storage, transaction } = createQueryCaptureStorage()

    await storage.findMultipartUpload('upload-1', 'in_progress_size,upload_signature', {
      forNoKeyUpdate: true,
    })
    await storage.findUploadPart('upload-1', 3)
    await storage.replaceUploadPart({
      upload_id: 'upload-1',
      bucket_id: 'bucket-1',
      key: 'file.txt',
      version: 'v1',
      part_number: 3,
      etag: '"etag"',
      size: 128,
    })

    expect(transaction.query.mock.calls[0]?.[0]).toMatchObject({
      text: expect.stringMatching(/LIMIT 1\s+FOR NO KEY UPDATE/),
      values: ['upload-1'],
    })
    expect(transaction.query.mock.calls[1]?.[0]).toMatchObject({
      text: expect.stringMatching(
        /SELECT id, size\s+FROM storage\.s3_multipart_uploads_parts\s+WHERE upload_id = \$1 AND part_number = \$2\s+ORDER BY created_at DESC\s+LIMIT 1/
      ),
      values: ['upload-1', 3],
    })
    expect(transaction.query.mock.calls[2]?.[0]).toMatchObject({
      text: expect.stringMatching(
        /WITH deleted AS \(\s*DELETE FROM storage\.s3_multipart_uploads_parts\s+WHERE upload_id = \$8 AND part_number = \$9\s+RETURNING id, size\s*\),\s*inserted AS \(\s*INSERT INTO storage\.s3_multipart_uploads_parts \("upload_id", "bucket_id", "key", "version", "part_number", "etag", "size"\)\s+VALUES \(\$1, \$2, \$3, \$4, \$5, \$6, \$7\)\s*\)\s*SELECT id, size FROM deleted/
      ),
      values: ['upload-1', 'bucket-1', 'file.txt', 'v1', 3, '"etag"', 128, 'upload-1', 3],
    })
  })

  test('preserves listBuckets synthetic type placement', async () => {
    const { storage, transaction } = createQueryCaptureStorage()

    await storage.listBuckets('type,id,name')

    expect(transaction.query.mock.calls[0]?.[0]).toMatchObject({
      text: expect.stringMatching(/SELECT "id", "name", 'STANDARD' AS "type"\s+FROM/),
    })
  })

  test('filters listBuckets by a literal, case-sensitive name prefix', async () => {
    const { storage, transaction } = createQueryCaptureStorage()

    await storage.listBuckets('name', { prefix: 'logs_2026' })

    expect(transaction.query.mock.calls[0]?.[0]).toMatchObject({
      text: expect.stringContaining('WHERE name COLLATE "C" LIKE $1'),
      values: ['logs\\_2026%'],
    })
  })

  test('does not filter listBuckets by an empty prefix', async () => {
    const { storage, transaction } = createQueryCaptureStorage()

    await storage.listBuckets('name', { prefix: '' })

    const query = transaction.query.mock.calls[0]?.[0] as { text: string; values: unknown[] }
    expect(query.text).not.toContain('WHERE')
    expect(query.values).toEqual([])
  })

  test('pages listBuckets after a bucket name in name order', async () => {
    const { storage, transaction } = createQueryCaptureStorage()

    await storage.listBuckets('name', {
      startAfter: 'logs-a',
      sortColumn: 'name',
      sortOrder: 'asc',
      limit: 2,
    })

    expect(transaction.query.mock.calls[0]?.[0]).toMatchObject({
      text: expect.stringMatching(/WHERE name > \$1\s+ORDER BY "name" ASC\s+LIMIT \$2/),
      values: ['logs-a', 2],
    })
  })

  test.each([
    { startAfter: 'logs-a' },
    { startAfter: 'logs-a', sortColumn: 'id' },
    { startAfter: 'logs-a', sortColumn: 'name', sortOrder: 'desc' },
    { startAfter: '', sortColumn: 'name', sortOrder: 'DESC' },
  ])('rejects a bucket cursor with incompatible sorting: %j', async (options) => {
    const { storage, transaction } = createQueryCaptureStorage()

    await expect(storage.listBuckets('name', options)).rejects.toMatchObject({
      code: 'InvalidParameter',
    })
    expect(transaction.query).not.toHaveBeenCalled()
  })

  test.each([undefined, 'ASC'])(
    'accepts bucket cursor with ascending order %s',
    async (sortOrder) => {
      const { storage, transaction } = createQueryCaptureStorage()

      await storage.listBuckets('name', { startAfter: 'logs-a', sortColumn: 'name', sortOrder })

      expect(transaction.query.mock.calls[0]?.[0]).toMatchObject({
        text: expect.stringMatching(/WHERE name > \$1\s+ORDER BY "name" ASC/),
        values: ['logs-a'],
      })
    }
  )

  test('allows other sorting without a bucket cursor', async () => {
    const { storage, transaction } = createQueryCaptureStorage()

    await storage.listBuckets('name', { sortColumn: 'id', sortOrder: 'desc' })

    expect(transaction.query.mock.calls[0]?.[0]).toMatchObject({
      text: expect.stringContaining('ORDER BY "id" DESC'),
    })
  })
})

describe('StoragePgDB metrics', () => {
  test('records DB query duration without tenantId attribute', async () => {
    const connection = {
      getAbortSignal: vi.fn().mockReturnValue(undefined),
      pool: {
        acquire: vi.fn(),
      },
    } as unknown as PgTenantConnection
    const storage = new TestStoragePgDB(connection, {
      tenantId: 'metric-cardinality-tenant',
      host: 'localhost',
    })
    const recordSpy = vi.spyOn(dbQueryPerformance, 'record')
    vi.spyOn(performance, 'now').mockReturnValueOnce(10).mockReturnValueOnce(15)

    await expect(storage.runMetricProbe()).resolves.toBe('ok')

    expect(recordSpy).toHaveBeenCalledWith(0.005, {
      name: 'MetricWithoutTenantAttribute',
    })
    expect(recordSpy.mock.calls[0]?.[1]).not.toHaveProperty('tenantId')
  })

  test('records scoped DB query duration from numeric monotonic timestamps', async () => {
    const transaction = {
      commit: vi.fn(),
      rollback: vi.fn(),
      isCompleted: vi.fn().mockReturnValue(false),
    }
    const connection = {
      getAbortSignal: vi.fn().mockReturnValue(undefined),
      transaction: vi.fn().mockResolvedValue(transaction),
      setScope: vi.fn(),
    } as unknown as PgTenantConnection
    const storage = new TestStoragePgDB(connection, {
      tenantId: 'metric-cardinality-tenant',
      host: 'localhost',
    })
    const recordSpy = vi.spyOn(dbQueryPerformance, 'record')
    vi.spyOn(performance, 'now').mockReturnValueOnce(2).mockReturnValueOnce(9)

    await expect(storage.runScopedMetricProbe()).resolves.toBe('ok')

    expect(recordSpy).toHaveBeenCalledWith(0.007, {
      name: 'ScopedMetricDuration',
    })
  })
})

describe('StoragePgDB healthcheck', () => {
  const probeSql = 'SELECT id from storage.buckets limit 1'
  const expectedAbortError = {
    name: 'AbortError',
    code: 'ABORT_ERR',
    message: 'Query was aborted',
  }
  let UnscopedStoragePgDB: typeof StoragePgDB

  beforeAll(async () => {
    vi.resetModules()
    const configModule = await import('../../config')
    const { databaseHealthcheckUnscoped } = configModule.getConfig()
    configModule.mergeConfig({ databaseHealthcheckUnscoped: true })

    try {
      const pgModule = await import('./pg')
      UnscopedStoragePgDB = pgModule.StoragePgDB
    } finally {
      configModule.mergeConfig({ databaseHealthcheckUnscoped })
    }
  })

  beforeEach(() => {
    vi.useFakeTimers()
  })

  afterEach(() => {
    vi.clearAllTimers()
    vi.useRealTimers()
  })

  function createHealthcheckFixture(
    executor: DatabaseExecutor,
    options: {
      requestSignal?: AbortSignal
      StorageClass?: typeof StoragePgDB
    } = {}
  ) {
    const { requestSignal, StorageClass = TestStoragePgDB } = options
    const transaction = {
      commit: vi.fn(),
      rollback: vi.fn(),
      isCompleted: vi.fn().mockReturnValue(false),
      query: vi.fn().mockResolvedValue({ rows: [] }),
    }
    const connection = {
      getAbortSignal: vi.fn().mockReturnValue(requestSignal),
      query: vi.fn((statement, queryOptions) => executor.query(statement, queryOptions)),
      pool: {
        acquire: vi.fn().mockReturnValue(executor),
      },
      transaction: vi.fn().mockResolvedValue(transaction),
      setScope: vi.fn(),
    } as unknown as PgTenantConnection
    const storage = new StorageClass(connection, {
      tenantId: 'healthcheck-tenant',
      host: 'localhost',
    })

    return { connection, storage, transaction }
  }

  function createProbe(requestSignal?: AbortSignal) {
    let finishQuery: (() => void) | undefined
    const executor = {
      query: vi.fn().mockImplementation(
        () =>
          new Promise((resolve) => {
            finishQuery = () => resolve({ rows: [] })
          })
      ),
    }
    const fixture = createHealthcheckFixture(executor, {
      requestSignal,
      StorageClass: UnscopedStoragePgDB,
    })

    return {
      ...fixture,
      executor,
      probeSignal: () => executor.query.mock.calls[0]?.[1]?.signal as AbortSignal | undefined,
      finishQuery: () => {
        if (!finishQuery) {
          throw new Error('Probe query has not started')
        }
        finishQuery()
      },
    }
  }

  function createPendingPoolExecutor() {
    const release = vi.fn()
    const client = Object.assign(new EventEmitter(), {
      query: vi.fn(() => new Promise(() => undefined)),
      release,
    }) as unknown as PoolClient & EventEmitter
    const connect = vi.fn((cb: (error: undefined, client: PoolClient) => void) =>
      cb(undefined, client)
    )
    const pool = { connect } as unknown as Pool

    return { client, connect, executor: new PgPoolExecutor(pool), release }
  }

  test('rejects and disposes the client when the healthcheck timeout elapses', async () => {
    const { client, executor, release } = createPendingPoolExecutor()
    const fixture = createHealthcheckFixture(executor, {
      StorageClass: UnscopedStoragePgDB,
    })
    const probe = fixture.storage.healthcheck()
    const rejection = expect(probe).rejects.toMatchObject(expectedAbortError)

    await vi.advanceTimersByTimeAsync(0)
    expect(client.query).toHaveBeenCalledWith(probeSql, undefined)

    await vi.advanceTimersToNextTimerAsync()

    await rejection
    expect(release).toHaveBeenCalledWith(expect.objectContaining(expectedAbortError))

    expect(fixture.connection.query).toHaveBeenCalledTimes(1)
    expect(fixture.connection.transaction).not.toHaveBeenCalled()
    expect(fixture.connection.setScope).not.toHaveBeenCalled()
  })

  test('rejects and disposes the client when the request is canceled in flight', async () => {
    const requestController = new AbortController()
    const { client, executor, release } = createPendingPoolExecutor()
    const fixture = createHealthcheckFixture(executor, {
      requestSignal: requestController.signal,
      StorageClass: UnscopedStoragePgDB,
    })
    const probe = fixture.storage.healthcheck()
    const rejection = expect(probe).rejects.toMatchObject(expectedAbortError)

    await vi.advanceTimersByTimeAsync(0)
    expect(client.query).toHaveBeenCalledWith(probeSql, undefined)

    requestController.abort()

    await rejection
    expect(release).toHaveBeenCalledWith(expect.objectContaining(expectedAbortError))
    expect(vi.getTimerCount()).toBe(0)
  })

  test('rejects before checkout when the request is already canceled', async () => {
    const requestController = new AbortController()
    requestController.abort()
    const { connect, executor } = createPendingPoolExecutor()
    const fixture = createHealthcheckFixture(executor, {
      requestSignal: requestController.signal,
      StorageClass: UnscopedStoragePgDB,
    })

    await expect(fixture.storage.healthcheck()).rejects.toMatchObject(expectedAbortError)

    expect(connect).not.toHaveBeenCalled()
    expect(vi.getTimerCount()).toBe(0)
  })

  test('uses the scoped readiness probe by default', async () => {
    const executor = {
      query: vi.fn().mockResolvedValue({ rows: [] }),
    } as unknown as DatabaseExecutor
    const fixture = createHealthcheckFixture(executor)

    await expect(fixture.storage.healthcheck()).resolves.toBeUndefined()

    expect(fixture.connection.query).not.toHaveBeenCalled()
    expect(fixture.connection.transaction).toHaveBeenCalledTimes(1)
    expect(fixture.connection.setScope).toHaveBeenCalledWith(fixture.transaction)
    expect(fixture.transaction.query).toHaveBeenCalledWith(probeSql, { signal: undefined })
    expect(fixture.transaction.commit).toHaveBeenCalledTimes(1)
  })

  test('clears the timeout and stops observing the request signal once the probe settles', async () => {
    const requestController = new AbortController()
    const probeFixture = createProbe(requestController.signal)
    const probe = probeFixture.storage.healthcheck()
    probeFixture.finishQuery()
    await expect(probe).resolves.toBeUndefined()

    expect(vi.getTimerCount()).toBe(0)

    requestController.abort()
    expect(probeFixture.probeSignal()?.aborted).toBe(false)
  })
})

describe('StoragePgDB error mapping', () => {
  test('preserves query name for pg errors thrown by inner SQL statements', async () => {
    const error = createPgError('08P01', 'no more connections allowed (max_client_conn)')
    error.severity = 'FATAL'
    error.routine = 'pooler_error'
    const transaction = {
      commit: vi.fn(),
      rollback: vi.fn(),
      isCompleted: vi.fn().mockReturnValue(false),
      query: vi.fn().mockRejectedValue(error),
    }
    const connection = {
      getAbortSignal: vi.fn().mockReturnValue(undefined),
      transaction: vi.fn().mockResolvedValue(transaction),
      setScope: vi.fn(),
    } as unknown as PgTenantConnection
    const storage = new TestStoragePgDB(connection, {
      tenantId: 'tenant-with-protocol-error',
      host: 'localhost',
    })

    const mappedError = await storage.runErrorMappingProbe().catch((error) => error)

    expect(mappedError).toMatchObject({
      code: 'DatabaseError',
      message: 'database error, code: 08P01',
      originalError: error,
      metadata: {
        code: '08P01',
        pgMessage: 'no more connections allowed (max_client_conn)',
        query: 'SELECT * FROM storage.buckets WHERE id = $1',
        queryName: 'FindBucketById',
      },
    })
    // severity/routine are set on the pg error but must not be duplicated into metadata.
    expect(JSON.parse(normalizeRawError(mappedError, 'info').raw ?? '').metadata).toEqual({
      code: '08P01',
      pgMessage: 'no more connections allowed (max_client_conn)',
      query: 'SELECT * FROM storage.buckets WHERE id = $1',
      queryName: 'FindBucketById',
    })
  })

  test('preserves query name for pg errors thrown while starting the transaction', async () => {
    const error = createPgError('08P01', 'no more connections allowed (max_client_conn)')
    error.severity = 'FATAL'
    error.routine = 'pooler_error'
    const connection = {
      getAbortSignal: vi.fn().mockReturnValue(undefined),
      transaction: vi.fn().mockRejectedValue(error),
      setScope: vi.fn(),
    } as unknown as PgTenantConnection
    const storage = new TestStoragePgDB(connection, {
      tenantId: 'tenant-with-transaction-setup-error',
      host: 'localhost',
    })

    const mappedError = await storage.runErrorMappingProbe().catch((error) => error)

    expect(mappedError).toMatchObject({
      code: 'DatabaseError',
      message: 'database error, code: 08P01',
      originalError: error,
      metadata: {
        code: '08P01',
        pgMessage: 'no more connections allowed (max_client_conn)',
        queryName: 'FindBucketById',
      },
    })
    expect(JSON.parse(normalizeRawError(mappedError, 'info').raw ?? '').metadata).toEqual({
      code: '08P01',
      pgMessage: 'no more connections allowed (max_client_conn)',
      queryName: 'FindBucketById',
    })
  })

  test('preserves query name for pg errors thrown by an unscoped executor', async () => {
    const error = createPgError('08006', 'connection failure')
    error.severity = 'FATAL'
    const connection = {
      getAbortSignal: vi.fn().mockReturnValue(undefined),
      query: vi.fn(() => {
        throw error
      }),
    } as unknown as PgTenantConnection
    const storage = new TestStoragePgDB(connection, {
      tenantId: 'tenant-with-unscoped-acquire-error',
      host: 'localhost',
    })

    const mappedError = await storage.runUnscopedErrorMappingProbe().catch((error) => error)

    expect(mappedError).toMatchObject({
      code: 'DatabaseError',
      originalError: error,
      metadata: {
        code: '08006',
        pgMessage: 'connection failure',
        queryName: 'CreateS3KeysTempTable',
      },
    })
    expect(JSON.parse(normalizeRawError(mappedError, 'info').raw ?? '').metadata).toEqual({
      code: '08006',
      pgMessage: 'connection failure',
      queryName: 'CreateS3KeysTempTable',
    })
  })

  test('passes through non-pg errors from transaction setup', async () => {
    const error = new Error('connection setup failed before pg error mapping')
    const connection = {
      getAbortSignal: vi.fn().mockReturnValue(undefined),
      transaction: vi.fn().mockRejectedValue(error),
      setScope: vi.fn(),
    } as unknown as PgTenantConnection
    const storage = new TestStoragePgDB(connection, {
      tenantId: 'tenant-with-non-pg-error',
      host: 'localhost',
    })

    await expect(storage.runErrorMappingProbe()).rejects.toBe(error)
  })

  test('does not attach query name to non-pg storage errors from transaction setup', async () => {
    // transaction() resolving without a handle makes runQuery throw
    // ERRORS.InternalError('Could not create transaction') — a StorageBackendError
    // whose originalError is not a pg error, so the gate must leave it untouched.
    const connection = {
      getAbortSignal: vi.fn().mockReturnValue(undefined),
      transaction: vi.fn().mockResolvedValue(undefined),
      setScope: vi.fn(),
    } as unknown as PgTenantConnection
    const storage = new TestStoragePgDB(connection, {
      tenantId: 'tenant-with-missing-transaction-handle',
      host: 'localhost',
    })

    const mappedError = await storage.runErrorMappingProbe().catch((error) => error)

    expect(mappedError).toMatchObject({
      code: 'InternalError',
      metadata: expect.not.objectContaining({ queryName: expect.anything() }),
    })
  })
})

describe('StoragePgDB countObjectsInBucket', () => {
  test('counts limited rows in SQL instead of streaming rows', async () => {
    const { storage, transaction } = createQueryCaptureStorage()
    transaction.query.mockResolvedValueOnce({ rows: [{ count: 42 }], rowCount: 1 })

    await expect(storage.countObjectsInBucket('bucket-1', 200_001)).resolves.toBe(42)

    const query = transaction.query.mock.calls[0]?.[0]
    expect(query?.text).toContain('SELECT COUNT(*)::int AS count')
    expect(query?.text).toContain('FROM storage.objects')
    expect(query?.text).toContain('WHERE bucket_id = $1')
    expect(query?.text).toContain('LIMIT $2')
    expect(query?.values).toEqual(['bucket-1', 200_001])
  })

  test('returns 0 when the limited count query returns no rows or 0', async () => {
    const { storage, transaction } = createQueryCaptureStorage()
    transaction.query.mockResolvedValueOnce({ rows: [{ count: 0 }], rowCount: 1 })
    transaction.query.mockResolvedValueOnce({ rows: [], rowCount: 0 })

    await expect(storage.countObjectsInBucket('empty-bucket', 10)).resolves.toBe(0)
    await expect(storage.countObjectsInBucket('missing-bucket', 10)).resolves.toBe(0)
  })

  test('scopes limited counts to exact object or folder subtree when prefix is given', async () => {
    const { storage, transaction } = createQueryCaptureStorage()
    transaction.query.mockResolvedValueOnce({ rows: [{ count: 3 }], rowCount: 1 })

    await expect(storage.countObjectsInBucket('bucket-1', 10, 'folder_1')).resolves.toBe(3)

    const query = transaction.query.mock.calls[0]?.[0]
    expect(query?.text).toContain(
      'WHERE bucket_id = $1 AND (name COLLATE "C" >= $2 AND name COLLATE "C" < $4 AND (name COLLATE "C" = $2 OR name COLLATE "C" >= $3))'
    )
    expect(query?.values).toEqual(['bucket-1', 'folder_1', 'folder_1/', 'folder_10', 10])
  })
})

describe('StoragePgDB listObjectNamesByPrefixes', () => {
  test('returns empty immediately when all prefixes are empty', async () => {
    const { storage, transaction } = createQueryCaptureStorage()

    await expect(storage.listObjectNamesByPrefixes('bucket-1', ['', ''])).resolves.toEqual([])
    expect(transaction.query).not.toHaveBeenCalled()
  })

  test('uses a single bounded range query for a single prefix', async () => {
    const { storage, transaction } = createQueryCaptureStorage()
    transaction.query.mockResolvedValueOnce({
      rows: [{ name: 'photos/a.png' }],
      rowCount: 1,
    })

    await expect(storage.listObjectNamesByPrefixes('bucket-1', ['photos'], 50)).resolves.toEqual([
      'photos/a.png',
    ])

    const query = transaction.query.mock.calls[0]?.[0]
    expect(query?.text).toContain('SELECT name')
    expect(query?.text).not.toContain('UNION')
    expect(query?.text).toContain('archived_at IS NULL')
    expect(query?.text).toContain('NOT is_delete_marker')
    expect(query?.text).toContain(
      '(name COLLATE "C" >= $2 AND name COLLATE "C" < $4 AND (name COLLATE "C" = $2 OR name COLLATE "C" >= $3))'
    )
    expect(query?.text).toContain('LIMIT $5')
    expect(query?.values).toEqual(['bucket-1', 'photos', 'photos/', 'photos0', 50])
  })

  test('queries exact names and folder subtrees without sibling prefix collisions', async () => {
    const { storage, transaction } = createQueryCaptureStorage()
    transaction.query.mockResolvedValueOnce({
      rows: [{ name: 'photos/a.png' }, { name: 'notes/todo.txt' }],
      rowCount: 2,
    })

    await expect(
      storage.listObjectNamesByPrefixes('bucket-1', ['photos', 'notes/', 'photos'], 100)
    ).resolves.toEqual(['photos/a.png', 'notes/todo.txt'])

    const query = transaction.query.mock.calls[0]?.[0]
    expect(query?.text).toContain('SELECT name')
    expect(query?.text).not.toContain('GROUP BY')
    expect(query?.text).toContain('UNION')
    expect(query?.text).toContain('archived_at IS NULL')
    expect(query?.text).toContain('NOT is_delete_marker')
    expect(query?.text).toContain(
      '(name COLLATE "C" >= $3 AND name COLLATE "C" < $5 AND (name COLLATE "C" = $3 OR name COLLATE "C" >= $4))'
    )
    expect(query?.text).toContain('(name COLLATE "C" >= $6 AND name COLLATE "C" < $7)')
    expect(query?.text).toContain('LIMIT $2')
    expect(query?.values).toEqual([
      'bucket-1',
      100,
      'photos',
      'photos/',
      'photos0',
      'notes/',
      'notes0',
    ])
  })
})

function createPgError(code: string, message: string): DatabaseError {
  const error = new DatabaseError(message, message.length, 'error')
  error.code = code
  return error
}
