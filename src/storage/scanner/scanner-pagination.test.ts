import { type Mock, vi } from 'vitest'

const backupBatchSend = vi.hoisted(() => vi.fn())

vi.mock('@storage/events', () => ({
  BackupObjectEvent: { batchSend: backupBatchSend },
  getStorageQueue: () => ({ produce: vi.fn() }),
}))

import { StorageBackendError } from '@internal/errors'
import { logSchema } from '@internal/monitoring'
import { S3_KEYS_SCRATCH_TABLE_QUALIFIED_PATTERN } from '@storage/database'
import { ObjectScanner } from '@storage/scanner/scanner'
import type { Storage } from '@storage/storage'

const S3_KEYS_SCRATCH_TABLE_QUALIFIED_REGEX = new RegExp(S3_KEYS_SCRATCH_TABLE_QUALIFIED_PATTERN)
// PostgreSQL caps identifiers at 63 bytes, and PRIMARY KEY appends `_pkey` (+5 bytes).
const MAX_POSTGRES_UNQUALIFIED_TABLE_BYTES = 58

class TestObjectScanner extends ObjectScanner {
  async collectAllDbObjects(bucket: string) {
    const pages = []

    for await (const page of this.listAllDbObjects(bucket, {
      signal: new AbortController().signal,
    })) {
      pages.push(...page)
    }

    return pages
  }

  async collectAllS3Objects(prefix: string, before?: Date) {
    const pages = []

    for await (const page of this.listAllS3Objects(prefix, {
      before,
      signal: new AbortController().signal,
    })) {
      pages.push(...page)
    }

    return pages
  }
}

function makeScanner(params: { listS3Objects?: Mock; listDbObjects?: Mock }) {
  const storage = {
    backend: {
      list: params.listS3Objects ?? vi.fn(),
    },
    db: {
      listObjects: params.listDbObjects ?? vi.fn(),
    },
  } as unknown as Storage

  return new TestObjectScanner(storage)
}

describe('ObjectScanner scratch table isolation', () => {
  test.each(['listOrphaned', 'deleteOrphans'] as const)(
    'isolates concurrent %s scans even when they start in the same millisecond',
    async (method) => {
      vi.spyOn(Date, 'now').mockReturnValue(1_234_567_890_123)

      const tables = new Map<string, Map<string, { key: string; size: number }>>()
      let insertArrivals = 0
      const insertGate = Promise.withResolvers<void>()
      let dropArrivals = 0
      const dropGate = Promise.withResolvers<void>()
      const db = {
        tenantId: 'tenant',
        tenant: vi.fn(() => ({ ref: 'tenant', host: 'localhost' })),
        createS3KeysTempTable: vi.fn(async (table: string) => {
          if (!tables.has(table)) tables.set(table, new Map())
        }),
        insertS3KeysIntoTempTable: vi.fn(
          async (table: string, rows: { key: string; size: number }[]) => {
            insertArrivals++
            if (insertArrivals === 2) insertGate.resolve()
            await insertGate.promise
            for (const row of rows) tables.get(table)?.set(row.key, row)
          }
        ),
        listS3KeysFromTempTable: vi.fn(async (table: string, after: string, limit: number) =>
          [...(tables.get(table)?.values() ?? [])]
            .filter((row) => row.key > after)
            .sort((a, b) => a.key.localeCompare(b.key))
            .slice(0, limit)
        ),
        findS3KeysInTempTable: vi.fn(async (table: string, keys: string[]) =>
          keys.filter((key) => tables.get(table)?.has(key)).map((key) => ({ key }))
        ),
        listObjects: vi.fn(async (bucket: string) => [
          { name: bucket, version: 'v1', metadata: { size: 1 } },
        ]),
        findObjectVersions: vi.fn(
          async (bucket: string, keys: { name: string; version: string }[]) =>
            keys.filter((key) => key.name === bucket && key.version === 'v1')
        ),
        deleteObjectVersions: vi.fn(async () => []),
        dropS3KeysTempTable: vi.fn(async (table: string) => {
          dropArrivals++
          if (dropArrivals === 2) dropGate.resolve()
          await dropGate.promise
          tables.delete(table)
        }),
      }
      const storage = {
        db,
        backend: {
          list: vi.fn(async (_bucket: string, options: { prefix: string }) => {
            const bucket = options.prefix.split('/')[1]
            return { keys: [{ name: `${bucket}/v1`, size: 1 }] }
          }),
        },
      } as unknown as Storage
      const scanners = [new ObjectScanner(storage), new ObjectScanner(storage)]
      const collect = async (scanner: ObjectScanner, bucket: string) => {
        const items = []
        const signal = new AbortController().signal
        const stream =
          method === 'listOrphaned'
            ? scanner.listOrphaned(bucket, { signal })
            : scanner.deleteOrphans(bucket, { deleteDbKeys: true, deleteS3Keys: true, signal })
        for await (const item of stream) {
          items.push(item)
        }
        return items
      }

      const [first, second] = await Promise.all([
        collect(scanners[0], 'bucket-a'),
        collect(scanners[1], 'bucket-b'),
      ])

      expect(first).toEqual([])
      expect(second).toEqual([])
      expect(backupBatchSend).not.toHaveBeenCalled()
      expect(db.deleteObjectVersions).not.toHaveBeenCalled()

      const createdTables = db.createS3KeysTempTable.mock.calls.map(([table]) => table)
      expect(createdTables).toHaveLength(2)
      expect(createdTables[0]).not.toBe(createdTables[1])
      for (const table of createdTables) {
        expect(table).toMatch(S3_KEYS_SCRATCH_TABLE_QUALIFIED_REGEX)
        expect(Buffer.byteLength(table.split('.')[1])).toBeLessThanOrEqual(
          MAX_POSTGRES_UNQUALIFIED_TABLE_BYTES
        )
      }
      expect(db.dropS3KeysTempTable.mock.calls.map(([table]) => table)).toEqual(
        expect.arrayContaining(createdTables)
      )
      expect(tables.size).toBe(0)
    }
  )
})

describe('ObjectScanner pagination regressions', () => {
  test('continues within a key when object versions cross a database page boundary', async () => {
    const firstPage = Array.from({ length: 1000 }, (_, index) => ({
      name: 'deep-key',
      version: `version-${String(index).padStart(4, '0')}`,
      metadata: { size: index },
    }))
    const listDbObjects = vi
      .fn()
      .mockResolvedValueOnce(firstPage)
      .mockResolvedValueOnce([
        { name: 'deep-key', version: 'version-1000', metadata: { size: 1000 } },
        { name: 'sibling', version: 'version-0001', metadata: { size: 1 } },
      ])

    const scanner = makeScanner({ listDbObjects })
    const objects = await scanner.collectAllDbObjects('bucket')

    expect(objects).toHaveLength(1002)
    expect(objects.at(-2)).toEqual({ name: 'deep-key', version: 'version-1000', size: 1000 })
    expect(objects.at(-1)).toEqual({ name: 'sibling', version: 'version-0001', size: 1 })
    expect(listDbObjects.mock.calls[1]).toEqual([
      'bucket',
      'id,name,version,metadata',
      1000,
      undefined,
      'deep-key',
      'version-0999',
      { noncurrentVersions: 'include', deleteMarkers: 'exclude' },
    ])
  })

  test('retains a null version cursor after a legacy null-version row', async () => {
    const firstPage = [
      ...Array.from({ length: 999 }, (_, index) => ({
        name: `before-${String(index).padStart(4, '0')}`,
        version: 'version-1',
        metadata: { size: index },
      })),
      { name: 'legacy-key', version: null, metadata: { size: 1 } },
    ]
    const listDbObjects = vi
      .fn()
      .mockResolvedValueOnce(firstPage)
      .mockResolvedValueOnce([{ name: 'sibling', version: 'version-1', metadata: { size: 3 } }])

    const scanner = makeScanner({ listDbObjects })
    const objects = await scanner.collectAllDbObjects('bucket')

    expect(objects).toHaveLength(1001)
    expect(objects.at(-1)).toEqual({ name: 'sibling', version: 'version-1', size: 3 })
    expect(listDbObjects.mock.calls[1]).toEqual([
      'bucket',
      'id,name,version,metadata',
      1000,
      undefined,
      'legacy-key',
      null,
      { noncurrentVersions: 'include', deleteMarkers: 'exclude' },
    ])
  })

  test('continues scanning S3 pages after an empty filtered page when a continuation token remains', async () => {
    const listS3Objects = vi
      .fn()
      .mockResolvedValueOnce({
        keys: [
          { name: 'old-orphan-a/v0', size: 30 },
          { name: 'old-orphan-a/v0.info', size: 1 },
        ],
        nextToken: 'page-2',
      })
      .mockResolvedValueOnce({
        keys: [],
        nextToken: 'page-3',
      })
      .mockResolvedValueOnce({
        keys: [
          { name: 'old-orphan-b/v1', size: 10 },
          { name: 'old-orphan-b/v1.info', size: 1 },
          { name: 'old-orphan-c/v2', size: 20 },
        ],
        nextToken: undefined,
      })

    const scanner = makeScanner({ listS3Objects })

    await expect(scanner.collectAllS3Objects('tenant/bucket')).resolves.toEqual([
      { name: 'old-orphan-a/v0', size: 30 },
      { name: 'old-orphan-b/v1', size: 10 },
      { name: 'old-orphan-c/v2', size: 20 },
    ])

    expect(listS3Objects).toHaveBeenCalledTimes(3)
    expect(listS3Objects.mock.calls[0][1]).toMatchObject({
      prefix: 'tenant/bucket/',
    })
    expect(listS3Objects.mock.calls[1][1]).toMatchObject({
      prefix: 'tenant/bucket/',
      nextToken: 'page-2',
    })
    expect(listS3Objects.mock.calls[2][1]).toMatchObject({
      prefix: 'tenant/bucket/',
      nextToken: 'page-3',
    })
  })
})

describe('ObjectScanner leading slashes and exact keys', () => {
  type DbRow = { name: string; version: string | null; size?: number }

  function makeScanStorage(options: {
    s3Keys?: { key: string; size: number }[]
    dbRows?: DbRow[]
    listedS3?: { name: string; size: number }[]
    headObject?: Mock
    findObjectVersions?: Mock
    findLegacyObjects?: Mock
  }) {
    const s3Keys = options.s3Keys ?? []
    const dbRows = options.dbRows ?? []
    const storedKeySet = new Set(s3Keys.map((entry) => entry.key))
    const legacyNames = new Set(dbRows.filter((row) => row.version === null).map((row) => row.name))

    return {
      backend: {
        list: vi.fn(async () => ({ keys: options.listedS3 ?? [] })),
        ...(options.headObject ? { headObject: options.headObject } : {}),
      },
      db: {
        tenantId: 'tenant',
        tenant: vi.fn(() => ({ ref: 'tenant', host: 'localhost' })),
        createS3KeysTempTable: vi.fn(),
        insertS3KeysIntoTempTable: vi.fn(),
        dropS3KeysTempTable: vi.fn(),
        listS3KeysFromTempTable: vi.fn(async () => s3Keys),
        findS3KeysInTempTable: vi.fn(async (_table: string, lookup: string[]) =>
          lookup.filter((key) => storedKeySet.has(key)).map((key) => ({ key }))
        ),
        listObjects: vi.fn(async () =>
          dbRows.map((row) => ({
            name: row.name,
            version: row.version,
            metadata: { size: row.size ?? 1 },
          }))
        ),
        findObjectVersions:
          options.findObjectVersions ??
          vi.fn(async (_bucket: string, lookup: { name: string; version: string }[]) =>
            lookup.filter((item) =>
              dbRows.some((row) => row.name === item.name && row.version === item.version)
            )
          ),
        findLegacyObjects:
          options.findLegacyObjects ??
          vi.fn(async (_bucket: string, names: string[]) =>
            names.filter((name) => legacyNames.has(name)).map((name) => ({ name }))
          ),
      },
    } as unknown as Storage
  }

  async function collect<T>(stream: AsyncIterable<T>): Promise<T[]> {
    const items: T[] = []
    for await (const item of stream) items.push(item)
    return items
  }

  function expectSkippedWarning(warning: Mock<typeof logSchema.warning>, skipped: number) {
    expect(warning).toHaveBeenCalledExactlyOnceWith(
      expect.anything(),
      expect.any(String),
      expect.objectContaining({
        type: 'orphan',
        tenantId: 'tenant',
        project: 'tenant',
        metadata: JSON.stringify({ bucketId: 'bucket', skipped }),
      })
    )
  }

  // The integration tests cannot cover leading `//`: RustFS rejects keys that contain `//`.
  test.each([
    { live: { name: '/cat.txt', version: null }, stored: '/cat.txt' },
    { live: { name: '//cat.txt', version: null }, stored: '//cat.txt' },
    { live: { name: '/folder/cat.txt', version: null }, stored: '/folder/cat.txt' },
    { live: { name: '/cat.txt', version: 'v1' }, stored: '/cat.txt/v1' },
  ])('keeps $stored on both S3 and DB sides when $live.name is live', async ({ live, stored }) => {
    const storage = makeScanStorage({
      s3Keys: [stored, 'folder/orphan.txt'].map((key) => ({ key, size: 1 })),
      dbRows: [live],
    })

    const results = await collect(
      new ObjectScanner(storage).listOrphaned('bucket', { signal: new AbortController().signal })
    )

    expect(results).toEqual([
      { type: 's3Orphans', value: [{ name: 'folder', version: 'orphan.txt', size: 1 }] },
    ])
  })

  test.each([
    {
      liveName: 'cat',
      orphanKey: '/cat',
      expectedPayload: { key: '/cat', name: '', version: 'cat' },
    },
    { liveName: '/cat', orphanKey: 'cat', expectedPayload: null },
    { liveName: '/folder/cat', orphanKey: '/folder/cat/', expectedPayload: null },
  ])(
    'distinguishes live $liveName from orphan $orphanKey and only queues compatible keys',
    async ({ liveName, orphanKey, expectedPayload }) => {
      const warning = vi.spyOn(logSchema, 'warning').mockImplementation(() => {})
      const scanner = new ObjectScanner(
        makeScanStorage({
          s3Keys: [
            { key: liveName, size: 2 },
            { key: orphanKey, size: 3 },
          ],
          dbRows: [{ name: liveName, version: null, size: 2 }],
        })
      )
      const signal = new AbortController().signal

      const listed = await collect(scanner.listOrphaned('bucket', { signal }))
      expect(listed).toEqual([{ type: 's3Orphans', value: [{ name: orphanKey, size: 3 }] }])
      expect(warning).not.toHaveBeenCalled()

      const deleted = await collect(scanner.deleteOrphans('bucket', { deleteS3Keys: true, signal }))
      if (!expectedPayload) {
        expect(deleted).toEqual([])
        expect(backupBatchSend).not.toHaveBeenCalled()
        expectSkippedWarning(warning, 1)
        return
      }

      expect(deleted).toEqual(listed)
      expect(warning).not.toHaveBeenCalled()
      expect(backupBatchSend).toHaveBeenCalledExactlyOnceWith([
        expect.objectContaining({
          deleteOriginal: true,
          bucketId: 'bucket',
          size: 3,
          ...expectedPayload,
        }),
      ])
    }
  )

  test('only reports queued deletions and warns once per batch of skipped keys', async () => {
    const warning = vi.spyOn(logSchema, 'warning').mockImplementation(() => {})
    const storage = makeScanStorage({
      s3Keys: [
        { key: 'orphan.txt', size: 4 },
        { key: 'doc.txt', size: 5 },
        { key: 'doc.txt/v1', size: 6 },
        { key: 'doc.txt/v2', size: 7 },
        { key: 'folder/', size: 8 },
      ],
      dbRows: [{ name: 'doc.txt', version: 'v1', size: 6 }],
    })

    const deleted = await collect(
      new ObjectScanner(storage).deleteOrphans('bucket', {
        deleteS3Keys: true,
        signal: new AbortController().signal,
      })
    )

    expect(deleted).toEqual([
      { type: 's3Orphans', value: [{ name: 'doc.txt', version: 'v2', size: 7 }] },
    ])
    expect(backupBatchSend).toHaveBeenCalledExactlyOnceWith([
      expect.objectContaining({ key: 'doc.txt/v2', name: 'doc.txt', version: 'v2', size: 7 }),
    ])
    expectSkippedWarning(warning, 3)
  })

  test('defers keys when legacy workers would copy and delete with different separators', async () => {
    try {
      vi.stubEnv('TUS_USE_FILE_VERSION_SEPARATOR', 'true')
      vi.resetModules()
      const [{ logSchema: reloadedLogSchema }, { ObjectScanner: ReloadedObjectScanner }] =
        await Promise.all([import('@internal/monitoring'), import('./scanner')])
      const warning = vi.spyOn(reloadedLogSchema, 'warning').mockImplementation(() => {})
      const storage = makeScanStorage({ s3Keys: [{ key: 'folder/doc-$v-v1', size: 1 }] })

      const deleted = await collect(
        new ReloadedObjectScanner(storage).deleteOrphans('bucket', {
          tmpTable: 'keys',
          deleteS3Keys: true,
          signal: new AbortController().signal,
        })
      )
      expect(storage.db.findObjectVersions).toHaveBeenCalledExactlyOnceWith(
        'bucket',
        [{ name: 'folder/doc', version: 'v1' }],
        'name,version'
      )
      expect(deleted).toEqual([])
      expect(backupBatchSend).not.toHaveBeenCalled()
      expectSkippedWarning(warning, 1)
    } finally {
      vi.unstubAllEnvs()
      vi.resetModules()
    }
  })

  test('skips findLegacyObjects when aborted while findObjectVersions is running', async () => {
    const controller = new AbortController()
    const findLegacyObjects = vi.fn(async () => [])
    const storage = makeScanStorage({
      s3Keys: [{ key: 'folder/orphan.txt', size: 1 }],
      findObjectVersions: vi.fn(async () => {
        controller.abort()
        return []
      }),
      findLegacyObjects,
    })

    const orphans = await collect(
      new ObjectScanner(storage).listOrphaned('bucket', { signal: controller.signal })
    )

    expect(orphans).toEqual([])
    expect(findLegacyObjects).not.toHaveBeenCalled()
  })

  test('keeps live legacy .info objects out of database orphans while reporting missing ones', async () => {
    const existingInfoKeys = new Set([
      'tenant/bucket/notes.info',
      'tenant/bucket/folder/notes.info',
    ])
    const missingError = StorageBackendError.fromError(
      Object.assign(new Error('missing'), {
        name: 'NoSuchKey',
        $metadata: { httpStatusCode: 404 },
      })
    )
    const headObject = vi.fn(async (_bucket: string, key: string) => {
      if (existingInfoKeys.has(key)) return { size: 4 }
      throw missingError
    })
    const storage = makeScanStorage({
      listedS3: [
        { name: 'notes.info', size: 4 },
        { name: 'folder/notes.info', size: 4 },
      ],
      dbRows: [
        { name: 'notes.info', version: null, size: 4 },
        { name: 'folder/notes.info', version: null, size: 4 },
        { name: 'missing.info', version: null, size: 4 },
        { name: 'notes.info', version: 'v1', size: 4 },
      ],
      headObject,
    })

    const results = await collect(
      new ObjectScanner(storage).listOrphaned('bucket', { signal: new AbortController().signal })
    )

    expect(results).toEqual([
      {
        type: 'dbOrphans',
        value: [
          { name: 'missing.info', size: 4 },
          { name: 'notes.info', version: 'v1', size: 4 },
        ],
      },
    ])
    expect(headObject).toHaveBeenCalledTimes(3)
    expect(headObject).toHaveBeenCalledWith(
      expect.any(String),
      'tenant/bucket/notes.info',
      undefined,
      expect.objectContaining({ confirmMissing: true })
    )
  })

  test('propagates non-missing headObject errors when checking legacy .info rows', async () => {
    const transientError = StorageBackendError.fromError(
      Object.assign(new Error('unavailable'), {
        name: 'ServiceUnavailable',
        $metadata: { httpStatusCode: 503 },
      })
    )
    const storage = makeScanStorage({
      dbRows: [{ name: 'notes.info', version: null, size: 4 }],
      headObject: vi.fn(async () => {
        throw transientError
      }),
    })

    await expect(
      collect(
        new ObjectScanner(storage).listOrphaned('bucket', { signal: new AbortController().signal })
      )
    ).rejects.toBe(transientError)
  })
})
