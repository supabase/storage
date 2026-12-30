import { type Mock, vi } from 'vitest'

const backupBatchSend = vi.hoisted(() => vi.fn())

vi.mock('@storage/events', () => ({
  BackupObjectEvent: { batchSend: backupBatchSend },
  getStorageQueue: () => ({ produce: vi.fn() }),
}))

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

describe('ObjectScanner leading slashes', () => {
  // The integration tests cannot cover this: RustFS rejects keys that contain `//`.
  test.each([
    { live: { name: '/cat.txt', version: null }, stored: '/cat.txt' },
    { live: { name: '//cat.txt', version: null }, stored: '//cat.txt' },
    { live: { name: '/folder/cat.txt', version: null }, stored: '/folder/cat.txt' },
    { live: { name: '/cat.txt', version: 'v1' }, stored: '/cat.txt/v1' },
    // Both keys parse to an empty name, so deleting `cat.txt` would hit `/cat.txt`.
    { live: { name: '/cat.txt', version: null }, stored: 'cat.txt' },
  ])('keeps $stored when $live.name is live', async ({ live, stored }) => {
    const keys = [stored, 'folder/orphan.txt'].map((key) => ({ key, size: 1 }))
    const storage = {
      backend: { list: vi.fn(async () => ({ keys: [] })) },
      db: {
        tenantId: 'tenant',
        createS3KeysTempTable: vi.fn(),
        dropS3KeysTempTable: vi.fn(),
        listS3KeysFromTempTable: vi.fn(async () => keys),
        listObjects: vi.fn(async () => []),
        findObjectVersions: vi.fn(async (_bucket: string, objects: (typeof live)[]) =>
          objects.filter((o) => o.name === live.name && o.version === live.version)
        ),
        findLegacyObjects: vi.fn(async (_bucket: string, names: string[]) =>
          names
            .filter((name) => live.version === null && name === live.name)
            .map((name) => ({ name }))
        ),
      },
    } as unknown as Storage

    const orphans = []
    for await (const result of new ObjectScanner(storage).listOrphaned('bucket', {
      signal: new AbortController().signal,
    })) {
      orphans.push(...result.value)
    }

    expect(orphans).toEqual([{ name: 'folder', version: 'orphan.txt', size: 1 }])
  })
})
