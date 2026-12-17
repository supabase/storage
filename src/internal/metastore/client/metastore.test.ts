import { pg } from '../adapters/postgres'
import {
  camelToSnake,
  collection,
  createMetastore,
  defineCollections,
  type MetastoreAdapter,
  MetastoreValidationError,
  NotSupportedError,
  type Row,
  resolveColumns,
  t,
} from './index'

/** Every call fails: these tests are about what the client refuses before it calls the adapter. */
function unreachableAdapter(over: Partial<MetastoreAdapter> = {}): MetastoreAdapter {
  const fail = () => Promise.reject(new Error('the adapter must not be called'))
  return {
    name: 'unreachable',
    schema: { migrate: fail, verify: fail },
    close: async () => {},
    get: fail,
    put: fail,
    delete: fail,
    list: fail,
    ...over,
  }
}

const credentials = collection({
  table: 'tenants_s3_credentials',
  columns: {
    tenantId: t.string().adapterType(pg.varchar(64)),
    id: t.string(),
    accessKey: t.string().max(8),
    scopes: t.array(t.string()).optional(),
    uses: t.number().default(0),
    active: t.boolean(),
    kind: t.enum('read', 'write'),
    note: t.string().nullable(),
    createdAt: t.timestamp(),
  },
  key: ['tenantId', 'id'],
  indexes: { byAccessKey: ['accessKey'], byKind: ['kind', 'accessKey'] },
})

const row = (): Row<typeof credentials> => ({
  tenantId: 'tenant',
  id: 'a',
  accessKey: 'key',
  uses: 0,
  active: true,
  kind: 'read',
  note: null,
  createdAt: new Date(),
})

describe('metastore client', () => {
  const metastore = createMetastore({
    adapter: unreachableAdapter(),
    collections: defineCollections({ credentials }),
  })
  const rows = metastore.collection('credentials')

  describe('collection definitions', () => {
    const columns = {
      id: t.string(),
      flag: t.boolean(),
      at: t.timestamp(),
      late: t.timestamp().optional(),
    }

    it('refuses a key or index on a column that cannot be compared for equality', () => {
      // @ts-expect-error a boolean cannot be a key column
      expect(() => collection({ table: 'a', columns, key: ['flag'] })).toThrow(
        /string, number or enum/
      )
      expect(() =>
        // @ts-expect-error a boolean cannot be an index column
        collection({ table: 'a', columns, key: ['id'], indexes: { byFlag: ['flag'] } })
      ).toThrow(/string, number or enum/)
    })

    it('refuses a key that is empty, too long, repeated or optional', () => {
      expect(() => collection({ table: 'a', columns, key: [] as unknown as ['id'] })).toThrow(
        /one or two columns/
      )
      expect(() =>
        collection({
          table: 'a',
          columns: { a: t.string(), b: t.string(), c: t.string() },
          key: ['a', 'b', 'c'] as unknown as ['a', 'b'],
        })
      ).toThrow(/one or two columns/)
      expect(() => collection({ table: 'a', columns, key: ['id', 'id'] })).toThrow(/twice/)
      expect(() =>
        // @ts-expect-error an optional column cannot be a key column
        collection({ table: 'a', columns: { id: t.string().optional() }, key: ['id'] })
      ).toThrow(/must be required/)
    })

    it('refuses an expiry column that is not a required timestamp outside the key', () => {
      // @ts-expect-error not a timestamp
      expect(() => collection({ table: 'a', columns, key: ['id'], ttl: 'id' })).toThrow(
        /required timestamp/
      )
      // @ts-expect-error optional
      expect(() => collection({ table: 'a', columns, key: ['id'], ttl: 'late' })).toThrow(
        /required timestamp/
      )
      expect(collection({ table: 'a', columns, key: ['id'], ttl: 'at' }).ttl).toBe('at')
    })

    it('refuses two collections on one table and two columns under one stored name', () => {
      const a = collection({ table: 'same', columns, key: ['id'] })
      const b = collection({ table: 'same', columns, key: ['id'] })
      expect(() => defineCollections({ a, b })).toThrow(/same/)

      const clash = collection({
        table: 'a',
        columns: { id: t.string(), other: t.string().column('id') },
        key: ['id'],
      })
      expect(() => resolveColumns(clash)).toThrow()
      const version = collection({
        table: 'a',
        columns: { id: t.string(), version: t.string() },
        key: ['id'],
      })
      expect(() => resolveColumns(version)).toThrow()
    })

    it('names stored columns as declared, or in snake case, unless the column says otherwise', () => {
      const c = collection({
        table: 'a',
        columns: { tenantId: t.string(), expiresAt: t.timestamp().column('ttl') },
        key: ['tenantId'],
      })

      expect(resolveColumns(c).map((column) => column.name)).toEqual(['tenantId', 'ttl'])
      expect(resolveColumns(c, camelToSnake).map((column) => column.name)).toEqual([
        'tenant_id',
        'ttl',
      ])
    })

    it('only accepts a storage type that can hold the column', () => {
      t.string().adapterType(pg.varchar(10))
      t.number().adapterType(pg.bigint())
      // @ts-expect-error an integer column cannot hold a string
      t.string().adapterType(pg.integer())
      // @ts-expect-error a text column cannot hold a timestamp
      t.timestamp().adapterType(pg.text())
    })
  })

  describe('rows', () => {
    it('refuses a row with a missing, mistyped or oversized value', async () => {
      const { accessKey: _, ...missing } = row()
      // @ts-expect-error accessKey is required
      await expect(rows.put(missing)).rejects.toBeInstanceOf(MetastoreValidationError)
      // @ts-expect-error active is a boolean
      await expect(rows.put({ ...row(), active: 'yes' })).rejects.toBeInstanceOf(
        MetastoreValidationError
      )
      // @ts-expect-error kind is one of the declared values
      await expect(rows.put({ ...row(), kind: 'admin' })).rejects.toBeInstanceOf(
        MetastoreValidationError
      )
      await expect(rows.put({ ...row(), accessKey: 'far too long' })).rejects.toThrow(
        /longer than 8/
      )
      await expect(rows.put({ ...row(), uses: Number.NaN })).rejects.toBeInstanceOf(
        MetastoreValidationError
      )
      await expect(rows.put({ ...row(), createdAt: new Date('nope') })).rejects.toBeInstanceOf(
        MetastoreValidationError
      )
      await expect(
        rows.put({ ...row(), scopes: Array.from({ length: 50_000 }, () => 'a-long-scope-name') })
      ).rejects.toThrow(/byte limit/)
    })

    it('refuses a key that lacks a column', async () => {
      // @ts-expect-error id is part of the key
      await expect(rows.get({ tenantId: 'tenant' })).rejects.toBeInstanceOf(
        MetastoreValidationError
      )
      // @ts-expect-error id is part of the key
      await expect(rows.delete({ tenantId: 'tenant' })).rejects.toBeInstanceOf(
        MetastoreValidationError
      )
    })
  })

  describe('queries', () => {
    it('refuses a where that skips the leading column or names another column', async () => {
      // @ts-expect-error tenantId is required
      await expect(rows.list({ where: { id: 'a' } })).rejects.toBeInstanceOf(
        MetastoreValidationError
      )
      // @ts-expect-error accessKey is not a key column
      await expect(rows.list({ where: { tenantId: 't', accessKey: 'k' } })).rejects.toBeInstanceOf(
        MetastoreValidationError
      )
      await expect(
        // @ts-expect-error tenantId is not a column of this index
        rows.index('byKind').list({ where: { kind: 'read', tenantId: 't' } })
      ).rejects.toBeInstanceOf(MetastoreValidationError)
      // @ts-expect-error kind comes before accessKey in this index
      await expect(rows.index('byKind').list({ where: { accessKey: 'k' } })).rejects.toBeInstanceOf(
        MetastoreValidationError
      )
    })

    it('refuses an index or a collection that was not declared', () => {
      // @ts-expect-error not an index of this collection
      expect(() => rows.index('byNote')).toThrow(MetastoreValidationError)
      // @ts-expect-error not a collection of this metastore
      expect(() => metastore.collection('tenants')).toThrow(MetastoreValidationError)
    })

    it('refuses a limit outside 1 to 1000', async () => {
      for (const limit of [0, -1, 1.5, 1001]) {
        await expect(rows.list({ where: { tenantId: 't' }, limit })).rejects.toBeInstanceOf(
          MetastoreValidationError
        )
      }
    })

    it('says so when the adapter cannot scan', async () => {
      await expect(rows.scan()).rejects.toBeInstanceOf(NotSupportedError)
    })
  })

  describe('start', () => {
    it('runs the adapter start once, and again after a failed one', async () => {
      let starts = 0
      const flaky = createMetastore({
        adapter: unreachableAdapter({
          start: async () => {
            starts++
            if (starts === 1) throw new Error('not yet')
          },
        }),
        collections: defineCollections({ credentials }),
      })

      await expect(flaky.start()).rejects.toThrow('not yet')
      await flaky.start()
      await flaky.start()

      expect(starts).toBe(2)
    })

    it('runs migrations only when told to', async () => {
      let migrations = 0
      const adapter = unreachableAdapter({
        schema: {
          migrate: async () => {
            migrations++
          },
          verify: async () => [],
        },
      })
      const collections = defineCollections({ credentials })

      await createMetastore({ adapter, collections }).start()
      await createMetastore({ adapter, collections, schema: { migrate: false } }).start()
      expect(migrations).toBe(0)

      await createMetastore({ adapter, collections, schema: { migrate: true } }).start()
      expect(migrations).toBe(1)
    })
  })
})
