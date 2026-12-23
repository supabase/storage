import {
  type AnyColumn,
  camelToSnake,
  collection,
  createMetastore,
  defineCollections,
  type MetastoreAdapter,
  MetastoreValidationError,
  NotSupportedError,
  type PutOptions,
  type Row,
  resolveLayout,
  type Stored,
  t,
  type Version,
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
    tenantId: t.string(),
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

/** A write that overwrites whatever is there. */
const any = { expect: 'any' } as const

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
      expect(() => collection({ table: 'a', columns, key: ['flag'] })).toThrow(/string or enum/)
      expect(() =>
        // @ts-expect-error a boolean cannot be an index column
        collection({ table: 'a', columns, key: ['id'], indexes: { byFlag: ['flag'] } })
      ).toThrow(/string, integer or enum/)
    })

    it('keys on strings only, and indexes strings and integers', () => {
      const numbers = { id: t.string(), ratio: t.number(), rank: t.integer() }

      // @ts-expect-error a number cannot be a key column
      expect(() => collection({ table: 'a', columns: numbers, key: ['ratio'] })).toThrow(
        /string or enum/
      )
      // @ts-expect-error neither can an integer
      expect(() => collection({ table: 'a', columns: numbers, key: ['rank'] })).toThrow(
        /string or enum/
      )
      expect(() =>
        // @ts-expect-error a number that may have a fraction cannot be an index column
        collection({ table: 'a', columns: numbers, key: ['id'], indexes: { byRatio: ['ratio'] } })
      ).toThrow(/string, integer or enum/)
      expect(
        collection({ table: 'a', columns: numbers, key: ['id'], indexes: { byRank: ['rank'] } })
          .indexes.byRank
      ).toEqual(['rank'])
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
      expect(() =>
        // @ts-expect-error neither can a column with a default
        collection({ table: 'a', columns: { id: t.string().default('one') }, key: ['id'] })
      ).toThrow(/cannot have a default/)
    })

    it('refuses a default or an enum value that the column itself would refuse', () => {
      const open = (columns: Record<string, AnyColumn>, indexed?: string) =>
        createMetastore({
          adapter: unreachableAdapter(),
          collections: defineCollections({
            declared: collection({
              table: 'declared',
              columns: { id: t.string(), ...columns },
              key: ['id'],
              indexes: indexed ? { byIt: [indexed as 'id'] } : {},
            }),
          }),
        })

      expect(() => open({ code: t.string().max(3).default('toolong') })).toThrow(
        /longer than 3 characters/
      )
      expect(() => open({ note: t.string().default('a\u0000b') })).toThrow(/NUL character/)
      // An enum value of an index column is a value a backend keys on.
      expect(() => open({ kind: t.enum('ok', '') }, 'kind')).toThrow(/cannot be empty/)
      expect(() => open({ kind: t.enum('ok', 'a\ud800') })).toThrow(/surrogate pair/)
      // The same declarations with values the columns take.
      expect(() => open({ code: t.string().max(3).default('abc') })).not.toThrow()
      expect(() => open({ kind: t.enum('ok', 'fine') }, 'kind')).not.toThrow()
    })

    it('refuses max() on a column type whose length the client does not check', () => {
      // @ts-expect-error an array has no max()
      expect(() => t.array(t.string()).max(10)).toThrow(/string and bytes columns, not array/)
      // @ts-expect-error neither has a json column
      expect(() => t.json().max(4096)).toThrow(/not json/)
      // @ts-expect-error nor an integer
      expect(() => t.integer().max(5)).toThrow(/not integer/)

      expect(t.string().optional().max(3).def.max).toBe(3)
      expect(t.bytes().max(16).def.max).toBe(16)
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
      expect(() => resolveLayout(clash)).toThrow()
      const version = collection({
        table: 'a',
        columns: { id: t.string(), version: t.string() },
        key: ['id'],
      })
      expect(() => resolveLayout(version)).toThrow()
    })

    it('names stored columns as declared, or in snake case, unless the column says otherwise', () => {
      const c = collection({
        table: 'a',
        columns: { tenantId: t.string(), expiresAt: t.timestamp().column('ttl') },
        key: ['tenantId'],
      })

      expect(resolveLayout(c).columns.map((column) => column.name)).toEqual(['tenantId', 'ttl'])
      expect(resolveLayout(c, camelToSnake).columns.map((column) => column.name)).toEqual([
        'tenant_id',
        'ttl',
      ])
    })
  })

  describe('rows', () => {
    it('refuses a row with a missing, mistyped or oversized value', async () => {
      const { accessKey: _, ...missing } = row()
      // @ts-expect-error accessKey is required
      await expect(rows.put(missing, any)).rejects.toBeInstanceOf(MetastoreValidationError)
      // @ts-expect-error active is a boolean
      await expect(rows.put({ ...row(), active: 'yes' }, any)).rejects.toBeInstanceOf(
        MetastoreValidationError
      )
      // @ts-expect-error kind is one of the declared values
      await expect(rows.put({ ...row(), kind: 'admin' }, any)).rejects.toBeInstanceOf(
        MetastoreValidationError
      )
      await expect(rows.put({ ...row(), accessKey: 'far too long' }, any)).rejects.toThrow(
        /longer than 8/
      )
      await expect(rows.put({ ...row(), uses: Number.NaN }, any)).rejects.toBeInstanceOf(
        MetastoreValidationError
      )
      await expect(rows.put({ ...row(), createdAt: new Date('nope') }, any)).rejects.toBeInstanceOf(
        MetastoreValidationError
      )
      await expect(
        rows.put(
          { ...row(), scopes: Array.from({ length: 50_000 }, () => 'a-long-scope-name') },
          any
        )
      ).rejects.toThrow(/byte limit/)
    })

    it('refuses a value that one of the backends could not store', async () => {
      // DynamoDB takes no empty string in a key or an index.
      await expect(rows.put({ ...row(), id: '' }, any)).rejects.toThrow(/cannot be empty/)
      await expect(rows.put({ ...row(), accessKey: '' }, any)).rejects.toThrow(/cannot be empty/)
      await expect(rows.get({ tenantId: 'tenant', id: '' })).rejects.toThrow(/cannot be empty/)
      await expect(rows.list({ where: { tenantId: '' } })).rejects.toThrow(/cannot be empty/)
      // DynamoDB bounds the size of a number, Postgres that of a bigint.
      for (const uses of [1e300, -1e300, 1e-200]) {
        await expect(rows.put({ ...row(), uses }, any)).rejects.toBeInstanceOf(
          MetastoreValidationError
        )
      }
      const counters = createMetastore({
        adapter: unreachableAdapter(),
        collections: defineCollections({
          counters: collection({
            table: 'counters',
            columns: { id: t.string(), value: t.bigint() },
            key: ['id'],
          }),
        }),
      }).collection('counters')
      for (const value of [2n ** 63n, -(2n ** 63n) - 1n]) {
        await expect(counters.put({ id: 'a', value }, any)).rejects.toThrow(/64-bit/)
      }
    })

    it('refuses a string that a backend would refuse or store as another string', async () => {
      // Postgres takes no NUL in text. Half of a surrogate pair is replaced on the way
      // in, so two different keys would name one row.
      for (const [text, problem] of [
        ['a\u0000b', /NUL character/],
        ['a\ud800', /surrogate pair/],
        ['\udc00a', /surrogate pair/],
      ] as const) {
        await expect(rows.put({ ...row(), id: text }, any)).rejects.toThrow(problem)
        await expect(rows.put({ ...row(), note: text }, any)).rejects.toThrow(problem)
        await expect(rows.put({ ...row(), scopes: ['ok', text] }, any)).rejects.toThrow(problem)
        await expect(rows.get({ tenantId: 'tenant', id: text })).rejects.toThrow(problem)
        await expect(rows.list({ where: { tenantId: text } })).rejects.toThrow(problem)
      }
      for (const refused of [
        rows.put({ ...row(), id: 'a\u0000b' }, any),
        rows.get({ tenantId: 'tenant', id: 'a\ud800' }),
      ]) {
        await expect(refused).rejects.toBeInstanceOf(MetastoreValidationError)
      }

      // A whole pair is a character like any other.
      const stored: Record<string, unknown>[] = []
      const reachable = createMetastore({
        adapter: unreachableAdapter({
          put: async (_c, written) => {
            stored.push(written)
            return { ok: true, version: 'v' as Version }
          },
        }),
        collections: defineCollections({ credentials }),
      }).collection('credentials')
      await reachable.put({ ...row(), note: 'smile \ud83d\ude00' }, any)
      expect(stored[0].note).toBe('smile \ud83d\ude00')
    })

    it('refuses a json value that is not plain JSON', async () => {
      const documents = createMetastore({
        adapter: unreachableAdapter(),
        collections: defineCollections({
          documents: collection({
            table: 'documents',
            columns: { id: t.string(), body: t.json<unknown>() },
            key: ['id'],
          }),
        }),
      }).collection('documents')
      const put = (body: unknown) => documents.put({ id: 'a', body }, any)

      await expect(put({ at: new Date() })).rejects.toThrow(/cannot hold a Date/)
      await expect(put({ list: [new Map()] })).rejects.toThrow(/cannot hold a Map/)
      await expect(put({ size: 1n })).rejects.toThrow(/cannot hold a bigint/)
      await expect(put({ run: () => {} })).rejects.toThrow(/cannot hold a function/)
      await expect(put([Number.NaN])).rejects.toThrow(/cannot hold the number NaN/)
      await expect(put({ ratio: Number.POSITIVE_INFINITY })).rejects.toThrow(
        /cannot hold the number/
      )
      // Strings and object keys follow the rules of a string column.
      await expect(put({ note: 'a\u0000b' })).rejects.toThrow(/NUL character/)
      await expect(put(['a\ud800'])).rejects.toThrow(/surrogate pair/)
      await expect(put({ 'a\u0000b': 1 })).rejects.toThrow(/NUL character/)
      await expect(put({ 'a\ud800': 1 })).rejects.toThrow(/surrogate pair/)
      // DynamoDB keeps an object as a map, which takes no empty name.
      await expect(put({ nested: { '': 1 } })).rejects.toThrow(/empty key/)

      let nested: unknown = 'leaf'
      for (let level = 0; level < 33; level++) {
        nested = { nested }
      }
      await expect(put(nested)).rejects.toThrow(/nested deeper than 32 levels/)
      const circular: Record<string, unknown> = {}
      circular.self = circular
      await expect(put(circular)).rejects.toThrow(/nested deeper than 32 levels/)
    })

    it('counts the keys of a json object in bytes', async () => {
      const documents = createMetastore({
        adapter: unreachableAdapter(),
        collections: defineCollections({
          documents: collection({
            table: 'documents',
            columns: { id: t.string(), body: t.json() },
            key: ['id'],
          }),
        }),
      }).collection('documents')
      // 18,000 keys of ten characters. Five of them are letters that take one byte each or
      // three, which puts the row under the limit or over it.
      const body = (character: string) =>
        Object.fromEntries(
          Array.from({ length: 18_000 }, (_, i) => [
            character.repeat(5) + String(i).padStart(5, '0'),
            1,
          ])
        )

      await expect(documents.put({ id: 'a', body: body('\u65e5') }, any)).rejects.toThrow(
        /byte limit/
      )
      await expect(documents.put({ id: 'a', body: body('a') }, any)).rejects.toThrow(
        /the adapter must not be called/
      )
    })

    it('takes null inside a json value, and not as the value of a required column', async () => {
      const written: unknown[] = []
      const documents = createMetastore({
        adapter: unreachableAdapter({
          put: async (_c, stored) => {
            written.push(stored.body)
            return { ok: true, version: 'v' as Version }
          },
        }),
        collections: defineCollections({
          documents: collection({
            table: 'documents',
            columns: { id: t.string(), body: t.json(), note: t.json().nullable() },
            key: ['id'],
          }),
        }),
      }).collection('documents')

      // @ts-expect-error null is how a row lacks a column, and body is required
      await expect(documents.put({ id: 'a', body: null }, any)).rejects.toThrow(/is required/)

      await documents.put({ id: 'a', body: { left: null, list: [null] }, note: null }, any)
      expect(written).toEqual([{ left: null, list: [null] }])
    })

    it('stores the expiry column in whole seconds, rounded up', async () => {
      const written: unknown[] = []
      const leases = createMetastore({
        adapter: unreachableAdapter({
          put: async (_c, stored) => {
            written.push(stored.expiresAt)
            return { ok: true, version: 'v' as Version }
          },
        }),
        collections: defineCollections({
          leases: collection({
            table: 'leases',
            columns: { id: t.string(), expiresAt: t.timestamp() },
            key: ['id'],
            ttl: 'expiresAt',
          }),
        }),
      }).collection('leases')

      await leases.put({ id: 'a', expiresAt: new Date('2026-01-02T03:04:05.001Z') }, any)
      await leases.put({ id: 'a', expiresAt: new Date('2026-01-02T03:04:05.000Z') }, any)

      expect(written).toEqual([
        new Date('2026-01-02T03:04:06.000Z'),
        new Date('2026-01-02T03:04:05.000Z'),
      ])
    })

    it('refuses a key string that some backend could not key on', async () => {
      const passes = /the adapter must not be called/
      // Some backends read these as path separators in an id.
      await expect(rows.put({ ...row(), tenantId: 'a/b' }, any)).rejects.toThrow(/cannot contain/)
      await expect(rows.put({ ...row(), id: 'a\\b' }, any)).rejects.toThrow(/cannot contain/)
      await expect(rows.get({ tenantId: 'a/b', id: 'a' })).rejects.toThrow(/cannot contain/)
      await expect(rows.list({ where: { tenantId: 'a/b' } })).rejects.toThrow(/cannot contain/)
      // A column outside the key takes them.
      await expect(rows.put({ ...row(), note: 'a/b' }, any)).rejects.toThrow(passes)

      // Backends agree on the order of strings only inside printable ASCII: `id` orders
      // the rows of a tenant, `accessKey` those of the byKind index.
      await expect(rows.put({ ...row(), id: 'caf\u00e9' }, any)).rejects.toThrow(/printable ASCII/)
      await expect(rows.put({ ...row(), id: 'a\tb' }, any)).rejects.toThrow(/printable ASCII/)
      await expect(rows.put({ ...row(), accessKey: 'k\u00e9y' }, any)).rejects.toThrow(
        /printable ASCII/
      )
      await expect(rows.list({ where: { tenantId: 'tenant', id: 'caf\u00e9' } })).rejects.toThrow(
        /printable ASCII/
      )
      // The first key column only picks the rows: any string does.
      await expect(rows.put({ ...row(), tenantId: 'caf\u00e9' }, any)).rejects.toThrow(passes)
    })

    it('refuses a key longer than 1,023 bytes, its columns together', async () => {
      const passes = /the adapter must not be called/
      const tenantId = 'a'.repeat(1000)

      await expect(rows.put({ ...row(), tenantId, id: 'b'.repeat(24) }, any)).rejects.toThrow(
        /key is 1024 bytes/
      )
      await expect(rows.get({ tenantId, id: 'b'.repeat(24) })).rejects.toThrow(/key is 1024 bytes/)
      await expect(rows.put({ ...row(), tenantId, id: 'b'.repeat(23) }, any)).rejects.toThrow(
        passes
      )
      // Bytes, not characters.
      await expect(
        rows.put({ ...row(), tenantId: '\u00e9'.repeat(500), id: 'b'.repeat(24) }, any)
      ).rejects.toThrow(/key is 1024 bytes/)
    })

    it('refuses an index value that some backend could not index', async () => {
      const passes = /the adapter must not be called/
      const tagged = createMetastore({
        adapter: unreachableAdapter(),
        collections: defineCollections({
          tagged: collection({
            table: 'tagged',
            columns: {
              id: t.string(),
              label: t.string().optional(),
              rank: t.integer().optional(),
              body: t.string().optional(),
            },
            key: ['id'],
            indexes: { byLabel: ['label'], byRank: ['rank'] },
          }),
        }),
      }).collection('tagged')

      await expect(tagged.put({ id: 'a', label: 'x'.repeat(1025) }, any)).rejects.toThrow(
        /indexed and is longer than 1024 bytes/
      )
      await expect(tagged.put({ id: 'a', label: '\u00e9'.repeat(513) }, any)).rejects.toThrow(
        /indexed and is longer than 1024 bytes/
      )
      await expect(tagged.put({ id: 'a', label: 'x'.repeat(1024) }, any)).rejects.toThrow(passes)
      await expect(tagged.put({ id: 'a', body: 'x'.repeat(5000) }, any)).rejects.toThrow(passes)

      for (const rank of [1.5, 2 ** 53, -(2 ** 53), Number.NaN]) {
        await expect(tagged.put({ id: 'a', rank }, any)).rejects.toThrow(/whole number/)
      }
      await expect(tagged.put({ id: 'a', rank: Number.MAX_SAFE_INTEGER }, any)).rejects.toThrow(
        passes
      )
    })

    it('stores the default of a column that a write leaves out', async () => {
      const written: Record<string, unknown>[] = []
      const defaulted = createMetastore({
        adapter: unreachableAdapter({
          put: async (_c, stored) => {
            written.push(stored)
            return { ok: true, version: 'v' as Version }
          },
        }),
        collections: defineCollections({ credentials }),
      }).collection('credentials')
      const { uses: _, ...withoutUses } = row()

      await defaulted.put(withoutUses, any)
      await defaulted.put({ ...withoutUses, uses: 7 }, any)

      expect(written.map((stored) => stored.uses)).toEqual([0, 7])
    })

    it('gives every row its own copy of a default that is an object', async () => {
      const written: Record<string, unknown>[] = []
      const tagged = createMetastore({
        adapter: unreachableAdapter({
          put: async (_c, stored) => {
            written.push(stored)
            return { ok: true, version: 'v' as Version }
          },
          // A row stored before the columns existed.
          get: async () => ({ row: { id: 'a' }, version: 'v' as Version }),
        }),
        collections: defineCollections({
          tagged: collection({
            table: 'tagged',
            columns: {
              id: t.string(),
              tags: t.array(t.string()).default([]),
              settings: t.json<{ limits: number[] }>().default({ limits: [1] }),
              since: t.timestamp().default(new Date(0)),
            },
            key: ['id'],
          }),
        }),
      }).collection('tagged')

      const first = await tagged.get({ id: 'a' })
      first?.row.tags.push('changed')
      first?.row.settings.limits.push(2)
      first?.row.since.setTime(1000)
      const second = await tagged.get({ id: 'a' })

      expect(second?.row).toEqual({
        id: 'a',
        tags: [],
        settings: { limits: [1] },
        since: new Date(0),
      })

      await tagged.put({ id: 'b' }, any)
      ;(written[0].tags as string[]).push('changed')
      await tagged.put({ id: 'c' }, any)
      expect(written[1]).toMatchObject({ tags: [], settings: { limits: [1] } })
    })

    it('refuses a write that does not say what it expects of the row', async () => {
      const key = { tenantId: 'tenant', id: 'a' }
      // @ts-expect-error expect is required
      await expect(rows.put(row())).rejects.toThrow(/takes expect/)
      // @ts-expect-error expect is required
      await expect(rows.put(row(), {})).rejects.toThrow(/takes expect/)
      await expect(rows.put(row(), { expect: 'never' } as unknown as PutOptions)).rejects.toThrow(
        /takes expect/
      )
      // A version that was never read is not a version.
      const unread = { expect: { version: undefined } } as unknown as PutOptions
      await expect(rows.put(row(), unread)).rejects.toThrow(/takes expect/)
      await expect(rows.delete(key, unread as never)).rejects.toThrow(/takes expect/)
      // @ts-expect-error expect is required
      await expect(rows.delete(key)).rejects.toThrow(/takes expect/)
      // @ts-expect-error a delete cannot expect the row to be absent
      await expect(rows.delete(key, { expect: 'absent' })).rejects.toThrow(/"any" or a version/)
    })

    it('refuses a key that lacks a column', async () => {
      // @ts-expect-error id is part of the key
      await expect(rows.get({ tenantId: 'tenant' })).rejects.toBeInstanceOf(
        MetastoreValidationError
      )
      // @ts-expect-error id is part of the key
      await expect(rows.delete({ tenantId: 'tenant' }, any)).rejects.toBeInstanceOf(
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

    it('refuses a where that holds null', async () => {
      await expect(
        // @ts-expect-error a key column is never null
        rows.list({ where: { tenantId: null } })
      ).rejects.toBeInstanceOf(MetastoreValidationError)
      await expect(
        // @ts-expect-error neither is the second one
        rows.list({ where: { tenantId: 't', id: null } })
      ).rejects.toBeInstanceOf(MetastoreValidationError)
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

    it('reads on in larger pages when a page comes back empty', async () => {
      const limits: number[] = []
      const found: Stored<Record<string, unknown>> = { row: row(), version: 'v' as Version }
      const sparse = createMetastore({
        adapter: unreachableAdapter({
          list: async (_c, query) => {
            limits.push(query.limit)
            return limits.length < 5 ? { rows: [], cursor: `${limits.length}` } : { rows: [found] }
          },
        }),
        collections: defineCollections({ credentials }),
      }).collection('credentials')

      const first = await sparse.first({ where: { tenantId: 'tenant' } })

      expect(first?.row.id).toBe('a')
      expect(limits).toEqual([1, 10, 100, 100, 100])
    })

    it('reads by key see the latest write unless told otherwise, reads by index never do', async () => {
      const seen: (boolean | undefined)[] = []
      const reading = createMetastore({
        adapter: unreachableAdapter({
          get: async (_c, _key, options) => {
            seen.push(options.consistent)
            return undefined
          },
          list: async (_c, query) => {
            seen.push(query.consistent)
            return { rows: [] }
          },
        }),
        collections: defineCollections({ credentials }),
      }).collection('credentials')
      const where = { tenantId: 'tenant' }

      await reading.list({ where })
      await reading.first({ where })
      await reading.list({ where, consistent: false })
      await reading.index('byKind').list({ where: { kind: 'read' } })
      await reading.index('byKind').first({ where: { kind: 'read' } })
      // @ts-expect-error a read through an index takes no consistency option
      await reading.index('byKind').list({ where: { kind: 'read' }, consistent: true })
      await reading.get({ tenantId: 'tenant', id: 'a' }, { consistent: false })

      expect(seen).toEqual([true, true, false, false, false, false, false])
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

    it('starts on a schema check that could not run when told to warn, not when told to fail', async () => {
      const denied = new Error('not allowed to describe the table')
      const adapter = unreachableAdapter({
        schema: { migrate: async () => {}, verify: () => Promise.reject(denied) },
      })
      const collections = defineCollections({ credentials })
      const errors: unknown[] = []

      await createMetastore({
        adapter,
        collections,
        schema: { verify: 'warn' },
        onVerifyError: (error) => errors.push(error),
      }).start()
      await expect(
        createMetastore({ adapter, collections, schema: { verify: 'fail' } }).start()
      ).rejects.toBe(denied)

      expect(errors).toEqual([denied])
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
