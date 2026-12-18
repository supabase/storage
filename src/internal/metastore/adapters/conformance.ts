/**
 * Adapter conformance suite: everything a `MetastoreAdapter` must honour, exercised through
 * the client only. A helper module, not a test file. Call it from the adapter's own
 * `*.test.ts` (vitest globals must be enabled):
 *
 * ```ts
 * describeMetastoreConformance({
 *   name: 'dynamodb',
 *   create: () => dynamodb({ client, destroyClientOnClose: false }),
 *   setup: (collections) => createTables(collections),
 *   teardown: (collections) => dropTables(collections),
 * })
 * ```
 *
 * The suite declares its own collections, with table names of its own, and asks the target
 * to create and drop their tables. Index reads may lag behind writes, so every assertion on
 * an index polls until it holds.
 */
import { randomBytes } from 'node:crypto'
import {
  type AnyCollection,
  collection,
  createMetastore,
  defineCollections,
  type MetastoreAdapter,
  MetastoreValidationError,
  type Page,
  t,
  type Version,
} from '../client'

/** One backend to run the suite against. */
export interface ConformanceTarget {
  /** Shown in the name of the suite. */
  name: string
  /** An adapter on the backend under test. The suite closes it. */
  create(): MetastoreAdapter | Promise<MetastoreAdapter>
  /** Creates the tables of these collections, as the backend's migrations would. */
  setup(collections: AnyCollection[]): Promise<void>
  /** Drops them. */
  teardown(collections: AnyCollection[]): Promise<void>
  /** How long an index may take to show a write. Default 5000 ms. */
  indexLagMs?: number
}

/** Declares the suite for one backend. Call it at the top level of a test file. */
export function describeMetastoreConformance(target: ConformanceTarget): void {
  const suffix = randomBytes(4).toString('hex')

  const itemColumns = {
    tenant: t.string(),
    id: t.string(),
    name: t.string().max(20),
    count: t.number(),
    big: t.bigint().optional(),
    flag: t.boolean(),
    at: t.timestamp(),
    blob: t.bytes().optional(),
    meta: t.json<{ a: number; nested: { b: (string | null)[] } }>().optional(),
    kind: t.enum('small', 'large'),
    tags: t.array(t.string()).optional(),
    note: t.string().nullable(),
    group: t.string().optional(),
    rank: t.integer().optional(),
  }
  const items = collection({
    table: `conf_items_${suffix}`,
    columns: { ...itemColumns, level: t.number().default(1) },
    key: ['tenant', 'id'],
    indexes: { byGroup: ['group', 'rank'], byKind: ['kind'] },
  })
  /** The same table as code that does not know the `level` column yet sees it. */
  const itemsBefore = collection({
    table: items.table,
    columns: itemColumns,
    key: ['tenant', 'id'],
    indexes: { byGroup: ['group', 'rank'], byKind: ['kind'] },
  })
  const leaseColumns = { id: t.string(), owner: t.string(), expiresAt: t.timestamp() }
  const leases = collection({
    table: `conf_leases_${suffix}`,
    columns: { ...leaseColumns, note: t.string().optional() },
    key: ['id'],
    ttl: 'expiresAt',
  })
  /** The same table as code that does not know the `note` column sees it. */
  const leasesBefore = collection({
    table: leases.table,
    columns: leaseColumns,
    key: ['id'],
    ttl: 'expiresAt',
  })
  const counters = collection({
    table: `conf_counters_${suffix}`,
    columns: { id: t.string(), value: t.number() },
    key: ['id'],
  })
  const tables = [items, leases, counters]

  let adapter: MetastoreAdapter
  let metastore: ReturnType<typeof open>

  const open = (over: MetastoreAdapter) =>
    createMetastore({
      adapter: over,
      collections: defineCollections({ items, leases, counters }),
    })
  const openBefore = (over: MetastoreAdapter) =>
    createMetastore({
      adapter: over,
      collections: defineCollections({ items: itemsBefore, leases: leasesBefore }),
    })

  let sequence = 0
  /** A tenant of its own per test, so tests never see each other's rows. */
  const tenant = () => `tenant-${suffix}-${++sequence}`
  const item = (tenantId: string, id: string, over: Partial<typeof base> = {}) => ({
    ...base,
    tenant: tenantId,
    id,
    ...over,
  })
  const base = {
    tenant: '',
    id: '',
    name: 'first',
    count: 1,
    flag: true,
    at: new Date('2026-01-02T03:04:05.678Z'),
    kind: 'small' as 'small' | 'large',
    note: null as string | null,
    level: 1,
    group: undefined as string | undefined,
    rank: undefined as number | undefined,
  }

  const eventually = async <T>(read: () => Promise<T>, holds: (value: T) => boolean) => {
    const deadline = Date.now() + (target.indexLagMs ?? 5000)
    for (;;) {
      const value = await read()
      if (holds(value) || Date.now() >= deadline) {
        return value
      }
      await new Promise((resolve) => setTimeout(resolve, 50))
    }
  }
  const all = async <R>(next: (cursor: string | undefined) => Promise<Page<R>>): Promise<R[]> => {
    const rows: R[] = []
    let cursor: string | undefined
    do {
      const page = await next(cursor)
      rows.push(...page.rows.map((stored) => stored.row))
      cursor = page.cursor
    } while (cursor !== undefined)
    return rows
  }

  describe(`metastore conformance: ${target.name}`, () => {
    beforeAll(async () => {
      await target.setup(tables)
      adapter = await target.create()
      metastore = open(adapter)
      await metastore.start()
    })

    afterAll(async () => {
      await metastore?.close()
      await target.teardown(tables)
    })

    describe('create', () => {
      it('creates a row that is absent and returns its version', async () => {
        const rows = metastore.collection('items')
        const row = item(tenant(), 'a')

        const created = await rows.put(row, { expect: 'absent' })

        expect(created.ok).toBe(true)
        const stored = await rows.get({ tenant: row.tenant, id: 'a' }, { consistent: true })
        expect(stored?.row).toEqual(row)
        expect(stored?.version).toBe(created.ok && created.version)
      })

      it('refuses a create over a row and reports that row', async () => {
        const rows = metastore.collection('items')
        const row = item(tenant(), 'a')
        const first = await rows.put(row, { expect: 'absent' })

        const second = await rows.put({ ...row, name: 'second' }, { expect: 'absent' })

        expect(second).toEqual({
          ok: false,
          reason: 'conflict',
          current: { row, version: first.ok && first.version },
        })
        expect((await rows.get(row, { consistent: true }))?.row.name).toBe('first')
      })

      it('lets exactly one of many racing creates win', async () => {
        const rows = metastore.collection('items')
        const tenantId = tenant()

        const results = await Promise.all(
          Array.from({ length: 20 }, (_, i) =>
            rows.put(item(tenantId, 'a', { name: `writer-${i}` }), { expect: 'absent' })
          )
        )

        const winners = results.filter((result) => result.ok)
        expect(winners).toHaveLength(1)
        const stored = await rows.get({ tenant: tenantId, id: 'a' }, { consistent: true })
        expect(stored?.version).toBe(winners[0].ok && winners[0].version)
        for (const result of results) {
          if (!result.ok) {
            expect(result.current?.row.name).toBe(stored?.row.name)
          }
        }
      })

      it('creates and replaces whatever is there with expect any', async () => {
        const rows = metastore.collection('items')
        const row = item(tenant(), 'a')

        const created = await rows.put(row, { expect: 'any' })
        const replaced = await rows.put({ ...row, name: 'second' }, { expect: 'any' })

        expect(created.ok && replaced.ok).toBe(true)
        expect(replaced.ok && replaced.version).not.toBe(created.ok && created.version)
        expect((await rows.get(row, { consistent: true }))?.row.name).toBe('second')
      })
    })

    describe('versioned writes', () => {
      it('replaces the row when the version matches and gives it a new one', async () => {
        const rows = metastore.collection('items')
        const row = item(tenant(), 'a')
        const created = await rows.put(row, { expect: 'absent' })
        if (!created.ok) throw new Error('create failed')

        const updated = await rows.put(
          { ...row, count: 2 },
          { expect: { version: created.version } }
        )

        expect(updated.ok).toBe(true)
        expect(updated.ok && updated.version).not.toBe(created.version)
        const stored = await rows.get(row, { consistent: true })
        expect(stored).toEqual({
          row: { ...row, count: 2 },
          version: updated.ok && updated.version,
        })
      })

      it('refuses a stale version, changes nothing and reports the current row', async () => {
        const rows = metastore.collection('items')
        const row = item(tenant(), 'a')
        const created = await rows.put(row, { expect: 'absent' })
        if (!created.ok) throw new Error('create failed')
        const newer = await rows.put({ ...row, count: 2 }, { expect: { version: created.version } })

        const stale = await rows.put(
          { ...row, count: 99 },
          { expect: { version: created.version } }
        )

        expect(stale).toEqual({
          ok: false,
          reason: 'conflict',
          current: { row: { ...row, count: 2 }, version: newer.ok && newer.version },
        })
      })

      it('lets exactly one of many writers holding the same version win', async () => {
        const rows = metastore.collection('items')
        const row = item(tenant(), 'a')
        const created = await rows.put(row, { expect: 'absent' })
        if (!created.ok) throw new Error('create failed')

        const results = await Promise.all(
          Array.from({ length: 20 }, (_, i) =>
            rows.put({ ...row, count: 100 + i }, { expect: { version: created.version } })
          )
        )

        expect(results.filter((result) => result.ok)).toHaveLength(1)
      })

      it('never creates a row from a versioned write', async () => {
        const rows = metastore.collection('items')
        const row = item(tenant(), 'a')

        const result = await rows.put(row, { expect: { version: 'never-written' as Version } })

        expect(result).toEqual({ ok: false, reason: 'missing', current: undefined })
        expect(await rows.get(row, { consistent: true })).toBeUndefined()
      })

      it('does not take the version of a deleted row for the row created after it', async () => {
        const rows = metastore.collection('items')
        const row = item(tenant(), 'a')
        const first = await rows.put(row, { expect: 'absent' })
        if (!first.ok) throw new Error('create failed')
        await rows.delete(row, { expect: 'any' })
        const second = await rows.put({ ...row, name: 'second' }, { expect: 'absent' })

        const stale = await rows.put(
          { ...row, name: 'stale' },
          { expect: { version: first.version } }
        )

        expect(stale.ok).toBe(false)
        expect(second.ok && second.version).not.toBe(first.version)
        expect((await rows.get(row, { consistent: true }))?.row.name).toBe('second')
      })

      it('clears an optional column that the new row leaves out', async () => {
        const rows = metastore.collection('items')
        const row = item(tenant(), 'a', { group: 'g', rank: 3 })
        const created = await rows.put({ ...row, tags: ['x'], note: 'kept' }, { expect: 'absent' })
        if (!created.ok) throw new Error('create failed')

        await rows.put(item(row.tenant, 'a'), { expect: { version: created.version } })

        const stored = await rows.get(row, { consistent: true })
        expect(stored?.row).toEqual(item(row.tenant, 'a'))
        expect(stored?.row).not.toHaveProperty('tags')
        expect(stored?.row.note).toBeNull()
      })
    })

    describe('delete', () => {
      it('deletes when the version matches', async () => {
        const rows = metastore.collection('items')
        const row = item(tenant(), 'a')
        const created = await rows.put(row, { expect: 'absent' })
        if (!created.ok) throw new Error('create failed')

        expect(await rows.delete(row, { expect: { version: created.version } })).toEqual({
          ok: true,
        })
        expect(await rows.get(row, { consistent: true })).toBeUndefined()
      })

      it('refuses a stale version and reports the current row', async () => {
        const rows = metastore.collection('items')
        const row = item(tenant(), 'a')
        const created = await rows.put(row, { expect: 'absent' })
        if (!created.ok) throw new Error('create failed')
        const newer = await rows.put({ ...row, count: 2 }, { expect: { version: created.version } })

        const result = await rows.delete(row, { expect: { version: created.version } })

        expect(result).toEqual({
          ok: false,
          reason: 'conflict',
          current: { row: { ...row, count: 2 }, version: newer.ok && newer.version },
        })
        expect(await rows.get(row, { consistent: true })).toBeDefined()
      })

      it('refuses a versioned delete of a row that does not exist', async () => {
        const rows = metastore.collection('items')

        const result = await rows.delete(
          { tenant: tenant(), id: 'missing' },
          { expect: { version: 'never-written' as Version } }
        )

        expect(result).toEqual({ ok: false, reason: 'missing', current: undefined })
      })

      it('deletes with expect any, whether or not the row exists', async () => {
        const rows = metastore.collection('items')
        const row = item(tenant(), 'a')
        await rows.put(row, { expect: 'any' })

        expect(await rows.delete(row, { expect: 'any' })).toEqual({ ok: true })
        expect(await rows.delete(row, { expect: 'any' })).toEqual({ ok: true })
        expect(await rows.get(row, { consistent: true })).toBeUndefined()
      })
    })

    describe('columns', () => {
      it('round-trips every column type', async () => {
        const rows = metastore.collection('items')
        const row = {
          ...item(tenant(), 'types'),
          name: 'héllo ✓ "quoted"',
          count: -12.5,
          big: 9007199254740993n,
          flag: false,
          at: new Date('2031-12-31T23:59:59.999Z'),
          blob: new Uint8Array([0, 1, 2, 253, 254, 255]),
          meta: { a: 1.5, nested: { b: ['x', null, ''] } },
          kind: 'large' as const,
          tags: ['one', 'two', ''],
          note: 'a note',
          group: 'g',
          rank: 7,
          level: 4,
        }

        await rows.put(row, { expect: 'absent' })

        const stored = await rows.get(row, { consistent: true })
        expect(stored?.row).toEqual(row)
        expect(stored?.row.at).toBeInstanceOf(Date)
        expect(typeof stored?.row.big).toBe('bigint')
      })

      it('reads a missing optional column as absent and a missing nullable one as null', async () => {
        const rows = metastore.collection('items')
        const row = item(tenant(), 'a')
        await rows.put(row, { expect: 'absent' })

        const stored = await rows.get(row, { consistent: true })

        expect(stored?.row).not.toHaveProperty('big')
        expect(stored?.row).not.toHaveProperty('group')
        expect(stored?.row.note).toBeNull()
      })

      it('fills a default on rows written before the column existed', async () => {
        const before = openBefore(adapter).collection('items')
        const { level: _, ...row } = item(tenant(), 'a')
        await before.put(row, { expect: 'absent' })

        const stored = await metastore.collection('items').get(row, { consistent: true })

        expect(stored?.row.level).toBe(1)
      })

      it('leaves a column alone that the writing code does not declare', async () => {
        const rows = metastore.collection('items')
        const before = openBefore(adapter).collection('items')
        const row = item(tenant(), 'a', { level: 5 })
        const created = await rows.put(row, { expect: 'absent' })
        if (!created.ok) throw new Error('create failed')

        const { level: _, ...known } = row
        const written = await before.put(
          { ...known, count: 2 },
          { expect: { version: created.version } }
        )

        expect(written.ok).toBe(true)
        const stored = await rows.get(row, { consistent: true })
        expect(stored?.row).toEqual({ ...row, count: 2 })
      })
    })

    describe('list by key', () => {
      it('returns the rows under a key prefix in key order, and no others', async () => {
        const rows = metastore.collection('items')
        const tenantId = tenant()
        const other = tenant()
        for (const id of ['c', 'a', 'b']) {
          await rows.put(item(tenantId, id), { expect: 'absent' })
        }
        await rows.put(item(other, 'a'), { expect: 'absent' })

        const asc = await rows.list({ where: { tenant: tenantId }, consistent: true })
        const desc = await rows.list({
          where: { tenant: tenantId },
          order: 'desc',
          consistent: true,
        })

        expect(asc.rows.map((stored) => stored.row.id)).toEqual(['a', 'b', 'c'])
        expect(asc.cursor).toBeUndefined()
        expect(desc.rows.map((stored) => stored.row.id)).toEqual(['c', 'b', 'a'])
        expect(asc.rows.every((stored) => typeof stored.version === 'string')).toBe(true)
      })

      it('pages with a cursor until the end, in both directions', async () => {
        const rows = metastore.collection('items')
        const tenantId = tenant()
        const ids = Array.from({ length: 7 }, (_, i) => `id-${i}`)
        for (const id of ids) {
          await rows.put(item(tenantId, id), { expect: 'absent' })
        }

        const asc = await all((cursor) =>
          rows.list({ where: { tenant: tenantId }, limit: 3, cursor, consistent: true })
        )
        const desc = await all((cursor) =>
          rows.list({ where: { tenant: tenantId }, limit: 2, cursor, order: 'desc' })
        )

        expect(asc.map((row) => row.id)).toEqual(ids)
        expect(desc.map((row) => row.id)).toEqual([...ids].reverse())
      })

      it('never returns more rows than the limit', async () => {
        const rows = metastore.collection('items')
        const tenantId = tenant()
        for (const id of ['a', 'b', 'c']) {
          await rows.put(item(tenantId, id), { expect: 'absent' })
        }

        const page = await rows.list({ where: { tenant: tenantId }, limit: 2, consistent: true })

        expect(page.rows.map((stored) => stored.row.id)).toEqual(['a', 'b'])
        expect(page.cursor).toEqual(expect.any(String))
      })

      it('matches the full key and finds the first row', async () => {
        const rows = metastore.collection('items')
        const tenantId = tenant()
        for (const id of ['a', 'b']) {
          await rows.put(item(tenantId, id), { expect: 'absent' })
        }

        const exact = await rows.list({ where: { tenant: tenantId, id: 'b' }, consistent: true })
        const first = await rows.first({ where: { tenant: tenantId }, consistent: true })
        const last = await rows.first({ where: { tenant: tenantId }, order: 'desc' })
        const none = await rows.first({ where: { tenant: tenant() } })

        expect(exact.rows.map((stored) => stored.row.id)).toEqual(['b'])
        expect(first?.row.id).toBe('a')
        expect(last?.row.id).toBe('b')
        expect(none).toBeUndefined()
      })

      it('orders strings by their bytes, page after page', async () => {
        const rows = metastore.collection('items')
        const tenantId = tenant()
        // Byte order, which a locale's order is not: space, punctuation, digits, upper
        // case, more punctuation, lower case, tilde.
        const ordered = [' a', '-a', '1', 'B', 'Z', '_a', 'a', 'b', '~']
        for (const id of ['b', '~', 'B', '_a', 'a', ' a', 'Z', '1', '-a']) {
          await rows.put(item(tenantId, id), { expect: 'absent' })
        }

        const asc = await all((cursor) =>
          rows.list({ where: { tenant: tenantId }, limit: 2, cursor, consistent: true })
        )
        const desc = await all((cursor) =>
          rows.list({
            where: { tenant: tenantId },
            limit: 2,
            cursor,
            order: 'desc',
            consistent: true,
          })
        )

        expect(asc.map((row) => row.id)).toEqual(ordered)
        expect(desc.map((row) => row.id)).toEqual([...ordered].reverse())
      })
    })

    describe('list by index', () => {
      it('returns the rows with the indexed value, ordered by the next index column', async () => {
        const rows = metastore.collection('items')
        const tenantId = tenant()
        const group = `group-${tenantId}`
        await rows.put(item(tenantId, 'a', { group, rank: 3 }), { expect: 'absent' })
        await rows.put(item(tenantId, 'b', { group, rank: 1 }), { expect: 'absent' })
        await rows.put(item(tenantId, 'c', { group, rank: 2 }), { expect: 'absent' })
        await rows.put(item(tenantId, 'd', { group: `${group}-other`, rank: 1 }), {
          expect: 'absent',
        })

        const asc = await eventually(
          () => rows.index('byGroup').list({ where: { group } }),
          (page) => page.rows.length === 3
        )
        const desc = await rows.index('byGroup').list({ where: { group }, order: 'desc' })
        const exact = await rows.index('byGroup').list({ where: { group, rank: 2 } })

        expect(asc.rows.map((stored) => stored.row.id)).toEqual(['b', 'c', 'a'])
        expect(desc.rows.map((stored) => stored.row.id)).toEqual(['a', 'c', 'b'])
        expect(exact.rows.map((stored) => stored.row.id)).toEqual(['c'])
        expect(asc.rows[0].row).toEqual(item(tenantId, 'b', { group, rank: 1 }))
      })

      it('leaves out rows that lack an index column', async () => {
        const rows = metastore.collection('items')
        const tenantId = tenant()
        const group = `group-${tenantId}`
        await rows.put(item(tenantId, 'ranked', { group, rank: 1 }), { expect: 'absent' })
        await rows.put(item(tenantId, 'unranked', { group }), { expect: 'absent' })
        await rows.put(item(tenantId, 'ungrouped'), { expect: 'absent' })

        const page = await eventually(
          () => rows.index('byGroup').list({ where: { group } }),
          (result) => result.rows.length === 1
        )

        expect(page.rows.map((stored) => stored.row.id)).toEqual(['ranked'])
      })

      it('follows a row whose indexed value changes or goes away', async () => {
        const rows = metastore.collection('items')
        const tenantId = tenant()
        const group = `group-${tenantId}`
        const created = await rows.put(item(tenantId, 'a', { group, rank: 1 }), {
          expect: 'absent',
        })
        if (!created.ok) throw new Error('create failed')
        await eventually(
          () => rows.index('byGroup').list({ where: { group } }),
          (page) => page.rows.length === 1
        )

        await rows.put(item(tenantId, 'a'), { expect: { version: created.version } })

        const page = await eventually(
          () => rows.index('byGroup').list({ where: { group } }),
          (result) => result.rows.length === 0
        )
        expect(page.rows).toEqual([])
      })

      it('pages through an index and finds the first match', async () => {
        const rows = metastore.collection('items')
        const tenantId = tenant()
        const group = `group-${tenantId}`
        for (let rank = 0; rank < 5; rank++) {
          await rows.put(item(tenantId, `id-${rank}`, { group, rank }), { expect: 'absent' })
        }
        await eventually(
          () => rows.index('byGroup').list({ where: { group } }),
          (page) => page.rows.length === 5
        )

        const paged = await all((cursor) =>
          rows.index('byGroup').list({ where: { group }, limit: 2, cursor })
        )
        const first = await rows.index('byGroup').first({ where: { group } })
        const last = await rows.index('byGroup').first({ where: { group }, order: 'desc' })

        expect(paged.map((row) => row.rank)).toEqual([0, 1, 2, 3, 4])
        expect(first?.row.rank).toBe(0)
        expect(last?.row.rank).toBe(4)
      })
    })

    describe('scan', () => {
      it('reads every row of a collection, page by page', async () => {
        const rows = metastore.collection('counters')
        for (let i = 0; i < 5; i++) {
          await rows.put({ id: `scan-${i}`, value: i }, { expect: 'any' })
        }

        const scanned = await all((cursor) => rows.scan({ limit: 2, cursor }))

        expect(scanned.map((row) => row.id).sort()).toEqual([0, 1, 2, 3, 4].map((i) => `scan-${i}`))
      })

      it('reads only the rows of an index when given one', async () => {
        const rows = metastore.collection('items')
        const tenantId = tenant()
        await rows.put(item(tenantId, 'in', { group: `group-${tenantId}`, rank: 1 }), {
          expect: 'any',
        })
        await rows.put(item(tenantId, 'out'), { expect: 'any' })

        const scanned = await eventually(
          () => all((cursor) => rows.index('byGroup').scan({ limit: 50, cursor })),
          (found) => found.some((row) => row.tenant === tenantId)
        )

        expect(scanned.filter((row) => row.tenant === tenantId).map((row) => row.id)).toEqual([
          'in',
        ])
      })
    })

    describe('expiry', () => {
      const past = () => new Date(Math.floor(Date.now() / 1000) * 1000 - 60_000)
      const future = () => new Date(Math.floor(Date.now() / 1000) * 1000 + 3_600_000)

      it('rounds an expiry up to the whole second', async () => {
        const rows = metastore.collection('leases')
        const id = `rounded-${suffix}`
        const second = future().getTime()
        await rows.put({ id, owner: 'a', expiresAt: new Date(second + 1) }, { expect: 'absent' })

        const stored = await rows.get({ id }, { consistent: true })

        expect(stored?.row.expiresAt).toEqual(new Date(second + 1000))
      })

      it('keeps a row until its expiry and returns the expiry to the second', async () => {
        const rows = metastore.collection('leases')
        const expiresAt = future()
        await rows.put({ id: `live-${suffix}`, owner: 'a', expiresAt }, { expect: 'absent' })

        const stored = await rows.get({ id: `live-${suffix}` }, { consistent: true })

        expect(stored?.row).toEqual({ id: `live-${suffix}`, owner: 'a', expiresAt })
      })

      it('does not return a row past its expiry from get, list or scan', async () => {
        const rows = metastore.collection('leases')
        const id = `expired-read-${suffix}`
        await rows.put({ id, owner: 'a', expiresAt: past() }, { expect: 'any' })

        expect(await rows.get({ id }, { consistent: true })).toBeUndefined()
        expect((await rows.list({ where: { id }, consistent: true })).rows).toEqual([])
        const scanned = await all((cursor) => rows.scan({ cursor }))
        expect(scanned.some((row) => row.id === id)).toBe(false)
      })

      it('lets a create replace a row past its expiry', async () => {
        const rows = metastore.collection('leases')
        const id = `expired-create-${suffix}`
        await rows.put({ id, owner: 'old', expiresAt: past() }, { expect: 'any' })

        const created = await rows.put(
          { id, owner: 'new', expiresAt: future() },
          {
            expect: 'absent',
          }
        )

        expect(created.ok).toBe(true)
        expect((await rows.get({ id }, { consistent: true }))?.row.owner).toBe('new')
      })

      it('keeps nothing of an expired row in the row created over it', async () => {
        const rows = metastore.collection('leases')
        const before = openBefore(adapter).collection('leases')
        const id = `expired-inherit-${suffix}`
        await rows.put(
          { id, owner: 'old', expiresAt: past(), note: 'left behind' },
          { expect: 'any' }
        )

        // Written by code that does not declare `note`: a live row would keep the column.
        const created = await before.put(
          { id, owner: 'new', expiresAt: future() },
          { expect: 'absent' }
        )

        expect(created.ok).toBe(true)
        const stored = await rows.get({ id })
        expect(stored?.row).toEqual({ id, owner: 'new', expiresAt: stored?.row.expiresAt })
        expect(stored?.row.note).toBeUndefined()
      })

      it('lets exactly one of many racing creates over an expired row win', async () => {
        const rows = metastore.collection('leases')
        const id = `expired-race-${suffix}`
        await rows.put({ id, owner: 'old', expiresAt: past() }, { expect: 'any' })

        const results = await Promise.all(
          Array.from({ length: 10 }, (_, i) =>
            rows.put({ id, owner: `racer-${i}`, expiresAt: future() }, { expect: 'absent' })
          )
        )

        const winners = results.filter((result) => result.ok)
        expect(winners).toHaveLength(1)
        const stored = await rows.get({ id })
        expect(stored?.version).toBe(winners[0].ok && winners[0].version)
        for (const result of results) {
          if (!result.ok) {
            expect(result.reason).toBe('conflict')
          }
        }
      })

      it('refuses versioned writes on a row past its expiry', async () => {
        const rows = metastore.collection('leases')
        const id = `expired-write-${suffix}`
        const written = await rows.put({ id, owner: 'old', expiresAt: past() }, { expect: 'any' })
        if (!written.ok) throw new Error('put failed')

        const put = await rows.put(
          { id, owner: 'old', expiresAt: future() },
          { expect: { version: written.version } }
        )
        const deleted = await rows.delete({ id }, { expect: { version: written.version } })

        // A row past its expiry does not exist: the refusal says so and shows no row.
        expect(put).toEqual({ ok: false, reason: 'missing', current: undefined })
        expect(deleted).toEqual({ ok: false, reason: 'missing', current: undefined })
      })

      it('extends a live row with a versioned write', async () => {
        const rows = metastore.collection('leases')
        const id = `extend-${suffix}`
        const first = future()
        const created = await rows.put({ id, owner: 'a', expiresAt: first }, { expect: 'absent' })
        if (!created.ok) throw new Error('create failed')
        const later = new Date(first.getTime() + 3_600_000)

        const extended = await rows.put(
          { id, owner: 'a', expiresAt: later },
          { expect: { version: created.version } }
        )

        expect(extended.ok).toBe(true)
        expect((await rows.get({ id }, { consistent: true }))?.row.expiresAt).toEqual(later)
      })
    })

    describe('read then write', () => {
      it('changes a row with a read and a write on the version read', async () => {
        const rows = metastore.collection('items')
        const row = item(tenant(), 'a')
        await rows.put(row, { expect: 'absent' })

        const read = await rows.get(row)
        if (!read) throw new Error('row not found')
        const written = await rows.put(
          { ...read.row, count: read.row.count + 1 },
          { expect: { version: read.version } }
        )

        expect(written.ok).toBe(true)
        expect((await rows.get(row))?.row.count).toBe(2)
      })

      it('hands a refused writer the row to try again on, without another read', async () => {
        const rows = metastore.collection('items')
        const row = item(tenant(), 'a')
        await rows.put(row, { expect: 'absent' })
        const read = await rows.get(row)
        if (!read) throw new Error('row not found')
        // Another writer gets in between the read and the write.
        await rows.put({ ...row, count: 10 }, { expect: 'any' })

        const first = await rows.put(
          { ...read.row, count: read.row.count + 1 },
          { expect: { version: read.version } }
        )
        if (first.ok || !first.current) throw new Error('the stale write was not refused')
        const second = await rows.put(
          { ...first.current.row, count: first.current.row.count + 1 },
          { expect: { version: first.current.version } }
        )

        expect(first.reason).toBe('conflict')
        expect(second.ok).toBe(true)
        expect((await rows.get(row))?.row.count).toBe(11)
      })

      it('reads its own write by key at once', async () => {
        const rows = metastore.collection('items')
        const tenantId = tenant()
        const row = item(tenantId, 'a')

        await rows.put(row, { expect: 'absent' })

        expect((await rows.get(row))?.row).toEqual(row)
        expect((await rows.list({ where: { tenant: tenantId } })).rows).toHaveLength(1)
        expect((await rows.first({ where: { tenant: tenantId } }))?.row).toEqual(row)
      })
    })

    describe('calls', () => {
      it('rejects a call whose signal is already aborted', async () => {
        const rows = metastore.collection('items')
        const row = item(tenant(), 'a')
        const signal = AbortSignal.abort(new Error('stopped'))

        await expect(rows.get(row, { signal })).rejects.toBeDefined()
        await expect(rows.put(row, { expect: 'any', signal })).rejects.toBeDefined()
        await expect(rows.delete(row, { expect: 'any', signal })).rejects.toBeDefined()
        await expect(rows.list({ where: { tenant: row.tenant }, signal })).rejects.toBeDefined()
        // Stopped before it started: nothing was written.
        expect(await rows.get(row, { consistent: true })).toBeUndefined()
      })

      it('rejects a cursor it did not hand out', async () => {
        const rows = metastore.collection('items')
        const where = { tenant: tenant() }
        const cursorOf = (value: unknown) =>
          Buffer.from(JSON.stringify(value)).toString('base64url')

        const foreign = [
          'not-a-cursor',
          cursorOf([]),
          cursorOf({}),
          cursorOf({ pk: 5 }),
          cursorOf([[1]]),
        ]
        for (const cursor of foreign) {
          await expect(rows.list({ where, cursor })).rejects.toBeInstanceOf(
            MetastoreValidationError
          )
        }
        // A lookup by the full key finds one row at most: it has no second page to ask for.
        await expect(
          rows.list({ where: { ...where, id: 'a' }, cursor: cursorOf([]) })
        ).rejects.toBeInstanceOf(MetastoreValidationError)
      })
    })

    describe('schema check', () => {
      it('finds nothing to report on the tables its migrations created', async () => {
        expect(await adapter.schema.verify(tables)).toEqual([])
      })

      it('reports a collection whose table does not exist', async () => {
        const missing = collection({
          table: `conf_missing_${suffix}`,
          columns: { id: t.string() },
          key: ['id'],
        })

        expect(await adapter.schema.verify([missing])).toEqual([
          expect.objectContaining({ table: missing.table, kind: 'missing-table' }),
        ])
      })

      it('reports an index the table lacks and a key it does not have', async () => {
        const moreIndexes = collection({
          table: items.table,
          columns: items.columns,
          key: ['tenant', 'id'],
          indexes: { byName: ['name'] },
        })
        const otherKey = collection({
          table: items.table,
          columns: items.columns,
          key: ['id'],
        })

        expect(await adapter.schema.verify([moreIndexes])).toEqual([
          expect.objectContaining({ kind: 'missing-index' }),
        ])
        expect(await adapter.schema.verify([otherKey])).toEqual([
          expect.objectContaining({ kind: 'key-mismatch' }),
        ])
      })

      it('accepts a table that has more columns and indexes than the collection declares', async () => {
        expect(await adapter.schema.verify([itemsBefore])).toEqual([])
      })
    })
  })
}
