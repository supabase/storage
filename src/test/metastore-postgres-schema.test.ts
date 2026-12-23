import { randomBytes } from 'node:crypto'
import { collection, createMetastore, defineCollections, t } from '@internal/metastore'
import {
  deleteExpiredRows,
  deleteRowsPastEpoch,
  pgQueryable,
  postgres,
  postgresDdl,
} from '@internal/metastore/adapters/postgres'
import { Pool } from 'pg'
import { postgresTestUrl } from './utils/metastore'

describe('metastore Postgres schema', () => {
  const schema = `metastore_schema_test_${randomBytes(4).toString('hex')}`
  let pool: Pool

  const leases = collection({
    table: 'leases',
    columns: {
      id: t.string().column('pk').max(64),
      ownerId: t.string(),
      attempts: t.integer(),
      total: t.bigint().optional(),
      expiresAt: t.timestamp().column('ttl'),
    },
    key: ['id'],
    indexes: { byOwner: ['ownerId'] },
    ttl: 'expiresAt',
  })
  const adapter = (migrate?: () => Promise<void>) =>
    postgres({ db: pgQueryable(pool), schema, migrate })

  beforeAll(async () => {
    pool = new Pool({ connectionString: postgresTestUrl(), max: 4 })
    await pool.query(`CREATE SCHEMA "${schema}"`)
  })

  afterAll(async () => {
    await pool.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`)
    await pool.end()
  })

  beforeEach(async () => {
    await pool.query(`DROP TABLE IF EXISTS "${schema}"."leases"`)
    await pool.query(`DROP TABLE IF EXISTS "${schema}"."holds"`)
  })

  it('creates the table a collection declares: names, types, key and indexes', async () => {
    for (const statement of postgresDdl(leases, { schema })) {
      await pool.query(statement)
    }

    const columns = await pool.query(
      `SELECT column_name, udt_name, is_nullable, character_maximum_length
       FROM information_schema.columns WHERE table_schema = $1 AND table_name = 'leases'
       ORDER BY ordinal_position`,
      [schema]
    )
    expect(columns.rows).toEqual([
      { column_name: 'pk', udt_name: 'text', is_nullable: 'NO', character_maximum_length: null },
      {
        column_name: 'owner_id',
        udt_name: 'text',
        is_nullable: 'NO',
        character_maximum_length: null,
      },
      {
        column_name: 'attempts',
        udt_name: 'int8',
        is_nullable: 'NO',
        character_maximum_length: null,
      },
      {
        column_name: 'total',
        udt_name: 'int8',
        is_nullable: 'YES',
        character_maximum_length: null,
      },
      {
        column_name: 'ttl',
        udt_name: 'timestamptz',
        is_nullable: 'NO',
        character_maximum_length: null,
      },
      {
        column_name: 'version',
        udt_name: 'text',
        is_nullable: 'NO',
        character_maximum_length: null,
      },
    ])
    expect(await adapter().schema.verify([leases])).toEqual([])
  })

  it('reports a missing column, a column of the wrong type, a missing index and another key', async () => {
    await pool.query(
      `CREATE TABLE "${schema}"."leases" (
        pk text NOT NULL, owner_id text PRIMARY KEY, attempts text, ttl timestamptz, version text
      )`
    )

    const drift = await adapter().schema.verify([leases])

    expect(drift.map((entry) => entry.kind).sort()).toEqual([
      'column-type',
      'key-mismatch',
      'missing-column',
    ])
    expect(drift.find((entry) => entry.kind === 'column-type')?.message).toContain('attempts')
    expect(drift.find((entry) => entry.kind === 'missing-column')?.message).toContain('total')
  })

  it('reports a table without its version column or its index', async () => {
    await pool.query(
      `CREATE TABLE "${schema}"."leases" (
        pk text PRIMARY KEY, owner_id text, attempts bigint, total bigint, ttl timestamptz
      )`
    )

    const drift = await adapter().schema.verify([leases])

    expect(drift.map((entry) => entry.kind).sort()).toEqual(['missing-column', 'missing-index'])
  })

  it('accepts a wider index and extra columns', async () => {
    await pool.query(
      `CREATE TABLE "${schema}"."leases" (
        pk text PRIMARY KEY, owner_id text, attempts bigint, total numeric, ttl timestamptz,
        version text, extra jsonb
      )`
    )
    await pool.query(`CREATE INDEX ON "${schema}"."leases" (owner_id, ttl)`)

    expect(await adapter().schema.verify([leases])).toEqual([])
  })

  it('reports a column that cannot hold everything the collection allows', async () => {
    const table = (pk: string, attempts: string) =>
      pool.query(
        `CREATE TABLE "${schema}"."leases" (
          pk ${pk} PRIMARY KEY, owner_id text, attempts ${attempts}, total bigint,
          ttl timestamptz, version text
        )`
      )
    const columnTypes = async () =>
      (await adapter().schema.verify([leases]))
        .filter((entry) => entry.kind === 'column-type')
        .map((entry) => entry.message)

    // The collection allows 64 characters and integers up to 2^53.
    await table('varchar(32)', 'int')
    const drift = await columnTypes()
    expect(drift).toHaveLength(2)
    expect(drift[0]).toContain('holds 32 characters, and the collection allows 64')
    expect(drift[1]).toContain('"attempts" is int4')

    await pool.query(`DROP TABLE "${schema}"."leases"`)
    await table('varchar(64)', 'numeric')
    expect(await columnTypes()).toEqual([])

    // A number may be 1.5: an integer column holds only some of them.
    await pool.query(`DROP TABLE "${schema}"."leases"`)
    await table('varchar(100)', 'bigint')
    const ratios = collection({
      table: 'leases',
      columns: { id: t.string().column('pk'), attempts: t.number() },
      key: ['id'],
    })
    const loose = await adapter().schema.verify([ratios])
    expect(loose.map((entry) => entry.message)).toEqual([
      'column "pk" holds 100 characters, and the collection allows any length',
      'column "attempts" is int8, which cannot hold every number',
    ])
  })

  it('reports an expiry column that keeps no time zone', async () => {
    for (const statement of postgresDdl(leases, { schema })) {
      await pool.query(statement)
    }
    await pool.query(`ALTER TABLE "${schema}"."leases" ALTER COLUMN ttl TYPE timestamp`)

    // The adapter compares the expiry with now(): without an offset the two could be
    // hours apart.
    expect(await adapter().schema.verify([leases])).toEqual([
      {
        table: 'leases',
        kind: 'column-type',
        message: 'expiry column "ttl" is timestamp and must be timestamptz',
      },
    ])

    // Outside the expiry column a timestamp is the deployment's choice.
    const visits = collection({
      table: 'leases',
      columns: {
        id: t.string().column('pk').max(64),
        ownerId: t.string(),
        attempts: t.integer(),
        seenAt: t.timestamp().column('ttl'),
      },
      key: ['id'],
      indexes: { byOwner: ['ownerId'] },
    })
    expect(await adapter().schema.verify([visits])).toEqual([])
  })

  it('reads and writes a table as its migration typed it: a uuid key, a json column', async () => {
    await pool.query(`DROP TABLE IF EXISTS "${schema}"."documents"`)
    await pool.query(
      `CREATE TABLE "${schema}"."documents" (
        tenant text COLLATE "C" NOT NULL, id uuid NOT NULL, body json NOT NULL,
        version text NOT NULL, PRIMARY KEY (tenant, id)
      )`
    )
    const documents = collection({
      table: 'documents',
      columns: { tenant: t.string(), id: t.string(), body: t.json<{ n: number }>() },
      key: ['tenant', 'id'],
    })
    const metastore = createMetastore({
      adapter: adapter(),
      collections: defineCollections({ documents }),
      schema: { verify: 'fail' },
    })
    await metastore.start()
    const rows = metastore.collection('documents')
    const ids = ['b0000000-0000-4000-8000-000000000000', 'a0000000-0000-4000-8000-000000000000']

    for (const [n, id] of ids.entries()) {
      const created = await rows.put({ tenant: 't', id, body: { n } }, { expect: 'absent' })
      expect(created.ok).toBe(true)
    }

    // Ordered by the uuid column, which takes no collation.
    const listed = await rows.list({ where: { tenant: 't' } })
    expect(listed.rows.map((stored) => stored.row.id)).toEqual([ids[1], ids[0]])
    expect((await rows.get({ tenant: 't', id: ids[0] }))?.row.body).toEqual({ n: 0 })
  })

  it('runs the migrations it was given when the metastore starts with migrate on', async () => {
    let runs = 0
    const migrate = async () => {
      runs++
      for (const statement of postgresDdl(leases, { schema })) {
        await pool.query(statement)
      }
    }
    const collections = defineCollections({ leases })

    await createMetastore({ adapter: adapter(migrate), collections }).start()
    expect(runs).toBe(0)

    const metastore = createMetastore({
      adapter: adapter(migrate),
      collections,
      schema: { migrate: true, verify: 'fail' },
    })
    await metastore.start()

    expect(runs).toBe(1)
    const created = await metastore.collection('leases').put(
      {
        id: 'a',
        ownerId: 'me',
        attempts: 1,
        total: 2n ** 60n,
        expiresAt: new Date(Date.now() + 60_000),
      },
      { expect: 'absent' }
    )
    expect(created.ok).toBe(true)
    expect((await metastore.collection('leases').get({ id: 'a' }))?.row.total).toBe(2n ** 60n)
  })

  it('removes rows past their expiry, a batch at a time, and leaves live rows', async () => {
    for (const statement of postgresDdl(leases, { schema })) {
      await pool.query(statement)
    }
    const rows = createMetastore({
      adapter: adapter(),
      collections: defineCollections({ leases }),
    }).collection('leases')
    const past = new Date(Date.now() - 60_000)
    for (let i = 0; i < 5; i++) {
      await rows.put(
        { id: `expired-${i}`, ownerId: 'me', attempts: 0, expiresAt: past },
        { expect: 'any' }
      )
    }
    await rows.put(
      { id: 'live', ownerId: 'me', attempts: 0, expiresAt: new Date(Date.now() + 60_000) },
      { expect: 'any' }
    )
    const count = async () =>
      Number((await pool.query(`SELECT count(*) AS n FROM "${schema}"."leases"`)).rows[0].n)

    expect(await deleteExpiredRows(pgQueryable(pool), leases, { schema, limit: 3 })).toBe(3)
    expect(await count()).toBe(3)
    expect(await deleteExpiredRows(pgQueryable(pool), leases, { schema })).toBe(2)
    expect(await deleteExpiredRows(pgQueryable(pool), leases, { schema })).toBe(0)

    expect(await count()).toBe(1)
    expect((await rows.get({ id: 'live' }))?.row.ownerId).toBe('me')
  })

  // A collection that keeps its expiry in a plain column, in epoch seconds, as the TUS
  // lock records do: nothing reads the column, so only a removal makes such a row go.
  describe('rows with an expiry in a plain column', () => {
    const holds = collection({
      table: 'holds',
      columns: { id: t.string().column('pk'), ttl: t.integer() },
      key: ['id'],
    })
    const collections = defineCollections({ holds })
    const now = () => Math.floor(Date.now() / 1000)
    const ids = async () =>
      (await pool.query(`SELECT pk FROM "${schema}"."holds" ORDER BY pk`)).rows.map((row) => row.pk)

    beforeEach(async () => {
      for (const statement of postgresDdl(holds, { schema })) {
        await pool.query(statement)
      }
      const rows = createMetastore({ adapter: adapter(), collections }).collection('holds')
      await rows.put({ id: 'expired-1', ttl: now() - 5 }, { expect: 'absent' })
      await rows.put({ id: 'expired-2', ttl: now() - 3600 }, { expect: 'absent' })
      await rows.put({ id: 'live', ttl: now() + 3600 }, { expect: 'absent' })
    })

    it('removes the rows past the column and leaves the others', async () => {
      const target = { schema, table: 'holds', column: 'ttl' }

      expect(await deleteRowsPastEpoch(pgQueryable(pool), target)).toBe(2)
      expect(await ids()).toEqual(['live'])
      expect(await deleteRowsPastEpoch(pgQueryable(pool), target)).toBe(0)
    })

    it('are left alone by an adapter that was not told of the column', async () => {
      const rows = createMetastore({ adapter: adapter(), collections }).collection('holds')

      await rows.put({ id: 'new', ttl: now() + 3600 }, { expect: 'absent' })
      // Whatever a write started has had the time of another round trip.
      await rows.get({ id: 'new' })

      expect(await ids()).toEqual(['expired-1', 'expired-2', 'live', 'new'])
    })

    it('are removed by a write of an adapter that was told of the column, once in a while', async () => {
      const removals = vi.fn()
      const db = pgQueryable(pool)
      const rows = createMetastore({
        adapter: postgres({
          schema,
          expiryColumns: { holds: 'ttl' },
          db: {
            query: async (statement, options) => {
              const result = await db.query(statement, options)
              if (statement.text.startsWith('DELETE') && !statement.values) {
                removals(result.rowCount)
              }
              return result
            },
          },
        }),
        collections,
      }).collection('holds')

      // Reads start no removal.
      await rows.get({ id: 'live' })
      expect(removals).not.toHaveBeenCalled()

      // The first write does, and does not wait for it.
      await rows.put({ id: 'new', ttl: now() + 3600 }, { expect: 'absent' })
      await vi.waitFor(() => expect(removals).toHaveBeenCalledWith(2))
      expect(await ids()).toEqual(['live', 'new'])

      // The next writes start none: the removal runs every few minutes at most.
      await pool.query(`UPDATE "${schema}"."holds" SET ttl = $1 WHERE pk = 'live'`, [now() - 5])
      await rows.put({ id: 'newer', ttl: now() + 3600 }, { expect: 'absent' })
      await rows.get({ id: 'newer' })
      expect(removals).toHaveBeenCalledTimes(1)
      expect(await ids()).toEqual(['live', 'new', 'newer'])
    })

    it('reports a removal that failed, and the write that started it still succeeds', async () => {
      const failed = Promise.withResolvers<[unknown, string]>()
      const db = pgQueryable(pool)
      const rows = createMetastore({
        adapter: postgres({
          schema,
          expiryColumns: { holds: 'ttl' },
          onExpiryError: (error, table) => failed.resolve([error, table]),
          db: {
            query: (statement, options) =>
              statement.text.startsWith('DELETE') && !statement.values
                ? Promise.reject(new Error('removal refused'))
                : db.query(statement, options),
          },
        }),
        collections,
      }).collection('holds')

      const written = await rows.put({ id: 'new', ttl: now() + 3600 }, { expect: 'absent' })

      expect(written.ok).toBe(true)
      const [error, table] = await failed.promise
      expect(error).toEqual(new Error('removal refused'))
      expect(table).toBe('holds')
    })
  })
})
