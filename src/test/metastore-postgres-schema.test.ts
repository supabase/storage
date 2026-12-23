import { randomBytes } from 'node:crypto'
import {
  collection,
  createMetastore,
  defineCollections,
  MetastoreValidationError,
  t,
} from '@internal/metastore'
import {
  deleteExpiredRows,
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
        pk text COLLATE "C" NOT NULL, owner_id text COLLATE "C" PRIMARY KEY, attempts text,
        ttl timestamptz, version text
      )`
    )
    await pool.query(`CREATE INDEX ON "${schema}"."leases" (ttl)`)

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
        pk text COLLATE "C" PRIMARY KEY, owner_id text COLLATE "C", attempts bigint,
        total bigint, ttl timestamptz
      )`
    )
    await pool.query(`CREATE INDEX ON "${schema}"."leases" (ttl)`)

    const drift = await adapter().schema.verify([leases])

    expect(drift.map((entry) => entry.kind).sort()).toEqual(['missing-column', 'missing-index'])
  })

  it('accepts a wider index and extra columns', async () => {
    await pool.query(
      `CREATE TABLE "${schema}"."leases" (
        pk text COLLATE "C" PRIMARY KEY, owner_id text COLLATE "C", attempts bigint,
        total numeric, ttl timestamptz, version text, extra jsonb
      )`
    )
    await pool.query(`CREATE INDEX ON "${schema}"."leases" (owner_id, ttl)`)
    await pool.query(`CREATE INDEX ON "${schema}"."leases" (ttl, owner_id)`)

    expect(await adapter().schema.verify([leases])).toEqual([])
  })

  it('reports a column that cannot hold everything the collection allows', async () => {
    const table = (pk: string, attempts: string) =>
      pool.query(
        `CREATE TABLE "${schema}"."leases" (
          pk ${pk} COLLATE "C" PRIMARY KEY, owner_id text COLLATE "C", attempts ${attempts},
          total bigint, ttl timestamptz, version text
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

  it('reports a text type that changes or refuses what it is given', async () => {
    const drift = async (pk: string) => {
      await pool.query(`DROP TABLE IF EXISTS "${schema}"."leases"`)
      await pool.query(
        `CREATE TABLE "${schema}"."leases" (
          pk ${pk} PRIMARY KEY, owner_id text COLLATE "C", attempts bigint, total bigint,
          ttl timestamptz, version text
        )`
      )
      await pool.query(`CREATE INDEX ON "${schema}"."leases" (owner_id)`)
      await pool.query(`CREATE INDEX ON "${schema}"."leases" (ttl)`)
      return (await adapter().schema.verify([leases])).map((entry) => entry.message)
    }

    // `name` cuts a value at 63 bytes and `char(n)` pads it with spaces.
    expect(await drift('name COLLATE "C"')).toEqual([
      'column "pk" is name, which cannot hold every string',
    ])
    expect(await drift('char(64) COLLATE "C"')).toEqual([
      'column "pk" is bpchar, which cannot hold every string',
    ])
    expect(await drift('varchar(64) COLLATE "C"')).toEqual([])
  })

  it('reports a version column that cannot hold a version token', async () => {
    const drift = async (version: string) => {
      await pool.query(`DROP TABLE IF EXISTS "${schema}"."leases"`)
      await pool.query(
        `CREATE TABLE "${schema}"."leases" (
          pk text COLLATE "C" PRIMARY KEY, owner_id text COLLATE "C", attempts bigint,
          total bigint, ttl timestamptz, version ${version}
        )`
      )
      await pool.query(`CREATE INDEX ON "${schema}"."leases" (owner_id)`)
      await pool.query(`CREATE INDEX ON "${schema}"."leases" (ttl)`)
      return adapter().schema.verify([leases])
    }
    const refused = (type: string) => [
      {
        table: 'leases',
        kind: 'column-type',
        message: `version column "version" is ${type} and must hold 22 characters of text`,
      },
    ]

    // Every write puts a token of 22 characters there.
    expect(await drift('uuid')).toEqual(refused('uuid'))
    expect(await drift('bigint')).toEqual(refused('int8'))
    expect(await drift('varchar(16)')).toEqual(refused('varchar'))
    expect(await drift('char(22)')).toEqual(refused('bpchar'))
    expect(await drift('varchar(22)')).toEqual([])
  })

  it('reports a key or index column that is not ordered by its bytes', async () => {
    await pool.query(
      `CREATE TABLE "${schema}"."leases" (
        pk text PRIMARY KEY, owner_id text COLLATE "POSIX", attempts bigint, total bigint,
        ttl timestamptz, version text
      )`
    )
    await pool.query(`CREATE INDEX ON "${schema}"."leases" (owner_id)`)
    await pool.query(`CREATE INDEX ON "${schema}"."leases" (ttl)`)

    // `list` orders by COLLATE "C": an index in any other collation cannot give that order.
    expect(await adapter().schema.verify([leases])).toEqual([
      {
        table: 'leases',
        kind: 'column-type',
        message: 'column "pk" is in the collation of the database and must be COLLATE "C"',
      },
      {
        table: 'leases',
        kind: 'column-type',
        message: 'column "owner_id" is in the collation POSIX and must be COLLATE "C"',
      },
    ])
  })

  it('reports a table without an index on its expiry column', async () => {
    await pool.query(
      `CREATE TABLE "${schema}"."leases" (
        pk text COLLATE "C" PRIMARY KEY, owner_id text COLLATE "C", attempts bigint,
        total bigint, ttl timestamptz, version text
      )`
    )
    // The expiry comes second here: the index cannot find the rows that expired.
    await pool.query(`CREATE INDEX ON "${schema}"."leases" (owner_id, ttl)`)

    expect(await adapter().schema.verify([leases])).toEqual([
      {
        table: 'leases',
        kind: 'missing-index',
        message: 'no index on (ttl) to remove expired rows by',
      },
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

  it('rejects a cursor holding values its sort columns could not hold', async () => {
    await pool.query(`DROP TABLE IF EXISTS "${schema}"."documents"`)
    await pool.query(
      `CREATE TABLE "${schema}"."documents" (
        tenant text COLLATE "C" NOT NULL, id uuid NOT NULL, rank bigint,
        version text NOT NULL, PRIMARY KEY (tenant, id)
      )`
    )
    await pool.query(`CREATE INDEX ON "${schema}"."documents" (tenant, rank)`)
    const documents = collection({
      table: 'documents',
      columns: { tenant: t.string(), id: t.string(), rank: t.integer().optional() },
      key: ['tenant', 'id'],
      indexes: { byRank: ['tenant', 'rank'] },
    })
    const metastore = createMetastore({
      adapter: adapter(),
      collections: defineCollections({ documents }),
      schema: { verify: 'fail' },
    })
    await metastore.start()
    const rows = metastore.collection('documents')
    const where = { tenant: 't' }
    const id = 'a0000000-0000-4000-8000-000000000000'
    const cursorOf = (...values: unknown[]) =>
      Buffer.from(JSON.stringify(values)).toString('base64url')

    // By key the rows of a tenant are sorted by id, which the table keeps as a uuid.
    for (const cursor of [cursorOf('not-a-uuid'), cursorOf(7), cursorOf(`${id}\u0000`)]) {
      await expect(rows.list({ where, cursor })).rejects.toBeInstanceOf(MetastoreValidationError)
    }
    // By the index they are sorted by rank, an integer, then by id.
    const byRank = rows.index('byRank')
    for (const cursor of [
      cursorOf('abc', id),
      cursorOf(1.5, id),
      cursorOf(2 ** 60, id),
      cursorOf(1, 'not-a-uuid'),
    ]) {
      await expect(byRank.list({ where, cursor })).rejects.toBeInstanceOf(MetastoreValidationError)
    }

    // One a page could have handed out is taken.
    expect(await byRank.list({ where, cursor: cursorOf(1, id) })).toEqual({
      rows: [],
      cursor: undefined,
    })
    expect(await rows.list({ where, cursor: cursorOf(id) })).toEqual({
      rows: [],
      cursor: undefined,
    })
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
})
