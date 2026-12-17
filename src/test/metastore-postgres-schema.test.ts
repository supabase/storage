import { randomBytes } from 'node:crypto'
import { collection, createMetastore, defineCollections, t } from '@internal/metastore'
import {
  deleteExpiredRows,
  pg,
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
      id: t.string().column('pk').adapterType(pg.varchar(64)),
      ownerId: t.string(),
      attempts: t.number().adapterType(pg.integer()),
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
      { column_name: 'pk', udt_name: 'varchar', is_nullable: 'NO', character_maximum_length: 64 },
      {
        column_name: 'owner_id',
        udt_name: 'text',
        is_nullable: 'NO',
        character_maximum_length: null,
      },
      {
        column_name: 'attempts',
        udt_name: 'int4',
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
        pk text PRIMARY KEY, owner_id text, attempts int, total bigint, ttl timestamptz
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
      await rows.put({ id: `expired-${i}`, ownerId: 'me', attempts: 0, expiresAt: past })
    }
    await rows.put({
      id: 'live',
      ownerId: 'me',
      attempts: 0,
      expiresAt: new Date(Date.now() + 60_000),
    })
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
