import { randomBytes } from 'node:crypto'
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import {
  CreateTableCommand,
  DeleteTableCommand,
  DescribeTableCommand,
  DescribeTimeToLiveCommand,
  type DynamoDBClient,
  ScanCommand,
} from '@aws-sdk/client-dynamodb'
import {
  collection,
  createMetastore,
  defineCollections,
  SchemaDriftError,
  t,
} from '@internal/metastore'
import {
  type DynamoMigration,
  type DynamoMigrationStep,
  DynamoSchemaManager,
  defineDynamoMigration,
  dynamodb,
  dynamoStepsFor,
  loadDynamoMigrations,
} from '@internal/metastore/adapters/dynamodb'
import { DEFAULT_TUS_LOCKS_TABLE, tusLocksCollection } from '@internal/metastore/collections'
import { dynamoTestClient, dynamoTestClientLosingAnswers } from './utils/metastore'

describe('metastore DynamoDB migrations', () => {
  let client: DynamoDBClient
  const tables = new Set<string>()

  const name = (prefix: string) => {
    const table = `${prefix}_${randomBytes(4).toString('hex')}`
    tables.add(table)
    return table
  }
  const manager = (migrations: DynamoMigration[], migrationsTable: string, over = {}) =>
    new DynamoSchemaManager(client, { migrations, migrationsTable, activeWaitMs: 20_000, ...over })
  const createTable = (table: string): DynamoMigrationStep => ({
    createTable: { table, key: { partition: { name: 'pk', type: 'S' } } },
  })
  const exists = async (table: string) =>
    client.send(new DescribeTableCommand({ TableName: table })).then(
      () => true,
      () => false
    )
  const recorded = async (migrationsTable: string) => {
    const result = await client.send(
      new ScanCommand({ TableName: migrationsTable, ConsistentRead: true })
    )
    return (result.Items ?? [])
      .map((item) => ({ id: item.id?.S, name: item.name?.S, hash: item.hash?.S }))
      .sort((a, b) => Number(a.id) - Number(b.id))
  }

  beforeAll(() => {
    client = dynamoTestClient()
  })

  afterAll(async () => {
    for (const table of tables) {
      await client.send(new DeleteTableCommand({ TableName: table })).catch(() => {})
    }
    client.destroy()
  })

  describe('runner', () => {
    it('applies the files in order and records each one', async () => {
      const migrationsTable = name('migrations')
      const first = name('first')
      const second = name('second')
      const migrations = [
        defineDynamoMigration('0001', 'first', [createTable(first)]),
        defineDynamoMigration('0002', 'second', [
          createTable(second),
          { setTtl: { table: second, attribute: 'ttl' } },
        ]),
      ]

      await manager(migrations, migrationsTable).migrate()

      expect(await exists(first)).toBe(true)
      expect(await exists(second)).toBe(true)
      expect(await recorded(migrationsTable)).toEqual([
        { id: '0001', name: 'first', hash: migrations[0].hash },
        { id: '0002', name: 'second', hash: migrations[1].hash },
      ])
    })

    it('does nothing on a second run and applies only what is new on a later one', async () => {
      const migrationsTable = name('migrations')
      const first = name('first')
      const second = name('second')
      const one = defineDynamoMigration('0001', 'first', [createTable(first)])
      await manager([one], migrationsTable).migrate()
      // Gone by hand: a second run that applied the file again would bring it back.
      await client.send(new DeleteTableCommand({ TableName: first }))

      await manager([one], migrationsTable).migrate()
      expect(await exists(first)).toBe(false)

      const two = defineDynamoMigration('0002', 'second', [createTable(second)])
      await manager([one, two], migrationsTable).migrate()

      expect(await exists(first)).toBe(false)
      expect(await exists(second)).toBe(true)
      expect((await recorded(migrationsTable)).map((record) => record.id)).toEqual(['0001', '0002'])
    })

    it('applies each file once when several instances start together', async () => {
      const migrationsTable = name('migrations')
      const migrations = [1, 2, 3].map((n) =>
        defineDynamoMigration(`000${n}`, `table-${n}`, [createTable(name(`racing_${n}`))])
      )

      await Promise.all(
        Array.from({ length: 4 }, () => manager(migrations, migrationsTable).migrate())
      )

      expect((await recorded(migrationsTable)).map((record) => record.id)).toEqual([
        '0001',
        '0002',
        '0003',
      ])
      // The lock item is gone once every runner is done.
      const items = await client.send(new ScanCommand({ TableName: migrationsTable }))
      expect(items.Items?.some((item) => item.id?.S === 'lock')).toBe(false)
    })

    it('goes on when the answer of taking the lock was lost', async () => {
      const flaky = dynamoTestClientLosingAnswers()
      const migrationsTable = name('migrations')
      const table = name('lock_retried')
      // Long enough that waiting for the lock to lapse would fail the test.
      const schema = new DynamoSchemaManager(flaky.client, {
        migrations: [defineDynamoMigration('0001', 'first', [createTable(table)])],
        migrationsTable,
        activeWaitMs: 20_000,
        lockTtlMs: 60_000,
      })

      try {
        // The first item write of a run takes the lock.
        flaky.loseNextAnswer()
        await schema.migrate()
      } finally {
        flaky.client.destroy()
      }

      expect(await exists(table)).toBe(true)
      expect((await recorded(migrationsTable)).map((record) => record.id)).toEqual(['0001'])
    })

    it('picks a file up again after it stopped halfway', async () => {
      const migrationsTable = name('migrations')
      const table = name('halfway')
      const missing = name('never_created')
      const broken = defineDynamoMigration('0001', 'halfway', [
        createTable(table),
        { setTtl: { table: missing, attribute: 'ttl' } },
      ])

      await expect(manager([broken], migrationsTable).migrate()).rejects.toThrow()
      expect(await exists(table)).toBe(true)
      expect(await recorded(migrationsTable)).toEqual([])

      await client.send(
        new CreateTableCommand({
          TableName: missing,
          BillingMode: 'PAY_PER_REQUEST',
          KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
          AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
        })
      )
      await manager([broken], migrationsTable).migrate()

      expect((await recorded(migrationsTable)).map((record) => record.id)).toEqual(['0001'])
    })

    it('refuses to run when an applied file has changed', async () => {
      const migrationsTable = name('migrations')
      const table = name('changed')
      await manager(
        [defineDynamoMigration('0001', 'changed', [createTable(table)])],
        migrationsTable
      ).migrate()

      const edited = defineDynamoMigration('0001', 'changed', [
        createTable(table),
        { setTtl: { table, attribute: 'ttl' } },
      ])

      await expect(manager([edited], migrationsTable).migrate()).rejects.toThrow(
        /changed after it was applied/
      )
    })

    it('leaves an applied migration alone when its file is not there', async () => {
      const migrationsTable = name('migrations')
      const first = name('first')
      const second = name('second')
      const one = defineDynamoMigration('0001', 'first', [createTable(first)])
      const two = defineDynamoMigration('0002', 'second', [createTable(second)])
      await manager([one, two], migrationsTable).migrate()

      // Older code, which only knows the first file, starts after the newer code ran.
      await manager([one], migrationsTable).migrate()

      expect((await recorded(migrationsTable)).map((record) => record.id)).toEqual(['0001', '0002'])
    })

    it('does nothing without migrations', async () => {
      const migrationsTable = name('migrations')

      await manager([], migrationsTable).migrate()

      expect(await exists(migrationsTable)).toBe(false)
    })

    it('creates the tables under the names a deployment maps them to', async () => {
      const migrationsTable = name('migrations')
      const real = name('renamed')
      const migrations = [defineDynamoMigration('0001', 'locks', [createTable('logical-name')])]

      await manager(migrations, migrationsTable, { tables: { 'logical-name': real } }).migrate()

      expect(await exists(real)).toBe(true)
      expect(await exists('logical-name')).toBe(false)
    })
  })

  describe('steps', () => {
    it('creates a table with its indexes, adds an index later and drops one', async () => {
      const table = name('indexed')
      const schema = manager([], name('migrations'))
      const indexNames = async () => {
        const result = await client.send(new DescribeTableCommand({ TableName: table }))
        return (result.Table?.GlobalSecondaryIndexes ?? []).map((index) => index.IndexName).sort()
      }

      await schema.apply({
        createTable: {
          table,
          key: { partition: { name: 'tenant', type: 'S' }, sort: { name: 'id', type: 'S' } },
          indexes: { byOwner: { partition: { name: 'owner', type: 'S' } } },
        },
      })
      expect(await indexNames()).toEqual(['byOwner'])

      const byRank: DynamoMigrationStep = {
        createIndex: {
          table,
          index: 'byRank',
          key: { partition: { name: 'owner', type: 'S' }, sort: { name: 'rank', type: 'N' } },
        },
      }
      await schema.apply(byRank)
      await schema.apply(byRank)
      expect(await indexNames()).toEqual(['byOwner', 'byRank'])

      await schema.apply({ dropIndex: { table, index: 'byOwner' } })
      await schema.apply({ dropIndex: { table, index: 'byOwner' } })
      expect(await indexNames()).toEqual(['byRank'])
    })

    it('applies every step a second time without failing or changing anything', async () => {
      const table = name('twice')
      const schema = manager([], name('migrations'))
      const steps: DynamoMigrationStep[] = [
        createTable(table),
        { setTtl: { table, attribute: 'ttl' } },
      ]

      for (const step of [...steps, ...steps]) {
        await schema.apply(step)
      }

      const ttl = await client.send(new DescribeTimeToLiveCommand({ TableName: table }))
      expect(ttl.TimeToLiveDescription?.AttributeName).toBe('ttl')
    })
  })

  describe('files', () => {
    let directory: string

    beforeEach(async () => {
      directory = await mkdtemp(path.join(tmpdir(), 'metastore-migrations-'))
    })

    afterEach(async () => {
      await rm(directory, { recursive: true, force: true })
    })

    const step = { createTable: { table: 'a', key: { partition: { name: 'pk', type: 'S' } } } }

    it('reads the files of a directory in number order', async () => {
      await writeFile(path.join(directory, '0010-later.json'), JSON.stringify([step]))
      await writeFile(path.join(directory, '0002-earlier.json'), JSON.stringify([step]))
      await writeFile(path.join(directory, 'README.md'), 'not a migration')

      const migrations = await loadDynamoMigrations(directory)

      expect(migrations.map((migration) => [migration.id, migration.name])).toEqual([
        ['0002', 'earlier'],
        ['0010', 'later'],
      ])
    })

    it('gives a file the same hash however it is formatted', async () => {
      await writeFile(path.join(directory, '0001-compact.json'), JSON.stringify([step]))
      await writeFile(
        path.join(directory, '0002-spread.json'),
        JSON.stringify(
          [{ createTable: { key: { partition: { type: 'S', name: 'pk' } }, table: 'a' } }],
          null,
          4
        )
      )

      const [compact, spread] = await loadDynamoMigrations(directory)

      expect(compact.hash).toBe(spread.hash)
      expect(compact.hash).not.toBe(
        defineDynamoMigration('0001', 'compact', [
          { createTable: { table: 'b', key: { partition: { name: 'pk', type: 'S' } } } },
        ]).hash
      )
    })

    it('returns nothing for a directory that does not exist', async () => {
      expect(await loadDynamoMigrations(path.join(directory, 'missing'))).toEqual([])
    })

    it('rejects a badly named file, two files with one number and a file that is not steps', async () => {
      await writeFile(path.join(directory, 'tus-locks.json'), JSON.stringify([step]))
      await expect(loadDynamoMigrations(directory)).rejects.toThrow(/not named/)
      await rm(path.join(directory, 'tus-locks.json'))

      await writeFile(path.join(directory, '0001-one.json'), JSON.stringify([step]))
      await writeFile(path.join(directory, '1-other.json'), JSON.stringify([step]))
      await expect(loadDynamoMigrations(directory)).rejects.toThrow(/share number/)
      await rm(path.join(directory, '1-other.json'))

      await writeFile(path.join(directory, '0002-broken.json'), '{ not json')
      await expect(loadDynamoMigrations(directory)).rejects.toThrow(/not valid JSON/)

      await writeFile(path.join(directory, '0002-broken.json'), JSON.stringify([{ dropTable: {} }]))
      await expect(loadDynamoMigrations(directory)).rejects.toThrow(/0002-broken/)

      await writeFile(path.join(directory, '0002-broken.json'), JSON.stringify([]))
      await expect(loadDynamoMigrations(directory)).rejects.toThrow(/non-empty/)
    })
  })

  describe('files of this repository', () => {
    it('create the lock table the TUS locker declares, with expiry on ttl', async () => {
      const table = name('tus_locks')
      const migrationsTable = name('migrations')
      // As the service builds it: the table renamed, and the check told where expiry is.
      const schema = new DynamoSchemaManager(
        client,
        {
          directory: 'migrations/metastore',
          tables: { [DEFAULT_TUS_LOCKS_TABLE]: table },
          migrationsTable,
          activeWaitMs: 20_000,
        },
        { [table]: 'ttl' }
      )
      // A service that ran here under the default name leaves its table behind.
      const defaultTableWasThere = await exists(DEFAULT_TUS_LOCKS_TABLE)

      await schema.migrate()

      expect(await schema.verify([tusLocksCollection(table)])).toEqual([])
      const ttl = await client.send(new DescribeTimeToLiveCommand({ TableName: table }))
      expect(ttl.TimeToLiveDescription?.AttributeName).toBe('ttl')
      expect((await recorded(migrationsTable)).map((record) => record.name)).toEqual(['tus-locks'])
      expect(await exists(DEFAULT_TUS_LOCKS_TABLE)).toBe(defaultTableWasThere)
    })
  })

  describe('schema check', () => {
    const leases = (table: string) =>
      collection({
        table,
        columns: {
          id: t.string().column('pk'),
          owner: t.string(),
          expiresAt: t.timestamp().column('ttl'),
        },
        key: ['id'],
        indexes: { byOwner: ['owner'] },
        ttl: 'expiresAt',
      })

    it('accepts the table that the steps of a collection create', async () => {
      const c = leases(name('checked'))
      const schema = manager([], name('migrations'))
      for (const step of dynamoStepsFor(c)) {
        await schema.apply(step)
      }

      expect(await schema.verify([c])).toEqual([])
    })

    it('reports expiry that is not on, a missing index and a key of another type', async () => {
      const table = name('drifted')
      const schema = manager([], name('migrations'))
      await schema.apply({
        createTable: { table, key: { partition: { name: 'pk', type: 'N' } } },
      })

      const drift = await schema.verify([leases(table)])

      expect(drift.map((entry) => entry.kind).sort()).toEqual([
        'key-mismatch',
        'missing-index',
        'ttl',
      ])
      expect(drift.every((entry) => entry.table === table)).toBe(true)
    })

    it('reports an index that does not project every attribute, and refuses to adopt it', async () => {
      const c = leases(name('keys_only'))
      const schema = manager([], name('migrations'))
      // As infrastructure code could have made it: the right key, a cheaper projection.
      await client.send(
        new CreateTableCommand({
          TableName: c.table,
          AttributeDefinitions: [
            { AttributeName: 'pk', AttributeType: 'S' },
            { AttributeName: 'owner', AttributeType: 'S' },
          ],
          KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
          BillingMode: 'PAY_PER_REQUEST',
          GlobalSecondaryIndexes: [
            {
              IndexName: 'byOwner',
              KeySchema: [{ AttributeName: 'owner', KeyType: 'HASH' }],
              Projection: { ProjectionType: 'KEYS_ONLY' },
            },
          ],
        })
      )
      await schema.apply({ setTtl: { table: c.table, attribute: 'ttl' } })

      expect(await schema.verify([c])).toEqual([
        {
          table: c.table,
          kind: 'missing-index',
          message: 'index "byOwner" does not project every attribute',
        },
      ])
      await expect(
        schema.apply({
          createIndex: {
            table: c.table,
            index: 'byOwner',
            key: { partition: { name: 'owner', type: 'S' } },
          },
        })
      ).rejects.toThrow(/does not project every attribute/)
    })

    it('checks the expiry of a table whose collection keeps it in a plain column', async () => {
      const table = name('plain_expiry')
      // Epoch seconds that no read looks at, as the TUS lock records keep theirs.
      const holds = collection({
        table,
        columns: { id: t.string().column('pk'), ttl: t.integer() },
        key: ['id'],
      })
      const told = new DynamoSchemaManager(
        client,
        { migrations: [], migrationsTable: name('migrations'), activeWaitMs: 20_000 },
        { [table]: 'ttl' }
      )
      await told.apply(createTable(table))

      // The collection declares no expiry column, so only a manager that is told sees it.
      expect(await manager([], name('migrations')).verify([holds])).toEqual([])
      expect(await told.verify([holds])).toEqual([
        { table, kind: 'ttl', message: 'expiry is not enabled on "ttl"' },
      ])

      await told.apply({ setTtl: { table, attribute: 'ttl' } })
      expect(await told.verify([holds])).toEqual([])

      // A timestamp outside the collection's own expiry is stored in milliseconds, which
      // DynamoDB would read as seconds some fifty thousand years from now.
      const inMilliseconds = collection({
        table,
        columns: { id: t.string().column('pk'), ttl: t.timestamp() },
        key: ['id'],
      })
      expect(await told.verify([inMilliseconds])).toEqual([
        {
          table,
          kind: 'ttl',
          message: 'expiry attribute "ttl" is not an integer column of epoch seconds',
        },
      ])
    })

    it('runs at start as the metastore is told to: migrate, then warn or fail on drift', async () => {
      const migrationsTable = name('migrations')
      const c = leases(name('started'))
      const migration = defineDynamoMigration('0001', 'leases', dynamoStepsFor(c))
      const adapter = () =>
        dynamodb({
          client,
          destroyClientOnClose: false,
          migrations: { migrations: [migration], migrationsTable, activeWaitMs: 20_000 },
        })
      const collections = defineCollections({ leases: c })

      // Nothing applied: the check fails, or only reports.
      const strict = createMetastore({
        adapter: adapter(),
        collections,
        schema: { migrate: false, verify: 'fail' },
      })
      await expect(strict.start()).rejects.toBeInstanceOf(SchemaDriftError)

      const reported: string[] = []
      const lenient = createMetastore({
        adapter: adapter(),
        collections,
        schema: { migrate: false, verify: 'warn' },
        onDrift: (drift) => reported.push(...drift.map((entry) => entry.kind)),
      })
      await lenient.start()
      expect(reported).toEqual(['missing-table'])

      // With migrations on, start creates the table and the check passes.
      const migrating = createMetastore({
        adapter: adapter(),
        collections,
        schema: { migrate: true, verify: 'fail' },
      })
      await migrating.start()
      const created = await migrating
        .collection('leases')
        .put(
          { id: 'a', owner: 'me', expiresAt: new Date(Date.now() + 60_000) },
          { expect: 'absent' }
        )
      expect(created.ok).toBe(true)
    })
  })
})
