import { randomBytes } from 'node:crypto'
import {
  collection,
  createMetastore,
  defineCollections,
  t,
  WriteOutcomeUnknownError,
} from '@internal/metastore'
import { describeMetastoreConformance } from '@internal/metastore/adapters/conformance'
import { dynamodb } from '@internal/metastore/adapters/dynamodb'
import {
  dynamoTestBackend,
  dynamoTestClient,
  dynamoTestClientLosingAnswers,
} from './utils/metastore'

const backend = dynamoTestBackend()

afterAll(() => backend.destroy())

describeMetastoreConformance(backend)

// The SDK sends a request again when its answer does not arrive. The store may have
// applied the first one, and then refuses the second on the condition the first one met.
describe('metastore dynamodb: a conditional write the store received twice', () => {
  const counters = collection({
    table: `retried_${randomBytes(4).toString('hex')}`,
    columns: { id: t.string(), value: t.number() },
    key: ['id'],
  })
  const collections = defineCollections({ counters })
  const flaky = dynamoTestClientLosingAnswers()
  const rows = createMetastore({
    adapter: dynamodb({ client: flaky.client }),
    collections,
  }).collection('counters')
  /** Another writer, on a connection of its own. */
  const others = createMetastore({ adapter: backend.create(), collections }).collection('counters')

  let sequence = 0
  const key = () => ({ id: `row-${++sequence}` })

  beforeAll(() => backend.setup([counters]))
  afterAll(() => flaky.client.destroy())

  it('reports a create as done when its first attempt went through', async () => {
    const id = key()
    flaky.loseNextAnswer()

    const created = await rows.put({ ...id, value: 1 }, { expect: 'absent' })

    expect(created.ok).toBe(true)
    const stored = await rows.get(id, { consistent: true })
    expect(stored?.row.value).toBe(1)
    expect(created.ok && created.version).toBe(stored?.version)
  })

  it('reports a versioned write as done when its first attempt went through', async () => {
    const id = key()
    const created = await rows.put({ ...id, value: 1 }, { expect: 'absent' })
    if (!created.ok) throw new Error('row already exists')
    flaky.loseNextAnswer()

    const written = await rows.put({ ...id, value: 2 }, { expect: { version: created.version } })

    expect(written.ok).toBe(true)
    const stored = await rows.get(id, { consistent: true })
    expect(stored?.row.value).toBe(2)
    expect(written.ok && written.version).toBe(stored?.version)
  })

  it('does not call a write refused when the row changed between its two attempts', async () => {
    const id = key()
    const created = await rows.put({ ...id, value: 1 }, { expect: 'absent' })
    if (!created.ok) throw new Error('row already exists')
    flaky.loseNextAnswer(() => others.put({ ...id, value: 10 }, { expect: 'any' }))

    await expect(
      rows.put({ ...id, value: 2 }, { expect: { version: created.version } })
    ).rejects.toBeInstanceOf(WriteOutcomeUnknownError)
  })

  it('does not call a versioned delete refused when its first attempt went through', async () => {
    const id = key()
    const created = await rows.put({ ...id, value: 1 }, { expect: 'absent' })
    if (!created.ok) throw new Error('row already exists')
    flaky.loseNextAnswer()

    await expect(rows.delete(id, { expect: { version: created.version } })).rejects.toBeInstanceOf(
      WriteOutcomeUnknownError
    )
    expect(await rows.get(id, { consistent: true })).toBeUndefined()
  })

  it('still reports a refusal the store gave on the only attempt', async () => {
    const id = key()
    const created = await rows.put({ ...id, value: 1 }, { expect: 'absent' })
    if (!created.ok) throw new Error('row already exists')
    await others.put({ ...id, value: 10 }, { expect: 'any' })

    const refused = await rows.put({ ...id, value: 2 }, { expect: { version: created.version } })

    expect(refused.ok).toBe(false)
    expect(!refused.ok && refused.reason).toBe('conflict')
    expect(!refused.ok && refused.current?.row.value).toBe(10)
  })
})

describe('metastore dynamodb: which reads see the latest write', () => {
  const things = collection({
    table: `reads_${randomBytes(4).toString('hex')}`,
    columns: { group: t.string(), id: t.string(), label: t.string().optional() },
    key: ['group', 'id'],
    indexes: { byLabel: ['label'] },
  })
  const client = dynamoTestClient()
  /** `ConsistentRead` of every read the adapter sends. */
  const sent: unknown[] = []
  client.middlewareStack.add(
    (next) => (args) => {
      const input = args.input as { ConsistentRead?: boolean }
      if ('ConsistentRead' in input) {
        sent.push(input.ConsistentRead)
      }
      return next(args)
    },
    { step: 'initialize' }
  )
  const rows = createMetastore({
    adapter: dynamodb({ client }),
    collections: defineCollections({ things }),
  }).collection('things')
  const key = { group: 'g', id: 'a' }
  const where = { group: 'g' }

  beforeAll(() => backend.setup([things]))
  afterAll(() => client.destroy())
  beforeEach(() => {
    sent.length = 0
  })

  it('reads by key strongly consistent by default', async () => {
    await rows.get(key)
    await rows.list({ where })
    await rows.first({ where })

    expect(sent).toEqual([true, true, true])
  })

  it('reads eventually consistent when a call opts out, and always through an index', async () => {
    await rows.get(key, { consistent: false })
    await rows.list({ where, consistent: false })
    await rows.index('byLabel').list({ where: { label: 'x' } })

    expect(sent).toEqual([false, false, false])
  })
})
