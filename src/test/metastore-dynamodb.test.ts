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
import { dynamoTestBackend, dynamoTestClientLosingAnswers } from './utils/metastore'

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
    flaky.loseNextAnswer(() => others.put({ ...id, value: 10 }))

    await expect(
      rows.put({ ...id, value: 2 }, { expect: { version: created.version } })
    ).rejects.toBeInstanceOf(WriteOutcomeUnknownError)
  })

  it('never applies the change of an update twice', async () => {
    const id = key()
    await rows.put({ ...id, value: 1 })
    let applied = 0
    // The other writer reads the row this update wrote and builds on it.
    flaky.loseNextAnswer(() =>
      others.update(id, (row) => ({ ...id, value: (row?.value ?? 0) * 10 }))
    )

    await expect(
      rows.update(id, (row) => {
        applied++
        return { ...id, value: (row?.value ?? 0) + 1 }
      })
    ).rejects.toBeInstanceOf(WriteOutcomeUnknownError)

    expect(applied).toBe(1)
    expect((await rows.get(id, { consistent: true }))?.row.value).toBe(20)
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
    await others.put({ ...id, value: 10 })

    const refused = await rows.put({ ...id, value: 2 }, { expect: { version: created.version } })

    expect(refused.ok).toBe(false)
    expect(!refused.ok && refused.current?.row.value).toBe(10)
  })
})
