import { randomBytes, randomUUID } from 'node:crypto'
import { ErrorCode, StorageBackendError } from '@internal/errors'
import {
  type Collection,
  createMetastore,
  defineCollections,
  type MetastoreAdapter,
} from '@internal/metastore'
import { type TusLocksCollection, tusLocksCollection } from '@internal/metastore/collections'
import { type TusLockEvent, tusLockEvents } from '@internal/monitoring/metrics'
import { ChainedLocker } from '../storage/protocols/tus/lockers/chained-locker'
import {
  MetastoreLock,
  MetastoreLocker,
  type MetastoreLockerOptions,
} from '../storage/protocols/tus/lockers/metastore-locker'
import {
  dynamoTestBackend,
  FaultyLink,
  type MetastoreTestBackend,
  postgresTestBackend,
} from './utils/metastore'
import { mulberry32 } from './utils/random'

// Real timers against a real table, so the protocol runs at a tenth of its production pace.
const T = {
  tickMs: 150,
  selfFenceMs: 450,
  takeoverAfterMs: 1200,
  acquireTimeoutMs: 2000,
  pollMs: 50,
  callTimeoutMs: 500,
  releaseRetryDelayMs: 20,
} as const

/** Scheduling slack allowed on top of an exact bound. */
const SLACK_MS = 120

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms))

async function waitFor(condition: () => boolean | Promise<boolean>, timeoutMs = 3000) {
  const deadline = performance.now() + timeoutMs
  while (!(await condition())) {
    if (performance.now() > deadline) {
      throw new Error(`condition not met within ${timeoutMs}ms`)
    }
    await sleep(10)
  }
}

function expectLockTimeout(error: unknown) {
  expect(error).toBeInstanceOf(StorageBackendError)
  expect((error as StorageBackendError).code).toBe(ErrorCode.LockTimeout)
  expect((error as StorageBackendError).httpStatusCode).toBe(503)
}

// The same suite on every backend the metastore has an adapter for.
describe.each([
  ['DynamoDB', dynamoTestBackend],
  ['Postgres', postgresTestBackend],
] as const)('TUS metastore locker on %s', (_name, createBackend) => {
  const definition = tusLocksCollection(`tus_locks_test_${randomBytes(4).toString('hex')}`)
  const collections = defineCollections({ locks: definition })
  let backend: MetastoreTestBackend
  let adapter: MetastoreAdapter
  /** The lock table as it is, past every link. */
  let table: Collection<TusLocksCollection>
  let lockers: MetastoreLocker[] = []
  let events: TusLockEvent[] = []

  /** One storage-api process: its own locker and its own link to the store. */
  function instance(options: Partial<MetastoreLockerOptions> = {}) {
    const link = new FaultyLink(adapter)
    const locks = createMetastore({ adapter: link, collections }).collection('locks')
    const locker = new MetastoreLocker({ ...T, ...options, locks })
    lockers.push(locker)
    return { link, locks, locker }
  }

  /** One TUS request asking for the lock of `id`. */
  function request(locker: MetastoreLocker, id: string, tenantId = 'tenant-a') {
    const stop = new AbortController()
    const cancelReq = vi.fn()
    const abort = vi.fn()
    const lock = locker.forRequest({ tenantId, abort }).newLock(id) as MetastoreLock
    return { lock, stop, cancelReq, abort, acquire: () => lock.lock(stop.signal, cancelReq) }
  }

  const uploadId = () => `tenant-a/bucket/folder/object-${randomUUID()}.png/${randomUUID()}`

  /** The record of a lock key, or undefined. */
  const record = (key: string) => table.get({ id: key }, { consistent: true })
  const ownerOf = async (key: string) => (await record(key))?.row.owner

  const count = (event: TusLockEvent) => events.filter((e) => e === event).length

  beforeAll(async () => {
    backend = createBackend()
    await backend.setup([definition])
    adapter = backend.create()
    table = createMetastore({ adapter, collections }).collection('locks')

    // The first requests of a fresh table are slow, on DynamoDB Local above all.
    for (let i = 0; i < 20; i++) {
      const row = { id: `warmup-${i}`, owner: 'warmup', ttl: 0 }
      await table.put(row, { expect: 'absent' })
      await table.get(row, { consistent: true })
      await table.delete(row, { expect: 'any' })
    }
  })

  afterAll(async () => {
    await adapter?.close()
    await backend?.destroy()
  })

  beforeEach(() => {
    events = []
    lockers = []
    vi.spyOn(tusLockEvents, 'add').mockImplementation((_value, attributes) => {
      events.push(attributes?.event as TusLockEvent)
    })
  })

  afterEach(async () => {
    await Promise.all(lockers.map((locker) => locker.close()))
  })

  describe('lock record', () => {
    const key = () => `key-${randomUUID()}`
    const signal = () => new AbortController().signal
    const held = async (owner: string, over: { releaseRequestedAt?: number } = {}) => {
      const row = { id: key(), owner, ttl: 1, ...over }
      const created = await table.put(row, { expect: 'absent' })
      if (!created.ok) throw new Error('record already exists')
      return { row, version: created.version }
    }

    it('is one fixed-shape row with a ttl a day ahead', async () => {
      const { locker } = instance()
      const req = request(locker, uploadId())
      await req.acquire()

      const stored = await record(req.lock.key)
      const dayAhead = Date.now() / 1000 + 24 * 60 * 60

      expect(stored?.row).toEqual({
        id: req.lock.key,
        owner: req.lock.owner,
        tenant: 'tenant-a',
        ttl: expect.any(Number),
      })
      expect(stored?.row.ttl).toBeGreaterThan(dayAhead - 60)
      expect(stored?.row.ttl).toBeLessThanOrEqual(dayAhead + 1)
      expect(Number.isInteger(stored?.row.ttl)).toBe(true)

      await req.lock.unlock()
    })

    it('keeps the locks of two tenants apart when the rest of the upload id is the same', async () => {
      const { locker } = instance()
      const upload = `bucket/folder/object-${randomUUID()}.png/${randomUUID()}`
      const first = request(locker, `tenant-a/${upload}`, 'tenant-a')
      const second = request(locker, `tenant-b/${upload}`, 'tenant-b')

      // Neither waits for the other: both hold their lock at the same time.
      await Promise.all([first.acquire(), second.acquire()])

      expect(first.lock.key).not.toBe(second.lock.key)
      expect((await record(first.lock.key))?.row).toMatchObject({
        owner: first.lock.owner,
        tenant: 'tenant-a',
      })
      expect((await record(second.lock.key))?.row).toMatchObject({
        owner: second.lock.owner,
        tenant: 'tenant-b',
      })
      expect(first.cancelReq).not.toHaveBeenCalled()
      expect(second.cancelReq).not.toHaveBeenCalled()

      // Releasing one leaves the other's record alone.
      await first.lock.unlock()
      expect(await record(first.lock.key)).toBeUndefined()
      expect((await record(second.lock.key))?.row.owner).toBe(second.lock.owner)

      await second.lock.unlock()
    })

    it('lets the owner rewrite its record, which gives it a new version and ttl', async () => {
      const { locker, locks } = instance()
      const mine = await held('a')

      const result = await locker.ownerWrite(locks, mine.row.id, 'a', mine, signal())

      const stored = await record(mine.row.id)
      expect(result).toEqual({ status: 'applied', record: stored })
      expect(stored?.version).not.toBe(mine.version)
      expect(stored?.row.ttl).toBeGreaterThan(Date.now() / 1000 + 23 * 60 * 60)
      expect(stored?.row.owner).toBe('a')
    })

    it("refuses an owner write on a record that is gone or someone else's", async () => {
      const { locker, locks } = instance()
      const mine = await held('a')

      await expect(locker.ownerWrite(locks, mine.row.id, 'b', undefined, signal())).resolves.toBe(
        'not-owner'
      )
      await expect(locker.ownerWrite(locks, key(), 'a', undefined, signal())).resolves.toBe(
        'missing'
      )
      expect(await record(mine.row.id)).toEqual(mine)

      // The version this owner knows is stale because the record changed hands.
      await table.put({ ...mine.row, owner: 'b' }, { expect: { version: mine.version } })
      await expect(locker.ownerWrite(locks, mine.row.id, 'a', mine, signal())).resolves.toBe(
        'not-owner'
      )
      await table.delete(mine.row, { expect: 'any' })
      await expect(locker.ownerWrite(locks, mine.row.id, 'a', mine, signal())).resolves.toBe(
        'missing'
      )
    })

    it('applies an owner write over a release request that landed in between, and keeps the request', async () => {
      const { locker, locks } = instance()
      const mine = await held('a')
      // A waiting request asks after the holder read its record.
      await table.put(
        { ...mine.row, releaseRequestedAt: 123 },
        { expect: { version: mine.version } }
      )

      const result = await locker.ownerWrite(locks, mine.row.id, 'a', mine, signal())

      const stored = await record(mine.row.id)
      expect(result).toEqual({ status: 'applied', record: stored })
      expect(stored?.row).toMatchObject({ owner: 'a', releaseRequestedAt: 123 })
    })

    it('releases only the owner and tells a missing record from a foreign one', async () => {
      const { locker, locks } = instance()
      const mine = await held('a')

      await expect(locker.release(locks, mine.row.id, 'b', undefined, signal())).resolves.toBe(
        'not-owner'
      )
      expect((await record(mine.row.id))?.row.owner).toBe('a')

      await expect(locker.release(locks, mine.row.id, 'a', mine, signal())).resolves.toBe(
        'released'
      )
      expect(await record(mine.row.id)).toBeUndefined()
      await expect(locker.release(locks, mine.row.id, 'a', mine, signal())).resolves.toBe('missing')
      await expect(locker.release(locks, mine.row.id, 'a', undefined, signal())).resolves.toBe(
        'missing'
      )
    })

    it('releases a record whose version moved while it stayed with its owner', async () => {
      const { locker, locks } = instance()
      const mine = await held('a')
      await table.put(
        { ...mine.row, releaseRequestedAt: 123 },
        { expect: { version: mine.version } }
      )

      await expect(locker.release(locks, mine.row.id, 'a', mine, signal())).resolves.toBe(
        'released'
      )
      expect(await record(mine.row.id)).toBeUndefined()
    })

    it('never deletes a record that someone else created after its own was gone', async () => {
      const { locker, locks } = instance()
      const mine = await held('a')
      await table.delete(mine.row, { expect: 'any' })
      await table.put({ ...mine.row, owner: 'b' }, { expect: 'absent' })

      await expect(locker.release(locks, mine.row.id, 'a', mine, signal())).resolves.toBe(
        'not-owner'
      )
      expect((await record(mine.row.id))?.row.owner).toBe('b')
    })

    it('rejects a call whose signal is aborted', async () => {
      const { locker, locks } = instance()
      const aborted = AbortSignal.abort()
      const mine = await held('a')

      await expect(locker.ownerWrite(locks, mine.row.id, 'a', mine, aborted)).rejects.toBeDefined()
      await expect(locker.release(locks, mine.row.id, 'a', mine, aborted)).rejects.toBeDefined()
      expect(await record(mine.row.id)).toEqual(mine)
    })
  })

  describe('acquire and release', () => {
    it('holds one record per upload while locked and none after unlock', async () => {
      const { locker } = instance()
      const id = uploadId()
      const req = request(locker, id)

      await req.acquire()

      expect(req.lock.key).toMatch(/^[A-Za-z0-9_-]{43}$/)
      expect((await record(req.lock.key))?.row).toMatchObject({
        owner: req.lock.owner,
        tenant: 'tenant-a',
      })
      expect(locker.heldCount).toBe(1)

      await req.lock.unlock()

      expect(await record(req.lock.key)).toBeUndefined()
      expect(locker.heldCount).toBe(0)
      expect(events).toEqual(['acquired'])
    })

    it('does not read the table for a request shorter than one tick', async () => {
      const { locker, link } = instance()
      const req = request(locker, uploadId())

      await req.acquire()
      await sleep(T.tickMs / 3)
      await req.lock.unlock()
      await sleep(T.tickMs * 2)

      expect(link.calls).toEqual({ create: 1, delete: 1 })
    })

    it('reads its record once per tick while held and nothing else', async () => {
      const { locker, link } = instance()
      const req = request(locker, uploadId())

      await req.acquire()
      await sleep(T.tickMs * 4 + T.tickMs / 2)
      await req.lock.unlock()

      expect(link.calls.get).toBeGreaterThanOrEqual(3)
      expect(link.calls.get).toBeLessThanOrEqual(5)
      expect(Object.keys(link.calls).sort()).toEqual(['create', 'delete', 'get'])
      expect(req.cancelReq).not.toHaveBeenCalled()
      expect(req.abort).not.toHaveBeenCalled()
    })

    it('ignores a second unlock and refuses a second lock', async () => {
      const { locker, link } = instance()
      const req = request(locker, uploadId())

      await req.acquire()
      await req.lock.unlock()
      await req.lock.unlock()

      expect(link.calls.delete).toBe(1)
      await expect(req.acquire()).rejects.toThrow('cannot be acquired twice')
    })

    it('does nothing when unlocked without having been locked', async () => {
      const { locker, link } = instance()
      const req = request(locker, uploadId())

      await req.lock.unlock()

      expect(link.calls).toEqual({})
    })

    it('locks different uploads independently', async () => {
      const { locker } = instance()
      const first = request(locker, uploadId())
      const second = request(locker, uploadId())

      await Promise.all([first.acquire(), second.acquire()])

      expect(first.lock.key).not.toBe(second.lock.key)
      expect(count('contended')).toBe(0)

      await Promise.all([first.lock.unlock(), second.lock.unlock()])
    })

    it('pushes the ttl forward while a lock is held for long', async () => {
      const { locker, link } = instance({ ttlRefreshMs: T.tickMs * 2 })
      const req = request(locker, uploadId())

      await req.acquire()
      const first = await record(req.lock.key)
      await waitFor(() => (link.calls.write ?? 0) >= 2)
      const later = await record(req.lock.key)
      await req.lock.unlock()

      // A refresh is a write of the owner like any other: same owner, new version.
      expect(later?.row.owner).toBe(req.lock.owner)
      expect(later?.version).not.toBe(first?.version)
      expect(later?.row.ttl).toBeGreaterThanOrEqual(first?.row.ttl as number)
      expect(req.abort).not.toHaveBeenCalled()
      expect(count('lost')).toBe(0)
    })
  })

  describe('contention with a live holder', () => {
    it('gives the lock to one request at a time across instances', async () => {
      const a = instance()
      const b = instance()
      const id = uploadId()
      let inside = 0
      let maxInside = 0
      let served = 0

      const run = async (locker: MetastoreLocker) => {
        const req = request(locker, id)
        await req.acquire()
        inside++
        maxInside = Math.max(maxInside, inside)
        await sleep(30)
        inside--
        served++
        await req.lock.unlock()
      }

      await Promise.all([
        run(a.locker),
        run(b.locker),
        run(a.locker),
        run(b.locker),
        run(a.locker),
        run(b.locker),
      ])

      expect(maxInside).toBe(1)
      expect(served).toBe(6)
      expect(count('takeover')).toBe(0)
      expect(count('overrun')).toBe(0)
    })

    it('asks the holder to finish and acquires right after its release', async () => {
      const a = instance()
      const b = instance()
      const id = uploadId()
      const holder = request(a.locker, id)
      const waiter = request(b.locker, id)

      await holder.acquire()
      const waiting = waiter.acquire()
      let acquired = false
      void waiting.then(() => {
        acquired = true
      })

      // The holder learns about the waiting request on its next tick.
      await waitFor(() => holder.cancelReq.mock.calls.length > 0, T.tickMs + SLACK_MS * 2)
      expect(holder.abort).not.toHaveBeenCalled()
      expect((await record(holder.lock.key))?.row.releaseRequestedAt).toBeDefined()
      expect(acquired).toBe(false)

      await holder.lock.unlock()
      await waiting

      expect(await ownerOf(waiter.lock.key)).toBe(waiter.lock.owner)
      expect(count('kick_sent')).toBe(1)
      expect(count('kick_received')).toBe(1)
      expect(count('takeover')).toBe(0)

      await waiter.lock.unlock()
    })

    it('never takes over a holder that keeps answering, however long it drains', async () => {
      const a = instance()
      const b = instance()
      const id = uploadId()
      const holder = request(a.locker, id)
      const waiter = request(b.locker, id)

      await holder.acquire()
      const startedAt = performance.now()
      const waiting = waiter.acquire().then(() => performance.now())

      // Longer than takeoverAfterMs: only the answers keep the lock.
      await sleep(T.takeoverAfterMs + 300)
      expect(await ownerOf(holder.lock.key)).toBe(holder.lock.owner)

      const releasedAt = performance.now()
      await holder.lock.unlock()
      const acquiredAt = await waiting

      expect(acquiredAt).toBeGreaterThanOrEqual(releasedAt)
      expect(acquiredAt - startedAt).toBeGreaterThan(T.takeoverAfterMs)
      expect(count('takeover')).toBe(0)
      expect(count('overrun')).toBe(0)
      expect(holder.abort).not.toHaveBeenCalled()
      // While challenged, a tick asks the request to finish, then is one write of the
      // record and no read.
      expect(holder.cancelReq.mock.calls.length).toBeGreaterThanOrEqual(5)
      expect(a.link.calls.write).toBeGreaterThanOrEqual(5)
      expect(a.link.calls.get).toBeLessThanOrEqual(2)

      await waiter.lock.unlock()
    })

    it('keeps answering after answers that were applied but never arrived', async () => {
      const a = instance()
      const b = instance()
      const id = uploadId()
      const holder = request(a.locker, id)
      const waiter = request(b.locker, id)

      await holder.acquire()
      const waiting = waiter.acquire()
      await waitFor(() => holder.cancelReq.mock.calls.length > 0)

      // An answer goes through without the holder learning its new version. The next one
      // starts from a stale version and must find its way back, not give the lock up.
      a.link.mode = 'answer-lost'
      await waitFor(() => count('tick_failure') >= 1)
      a.link.mode = 'ok'
      await sleep(T.takeoverAfterMs)

      expect(await ownerOf(holder.lock.key)).toBe(holder.lock.owner)
      expect(count('lost')).toBe(0)
      expect(count('takeover')).toBe(0)
      expect(holder.abort).not.toHaveBeenCalled()

      await holder.lock.unlock()
      await waiting
      expect(count('overrun')).toBe(0)

      await waiter.lock.unlock()
    })

    it('times out with a 503 while the holder is alive and leaves its lock alone', async () => {
      const a = instance()
      const b = instance()
      const id = uploadId()
      const holder = request(a.locker, id)
      const waiter = request(b.locker, id)

      await holder.acquire()
      const startedAt = performance.now()
      const error = await waiter.acquire().catch((e) => e)
      const elapsed = performance.now() - startedAt

      expectLockTimeout(error)
      expect(elapsed).toBeGreaterThanOrEqual(T.acquireTimeoutMs - 5)
      expect(elapsed).toBeLessThan(T.acquireTimeoutMs + T.callTimeoutMs)
      expect(await ownerOf(holder.lock.key)).toBe(holder.lock.owner)
      expect(count('timeout')).toBe(1)
      expect(count('takeover')).toBe(0)
      expect(b.locker.heldCount).toBe(0)

      await holder.lock.unlock()
    })

    it('tells a holder in the same process at once, without waiting for its tick', async () => {
      const slow = {
        tickMs: 1500,
        selfFenceMs: 3000,
        takeoverAfterMs: 6000,
        acquireTimeoutMs: 7000,
      }
      const { locker } = instance(slow)
      const id = uploadId()
      const holder = request(locker, id)
      const waiter = request(locker, id)

      await holder.acquire()
      const startedAt = performance.now()
      const waiting = waiter.acquire()

      await waitFor(() => holder.cancelReq.mock.calls.length > 0, 500)
      expect(performance.now() - startedAt).toBeLessThan(500)

      await holder.lock.unlock()
      await waiting
      await waiter.lock.unlock()
    })

    it('lets several waiters through one after the other', async () => {
      const a = instance()
      const b = instance()
      const c = instance()
      const id = uploadId()
      const holder = request(a.locker, id)
      await holder.acquire()

      const order: string[] = []
      const wait = async (name: string, locker: MetastoreLocker) => {
        const req = request(locker, id)
        await req.acquire()
        order.push(name)
        await sleep(20)
        await req.lock.unlock()
      }
      const waiters = Promise.all([wait('b', b.locker), wait('c', c.locker)])

      await waitFor(() => holder.cancelReq.mock.calls.length > 0)
      await holder.lock.unlock()
      await waiters

      expect(order.sort()).toEqual(['b', 'c'])
      // One release request per holder: the second waiter finds it already set.
      expect(count('kick_sent')).toBeLessThanOrEqual(2)
      expect(count('takeover')).toBe(0)
    })
  })

  describe('holder that stops answering', () => {
    it('is taken over after takeoverAfterMs, not before', async () => {
      const a = instance()
      const b = instance()
      const id = uploadId()
      const dead = request(a.locker, id)
      const waiter = request(b.locker, id)

      await dead.acquire()
      a.link.mode = 'down'

      const startedAt = performance.now()
      await waiter.acquire()
      const elapsed = performance.now() - startedAt

      expect(elapsed).toBeGreaterThanOrEqual(T.takeoverAfterMs)
      expect(elapsed).toBeLessThan(T.acquireTimeoutMs)
      // The takeover replaces the record: the release request of the old one is gone.
      expect((await record(waiter.lock.key))?.row).toEqual({
        id: waiter.lock.key,
        owner: waiter.lock.owner,
        tenant: 'tenant-a',
        ttl: expect.any(Number),
      })
      expect(count('takeover')).toBe(1)

      await waiter.lock.unlock()
      await dead.lock.unlock()
    })

    it('aborts its own request after selfFenceMs without proof, not before', async () => {
      const a = instance()
      const holder = request(a.locker, uploadId())

      await holder.acquire()
      await waitFor(() => (a.link.calls.get ?? 0) >= 1)

      const cutAt = performance.now()
      a.link.mode = 'down'
      // Taken where the abort happens, so that a late timer of this test moves neither bound.
      let abortedAt = 0
      holder.abort.mockImplementation(() => {
        abortedAt = performance.now()
      })

      await waitFor(() => abortedAt > 0)
      const abortedAfter = abortedAt - cutAt

      // The last proof is at most one tick older than the cut.
      expect(abortedAfter).toBeGreaterThanOrEqual(T.selfFenceMs - T.tickMs - SLACK_MS)
      expect(abortedAfter).toBeLessThanOrEqual(T.selfFenceMs + SLACK_MS)
      expect(holder.abort).toHaveBeenCalledTimes(1)
      expect(holder.abort.mock.calls[0][0]).toMatchObject({ httpStatusCode: 503 })
      expect(holder.cancelReq).toHaveBeenCalledTimes(1)
      expect(count('self_abort')).toBe(1)
      expect(count('tick_failure')).toBeGreaterThanOrEqual(2)

      a.link.mode = 'ok'
      await holder.lock.unlock()
      expect(await record(holder.lock.key)).toBeUndefined()
    })

    it('aborts when its calls hang instead of failing', async () => {
      const a = instance()
      const holder = request(a.locker, uploadId())

      await holder.acquire()
      const cutAt = performance.now()
      a.link.mode = 'hang'

      await waitFor(() => holder.abort.mock.calls.length > 0)

      expect(performance.now() - cutAt).toBeLessThanOrEqual(T.selfFenceMs + SLACK_MS)

      a.link.mode = 'ok'
      await holder.lock.unlock()
    })

    it('leaves a cut-off holder the drain room between its abort and the takeover', async () => {
      const a = instance()
      const b = instance()
      const id = uploadId()
      const holder = request(a.locker, id)
      const waiter = request(b.locker, id)

      await holder.acquire()
      await waitFor(() => (a.link.calls.get ?? 0) >= 1)
      a.link.mode = 'down'

      let abortedAt = 0
      holder.abort.mockImplementation(() => {
        abortedAt = performance.now()
      })

      await waiter.acquire()
      const takenOverAt = performance.now()

      expect(abortedAt).toBeGreaterThan(0)
      expect(takenOverAt - abortedAt).toBeGreaterThanOrEqual(
        T.takeoverAfterMs - T.selfFenceMs - SLACK_MS
      )

      await waiter.lock.unlock()
      await holder.lock.unlock()
    })

    it('does not take the read that shows a release request as proof', async () => {
      const timings = { selfFenceMs: 500, takeoverAfterMs: 1100 }
      const a = instance(timings)
      const b = instance(timings)
      const id = uploadId()
      const holder = request(a.locker, id)
      const waiter = request(b.locker, id)

      await holder.acquire()
      const heldAt = performance.now()
      let abortedAt = 0
      holder.abort.mockImplementation(() => {
        abortedAt = performance.now()
      })

      // Two ticks fail, then reads come back just before the fence while answers still
      // fail. The waiter cannot see that read, so it must not move the fence.
      a.link.mode = 'down'
      setTimeout(() => {
        a.link.mode = 'writes-down'
      }, T.tickMs * 2.5)

      await waiter.acquire()
      const takenOverAt = performance.now()

      expect(abortedAt).toBeGreaterThan(0)
      expect(abortedAt - heldAt).toBeLessThan(timings.selfFenceMs + SLACK_MS)
      expect(takenOverAt - abortedAt).toBeGreaterThanOrEqual(
        timings.takeoverAfterMs - timings.selfFenceMs - SLACK_MS
      )

      await waiter.lock.unlock()
      await holder.lock.unlock()
    })

    it('keeps its lock when the table comes back before the takeover', async () => {
      const a = instance()
      const b = instance()
      const id = uploadId()
      const holder = request(a.locker, id)
      const waiter = request(b.locker, id)

      await holder.acquire()
      a.link.mode = 'down'
      const waiting = waiter.acquire()

      // Cut off past the self-abort, back well before takeoverAfterMs.
      await waitFor(() => holder.abort.mock.calls.length > 0)
      a.link.mode = 'ok'

      // The aborted request still drains for longer than takeoverAfterMs and keeps answering.
      await sleep(T.takeoverAfterMs)
      expect(await ownerOf(holder.lock.key)).toBe(holder.lock.owner)

      await holder.lock.unlock()
      await waiting

      expect(count('takeover')).toBe(0)
      expect(count('overrun')).toBe(0)
      expect(count('self_abort')).toBe(1)

      await waiter.lock.unlock()
    })

    it('finds out on its next tick that it was taken over and never touches the new lock', async () => {
      const a = instance()
      const b = instance()
      const id = uploadId()
      const old = request(a.locker, id)
      const next = request(b.locker, id)

      await old.acquire()
      a.link.mode = 'down'
      await next.acquire()

      a.link.mode = 'ok'
      await waitFor(() => count('overrun') === 1)

      expect(count('lost')).toBe(1)
      expect(old.abort).toHaveBeenCalled()
      const deletesBefore = a.link.calls.delete ?? 0
      await old.lock.unlock()

      // Known lost: no delete is sent, and the new holder's record is untouched.
      expect(a.link.calls.delete ?? 0).toBe(deletesBefore)
      expect(await ownerOf(next.lock.key)).toBe(next.lock.owner)
      expect(count('overrun')).toBe(1)
      expect(next.abort).not.toHaveBeenCalled()

      await next.lock.unlock()
      expect(await record(next.lock.key)).toBeUndefined()
    })

    it('counts an overrun when it had seen the release request before it was taken over', async () => {
      const a = instance()
      const b = instance({ acquireTimeoutMs: 3000 })
      const id = uploadId()
      const old = request(a.locker, id)
      const next = request(b.locker, id)

      await old.acquire()
      const waiting = next.acquire()

      // Asked to finish and answering, then cut off for longer than takeoverAfterMs.
      await waitFor(() => old.cancelReq.mock.calls.length > 0)
      a.link.mode = 'down'
      await waiting

      a.link.mode = 'ok'
      await waitFor(() => count('lost') === 1)

      // Its answer was refused because of the new owner, not because the record was gone.
      expect(count('overrun')).toBe(1)
      expect(old.abort).toHaveBeenCalled()

      await old.lock.unlock()
      expect(count('overrun')).toBe(1)
      expect(await ownerOf(next.lock.key)).toBe(next.lock.owner)

      await next.lock.unlock()
    })

    it('does not count an overrun when its release finds a new owner sooner than a takeover is possible', async () => {
      const a = instance()
      const holder = request(a.locker, uploadId())

      await holder.acquire()
      // What a retried delete finds when its first attempt was applied and a waiting
      // request acquired in between.
      await table.delete({ id: holder.lock.key }, { expect: 'any' })
      await table.put({ id: holder.lock.key, owner: 'next', ttl: 1 }, { expect: 'absent' })
      await holder.lock.unlock()

      expect(count('overrun')).toBe(0)
      expect(await ownerOf(holder.lock.key)).toBe('next')

      await table.delete({ id: holder.lock.key }, { expect: 'any' })
    })

    it('counts an overrun when its late release finds the new holder', async () => {
      const a = instance()
      const b = instance()
      const id = uploadId()
      const old = request(a.locker, id)
      const next = request(b.locker, id)

      await old.acquire()
      a.link.mode = 'down'
      await next.acquire()

      // Still cut off at unlock: the delete fails and is retried in the background.
      await old.lock.unlock()
      expect(count('release_failure')).toBe(1)
      a.link.mode = 'ok'
      await a.locker.close()

      expect(count('overrun')).toBe(1)
      expect(await ownerOf(next.lock.key)).toBe(next.lock.owner)

      await next.lock.unlock()
    })

    it('aborts its request when its record disappears', async () => {
      const a = instance()
      const holder = request(a.locker, uploadId())

      await holder.acquire()
      await table.delete({ id: holder.lock.key }, { expect: 'any' })

      await waitFor(() => holder.abort.mock.calls.length > 0, T.tickMs + SLACK_MS * 2)
      await holder.lock.unlock()

      // Gone, but never seen in someone else's hands: lost, not an overrun.
      expect(count('lost')).toBe(1)
      expect(count('overrun')).toBe(0)
      expect(count('self_abort')).toBe(0)
    })

    it('does not count an overrun when a cut-off holder finished within its drain room', async () => {
      const a = instance()
      const b = instance()
      const id = uploadId()
      const holder = request(a.locker, id)
      const next = request(b.locker, id)

      await holder.acquire()
      a.link.mode = 'down'
      const waiting = next.acquire()

      // Aborted, drained and unlocked long before anyone may take the lock over.
      await waitFor(() => holder.abort.mock.calls.length > 0)
      await holder.lock.unlock()
      await waiting

      a.link.mode = 'ok'
      await a.locker.close()

      expect(count('takeover')).toBe(1)
      expect(count('release_failure')).toBe(1)
      expect(count('overrun')).toBe(0)
      expect(await ownerOf(next.lock.key)).toBe(next.lock.owner)

      await next.lock.unlock()
    })
  })

  describe('failures while acquiring', () => {
    it('fails with a 503 and holds nothing when the table is unreachable', async () => {
      const a = instance()
      a.link.mode = 'down'
      const req = request(a.locker, uploadId())

      const error = await req.acquire().catch((e) => e)

      expectLockTimeout(error)
      expect(a.locker.heldCount).toBe(0)
      expect(await record(req.lock.key)).toBeUndefined()
      // A store that fails is not a holder that kept the lock.
      expect(events).toEqual(['acquire_failure'])
    })

    it('fails within the call deadline when the table hangs', async () => {
      const a = instance()
      a.link.mode = 'hang'
      const req = request(a.locker, uploadId())

      const startedAt = performance.now()
      const error = await req.acquire().catch((e) => e)

      expectLockTimeout(error)
      expect(performance.now() - startedAt).toBeLessThan(T.callTimeoutMs + SLACK_MS)
      expect(events).toEqual(['acquire_failure'])
    })

    it('removes the record of an acquire whose answer was lost', async () => {
      const a = instance()
      a.link.mode = 'answer-lost'
      const req = request(a.locker, uploadId())

      const error = await req.acquire().catch((e) => e)
      expectLockTimeout(error)
      expect(await ownerOf(req.lock.key)).toBe(req.lock.owner)

      a.link.mode = 'ok'
      await waitFor(async () => (await record(req.lock.key)) === undefined)
      expect(count('overrun')).toBe(0)
    })

    it('removes the record of an acquire whose write landed after the first look for it', async () => {
      const a = instance()
      const req = request(a.locker, uploadId())

      // The create fails as a timeout would, and reaches the store only after the
      // background cleanup has looked for its record once.
      let land: (() => Promise<unknown>) | undefined
      let landed = false
      const put = a.link.put.bind(a.link)
      vi.spyOn(a.link, 'put').mockImplementation(async (c, row, options) => {
        land = () => put(c, row, options)
        throw new Error('timed out')
      })
      const get = a.link.get.bind(a.link)
      vi.spyOn(a.link, 'get').mockImplementation(async (c, key, options) => {
        const found = await get(c, key, options)
        if (land) {
          const write = land
          land = undefined
          await write()
          landed = true
        }
        return found
      })

      expectLockTimeout(await req.acquire().catch((e) => e))

      await waitFor(() => landed)
      await waitFor(async () => (await record(req.lock.key)) === undefined)
      expect(count('overrun')).toBe(0)
    })

    it('fails at once when the request is already aborted', async () => {
      const a = instance()
      const req = request(a.locker, uploadId())
      req.stop.abort()

      expectLockTimeout(await req.acquire().catch((e) => e))
      expect(a.link.calls).toEqual({})
      expect(events).toEqual(['acquire_aborted'])
    })

    it('stops waiting when the request is aborted', async () => {
      const a = instance()
      const b = instance()
      const id = uploadId()
      const holder = request(a.locker, id)
      const waiter = request(b.locker, id)

      await holder.acquire()
      const waiting = waiter.acquire().catch((e) => e)
      await sleep(200)

      const abortedAt = performance.now()
      waiter.stop.abort()
      const error = await waiting

      expectLockTimeout(error)
      expect(performance.now() - abortedAt).toBeLessThan(SLACK_MS)
      expect(await ownerOf(holder.lock.key)).toBe(holder.lock.owner)
      // The client went away: neither a timeout nor a store failure.
      expect(count('acquire_aborted')).toBe(1)
      expect(count('timeout')).toBe(0)
      expect(count('acquire_failure')).toBe(0)

      await holder.lock.unlock()
    })

    it('holds the lock when a takeover was applied but answered as refused', async () => {
      const a = instance()
      const b = instance()
      const id = uploadId()
      const dead = request(a.locker, id)
      const waiter = request(b.locker, id)

      await dead.acquire()
      a.link.mode = 'down'

      // What a retried write reports when its first attempt went through: refused, with
      // the record the refusal found, which is the waiter's own.
      const put = b.link.put.bind(b.link)
      vi.spyOn(b.link, 'put').mockImplementation(async (c, row, options) => {
        const result = await put(c, row, options)
        if (result.ok && row.owner === waiter.lock.owner && options.expect !== 'absent') {
          const current = await b.link.get(c, { id: row.id }, { consistent: true })
          return { ok: false, reason: 'conflict', current }
        }
        return result
      })

      await waiter.acquire()

      expect(b.locker.heldCount).toBe(1)
      expect(await ownerOf(waiter.lock.key)).toBe(waiter.lock.owner)
      expect(count('takeover')).toBe(1)

      await waiter.lock.unlock()
      expect(await record(waiter.lock.key)).toBeUndefined()

      a.link.mode = 'ok'
      await dead.lock.unlock()
    })

    it('removes its record when the answer of a takeover was lost', async () => {
      const a = instance()
      const b = instance()
      const id = uploadId()
      const dead = request(a.locker, id)
      const waiter = request(b.locker, id)

      await dead.acquire()
      a.link.mode = 'down'

      const put = b.link.put.bind(b.link)
      vi.spyOn(b.link, 'put').mockImplementation(async (c, row, options) => {
        const result = await put(c, row, options)
        if (result.ok && row.owner === waiter.lock.owner && options.expect !== 'absent') {
          throw new Error('answer lost')
        }
        return result
      })

      expectLockTimeout(await waiter.acquire().catch((e) => e))
      expect(b.locker.heldCount).toBe(0)
      // Nobody ticks that record: it is removed in the background.
      await waitFor(async () => (await record(waiter.lock.key)) === undefined)
      expect(count('overrun')).toBe(0)

      a.link.mode = 'ok'
      await dead.lock.unlock()
    })

    it('lets one of two waiters take a dead holder over, and the other wait for that one', async () => {
      const a = instance()
      const b = instance()
      const c = instance()
      const id = uploadId()
      const dead = request(a.locker, id)
      await dead.acquire()
      a.link.mode = 'down'

      let inside = 0
      let overlaps = 0
      const wait = async (locker: MetastoreLocker) => {
        const req = request(locker, id)
        const asked = new Promise<void>((resolve) => req.cancelReq.mockImplementation(resolve))
        await req.acquire()
        if (++inside > 1) overlaps++
        // Holds until the other waiter asks for the lock, as a long upload would.
        await Promise.race([asked, sleep(T.acquireTimeoutMs)])
        inside--
        await req.lock.unlock()
      }

      await Promise.all([wait(b.locker), wait(c.locker)])

      expect(overlaps).toBe(0)
      // The second waiter got the lock from the first one's release, not from a takeover.
      expect(count('takeover')).toBe(1)
      expect(count('acquired')).toBe(3)
      expect(count('overrun')).toBe(0)

      a.link.mode = 'ok'
      await dead.lock.unlock()
    })
  })

  describe('release failures and shutdown', () => {
    it('never throws from unlock and deletes the record in the background', async () => {
      const a = instance()
      const req = request(a.locker, uploadId())

      await req.acquire()
      a.link.mode = 'down'
      await expect(req.lock.unlock()).resolves.toBeUndefined()
      expect(await record(req.lock.key)).toBeDefined()

      a.link.mode = 'ok'
      await waitFor(async () => (await record(req.lock.key)) === undefined)

      expect(count('release_failure')).toBe(1)
      expect(count('overrun')).toBe(0)
    })

    it('gives up after its retries and leaves the record to the next request', async () => {
      const a = instance({ releaseRetries: 2 })
      const b = instance()
      const id = uploadId()
      const req = request(a.locker, id)

      await req.acquire()
      a.link.mode = 'down'
      await req.lock.unlock()
      await a.locker.close()

      // The delete of unlock, then one read per retry: a retry looks before it deletes.
      expect(a.link.calls).toEqual({ create: 1, delete: 1, get: 2 })
      expect(await ownerOf(req.lock.key)).toBe(req.lock.owner)

      // Nobody answers for that record any more: the next request takes it over.
      const next = request(b.locker, id)
      await next.acquire()
      expect(count('takeover')).toBe(1)
      await next.lock.unlock()
    })

    it('finishes pending releases on close and refuses new locks afterwards', async () => {
      const a = instance({ releaseRetryDelayMs: 5000 })
      const req = request(a.locker, uploadId())

      await req.acquire()
      a.link.mode = 'down'
      await req.lock.unlock()
      a.link.mode = 'ok'

      // Closing does not wait out the retry pause.
      const startedAt = performance.now()
      await a.locker.close()
      expect(performance.now() - startedAt).toBeLessThan(1000)
      expect(await record(req.lock.key)).toBeUndefined()

      const late = request(a.locker, uploadId())
      expectLockTimeout(await late.acquire().catch((e) => e))
      expect(await record(late.lock.key)).toBeUndefined()
    })

    it('leaves the lock of a running request in place on close', async () => {
      const a = instance()
      const req = request(a.locker, uploadId())

      await req.acquire()
      await a.locker.close()

      expect(await ownerOf(req.lock.key)).toBe(req.lock.owner)
      expect(req.abort).not.toHaveBeenCalled()

      await req.lock.unlock()
      expect(await record(req.lock.key)).toBeUndefined()
    })
  })

  describe('options', () => {
    const base = { locks: {} as Collection<TusLocksCollection> }

    it('uses the documented defaults', () => {
      expect(new MetastoreLocker(base).config).toMatchObject({
        tickMs: 1000,
        selfFenceMs: 3000,
        takeoverAfterMs: 10_000,
        acquireTimeoutMs: 12_000,
        pollMs: 250,
        tickTimeoutMs: 700,
        callTimeoutMs: 2000,
        ttlMs: 24 * 60 * 60 * 1000,
        ttlRefreshMs: 6 * 60 * 60 * 1000,
      })
    })

    it.each([
      ['a self-fence shorter than two ticks', { tickMs: 1000, selfFenceMs: 1500 }],
      ['a takeover that leaves no drain room', { selfFenceMs: 3000, takeoverAfterMs: 3000 }],
      ['a drain room shorter than the self-fence', { selfFenceMs: 3000, takeoverAfterMs: 5999 }],
      ['an acquire budget shorter than a takeover', { acquireTimeoutMs: 10_000 }],
      ['a tick deadline longer than a tick', { tickMs: 1000, tickTimeoutMs: 1001 }],
      ['a zero tick', { tickMs: 0 }],
      ['a fractional poll', { pollMs: 0.5 }],
      ['negative retries', { releaseRetries: -1 }],
      ['a ttl that one missed refresh would let pass', { ttlMs: 10_000, ttlRefreshMs: 6000 }],
    ])('rejects %s', (_name, options) => {
      expect(() => new MetastoreLocker({ ...base, ...options })).toThrow(/TUS lock/)
    })
  })

  describe('chained with a second locker', () => {
    function recordingLocker(name: string, log: string[], failLock = false) {
      return {
        newLock: () => ({
          lock: async () => {
            if (failLock) {
              throw new Error(`${name} unavailable`)
            }
            log.push(`lock ${name}`)
          },
          unlock: async () => {
            log.push(`unlock ${name}`)
          },
        }),
      }
    }

    it('acquires in order and releases in reverse', async () => {
      const { locker } = instance()
      const log: string[] = []
      const id = uploadId()
      const first = locker.forRequest({ tenantId: 'tenant-a' })
      const chained = new ChainedLocker([first, recordingLocker('second', log)]).newLock(id)

      await chained.lock(new AbortController().signal, () => {})
      expect(locker.heldCount).toBe(1)
      expect(log).toEqual(['lock second'])

      await chained.unlock()
      expect(locker.heldCount).toBe(0)
      expect(log).toEqual(['lock second', 'unlock second'])
      expect(count('acquired')).toBe(1)
    })

    it('releases the first lock when the second cannot be acquired', async () => {
      const { locker, link } = instance()
      const log: string[] = []
      const id = uploadId()
      const first = locker.forRequest({ tenantId: 'tenant-a' })
      const chained = new ChainedLocker([first, recordingLocker('second', log, true)]).newLock(id)

      await expect(chained.lock(new AbortController().signal, () => {})).rejects.toThrow(
        'second unavailable'
      )

      expect(locker.heldCount).toBe(0)
      expect(link.calls).toEqual({ create: 1, delete: 1 })
      expect(log).toEqual([])

      // Nothing is left to release.
      await chained.unlock()
      expect(link.calls.delete).toBe(1)
    })

    it('finishes for a waiting request that asked before the second lock was taken', async () => {
      const a = instance()
      const b = instance()
      const id = uploadId()
      const secondTaken = Promise.withResolvers<void>()
      const second = {
        newLock: () => ({ lock: () => secondTaken.promise, unlock: async () => {} }),
      }
      const cancelReq = vi.fn()
      const chained = new ChainedLocker([
        a.locker.forRequest({ tenantId: 'tenant-a' }),
        second,
      ]).newLock(id)
      const waiter = request(b.locker, id)

      const held = chained.lock(new AbortController().signal, cancelReq)
      await waitFor(() => a.locker.heldCount === 1)
      const waiting = waiter.acquire()
      await waitFor(
        async () => (await record(waiter.lock.key))?.row.releaseRequestedAt !== undefined
      )
      // The holder has seen the request and answers it, and the chain is not held yet.
      await waitFor(() => count('kick_received') === 1)
      expect(cancelReq).not.toHaveBeenCalled()

      secondTaken.resolve()
      await held
      await waitFor(() => cancelReq.mock.calls.length > 0, T.tickMs + SLACK_MS * 2)

      await chained.unlock()
      await waiting
      expect(await ownerOf(waiter.lock.key)).toBe(waiter.lock.owner)
      expect(count('takeover')).toBe(0)
      await waiter.lock.unlock()
    })

    it('does not touch the second locker when the first cannot be acquired', async () => {
      const { locker, link } = instance()
      link.mode = 'down'
      const log: string[] = []
      const first = locker.forRequest({ tenantId: 'tenant-a' })
      const chained = new ChainedLocker([first, recordingLocker('second', log)]).newLock(uploadId())

      expectLockTimeout(await chained.lock(new AbortController().signal, () => {}).catch((e) => e))
      expect(log).toEqual([])
    })
  })

  describe('random load', () => {
    /**
     * Three instances race for two uploads while their links to the store are cut at random:
     * always for longer than selfFenceMs, often for longer than takeoverAfterMs, and in
     * phases, so a link can come back for reads while its writes still fail. A request
     * behaves like the TUS server: it leaves the critical section when its work is done,
     * shortly after being asked to finish, or shortly after being aborted. No two requests
     * may ever be inside the same upload, also when locks are taken over.
     */
    it('never lets two requests hold the same upload, with instances cut off at random', async () => {
      const seed = Number(process.env.TUS_LOCK_TEST_SEED) || Math.floor(Math.random() * 2 ** 31)
      const random = mulberry32(seed)
      const between = (min: number, max: number) => min + random() * (max - min)

      const instances = [instance({ random }), instance({ random }), instance({ random })]
      const ids = [uploadId(), uploadId()]
      const inside = new Map<string, number>()
      const drainRoomMs = T.takeoverAfterMs - T.selfFenceMs
      let overlaps = 0
      let served = 0
      let rejected = 0
      let running = true

      const worker = async (locker: MetastoreLocker) => {
        while (running) {
          const id = ids[Math.floor(random() * ids.length)]
          const req = request(locker, id)
          const interrupted = new Promise<number>((resolve) => {
            // Asked to finish: quick. Aborted: one buffered chunk left to flush.
            req.cancelReq.mockImplementation(() => resolve(between(0, 80)))
            req.abort.mockImplementation(() => resolve(between(0, drainRoomMs / 2)))
          })

          try {
            await req.acquire()
          } catch {
            rejected++
            await sleep(between(10, 60))
            continue
          }

          const holders = (inside.get(id) ?? 0) + 1
          inside.set(id, holders)
          if (holders > 1) {
            overlaps++
          }

          const drainMs = await Promise.race([sleep(between(20, 1500)).then(() => 0), interrupted])
          await sleep(drainMs)

          inside.set(id, (inside.get(id) ?? 1) - 1)
          served++
          await req.lock.unlock()
          await sleep(between(0, 40))
        }
      }

      const cuts = ['down', 'hang', 'writes-down'] as const
      const chaos = async () => {
        while (running) {
          await sleep(between(300, 900))
          // Prefer an instance that holds a lock right now, so the cut hits a writer.
          const holding = instances.filter(({ locker }) => locker.heldCount > 0)
          const pool = holding.length > 0 ? holding : instances
          const target = pool[Math.floor(random() * pool.length)]
          let left =
            random() < 0.5
              ? between(T.selfFenceMs + 100, T.selfFenceMs + 700)
              : between(T.takeoverAfterMs + 100, T.takeoverAfterMs + 600)
          while (left > 0) {
            const phase = Math.min(left, between(150, 600))
            target.link.mode = cuts[Math.floor(random() * cuts.length)]
            await sleep(phase)
            left -= phase
          }
          target.link.mode = 'ok'
        }
      }

      const workers = instances.flatMap(({ locker }) => [worker(locker), worker(locker)])
      const chaosRun = chaos()

      // How soon a cut makes a holder abort or a lock change hands is up to the dice. The
      // run goes on until both have happened, within a limit, so it does not bet on them.
      const disturbed = () => count('self_abort') > 0 && count('takeover') > 0 && rejected > 0
      const startedAt = performance.now()
      const ranFor = () => performance.now() - startedAt
      while (ranFor() < 12_000 || (!disturbed() && ranFor() < 30_000)) {
        await sleep(250)
      }
      running = false
      await Promise.all([...workers, chaosRun])

      expect({ seed, overlaps }).toEqual({ seed, overlaps: 0 })
      expect(served).toBeGreaterThan(20)
      // The cuts must have had an effect: requests failed, and a holder gave its lock up
      // or lost it to a waiting request. Each of the two has a test of its own above.
      expect(rejected).toBeGreaterThan(0)
      expect(count('self_abort') + count('takeover')).toBeGreaterThan(0)
      // Every aborted request drained inside its room, so no lock moved under a running one.
      expect(count('overrun')).toBe(0)
      expect(count('lost')).toBe(0)
    }, 50_000)

    it('serves a healthy fleet without a single takeover, abort or failed acquire', async () => {
      const instances = [instance(), instance(), instance()]
      const ids = [uploadId(), uploadId(), uploadId()]
      const inside = new Map<string, number>()
      let overlaps = 0
      let served = 0

      const worker = async (locker: MetastoreLocker, index: number) => {
        for (let round = 0; round < 6; round++) {
          const id = ids[(index + round) % ids.length]
          const req = request(locker, id)
          const asked = new Promise<void>((resolve) => req.cancelReq.mockImplementation(resolve))

          await req.acquire()
          const holders = (inside.get(id) ?? 0) + 1
          inside.set(id, holders)
          if (holders > 1) {
            overlaps++
          }

          await Promise.race([sleep(20 + ((index * 37 + round * 53) % 120)), asked])
          inside.set(id, (inside.get(id) ?? 1) - 1)
          served++
          await req.lock.unlock()
        }
      }

      await Promise.all(
        instances.flatMap(({ locker }, i) => [worker(locker, i * 2), worker(locker, i * 2 + 1)])
      )

      expect(overlaps).toBe(0)
      expect(served).toBe(36)
      expect(count('timeout')).toBe(0)
      expect(count('takeover')).toBe(0)
      expect(count('self_abort')).toBe(0)
      expect(count('overrun')).toBe(0)
      for (const id of ids) {
        const key = (instances[0].locker.newLock(id) as MetastoreLock).key
        expect(await record(key)).toBeUndefined()
      }
    }, 30_000)
  })
})
