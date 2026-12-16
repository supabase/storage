import { randomUUID } from 'node:crypto'
import { ErrorCode, StorageBackendError } from '@internal/errors'
import { type TusLockEvent, tusLockEvents } from '@internal/monitoring/metrics'
import { ChainedLocker } from '../storage/protocols/tus/chained-locker'
import { DynamoLockStore } from '../storage/protocols/tus/dynamodb-lock-store'
import {
  DynamoLock,
  DynamoLocker,
  type DynamoLockerOptions,
} from '../storage/protocols/tus/dynamodb-locker'
import { createTestLockTable, InstanceLink, type TestLockTable } from './utils/dynamodb-lock'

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

describe('TUS DynamoDB locker', () => {
  let table: TestLockTable
  let store: DynamoLockStore
  let lockers: DynamoLocker[] = []
  let events: TusLockEvent[] = []

  /** One storage-api process: its own locker and its own link to DynamoDB. */
  function instance(options: Partial<DynamoLockerOptions> = {}) {
    const link = new InstanceLink(table)
    const locker = new DynamoLocker({ ...T, ...options, store: link })
    lockers.push(locker)
    return { link, locker }
  }

  /** One TUS request asking for the lock of `id`. */
  function request(locker: DynamoLocker, id: string) {
    const stop = new AbortController()
    const cancelReq = vi.fn()
    const abort = vi.fn()
    const lock = locker.forRequest({ tenantId: 'tenant-a', abort }).newLock(id) as DynamoLock
    return { lock, stop, cancelReq, abort, acquire: () => lock.lock(stop.signal, cancelReq) }
  }

  const uploadId = () => `tenant-a/bucket/folder/object-${randomUUID()}.png/${randomUUID()}`

  const rawItem = (key: string) => table.rawItem(key)

  const count = (event: TusLockEvent) => events.filter((e) => e === event).length

  beforeAll(async () => {
    table = await createTestLockTable()
    store = table.store
  })

  afterAll(async () => {
    await table?.drop()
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

  describe('lock table', () => {
    const key = () => `key-${randomUUID()}`

    it('creates the table once and accepts being asked again', async () => {
      await expect(store.ensureTable()).resolves.toBeUndefined()
    })

    it('stores a fixed-shape item with a ttl a day ahead', async () => {
      const k = key()
      await store.acquire({ key: k, owner: 'a', tenant: 'tenant-a' })

      const item = await rawItem(k)
      const ttl = Number(item?.ttl?.N)
      const dayAhead = Date.now() / 1000 + 24 * 60 * 60

      expect(item).toEqual({
        pk: { S: k },
        owner: { S: 'a' },
        heartbeat: { N: '0' },
        ttl: { N: expect.any(String) },
        tenant: { S: 'tenant-a' },
      })
      expect(ttl).toBeGreaterThan(dayAhead - 60)
      expect(ttl).toBeLessThanOrEqual(dayAhead + 1)
    })

    it('acquires only when there is no item and reports the holder otherwise', async () => {
      const k = key()

      await expect(store.acquire({ key: k, owner: 'a' })).resolves.toEqual({ acquired: true })
      await expect(store.acquire({ key: k, owner: 'b' })).resolves.toEqual({
        acquired: false,
        holder: { owner: 'a', heartbeat: 0, releaseRequested: false },
      })
      await expect(store.read(k)).resolves.toEqual({
        owner: 'a',
        heartbeat: 0,
        releaseRequested: false,
      })
    })

    it('lets exactly one of many racing acquires win', async () => {
      const k = key()
      const results = await Promise.all(
        Array.from({ length: 25 }, (_, i) => store.acquire({ key: k, owner: `owner-${i}` }))
      )

      const winners = results.flatMap((result, i) => (result.acquired ? [`owner-${i}`] : []))
      expect(winners).toHaveLength(1)
      expect((await store.read(k))?.owner).toBe(winners[0])
    })

    it('marks a release request once, and only on the owner it was meant for', async () => {
      const k = key()
      await store.acquire({ key: k, owner: 'a' })

      await expect(store.requestRelease({ key: k, owner: 'someone-else' })).resolves.toBe(false)
      await expect(store.requestRelease({ key: k, owner: 'a' })).resolves.toBe(true)
      await expect(store.requestRelease({ key: k, owner: 'a' })).resolves.toBe(false)
      await expect(store.requestRelease({ key: key(), owner: 'a' })).resolves.toBe(false)

      expect(await store.read(k)).toEqual({ owner: 'a', heartbeat: 0, releaseRequested: true })
      await expect(store.acquire({ key: k, owner: 'b' })).resolves.toEqual({
        acquired: false,
        holder: { owner: 'a', heartbeat: 0, releaseRequested: true },
      })
    })

    it('bumps the heartbeat for the owner only', async () => {
      const k = key()
      await store.acquire({ key: k, owner: 'a' })

      await expect(store.heartbeat({ key: k, owner: 'a' })).resolves.toBe('applied')
      await expect(store.heartbeat({ key: k, owner: 'a' })).resolves.toBe('applied')
      await expect(store.heartbeat({ key: k, owner: 'b' })).resolves.toBe('not-owner')
      await expect(store.heartbeat({ key: key(), owner: 'a' })).resolves.toBe('missing')

      expect((await store.read(k))?.heartbeat).toBe(2)
    })

    it('takes over only the exact owner and heartbeat it saw', async () => {
      const k = key()
      await store.acquire({ key: k, owner: 'a' })
      await store.requestRelease({ key: k, owner: 'a' })
      await store.heartbeat({ key: k, owner: 'a' })

      const stale = { key: k, owner: 'b', seenOwner: 'a', seenHeartbeat: 0 }
      await expect(store.takeover(stale)).resolves.toBe(false)
      await expect(store.takeover({ ...stale, seenOwner: 'x', seenHeartbeat: 1 })).resolves.toBe(
        false
      )
      expect((await store.read(k))?.owner).toBe('a')

      await expect(store.takeover({ ...stale, seenHeartbeat: 1 })).resolves.toBe(true)
      expect(await store.read(k)).toEqual({ owner: 'b', heartbeat: 0, releaseRequested: false })

      await expect(
        store.takeover({ key: key(), owner: 'b', seenOwner: 'a', seenHeartbeat: 0 })
      ).resolves.toBe(false)
    })

    it('releases only the owner and tells a missing item from a foreign one', async () => {
      const k = key()
      await store.acquire({ key: k, owner: 'a' })

      await expect(store.release({ key: k, owner: 'b' })).resolves.toBe('not-owner')
      expect((await store.read(k))?.owner).toBe('a')

      await expect(store.release({ key: k, owner: 'a' })).resolves.toBe('released')
      await expect(store.read(k)).resolves.toBeUndefined()
      await expect(store.release({ key: k, owner: 'a' })).resolves.toBe('missing')
    })

    it('refreshes the ttl for the owner only', async () => {
      const k = key()
      const shortLived = new DynamoLockStore({
        client: table.client,
        tableName: table.tableName,
        ttlMs: 60_000,
        destroyClientOnClose: false,
      })
      await shortLived.acquire({ key: k, owner: 'a' })
      const before = Number((await rawItem(k))?.ttl?.N)

      await expect(store.refreshTtl({ key: k, owner: 'b' })).resolves.toBe('not-owner')
      await expect(store.refreshTtl({ key: key(), owner: 'a' })).resolves.toBe('missing')
      expect(Number((await rawItem(k))?.ttl?.N)).toBe(before)

      await expect(store.refreshTtl({ key: k, owner: 'a' })).resolves.toBe('applied')
      expect(Number((await rawItem(k))?.ttl?.N)).toBeGreaterThan(before + 23 * 60 * 60)

      await expect(shortLived.heartbeat({ key: k, owner: 'a' })).resolves.toBe('applied')
      expect(Number((await rawItem(k))?.ttl?.N)).toBeLessThan(before + 60)
    })

    it('rejects a call whose signal is aborted', async () => {
      const aborted = AbortSignal.abort()
      const k = key()

      await expect(store.acquire({ key: k, owner: 'a' }, { signal: aborted })).rejects.toThrow()
      await expect(store.read(k, { signal: aborted })).rejects.toThrow()
      await expect(store.read(k)).resolves.toBeUndefined()
    })
  })

  describe('acquire and release', () => {
    it('holds one item per upload while locked and none after unlock', async () => {
      const { locker } = instance()
      const id = uploadId()
      const req = request(locker, id)

      await req.acquire()

      expect(req.lock.key).toMatch(/^[A-Za-z0-9_-]{43}$/)
      expect(await rawItem(req.lock.key)).toMatchObject({
        owner: { S: req.lock.owner },
        heartbeat: { N: '0' },
        tenant: { S: 'tenant-a' },
      })
      expect(locker.heldCount).toBe(1)

      await req.lock.unlock()

      expect(await rawItem(req.lock.key)).toBeUndefined()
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

      expect(link.calls).toEqual({ acquire: 1, release: 1 })
    })

    it('reads its item once per tick while held and nothing else', async () => {
      const { locker, link } = instance()
      const req = request(locker, uploadId())

      await req.acquire()
      await sleep(T.tickMs * 4 + T.tickMs / 2)
      await req.lock.unlock()

      expect(link.calls.read).toBeGreaterThanOrEqual(3)
      expect(link.calls.read).toBeLessThanOrEqual(5)
      expect(Object.keys(link.calls).sort()).toEqual(['acquire', 'read', 'release'])
      expect(req.cancelReq).not.toHaveBeenCalled()
      expect(req.abort).not.toHaveBeenCalled()
    })

    it('ignores a second unlock and refuses a second lock', async () => {
      const { locker, link } = instance()
      const req = request(locker, uploadId())

      await req.acquire()
      await req.lock.unlock()
      await req.lock.unlock()

      expect(link.calls.release).toBe(1)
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
      await waitFor(() => (link.calls.refreshTtl ?? 0) >= 2)
      await req.lock.unlock()

      expect(req.abort).not.toHaveBeenCalled()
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

      const run = async (locker: DynamoLocker) => {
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
      expect((await rawItem(holder.lock.key))?.releaseRequestedAt?.N).toBeDefined()
      expect(acquired).toBe(false)

      await holder.lock.unlock()
      await waiting

      expect((await rawItem(waiter.lock.key))?.owner?.S).toBe(waiter.lock.owner)
      expect(holder.cancelReq).toHaveBeenCalledTimes(1)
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
      const item = await rawItem(holder.lock.key)
      expect(item?.owner?.S).toBe(holder.lock.owner)
      expect(Number(item?.heartbeat?.N)).toBeGreaterThanOrEqual(5)

      const releasedAt = performance.now()
      await holder.lock.unlock()
      const acquiredAt = await waiting

      expect(acquiredAt).toBeGreaterThanOrEqual(releasedAt)
      expect(acquiredAt - startedAt).toBeGreaterThan(T.takeoverAfterMs)
      expect(count('takeover')).toBe(0)
      expect(count('overrun')).toBe(0)
      expect(holder.abort).not.toHaveBeenCalled()
      // While challenged, a tick is one heartbeat write and no read.
      expect(a.link.calls.heartbeat).toBeGreaterThanOrEqual(5)
      expect(a.link.calls.read).toBeLessThanOrEqual(2)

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
      expect((await rawItem(holder.lock.key))?.owner?.S).toBe(holder.lock.owner)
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
      const wait = async (name: string, locker: DynamoLocker) => {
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
      expect(await rawItem(waiter.lock.key)).toMatchObject({
        owner: { S: waiter.lock.owner },
        heartbeat: { N: '0' },
      })
      expect((await rawItem(waiter.lock.key))?.releaseRequestedAt).toBeUndefined()
      expect(count('takeover')).toBe(1)

      await waiter.lock.unlock()
      await dead.lock.unlock()
    })

    it('aborts its own request after selfFenceMs without proof, not before', async () => {
      const a = instance()
      const holder = request(a.locker, uploadId())

      await holder.acquire()
      await sleep(T.tickMs + 30)
      expect(a.link.calls.read).toBeGreaterThanOrEqual(1)

      const cutAt = performance.now()
      a.link.mode = 'down'

      // The last proof is at most one tick older than the cut.
      await sleep(T.selfFenceMs - T.tickMs - 40)
      expect(holder.abort).not.toHaveBeenCalled()

      await waitFor(() => holder.abort.mock.calls.length > 0)
      const abortedAfter = performance.now() - cutAt

      expect(abortedAfter).toBeLessThanOrEqual(T.selfFenceMs + SLACK_MS)
      expect(holder.abort).toHaveBeenCalledTimes(1)
      expect(holder.abort.mock.calls[0][0]).toMatchObject({ httpStatusCode: 503 })
      expect(holder.cancelReq).toHaveBeenCalledTimes(1)
      expect(count('self_abort')).toBe(1)
      expect(count('tick_failure')).toBeGreaterThanOrEqual(2)

      a.link.mode = 'ok'
      await holder.lock.unlock()
      expect(await rawItem(holder.lock.key)).toBeUndefined()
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
      await sleep(T.tickMs + 30)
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
      expect((await rawItem(holder.lock.key))?.owner?.S).toBe(holder.lock.owner)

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
      const releasesBefore = a.link.calls.release ?? 0
      await old.lock.unlock()

      // Known lost: no delete is sent, and the new holder's item is untouched.
      expect(a.link.calls.release ?? 0).toBe(releasesBefore)
      expect((await rawItem(next.lock.key))?.owner?.S).toBe(next.lock.owner)
      expect(count('overrun')).toBe(1)
      expect(next.abort).not.toHaveBeenCalled()

      await next.lock.unlock()
      expect(await rawItem(next.lock.key)).toBeUndefined()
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

      // Its answer was refused because of the new owner, not because the item was gone.
      expect(count('overrun')).toBe(1)
      expect(old.abort).toHaveBeenCalled()

      await old.lock.unlock()
      expect(count('overrun')).toBe(1)
      expect((await rawItem(next.lock.key))?.owner?.S).toBe(next.lock.owner)

      await next.lock.unlock()
    })

    it('does not count an overrun when its release finds a new owner sooner than a takeover is possible', async () => {
      const a = instance()
      const holder = request(a.locker, uploadId())

      await holder.acquire()
      // What a retried delete finds when its first attempt was applied and a waiting
      // request acquired in between.
      await store.takeover({
        key: holder.lock.key,
        owner: 'next',
        seenOwner: holder.lock.owner,
        seenHeartbeat: 0,
      })
      await holder.lock.unlock()

      expect(count('overrun')).toBe(0)
      expect((await rawItem(holder.lock.key))?.owner?.S).toBe('next')

      await store.release({ key: holder.lock.key, owner: 'next' })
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
      expect((await rawItem(next.lock.key))?.owner?.S).toBe(next.lock.owner)

      await next.lock.unlock()
    })

    it('aborts its request when its item disappears', async () => {
      const a = instance()
      const holder = request(a.locker, uploadId())

      await holder.acquire()
      await store.release({ key: holder.lock.key, owner: holder.lock.owner })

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
      expect((await rawItem(next.lock.key))?.owner?.S).toBe(next.lock.owner)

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
      expect(await rawItem(req.lock.key)).toBeUndefined()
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

    it('removes the item of an acquire whose answer was lost', async () => {
      const a = instance()
      a.link.mode = 'answer-lost'
      const req = request(a.locker, uploadId())

      const error = await req.acquire().catch((e) => e)
      expectLockTimeout(error)
      expect((await rawItem(req.lock.key))?.owner?.S).toBe(req.lock.owner)

      a.link.mode = 'ok'
      await waitFor(async () => (await rawItem(req.lock.key)) === undefined)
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
      expect((await rawItem(holder.lock.key))?.owner?.S).toBe(holder.lock.owner)
      // The client went away: neither a timeout nor a store failure.
      expect(count('acquire_aborted')).toBe(1)
      expect(count('timeout')).toBe(0)
      expect(count('acquire_failure')).toBe(0)

      await holder.lock.unlock()
    })

    it('removes its item when a takeover was applied but answered as refused', async () => {
      const a = instance()
      const b = instance()
      const id = uploadId()
      const dead = request(a.locker, id)
      const waiter = request(b.locker, id)

      await dead.acquire()
      a.link.mode = 'down'

      // What a retried write reports when its first attempt went through. The locker
      // shuts down before the next attempt could recognise its own item.
      const takeover = b.link.takeover.bind(b.link)
      vi.spyOn(b.link, 'takeover').mockImplementation(async (input, options) => {
        await takeover(input, options)
        void b.locker.close()
        return false
      })

      expectLockTimeout(await waiter.acquire().catch((e) => e))
      expect(b.locker.heldCount).toBe(0)
      await waitFor(async () => (await rawItem(waiter.lock.key)) === undefined)

      a.link.mode = 'ok'
      await dead.lock.unlock()
    })
  })

  describe('release failures and shutdown', () => {
    it('never throws from unlock and deletes the item in the background', async () => {
      const a = instance()
      const req = request(a.locker, uploadId())

      await req.acquire()
      a.link.mode = 'down'
      await expect(req.lock.unlock()).resolves.toBeUndefined()
      expect(await rawItem(req.lock.key)).toBeDefined()

      a.link.mode = 'ok'
      await waitFor(async () => (await rawItem(req.lock.key)) === undefined)

      expect(count('release_failure')).toBe(1)
      expect(count('overrun')).toBe(0)
    })

    it('gives up after its retries and leaves the item to the next request', async () => {
      const a = instance({ releaseRetries: 2 })
      const b = instance()
      const id = uploadId()
      const req = request(a.locker, id)

      await req.acquire()
      a.link.mode = 'down'
      await req.lock.unlock()
      await a.locker.close()

      expect(a.link.calls.release).toBe(3)
      expect((await rawItem(req.lock.key))?.owner?.S).toBe(req.lock.owner)

      // Nobody answers for that item any more: the next request takes it over.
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
      expect(await rawItem(req.lock.key)).toBeUndefined()

      const late = request(a.locker, uploadId())
      expectLockTimeout(await late.acquire().catch((e) => e))
      expect(await rawItem(late.lock.key)).toBeUndefined()
    })

    it('leaves the lock of a running request in place on close', async () => {
      const a = instance()
      const req = request(a.locker, uploadId())

      await req.acquire()
      await a.locker.close()

      expect((await rawItem(req.lock.key))?.owner?.S).toBe(req.lock.owner)
      expect(req.abort).not.toHaveBeenCalled()

      await req.lock.unlock()
      expect(await rawItem(req.lock.key)).toBeUndefined()
    })
  })

  describe('options', () => {
    const base = { store: {} as DynamoLockStore }

    it('uses the documented defaults', () => {
      expect(new DynamoLocker(base).config).toMatchObject({
        tickMs: 1000,
        selfFenceMs: 3000,
        takeoverAfterMs: 10_000,
        acquireTimeoutMs: 12_000,
        pollMs: 250,
        tickTimeoutMs: 700,
        callTimeoutMs: 2000,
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
    ])('rejects %s', (_name, options) => {
      expect(() => new DynamoLocker({ ...base, ...options })).toThrow(/TUS lock/)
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
      const dynamo = locker.forRequest({ tenantId: 'tenant-a' })
      const chained = new ChainedLocker([dynamo, recordingLocker('second', log)]).newLock(id)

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
      const dynamo = locker.forRequest({ tenantId: 'tenant-a' })
      const chained = new ChainedLocker([dynamo, recordingLocker('second', log, true)]).newLock(id)

      await expect(chained.lock(new AbortController().signal, () => {})).rejects.toThrow(
        'second unavailable'
      )

      expect(locker.heldCount).toBe(0)
      expect(link.calls).toEqual({ acquire: 1, release: 1 })
      expect(log).toEqual([])

      // Nothing is left to release.
      await chained.unlock()
      expect(link.calls.release).toBe(1)
    })

    it('does not touch the second locker when the first cannot be acquired', async () => {
      const { locker, link } = instance()
      link.mode = 'down'
      const log: string[] = []
      const dynamo = locker.forRequest({ tenantId: 'tenant-a' })
      const chained = new ChainedLocker([dynamo, recordingLocker('second', log)]).newLock(
        uploadId()
      )

      expectLockTimeout(await chained.lock(new AbortController().signal, () => {}).catch((e) => e))
      expect(log).toEqual([])
    })
  })

  describe('random load', () => {
    /**
     * Three instances race for two uploads while their links to DynamoDB are cut at random:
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

      const worker = async (locker: DynamoLocker) => {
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

      await sleep(12_000)
      running = false
      await Promise.all([...workers, chaosRun])

      expect({ seed, overlaps }).toEqual({ seed, overlaps: 0 })
      expect(served).toBeGreaterThan(20)
      // The cuts must actually have forced holders to abort, requests to fail and locks
      // to change hands.
      expect(count('self_abort')).toBeGreaterThan(0)
      expect(rejected).toBeGreaterThan(0)
      expect(count('takeover')).toBeGreaterThan(0)
      // Every aborted request drained inside its room, so no lock moved under a running one.
      expect(count('overrun')).toBe(0)
      expect(count('lost')).toBe(0)
    }, 40_000)

    it('serves a healthy fleet without a single takeover, abort or failed acquire', async () => {
      const instances = [instance(), instance(), instance()]
      const ids = [uploadId(), uploadId(), uploadId()]
      const inside = new Map<string, number>()
      let overlaps = 0
      let served = 0

      const worker = async (locker: DynamoLocker, index: number) => {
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
        const key = (instances[0].locker.newLock(id) as DynamoLock).key
        expect(await rawItem(key)).toBeUndefined()
      }
    }, 30_000)
  })
})

/** Small seeded PRNG so a failing random run can be replayed with TUS_LOCK_TEST_SEED. */
function mulberry32(seed: number) {
  let state = seed >>> 0
  return () => {
    state = (state + 0x6d2b79f5) >>> 0
    let t = state
    t = Math.imul(t ^ (t >>> 15), t | 1)
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}
