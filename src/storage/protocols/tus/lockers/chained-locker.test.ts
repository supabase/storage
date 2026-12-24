import type { Locker } from '@tus/server'
import { ChainedLocker } from './chained-locker'

describe('ChainedLocker', () => {
  let events: string[]
  /** Steps that throw, by the name they are recorded under. */
  let fails: Set<string>

  function step(name: string) {
    events.push(name)
    if (fails.has(name)) {
      throw new Error(`${name} failed`)
    }
  }

  /** A locker that records, in order, when its locks are taken and released. */
  function recordingLocker(name: string): Locker {
    return {
      newLock: (id) => ({
        lock: async () => step(`lock ${name} ${id}`),
        unlock: async () => step(`unlock ${name} ${id}`),
      }),
    }
  }

  const chained = (...names: string[]) =>
    new ChainedLocker(names.map(recordingLocker)).newLock('upload-1')
  const acquire = (lock: ReturnType<typeof chained>) =>
    lock.lock(new AbortController().signal, () => {})

  beforeEach(() => {
    events = []
    fails = new Set()
  })

  it('takes the lock of every locker in order and releases them in reverse', async () => {
    const lock = chained('a', 'b', 'c')

    await acquire(lock)
    await lock.unlock()

    expect(events).toEqual([
      'lock a upload-1',
      'lock b upload-1',
      'lock c upload-1',
      'unlock c upload-1',
      'unlock b upload-1',
      'unlock a upload-1',
    ])
  })

  it('releases the locks it took when a later one cannot be taken', async () => {
    fails.add('lock c upload-1')
    const lock = chained('a', 'b', 'c')

    await expect(acquire(lock)).rejects.toThrow('lock c upload-1 failed')

    expect(events).toEqual([
      'lock a upload-1',
      'lock b upload-1',
      'lock c upload-1',
      'unlock b upload-1',
      'unlock a upload-1',
    ])

    // Nothing is left to release.
    await lock.unlock()
    expect(events).toHaveLength(5)
  })

  it('does not ask the later lockers when the first lock cannot be taken', async () => {
    fails.add('lock a upload-1')
    const lock = chained('a', 'b')

    await expect(acquire(lock)).rejects.toThrow('lock a upload-1 failed')

    expect(events).toEqual(['lock a upload-1'])
  })

  it('passes on why a lock could not be taken, also when releasing the others fails', async () => {
    fails.add('lock b upload-1')
    fails.add('unlock a upload-1')
    const lock = chained('a', 'b')

    await expect(acquire(lock)).rejects.toThrow('lock b upload-1 failed')
  })

  it('releases every lock, and then fails with the first one that could not be released', async () => {
    fails.add('unlock c upload-1')
    fails.add('unlock a upload-1')
    const lock = chained('a', 'b', 'c')
    await acquire(lock)
    events = []

    await expect(lock.unlock()).rejects.toThrow('unlock c upload-1 failed')

    expect(events).toEqual(['unlock c upload-1', 'unlock b upload-1', 'unlock a upload-1'])
  })

  describe('release requests', () => {
    /** Asks the request of lock `a` to release, the way `a` itself would. */
    let askA: () => void
    let bTaken: PromiseWithResolvers<void>

    /** `a` is taken at once and can ask from then on. `b` is taken when the test says so. */
    function lockWaitingForB() {
      bTaken = Promise.withResolvers<void>()
      const a: Locker = {
        newLock: () => ({
          lock: async (_signal, cancelReq) => {
            askA = () => void cancelReq()
          },
          unlock: async () => {},
        }),
      }
      const b: Locker = {
        newLock: () => ({ lock: () => bTaken.promise, unlock: async () => {} }),
      }
      return new ChainedLocker([a, b]).newLock('upload-1')
    }

    it('drops a request that reaches a lock before the whole chain is held', async () => {
      const cancelReq = vi.fn()
      const lock = lockWaitingForB()
      const held = lock.lock(new AbortController().signal, cancelReq)
      await vi.waitFor(() => expect(askA).toBeDefined())

      askA()
      bTaken.resolve()
      await held

      expect(cancelReq).not.toHaveBeenCalled()
    })

    it('passes a request on once the chain is held', async () => {
      const cancelReq = vi.fn()
      const lock = lockWaitingForB()
      bTaken.resolve()
      await lock.lock(new AbortController().signal, cancelReq)

      askA()

      expect(cancelReq).toHaveBeenCalledOnce()
    })

    it('drops a request that comes after the chain was released', async () => {
      const cancelReq = vi.fn()
      const lock = lockWaitingForB()
      bTaken.resolve()
      await lock.lock(new AbortController().signal, cancelReq)
      await lock.unlock()

      askA()

      expect(cancelReq).not.toHaveBeenCalled()
    })
  })
})
