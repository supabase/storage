import type { TusLockDriverName } from '../../../config'
import { type LockRequest, TusLocker } from './locker'

const { events, fails, notifiers, step, fakeLocker } = vi.hoisted(() => {
  const events: string[] = []
  /** Steps that throw, by the name they are recorded under. */
  const fails = new Set<string>()
  /** How many notifiers were made: a driver's notifier is named by its place in that order. */
  const notifiers = { made: 0 }

  function step(name: string) {
    events.push(name)
    if (fails.has(name)) {
      throw new Error(`${name} failed`)
    }
  }

  /** A locker that records, in order, when its locks are taken and released. */
  function fakeLocker(driver: string) {
    return {
      newLock: () => ({
        lock: async () => step(`lock ${driver}`),
        unlock: async () => step(`unlock ${driver}`),
      }),
    }
  }

  return { events, fails, notifiers, step, fakeLocker }
})

// The stores behind the lockers: each fake names the driver that asked for it.
vi.mock('@internal/database', () => ({ PubSub: {} }))
vi.mock('./lockers/postgres-locker', () => ({
  LockNotifier: class {
    private readonly name = `notifier ${++notifiers.made}`
    async start() {
      step(`start ${this.name}`)
    }
    async stop() {
      step(`stop ${this.name}`)
    }
  },
  PgLocker: class {
    newLock = fakeLocker('postgres').newLock
  },
}))
vi.mock('./lockers/s3-locker', () => ({
  S3Locker: class {
    newLock = fakeLocker('s3').newLock
  },
}))

const s3Agents = {} as Parameters<typeof TusLocker.start>[1]
const request = { tenantId: 'tenant-a' } as unknown as LockRequest

describe('TusLocker', () => {
  beforeEach(() => {
    events.length = 0
    fails.clear()
    notifiers.made = 0
  })

  it.each<[TusLockDriverName[], TusLockDriverName[]]>([
    [['postgres'], ['postgres']],
    [['s3'], ['s3']],
    [
      ['postgres', 's3'],
      ['s3', 'postgres'],
    ],
    [
      ['s3', 'postgres'],
      ['s3', 'postgres'],
    ],
  ])('takes the locks of %j in one fixed order', async (names, order) => {
    const locker = await TusLocker.start(names, s3Agents)
    events.length = 0

    const lock = locker.forRequest(request).newLock('upload-1')
    await lock.lock(new AbortController().signal, () => {})
    await lock.unlock()

    expect(events).toEqual([
      ...order.map((name) => `lock ${name}`),
      ...order.toReversed().map((name) => `unlock ${name}`),
    ])
  })

  it('closes the drivers that started when another one cannot start', async () => {
    // `s3` starts first and `postgres` second, each with a notifier of its own.
    fails.add('start notifier 2')

    await expect(TusLocker.start(['postgres', 's3'], s3Agents)).rejects.toThrow(
      'start notifier 2 failed'
    )

    expect(events).toEqual(['start notifier 1', 'start notifier 2', 'stop notifier 1'])
  })

  it('closes every driver, and then fails with the first one that could not close', async () => {
    fails.add('stop notifier 1')
    const locker = await TusLocker.start(['s3', 'postgres'], s3Agents)
    events.length = 0

    await expect(locker.close()).rejects.toThrow('stop notifier 1 failed')

    expect(events).toEqual(['stop notifier 1', 'stop notifier 2'])
  })
})
