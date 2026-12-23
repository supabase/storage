import type { TusLockDriverName } from '../../../config'
import { type LockRequest, TusLocker } from './locker'

const { events, fails, fakeLocker } = vi.hoisted(() => {
  const events: string[] = []
  /** Steps that throw, by the name they are recorded under. */
  const fails = new Set<string>()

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

  return { events, fails, fakeLocker }
})

// The stores behind the lockers: each fake names the driver that asked for it.
vi.mock('@internal/database', () => ({ PubSub: {} }))
vi.mock('@internal/metastore/instance', () => ({
  getDynamoMetastore: async () => {
    events.push('start dynamodb')
    if (fails.has('start dynamodb')) {
      throw new Error('start dynamodb failed')
    }
    return { collection: () => 'dynamodb' }
  },
  postgresMetastores: {
    start: async () => {
      events.push('start postgres-v2')
      if (fails.has('start postgres-v2')) {
        throw new Error('start postgres-v2 failed')
      }
    },
  },
}))
vi.mock('./lockers/metastore-locker', () => ({
  locksPerTenant: () => 'postgres-v2',
  MetastoreLocker: class {
    private readonly driver: string
    constructor(options: { locks: string }) {
      this.driver = options.locks
    }
    forRequest() {
      return fakeLocker(this.driver)
    }
    async close() {
      events.push(`close ${this.driver}`)
      if (fails.has(`close ${this.driver}`)) {
        throw new Error(`close ${this.driver} failed`)
      }
    }
  },
}))
vi.mock('./lockers/postgres-locker', () => ({
  LockNotifier: class {
    async start() {}
    async stop() {
      events.push('stop notifier')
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
/** Whether the tenant of `request` has run the migration that creates the lock table. */
const hasMigration = vi.fn(async (_name: string) => true)
const request = {
  tenantId: 'tenant-a',
  db: { hasMigration },
  abort: () => {},
} as unknown as LockRequest

describe('TusLocker', () => {
  beforeEach(() => {
    events.length = 0
    fails.clear()
    hasMigration.mockReset().mockResolvedValue(true)
  })

  it.each<[TusLockDriverName[], TusLockDriverName[]]>([
    [['postgres'], ['postgres']],
    [['s3'], ['s3']],
    [['dynamodb'], ['dynamodb']],
    [['postgres-v2'], ['postgres-v2']],
    [
      ['postgres', 'dynamodb'],
      ['dynamodb', 'postgres'],
    ],
    [
      ['dynamodb', 'postgres'],
      ['dynamodb', 'postgres'],
    ],
    [
      ['postgres', 'postgres-v2'],
      ['postgres-v2', 'postgres'],
    ],
    [
      ['postgres-v2', 'dynamodb'],
      ['dynamodb', 'postgres-v2'],
    ],
    [
      ['postgres', 's3', 'postgres-v2', 'dynamodb'],
      ['dynamodb', 'postgres-v2', 's3', 'postgres'],
    ],
  ])('takes the locks of %j in one fixed order', async (names, order) => {
    const locker = await TusLocker.start(names, s3Agents)
    events.length = 0

    const lock = (await locker.forRequest(request)).newLock('upload-1')
    await lock.lock(new AbortController().signal, () => {})
    await lock.unlock()

    expect(events).toEqual([
      ...order.map((name) => `lock ${name}`),
      ...order.toReversed().map((name) => `unlock ${name}`),
    ])
  })

  it.each<[TusLockDriverName[], TusLockDriverName[]]>([
    [['postgres', 'postgres-v2'], ['postgres']],
    [['postgres-v2', 'dynamodb'], ['dynamodb']],
    [
      ['postgres', 's3', 'postgres-v2'],
      ['s3', 'postgres'],
    ],
  ])(
    'leaves postgres-v2 out of %j for a tenant that has no lock table yet',
    async (names, order) => {
      hasMigration.mockResolvedValue(false)
      const locker = await TusLocker.start(names, s3Agents)
      events.length = 0

      const lock = (await locker.forRequest(request)).newLock('upload-1')
      await lock.lock(new AbortController().signal, () => {})
      await lock.unlock()

      expect(hasMigration).toHaveBeenCalledWith('tus-locks')
      expect(events).toEqual([
        ...order.map((name) => `lock ${name}`),
        ...order.toReversed().map((name) => `unlock ${name}`),
      ])
    }
  )

  it('keeps postgres-v2 when it is the only driver, which then refuses the tenant itself', async () => {
    hasMigration.mockResolvedValue(false)
    const locker = await TusLocker.start(['postgres-v2'], s3Agents)
    events.length = 0

    const lock = (await locker.forRequest(request)).newLock('upload-1')
    await lock.lock(new AbortController().signal, () => {})

    expect(hasMigration).not.toHaveBeenCalled()
    expect(events).toEqual(['lock postgres-v2'])
  })

  it('closes the drivers that started when another one cannot start', async () => {
    fails.add('start postgres-v2')

    await expect(
      TusLocker.start(['postgres', 'postgres-v2', 'dynamodb'], s3Agents)
    ).rejects.toThrow('start postgres-v2 failed')

    // `postgres` comes after the one that failed, so it was never started.
    expect(events).toEqual(['start dynamodb', 'start postgres-v2', 'close dynamodb'])
  })

  it('closes every driver, and then fails with the first one that could not close', async () => {
    fails.add('close dynamodb')
    const locker = await TusLocker.start(['dynamodb', 'postgres'], s3Agents)
    events.length = 0

    await expect(locker.close()).rejects.toThrow('close dynamodb failed')

    expect(events).toEqual(['close dynamodb', 'stop notifier'])
  })
})
