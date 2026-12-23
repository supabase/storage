import type { TusLockDriver } from '../../../config'
import type { LockRequest } from './lock-drivers/driver'
import { TusLocker } from './locker'

const { events, failsToStart, failsToClose, fakeDriver } = vi.hoisted(() => {
  const events: string[] = []
  const failsToStart = new Set<string>()
  const failsToClose = new Set<string>()

  /** Stands in for a driver class: it records what is asked of it, in order. */
  function fakeDriver(name: string) {
    return {
      async start() {
        events.push(`start ${name}`)
        if (failsToStart.has(name)) {
          throw new Error(`${name} cannot start`)
        }
        return {
          forRequest: () => ({
            newLock: () => ({
              lock: async () => void events.push(`lock ${name}`),
              unlock: async () => void events.push(`unlock ${name}`),
            }),
          }),
          async close() {
            events.push(`close ${name}`)
            if (failsToClose.has(name)) {
              throw new Error(`${name} cannot close`)
            }
          },
        }
      },
    }
  }

  return { events, failsToStart, failsToClose, fakeDriver }
})

vi.mock('./lock-drivers/dynamodb', () => ({ DynamoLockDriver: fakeDriver('dynamodb') }))
vi.mock('./lock-drivers/postgres-v2', () => ({ PostgresV2LockDriver: fakeDriver('postgres-v2') }))
vi.mock('./lock-drivers/s3', () => ({ S3LockDriver: fakeDriver('s3') }))
vi.mock('./lock-drivers/postgres', () => ({ PostgresLockDriver: fakeDriver('postgres') }))

const s3Agents = {} as Parameters<typeof TusLocker.start>[1]
const request = { tenantId: 'tenant-a', abort: () => {} } as unknown as LockRequest

async function lockAndUnlock(locker: TusLocker) {
  const lock = locker.forRequest(request).newLock('upload-1')
  await lock.lock(new AbortController().signal, () => {})
  await lock.unlock()
}

describe('TusLocker', () => {
  beforeEach(() => {
    events.length = 0
    failsToStart.clear()
    failsToClose.clear()
  })

  it.each<[TusLockDriver[], TusLockDriver[]]>([
    [['postgres'], ['postgres']],
    [['dynamodb'], ['dynamodb']],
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

    await lockAndUnlock(locker)

    expect(events).toEqual([
      ...order.map((name) => `start ${name}`),
      ...order.map((name) => `lock ${name}`),
      ...order.toReversed().map((name) => `unlock ${name}`),
    ])
  })

  it('closes the drivers that started when another one cannot start', async () => {
    failsToStart.add('s3')

    await expect(TusLocker.start(['postgres', 's3', 'dynamodb'], s3Agents)).rejects.toThrow(
      's3 cannot start'
    )

    expect(events).toEqual(['start dynamodb', 'start s3', 'close dynamodb'])
  })

  it('closes every driver, and then fails with the first one that could not close', async () => {
    failsToClose.add('dynamodb')
    const locker = await TusLocker.start(['dynamodb', 'postgres'], s3Agents)
    events.length = 0

    await expect(locker.close()).rejects.toThrow('dynamodb cannot close')

    expect(events).toEqual(['close dynamodb', 'close postgres'])
  })
})
