import {
  DeleteObjectCommand,
  DeleteObjectsCommand,
  GetObjectCommand,
  ListObjectsV2Command,
  PutObjectCommand,
  S3Client,
} from '@aws-sdk/client-s3'
import { ErrorCode } from '@internal/errors'
import type { PubSubAdapter } from '@internal/pubsub'
import { LockNotifier } from './postgres-locker'
import { S3Locker } from './s3-locker'

class FakePubSub implements PubSubAdapter {
  async start() {}
  async publish() {}
  async subscribe() {}
  async unsubscribe() {}
  async close() {}
  on(): this {
    return this
  }
}

interface StoredLock {
  body: string
  etag: string
}

interface HarnessHooks {
  onAcquirePut?: (commit: () => { ETag: string }) => Promise<{ ETag: string }>
  onRenewalPut?: (ctx: {
    writeIndex: number
    abortSignal?: AbortSignal
    commit: () => { ETag: string }
  }) => Promise<{ ETag: string }>
  onGet?: (ctx: {
    callIndex: number
    abortSignal?: AbortSignal
    stored: StoredLock | null
  }) => Promise<StoredLock | null>
}

function s3Error(name: string, httpStatusCode?: number) {
  return Object.assign(new Error(name), {
    name,
    ...(httpStatusCode !== undefined ? { $metadata: { httpStatusCode } } : {}),
  })
}

function createGate() {
  const started = Promise.withResolvers<void>()
  const release = Promise.withResolvers<void>()
  return {
    started: started.promise,
    release: () => release.resolve(),
    fail: (error: unknown) => release.reject(error),
    wait: async () => {
      started.resolve()
      await release.promise
    },
  }
}

function getAbortSignal(requestOptions: unknown): AbortSignal | undefined {
  if (
    typeof requestOptions !== 'object' ||
    requestOptions === null ||
    !('abortSignal' in requestOptions)
  ) {
    return undefined
  }
  return requestOptions.abortSignal instanceof AbortSignal ? requestOptions.abortSignal : undefined
}

describe('S3Lock renewal scheduling', () => {
  const cleanups: Array<() => Promise<void> | void> = []

  function createHarness(hooks?: HarnessHooks) {
    const s3Client = new S3Client({
      region: 'us-east-1',
      credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
    })
    cleanups.push(() => s3Client.destroy())

    const notifier = new LockNotifier(new FakePubSub())
    const logger = { log: vi.fn(), warn: vi.fn(), error: vi.fn() }
    let stored: StoredLock | null = null
    let acquisitions = 0
    let renewalWrites = 0
    let getCalls = 0
    let deleteCalls = 0
    const renewalIfMatches: Array<string | undefined> = []

    vi.spyOn(s3Client, 'send').mockImplementation(
      async (command: unknown, requestOptions?: unknown) => {
        const abortSignal = getAbortSignal(requestOptions)
        if (abortSignal?.aborted) {
          throw s3Error('AbortError')
        }

        if (command instanceof PutObjectCommand) {
          if (command.input.IfNoneMatch === '*') {
            const commit = () => {
              stored = {
                body: String(command.input.Body),
                etag: acquisitions++ === 0 ? 'etag-0' : 'successor-etag',
              }
              return { ETag: stored.etag }
            }
            return hooks?.onAcquirePut ? hooks.onAcquirePut(commit) : commit()
          }

          const writeIndex = ++renewalWrites
          renewalIfMatches.push(command.input.IfMatch)
          const commit = () => {
            if (!stored || command.input.IfMatch !== stored.etag) {
              throw s3Error('PreconditionFailed', 412)
            }
            stored = { body: String(command.input.Body), etag: `etag-${writeIndex}` }
            return { ETag: stored.etag }
          }
          return hooks?.onRenewalPut
            ? hooks.onRenewalPut({ writeIndex, abortSignal, commit })
            : commit()
        }

        if (command instanceof GetObjectCommand) {
          const callIndex = ++getCalls
          const current = hooks?.onGet
            ? await hooks.onGet({ callIndex, abortSignal, stored })
            : stored
          if (!current) throw s3Error('NoSuchKey', 404)
          return { ETag: current.etag, Body: { transformToString: async () => current.body } }
        }

        if (command instanceof ListObjectsV2Command) {
          return { Contents: [{ Key: 'tus-locks/upload-id.lock' }] }
        }

        if (command instanceof DeleteObjectsCommand) {
          stored = null
          return {}
        }

        if (command instanceof DeleteObjectCommand) {
          deleteCalls++
          if (command.input.IfMatch && command.input.IfMatch !== stored?.etag) {
            throw s3Error('PreconditionFailed', 412)
          }
          stored = null
          return {}
        }

        throw new Error(`Unexpected command: ${String(command)}`)
      }
    )

    const locker = new S3Locker({
      s3Client,
      bucket: 'locks',
      notifier,
      lockTtlMs: 30_000,
      renewalIntervalMs: 10_000,
      logger,
    })

    const newLock = (id = 'upload-id') => {
      const lock = locker.newLock(id)
      cleanups.push(() => lock.unlock())
      return lock
    }

    const acquire = async (id = 'upload-id', cancelReq = vi.fn()) => {
      const controller = new AbortController()
      const lock = newLock(id)
      const acquiredAt = Date.now()
      await lock.lock(controller.signal, cancelReq)
      return { lock, controller, cancelReq, acquiredAt }
    }

    return {
      locker,
      notifier,
      logger,
      newLock,
      acquire,
      getStored: () => stored,
      storedExpiresAt: () =>
        stored ? (JSON.parse(stored.body) as { expiresAt: number }).expiresAt : undefined,
      setStored: (next: StoredLock | null) => {
        stored = next
      },
      getRenewalWrites: () => renewalWrites,
      getGetCalls: () => getCalls,
      getDeleteCalls: () => deleteCalls,
      renewalIfMatches,
    }
  }

  async function holdFirstRenewalAckAt(delayMs: number, onGet?: HarnessHooks['onGet']) {
    const firstAck = createGate()
    const harness = createHarness({
      onGet,
      onRenewalPut: async ({ writeIndex, commit }) => {
        const result = commit()
        if (writeIndex === 1) await firstAck.wait()
        return result
      },
    })
    const { acquiredAt, cancelReq, lock } = await harness.acquire()
    await vi.advanceTimersByTimeAsync(10_000)
    await firstAck.started
    if (delayMs > 0) await vi.advanceTimersByTimeAsync(delayMs)
    return { harness, acquiredAt, cancelReq, firstAck, lock }
  }

  beforeEach(() => {
    vi.useFakeTimers()
    vi.setSystemTime(new Date('2026-01-01T00:00:00.000Z'))
  })

  afterEach(async () => {
    while (cleanups.length > 0) {
      await cleanups.pop()?.()
    }
    vi.useRealTimers()
  })

  it('preserves the successor when the previous renewal committed but its reply is late', async () => {
    const { harness, firstAck, lock } = await holdFirstRenewalAckAt(30_001)
    const successor = await harness.acquire()
    const replacement = harness.getStored()

    await lock.unlock()
    firstAck.release()
    await vi.advanceTimersByTimeAsync(0)

    expect(harness.getStored()).toEqual(replacement)
    await successor.lock.unlock()
    expect(harness.getStored()).toBeNull()
  })

  it('leaves a successor lease intact when the expired holder unlocks', async () => {
    const harness = createHarness()
    const { lock, controller } = await harness.acquire()
    controller.abort()
    await vi.advanceTimersByTimeAsync(30_001)
    const successor = await harness.acquire()
    const replacement = harness.getStored()

    await lock.unlock()
    expect(harness.getStored()).toEqual(replacement)
    await successor.lock.unlock()
    expect(harness.getStored()).toBeNull()
  })

  it('preserves a new lease installed after cleanup read the expired one', async () => {
    const read = createGate()
    const harness = createHarness({
      onGet: async ({ stored }) => {
        await read.wait()
        return stored
      },
    })
    const { controller } = await harness.acquire()
    controller.abort()
    await vi.advanceTimersByTimeAsync(30_001)
    const cleanup = harness.locker.cleanupZombieLocks()
    await read.started
    await harness.acquire()
    const replacement = harness.getStored()
    read.release()
    await cleanup

    expect(harness.getStored()).toEqual(replacement)
  })

  it('cancels instead of renewing another holder of the same upload', async () => {
    const harness = createHarness()
    const { cancelReq } = await harness.acquire()
    const replacement = {
      body: JSON.stringify({
        lockId: 'upload-id',
        ownerId: 'successor',
        expiresAt: Date.now() + 30_000,
      }),
      etag: 'successor-etag',
    }
    harness.setStored(replacement)

    await vi.advanceTimersByTimeAsync(10_000)
    expect(harness.getStored()).toEqual(replacement)
    expect(cancelReq).toHaveBeenCalledTimes(1)
  })

  it('prevents overlapping renewals while lease is live and catches up immediately after slow acknowledgement', async () => {
    const { harness, acquiredAt, cancelReq, firstAck } = await holdFirstRenewalAckAt(10_200)

    expect(harness.storedExpiresAt()).toBe(acquiredAt + 40_000)
    expect(harness.getRenewalWrites()).toBe(1)
    expect(harness.getGetCalls()).toBe(1)
    expect(cancelReq).not.toHaveBeenCalled()

    firstAck.release()
    await vi.advanceTimersByTimeAsync(0)

    expect(harness.getRenewalWrites()).toBe(2)
    expect(harness.renewalIfMatches).toEqual(['etag-0', 'etag-1'])
    expect(harness.storedExpiresAt()).toBe(acquiredAt + 50_200)
    expect(cancelReq).not.toHaveBeenCalled()

    await vi.advanceTimersByTimeAsync(9_999)
    expect(harness.getRenewalWrites()).toBe(2)
    await vi.advanceTimersByTimeAsync(1)
    expect(harness.getRenewalWrites()).toBe(3)
    expect(harness.renewalIfMatches).toEqual(['etag-0', 'etag-1', 'etag-2'])
    expect(cancelReq).not.toHaveBeenCalled()
  })

  it('cancels fail-closed and aborts the in-flight renewal when a stalled renewal misses the lease deadline', async () => {
    const getGate = createGate()
    let observedSignal: AbortSignal | undefined
    const harness = createHarness({
      onGet: async ({ abortSignal }) => {
        observedSignal = abortSignal
        await getGate.wait()
        return harness.getStored()
      },
    })
    const { cancelReq } = await harness.acquire()

    await vi.advanceTimersByTimeAsync(10_000)
    await getGate.started
    expect(observedSignal?.aborted).toBe(false)

    await vi.advanceTimersByTimeAsync(19_999)
    expect(cancelReq).not.toHaveBeenCalled()

    await vi.advanceTimersByTimeAsync(1)
    expect(cancelReq).toHaveBeenCalledTimes(1)
    expect(observedSignal?.aborted).toBe(true)
    expect(harness.logger.warn).toHaveBeenCalledWith(
      'S3 lock lease expired before renewal completed'
    )

    const replacement = {
      body: JSON.stringify({
        lockId: 'upload-id',
        ownerId: 'replacement-owner',
        expiresAt: Date.now() + 30_000,
      }),
      etag: 'replacement-etag',
    }
    harness.setStored(replacement)
    getGate.release()
    await vi.advanceTimersByTimeAsync(30_000)

    expect(cancelReq).toHaveBeenCalledTimes(1)
    expect(harness.getRenewalWrites()).toBe(0)
    expect(harness.getStored()).toEqual(replacement)
  })

  it('rejects acquisition with LockTimeout when the initial lease is already expired on response', async () => {
    const acquireGate = createGate()
    const harness = createHarness({
      onAcquirePut: async (commit) => {
        const result = commit()
        await acquireGate.wait()
        return result
      },
    })
    const cancelReq = vi.fn()
    const lockPromise = harness.newLock().lock(new AbortController().signal, cancelReq)
    const lockAssertion = expect(lockPromise).rejects.toMatchObject({ code: ErrorCode.LockTimeout })

    await acquireGate.started
    await vi.advanceTimersByTimeAsync(30_000)
    acquireGate.release()
    await lockAssertion

    expect(harness.getDeleteCalls()).toBe(0)
    await vi.advanceTimersByTimeAsync(60_000)
    expect(harness.getGetCalls()).toBe(0)
    expect(cancelReq).not.toHaveBeenCalled()
  })

  it('returns false from acquireLock when the initial lease expires monotonically during a clock rollback', async () => {
    const acquireGate = createGate()
    const harness = createHarness({
      onAcquirePut: async (commit) => {
        const result = commit()
        await acquireGate.wait()
        return result
      },
    })
    const acquiredAt = Date.now()
    const acquirePromise = harness.locker.acquireLock('upload-id', new AbortController().signal)

    await acquireGate.started
    await vi.advanceTimersByTimeAsync(30_000)
    vi.setSystemTime(acquiredAt + 1_000)
    acquireGate.release()

    await expect(acquirePromise).resolves.toBe(false)
    expect(harness.getDeleteCalls()).toBe(0)
  })

  it('logs safe error summary without upload key, cancels once, and stops renewing when renewal throws', async () => {
    const accessDenied = Object.assign(
      new Error(
        'User is not authorized to perform: s3:GetObject on resource: arn:aws:s3:::locks/tus-locks/tenant/bucket/secret-object/v1.lock'
      ),
      {
        name: 'AccessDenied',
        Key: 'tus-locks/tenant/bucket/secret-object/v1.lock',
        Resource: '/locks/tus-locks/tenant/bucket/secret-object/v1.lock',
        $metadata: { httpStatusCode: 403 },
      }
    )
    const harness = createHarness({
      onGet: async () => {
        throw accessDenied
      },
    })
    const { cancelReq } = await harness.acquire('tenant/bucket/secret-object/v1')

    await vi.advanceTimersByTimeAsync(10_000)
    expect(cancelReq).toHaveBeenCalledTimes(1)
    expect(harness.logger.error).toHaveBeenCalledWith(
      'Failed to renew S3 lock:',
      'AccessDenied (HTTP 403)'
    )
    const logged = JSON.stringify(harness.logger.error.mock.calls)
    expect(logged).not.toContain('secret-object')
    expect(logged).not.toContain('arn:aws:s3')

    await vi.advanceTimersByTimeAsync(60_000)
    expect(cancelReq).toHaveBeenCalledTimes(1)
    expect(harness.getGetCalls()).toBe(1)
  })

  it('fails closed without issuing GET when renewal fires past the confirmed lease deadline', async () => {
    const harness = createHarness()
    const { acquiredAt, cancelReq } = await harness.acquire()

    vi.setSystemTime(acquiredAt + 35_000)
    await vi.advanceTimersByTimeAsync(10_000)

    expect(harness.getGetCalls()).toBe(0)
    expect(harness.getRenewalWrites()).toBe(0)
    expect(cancelReq).toHaveBeenCalledTimes(1)

    await vi.advanceTimersByTimeAsync(60_000)
    expect(cancelReq).toHaveBeenCalledTimes(1)
  })

  it('fails closed without issuing PUT when renewal GET resumes past the previous lease deadline', async () => {
    const getGate = createGate()
    const harness = createHarness({
      onGet: async () => {
        await getGate.wait()
        return harness.getStored()
      },
    })
    const { acquiredAt, cancelReq } = await harness.acquire()

    await vi.advanceTimersByTimeAsync(10_000)
    await getGate.started
    vi.setSystemTime(acquiredAt + 30_001)
    getGate.release()
    await vi.advanceTimersByTimeAsync(0)

    expect(harness.getRenewalWrites()).toBe(0)
    expect(cancelReq).toHaveBeenCalledTimes(1)
    await vi.advanceTimersByTimeAsync(60_000)
    expect(cancelReq).toHaveBeenCalledTimes(1)
  })

  it('fails closed when renewal PUT acknowledgement arrives past the previous lease deadline', async () => {
    const { harness, acquiredAt, cancelReq, firstAck } = await holdFirstRenewalAckAt(0)

    vi.setSystemTime(acquiredAt + 30_001)
    firstAck.release()
    await vi.advanceTimersByTimeAsync(0)

    expect(cancelReq).toHaveBeenCalledTimes(1)
    expect(harness.getRenewalWrites()).toBe(1)
    await vi.advanceTimersByTimeAsync(60_000)
    expect(cancelReq).toHaveBeenCalledTimes(1)
  })

  it.each([
    { label: 'regressive stored expiry', wallTimeOffsetMs: 4_000 },
    { label: 'insufficient monotonic headroom', wallTimeOffsetMs: 11_000 },
  ])('fails closed during catch-up rollback ($label)', async ({ wallTimeOffsetMs }) => {
    const { harness, acquiredAt, cancelReq, firstAck } = await holdFirstRenewalAckAt(19_000)

    vi.setSystemTime(acquiredAt + wallTimeOffsetMs)
    firstAck.release()
    await vi.advanceTimersByTimeAsync(0)

    expect(harness.getRenewalWrites()).toBe(1)
    expect(harness.storedExpiresAt()).toBe(acquiredAt + 40_000)
    expect(cancelReq).toHaveBeenCalledTimes(1)

    vi.setSystemTime(acquiredAt + 29_000)
    await vi.advanceTimersByTimeAsync(60_000)
    expect(cancelReq).toHaveBeenCalledTimes(1)
    expect(harness.getRenewalWrites()).toBe(1)
  })

  it('bounds the local watchdog to the stored lease after a small rollback during catch-up PUT', async () => {
    const thirdGet = createGate()
    let thirdGetSignal: AbortSignal | undefined
    const { harness, acquiredAt, cancelReq, firstAck } = await holdFirstRenewalAckAt(
      19_000,
      async ({ callIndex, abortSignal, stored }) => {
        if (callIndex === 3) {
          thirdGetSignal = abortSignal
          await thirdGet.wait()
        }
        return stored
      }
    )

    vi.setSystemTime(acquiredAt + 25_000)
    firstAck.release()
    await vi.advanceTimersByTimeAsync(0)
    expect(harness.getRenewalWrites()).toBe(2)
    expect(harness.storedExpiresAt()).toBe(acquiredAt + 55_000)

    vi.setSystemTime(acquiredAt + 29_000)
    await vi.advanceTimersByTimeAsync(6_000)
    await thirdGet.started

    await vi.advanceTimersByTimeAsync(19_999)
    expect(cancelReq).not.toHaveBeenCalled()
    await vi.advanceTimersByTimeAsync(1)
    expect(cancelReq).toHaveBeenCalledTimes(1)
    expect(thirdGetSignal?.aborted).toBe(true)

    thirdGet.release()
    await vi.advanceTimersByTimeAsync(60_000)
    expect(cancelReq).toHaveBeenCalledTimes(1)
  })

  it('logs safe error summary when cancelReq rejects and still cancels on lease loss', async () => {
    const harness = createHarness()
    const cancelReq = vi
      .fn<() => Promise<void>>()
      .mockRejectedValueOnce(new Error('failed to cancel tenant/bucket/secret-object/v1'))
      .mockResolvedValueOnce(undefined)
    await harness.acquire('tenant/bucket/secret-object/v1', cancelReq)

    harness.notifier.handler({ id: 'tenant/bucket/secret-object/v1' })
    await vi.advanceTimersByTimeAsync(0)
    expect(cancelReq).toHaveBeenCalledTimes(1)
    expect(harness.logger.error).toHaveBeenCalledWith(
      'Failed to cancel request for S3 lock:',
      'Error'
    )
    expect(JSON.stringify(harness.logger.error.mock.calls)).not.toContain('secret-object')

    harness.setStored(null)
    await vi.advanceTimersByTimeAsync(10_000)
    expect(cancelReq).toHaveBeenCalledTimes(2)
    await vi.advanceTimersByTimeAsync(60_000)
    expect(cancelReq).toHaveBeenCalledTimes(2)
  })

  it.each([
    { label: 'unlock with conflict/deleted lock', mode: 'unlock', rejectWith: undefined },
    {
      label: 'unlock with thrown S3 error',
      mode: 'unlock',
      rejectWith: new Error('transient s3 error'),
    },
    { label: 'stopSignal abort', mode: 'abort', rejectWith: undefined },
  ] as const)(
    'ignores in-flight renewal and aborts its S3 request after $label',
    async ({ mode, rejectWith }) => {
      const putGate = createGate()
      let observedSignal: AbortSignal | undefined
      const harness = createHarness({
        onRenewalPut: async ({ abortSignal, commit }) => {
          observedSignal = abortSignal
          await putGate.wait()
          return commit()
        },
      })
      const { lock, controller, cancelReq } = await harness.acquire()

      await vi.advanceTimersByTimeAsync(10_000)
      await putGate.started
      expect(observedSignal?.aborted).toBe(false)

      if (mode === 'unlock') await lock.unlock()
      else controller.abort()
      expect(observedSignal?.aborted).toBe(true)

      if (rejectWith) putGate.fail(rejectWith)
      else putGate.release()
      await vi.advanceTimersByTimeAsync(60_000)

      expect(harness.getRenewalWrites()).toBe(1)
      expect(cancelReq).not.toHaveBeenCalled()
      expect(harness.logger.warn).not.toHaveBeenCalled()
      expect(harness.logger.error).not.toHaveBeenCalled()

      if (mode === 'abort') {
        await lock.unlock()
        expect(harness.getStored()).toBeNull()
      }
    }
  )
})
