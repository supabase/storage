import { ERRORS } from '@internal/errors'
import {
  queueJobCompleted,
  queueJobRetryFailed,
  queueJobRunTime,
  queueJobScheduled,
  queueJobSchedulingTime,
  queueJobSyncInvocations,
  queueJobWaitTime,
} from '@internal/monitoring/metrics'
import { vi } from 'vitest'
import type { BatchResult, ConsumeCall, Message, ProduceCall } from './manager'
import { DELIVER_AFTER_HEADER, InlineCascadeError, PartialSendError } from './manager'

vi.mock('@internal/database', () => ({
  getTenantConfig: vi.fn(),
}))

// Without an OTel SDK registered, every no-op counter is ONE shared singleton — spying on
// `queueJobCompleted.add` would also observe `queueJobScheduled.add`. Distinct plain objects
// keep the per-metric assertions honest.
vi.mock('@internal/monitoring/metrics', async (importOriginal) => ({
  ...(await importOriginal<object>()),
  queueJobScheduled: { add: vi.fn() },
  queueJobSchedulingTime: { record: vi.fn() },
  queueJobCompleted: { add: vi.fn() },
  queueJobRetryFailed: { add: vi.fn() },
  queueJobRunTime: { record: vi.fn() },
  queueJobWaitTime: { record: vi.fn() },
  queueJobSyncInvocations: { add: vi.fn() },
}))

import { getTenantConfig } from '@internal/database'
import { getConfig, mergeConfig } from '../../config'
import { SYSTEM_TENANT_REF } from './constants'
import {
  completionLog,
  isSyncDispatch,
  observeSyncInvocation,
  SYNC_DISPATCH_HEADER,
  schedulingMetrics,
  syncFallback,
  syncModeGuard,
  tenantDisableEvents,
} from './middleware'

function makeCall(messageCount = 1): ProduceCall {
  return {
    queue: 'test-event',
    messages: Array.from({ length: messageCount }, () => ({ data: {} })),
  } as unknown as ProduceCall
}

// `QueueMiddleware` is a union (bare handler middleware | {handle?, produce?}); narrow to the
// produce stage schedulingMetrics always declares.
function produceStage() {
  const mw = schedulingMetrics()
  if (typeof mw === 'function' || mw.produce === undefined) {
    throw new Error('schedulingMetrics is expected to declare a produce middleware')
  }
  return mw.produce
}

function consumeStage() {
  const mw = schedulingMetrics()
  if (typeof mw === 'function' || mw.consume === undefined) {
    throw new Error('schedulingMetrics is expected to declare a consume middleware')
  }
  return mw.consume
}

const consumeCall = { queue: 'test-event', messages: [] } as unknown as ConsumeCall

/** A `BatchResult` with `ok` successes and one failure per listed delivery attempt. */
function batchResult(ok: number, failedAttempts: number[] = []): BatchResult {
  const failures = failedAttempts.map((attempt) => ({
    message: { attempt } as unknown as Message<unknown>,
    error: new Error('handler failed'),
  }))
  return {
    outcome: failures.length > 0 ? 'error' : 'ok',
    size: ok + failures.length,
    ok,
    released: 0,
    failures,
  }
}

describe('tenantDisableEvents', () => {
  function gateStage() {
    const mw = tenantDisableEvents()
    if (typeof mw === 'function' || mw.produce === undefined) {
      throw new Error('tenantDisableEvents is expected to declare a produce middleware')
    }
    return mw.produce
  }

  function makeTenantCall(refs: string[]): ProduceCall {
    return {
      queue: 'test-event',
      messages: refs.map((ref) => ({
        data: { tenant: { ref, host: `${ref}.local.test` } },
        headers: {},
      })),
      getQueue: () => ({ classes: [{ eventType: 'test-event' }] }),
    } as unknown as ProduceCall
  }

  beforeEach(() => {
    getConfig({ reload: true })
    mergeConfig({ isMultitenant: true })
  })

  afterEach(() => {
    vi.clearAllMocks()
    getConfig({ reload: true })
  })

  it('drops messages for tenants that no longer exist instead of failing the produce', async () => {
    vi.mocked(getTenantConfig).mockImplementation(async (ref) => {
      if (ref === 'tenant-gone') throw ERRORS.MissingTenantConfig(ref)
      return { disableEvents: [] } as never
    })
    const next = vi.fn().mockResolvedValue(undefined)

    await gateStage()(next)(makeTenantCall(['tenant-gone', 'tenant-a']))

    expect(next).toHaveBeenCalledTimes(1)
    const forwarded = next.mock.calls[0][0] as ProduceCall
    expect(forwarded.messages).toHaveLength(1)
    expect((forwarded.messages[0].data as { tenant: { ref: string } }).tenant.ref).toBe('tenant-a')
  })

  it('resolves without producing when every message belongs to a missing tenant', async () => {
    vi.mocked(getTenantConfig).mockRejectedValue(ERRORS.MissingTenantConfig('tenant-gone'))
    const next = vi.fn().mockResolvedValue(undefined)

    await expect(gateStage()(next)(makeTenantCall(['tenant-gone']))).resolves.toBeUndefined()

    expect(next).not.toHaveBeenCalled()
  })

  it("looks each distinct tenant up once and drops only the disabling tenant's messages", async () => {
    vi.mocked(getTenantConfig).mockImplementation(
      async (ref) => ({ disableEvents: ref === 'tenant-b' ? ['test-event'] : [] }) as never
    )
    const next = vi.fn().mockResolvedValue(undefined)

    await gateStage()(next)(makeTenantCall(['tenant-a', 'tenant-b', 'tenant-a', 'tenant-b']))

    expect(getTenantConfig).toHaveBeenCalledTimes(2)
    const forwarded = next.mock.calls[0][0] as ProduceCall
    expect(
      forwarded.messages.map((m) => (m.data as { tenant: { ref: string } }).tenant.ref)
    ).toEqual(['tenant-a', 'tenant-a'])
  })

  it('looks tenants up concurrently', async () => {
    let inFlight = 0
    let peak = 0
    vi.mocked(getTenantConfig).mockImplementation(async () => {
      peak = Math.max(peak, ++inFlight)
      await new Promise((resolve) => setImmediate(resolve))
      inFlight--
      return { disableEvents: [] } as never
    })
    const refs = Array.from({ length: 50 }, (_, i) => `tenant-${i}`)

    await gateStage()(vi.fn().mockResolvedValue(undefined))(makeTenantCall(refs))

    expect(getTenantConfig).toHaveBeenCalledTimes(50)
    expect(peak).toBeGreaterThan(1)
    expect(peak).toBeLessThanOrEqual(20)
  })

  it('loads no tenant config for an event that declares no disable keys', async () => {
    const next = vi.fn().mockResolvedValue(undefined)
    const call = {
      ...makeTenantCall(['tenant-a', 'tenant-b']),
      getQueue: () => ({ classes: [{ eventType: 'test-event', disableKeys: () => [] }] }),
    } as unknown as ProduceCall

    await gateStage()(next)(call)

    expect(getTenantConfig).not.toHaveBeenCalled()
    expect(next).toHaveBeenCalledWith(call)
  })

  it('still propagates non-TenantNotFound errors from the tenant config lookup', async () => {
    vi.mocked(getTenantConfig).mockRejectedValue(new Error('db unreachable'))
    const next = vi.fn().mockResolvedValue(undefined)

    await expect(gateStage()(next)(makeTenantCall(['tenant-a']))).rejects.toThrow('db unreachable')

    expect(next).not.toHaveBeenCalled()
  })

  it('forwards or drops single-message sends according to default eventType and custom disableKeys', async () => {
    vi.mocked(getTenantConfig).mockImplementation(async (ref) => {
      if (ref === 'tenant-disabled-default') return { disableEvents: ['test-event'] } as never
      if (ref === 'tenant-disabled-scoped')
        return { disableEvents: ['Webhook:ObjectCreated:avatars/a.png'] } as never
      return { disableEvents: [] } as never
    })

    const nextAllowed = vi.fn().mockResolvedValue(undefined)
    const allowedCall = makeTenantCall(['tenant-ok'])
    await gateStage()(nextAllowed)(allowedCall)
    expect(nextAllowed).toHaveBeenCalledWith(allowedCall)

    const nextDroppedDefault = vi.fn().mockResolvedValue(undefined)
    await gateStage()(nextDroppedDefault)(makeTenantCall(['tenant-disabled-default']))
    expect(nextDroppedDefault).not.toHaveBeenCalled()

    const scopedQueue = () => ({
      classes: [
        {
          eventType: 'Webhook',
          disableKeys: () => ['Webhook', 'Webhook:ObjectCreated:avatars/a.png'],
        },
      ],
    })

    const nextDroppedScoped = vi.fn().mockResolvedValue(undefined)
    await gateStage()(nextDroppedScoped)({
      ...makeTenantCall(['tenant-disabled-scoped']),
      getQueue: scopedQueue,
    } as unknown as ProduceCall)
    expect(nextDroppedScoped).not.toHaveBeenCalled()

    const nextAllowedScoped = vi.fn().mockResolvedValue(undefined)
    const allowedScopedCall = {
      ...makeTenantCall(['tenant-ok']),
      getQueue: scopedQueue,
    } as unknown as ProduceCall
    await gateStage()(nextAllowedScoped)(allowedScopedCall)
    expect(nextAllowedScoped).toHaveBeenCalledWith(allowedScopedCall)
  })

  it('skips tenant lookup on single-message sends for system tenant or empty disableKeys', async () => {
    const nextSystem = vi.fn().mockResolvedValue(undefined)
    const systemCall = makeTenantCall([SYSTEM_TENANT_REF])
    await gateStage()(nextSystem)(systemCall)
    expect(nextSystem).toHaveBeenCalledWith(systemCall)

    const nextEmptyKeys = vi.fn().mockResolvedValue(undefined)
    const emptyKeysCall = {
      ...makeTenantCall(['tenant-a']),
      getQueue: () => ({ classes: [{ eventType: 'test-event', disableKeys: () => [] }] }),
    } as unknown as ProduceCall
    await gateStage()(nextEmptyKeys)(emptyKeysCall)
    expect(nextEmptyKeys).toHaveBeenCalledWith(emptyKeysCall)

    expect(getTenantConfig).not.toHaveBeenCalled()
  })
})

describe('schedulingMetrics', () => {
  afterEach(() => {
    vi.restoreAllMocks()
    // The metric mocks are module-level vi.fn()s — restore alone never clears their history.
    vi.clearAllMocks()
  })

  it('records queue scheduling duration from numeric monotonic timestamps', async () => {
    const recordSpy = vi.spyOn(queueJobSchedulingTime, 'record').mockImplementation(() => {})
    const addSpy = vi.spyOn(queueJobScheduled, 'add').mockImplementation(() => {})
    vi.spyOn(performance, 'now').mockReturnValueOnce(20).mockReturnValueOnce(26)
    const next = vi.fn().mockResolvedValue(undefined)

    await produceStage()(next)(makeCall(2))

    expect(recordSpy).toHaveBeenCalledWith(0.006, { name: 'test-event', adapter: 'pgboss' })
    expect(addSpy).toHaveBeenCalledWith(2, { name: 'test-event', adapter: 'pgboss' })
  })

  it('still records the duration when the produce fails, but counts nothing scheduled', async () => {
    const recordSpy = vi.spyOn(queueJobSchedulingTime, 'record').mockImplementation(() => {})
    const addSpy = vi.spyOn(queueJobScheduled, 'add').mockImplementation(() => {})
    vi.spyOn(performance, 'now').mockReturnValueOnce(20).mockReturnValueOnce(26)
    const next = vi.fn().mockRejectedValue(new Error('append failed'))

    await expect(produceStage()(next)(makeCall())).rejects.toThrow('append failed')

    expect(recordSpy).toHaveBeenCalledWith(0.006, { name: 'test-event', adapter: 'pgboss' })
    expect(addSpy).not.toHaveBeenCalled()
  })

  describe('consume', () => {
    it('records how long each first delivery waited, and skips redeliveries and in-process runs', async () => {
      vi.useFakeTimers({ now: 1_000_000 })
      try {
        const message = (fields: Partial<Message<unknown>>) =>
          ({ attempt: 1, timestamp: 1_000_000, headers: {}, ...fields }) as Message<unknown>
        const call = {
          queue: 'test-event',
          messages: [
            message({ timestamp: 1_000_000 - 2_500 }),
            // The backend's clock is slightly ahead of this process: never negative.
            message({ timestamp: 1_000_000 + 40 }),
            message({ attempt: 2, timestamp: 1_000_000 - 60_000 }),
            message({ timestamp: 1_000_000 - 9_000, headers: { [SYNC_DISPATCH_HEADER]: '1' } }),
            // Sent 10 minutes ago with a delay that ran out 1.5s ago: it waited 1.5s.
            message({
              timestamp: 1_000_000 - 600_000,
              headers: { [DELIVER_AFTER_HEADER]: String(1_000_000 - 1_500) },
            }),
          ],
        } as unknown as ConsumeCall

        await consumeStage()(vi.fn().mockResolvedValue(batchResult(5)))(call)

        const labels = { name: 'test-event', adapter: getConfig().queueAdapter }
        expect(vi.mocked(queueJobWaitTime.record).mock.calls).toEqual([
          [2.5, labels],
          [0, labels],
          [1.5, labels],
        ])
      } finally {
        vi.useRealTimers()
      }
    })

    it('counts handled messages into queue_job_completed and passes the result through', async () => {
      const result = batchResult(3)
      const next = vi.fn().mockResolvedValue(result)

      await expect(consumeStage()(next)(consumeCall)).resolves.toBe(result)

      expect(queueJobCompleted.add).toHaveBeenCalledWith(3, {
        name: 'test-event',
        adapter: 'pgboss',
      })
      expect(queueJobRetryFailed.add).not.toHaveBeenCalled()
    })

    it('counts every handler failure into queue_job_retry_failed and nothing into completed', async () => {
      const next = vi.fn().mockResolvedValue(batchResult(0, [2, 1]))

      await consumeStage()(next)(consumeCall)

      expect(queueJobCompleted.add).not.toHaveBeenCalled()
      expect(queueJobRetryFailed.add).toHaveBeenCalledWith(2, {
        name: 'test-event',
        adapter: 'pgboss',
      })
      expect(queueJobRunTime.record).toHaveBeenCalledWith(expect.any(Number), {
        name: 'test-event',
        adapter: 'pgboss',
        status: 'error',
      })
    })

    it('times the invocation and labels the duration with the batch outcome', async () => {
      vi.spyOn(performance, 'now').mockReturnValueOnce(20).mockReturnValueOnce(26)
      const next = vi.fn().mockResolvedValue(batchResult(1))

      await consumeStage()(next)(consumeCall)

      expect(queueJobRunTime.record).toHaveBeenCalledWith(0.006, {
        name: 'test-event',
        adapter: 'pgboss',
        status: 'ok',
      })
    })

    it('records both sides of a partially failed batch', async () => {
      const next = vi.fn().mockResolvedValue(batchResult(2, [1]))

      await consumeStage()(next)(consumeCall)

      expect(queueJobCompleted.add).toHaveBeenCalledWith(2, {
        name: 'test-event',
        adapter: 'pgboss',
      })
      expect(queueJobRetryFailed.add).toHaveBeenCalledWith(1, {
        name: 'test-event',
        adapter: 'pgboss',
      })
    })
  })
})

describe('isSyncDispatch', () => {
  it('is true only for a message stamped with the sync-dispatch header', () => {
    expect(SYNC_DISPATCH_HEADER).toBe('x-sync-dispatch')
    expect(isSyncDispatch({ headers: { [SYNC_DISPATCH_HEADER]: '1' } })).toBe(true)
    expect(isSyncDispatch({ headers: { 'x-sync-dispatch': '1', other: 'kept' } })).toBe(true)
  })

  it('is false for a message delivered from the queue', () => {
    expect(isSyncDispatch({})).toBe(false)
    expect(isSyncDispatch({ headers: {} })).toBe(false)
    expect(isSyncDispatch({ headers: { other: '1' } })).toBe(false)
    // Only the exact marker value counts.
    expect(isSyncDispatch({ headers: { [SYNC_DISPATCH_HEADER]: '0' } })).toBe(false)
    expect(isSyncDispatch({ headers: { [SYNC_DISPATCH_HEADER]: 'true' } })).toBe(false)
  })
})

type TestMessage = { data: unknown; key?: string; headers?: Record<string, string> }

/** A produce call on a single-class queue whose bound class declares `allowSync`. */
function makeSyncCall(messages: TestMessage[], allowSync?: boolean, signal?: AbortSignal) {
  const invokeMany = vi.fn().mockResolvedValue(undefined)
  const call = {
    queue: 'test-event',
    messages,
    invokeMany,
    ...(signal !== undefined ? { signal } : {}),
    getQueue: () => ({
      classes: [{ eventType: 'test-event', ...(allowSync === undefined ? {} : { allowSync }) }],
    }),
  } as unknown as ProduceCall
  return { call, invokeMany }
}

const tenantData = { tenant: { ref: 'tenant-a', host: 'tenant-a.local.test' } }

describe('syncFallback', () => {
  function fallbackStage() {
    const mw = syncFallback()
    if (typeof mw === 'function' || mw.produce === undefined) {
      throw new Error('syncFallback is expected to declare a produce middleware')
    }
    return mw.produce
  }

  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('does not dispatch inline when the append succeeds', async () => {
    const { call, invokeMany } = makeSyncCall([{ data: tenantData }])
    const next = vi.fn().mockResolvedValue(undefined)

    await expect(fallbackStage()(next)(call)).resolves.toBeUndefined()

    expect(next).toHaveBeenCalledExactlyOnceWith(call)
    expect(invokeMany).not.toHaveBeenCalled()
  })

  it('stamps the sync-dispatch header on the invoke it falls back to', async () => {
    const { call, invokeMany } = makeSyncCall([
      { data: tenantData, key: 'object-key', headers: { 'message-type': 'test-event' } },
    ])
    const next = vi.fn().mockRejectedValue(new Error('append failed'))

    await expect(fallbackStage()(next)(call)).resolves.toBeUndefined()

    expect(invokeMany).toHaveBeenCalledExactlyOnceWith(
      'test-event',
      [
        {
          data: tenantData,
          key: 'object-key',
          headers: { 'message-type': 'test-event', [SYNC_DISPATCH_HEADER]: '1' },
        },
      ],
      undefined
    )
    expect(isSyncDispatch(invokeMany.mock.calls[0][1][0])).toBe(true)
    // The produced message itself is left untouched: only the inline run is marked.
    expect(call.messages[0].headers).toEqual({ 'message-type': 'test-event' })
  })

  it('stamps the header on a fallback for a message that carried no headers', async () => {
    const { call, invokeMany } = makeSyncCall([{ data: tenantData }])
    const next = vi.fn().mockRejectedValue(new Error('append failed'))

    await fallbackStage()(next)(call)

    expect(invokeMany).toHaveBeenCalledExactlyOnceWith(
      'test-event',
      [{ data: tenantData, key: undefined, headers: { [SYNC_DISPATCH_HEADER]: '1' } }],
      undefined
    )
  })

  it('surfaces the inline handler failure of a fallback', async () => {
    const { call, invokeMany } = makeSyncCall([{ data: tenantData }])
    const handlerError = new Error('handler failed')
    invokeMany.mockRejectedValue(handlerError)
    const next = vi.fn().mockRejectedValue(new Error('append failed'))

    await expect(fallbackStage()(next)(call)).rejects.toBe(handlerError)
  })

  it('rethrows the append failure without dispatching an allowSync: false event', async () => {
    const { call, invokeMany } = makeSyncCall([{ data: tenantData }], false)
    const appendError = new Error('append failed')
    const next = vi.fn().mockRejectedValue(appendError)

    await expect(fallbackStage()(next)(call)).rejects.toBe(appendError)

    expect(invokeMany).not.toHaveBeenCalled()
  })

  it('hands every message of a failed batch to the handler in one dispatch', async () => {
    const other = { tenant: { ref: 'tenant-b', host: 'tenant-b.local.test' } }
    const { call, invokeMany } = makeSyncCall([{ data: tenantData, key: 'k1' }, { data: other }])
    const next = vi.fn().mockRejectedValue(new Error('append failed'))

    await expect(fallbackStage()(next)(call)).resolves.toBeUndefined()

    // One dispatch: how many run at a time is the handler's own sizing (see invokeMany).
    expect(invokeMany).toHaveBeenCalledExactlyOnceWith(
      'test-event',
      [
        { data: tenantData, key: 'k1', headers: { [SYNC_DISPATCH_HEADER]: '1' } },
        { data: other, key: undefined, headers: { [SYNC_DISPATCH_HEADER]: '1' } },
      ],
      undefined
    )
  })

  it('runs only the messages a partial send did not confirm', async () => {
    const data = (n: number) => ({ ...tenantData, n })
    const { call, invokeMany } = makeSyncCall([0, 1, 2, 3].map((n) => ({ data: data(n) })))
    // The queue took 0 and 2: running them here as well would run them twice.
    const next = vi.fn().mockRejectedValue(new PartialSendError([1, 3]))

    await expect(fallbackStage()(next)(call)).resolves.toBeUndefined()

    expect(invokeMany).toHaveBeenCalledTimes(1)
    expect(invokeMany.mock.calls[0][1].map((m: TestMessage) => m.data)).toEqual([data(1), data(3)])
  })

  it('routes the warning of one failed send to its tenant, and keeps a batch warning internal', async () => {
    const { logSchema } = await import('@internal/monitoring')
    const warning = vi.spyOn(logSchema, 'warning').mockImplementation(() => undefined)
    const next = vi.fn().mockRejectedValue(new Error('append failed'))

    await fallbackStage()(next)(makeSyncCall([{ data: tenantData }]).call)
    await fallbackStage()(next)(makeSyncCall([{ data: tenantData }, { data: tenantData }]).call)

    expect(warning.mock.calls[0][2]).toMatchObject({ type: 'queue', project: 'tenant-a' })
    // A batch can span tenants: its warning names none.
    expect(warning.mock.calls[1][2]).toMatchObject({ type: 'queue' })
    expect(warning.mock.calls[1][2]).not.toHaveProperty('project')
  })

  it('rejects with the send failure when the handler is already running inline up the chain', async () => {
    const { call, invokeMany } = makeSyncCall([{ data: tenantData }])
    const appendError = new Error('append failed')
    const next = vi.fn().mockRejectedValue(appendError)
    // What invokeMany does for a handler that re-sent to its own queue.
    invokeMany.mockRejectedValue(new InlineCascadeError('test-event'))

    await expect(fallbackStage()(next)(call)).rejects.toBe(appendError)
  })

  it('bounds the fallback by the caller signal and rejects with the send failure when it runs out', async () => {
    const controller = new AbortController()
    const { call, invokeMany } = makeSyncCall(
      [{ data: tenantData }, { data: tenantData }],
      undefined,
      controller.signal
    )
    const appendError = new Error('append failed')
    const next = vi.fn().mockRejectedValue(appendError)
    // What invokeMany does when its signal aborts with messages still waiting.
    invokeMany.mockImplementation(async () => {
      controller.abort(new Error('job timed out'))
      throw controller.signal.reason
    })

    await expect(fallbackStage()(next)(call)).rejects.toBe(appendError)

    expect(invokeMany.mock.calls[0][2]).toEqual({ signal: controller.signal })
  })

  it('rethrows a failed batch append of allowSync: false events without dispatching', async () => {
    const { call, invokeMany } = makeSyncCall([{ data: tenantData }, { data: tenantData }], false)
    const appendError = new Error('append failed')
    const next = vi.fn().mockRejectedValue(appendError)

    await expect(fallbackStage()(next)(call)).rejects.toBe(appendError)

    expect(invokeMany).not.toHaveBeenCalled()
  })
})

describe('syncModeGuard', () => {
  function guardStage() {
    const mw = syncModeGuard()
    if (typeof mw === 'function' || mw.produce === undefined) {
      throw new Error('syncModeGuard is expected to declare a produce middleware')
    }
    return mw.produce
  }

  it('stamps the sync-dispatch header on every message it forwards', async () => {
    const { call } = makeSyncCall([
      { data: { n: 1 } },
      { data: { n: 2 }, key: 'k', headers: { 'message-type': 'test-event' } },
    ])
    const next = vi.fn().mockResolvedValue(undefined)

    await guardStage()(next)(call)

    expect(next).toHaveBeenCalledTimes(1)
    const forwarded = next.mock.calls[0][0] as ProduceCall
    expect(forwarded.queue).toBe('test-event')
    expect(forwarded.messages).toEqual([
      { data: { n: 1 }, headers: { [SYNC_DISPATCH_HEADER]: '1' } },
      {
        data: { n: 2 },
        key: 'k',
        headers: { 'message-type': 'test-event', [SYNC_DISPATCH_HEADER]: '1' },
      },
    ])
    expect(forwarded.messages.every(isSyncDispatch)).toBe(true)
    // The caller's messages are not mutated.
    expect(call.messages[0]).toEqual({ data: { n: 1 } })
  })

  it('stamps messages on a topic with no storage event class bound', async () => {
    const call = {
      queue: 'plain-topic',
      messages: [{ data: {} }],
      getQueue: () => undefined,
    } as unknown as ProduceCall
    const next = vi.fn().mockResolvedValue(undefined)

    await guardStage()(next)(call)

    expect((next.mock.calls[0][0] as ProduceCall).messages.every(isSyncDispatch)).toBe(true)
  })

  it('skips allowSync: false events instead of running them inline', async () => {
    const { call } = makeSyncCall([{ data: tenantData }], false)
    const next = vi.fn().mockResolvedValue(undefined)

    await expect(guardStage()(next)(call)).resolves.toBeUndefined()

    expect(next).not.toHaveBeenCalled()
  })
})

describe('sync invocation metric and log', () => {
  function stage(mw: ReturnType<typeof syncFallback>) {
    if (typeof mw === 'function' || mw.produce === undefined) {
      throw new Error('expected a produce middleware')
    }
    return mw.produce
  }

  /** Successful runs log at debug (`logger.debug(fields, msg)`); failed ones as a warning
   * (`logSchema.warning(logger, msg, fields)`). */
  async function spyLogs({ debugEnabled = true } = {}) {
    const { logger, logSchema } = await import('@internal/monitoring')
    vi.spyOn(logger, 'isLevelEnabled').mockImplementation(
      (level) => level !== 'debug' || debugEnabled
    )
    return {
      debug: vi.spyOn(logger, 'debug').mockImplementation(() => undefined),
      warning: vi.spyOn(logSchema, 'warning').mockImplementation(() => undefined),
    }
  }

  type LogSpy = { mock: { calls: unknown[][] } }

  /** The fields of every sync-invocation log line the spy saw, whichever call shape it has. */
  const syncLines = (spy: LogSpy) =>
    spy.mock.calls
      .map((args) =>
        args[1] === '[Queue] Invoked synchronously'
          ? ((args.length === 2 ? args[0] : args[2]) as Record<string, unknown> & {
              metadata: string
            })
          : undefined
      )
      .filter((fields) => fields !== undefined)

  /** The fields of the first sync-invocation log line the spy saw. */
  const firstSyncLog = (spy: LogSpy) => {
    const [fields] = syncLines(spy)
    if (fields === undefined) throw new Error('no sync invocation was logged')
    return fields
  }

  beforeEach(() => {
    vi.mocked(queueJobSyncInvocations.add).mockClear()
  })

  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('records a produce fallback as one send_failed call, with its message count', async () => {
    const logs = await spyLogs()
    const { call } = makeSyncCall([
      { data: { ...tenantData, sbReqId: 'sb-1' }, headers: { 'message-type': 'test-event' } },
      { data: tenantData, headers: { 'message-type': 'test-event' } },
    ])

    await stage(syncFallback())(vi.fn().mockRejectedValue(new Error('append failed')))(call)

    expect(queueJobSyncInvocations.add).toHaveBeenCalledExactlyOnceWith(1, {
      name: 'test-event',
      reason: 'send_failed',
      status: 'ok',
    })
    const fields = firstSyncLog(logs.debug)
    expect(fields).toMatchObject({ type: 'queue', project: 'tenant-a', sbReqId: 'sb-1' })
    expect(JSON.parse(fields.metadata)).toMatchObject({
      queue: 'test-event',
      reason: 'send_failed',
      status: 'ok',
      count: 2,
      eventTypes: ['test-event'],
      durationMs: expect.any(Number),
    })
  })

  it('still counts a successful run but skips its log line when debug is off', async () => {
    const logs = await spyLogs({ debugEnabled: false })
    const { call } = makeSyncCall([{ data: tenantData }])

    await stage(syncFallback())(vi.fn().mockRejectedValue(new Error('append failed')))(call)

    expect(queueJobSyncInvocations.add).toHaveBeenCalledExactlyOnceWith(1, {
      name: 'test-event',
      reason: 'send_failed',
      status: 'ok',
    })
    expect(logs.debug).not.toHaveBeenCalled()
  })

  it('logs a failed run as a warning even when debug is off', async () => {
    const logs = await spyLogs({ debugEnabled: false })
    const { call, invokeMany } = makeSyncCall([{ data: tenantData }])
    invokeMany.mockRejectedValue(new Error('handler failed'))

    await expect(
      stage(syncFallback())(vi.fn().mockRejectedValue(new Error('append failed')))(call)
    ).rejects.toThrow('handler failed')

    expect(syncLines(logs.warning)).toHaveLength(1)
  })

  it('records a failed fallback run as an error and logs it as a warning', async () => {
    const logs = await spyLogs()
    const { call, invokeMany } = makeSyncCall([{ data: tenantData }])
    const handlerError = new Error('handler failed')
    invokeMany.mockRejectedValue(handlerError)

    await expect(
      stage(syncFallback())(vi.fn().mockRejectedValue(new Error('append failed')))(call)
    ).rejects.toBe(handlerError)

    expect(queueJobSyncInvocations.add).toHaveBeenCalledExactlyOnceWith(1, {
      name: 'test-event',
      reason: 'send_failed',
      status: 'error',
    })
    expect(syncLines(logs.debug)).toHaveLength(0)
    expect(firstSyncLog(logs.warning)).toMatchObject({ error: handlerError })
  })

  it('counts a batch where one message failed as one failed call, not every message', async () => {
    const logs = await spyLogs()
    const { call, invokeMany } = makeSyncCall([
      { data: tenantData },
      { data: tenantData },
      { data: tenantData },
    ])
    const handlerError = new Error('one handler failed')
    invokeMany.mockRejectedValue(handlerError)

    await expect(
      stage(syncFallback())(vi.fn().mockRejectedValue(new Error('append failed')))(call)
    ).rejects.toBe(handlerError)

    expect(queueJobSyncInvocations.add).toHaveBeenCalledExactlyOnceWith(1, {
      name: 'test-event',
      reason: 'send_failed',
      status: 'error',
    })
    expect(JSON.parse(firstSyncLog(logs.warning).metadata)).toMatchObject({ count: 3 })
  })

  it('records nothing when the send succeeds or the event may not run inline', async () => {
    const logs = await spyLogs()

    const sent = makeSyncCall([{ data: tenantData }])
    await stage(syncFallback())(vi.fn().mockResolvedValue(undefined))(sent.call)

    const refused = makeSyncCall([{ data: tenantData }], false)
    await expect(
      stage(syncFallback())(vi.fn().mockRejectedValue(new Error('append failed')))(refused.call)
    ).rejects.toThrow('append failed')
    await stage(syncModeGuard())(vi.fn())(refused.call)

    expect(queueJobSyncInvocations.add).not.toHaveBeenCalled()
    expect(syncLines(logs.debug)).toHaveLength(0)
  })

  it('records every produce on the env-disabled queue as queue_disabled', async () => {
    const logs = await spyLogs()
    const { call } = makeSyncCall([{ data: tenantData }, { data: tenantData }])
    const next = vi.fn().mockResolvedValue(undefined)

    await stage(syncModeGuard())(next)(call)

    expect(next).toHaveBeenCalledOnce()
    expect(queueJobSyncInvocations.add).toHaveBeenCalledExactlyOnceWith(1, {
      name: 'test-event',
      reason: 'queue_disabled',
      status: 'ok',
    })
    expect(syncLines(logs.debug)).toHaveLength(1)
  })

  it('records nothing for a refused inline cascade, which ran no handler', async () => {
    const logs = await spyLogs()
    const refused = new InlineCascadeError('test-event')

    await expect(
      observeSyncInvocation('test-event', 'invoke', [{ data: tenantData }], () =>
        Promise.reject(refused)
      )
    ).rejects.toBe(refused)

    expect(queueJobSyncInvocations.add).not.toHaveBeenCalled()
    expect(syncLines(logs.warning)).toHaveLength(0)
  })

  it('names no project for a batch that spans tenants', async () => {
    const logs = await spyLogs()
    const other = { tenant: { ref: 'tenant-b', host: 'tenant-b.local.test' } }

    await observeSyncInvocation(
      'test-event',
      'invoke',
      [{ data: tenantData }, { data: other }],
      async () => {}
    )

    expect(firstSyncLog(logs.debug)).toMatchObject({ project: undefined })
  })
})

describe('completionLog', () => {
  async function run(
    messages: Message<unknown>[],
    result: Partial<BatchResult> = {},
    queue = 'webhooks'
  ) {
    const { logSchema } = await import('@internal/monitoring')
    const event = vi.spyOn(logSchema, 'event').mockImplementation(() => undefined)
    const mw = completionLog()
    if (mw.consume === undefined) throw new Error('completionLog declares a consume middleware')
    const outcome: BatchResult = {
      outcome: 'ok',
      size: messages.length,
      ok: messages.length,
      released: 0,
      failures: [],
      ...result,
    }
    const returned = await mw.consume(async () => outcome)({
      queue,
      messages,
    } as unknown as ConsumeCall)
    expect(returned).toBe(outcome)
    return event
  }
  const message = (data: unknown, extra: Partial<Message<unknown>> = {}): Message<unknown> => ({
    id: 'job-1',
    data,
    headers: {},
    timestamp: 0,
    attempt: 1,
    ...extra,
  })
  const tenant = { ref: 'tenant-a', host: 'tenant-a.local' }

  it('logs a completed message under its message type, with its payload and ids', async () => {
    const data = { tenant, bucketId: 'bucket', name: 'a/b.png', reqId: 'req-1', sbReqId: 'sb-1' }

    const event = await run(
      [message(data, { type: 'ObjectAdminDelete' })],
      {},
      'object-admin-delete'
    )

    expect(event).toHaveBeenCalledExactlyOnceWith(
      expect.anything(),
      '[ObjectAdminDelete]: tenant-a/bucket/a/b.png - COMPLETED',
      {
        jobId: 'job-1',
        type: 'event',
        event: 'ObjectAdminDelete',
        payload: JSON.stringify(data),
        objectPath: 'tenant-a/bucket/a/b.png',
        resources: ['/tenant-a/bucket/a/b.png'],
        tenantId: 'tenant-a',
        project: 'tenant-a',
        reqId: 'req-1',
        sbReqId: 'sb-1',
        attempt: 1,
        durationMs: expect.any(Number),
      }
    )
  })

  it('names the bucket and object of a CDN purge', async () => {
    const data = {
      tenant,
      purgeOptions: { type: 'object', tenant: 'tenant-a', bucket: 'b', objectName: 'o.png' },
    }

    const event = await run([message(data, { type: 'PurgeCdnCache' })], {}, 'cdn-purge-cache')

    expect(event.mock.calls[0][1]).toBe('[PurgeCdnCache]: tenant-a/b/o.png - COMPLETED')
  })

  it('names the wrapped event and its object for a webhook', async () => {
    const data = {
      tenant,
      event: { type: 'ObjectCreated:Put', payload: { bucketId: 'b', name: 'o' } },
    }

    const event = await run([message(data, { type: 'Webhook' })])

    expect(event.mock.calls[0][1]).toBe('[Webhook]: ObjectCreated:Put tenant-a/b/o - COMPLETED')
  })

  it('falls back to the queue name for a message sent without a class', async () => {
    const event = await run([message({ n: 1 })], {}, 'plain-queue')

    expect(event.mock.calls[0][1]).toBe('[plain-queue]: SYSTEM_TENANT - COMPLETED')
  })

  it('logs a failed message as FAILED, with its error, attempt and duration', async () => {
    const { logger } = await import('@internal/monitoring')
    const logError = vi.spyOn(logger, 'error').mockImplementation(() => undefined)
    const ok = message({ tenant }, { id: 'ok', type: 'T' })
    const failed = message(
      { tenant, bucketId: 'b', name: 'o' },
      { id: 'failed', type: 'T', attempt: 3 }
    )
    const boom = new Error('boom')

    const event = await run([ok, failed], {
      outcome: 'error',
      ok: 1,
      failures: [{ message: failed, error: boom }],
    })

    expect(event).toHaveBeenCalledTimes(1)
    expect(event.mock.calls[0][2]).toMatchObject({ jobId: 'ok' })
    expect(logError).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        jobId: 'failed',
        error: boom,
        attempt: 3,
        durationMs: expect.any(Number),
        objectPath: 'tenant-a/b/o',
      }),
      '[T]: tenant-a/b/o - FAILED'
    )
  })

  it('logs a timed-out message as a warning, with its attempt and duration', async () => {
    const { logger } = await import('@internal/monitoring')
    const logWarn = vi.spyOn(logger, 'warn').mockImplementation(() => undefined)
    const data = { tenant, bucketId: 'b', name: 'o' }

    const event = await run([message(data, { id: 'slow', type: 'T', attempt: 2 })], {
      outcome: 'timeout',
      ok: 0,
      released: 1,
    })

    expect(event).not.toHaveBeenCalled()
    expect(logWarn).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        jobId: 'slow',
        event: 'T',
        attempt: 2,
        durationMs: expect.any(Number),
        objectPath: 'tenant-a/b/o',
      }),
      '[T]: tenant-a/b/o - TIMED OUT'
    )
    logWarn.mockRestore()
  })

  it('logs nothing for an invocation released by a shutdown', async () => {
    const { logger } = await import('@internal/monitoring')
    const logWarn = vi.spyOn(logger, 'warn').mockImplementation(() => undefined)

    const event = await run([message({ tenant })], { outcome: 'shutdown', ok: 0, released: 1 })

    expect(event).not.toHaveBeenCalled()
    expect(logWarn).not.toHaveBeenCalled()
    logWarn.mockRestore()
  })

  it('never fails the invocation when the payload cannot be logged', async () => {
    const cyclic: Record<string, unknown> = { tenant }
    cyclic.self = cyclic

    const event = await run([message(cyclic)])

    expect(event).not.toHaveBeenCalled()
  })
})
