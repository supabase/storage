import type { AnyMessageClass, SubscribeOptions } from '@internal/queue/manager'
import { livenessOf, retryDelayOf } from '@internal/queue/manager/registry'
import { validateSubscribeOptions } from '@internal/queue/manager/validate'
import * as config from '../../config'
import { LifecycleBucketRunHandler, LifecycleTenantRunHandler } from './lifecycle-rules'
import { defaultRetry, storageQueues } from './registry'
import { buildHandlers } from './workers'

describe('storage queue handlers', () => {
  const all = buildHandlers() as ReadonlyArray<{
    readonly messages: readonly AnyMessageClass[]
    readonly options?: SubscribeOptions
  }>
  const handlers = all.map((handler) => {
    const queue = storageQueues.classIndex.get(handler.messages[0]) as string
    return {
      name: handler.constructor.name,
      queue,
      options: handler.options ?? {},
      declared: storageQueues.get(queue)?.options,
    }
  })

  it.each(handlers)('$name bounds its attempt, within what its queue allows', (handler) => {
    const { options, declared, queue } = handler
    const consumeTimeout = options.consumeTimeout as number

    // No bound means a wedged handler holds its delivery until the queue takes it back and
    // hands it to another worker while this one is still running.
    expect(consumeTimeout).toBeGreaterThan(0)
    // A handler allowed to outlive the queue's liveness window keeps its delivery by heartbeat.
    if (consumeTimeout > livenessOf(declared)) {
      expect(options.heartbeatIntervalMs).toBeLessThan(livenessOf(declared))
    }
    // pg-boss expires an attempt at this cap whatever heartbeats say: never outlast it.
    const expireInSeconds = declared?.pgboss?.expireInSeconds
    if (expireInSeconds !== undefined) {
      expect(consumeTimeout).toBeLessThanOrEqual(expireInSeconds * 1000)
    }
    expect(() =>
      validateSubscribeOptions({ ...options, queue } as never, queue, declared)
    ).not.toThrow()
  })
})

describe('backend cleanup retry policy', () => {
  it.each(['object-admin-delete', 'object-admin-delete-batch'])(
    '%s backs off from a throttled object store, spread out, on the default budget',
    (queue) => {
      const retry = storageQueues.get(queue)?.options?.retry
      // The default budget, so an SQS queue's maxReceiveCount (set by infra) stays valid.
      expect(retry?.maxAttempts).toBe(defaultRetry(queue).maxAttempts)
      expect(retry?.jitter).toBe(true)
      // No retry comes back within 15 seconds of a failure...
      expect(retryDelayOf(retry, 1, () => 0)).toBe(15_000)
      // ...and none waits longer than SQS can hold a message out of sight (12 hours).
      expect(retryDelayOf(retry, 20, () => 1)).toBeLessThanOrEqual(12 * 60 * 60_000)
    }
  )
})

test.each([false, true])('registers lifecycle consumers: paused=%s', (paused) => {
  vi.spyOn(config, 'getConfig').mockReturnValue({
    ...config.getConfig(),
    storageLifecyclePaused: paused,
  })

  const handlers = buildHandlers()

  expect(handlers.some((handler) => handler instanceof LifecycleTenantRunHandler)).toBe(!paused)
  expect(handlers.some((handler) => handler instanceof LifecycleBucketRunHandler)).toBe(!paused)
})
