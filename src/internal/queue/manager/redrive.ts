import { NotSupportedError, type ProducerAdapter, type RedriveResult } from './adapter'
import type { QueuesView } from './registry'

/** Options for the manager's `redrive`. */
export interface RedriveOptions {
  /** The most dead letters this call moves back. A positive integer. */
  readonly limit: number
  /** Stops the call between steps; what it already moved stays moved. */
  readonly signal?: AbortSignal
}

/**
 * The dead-letter queue `queue` declares, checked to be its own. A dead-letter queue several
 * queues share holds messages of each, and not every engine records which one a message came
 * from, so a redrive into one of them could hand it the others' messages. Refused instead.
 */
export function ownDeadLetterQueue(registry: QueuesView, queue: string): string {
  const descriptor = registry.get(queue)
  if (descriptor === undefined) {
    throw new Error(`queue: "${queue}" is not a declared queue`)
  }
  const deadLetter = descriptor.options?.retry?.deadLetter
  if (deadLetter === undefined) {
    throw new Error(
      `queue: "${queue}" declares no dead-letter queue (retry.deadLetter), so it has no dead letters to redrive`
    )
  }
  const sharers = registry
    .names()
    .filter(
      (name) => name !== queue && registry.get(name)?.options?.retry?.deadLetter === deadLetter
    )
  if (sharers.length > 0) {
    throw new Error(
      `queue: dead-letter queue "${deadLetter}" collects from "${queue}" and from ` +
        `${sharers.map((name) => `"${name}"`).join(', ')}; a redrive cannot tell their messages ` +
        `apart, so it is refused. Give each queue a dead-letter queue of its own`
    )
  }
  return deadLetter
}

/**
 * The manager's `redrive`: resolve the queue's declared dead-letter queue, check the request,
 * and run ONE adapter `redrive`. Pacing a large backlog (how many per call, how often) is the
 * caller's: this moves at most `limit` and returns.
 */
export function createRedrive(
  adapter: Pick<ProducerAdapter, 'redrive'>,
  registry: QueuesView
): (queue: string, options: RedriveOptions) => Promise<RedriveResult> {
  const raw = adapter.redrive?.bind(adapter)
  return async (queue, options) => {
    if (raw === undefined) throw new NotSupportedError('redrive')
    const { limit, signal } = options
    if (!Number.isSafeInteger(limit) || limit < 1) {
      throw new RangeError(`queue: redrive limit must be a positive integer, got ${String(limit)}`)
    }
    const deadLetter = ownDeadLetterQueue(registry, queue)
    signal?.throwIfAborted()
    return raw(deadLetter, queue, {
      limit,
      queues: registry,
      ...(signal !== undefined ? { signal } : {}),
    })
  }
}
