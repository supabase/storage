import type { Codec } from './codec'
import type { ProduceMessage, PullMessage } from './message'
import type { QueueOptions, QueuesView, RetryPolicy } from './registry'

export type { RetryPolicy } from './registry'

import type { StatsQuery, StatsReport } from './stats'

/** One failed delivery for `nack`: the receipt and the delay before its redelivery. */
export interface NackEntry {
  readonly receipt: string
  readonly delayMs: number
}

/** What one consumer brings when it attaches to a queue. The queue's own policy (retry,
 * dead-letter, liveness) is not here: it is declared on the queue (`QueueOptions`). */
export interface SubscribePolicy {
  /** Stable id of this consumer instance, for adapters that track consumers. */
  readonly consumerId?: string
  /** The manager's declared queue registry, so the adapter can read the queue's declared
   * options without having provisioned it itself. Absent when the adapter is driven directly:
   * the options last given to `provision` then apply. */
  readonly queues?: QueuesView
}

/**
 * One consumer's live attachment to a queue: what it pulls from and settles through. A
 * receipt belongs to the subscription that issued it: settling one this subscription did not issue (or
 * no longer owns) is a harmless no-op, and every method is a no-op after {@link close}.
 */
export interface QueueSubscription<W = unknown> {
  /**
   * Lease up to `max` undelivered messages to this consumer. Empty means nothing is
   * deliverable right now; the manager backs off and pulls again.
   *
   * `signal` aborts when the caller stops consuming. A pull that waits for messages (a long
   * poll) ends the wait then and resolves with what it already has, so a stop does not sit out
   * the wait. A pull that does not wait may ignore it.
   */
  pull(max: number, signal?: AbortSignal): Promise<PullMessage<W>[]>
  /**
   * Settle leased deliveries. Batch-shaped: one call, one round trip. IDEMPOTENT and atomic
   * per call: re-settling a receipt and settling a stale or unknown one are harmless no-ops.
   */
  ack(receipts: readonly string[]): Promise<void>
  /**
   * The handler FAILED these deliveries: it threw, or ran out of its `consumeTimeout`.
   * Batch-shaped: each entry counts one attempt and
   * becomes deliverable again after its `delayMs` with `attempt + 1`. Idempotent per entry (a
   * receipt named twice counts once; an unknown one is skipped). The exhaustion verdict is
   * here, per entry: when the queue declares a {@link RetryPolicy} and an entry's budget is
   * spent, the adapter dead-letters it to the policy's `deadLetter` queue (or drops it)
   * instead of redelivering.
   */
  nack(entries: readonly NackEntry[]): Promise<void>
  /**
   * Hand deliveries back when nothing failed (shutdown, a message that never started): they are
   * redelivered right away and, where the engine allows it, without counting an attempt.
   * Idempotent like ack, and a release of an already-acked receipt must not un-settle it
   * (ack wins).
   */
  release(receipts: readonly string[]): Promise<void>
  /**
   * OPTIONAL delivery heartbeat: assert this consumer is alive mid-delivery without pulling,
   * renewing the given in-flight receipts' leases. Absent means the handler-facing
   * `heartbeat()` is an advisory no-op. Idempotent; never revives a delivery the caller no
   * longer owns.
   */
  heartbeat?(receipts: readonly string[]): Promise<void>
  /** Detach this consumer and release what the subscribe set up. Deliveries it still holds
   * redeliver. Retriable: a `close()` that threw may be called again. */
  close(): Promise<void>
}

/** What one {@link ProducerAdapter.redrive} call moves. */
export interface RedriveRequest {
  /** The most messages this call moves. A positive integer. */
  readonly limit: number
  /** The manager's declared queue registry (see {@link SubscribePolicy.queues}). */
  readonly queues?: QueuesView
  /** Stops the call between steps: what it already moved stays moved. Best-effort. */
  readonly signal?: AbortSignal
}

/** What one {@link ProducerAdapter.redrive} call did. */
export interface RedriveResult {
  /**
   * Messages now on the target queue and gone from the dead-letter queue. A call that moved
   * some and then failed resolves with them (with `remaining: true` and its `failure`)
   * instead of rejecting, so a caller counting against a limit never loses them: a rejection
   * means nothing moved.
   */
  readonly moved: number
  /**
   * Whether the dead-letter queue may still hold messages a later call could move. `false`
   * means the call found nothing more to take; `true` is a hint (the call stopped at its
   * limit, or left messages it could not move yet), not a promise.
   */
  readonly remaining: boolean
  /** What ended the call early, after it moved `moved` messages: for the caller to report. A
   * cause that persists fails the next call, before it moves anything. */
  readonly failure?: unknown
}

/**
 * Per-call context for {@link ProducerAdapter.send}. Always present (`{}` when there is
 * nothing to carry).
 */
export interface SendContext<Ctx = never> {
  /** The caller's adapter-specific produce context, verbatim from `ProduceOptions.ctx`:
   * typically the database transaction this send should join. */
  readonly ctx?: Ctx
  /** The manager's declared queue registry (see {@link SubscribePolicy.queues}). */
  readonly queues?: QueuesView
}

/**
 * The produce side of a backend: identity, lifecycle, provisioning and sending. Everything an
 * adapter is except consuming, so it is all a producer-only manager needs.
 *
 * Optional members are capabilities. An adapter declares one by implementing it; the manager
 * throws {@link NotSupportedError} when a caller asks for one that is absent.
 *
 * `Ctx` is the adapter-specific produce context. It defaults to `never`, so code that passes
 * one fails to compile against a backend that cannot join a caller's transaction.
 */
export interface ProducerAdapter<W = unknown, Ctx = never> {
  readonly name: string
  /** The codec the manager uses to encode/decode payloads. */
  readonly codec: Codec<W>
  /** Declares that this backend honours {@link ProduceMessage.delayMs}. */
  readonly delayedDelivery?: true
  /** Optional one-time startup. Called by `start()` before provisioning; idempotent. */
  start?(): Promise<void>
  /** Release resources (connections, timers, background tasks). */
  close(): Promise<void>
  /**
   * Provision a queue with its declared options, including its policy: the retry budget,
   * the dead-letter target (already provisioned by the caller) and the liveness window.
   * Idempotent; an options-less call only makes sure the queue exists.
   */
  provision(queue: string, options?: QueueOptions): Promise<void>
  /**
   * Send a batch of messages in one round trip. `signal` is the produce call's bound;
   * honouring it is best-effort (it frees the connection early) and never tightens the
   * outcome: an aborted send's outcome stays unknown unless the backend confirms it.
   *
   * A backend that can take a batch in part, and knows which part, rejects with
   * {@link PartialSendError}. Any other rejection says nothing about which messages landed.
   */
  send(
    queue: string,
    messages: readonly ProduceMessage<W>[],
    ctx: SendContext<Ctx>,
    signal?: AbortSignal
  ): Promise<void>
  /** Sample the backend's gauges in one read-only invocation. */
  stats?(query?: StatsQuery, signal?: AbortSignal): Promise<StatsReport>
  /** One background-maintenance pass over the whole backend, scheduled by the manager. */
  maintain?(): Promise<void>
  /**
   * Move up to `request.limit` messages out of the dead-letter queue `deadLetter` and onto
   * `target`, oldest first where the engine knows the order. A moved message arrives on
   * `target` as a fresh message: same payload, headers and key, attempt 1, so it gets the
   * target's whole retry budget again. Messages a consumer of `deadLetter` holds are skipped.
   *
   * No message is lost: one that is not confirmed on `target` stays in `deadLetter`. Whether
   * a failure can duplicate one is the engine's to document (a move that is one transaction
   * cannot; a copy-then-delete can, if it stops between the two).
   */
  redrive?(deadLetter: string, target: string, request: RedriveRequest): Promise<RedriveResult>
}

/** The full backend contract: a {@link ProducerAdapter} that can also be consumed from. */
export interface QueueAdapter<W = unknown, Ctx = never> extends ProducerAdapter<W, Ctx> {
  /**
   * Attach one consumer to `queue` and return once it may pull. Competing consumers, no
   * order. The queue is governed by its declared options (see {@link SubscribePolicy.queues}).
   */
  subscribe(queue: string, policy: SubscribePolicy): Promise<QueueSubscription<W>>
}

/**
 * A batch send the backend took only in part. `unsent` holds the positions, in the batch
 * given to `send`, of the messages it did not confirm: every other message is in the queue.
 * An unconfirmed message may still have landed (a call whose answer was lost), so whoever
 * acts on one must tolerate it turning up later.
 */
export class PartialSendError extends Error {
  readonly unsent: ReadonlySet<number>

  constructor(unsent: Iterable<number>, options?: { cause?: unknown }) {
    const { cause } = options ?? {}
    super(
      cause instanceof Error ? cause.message : 'queue: the batch was sent only in part',
      options
    )
    this.name = 'PartialSendError'
    this.unsent = new Set(unsent)
  }
}

/** A caller asked for a capability the adapter does not implement. */
export class NotSupportedError extends Error {
  constructor(readonly capability: 'delay' | 'stats' | 'redrive') {
    super(NOT_SUPPORTED_MESSAGES[capability])
    this.name = 'NotSupportedError'
  }
}

const NOT_SUPPORTED_MESSAGES: Record<NotSupportedError['capability'], string> = {
  delay: 'this adapter does not support delayed delivery (missing delayedDelivery)',
  stats: 'this adapter does not expose queue stats (missing stats)',
  redrive: 'this adapter cannot move dead letters back to their queue (missing redrive)',
}
