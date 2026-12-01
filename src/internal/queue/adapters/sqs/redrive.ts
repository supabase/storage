import type { SQSClient } from '@aws-sdk/client-sqs'
import { PartialSendError, type RedriveRequest, type RedriveResult } from '../../manager/adapter'
import { MAX_BATCH_ENTRIES } from './client/batching'
import { createSettleCalls, receiveMessages } from './client/messages'
import { readQueueMessageCounts } from './client/queues'
import { parseReceipts, type ReceivedMessage, toFifoIdentifier, toPullMessage } from './message'
import type { OutgoingProduceMessage, Send } from './producer'
import type { Queues } from './queues'

/**
 * How long a received dead letter stays hidden while it is copied. A copy that fails leaves
 * the dead letter where it is, to be received again once this runs out. Until then a receive
 * cannot see it, so a call in between reports it as remaining instead of moving it.
 */
const HOLD_SECONDS = 60
/**
 * How long a receive waits for a message. Any wait makes it a long poll, which asks every
 * SQS server: a short poll samples some of them and can come back empty while messages wait,
 * which would end a redrive early.
 */
const RECEIVE_WAIT_SECONDS = 1

export type Redrive = (
  deadLetter: string,
  target: string,
  request: RedriveRequest
) => Promise<RedriveResult>

/**
 * The copy of a dead letter: its body, headers, key and idempotency key, as a fresh message.
 *
 * On a FIFO target the copy joins the group the original was in (its idempotency key, else its
 * key), so SQS holds it behind a live message of the same identity, as it held the original.
 * Its deduplication id is the dead letter's own id, which stays the same however often the
 * dead letter is received: a copy sent again (a call that failed after the send and before the
 * delete) is dropped. It is deliberately not the original's: that one was used when the
 * original was sent, so a replay within five minutes of it would be dropped as a duplicate and
 * the dead letter deleted with nothing delivered.
 *
 * On a standard target the keys only name the fair-queue group, as they did for the original.
 */
const copyOf = (dead: ReceivedMessage): OutgoingProduceMessage => {
  const deduplicationId = toFifoIdentifier(`redrive:${dead.id}`)
  const group = dead.idempotencyKey ?? dead.key
  return {
    data: dead.data,
    headers: dead.headers,
    ...(dead.key !== undefined ? { key: dead.key } : {}),
    ...(dead.idempotencyKey !== undefined ? { idempotencyKey: dead.idempotencyKey } : {}),
    fifoIds: {
      messageGroupId:
        group !== undefined && group !== '' ? toFifoIdentifier(group) : deduplicationId,
      deduplicationId,
    },
  }
}

/**
 * Redrive on SQS: receive dead letters ten at a time, copy them to the target with the
 * adapter's own `send`, then delete the ones the target confirmed. SQS has no move, so this
 * is a copy and a delete: a call that stops between the two leaves a dead letter that was
 * already copied, and it is copied again when it is received again. A FIFO target drops that
 * second copy within its five-minute window (see {@link copyOf}); a standard one delivers it
 * twice. Nothing is lost: a dead letter is deleted only once its copy is confirmed.
 *
 * Works for dead letters this adapter copied and for ones SQS moved on its own (the redrive
 * policy), since both keep the original body and attributes. The receive count of the dead
 * letter does not carry over: the copy starts at attempt 1.
 *
 * An empty receive ends the call, but it does not say the queue is empty: dead letters held by
 * an earlier call whose copy failed, or by a call still running, are there but hidden. So
 * `remaining` then comes from the queue's own counts, which see them.
 */
export function createRedrive(deps: {
  readonly sqs: SQSClient
  readonly queues: Queues
  readonly send: Send
}): Redrive {
  const { sqs, queues, send } = deps

  return async (deadLetter, target, request) => {
    const { limit, signal } = request
    signal?.throwIfAborted()
    // The target is resolved (and, in `manage` mode, created) as a send to it would be. The
    // dead-letter queue is only looked up: one that does not exist holds nothing to move.
    await queues.resolve(target, request.queues)
    const sourceUrl = await queues.findUrl(deadLetter, signal)
    if (sourceUrl === undefined) return { moved: 0, remaining: false }

    const settle = createSettleCalls({ sqs, queueUrl: sourceUrl, queue: deadLetter })
    const deleteDeadLetters = (dead: readonly ReceivedMessage[]): Promise<string[]> =>
      settle.deleteMessages(
        parseReceipts(dead.map((message) => message.receipt)).map((r) => r.handle)
      )
    // `receiveMessages` cancels its wait on a signal; without one the wait simply runs out.
    const receiveSignal = signal ?? new AbortController().signal

    // A function, so the check reads the signal as it is after each await.
    const aborted = (): boolean => signal?.aborted === true
    // Whether the queue still holds anything, hidden dead letters included. SQS's counts are
    // approximate, which is enough for a hint. A read that fails says it may: a replay should
    // not end, nor lose what this call moved, over a hint.
    const anyLeft = async (): Promise<boolean> => {
      try {
        const counts = await readQueueMessageCounts(sqs, sourceUrl, signal)
        return counts !== undefined && counts.visible + counts.delayed + counts.inFlight > 0
      } catch {
        return true
      }
    }

    let moved = 0
    try {
      while (moved < limit) {
        if (aborted()) return { moved, remaining: true }
        const received = await receiveMessages(sqs, {
          queueUrl: sourceUrl,
          max: Math.min(MAX_BATCH_ENTRIES, limit - moved),
          waitTimeSeconds: RECEIVE_WAIT_SECONDS,
          visibilityTimeoutSeconds: HOLD_SECONDS,
          signal: receiveSignal,
        })
        // An empty long poll: nothing this call can take now. A cancelled one says nothing.
        if (received.length === 0) return { moved, remaining: aborted() || (await anyLeft()) }

        const dead = received.map((message) => toPullMessage(message))
        try {
          await send(target, dead.map(copyOf), { queues: request.queues }, signal)
        } catch (error) {
          // Delete the dead letters whose copy the target confirmed, and count them. The rest
          // stay held and come back after the hold; any other failure says nothing about what
          // landed, so nothing is deleted and every one of them is copied again later.
          if (error instanceof PartialSendError) {
            const copied = dead.filter((_, position) => !error.unsent.has(position))
            await deleteDeadLetters(copied)
            moved += copied.length
          }
          throw error
        }
        await deleteDeadLetters(dead)
        moved += dead.length
      }
    } catch (error) {
      // A call that moved dead letters before it failed reports them, with the failure: a
      // caller that never learned of them would move as many again from its limit. A failure
      // that persists comes back from the next call, which moves nothing before it.
      if (moved > 0) return { moved, remaining: true, failure: error }
      throw error
    }
    return { moved, remaining: true }
  }
}
