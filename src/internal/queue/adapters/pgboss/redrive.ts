import type { PgBoss } from 'pg-boss'
import type { RedriveRequest, RedriveResult } from '../../manager/adapter'

/**
 * Redrive on pg-boss's own `redrive()`: one statement that re-creates up to `limit` waiting
 * dead-letter jobs on `target`, oldest first, and deletes them from the dead-letter queue. A
 * move is one transaction, so a failure cannot lose or duplicate a job.
 *
 * A re-created job is a fresh one (new id, `retry_count` 0) carrying the dead letter's data,
 * which is the adapter's envelope (payload, headers, key), its singleton key and its trace
 * context, under the target queue's policy and retry columns as they are now.
 *
 * Every waiting job in the dead-letter queue goes to `target`, whatever queue it came from:
 * the manager only redrives a dead-letter queue that one queue owns.
 *
 * A job the target's policy refuses (an `exclusive`, `singleton` or `stately` queue that
 * already holds a job with its singleton key) is not moved: pg-boss fails it in place, with
 * the reason as its output, where it can still be read. It no longer counts as remaining.
 */
export async function redrive(
  boss: PgBoss,
  deadLetter: string,
  target: string,
  request: RedriveRequest
): Promise<RedriveResult> {
  request.signal?.throwIfAborted()
  const moved = await boss.redrive(deadLetter, { destination: target, limit: request.limit })
  // Stopped at the limit: more may be left, which is all `remaining` promises.
  if (moved >= request.limit) return { moved, remaining: true }
  try {
    // A probe for one more candidate, under the same filter the move used.
    const left = await boss.previewRedrive(deadLetter, { destination: target, limit: 1 })
    return { moved, remaining: left.total > 0 }
  } catch (error) {
    // The move is committed: report it, or the caller would move as many again from its limit.
    if (moved > 0) return { moved, remaining: true, failure: error }
    throw error
  }
}
