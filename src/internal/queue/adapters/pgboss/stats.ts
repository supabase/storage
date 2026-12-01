import type { PgBoss } from 'pg-boss'
import {
  type BoundedCount,
  DEFAULT_STATS_COUNT_CAP,
  type StatsQuery,
  type StatsReport,
} from '../../manager/stats'

interface GaugeRow {
  readonly queue: string
  /** Rows the due scan read, at most `cap + 1`. */
  readonly due_scanned: number
  readonly due_backlog: number
  readonly due_retry: number
  /** Rows the later scan read, at most `cap + 1`. */
  readonly later_scanned: number
  readonly later_backlog: number
  readonly later_retry: number
  readonly oldest_ms: number
  readonly active: number
  /** Only when the query asks for redrive conflicts. */
  readonly conflicts?: number
}

/**
 * Sampled gauges from pg-boss's own job states: `created` jobs are the backlog (delayed ones
 * included, from the moment they are sent), `active` jobs are in flight, `retry` jobs are the
 * parked set (due once `start_after` has passed).
 *
 * One statement, three capped reads per queue. Queued jobs (`created` and `retry`) are read in
 * two `limit cap + 1` scans through pg-boss's partial index on queued jobs (`where state <
 * 'active' and not blocked`; `not blocked` changes no count here but is what makes that index
 * eligible), split on whether `start_after` has passed:
 *
 * - the due scan: what a worker could take now, waiting sends and retries that are due. It
 *   gives the due retries and the oldest age.
 * - the later scan: delayed sends and retries parked for later.
 *
 * The backlog and the retry total add the two up. The split is what keeps the due figures
 * honest: retries parked for hours cannot fill the due scan's cap and hide the jobs waiting
 * now. The index is not keyed by state, so a read per state would fetch every queued row of
 * the other states to find its own. It is keyed by `start_after`, so each scan passes over
 * the other's rows inside the index, without fetching them. Within a scan the cap is shared:
 * past it that scan's figures are floors (a retry count that is truly zero included), and so
 * are the totals built from it. Nothing indexes active jobs by state: that read walks the
 * queue's rows through the primary key, retained completed history included.
 *
 * `oldestBacklogAgeMs` is the age of the oldest `created` job that is already due, so a
 * deliberate delay never reads as lag.
 *
 * Redrive conflicts, when asked for, are the `failed` jobs pg-boss's `redrive()` left in place
 * with the reason `redrive_conflict` as their output. Nothing indexes failed jobs either: the
 * read walks the queue's rows, which on a dead-letter queue are its dead letters.
 */
export async function statsReport(
  boss: PgBoss,
  schema: string,
  query?: StatsQuery,
  signal?: AbortSignal
): Promise<StatsReport> {
  signal?.throwIfAborted()
  const cap = query?.countCap ?? DEFAULT_STATS_COUNT_CAP
  const conflicts =
    query?.redriveConflicts === true
      ? `,
            (select count(*) from (select 1 from "${schema}".job j
               where j.name = q.name and j.state = 'failed'
                 and j.output->>'reason' = 'redrive_conflict'
               limit $2::int + 1) r)::int as conflicts`
      : ''
  const { rows } = await boss.getDb().executeSql(
    `select q.name as queue,
            due.scanned as due_scanned, due.backlog as due_backlog, due.retry as due_retry,
            due.oldest_ms,
            later.scanned as later_scanned, later.backlog as later_backlog,
            later.retry as later_retry,
            (select count(*) from (select 1 from "${schema}".job j
               where j.name = q.name and j.state = 'active'
               limit $2::int + 1) a)::int as active${conflicts}
       from "${schema}".queue q
       cross join lateral (
         select count(*)::int as scanned,
                (count(*) filter (where c.state = 'created'))::int as backlog,
                (count(*) filter (where c.state = 'retry'))::int as retry,
                coalesce(greatest(0, extract(epoch from now() - min(c.created_on)
                  filter (where c.state = 'created')) * 1000), 0)::float8 as oldest_ms
           from (select j.state, j.created_on from "${schema}".job j
                  where j.name = q.name and j.state < 'active' and not j.blocked
                    and j.start_after <= now()
                  limit $2::int + 1) c
       ) due
       cross join lateral (
         select count(*)::int as scanned,
                (count(*) filter (where c.state = 'created'))::int as backlog,
                (count(*) filter (where c.state = 'retry'))::int as retry
           from (select j.state from "${schema}".job j
                  where j.name = q.name and j.state < 'active' and not j.blocked
                    and j.start_after > now()
                  limit $2::int + 1) c
       ) later
      where $1::text[] is null or q.name = any($1)
      order by q.name`,
    [query?.queues === undefined ? null : [...query.queues], cap]
  )

  const bounded = (n: number, floor = false): BoundedCount =>
    n > cap || floor ? { count: Math.min(cap, n), saturated: true } : { count: n, saturated: false }
  return {
    queues: (rows as GaugeRow[]).map((row) => {
      const dueFloor = row.due_scanned > cap
      const floor = dueFloor || row.later_scanned > cap
      return {
        queue: row.queue,
        backlog: bounded(row.due_backlog + row.later_backlog, floor),
        inFlight: bounded(row.active),
        retryParked: {
          total: bounded(row.due_retry + row.later_retry, floor),
          due: bounded(row.due_retry, dueFloor),
        },
        oldestBacklogAgeMs: Math.round(row.oldest_ms),
        ...(row.conflicts !== undefined ? { redriveConflicts: bounded(row.conflicts) } : {}),
      }
    }),
  }
}
