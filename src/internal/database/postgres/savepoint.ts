import type { DatabaseTransaction } from '../connection'
import { quoteIdentifier } from './sql'

// Savepoints opened so far in each transaction. Entries go away with the transaction object.
const savepointsOpened = new WeakMap<DatabaseTransaction, number>()

/**
 * Returns a savepoint name that no earlier savepoint in the same transaction has used.
 *
 * The name ends in a per-transaction counter (`<prefix>_1`, `<prefix>_2`, ...) instead of a
 * random UUID. On PostgreSQL 16 and earlier with `pg_stat_statements.track_utility` on, the
 * savepoint name is part of the tracked statement identity, so a random name added never-repeated
 * entries per nested transaction and evicted application queries. A per-transaction counter keeps
 * names unique within the transaction while repeating across transactions. For each prefix and
 * command (`SAVEPOINT`, `RELEASE`, or `ROLLBACK TO`), the number of distinct statements is bounded
 * by the number of savepoints opened within a single transaction.
 */
export function nextSavepointName(tnx: DatabaseTransaction, prefix: string): string {
  const count = (savepointsOpened.get(tnx) ?? 0) + 1
  savepointsOpened.set(tnx, count)
  return quoteIdentifier(`${prefix}_${count}`)
}
