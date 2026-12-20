import type { DatabaseTransaction } from '../connection'
import { nextSavepointName } from './savepoint'

function transaction(): DatabaseTransaction {
  return {} as DatabaseTransaction
}

describe('nextSavepointName', () => {
  test('numbers savepoints monotonically per transaction and repeats across transactions', () => {
    // On PostgreSQL 16 and earlier, pg_stat_statements includes the savepoint name in the tracked
    // utility statement identity, so repeating names across transactions keeps entries bounded.
    // PostgreSQL resolves RELEASE and ROLLBACK TO to the most recent active savepoint with a given
    // name. Releasing an older active savepoint succeeds and destroys all younger savepoints.
    // With unique names within a transaction, a later RELEASE or ROLLBACK TO for a savepoint that
    // was already released or otherwise removed fails with an error. Reusing the name could
    // silently target a newer savepoint.
    const names = (tnx: DatabaseTransaction) => [
      nextSavepointName(tnx, 'storage_pg_query'),
      nextSavepointName(tnx, 'storage_pg_query'),
      nextSavepointName(tnx, 'storage_pg_query'),
    ]

    const first = names(transaction())
    expect(first).toEqual(['"storage_pg_query_1"', '"storage_pg_query_2"', '"storage_pg_query_3"'])
    expect(names(transaction())).toEqual(first)
  })

  test('keeps names distinct and repeatable across prefixes in the same transaction', () => {
    const run = (tnx: DatabaseTransaction) => [
      nextSavepointName(tnx, 'storage_pg_query'),
      nextSavepointName(tnx, 'vector_metadata_transaction'),
      nextSavepointName(tnx, 'pgvector_store'),
    ]

    const first = run(transaction())
    expect(new Set(first).size).toBe(3)
    expect(run(transaction())).toEqual(first)
  })
})
