import type { DatabaseTransaction, DatabaseTransactionalExecutor } from '@internal/database'
import { describe, expect, it, vi } from 'vitest'
import { PgVectorStore } from './adapter/pgvector'
import { createVectorTransactionPgResolver, PgVectorMetadataDB } from './pg'

function createMockTransaction() {
  const query = vi.fn().mockResolvedValue({ rows: [], rowCount: 0 })
  const trx: DatabaseTransaction = {
    query,
    commit: vi.fn().mockResolvedValue(undefined),
    rollback: vi.fn().mockResolvedValue(undefined),
    isCompleted: vi.fn().mockReturnValue(false),
  }
  return { query, trx }
}

describe('Vector PostgreSQL savepoint naming', () => {
  it('numbers nested PgVectorMetadataDB savepoints sequentially and rolls back matching names', async () => {
    const { query, trx } = createMockTransaction()
    const db = new PgVectorMetadataDB(trx)

    await db.withTransaction(async (nested) => {
      await expect(
        nested.withTransaction(async () => {
          throw new Error('nested vector metadata failure')
        })
      ).rejects.toThrow('nested vector metadata failure')
    })

    expect(query.mock.calls.map(([sql]) => sql)).toEqual([
      'SAVEPOINT "vector_metadata_transaction_1"',
      'SAVEPOINT "vector_metadata_transaction_2"',
      'ROLLBACK TO SAVEPOINT "vector_metadata_transaction_2"',
      'RELEASE SAVEPOINT "vector_metadata_transaction_2"',
      'RELEASE SAVEPOINT "vector_metadata_transaction_1"',
    ])
  })

  it('numbers PgVectorStore savepoints deterministically inside an active metadata transaction', async () => {
    const { query, trx } = createMockTransaction()
    const rootDb: DatabaseTransactionalExecutor = {
      query: vi.fn().mockResolvedValue({ rows: [], rowCount: 0 }),
      beginTransaction: vi.fn().mockResolvedValue(trx),
    }
    const metadataDb = new PgVectorMetadataDB(rootDb)
    const vectorStore = new PgVectorStore(createVectorTransactionPgResolver(rootDb))

    await metadataDb.withTransaction(async () => {
      await vectorStore.createVectorIndex({
        vectorBucketName: 'bucket-1',
        indexName: 'index-1',
        dataType: 'float32',
        dimension: 4,
        distanceMetric: 'cosine',
      })
      await vectorStore.createVectorIndex({
        vectorBucketName: 'bucket-1',
        indexName: 'index-2',
        dataType: 'float32',
        dimension: 4,
        distanceMetric: 'cosine',
      })
    })

    const savepoints = query.mock.calls
      .map(([sql]) => String(sql))
      .filter((sql) => sql.includes('SAVEPOINT'))

    expect(savepoints).toEqual([
      'SAVEPOINT "pgvector_store_1"',
      'RELEASE SAVEPOINT "pgvector_store_1"',
      'SAVEPOINT "pgvector_store_2"',
      'RELEASE SAVEPOINT "pgvector_store_2"',
    ])
  })
})
