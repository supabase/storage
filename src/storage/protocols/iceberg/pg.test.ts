import type { DatabaseTransaction } from '@internal/database'
import { describe, expect, it, vi } from 'vitest'
import { PgMetastore } from './pg'

function createMetastore(query: ReturnType<typeof vi.fn>, multiTenant = false) {
  return new PgMetastore({ query } as never, {
    multiTenant,
    schema: 'storage',
  })
}

function getLastStatement(query: ReturnType<typeof vi.fn>): string {
  const [statement] = query.mock.calls.at(-1) || []

  if (!statement) {
    throw new Error('No query calls found')
  }

  if (typeof statement === 'string') {
    return statement
  }

  if (typeof statement === 'object' && 'text' in statement) {
    return String(statement.text)
  }

  throw new Error('Expected a DatabaseStatement query with text property')
}

describe('PgMetastore.countCatalogs', () => {
  it('excludes soft-deleted catalogs by default', async () => {
    const query = vi.fn().mockResolvedValue({ rows: [{ count: 5 }] })
    const metastore = createMetastore(query)

    await metastore.countCatalogs({
      tenantId: 'tenant-id',
      limit: 100,
    })

    const statement = getLastStatement(query)
    expect(statement).toContain('deleted_at IS NULL')
  })

  it('includes soft-deleted catalogs when deleted parameter is true', async () => {
    const query = vi.fn().mockResolvedValue({ rows: [{ count: 10 }] })
    const metastore = createMetastore(query)

    await metastore.countCatalogs({
      tenantId: 'tenant-id',
      limit: 100,
      deleted: true,
    })

    const statement = getLastStatement(query)
    expect(statement).not.toContain('deleted_at IS NULL')
  })
})

describe('PgMetastore.countNamespaces', () => {
  it('filters namespaces by catalog_id and tenant_id', async () => {
    let capturedValues: unknown[] | undefined
    const query = vi.fn().mockImplementation(async (statement: { values?: unknown[] }) => {
      capturedValues = statement.values ? [...statement.values] : undefined
      return { rows: [{ count: 4 }] }
    })
    const metastore = createMetastore(query, true)

    const count = await metastore.countNamespaces({
      catalogId: 'catalog-2',
      tenantId: 'tenant-id',
      limit: 11,
    })

    expect(count).toBe(4)
    const statement = getLastStatement(query)
    expect(statement).toContain('WHERE catalog_id = $1 AND tenant_id = $2')
    expect(statement).toContain('LIMIT $3')
    expect(capturedValues).toEqual(['catalog-2', 'tenant-id', 11])
  })
})

describe('PgMetastore.findNamespaceByName', () => {
  it('omits FOR KEY SHARE by default and appends it when requested', async () => {
    const query = vi.fn().mockResolvedValue({
      rows: [{ id: 'ns-1', name: 'ns_one', bucket_name: 'warehouse', metadata: {} }],
    })
    const metastore = createMetastore(query, true)

    await metastore.findNamespaceByName({
      tenantId: 'tenant-id',
      catalogId: 'catalog-1',
      name: 'ns_one',
    })
    expect(getLastStatement(query)).not.toContain('FOR KEY SHARE')

    await metastore.findNamespaceByName({
      tenantId: 'tenant-id',
      catalogId: 'catalog-1',
      name: 'ns_one',
      forKeyShare: true,
    })
    expect(getLastStatement(query)).toMatch(/LIMIT 1\s+FOR KEY SHARE/)
  })
})

describe('PgMetastore.transaction savepoints', () => {
  it('numbers savepoints sequentially per transaction and rolls back matching names', async () => {
    const query = vi.fn().mockResolvedValue({ rows: [], rowCount: 0 })
    const tnx: DatabaseTransaction = {
      query,
      commit: vi.fn().mockResolvedValue(undefined),
      rollback: vi.fn().mockResolvedValue(undefined),
      isCompleted: vi.fn().mockReturnValue(false),
    }
    const metastore = new PgMetastore(tnx, {
      multiTenant: false,
      schema: 'storage',
    })

    await metastore.transaction(async (nested) => {
      await expect(
        nested.transaction(async () => {
          throw new Error('nested failure')
        })
      ).rejects.toThrow('nested failure')
    })

    expect(query.mock.calls.map(([sql]) => sql)).toEqual([
      'SAVEPOINT "iceberg_pg_transaction_1"',
      'SAVEPOINT "iceberg_pg_transaction_2"',
      'ROLLBACK TO SAVEPOINT "iceberg_pg_transaction_2"',
      'RELEASE SAVEPOINT "iceberg_pg_transaction_2"',
      'RELEASE SAVEPOINT "iceberg_pg_transaction_1"',
    ])
  })
})

describe('PgMetastore.listTables', () => {
  it('applies a stable ordered limit and offset for a continuation page', async () => {
    const query = vi.fn().mockResolvedValue({ rows: [] })
    const metastore = createMetastore(query)

    await metastore.listTables({
      tenantId: 'tenant-id',
      namespaceId: 'namespace-id',
      pageSize: 3,
      offset: 2,
    })

    const statement = getLastStatement(query)
    expect(statement).toContain('ORDER BY created_at ASC, id ASC')
    expect(statement).toContain('LIMIT $2')
    expect(statement).toContain('OFFSET $3')
    expect(query.mock.calls.at(-1)?.[0].values).toEqual(['namespace-id', 3, 2])
  })
})
