import { ERRORS, ErrorCode } from '@internal/errors'
import { logger, logSchema } from '@internal/monitoring'
import type { Sharder } from '@internal/sharding'
import { assert, describe, expect, it, vi } from 'vitest'
import type { Metastore } from '../metastore'
import { IcebergErrorType } from './errors'
import type { CatalogAuthType } from './rest-catalog-client'
import { SUPPORTED_ICEBERG_ENDPOINTS, TenantAwareRestCatalog } from './tenant-catalog'

function createCatalog(metastore: Partial<Metastore>, sharding: Partial<Sharder> = {}) {
  const auth: CatalogAuthType = {
    authorize: (req) => req,
  }

  return new TenantAwareRestCatalog({
    tenantId: 'tenant-id',
    restCatalogUrl: 'https://catalog.example.com/v1',
    metastore: metastore as unknown as Metastore,
    auth,
    sharding: sharding as Sharder,
    limits: {
      maxCatalogsCount: 10,
      maxNamespaceCount: 10,
      maxTableCount: 10,
    },
  })
}

function expectNoSuchCatalog(error: Promise<unknown>) {
  return expect(error).rejects.toMatchObject({
    code: ErrorCode.NoSuchCatalog,
    message: 'Catalog name "warehouse" not found',
  })
}

describe('TenantAwareRestCatalog exists checks', () => {
  it('maps a local missing table row to NoSuchTableException', async () => {
    const fetchMock = vi.fn()
    vi.stubGlobal('fetch', fetchMock)

    const catalog = createCatalog({
      findCatalogByName: vi.fn().mockResolvedValue({ id: 'catalog-id', name: 'warehouse' }),
      findNamespaceByName: vi.fn().mockResolvedValue({ id: 'namespace-id', name: 'namespace' }),
      findTableByName: vi.fn().mockRejectedValue(ERRORS.NoSuchKey('table')),
    })

    await expect(
      catalog.tableExists({ warehouse: 'warehouse', namespace: 'namespace', table: 'table' })
    ).rejects.toMatchObject({
      code: 404,
      message: 'Table not found',
      type: IcebergErrorType.NoSuchTableException,
    })

    expect(fetchMock).not.toHaveBeenCalled()
  })

  it('keeps a missing warehouse distinct for tableExists', async () => {
    const fetchMock = vi.fn()
    vi.stubGlobal('fetch', fetchMock)

    const catalog = createCatalog({
      findCatalogByName: vi.fn().mockRejectedValue(ERRORS.NoSuchCatalog('warehouse')),
    })

    await expectNoSuchCatalog(
      catalog.tableExists({ warehouse: 'warehouse', namespace: 'namespace', table: 'table' })
    )

    expect(fetchMock).not.toHaveBeenCalled()
  })

  it('maps a local missing namespace row to NoSuchNamespaceException for tableExists', async () => {
    const fetchMock = vi.fn()
    vi.stubGlobal('fetch', fetchMock)

    const catalog = createCatalog({
      findCatalogByName: vi.fn().mockResolvedValue({ id: 'catalog-id', name: 'warehouse' }),
      findNamespaceByName: vi.fn().mockRejectedValue(ERRORS.NoSuchKey('namespace')),
    })

    await expect(
      catalog.tableExists({ warehouse: 'warehouse', namespace: 'namespace', table: 'table' })
    ).rejects.toMatchObject({
      code: 404,
      message: 'Namespace not found',
      type: IcebergErrorType.NoSuchNamespaceException,
    })

    expect(fetchMock).not.toHaveBeenCalled()
  })

  it('keeps a missing warehouse distinct for namespaceExists', async () => {
    const fetchMock = vi.fn()
    vi.stubGlobal('fetch', fetchMock)

    const catalog = createCatalog({
      findCatalogByName: vi.fn().mockRejectedValue(ERRORS.NoSuchCatalog('warehouse')),
    })

    await expectNoSuchCatalog(
      catalog.namespaceExists({ warehouse: 'warehouse', namespace: 'namespace' })
    )

    expect(fetchMock).not.toHaveBeenCalled()
  })

  it('forwards tableExists to the upstream catalog with shard_key as warehouse and tenant-prefixed namespace', async () => {
    const fetchMock = vi.fn<typeof fetch>(async () => new Response(null, { status: 204 }))
    vi.stubGlobal('fetch', fetchMock)

    const catalog = createCatalog({
      findCatalogByName: vi.fn().mockResolvedValue({ id: 'catalog-id', name: 'warehouse' }),
      findNamespaceByName: vi.fn().mockResolvedValue({ id: 'abc-def-ghi', name: 'namespace' }),
      findTableByName: vi
        .fn()
        .mockResolvedValue({ id: 'table-id', name: 'table', shard_key: 'shard-1' }),
    })

    await expect(
      catalog.tableExists({ warehouse: 'warehouse', namespace: 'namespace', table: 'table' })
    ).resolves.toBeUndefined()

    expect(fetchMock).toHaveBeenCalledTimes(1)
    const [fetchedInput, init] = fetchMock.mock.calls[0]
    const url = new URL(String(fetchedInput))
    expect(init?.method).toBe('HEAD')
    expect(url.pathname).toBe('/v1/shard-1/namespaces/tenant-id_abc_def_ghi/tables/table')
  })

  it('throws ShardNotFound when the local table row has no shard_key', async () => {
    const fetchMock = vi.fn()
    vi.stubGlobal('fetch', fetchMock)

    const catalog = createCatalog({
      findCatalogByName: vi.fn().mockResolvedValue({ id: 'catalog-id', name: 'warehouse' }),
      findNamespaceByName: vi.fn().mockResolvedValue({ id: 'namespace-id', name: 'namespace' }),
      findTableByName: vi.fn().mockResolvedValue({ id: 'table-id', name: 'table' }),
    })

    await expect(
      catalog.tableExists({ warehouse: 'warehouse', namespace: 'namespace', table: 'table' })
    ).rejects.toMatchObject({
      code: ErrorCode.ShardNotFound,
    })

    expect(fetchMock).not.toHaveBeenCalled()
  })

  it('resolves namespaceExists from the local metastore without an HTTP call', async () => {
    const fetchMock = vi.fn()
    vi.stubGlobal('fetch', fetchMock)

    const findNamespaceByName = vi.fn().mockResolvedValue({ id: 'namespace-id', name: 'namespace' })
    const catalog = createCatalog({
      findCatalogByName: vi.fn().mockResolvedValue({ id: 'catalog-id', name: 'warehouse' }),
      findNamespaceByName,
    })

    await expect(
      catalog.namespaceExists({ warehouse: 'warehouse', namespace: 'namespace' })
    ).resolves.toBeUndefined()

    expect(findNamespaceByName).toHaveBeenCalledWith({
      tenantId: 'tenant-id',
      name: 'namespace',
      catalogId: 'catalog-id',
    })
    expect(fetchMock).not.toHaveBeenCalled()
  })

  it('maps a local missing namespace row to NoSuchNamespaceException', async () => {
    const fetchMock = vi.fn()
    vi.stubGlobal('fetch', fetchMock)

    const catalog = createCatalog({
      findCatalogByName: vi.fn().mockResolvedValue({ id: 'catalog-id', name: 'warehouse' }),
      findNamespaceByName: vi.fn().mockRejectedValue(ERRORS.NoSuchKey('namespace')),
    })

    await expect(
      catalog.namespaceExists({ warehouse: 'warehouse', namespace: 'namespace' })
    ).rejects.toMatchObject({
      code: 404,
      message: 'Namespace not found',
      type: IcebergErrorType.NoSuchNamespaceException,
    })

    expect(fetchMock).not.toHaveBeenCalled()
  })
})

describe('TenantAwareRestCatalog metadata loads', () => {
  it('keeps a missing warehouse distinct for loadTable', async () => {
    const fetchMock = vi.fn()
    vi.stubGlobal('fetch', fetchMock)

    const catalog = createCatalog({
      findCatalogByName: vi.fn().mockRejectedValue(ERRORS.NoSuchCatalog('warehouse')),
    })

    await expectNoSuchCatalog(
      catalog.loadTable({ warehouse: 'warehouse', namespace: 'namespace', table: 'table' })
    )

    expect(fetchMock).not.toHaveBeenCalled()
  })

  it('maps a local missing namespace row to NoSuchNamespaceException for loadTable', async () => {
    const fetchMock = vi.fn()
    vi.stubGlobal('fetch', fetchMock)

    const catalog = createCatalog({
      findCatalogByName: vi.fn().mockResolvedValue({ id: 'catalog-id', name: 'warehouse' }),
      findNamespaceByName: vi.fn().mockRejectedValue(ERRORS.NoSuchKey('namespace')),
    })

    await expect(
      catalog.loadTable({ warehouse: 'warehouse', namespace: 'namespace', table: 'table' })
    ).rejects.toMatchObject({
      code: 404,
      message: 'Namespace not found',
      type: IcebergErrorType.NoSuchNamespaceException,
    })

    expect(fetchMock).not.toHaveBeenCalled()
  })

  it('maps a local missing table row to NoSuchTableException for loadTable', async () => {
    const fetchMock = vi.fn()
    vi.stubGlobal('fetch', fetchMock)

    const catalog = createCatalog({
      findCatalogByName: vi.fn().mockResolvedValue({ id: 'catalog-id', name: 'warehouse' }),
      findNamespaceByName: vi.fn().mockResolvedValue({ id: 'namespace-id', name: 'namespace' }),
      findTableByName: vi.fn().mockRejectedValue(ERRORS.NoSuchKey('table')),
    })

    await expect(
      catalog.loadTable({ warehouse: 'warehouse', namespace: 'namespace', table: 'table' })
    ).rejects.toMatchObject({
      code: 404,
      message: 'Table not found',
      type: IcebergErrorType.NoSuchTableException,
    })

    expect(fetchMock).not.toHaveBeenCalled()
  })

  it('throws ShardNotFound when the loadTable row has no shard_key', async () => {
    const fetchMock = vi.fn()
    vi.stubGlobal('fetch', fetchMock)

    const catalog = createCatalog({
      findCatalogByName: vi.fn().mockResolvedValue({ id: 'catalog-id', name: 'warehouse' }),
      findNamespaceByName: vi.fn().mockResolvedValue({ id: 'namespace-id', name: 'namespace' }),
      findTableByName: vi.fn().mockResolvedValue({ id: 'table-id', name: 'table' }),
    })

    await expect(
      catalog.loadTable({ warehouse: 'warehouse', namespace: 'namespace', table: 'table' })
    ).rejects.toMatchObject({
      code: ErrorCode.ShardNotFound,
    })

    expect(fetchMock).not.toHaveBeenCalled()
  })

  it('keeps a missing warehouse distinct for loadNamespaceMetadata', async () => {
    const fetchMock = vi.fn()
    vi.stubGlobal('fetch', fetchMock)

    const catalog = createCatalog({
      findCatalogByName: vi.fn().mockRejectedValue(ERRORS.NoSuchCatalog('warehouse')),
    })

    await expectNoSuchCatalog(
      catalog.loadNamespaceMetadata({ warehouse: 'warehouse', namespace: 'namespace' })
    )

    expect(fetchMock).not.toHaveBeenCalled()
  })

  it('maps a local missing namespace row to NoSuchNamespaceException for loadNamespaceMetadata', async () => {
    const fetchMock = vi.fn()
    vi.stubGlobal('fetch', fetchMock)

    const catalog = createCatalog({
      findCatalogByName: vi.fn().mockResolvedValue({ id: 'catalog-id', name: 'warehouse' }),
      findNamespaceByName: vi.fn().mockRejectedValue(ERRORS.NoSuchKey('namespace')),
    })

    await expect(
      catalog.loadNamespaceMetadata({ warehouse: 'warehouse', namespace: 'namespace' })
    ).rejects.toMatchObject({
      code: 404,
      message: 'Namespace not found',
      type: IcebergErrorType.NoSuchNamespaceException,
    })

    expect(fetchMock).not.toHaveBeenCalled()
  })

  it('maps a local missing namespace row to NoSuchNamespaceException for listTables', async () => {
    const fetchMock = vi.fn()
    vi.stubGlobal('fetch', fetchMock)
    const listTables = vi.fn()

    const catalog = createCatalog({
      findCatalogByName: vi.fn().mockResolvedValue({ id: 'catalog-id', name: 'warehouse' }),
      findNamespaceByName: vi.fn().mockRejectedValue(ERRORS.NoSuchKey('namespace')),
      listTables,
    })

    await expect(
      catalog.listTables({ warehouse: 'warehouse', namespace: 'namespace' })
    ).rejects.toMatchObject({
      code: 404,
      message: 'Namespace not found',
      type: IcebergErrorType.NoSuchNamespaceException,
    })

    expect(listTables).not.toHaveBeenCalled()
    expect(fetchMock).not.toHaveBeenCalled()
  })

  it('paginates tables by name cursor across variable page sizes and deletions', async () => {
    let rows = ['alpha', 'beta', 'delta', 'gamma'].map((name) => ({
      id: name,
      name,
      catalog_id: 'catalog-id',
      bucket_name: 'warehouse',
      namespace_id: 'namespace-id',
      location: '',
    }))
    const listTables = vi.fn(
      ({ afterName, pageSize }: { afterName?: string; pageSize?: number }) => {
        const filtered = afterName ? rows.filter((row) => row.name > afterName) : rows
        return Promise.resolve(pageSize === undefined ? filtered : filtered.slice(0, pageSize))
      }
    )

    const catalog = createCatalog({
      findCatalogByName: vi.fn().mockResolvedValue({ id: 'catalog-id', name: 'warehouse' }),
      findNamespaceByName: vi.fn().mockResolvedValue({ id: 'namespace-id', name: 'namespace' }),
      listTables,
    })

    const firstPage = await catalog.listTables({
      warehouse: 'warehouse',
      namespace: 'namespace',
      pageSize: 2,
      pageToken: '',
    })

    expect(firstPage.identifiers).toEqual([
      { name: 'alpha', namespace: ['namespace'] },
      { name: 'beta', namespace: ['namespace'] },
    ])
    assert(firstPage['next-page-token'])

    // Dropping already-returned rows must not skip unseen tables on subsequent pages.
    rows = rows.filter((row) => row.name !== 'alpha' && row.name !== 'beta')

    const secondPage = await catalog.listTables({
      warehouse: 'warehouse',
      namespace: 'namespace',
      pageSize: 1,
      pageToken: firstPage['next-page-token'],
    })

    expect(secondPage.identifiers).toEqual([{ name: 'delta', namespace: ['namespace'] }])
    assert(secondPage['next-page-token'])

    const finalPage = await catalog.listTables({
      warehouse: 'warehouse',
      namespace: 'namespace',
      pageToken: secondPage['next-page-token'],
    })

    expect(finalPage.identifiers).toEqual([{ name: 'gamma', namespace: ['namespace'] }])
    expect(finalPage['next-page-token']).toBeNull()
    expect(listTables).toHaveBeenNthCalledWith(1, {
      tenantId: 'tenant-id',
      pageSize: 3,
      afterName: undefined,
      namespaceId: 'namespace-id',
    })
    expect(listTables).toHaveBeenNthCalledWith(2, {
      tenantId: 'tenant-id',
      pageSize: 2,
      afterName: 'beta',
      namespaceId: 'namespace-id',
    })
    expect(listTables).toHaveBeenNthCalledWith(3, {
      tenantId: 'tenant-id',
      pageSize: undefined,
      afterName: 'delta',
      namespaceId: 'namespace-id',
    })
  })

  it('returns a null token when the namespace ends on an exact page boundary', async () => {
    const listTables = vi.fn().mockResolvedValue([{ name: 'alpha' }, { name: 'beta' }])
    const catalog = createCatalog({
      findCatalogByName: vi.fn().mockResolvedValue({ id: 'catalog-id', name: 'warehouse' }),
      findNamespaceByName: vi.fn().mockResolvedValue({ id: 'namespace-id', name: 'namespace' }),
      listTables,
    })

    const result = await catalog.listTables({
      warehouse: 'warehouse',
      namespace: 'namespace',
      pageSize: 2,
      pageToken: '',
    })

    expect(result.identifiers).toEqual([
      { name: 'alpha', namespace: ['namespace'] },
      { name: 'beta', namespace: ['namespace'] },
    ])
    expect(result['next-page-token']).toBeNull()
    expect(listTables).toHaveBeenCalledWith({
      tenantId: 'tenant-id',
      pageSize: 3,
      afterName: undefined,
      namespaceId: 'namespace-id',
    })
  })

  const encodeToken = (namespaceId: string, name: string) =>
    Buffer.from(JSON.stringify({ namespaceId, name })).toString('base64url')

  it.each([
    ['positive pageSize without pageToken', { pageSize: 2 }, undefined],
    ['zero pageSize without pageToken', { pageSize: 0 }, undefined],
    ['zero pageSize with an empty pageToken', { pageSize: 0, pageToken: '' }, undefined],
    [
      'zero pageSize with a continuation token',
      { pageSize: 0, pageToken: encodeToken('namespace-id', 'alpha') },
      'alpha',
    ],
  ])('lists all remaining tables for %s', async (_label, params, afterName) => {
    const listTables = vi
      .fn()
      .mockResolvedValue([{ name: 'beta' }, { name: 'delta' }, { name: 'gamma' }])
    const catalog = createCatalog({
      findCatalogByName: vi.fn().mockResolvedValue({ id: 'catalog-id', name: 'warehouse' }),
      findNamespaceByName: vi.fn().mockResolvedValue({ id: 'namespace-id', name: 'namespace' }),
      listTables,
    })

    const result = await catalog.listTables({
      warehouse: 'warehouse',
      namespace: 'namespace',
      ...params,
    })

    expect(result.identifiers.map((table) => table.name)).toEqual(['beta', 'delta', 'gamma'])
    expect(result['next-page-token']).toBeNull()
    expect(listTables).toHaveBeenCalledExactlyOnceWith({
      tenantId: 'tenant-id',
      pageSize: undefined,
      afterName,
      namespaceId: 'namespace-id',
    })
  })

  it.each([
    ['malformed string', 'not-a-valid-token'],
    ['wrong namespace', encodeToken('other-namespace', 'alpha')],
    ['empty table name', encodeToken('namespace-id', '')],
    ['nul byte in table name', encodeToken('namespace-id', 'a\u0000b')],
    ['non-canonical encoding', `${encodeToken('namespace-id', 'alpha')}===`],
  ])('rejects invalid pageToken (%s) with BadRequestException', async (_label, pageToken) => {
    const listTables = vi.fn()
    const catalog = createCatalog({
      findCatalogByName: vi.fn().mockResolvedValue({ id: 'catalog-id', name: 'warehouse' }),
      findNamespaceByName: vi.fn().mockResolvedValue({ id: 'namespace-id', name: 'namespace' }),
      listTables,
    })

    await expect(
      catalog.listTables({
        warehouse: 'warehouse',
        namespace: 'namespace',
        pageToken,
      })
    ).rejects.toMatchObject({
      code: 400,
      type: IcebergErrorType.BadRequestException,
      message: 'Invalid page token',
    })

    expect(listTables).not.toHaveBeenCalled()
  })

  it.each([-1, 1.5, Number.NaN, Number.MAX_SAFE_INTEGER + 1])(
    'rejects invalid pageSize (%s) with BadRequestException',
    async (pageSize) => {
      const listTables = vi.fn()
      const catalog = createCatalog({
        findCatalogByName: vi.fn().mockResolvedValue({ id: 'catalog-id', name: 'warehouse' }),
        findNamespaceByName: vi.fn().mockResolvedValue({ id: 'namespace-id', name: 'namespace' }),
        listTables,
      })

      await expect(
        catalog.listTables({
          warehouse: 'warehouse',
          namespace: 'namespace',
          pageSize,
        })
      ).rejects.toMatchObject({
        code: 400,
        type: IcebergErrorType.BadRequestException,
        message: 'pageSize must be a non-negative integer',
      })

      expect(listTables).not.toHaveBeenCalled()
    }
  )
})

describe('TenantAwareRestCatalog resource mutations', () => {
  it('frees the same shard resource it allocated when the catalog ID differs from its name', async () => {
    const fetchMock = vi
      .fn<typeof fetch>()
      .mockResolvedValueOnce(Response.json({ namespace: ['tenant-id_namespace_id'] }))
      .mockResolvedValueOnce(
        Response.json({
          metadata: { location: 's3://shard-1/table', 'table-uuid': 'remote-table-id' },
        })
      )
      .mockResolvedValueOnce(new Response(null, { status: 204 }))
      .mockResolvedValueOnce(Response.json({ identifiers: [] }))
      .mockResolvedValueOnce(new Response(null, { status: 204 }))
    vi.stubGlobal('fetch', fetchMock)

    const store = {
      findCatalogByName: vi.fn().mockResolvedValue({ id: 'catalog-id', name: 'warehouse' }),
      findNamespaceByName: vi.fn().mockResolvedValue({ id: 'namespace-id', name: 'namespace' }),
      findTableByName: vi
        .fn()
        .mockRejectedValueOnce(ERRORS.NoSuchKey('table'))
        .mockResolvedValue({ name: 'table', shard_id: '1', shard_key: 'shard-1' }),
      lockResource: vi.fn().mockResolvedValue(undefined),
      countTables: vi.fn().mockResolvedValue(0),
      getTnx: vi.fn().mockReturnValue({}),
      createTable: vi.fn().mockResolvedValue(undefined),
      dropTable: vi.fn().mockResolvedValue(undefined),
    }
    const withTnx = vi.fn()
    const sharding = {
      withTnx,
      reserve: vi.fn<Sharder['reserve']>().mockResolvedValue({
        reservationId: 'reservation-id',
        shardId: '1',
        shardKey: 'shard-1',
        slotNo: 0,
        leaseExpiresAt: '2099-01-01T00:00:00Z',
      }),
      confirm: vi.fn<Sharder['confirm']>().mockResolvedValue(undefined),
      freeByResource: vi.fn<Sharder['freeByResource']>().mockResolvedValue(undefined),
    }
    withTnx.mockReturnValue(sharding)
    const catalog = createCatalog(
      { ...store, transaction: vi.fn(async (callback) => callback(store)) },
      sharding
    )

    await catalog.createTable({
      warehouse: 'warehouse',
      namespace: 'namespace',
      name: 'table',
      schema: { type: 'struct', fields: [] },
      spec: { fields: [] },
    })
    await catalog.dropTable({
      warehouse: 'warehouse',
      namespace: 'namespace',
      table: 'table',
      purgeRequested: true,
    })

    const resource = {
      tenantId: 'tenant-id',
      kind: 'iceberg-table',
      bucketName: 'catalog-id',
      logicalName: 'namespace-id/table',
    }
    expect(sharding.reserve).toHaveBeenCalledExactlyOnceWith(resource)
    expect(sharding.confirm).toHaveBeenCalledExactlyOnceWith('reservation-id', resource)
    expect(sharding.freeByResource).toHaveBeenCalledExactlyOnceWith('1', resource)
  })

  describe('dropTable namespace cleanup', () => {
    it.each(['list', 'drop', 'table delete'] as const)(
      'keeps both catalogs consistent when %s fails',
      async (failure) => {
        const fetchMock = vi.fn<typeof fetch>()
        fetchMock.mockResolvedValueOnce(
          new Response(null, { status: failure === 'table delete' ? 503 : 204 })
        )
        if (failure === 'list') {
          fetchMock.mockResolvedValueOnce(new Response(null, { status: 503 }))
        } else if (failure === 'drop') {
          fetchMock.mockResolvedValueOnce(Response.json({ identifiers: [] }))
          fetchMock.mockResolvedValueOnce(new Response(null, { status: 503 }))
        }
        vi.stubGlobal('fetch', fetchMock)

        let tableExists = true
        let shardAllocated = true
        const store = {
          findCatalogByName: vi.fn().mockResolvedValue({ id: 'catalog-id', name: 'warehouse' }),
          findNamespaceByName: vi.fn().mockResolvedValue({ id: 'namespace-id' }),
          findTableByName: vi.fn().mockResolvedValue({ shard_id: '1', shard_key: 'shard-1' }),
          lockResource: vi.fn().mockResolvedValue(undefined),
          getTnx: vi.fn().mockReturnValue({}),
          dropTable: vi.fn(async () => {
            tableExists = false
          }),
        }
        const catalog = createCatalog(
          {
            ...store,
            transaction: vi.fn(async (callback) => {
              try {
                return await callback(store)
              } catch (error) {
                tableExists = true
                shardAllocated = true
                throw error
              }
            }),
          },
          {
            withTnx: vi.fn().mockReturnValue({
              freeByResource: vi.fn(async () => {
                shardAllocated = false
              }),
            }),
          }
        )

        const deletion = catalog.dropTable({
          warehouse: 'warehouse',
          namespace: 'ns',
          table: 'table',
        })
        if (failure === 'table delete') {
          await expect(deletion).rejects.toMatchObject({ code: 503 })
          expect(fetchMock).toHaveBeenCalledTimes(1)
        } else {
          await expect(deletion).resolves.toBeUndefined()
          expect(fetchMock).toHaveBeenCalledTimes(failure === 'list' ? 2 : 3)
        }
        expect(tableExists).toBe(failure === 'table delete')
        expect(shardAllocated).toBe(failure === 'table delete')
      }
    )
  })

  describe('createTable compensation', () => {
    function setup(
      deleteResponse: () => Response | Promise<Response> = () => new Response(null, { status: 204 })
    ) {
      const fetchMock = vi
        .fn<typeof fetch>()
        .mockResolvedValueOnce(Response.json({ namespace: ['tenant-id_namespace_id'] }))
        .mockResolvedValueOnce(
          Response.json({
            metadata: { location: 's3://shard-1/table', 'table-uuid': 'remote-table-id' },
          })
        )
        .mockImplementation(async () => deleteResponse())
      vi.stubGlobal('fetch', fetchMock)

      const store = {
        findCatalogByName: vi.fn().mockResolvedValue({ id: 'catalog-id', name: 'warehouse' }),
        findNamespaceByName: vi.fn().mockResolvedValue({ id: 'namespace-id', name: 'namespace' }),
        findTableByName: vi.fn().mockRejectedValue(ERRORS.NoSuchKey('table')),
        lockResource: vi.fn().mockResolvedValue(undefined),
        countTables: vi.fn().mockResolvedValue(0),
        getTnx: vi.fn().mockReturnValue({}),
        createTable: vi.fn().mockResolvedValue(undefined),
      }
      const sharding = {
        withTnx: vi.fn(),
        reserve: vi.fn<Sharder['reserve']>().mockResolvedValue({
          reservationId: 'reservation-id',
          shardId: '1',
          shardKey: 'shard-1',
          slotNo: 0,
          leaseExpiresAt: '2099-01-01T00:00:00Z',
        }),
        confirm: vi.fn<Sharder['confirm']>().mockResolvedValue(undefined),
      }
      sharding.withTnx.mockReturnValue(sharding)

      const transaction = vi.fn(async (callback) => callback(store))
      const catalog = createCatalog({ ...store, transaction }, sharding)
      return { fetchMock, store, sharding, transaction, catalog }
    }

    const request = {
      warehouse: 'warehouse',
      namespace: 'namespace',
      name: 'table',
      schema: { type: 'struct' as const, fields: [] },
      spec: { fields: [] },
    }

    it.each(['store.createTable', 'sharding.confirm'])(
      'rolls back before a slow compensating drop when %s fails',
      async (failingStep) => {
        const dropStarted = Promise.withResolvers<void>()
        const dropResponse = Promise.withResolvers<Response>()
        const steps: string[] = []
        const { fetchMock, store, sharding, transaction, catalog } = setup(() => {
          steps.push('drop')
          dropStarted.resolve()
          return dropResponse.promise
        })
        const error = new Error('local failure')
        if (failingStep === 'store.createTable') {
          store.createTable.mockRejectedValue(error)
        } else {
          sharding.confirm.mockRejectedValue(error)
        }
        transaction.mockImplementation(async (callback) => {
          try {
            return await callback(store)
          } finally {
            steps.push('rollback')
          }
        })
        const result = catalog.createTable(request).catch((e) => e)

        await dropStarted.promise
        try {
          expect(steps).toEqual(['rollback', 'drop'])
          expect(fetchMock).toHaveBeenCalledTimes(3)
          const [url, init] = fetchMock.mock.calls[2]
          expect(init?.method).toBe('DELETE')
          const dropUrl = new URL(String(url))
          expect(dropUrl.pathname).toBe(
            '/v1/shard-1/namespaces/tenant-id_namespace_id/tables/table'
          )
          expect(dropUrl.searchParams.get('purgeRequested')).toBe('true')
        } finally {
          dropResponse.resolve(new Response(null, { status: 204 }))
          expect(await result).toBe(error)
        }
      }
    )

    it.each([
      { status: 500, body: null },
      { status: 404, body: null },
      {
        status: 404,
        body: {
          error: { code: 404, type: 'NoSuchWarehouseException', message: 'warehouse missing' },
        },
      },
      {
        status: 500,
        body: { error: { code: 404, type: 'NoSuchTableException', message: 'status mismatch' } },
      },
      {
        status: 500,
        body: { error: { code: 500, type: 'NoSuchTableException', message: 'server failure' } },
      },
    ])('logs the failed drop context for HTTP $status and $body', async ({ status, body }) => {
      const { fetchMock, store, catalog } = setup(() =>
        body ? Response.json(body, { status }) : new Response(null, { status })
      )
      const error = new Error('local failure')
      store.createTable.mockRejectedValue(error)
      const logError = vi.spyOn(logSchema, 'error').mockImplementation(() => undefined)

      await expect(catalog.createTable(request)).rejects.toBe(error)

      expect(fetchMock).toHaveBeenCalledTimes(3)
      expect(logError).toHaveBeenCalledExactlyOnceWith(
        logger,
        '[Iceberg] Failed to drop remote table after local create failed',
        {
          type: 'iceberg',
          project: 'tenant-id',
          error: expect.any(Error),
          metadata: JSON.stringify({
            warehouse: 'shard-1',
            namespace: 'tenant-id_namespace_id',
            table: 'table',
          }),
        }
      )
    })

    it.each([IcebergErrorType.NoSuchTableException, IcebergErrorType.NoSuchNamespaceException])(
      'does not log a compensating drop when the remote resource is already gone (%s)',
      async (type) => {
        const { fetchMock, store, catalog } = setup(() =>
          Response.json({ error: { code: 404, type, message: 'already gone' } }, { status: 404 })
        )
        const error = new Error('local failure')
        store.createTable.mockRejectedValue(error)
        const logError = vi.spyOn(logSchema, 'error').mockImplementation(() => undefined)

        await expect(catalog.createTable(request)).rejects.toBe(error)

        expect(fetchMock).toHaveBeenCalledTimes(3)
        expect(logError).not.toHaveBeenCalled()
      }
    )

    it('does not compensate when the commit fails after the callback succeeds', async () => {
      const { fetchMock, store, catalog, transaction } = setup()
      const commitError = new Error('commit failure')
      transaction.mockImplementation(async (callback) => {
        await callback(store)
        throw commitError
      })

      await expect(catalog.createTable(request)).rejects.toBe(commitError)

      expect(fetchMock).toHaveBeenCalledTimes(2)
    })

    it('rejects a staged table committed while waiting for the namespace lock', async () => {
      const { fetchMock, store, sharding, catalog } = setup()
      let stagedTableCommitted = false
      store.findTableByName.mockImplementation(async () => {
        if (!stagedTableCommitted) throw ERRORS.NoSuchKey('table')
        return { name: 'table', location: 's3://staged/table', remote_table_id: 'staged-id' }
      })
      store.lockResource.mockImplementation(async () => {
        // The staged writer commits before this waiter acquires its namespace lock.
        stagedTableCommitted = true
      })

      await expect(catalog.createTable(request)).rejects.toMatchObject({
        code: 409,
        type: IcebergErrorType.AlreadyExistsException,
      })

      expect(store.createTable).not.toHaveBeenCalled()
      expect(sharding.reserve).not.toHaveBeenCalled()
      expect(fetchMock).not.toHaveBeenCalled()
    })

    it('does not compensate a staged create', async () => {
      const { fetchMock, store, catalog } = setup()
      const error = new Error('local failure')
      store.createTable.mockRejectedValue(error)

      await expect(catalog.createTable({ ...request, 'stage-create': true })).rejects.toBe(error)

      expect(fetchMock).toHaveBeenCalledTimes(2)
      expect(JSON.parse(fetchMock.mock.calls[1][1]?.body as string)).toMatchObject({
        'stage-create': true,
      })
    })
  })

  it('maps a local missing namespace row to NoSuchNamespaceException for createTable', async () => {
    const fetchMock = vi.fn()
    vi.stubGlobal('fetch', fetchMock)

    const store = {
      findCatalogByName: vi.fn().mockResolvedValue({ id: 'catalog-id', name: 'warehouse' }),
      findNamespaceByName: vi.fn().mockRejectedValue(ERRORS.NoSuchKey('namespace')),
    }
    const transaction = vi.fn(async (callback) => callback(store))
    const catalog = createCatalog({ transaction })

    await expect(
      catalog.createTable({
        warehouse: 'warehouse',
        namespace: 'namespace',
        name: 'table',
        schema: { type: 'struct', fields: [] },
        spec: { fields: [] },
      })
    ).rejects.toMatchObject({
      code: 404,
      message: 'Namespace not found',
      type: IcebergErrorType.NoSuchNamespaceException,
    })

    expect(fetchMock).not.toHaveBeenCalled()
  })

  it('maps a local duplicate table row to AlreadyExistsException for createTable', async () => {
    const fetchMock = vi.fn()
    vi.stubGlobal('fetch', fetchMock)

    const store = {
      findCatalogByName: vi.fn().mockResolvedValue({ id: 'catalog-id', name: 'warehouse' }),
      findNamespaceByName: vi.fn().mockResolvedValue({ id: 'namespace-id', name: 'namespace' }),
      findTableByName: vi.fn().mockResolvedValue({ id: 'table-id', name: 'table' }),
      lockResource: vi.fn().mockResolvedValue(undefined),
    }
    const transaction = vi.fn(async (callback) => callback(store))
    const catalog = createCatalog({ transaction })

    await expect(
      catalog.createTable({
        warehouse: 'warehouse',
        namespace: 'namespace',
        name: 'table',
        schema: { type: 'struct', fields: [] },
        spec: { fields: [] },
      })
    ).rejects.toMatchObject({
      code: 409,
      message: 'Table already exists',
      type: IcebergErrorType.AlreadyExistsException,
    })

    expect(fetchMock).not.toHaveBeenCalled()
  })
})

describe('TenantAwareRestCatalog getConfig', () => {
  it('advertises only the Iceberg REST endpoints served by this catalog', async () => {
    const fetchMock = vi.fn()
    vi.stubGlobal('fetch', fetchMock)

    const catalog = createCatalog({
      findCatalogByName: vi.fn().mockResolvedValue({ id: 'catalog-id', name: 'warehouse' }),
    })

    const result = await catalog.getConfig({ warehouse: 'warehouse' })

    expect(result.defaults.prefix).toBe('warehouse')
    expect(result.overrides).toEqual({ prefix: 'warehouse' })
    expect(result.endpoints).toEqual([...SUPPORTED_ICEBERG_ENDPOINTS])
    expect(result.endpoints).not.toContain('POST /v1/{prefix}/namespaces/{namespace}/properties')
    expect(result.endpoints).not.toContain('POST /v1/{prefix}/tables/rename')
    expect(result.endpoints).not.toContain('POST /v1/{prefix}/namespaces/{namespace}/register')

    result.endpoints.push('POST /v1/{prefix}/tables/rename')
    expect(SUPPORTED_ICEBERG_ENDPOINTS).toHaveLength(11)
    expect(fetchMock).not.toHaveBeenCalled()
  })
})

describe('TenantAwareRestCatalog createNamespace', () => {
  function setup(overrides: Record<string, unknown> = {}) {
    const store = {
      findCatalogByName: vi.fn().mockResolvedValue({ id: 'catalog-1', name: 'warehouse_a' }),
      lockResource: vi.fn().mockResolvedValue(undefined),
      countNamespaces: vi.fn().mockResolvedValue(2),
      findNamespaceByName: vi.fn(),
      createNamespace: vi.fn().mockResolvedValue({
        id: 'ns-id',
        name: 'ns_one',
        metadata: { env: 'test' },
      }),
      ...overrides,
    }
    const catalog = createCatalog({ transaction: vi.fn(async (callback) => callback(store)) })
    return { store, catalog }
  }

  it('counts namespaces scoped to the resolved catalog_id under the creation lock', async () => {
    const { store, catalog } = setup()

    const result = await catalog.createNamespace({
      warehouse: 'warehouse_a',
      namespace: ['ns_one'],
      properties: { env: 'test' },
    })

    expect(result).toEqual({ namespace: ['ns_one'], properties: { env: 'test' } })
    expect(store.lockResource.mock.invocationCallOrder[0]).toBeLessThan(
      store.countNamespaces.mock.invocationCallOrder[0]
    )
    expect(store.lockResource).toHaveBeenCalledWith('namespace', 'tenant-id:creation')
    expect(store.countNamespaces).toHaveBeenCalledWith({
      catalogId: 'catalog-1',
      tenantId: 'tenant-id',
      limit: 11,
    })
    expect(store.findNamespaceByName).not.toHaveBeenCalled()
  })

  it('rejects with NoSuchCatalog before locking or counting when the warehouse is missing', async () => {
    const { store, catalog } = setup({
      findCatalogByName: vi.fn().mockRejectedValue(ERRORS.NoSuchCatalog('warehouse')),
    })

    await expectNoSuchCatalog(
      catalog.createNamespace({ warehouse: 'warehouse', namespace: ['ns_one'] })
    )

    expect(store.lockResource).not.toHaveBeenCalled()
    expect(store.countNamespaces).not.toHaveBeenCalled()
  })

  it('allows upserting an existing namespace when at the namespace limit', async () => {
    const { store, catalog } = setup({
      countNamespaces: vi.fn().mockResolvedValue(10),
      findNamespaceByName: vi.fn().mockResolvedValue({
        id: 'ns-id',
        name: 'ns_one',
        metadata: { env: 'old' },
      }),
      createNamespace: vi.fn().mockResolvedValue({
        id: 'ns-id',
        name: 'ns_one',
        metadata: { env: 'new' },
      }),
    })

    const result = await catalog.createNamespace({
      warehouse: 'warehouse_a',
      namespace: ['ns_one'],
      properties: { env: 'new' },
    })

    expect(result).toEqual({ namespace: ['ns_one'], properties: { env: 'new' } })
    expect(store.findNamespaceByName).toHaveBeenCalledWith({
      name: 'ns_one',
      catalogId: 'catalog-1',
      tenantId: 'tenant-id',
      forKeyShare: true,
    })
    expect(store.createNamespace).toHaveBeenCalledOnce()
  })

  it('rejects a new namespace with IcebergMaximumResourceLimit when at the namespace limit', async () => {
    const { store, catalog } = setup({
      countNamespaces: vi.fn().mockResolvedValue(10),
      findNamespaceByName: vi.fn().mockRejectedValue(ERRORS.NoSuchKey('ns_new')),
    })

    await expect(
      catalog.createNamespace({ warehouse: 'warehouse_a', namespace: ['ns_new'] })
    ).rejects.toMatchObject({
      code: ErrorCode.IcebergMaximumResourceLimit,
    })

    expect(store.createNamespace).not.toHaveBeenCalled()
  })

  it('rethrows unexpected errors when checking namespace existence at the limit', async () => {
    const dbError = new Error('db failure')
    const { store, catalog } = setup({
      countNamespaces: vi.fn().mockResolvedValue(10),
      findNamespaceByName: vi.fn().mockRejectedValue(dbError),
    })

    await expect(
      catalog.createNamespace({ warehouse: 'warehouse_a', namespace: ['ns_one'] })
    ).rejects.toBe(dbError)

    expect(store.createNamespace).not.toHaveBeenCalled()
  })
})

describe('TenantAwareRestCatalog registerCatalog', () => {
  const params = {
    bucketId: 'bucket-1',
    bucketName: 'warehouse_a',
    tenantId: 'tenant-a',
  }

  function setup(overrides: Record<string, unknown> = {}) {
    const store = {
      lockResource: vi.fn().mockResolvedValue(undefined),
      countCatalogs: vi.fn().mockResolvedValue(2),
      findCatalogByName: vi.fn(),
      assignCatalog: vi.fn().mockResolvedValue({ id: 'bucket-1', name: 'warehouse_a' }),
      ...overrides,
    }
    const catalog = createCatalog({ transaction: vi.fn(async (callback) => callback(store)) })
    return { store, catalog }
  }

  it('locks tenant catalog creation before counting and assigning', async () => {
    const { store, catalog } = setup()

    const result = await catalog.registerCatalog(params)

    expect(result).toEqual({ id: 'bucket-1', name: 'warehouse_a' })
    expect(store.lockResource).toHaveBeenCalledWith('catalog', 'tenant-a:creation')
    expect(store.lockResource.mock.invocationCallOrder[0]).toBeLessThan(
      store.countCatalogs.mock.invocationCallOrder[0]
    )
    expect(store.countCatalogs).toHaveBeenCalledWith({
      tenantId: 'tenant-a',
      limit: 11,
    })
    expect(store.findCatalogByName).not.toHaveBeenCalled()
    expect(store.assignCatalog).toHaveBeenCalledWith(params)
  })

  it('returns the existing active catalog on retry when at the catalog limit', async () => {
    const { store, catalog } = setup({
      countCatalogs: vi.fn().mockResolvedValue(10),
      findCatalogByName: vi.fn().mockResolvedValue({ id: 'bucket-1', name: 'warehouse_a' }),
    })

    const result = await catalog.registerCatalog(params)

    expect(result).toEqual({ id: 'bucket-1', name: 'warehouse_a' })
    expect(store.findCatalogByName).toHaveBeenCalledWith({
      tenantId: 'tenant-a',
      name: 'warehouse_a',
    })
    expect(store.assignCatalog).not.toHaveBeenCalled()
  })

  it.each([
    ['missing catalog', () => vi.fn().mockRejectedValue(ERRORS.NoSuchCatalog('warehouse_a'))],
    [
      'mismatched bucket ID',
      () => vi.fn().mockResolvedValue({ id: 'other-bucket', name: 'warehouse_a' }),
    ],
  ])(
    'rejects with IcebergMaximumResourceLimit at the catalog limit (%s)',
    async (_label, makeFindCatalogByName) => {
      const { store, catalog } = setup({
        countCatalogs: vi.fn().mockResolvedValue(10),
        findCatalogByName: makeFindCatalogByName(),
      })

      await expect(catalog.registerCatalog(params)).rejects.toMatchObject({
        code: ErrorCode.IcebergMaximumResourceLimit,
      })

      expect(store.assignCatalog).not.toHaveBeenCalled()
    }
  )

  it('rethrows unexpected errors when checking catalog existence at the limit', async () => {
    const dbError = new Error('db failure')
    const { store, catalog } = setup({
      countCatalogs: vi.fn().mockResolvedValue(10),
      findCatalogByName: vi.fn().mockRejectedValue(dbError),
    })

    await expect(catalog.registerCatalog(params)).rejects.toBe(dbError)

    expect(store.assignCatalog).not.toHaveBeenCalled()
  })
})
