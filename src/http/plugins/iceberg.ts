import { getTenantConfig, multitenantPgExecutor } from '@internal/database'
import { PgShardStoreFactory, ShardCatalog, SingleShard } from '@internal/sharding'
import { ICEBERG_BUCKET_RESERVED_SUFFIX } from '@storage/limits'
import { getCatalogAuthStrategy, TenantAwareRestCatalog } from '@storage/protocols/iceberg/catalog'
import { TableIndex } from '@storage/protocols/iceberg/metastore'
import { PgMetastore } from '@storage/protocols/iceberg/pg'
import { FastifyInstance, FastifyRequest } from 'fastify'
import fastifyPlugin from 'fastify-plugin'
import { getConfig } from '../../config'

declare module 'fastify' {
  interface FastifyRequest {
    isIcebergBucket?: boolean
    internalIcebergBucketName?: string
    internalIcebergNamespaceId?: string
    icebergCatalog?: TenantAwareRestCatalog
  }
}

const {
  icebergBucketDetectionMode,
  icebergMaxNamespaceCount,
  icebergMaxTableCount,
  icebergMaxCatalogsCount,
  icebergCatalogAuthType,
  icebergWarehouse,
  icebergCatalogUrl,
  isMultitenant,
} = getConfig()

const catalogAuthType = getCatalogAuthStrategy(icebergCatalogAuthType)

const sharding = isMultitenant
  ? new ShardCatalog(new PgShardStoreFactory(multitenantPgExecutor))
  : new SingleShard({
      shardKey: icebergWarehouse,
      capacity: 10000,
    })

const multitenantMetastore = isMultitenant
  ? new PgMetastore(multitenantPgExecutor, {
      multiTenant: true,
      schema: 'public',
    })
  : undefined

function getMetastore(req: FastifyRequest) {
  return (
    multitenantMetastore ??
    new PgMetastore(req.db, {
      multiTenant: false,
      schema: 'storage',
    })
  )
}

export const icebergRestCatalog = fastifyPlugin(async function (fastify: FastifyInstance) {
  fastify.addHook('preHandler', async (req) => {
    const limits = {
      maxCatalogsCount: icebergMaxCatalogsCount,
      maxNamespaceCount: icebergMaxNamespaceCount,
      maxTableCount: icebergMaxTableCount,
    }

    if (isMultitenant) {
      const { features } = await getTenantConfig(req.tenantId)

      limits.maxTableCount = features.icebergCatalog.maxTables
      limits.maxNamespaceCount = features.icebergCatalog.maxNamespaces
      limits.maxCatalogsCount = features.icebergCatalog.maxCatalogs
    }

    req.icebergCatalog = new TenantAwareRestCatalog({
      tenantId: req.tenantId,
      limits,
      restCatalogUrl: icebergCatalogUrl,
      auth: catalogAuthType,
      sharding,
      metastore: getMetastore(req),
    })
  })
})

async function resolveS3IcebergBucket(req: FastifyRequest, bucket: string, requestedKey?: string) {
  let table: TableIndex | undefined

  try {
    const metastore = getMetastore(req)

    if (icebergBucketDetectionMode === 'BUCKET') {
      table = await metastore.findTableByLocation({
        location: `s3://${bucket}`,
        tenantId: req.tenantId,
      })
    }

    if (icebergBucketDetectionMode === 'FULL_PATH') {
      let path = `${bucket}`

      if (requestedKey) {
        const parts = requestedKey.split('/').slice(0, 2)
        path += '/' + parts.join('/')
      }

      table = await metastore.findTableByLocation({
        location: `s3://${path}`,
        tenantId: req.tenantId,
      })
    }

    if (!table) {
      return
    }

    const internalLocation = table.location.replace('s3://', '')

    if (!internalLocation) {
      return
    }

    const internalBucketName = internalLocation.split('/').shift()
    if (!internalBucketName) {
      return
    }

    req.isIcebergBucket = true
    req.internalIcebergBucketName = internalBucketName
    req.internalIcebergNamespaceId = table.namespace_id
  } catch {
    return
  }
}

export const detectS3IcebergBucket = fastifyPlugin(
  async function (fastify: FastifyInstance) {
    fastify.addHook('preHandler', (req, _reply, done) => {
      const params = req.params as { Bucket?: string; '*'?: string }
      if (!params.Bucket || !params.Bucket.endsWith(ICEBERG_BUCKET_RESERVED_SUFFIX)) {
        done()
        return
      }

      void resolveS3IcebergBucket(req, params.Bucket, params['*']).then(
        () => done(),
        () => done()
      )
    })
  },
  { name: 'iceberg-bucket' }
)
