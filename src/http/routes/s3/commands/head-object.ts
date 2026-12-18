import { ERRORS } from '@internal/errors'
import { usesOpaqueContentEncoding } from '@internal/http/content-encoding'
import { S3ProtocolHandler } from '@storage/protocols/s3/s3-handler'
import { ROUTE_OPERATIONS } from '../../operations'
import { S3Router } from '../router'

const HeadObjectInput = {
  summary: 'Head Object',
  tags: ['s3'],
  Params: {
    type: 'object',
    properties: {
      Bucket: { type: 'string' },
      '*': { type: 'string' },
    },
    required: ['Bucket', '*'],
  },
  Querystring: {
    type: 'object',
    properties: {
      versionId: { type: 'string' },
      partNumber: { type: 'integer', minimum: 1, maximum: 10000, finite: true },
    },
  },
} as const

export default function HeadObject(s3Router: S3Router) {
  s3Router.head(
    '/:Bucket/*',
    { type: 'iceberg', schema: HeadObjectInput, operation: ROUTE_OPERATIONS.S3_HEAD_OBJECT },
    (req, ctx) => {
      const s3Protocol = new S3ProtocolHandler(ctx.storage, ctx.tenantId, ctx.owner)

      const icebergBucket = ctx.req.internalIcebergBucketName

      if (!icebergBucket) {
        throw ERRORS.InvalidParameter('Iceberg bucket not found in request context')
      }

      return s3Protocol.headObject(
        {
          Bucket: icebergBucket,
          Key: req.Params['*'],
          VersionId: req.Querystring?.versionId,
          PartNumber: req.Querystring?.partNumber,
        },
        { opaqueContentEncoding: usesOpaqueContentEncoding(ctx.req.headers) }
      )
    }
  )

  s3Router.head(
    '/:Bucket/*',
    { schema: HeadObjectInput, operation: ROUTE_OPERATIONS.S3_HEAD_OBJECT },
    (req, ctx) => {
      const s3Protocol = new S3ProtocolHandler(ctx.storage, ctx.tenantId, ctx.owner)

      return s3Protocol.dbHeadObject(
        {
          Bucket: req.Params.Bucket,
          Key: req.Params['*'],
          VersionId: req.Querystring?.versionId,
          PartNumber: req.Querystring?.partNumber,
        },
        { opaqueContentEncoding: usesOpaqueContentEncoding(ctx.req.headers) }
      )
    }
  )
}
