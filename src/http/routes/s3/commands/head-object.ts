import { ERRORS } from '@internal/errors'
import { readConditionalDate } from '@internal/http/conditional'
import { usesOpaqueContentEncoding } from '@internal/http/content-encoding'
import { S3ProtocolHandler } from '@storage/protocols/s3/s3-handler'
import { ROUTE_OPERATIONS } from '../../operations'
import { S3Router } from '../router'
import { parseDateHeader } from './get-object'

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
  Headers: {
    type: 'object',
    properties: {
      'if-match': { type: 'string' },
      'if-none-match': { type: 'string' },
      'if-modified-since': { type: 'string' },
      'if-unmodified-since': { type: 'string' },
      range: { type: 'string' },
    },
  },
  Querystring: {
    type: 'object',
    properties: {
      'response-content-disposition': { type: 'string' },
      'response-content-type': { type: 'string' },
      'response-cache-control': { type: 'string' },
      'response-content-encoding': { type: 'string' },
      'response-content-language': { type: 'string' },
      'response-expires': { type: 'string' },
      partNumber: { type: 'integer', minimum: 1, maximum: 10000, finite: true },
      versionId: { type: 'string' },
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
          IfMatch: req.Headers?.['if-match'],
          IfNoneMatch: req.Headers?.['if-none-match'],
          IfModifiedSince: readConditionalDate(ctx.req, 'if-modified-since'),
          IfUnmodifiedSince: readConditionalDate(ctx.req, 'if-unmodified-since'),
          Range: req.Headers?.range,
          ResponseContentDisposition: req.Querystring?.['response-content-disposition'],
          ResponseContentType: req.Querystring?.['response-content-type'],
          ResponseCacheControl: req.Querystring?.['response-cache-control'],
          ResponseContentEncoding: req.Querystring?.['response-content-encoding'],
          ResponseContentLanguage: req.Querystring?.['response-content-language'],
          ResponseExpires: parseDateHeader(req.Querystring?.['response-expires']),
          PartNumber: req.Querystring?.partNumber,
          VersionId: req.Querystring?.versionId,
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
          IfMatch: req.Headers?.['if-match'],
          IfNoneMatch: req.Headers?.['if-none-match'],
          IfModifiedSince: readConditionalDate(ctx.req, 'if-modified-since'),
          IfUnmodifiedSince: readConditionalDate(ctx.req, 'if-unmodified-since'),
          Range: req.Headers?.range,
          ResponseContentDisposition: req.Querystring?.['response-content-disposition'],
          ResponseContentType: req.Querystring?.['response-content-type'],
          ResponseCacheControl: req.Querystring?.['response-cache-control'],
          ResponseContentEncoding: req.Querystring?.['response-content-encoding'],
          ResponseContentLanguage: req.Querystring?.['response-content-language'],
          ResponseExpires: parseDateHeader(req.Querystring?.['response-expires']),
          PartNumber: req.Querystring?.partNumber,
          VersionId: req.Querystring?.versionId,
        },
        {
          opaqueContentEncoding: usesOpaqueContentEncoding(ctx.req.headers),
          signal: () => ctx.signals.response,
        }
      )
    }
  )
}
