import { MultipartFields } from '@fastify/multipart'
import { ERRORS } from '@internal/errors'
import { parseExpiresHeader } from '@internal/http/expires'
import { ByteCounterStream } from '@internal/streams'
import { MAX_PART_SIZE, S3ProtocolHandler } from '@storage/protocols/s3/s3-handler'
import {
  createUploadBodyProxy,
  fileUploadFromRequest,
  getStandardMaxFileSizeLimit,
} from '@storage/uploader'
import type { FastifyRequest } from 'fastify'
import stream, { Readable, Transform } from 'stream'
import { pipeline } from 'stream/promises'
import { ROUTE_OPERATIONS } from '../../operations'
import { S3Router } from '../router'
import { assertGuardedHeadersSigned, isGuardedAmzHeaderName } from './signed-header-guard'

const PutObjectInput = {
  summary: 'Put Object',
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
  },
  Headers: {
    type: 'object',
    properties: {
      authorization: { type: 'string' },
      host: { type: 'string' },
      'x-amz-content-sha256': { type: 'string' },
      'x-amz-decoded-content-length': { type: 'integer', minimum: 0, finite: true },
      'x-amz-date': { type: 'string' },
      'content-type': { type: 'string' },
      'content-length': { type: 'integer', minimum: 0, finite: true },
      'cache-control': { type: 'string' },
      'content-disposition': { type: 'string' },
      'content-encoding': { type: 'string' },
      expires: { type: 'string' },
      'if-none-match': { type: 'string' },
    },
  },
} as const

const PostFormInput = {
  summary: 'PostForm Object',
  Params: {
    type: 'object',
    properties: {
      Bucket: { type: 'string' },
    },
    required: ['Bucket'],
  },
} as const

type PipelineBody = NodeJS.ReadableStream
type PipelineHandlerInput = AsyncIterable<unknown>

function withReadableStreamHandler<T>(
  handler: (fileStream: Readable, signal: AbortSignal | undefined) => Promise<T>
) {
  return async (fileStream: PipelineHandlerInput, options?: { signal?: AbortSignal }) => {
    // stream/promises exposes the final stream to the destination callback
    // as a generic async iterable. In these handlers the upstream is always
    // a Node readable, so narrow once here.
    return handler(fileStream as Readable, options?.signal)
  }
}

async function runSingleStagePipeline<T>(
  source: Readable,
  dest: ReturnType<typeof withReadableStreamHandler<T>>,
  signal: AbortSignal
): Promise<T> {
  const controller = new AbortController()
  const onSignalAbort = () => controller.abort(signal.reason)
  const onPrematureClose = () => {
    // Abort only on errorless premature close so errored teardowns keep their original error.
    if (!source.readableEnded && !source.errored) {
      controller.abort()
    }
  }

  if (signal.aborted) {
    controller.abort(signal.reason)
  } else {
    signal.addEventListener('abort', onSignalAbort, { once: true })
  }
  source.once('close', onPrematureClose)

  try {
    return await pipeline(source, dest, { signal: controller.signal })
  } finally {
    source.off('close', onPrematureClose)
    signal.removeEventListener('abort', onSignalAbort)
  }
}

function pipelineWithOptionalStreamingSignature<T>(
  body: PipelineBody,
  rawBody: FastifyRequest['raw'],
  limit: number,
  streamingSignatureV4: Transform | undefined,
  declaredContentLength: number | undefined,
  handler: (fileStream: Readable, signal: AbortSignal | undefined) => Promise<T>,
  signal: AbortSignal
) {
  const dest = withReadableStreamHandler(handler)

  if (streamingSignatureV4) {
    if (declaredContentLength === undefined) throw ERRORS.MissingContentLength()
    if (declaredContentLength > limit) throw ERRORS.EntityTooLarge()
    const byteCounter = new ByteCounterStream(declaredContentLength, declaredContentLength)
    return body === rawBody
      ? pipeline(createUploadBodyProxy(rawBody, streamingSignatureV4), byteCounter, dest, {
          signal,
        })
      : pipeline(body, streamingSignatureV4, byteCounter, dest, { signal })
  }

  if (body === rawBody) {
    return runSingleStagePipeline(
      createUploadBodyProxy(rawBody, new ByteCounterStream(limit)),
      dest,
      signal
    )
  }

  return pipeline(body, new ByteCounterStream(limit), dest, { signal })
}

export default function PutObject(s3Router: S3Router) {
  s3Router.put(
    '/:Bucket/*',
    {
      type: 'iceberg',
      schema: PutObjectInput,
      operation: ROUTE_OPERATIONS.S3_UPLOAD,
      disableContentTypeParser: true,
    },
    async (req, ctx) => {
      assertGuardedHeadersSigned(req.Headers, ctx.req.signedHeaders, isGuardedAmzHeaderName)

      const contentLength = ctx.req.streamingSignatureV4
        ? req.Headers['x-amz-decoded-content-length']
        : req.Headers['content-length']
      let key = req.Params['*']

      if (key.endsWith('/') && contentLength === 0) {
        // Consistent with how supabase Storage handles empty folders
        key += '.emptyFolderPlaceholder'
      }

      const uploadRequest = await fileUploadFromRequest(ctx.req, {
        objectName: key,
        allowedMimeTypes: [],
        bodyProxy: 'none',
      })

      // We don't trust the params.Bucket sent from the client
      // we utilise the internalIcebergBucketName from the request context
      // to ensure is validated. see http/plugin: iceberg.ts
      const icebergBucket = ctx.req.internalIcebergBucketName

      if (!icebergBucket) {
        throw ERRORS.InvalidParameter('internalIcebergBucketName')
      }

      return pipelineWithOptionalStreamingSignature(
        uploadRequest.body,
        ctx.req.raw,
        MAX_PART_SIZE,
        ctx.req.streamingSignatureV4,
        contentLength,
        async (fileStream, signal) => {
          const u = await ctx.req.storage.backend.uploadObject(
            icebergBucket,
            key,
            undefined,
            fileStream,
            uploadRequest.mimeType,
            uploadRequest.cacheControl,
            signal,
            uploadRequest.contentLength,
            uploadRequest.contentEncoding
          )

          return {
            headers: {
              etag: u.eTag,
            },
          }
        },
        ctx.signals.body
      )
    }
  )

  s3Router.put(
    '/:Bucket/*',
    {
      schema: PutObjectInput,
      operation: ROUTE_OPERATIONS.S3_UPLOAD,
      disableContentTypeParser: true,
    },
    async (req, ctx) => {
      assertGuardedHeadersSigned(req.Headers, ctx.req.signedHeaders, isGuardedAmzHeaderName)

      const s3Protocol = new S3ProtocolHandler(ctx.storage, ctx.tenantId, ctx.owner)

      const metadata = s3Protocol.parseMetadataHeaders(req.Headers)
      const contentLength = ctx.req.streamingSignatureV4
        ? req.Headers['x-amz-decoded-content-length']
        : req.Headers['content-length']
      let key = req.Params['*']

      if (key.endsWith('/') && contentLength === 0) {
        // Consistent with how supabase Storage handles empty folders
        key += '.emptyFolderPlaceholder'
      }

      const bucket = await ctx.storage
        .asSuperUser()
        .findBucket(req.Params.Bucket, 'id,file_size_limit,allowed_mime_types')

      const uploadRequest = await fileUploadFromRequest(ctx.req, {
        objectName: key,
        allowedMimeTypes: bucket.allowed_mime_types || [],
        fileSizeLimit: bucket.file_size_limit || undefined,
        bodyProxy: 'none',
      })

      return pipelineWithOptionalStreamingSignature(
        uploadRequest.body,
        ctx.req.raw,
        uploadRequest.maxFileSize,
        ctx.req.streamingSignatureV4,
        contentLength,
        async (fileStream, signal) => {
          return s3Protocol.putObject(
            {
              Body: fileStream,
              Bucket: req.Params.Bucket,
              Key: key,
              CacheControl: uploadRequest.cacheControl,
              ContentType: uploadRequest.mimeType,
              ContentLength: uploadRequest.contentLength,
              Expires: parseExpiresHeader(req.Headers?.['expires']),
              ContentEncoding: req.Headers?.['content-encoding'],
              IfNoneMatch: req.Headers?.['if-none-match'],
              Metadata: metadata,
            },
            {
              signal,
              isTruncated: uploadRequest.isTruncated,
              declaredContentLength: uploadRequest.declaredContentLength,
            }
          )
        },
        ctx.signals.body
      )
    }
  )

  s3Router.post(
    '/:Bucket|content-type=multipart/form-data',
    {
      schema: PostFormInput,
      operation: ROUTE_OPERATIONS.S3_UPLOAD,
      acceptMultiformData: true,
    },
    async (req, ctx) => {
      const s3Protocol = new S3ProtocolHandler(ctx.storage, ctx.tenantId, ctx.owner)

      const file = ctx.req.multiPartFileStream

      if (!file) {
        throw ERRORS.InvalidParameter('Missing file')
      }

      const bucket = await ctx.storage
        .asSuperUser()
        .findBucket(req.Params.Bucket, 'id,file_size_limit,allowed_mime_types')

      const fieldsObject = fieldsToObject(file?.fields || {})
      const metadata = s3Protocol.parseMetadataHeaders(fieldsObject)
      const expiresField = fieldsObject.expires

      const maxFileSize = await getStandardMaxFileSizeLimit(ctx.tenantId, bucket.file_size_limit)
      const sizeRange = ctx.req.postPolicyContentLengthRange
      const byteLimit = new ByteCounterStream(
        Math.min(maxFileSize, sizeRange?.max ?? maxFileSize),
        sizeRange?.min
      )

      const upload = await pipeline(file.file, byteLimit, async (fileStream) => {
        return s3Protocol.putObject(
          {
            Body: fileStream as stream.Readable,
            Bucket: req.Params.Bucket,
            Key: fieldsObject.key as string,
            CacheControl: fieldsObject['cache-control'] as string,
            ContentType: fieldsObject['content-type'] as string,
            Expires: parseExpiresHeader(expiresField),
            ContentEncoding: fieldsObject['content-encoding'] as string,
            Metadata: metadata,
          },
          { signal: ctx.signals.body, isTruncated: () => file.file.truncated }
        )
      })

      return postObjectResponse(upload, req.Params.Bucket, fieldsObject)
    }
  )
}

// S3 answers a POST upload with 204 and an empty body unless success_action_status
// asks for 200, or for 201 with a PostResponse document.
// https://docs.aws.amazon.com/AmazonS3/latest/developerguide/RESTObjectPOST.html
function postObjectResponse(
  upload: Awaited<ReturnType<S3ProtocolHandler['putObject']>>,
  bucket: string,
  fields: Record<string, string>
) {
  const status = fields.success_action_status

  if (status === '201') {
    return {
      statusCode: 201,
      headers: upload.headers,
      responseBody: {
        PostResponse: {
          Location: `${bucket}/${fields.key}`,
          Bucket: bucket,
          Key: fields.key,
          ETag: upload.headers.etag,
        },
      },
    }
  }

  return { statusCode: status === '200' ? 200 : 204, headers: upload.headers }
}

function fieldsToObject(fields: MultipartFields) {
  const acc: Record<string, string> = {}

  for (const key in fields) {
    if (!Object.prototype.hasOwnProperty.call(fields, key)) {
      continue
    }

    const field = fields[key]
    if (Array.isArray(field) || !field) {
      continue
    }

    if (
      field.type === 'field' &&
      (typeof field.value === 'string' || field.value === 'number' || field.value === 'boolean')
    ) {
      acc[field.fieldname.toLowerCase()] = field.value
    }
  }

  return acc
}
