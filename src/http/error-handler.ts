import { FastifyError } from '@fastify/error'
import { ErrorCode, getErrorCode, isRenderableError, StorageError } from '@internal/errors'
import { isDatabaseSlowDownError } from '@internal/errors/database-error'
import { STORED_CONTENT_ENCODING_HEADER } from '@internal/http/content-encoding'
import { EDGE_CACHE_CONTROL_HEADER, edgeCacheErrorStatus } from '@internal/http/edge-cache'
import { getInvalidRangeObjectSize } from '@storage/range'
import { FastifyInstance, FastifyReply } from 'fastify'

const STAGED_RESPONSE_HEADERS = [
  'content-type',
  'content-encoding',
  STORED_CONTENT_ENCODING_HEADER,
  'content-language',
  'content-range',
  'content-disposition',
  'etag',
  'last-modified',
  'expires',
  'cache-control',
  EDGE_CACHE_CONTROL_HEADER,
  'accept-ranges',
  'x-transformations',
  'x-robots-tag',
]

export function prepareErrorResponse(reply: FastifyReply) {
  // Stream headers can be staged on the raw response before the first byte.
  const stagedCacheControl = reply.getHeader('cache-control') !== undefined
  const metadataHeaders = Object.keys(reply.getHeaders()).filter((header) =>
    header.startsWith('x-amz-meta-')
  )
  for (const header of [...STAGED_RESPONSE_HEADERS, ...metadataHeaders]) {
    reply.removeHeader(header)
    reply.raw.removeHeader(header)
  }
  if (stagedCacheControl) {
    reply.header('cache-control', 'no-store')
  }
}

/**
 * The global error handler for all the uncaught exceptions within a request.
 * We try our best to display meaningful information to our users
 * and log any error that occurs
 * @param app
 * @param options
 */
export const setErrorHandler = (
  app: FastifyInstance,
  options?: {
    respectStatusCode?: boolean
    formatter?: (error: StorageError) => Record<string, unknown>
  }
) => {
  app.setErrorHandler<Error>(function (error, request, reply) {
    const formatter = options?.formatter || ((e) => e)
    // We assign the error received.
    // it will be logged in the request log plugin
    request.executionError = error
    prepareErrorResponse(reply)

    // database error
    if (isDatabaseSlowDownError(error)) {
      return reply.status(edgeCacheErrorStatus(request, 429)).send(
        formatter({
          statusCode: `429`,
          error: 'too_many_connections',
          code: ErrorCode.SlowDown,
          message: 'Too many connections issued to the database',
        })
      )
    }

    if (isRenderableError(error)) {
      const renderableError = error.render()
      const statusCode = options?.respectStatusCode
        ? parseInt(renderableError.statusCode, 10)
        : error.userStatusCode
          ? error.userStatusCode
          : renderableError.statusCode === '500'
            ? 500
            : 400

      const objectSize = getInvalidRangeObjectSize(error)
      if (statusCode === 416 && objectSize !== undefined) {
        reply.header('content-range', `bytes */${objectSize}`)
      }

      const causeStatusCode = parseInt(renderableError.statusCode, 10)
      return reply.status(edgeCacheErrorStatus(request, statusCode, causeStatusCode)).send(
        formatter({
          ...renderableError,
          error: error.error || renderableError.code,
        })
      )
    }

    // Fastify errors
    if ('statusCode' in error) {
      const err = error as FastifyError

      if (err.code === 'FST_ERR_CTP_INVALID_MEDIA_TYPE') {
        return reply.status(400).send(
          formatter({
            statusCode: '415',
            code: ErrorCode.InvalidMimeType,
            error: 'invalid_mime_type',
            message: 'Invalid Content-Type header',
          })
        )
      }

      const errorCode = getErrorCode(err)
      const responseErrorCode = (
        errorCode === ErrorCode.UnknownError ? ErrorCode.InternalError : errorCode
      ) as ErrorCode
      const responseStatusCode = err.statusCode || 500

      return reply.status(edgeCacheErrorStatus(request, responseStatusCode)).send(
        formatter({
          statusCode: `${responseStatusCode}`,
          error: err.name,
          code: responseErrorCode,
          message: err.message,
        })
      )
    }

    return reply.status(500).send(
      formatter({
        statusCode: '500',
        error: 'Internal',
        message: 'Internal Server Error',
        code: ErrorCode.InternalError,
      })
    )
  })
}
