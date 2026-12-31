import { ErrorCode, isStorageError, StorageBackendError } from '@internal/errors'
import { getActiveContentHeaders } from '@internal/http/active-content'
import { matchesETag } from '@internal/http/conditional'
import {
  GATEWAY_ENCODING_HEADER,
  STORED_CONTENT_ENCODING_HEADER,
  usesOpaqueContentEncoding,
  withEncodingProtocolVary,
} from '@internal/http/content-encoding'
import {
  EDGE_CACHE_CONTROL_HEADER,
  edgeCacheControl,
  usesEdgeCache,
} from '@internal/http/edge-cache'
import { normalizeContentEncoding } from '@storage/validators/content-encoding'
import { validateXRobotsTag } from '@storage/validators/x-robots-tag'
import { FastifyReply, FastifyRequest } from 'fastify'
import { Readable } from 'stream'
import { getConfig } from '../../config'
import { ObjectMetadata } from '../backend'
import { readObjectContent } from '../object-read'
import { upstreamInvalidRangeError } from '../range'
import { Obj } from '../schemas'
import { hasCacheControlDirective, mergeCacheControlDirectives } from './cache-control'

export interface RenderOptions {
  bucket: string
  key: string
  version: string | undefined
  download?: string
  expires?: string
  xRobotsTag?: string
  /**
   * Stored content type of the object. Used for replies that carry no type of
   * their own, such as a 304 from the storage backend. It is read from a jsonb
   * column, so it is not always a string.
   */
  mimetype?: unknown
  /**
   * Stored byte size of the object, reported on a 416 when the storage backend
   * does not send it. Read from the same jsonb column as `mimetype`.
   */
  size?: unknown
  object?: Obj
  signal?: AbortSignal
  /**
   * Looks the object up again. Set it when the content is read from the storage
   * backend, so a read that loses its content to an overwrite can follow the row.
   */
  resolveObject?: () => Promise<StoredObjectOptions>
}

export type StoredObjectOptions = Pick<
  RenderOptions,
  'version' | 'xRobotsTag' | 'mimetype' | 'size'
>

export function storedObjectOptions(obj: Pick<Obj, 'version' | 'metadata'>): StoredObjectOptions {
  return {
    version: obj.version,
    xRobotsTag: obj.metadata?.['xRobotsTag'] as string | undefined,
    mimetype: obj.metadata?.['mimetype'],
    size: obj.metadata?.['size'],
  }
}

export interface AssetResponse {
  body?: Readable | ReadableStream<unknown> | Blob | Buffer | Record<string, unknown>
  metadata: AssetMetadata
  transformations?: string[]
}

export type AssetMetadata = Omit<
  ObjectMetadata,
  'cacheControl' | 'contentLength' | 'eTag' | 'mimetype' | 'size'
> & {
  cacheControl?: string
  contentLength?: number
  eTag?: string
  mimetype?: string
  size?: number
  vary?: string
}

type HttpMetadataError = {
  $metadata?: {
    httpStatusCode?: number
  }
  $response?: {
    headers?: Record<string, string | undefined>
  }
}

const { requestEtagHeaders, responseSMaxAge, responseStaleWhileRevalidate, responseStaleIfError } =
  getConfig()

/**
 * Renderer
 * a generic renderer that respond to a request with an asset content
 * and all the important headers
 */
export abstract class Renderer {
  protected sMaxAge = responseSMaxAge

  abstract getAsset(request: FastifyRequest, options: RenderOptions): Promise<AssetResponse>

  /**
   * Renders a specific asset applying all the important headers
   * @param request
   * @param response
   * @param renderOptions
   */
  async render(request: FastifyRequest, response: FastifyReply, renderOptions: RenderOptions) {
    let options = renderOptions
    try {
      if (options.signal?.aborted) {
        return this.sendRequestAborted(response)
      }

      const { resolveObject } = renderOptions
      const data = await readObjectContent({
        object: renderOptions,
        resolveObject:
          resolveObject && (async () => ({ ...renderOptions, ...(await resolveObject()) })),
        read: (current) => {
          options = current
          return this.getAsset(request, current)
        },
        signal: renderOptions.signal,
      })

      if (options.signal?.aborted) {
        destroyAssetBody(data.body)
        return this.sendRequestAborted(response)
      }

      try {
        this.setHeaders(request, response, data, options)
        return response.send(data.body)
      } catch (err) {
        destroyAssetBody(data.body)
        throw err
      }
    } catch (err: unknown) {
      const metadata = getErrorMetadata(err)

      if (metadata?.httpStatusCode === 304) {
        // The S3 SDK rejects a 304 that the file backend returns as a value. Render it
        // through the same headers, so it keeps the validators and freshness of a 200.
        const notModified = notModifiedMetadata(err)
        this.setHeaders(request, response, { metadata: notModified }, options)
        if (!notModified.cacheControl) {
          // Caches replace stored headers with a 304's. Without the upstream value, any
          // Cache-Control sent here would drop the max-age they stored from the 200.
          response.removeHeader('Cache-Control')
        }
        // The upstream 304 may not say whether the object is encoded
        response.header('Vary', GATEWAY_ENCODING_HEADER)
        return response.send()
      }

      if (metadata?.httpStatusCode === 412) {
        throw StorageBackendError.withStatusCode(412, {
          error: 'PreconditionFailed',
          code: ErrorCode.PreconditionFailed,
          httpStatusCode: 412,
          message: 'PreconditionFailed',
          originalError: err,
        })
      }

      if (metadata?.httpStatusCode === 416) {
        throw upstreamInvalidRangeError(err, options.size)
      }

      if (metadata?.httpStatusCode === 404 || isStorageError(ErrorCode.NoSuchKey, err)) {
        response.header('cache-control', 'no-store')
        return response.status(400).send({
          error: 'Not found',
          message: 'The resource was not found',
          statusCode: '404',
          code: ErrorCode.NoSuchKey,
        })
      }

      if (isCallerAbort(err, options.signal)) {
        return this.sendRequestAborted(response)
      }

      throw err
    }
  }

  protected setHeaders(
    request: FastifyRequest,
    response: FastifyReply,
    data: AssetResponse,
    options: RenderOptions
  ) {
    let xRobotsTag = 'none'
    if (options.xRobotsTag) {
      try {
        // allow overriding x-robots-tag header only with valid values
        validateXRobotsTag(options.xRobotsTag)
        xRobotsTag = options.xRobotsTag
      } catch {}
    }

    response.status(data.metadata.httpStatusCode ?? 200).header('Accept-Ranges', 'bytes')

    const contentType = normalizeContentType(data.metadata.mimetype)
    if (contentType) {
      response.header('Content-Type', contentType)
    }

    // Decided on the stored type, so text/html keeps the headers after its rewrite to text/plain.
    // A reply with no type of its own (a 304) falls back to the type the route looked up.
    this.setActiveContentHeaders(
      response,
      data.metadata.mimetype || (data.body ? undefined : options.mimetype),
      Boolean(data.body)
    )

    if (data.metadata.eTag) {
      response.header('ETag', data.metadata.eTag)
    }

    response.header('X-Robots-Tag', xRobotsTag)

    if (data.metadata.contentEncoding) {
      response.header(
        usesOpaqueContentEncoding(request.headers)
          ? STORED_CONTENT_ENCODING_HEADER
          : 'Content-Encoding',
        data.metadata.contentEncoding
      )
    }

    this.setLastModifiedHeader(response, data.metadata.lastModified)
    this.setContentLengthHeader(response, data.metadata.contentLength)

    if (options.expires) {
      response.header('Expires', options.expires)
      if (hasCacheControlDirective(data.metadata.cacheControl, 'no-transform')) {
        response.header('Cache-Control', 'no-transform')
      }
    } else {
      this.handleCacheControl(request, response, data.metadata)
    }
    this.handleEdgeCacheControl(request, response, data.metadata)

    const vary = data.metadata.contentEncoding
      ? withEncodingProtocolVary(data.metadata.vary)
      : data.metadata.vary
    if (vary) {
      response.header('Vary', vary)
    }

    if (data.metadata.contentRange) {
      response.header('Content-Range', data.metadata.contentRange)
    }

    if (data.transformations && data.transformations.length > 0) {
      response.header('X-Transformations', data.transformations.join(','))
    }

    this.handleDownload(response, options.download)
  }

  protected setActiveContentHeaders(response: FastifyReply, contentType: unknown, hasBody = false) {
    const headers = getActiveContentHeaders(contentType, hasBody)
    for (const header in headers) {
      response.header(header, headers[header])
    }
  }

  protected handleDownload(response: FastifyReply, download?: string) {
    if (typeof download !== 'undefined') {
      if (download === '') {
        response.header('Content-Disposition', 'attachment;')
      } else {
        response.header(
          'Content-Disposition',
          `attachment; filename=${toFilenameFallback(download)}; filename*=UTF-8''${encodeExtValue(download)}`
        )
      }
    }
  }

  protected handleCacheControl(
    request: FastifyRequest,
    response: FastifyReply,
    metadata: AssetMetadata
  ) {
    const etag = this.findEtagHeader(request)
    const directives: string[] = []

    // The edge follows its own header, so a long s-maxage must not be left behind as a fallback
    if (etag && this.sMaxAge > 0 && !usesEdgeCache(request)) {
      directives.push(`s-maxage=${this.sMaxAge}`)
    }

    if (responseStaleWhileRevalidate > 0) {
      directives.push(`stale-while-revalidate=${responseStaleWhileRevalidate}`)
    } else if (
      etag &&
      metadata.httpStatusCode !== 304 &&
      (!metadata.eTag || !matchesETag(etag, metadata.eTag, { allowWildcard: false }))
    ) {
      directives.push(`stale-while-revalidate=30`)
    }

    if (responseStaleIfError > 0) {
      directives.push(`stale-if-error=${responseStaleIfError}`)
    }

    this.setCacheControlHeader(
      response,
      mergeCacheControlDirectives([metadata.cacheControl], directives)
    )
  }

  /** Lets the edge refresh its copy in the background, without changing what browsers see. */
  protected handleEdgeCacheControl(
    request: FastifyRequest,
    response: FastifyReply,
    metadata: AssetMetadata
  ) {
    const statusCode = metadata.httpStatusCode ?? 200
    const value = edgeCacheControl(request)
    if (value && (statusCode === 200 || statusCode === 304)) {
      response.header(EDGE_CACHE_CONTROL_HEADER, value)
    }
  }

  protected setContentLengthHeader(response: FastifyReply, contentLength: number | undefined) {
    if (contentLength !== undefined) {
      response.header('Content-Length', contentLength)
    }
  }

  protected setLastModifiedHeader(response: FastifyReply, lastModified: Date | undefined) {
    if (lastModified && !Number.isNaN(lastModified.getTime())) {
      response.header('Last-Modified', lastModified.toUTCString())
    }
  }

  protected setCacheControlHeader(response: FastifyReply, values: Array<string | undefined>) {
    const cacheControl = values.filter((value) => typeof value === 'string' && value.length > 0)
    if (cacheControl.length > 0) {
      response.header('Cache-Control', cacheControl.join(', '))
    }
  }

  protected sendRequestAborted(response: FastifyReply) {
    return response.status(499).send({
      error: 'Request aborted',
      message: 'Request aborted',
      statusCode: '499',
      code: ErrorCode.Aborted,
    })
  }

  protected findEtagHeader(request: FastifyRequest) {
    for (const header of requestEtagHeaders) {
      const etag = request.headers[header]
      if (etag) {
        return Array.isArray(etag) ? etag.join(', ') : etag
      }
    }
  }
}

function isCallerAbort(error: unknown, signal: AbortSignal | undefined) {
  if (!signal?.aborted) {
    return false
  }

  if (signal.reason === undefined) {
    return isAbortError(error)
  }

  if (error === signal.reason || hasErrorCause(error, signal.reason)) {
    return true
  }

  // AWS SDK via @smithy/node-http-handler creates a fresh AbortError without
  // preserving the original reason. Once our signal is aborted, treat that as
  // caller-driven to surface 499 instead of 500.
  return isAbortError(error)
}

function isAbortError(error: unknown) {
  if (!error || typeof error !== 'object') {
    return false
  }

  const name = readErrorProperty(error, 'name')
  return (
    name === 'AbortError' &&
    (error instanceof Error ||
      (typeof DOMException !== 'undefined' && error instanceof DOMException))
  )
}

function hasErrorCause(error: unknown, cause: unknown): boolean {
  if (cause === undefined) {
    return false
  }

  const seen = new WeakSet<object>()
  const stack: unknown[] = [error]
  let visited = 0

  while (stack.length > 0 && visited < 10_000) {
    const current = stack.pop()
    if (!current || typeof current !== 'object' || seen.has(current)) {
      continue
    }

    seen.add(current)
    visited += 1

    const nestedCause = readErrorProperty(current, 'cause')
    const originalError = readErrorProperty(current, 'originalError')
    if (nestedCause === cause || originalError === cause) {
      return true
    }

    stack.push(nestedCause, originalError)
  }

  return false
}

function readErrorProperty(error: object, property: 'cause' | 'name' | 'originalError') {
  try {
    return (error as Record<typeof property, unknown>)[property]
  } catch {
    return undefined
  }
}

function destroyAssetBody(body: AssetResponse['body']) {
  if (!body || typeof body !== 'object') {
    return
  }

  if (body instanceof Readable) {
    body.destroy()
    return
  }

  if (isReadableStream(body)) {
    const result = body.cancel()
    void result.catch(() => {})
  }
}

function isReadableStream(body: object): body is ReadableStream {
  return typeof ReadableStream !== 'undefined' && body instanceof ReadableStream
}

/**
 * Percent-encodes a value for the RFC 8187 ext-value used by `filename*`.
 * encodeURIComponent leaves ' ( ) * unencoded, but they are not attr-char and
 * "'" is the ext-value delimiter, so a raw one corrupts the decoded filename.
 */
function encodeExtValue(value: string) {
  return encodeURIComponent(value).replace(
    /['()*]/g,
    (character) => `%${character.charCodeAt(0).toString(16).toUpperCase()}`
  )
}

const HTTP_TOKEN = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/

/**
 * Builds the `filename` fallback for clients that ignore `filename*`. It must
 * not be percent-encoded, since clients do not decode it. Non-printable-ASCII
 * characters (including CR/LF) become "_", and so do '"' and '\\', which
 * RFC 6266 Appendix D advises keeping out of the fallback. Names that are not
 * a valid token (e.g. containing spaces or parentheses) are quoted.
 */
function toFilenameFallback(value: string) {
  const fallback = value.replace(/[^\x20-\x7e]|["\\]/gu, '_')
  return HTTP_TOKEN.test(fallback) ? fallback : `"${fallback}"`
}

function normalizeContentType(contentType: string | undefined): string | undefined {
  if (contentType?.toLowerCase().includes('text/html')) {
    return 'text/plain'
  }
  return contentType
}

function getErrorMetadata(error: unknown): HttpMetadataError['$metadata'] {
  if (!error || typeof error !== 'object') {
    return undefined
  }

  return (error as HttpMetadataError).$metadata
}

/**
 * Reads the metadata of an S3 SDK 304 rejection from its raw response.
 */
function notModifiedMetadata(error: unknown): AssetMetadata {
  const headers = (error as HttpMetadataError).$response?.headers ?? {}
  const lastModified = headers['last-modified']

  return {
    httpStatusCode: 304,
    cacheControl: headers['cache-control'],
    contentEncoding: normalizeContentEncoding(headers['content-encoding']),
    eTag: headers.etag,
    lastModified: lastModified ? new Date(lastModified) : undefined,
  }
}
