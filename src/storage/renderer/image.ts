import { createHash } from 'node:crypto'
import { text } from 'node:stream/consumers'
import { ERRORS, ErrorCode, StorageBackendError } from '@internal/errors'
import { matchesETag, parseHttpDate, toSeconds, unquoteETag } from '@internal/http/conditional'
import { logSchema } from '@internal/monitoring'
import { normalizeContentEncoding } from '@storage/validators/content-encoding'
import { FastifyRequest } from 'fastify'
import { Readable } from 'stream'
import { Agent, Dispatcher, Dispatcher1Wrapper, interceptors } from 'undici'
import { getConfig } from '../../config'
import { StorageBackendAdapter } from '../backend'
import { AssetMetadata, Renderer, RenderOptions } from './renderer'

/**
 * All the transformations options available
 */
export interface TransformOptions {
  width?: number
  height?: number
  resize?: 'cover' | 'contain' | 'fill'
  format?: 'origin' | 'avif' | 'webp'
  quality?: number
  gravity?: 'no' | 'so' | 'ea' | 'we' | 'noea' | 'nowe' | 'soea' | 'sowe' | 'ce' | 'sm' | 'fp'
  x_offset?: number
  y_offset?: number
}

const {
  imgLimits,
  imgProxyEtagBuster,
  imgProxyHttpKeepAlive,
  imgProxyHttpMaxSockets,
  imgProxyURL,
  imgProxyRequestTimeout,
} = getConfig()

const IMGPROXY_REQUEST_TIMEOUT_MS = imgProxyRequestTimeout * 1000
const IMGPROXY_MAX_RETRIES = 5
const IMGPROXY_RETRY_MIN_TIMEOUT_MS = 50
const IMGPROXY_RETRY_MAX_TIMEOUT_MS = 1000
const IMGPROXY_RETRY_TIMEOUT_FACTOR = 2
const IMGPROXY_RETRY_AFTER_ENABLED = true
const IMGPROXY_RETRY_DELAY_BUDGET_MS = IMGPROXY_MAX_RETRIES * IMGPROXY_RETRY_MAX_TIMEOUT_MS
// Bound the full request lifetime (DNS/connect/TLS/headers/body/streaming) since
// dispatcher headers/body timeouts only cover idle phases. Include retry sleeps
// so the final retry still gets a full per-attempt timeout window.
const IMGPROXY_TOTAL_TIMEOUT_MS =
  IMGPROXY_REQUEST_TIMEOUT_MS * (IMGPROXY_MAX_RETRIES + 1) + IMGPROXY_RETRY_DELAY_BUDGET_MS
const IMAGE_RENDERER_RESPONSE_HEADERS = ['content-length', 'content-type', 'last-modified'] as const
const IMGPROXY_INTERNAL_ERROR_MESSAGE = 'Internal error'
const IMGPROXY_SOURCE_IMAGE_ERROR_PATTERN = /Can't download source image\b/i
const IMGPROXY_SOURCE_IMAGE_ERROR_MESSAGE = 'Unable to download source image'
const IMGPROXY_INVALID_TRANSFORMATION_MESSAGE = 'Invalid image request'
const IMGPROXY_INVALID_SOURCE_MESSAGE = 'Invalid image source'
const IMGPROXY_REJECTED_REQUEST_MESSAGE = 'Image transformation request was rejected'
const IMGPROXY_NOT_FOUND_MESSAGE = 'Not found'
const IMGPROXY_TOO_MANY_REQUESTS_MESSAGE = 'Too many requests'
const IMGPROXY_REQUEST_TIMED_OUT_MESSAGE = 'Image request timed out'
const IMGPROXY_SOURCE_IMAGE_INVALID_OR_UNSUPPORTED_MESSAGE =
  'The source image is invalid or unsupported for rendering'
const IMGPROXY_SOURCE_IMAGE_TYPE_UNDETERMINED_MESSAGE = 'Unable to determine source image type'
const IMGPROXY_SOURCE_IMAGE_BAD_REQUESTS = [
  {
    message: IMGPROXY_SOURCE_IMAGE_INVALID_OR_UNSUPPORTED_MESSAGE,
    pattern: /Image is not compatible with\b/i,
  },
  {
    message: IMGPROXY_SOURCE_IMAGE_INVALID_OR_UNSUPPORTED_MESSAGE,
    pattern: /Source image (?:type|format) (?:is )?not supported/i,
  },
  {
    message: IMGPROXY_SOURCE_IMAGE_INVALID_OR_UNSUPPORTED_MESSAGE,
    pattern: /invalid TIFF format:/i,
  },
  {
    message: IMGPROXY_SOURCE_IMAGE_INVALID_OR_UNSUPPORTED_MESSAGE,
    pattern: /^Can't download source image: invalid JPEG format:/i,
  },
  {
    message: IMGPROXY_SOURCE_IMAGE_INVALID_OR_UNSUPPORTED_MESSAGE,
    pattern: /^Can't download source image: webp: invalid format$/i,
  },
  {
    message: IMGPROXY_SOURCE_IMAGE_INVALID_OR_UNSUPPORTED_MESSAGE,
    pattern:
      /^Can't download source image: (?:Invalid (?:box data size|(?:ftyp|meta|ispe) data)|Dimensions data wasn't found in meta box)$/i,
  },
  {
    // v3 classifies load_buffer; v4 classifies load_source and any *2vips.
    message: IMGPROXY_SOURCE_IMAGE_INVALID_OR_UNSUPPORTED_MESSAGE,
    pattern: /^(?:\S+load_(?:buffer|source)|\S+2vips|VipsJpeg): /i,
  },
  {
    message: IMGPROXY_SOURCE_IMAGE_INVALID_OR_UNSUPPORTED_MESSAGE,
    pattern: /XML parse error:/i,
  },
  {
    message: IMGPROXY_SOURCE_IMAGE_INVALID_OR_UNSUPPORTED_MESSAGE,
    pattern: /heif: Invalid input:/i,
  },
  {
    message: IMGPROXY_SOURCE_IMAGE_INVALID_OR_UNSUPPORTED_MESSAGE,
    pattern: /^Invalid source image$/i,
  },
  {
    message: IMGPROXY_SOURCE_IMAGE_INVALID_OR_UNSUPPORTED_MESSAGE,
    pattern: /^Broken or unsupported (?:SVG )?image$/i,
  },
  {
    message: IMGPROXY_SOURCE_IMAGE_INVALID_OR_UNSUPPORTED_MESSAGE,
    pattern: /^SVG syntax error$/i,
  },
  {
    message: 'The source image resolution is too large to process',
    pattern: /Source image resolution is too big/i,
  },
  {
    message: 'The source image frame resolution is too large to process',
    pattern: /Source image frame resolution is too big/i,
  },
  {
    message: 'The source image file is too large to process',
    pattern: /Source image file is too big/i,
  },
]
const IMGPROXY_PUBLIC_ERRORS = [
  {
    message: IMGPROXY_SOURCE_IMAGE_ERROR_MESSAGE,
    pattern: /^Source (?:image )?is unreachable$/i,
  },
  {
    message: IMGPROXY_SOURCE_IMAGE_ERROR_MESSAGE,
    pattern: /^Source response is incomplete$/i,
  },
  {
    message: IMGPROXY_INVALID_TRANSFORMATION_MESSAGE,
    pattern: /^Invalid URL$/i,
  },
  {
    message: IMGPROXY_INVALID_SOURCE_MESSAGE,
    pattern: /^Invalid source(?: URL)?$/i,
  },
  {
    message: IMGPROXY_SOURCE_IMAGE_TYPE_UNDETERMINED_MESSAGE,
    pattern: /^Failed to detect source image type$/i,
  },
  {
    message: IMGPROXY_REJECTED_REQUEST_MESSAGE,
    pattern: /^Forbidden$/i,
  },
  {
    message: IMGPROXY_NOT_FOUND_MESSAGE,
    pattern: /^Not found$/i,
  },
  {
    message: IMGPROXY_TOO_MANY_REQUESTS_MESSAGE,
    pattern: /^Too many requests$/i,
  },
  {
    message: IMGPROXY_REQUEST_TIMED_OUT_MESSAGE,
    pattern: /^(?:Timeout|Request was timed out\b.*)$/i,
  },
] as const

const agent = new Agent({
  allowH2: false,
  bodyTimeout: IMGPROXY_REQUEST_TIMEOUT_MS,
  headersTimeout: IMGPROXY_REQUEST_TIMEOUT_MS,
  keepAliveMaxTimeout: imgProxyHttpKeepAlive * 1000,
  keepAliveTimeout: 2 * 1000,
  ...(imgProxyHttpMaxSockets > 0 ? { connections: imgProxyHttpMaxSockets } : {}),
}).compose(
  interceptors.retry({
    maxRetries: IMGPROXY_MAX_RETRIES,
    maxTimeout: IMGPROXY_RETRY_MAX_TIMEOUT_MS,
    methods: ['GET'],
    minTimeout: IMGPROXY_RETRY_MIN_TIMEOUT_MS,
    retryAfter: IMGPROXY_RETRY_AFTER_ENABLED,
    throwOnError: false,
    timeoutFactor: IMGPROXY_RETRY_TIMEOUT_FACTOR,
    statusCodes: [408, 429, 500, 502, 503, 504],
    errorCodes: [
      'ECONNRESET',
      'ECONNREFUSED',
      'ETIMEDOUT',
      'ENOTFOUND',
      'ENETDOWN',
      'ENETUNREACH',
      'EHOSTDOWN',
      'EHOSTUNREACH',
      'EPIPE',
      'UND_ERR_CONNECT_TIMEOUT',
      'UND_ERR_SOCKET',
      'UND_ERR_HEADERS_TIMEOUT',
      'UND_ERR_BODY_TIMEOUT',
    ],
  })
)
const dispatcher: Dispatcher = new Dispatcher1Wrapper(agent)

interface TransformLimits {
  maxResolution?: number | null
}

interface ImageRendererRequestOptions {
  signal?: AbortSignal
  headers?: Record<string, string | string[] | null | undefined>
}

interface ImageRendererResponse {
  data?: Readable
  status: number
  headers: Record<string, string | undefined>
}

interface ImageRendererClient {
  get(url: string, options?: ImageRendererRequestOptions): Promise<ImageRendererResponse>
}

class ImageRendererRequestError extends Error {
  readonly originalError?: unknown

  private constructor(
    message: string,
    readonly response?: ImageRendererResponse,
    originalError?: unknown,
    cause?: unknown
  ) {
    super(message, cause === undefined ? undefined : { cause })
    this.name = 'ImageRendererRequestError'
    this.originalError = originalError
  }

  static fromResponse(response: ImageRendererResponse) {
    return new ImageRendererRequestError(
      `Request failed with status code ${response.status}`,
      response
    )
  }

  static forFailure(error: unknown) {
    return new ImageRendererRequestError(formatRequestErrorMessage(error), undefined, error)
  }

  static forAbortRace(error: unknown, abortReason: unknown) {
    return new ImageRendererRequestError(
      formatRequestErrorMessage(error),
      undefined,
      error,
      abortReason
    )
  }
}

const client: ImageRendererClient = {
  async get(url, options = {}) {
    const requestUrl = resolveImgProxyUrl(url)
    // bound the total request lifetime (DNS/connect/TLS/headers/body/streaming)
    // since dispatcher headersTimeout/bodyTimeout only cover idle phases.
    const totalTimeoutSignal = AbortSignal.timeout(IMGPROXY_TOTAL_TIMEOUT_MS)
    const fetchSignal =
      options.signal instanceof AbortSignal
        ? AbortSignal.any([options.signal, totalTimeoutSignal])
        : totalTimeoutSignal

    let response: Response
    try {
      response = await fetch(requestUrl, {
        method: 'GET',
        headers: createHeaders(options.headers),
        signal: fetchSignal,
        dispatcher,
      } as RequestInit & { dispatcher?: Dispatcher })
    } catch (e) {
      if (options.signal?.aborted) {
        if (e === options.signal.reason) {
          throw e
        }

        throw ImageRendererRequestError.forAbortRace(e, options.signal.reason)
      }

      if (totalTimeoutSignal.aborted) {
        throw ImageRendererRequestError.forFailure(buildTotalTimeoutError())
      }

      throw ImageRendererRequestError.forFailure(e)
    }

    if (options.signal?.aborted) {
      await cancelResponseBody(response)
      throw getAbortReason(options.signal, new DOMException('aborted', 'AbortError'))
    }

    if (totalTimeoutSignal.aborted) {
      await cancelResponseBody(response)
      throw ImageRendererRequestError.forFailure(buildTotalTimeoutError())
    }

    const inStreamSignals = [options.signal, totalTimeoutSignal] as const

    if (response.ok) {
      return toImageRendererResponse(response, inStreamSignals)
    }

    throw ImageRendererRequestError.fromResponse(toImageRendererResponse(response, inStreamSignals))
  },
}

/**
 * ImageRenderer
 * renders an image by applying transformations
 *
 * Interacts with an imgproxy backend for the actual transformation
 */
export class ImageRenderer extends Renderer {
  private readonly client: ImageRendererClient
  private transformOptions?: TransformOptions
  private limits?: TransformLimits

  constructor(private readonly backend: StorageBackendAdapter) {
    super()
    this.client = client
  }

  /**
   * Applies whitelisted transformations with specific limits applied
   * @param options
   * @param keepOriginal
   */
  static applyTransformation(options: TransformOptions, keepOriginal?: boolean): string[] {
    const segments = []

    const { height, width } = clampDimensions(options.width, options.height, options.resize)

    if (height !== undefined) {
      segments.push(`height:${height}`)
    }

    if (width !== undefined) {
      segments.push(`width:${width}`)
    }

    if (width !== undefined || height !== undefined) {
      if (keepOriginal) {
        segments.push(`resize:${options.resize}`)
      } else {
        // A default imgproxy preset can supply the other dimension.
        // Fit within it to preserve the aspect ratio.
        const resizeType =
          width === undefined || height === undefined
            ? 'fit'
            : this.formatResizeType(options.resize)
        segments.push(`resizing_type:${resizeType}`)
      }
    }

    if (options.quality) {
      segments.push(`quality:${options.quality}`)
    }

    if (options.format && options.format !== 'origin') {
      segments.push(`format:${options.format}`)
    }

    if (options.gravity === 'sm') {
      // imgproxy smart gravity ignores offsets
      segments.push('gravity:sm')
    } else if (options.gravity === 'fp') {
      const { x_offset: xOffset, y_offset: yOffset } = options
      if (!isValidFocalPointCoordinate(xOffset) || !isValidFocalPointCoordinate(yOffset)) {
        throw ERRORS.InvalidParameter('gravity', {
          message: 'Focal point requires x and y coordinates within 0-1 range',
        })
      }
      segments.push(`gravity:fp:${xOffset}:${yOffset}`)
    } else if (options.gravity) {
      const { x_offset: xOffset, y_offset: yOffset } = options
      // Omit optional offsets when unset so imgproxy uses its type default (no extra :0:0).
      segments.push(
        xOffset === undefined && yOffset === undefined
          ? `gravity:${options.gravity}`
          : `gravity:${options.gravity}:${xOffset ?? 0}:${yOffset ?? 0}`
      )
    }

    return segments
  }

  static applyTransformationLimits(limits: TransformLimits) {
    const transforms: string[] = []
    if (typeof limits?.maxResolution === 'number') {
      transforms.push(`max_src_resolution:${limits.maxResolution}`)
    }

    return transforms
  }

  protected static formatResizeType(resize: TransformOptions['resize']) {
    const defaultResize = 'fill'

    switch (resize) {
      case 'cover':
        return defaultResize
      case 'contain':
        return 'fit'
      case 'fill':
        return 'force'
      default:
        return defaultResize
    }
  }

  /**
   * Get the base http client
   */
  getClient() {
    return this.client
  }

  /**
   * Set transformations parameters before calling the render method
   * @param transformations
   */
  setTransformations(transformations: TransformOptions) {
    this.transformOptions = transformations
    return this
  }

  private static representationETag(sourceETag: string | undefined, variant: string[]) {
    const unquoted = sourceETag ? unquoteETag(sourceETag) : ''
    if (!unquoted) {
      return undefined
    }
    const digest = createHash('sha1').update(variant.join('\0')).digest('base64url').slice(0, 16)
    return `W/"${unquoted}-${digest}"`
  }

  setLimits(limits: TransformLimits) {
    this.limits = limits
    return this
  }

  setTransformationsFromString(transformations: string) {
    const transformOptions: TransformOptions = {}

    for (const param of transformations.split(',')) {
      const [name, value, xOffset, yOffset] = param.split(':')
      if (value === undefined || value === '') {
        continue
      }

      switch (name) {
        case 'height':
          transformOptions.height = parseInt(value, 10)
          break
        case 'width':
          transformOptions.width = parseInt(value, 10)
          break
        case 'resize':
          transformOptions.resize = value as TransformOptions['resize']
          break
        case 'format':
          transformOptions.format = value as TransformOptions['format']
          break
        case 'quality':
          transformOptions.quality = parseInt(value, 10)
          break
        case 'gravity':
          transformOptions.gravity = value as TransformOptions['gravity']
          if (xOffset !== undefined && xOffset !== '') {
            const parsedXOffset = parseFloat(xOffset)
            if (Number.isFinite(parsedXOffset)) {
              transformOptions.x_offset = parsedXOffset
            }
          }
          if (yOffset !== undefined && yOffset !== '') {
            const parsedYOffset = parseFloat(yOffset)
            if (Number.isFinite(parsedYOffset)) {
              transformOptions.y_offset = parsedYOffset
            }
          }
          break
      }
    }

    this.transformOptions = transformOptions

    return this
  }

  /**
   * Fetch the transformed asset from imgproxy.
   * We use a secure signed url in order for imgproxy to download and
   * transform the image
   * @param request
   * @param options
   */
  async getAsset(request: FastifyRequest, options: RenderOptions) {
    const ifMatch = request.headers['if-match']
    const ifUnmodifiedSince = request.headers['if-unmodified-since']
    const unmodifiedSince =
      ifMatch === undefined && ifUnmodifiedSince ? parseHttpDate(ifUnmodifiedSince) : undefined
    const meta = options.object?.metadata
    const raw = typeof meta?.eTag === 'string' && meta.eTag.length > 0 ? meta : undefined
    // DB metadata can contain an approximate upload time, so fetch backend HEAD for lastModified
    // while keeping DB metadata as the ETag/cacheControl/contentEncoding basis when present.
    const head =
      !raw || unmodifiedSince !== undefined
        ? await this.backend.headObject(options.bucket, options.key, options.version)
        : undefined
    const source = raw ?? head
    const headObj = {
      eTag: asString(source?.eTag),
      cacheControl: asString(source?.cacheControl) || 'no-cache',
      contentEncoding: raw
        ? normalizeContentEncoding(asString(raw.contentEncoding))
        : asString(head?.contentEncoding),
      lastModified:
        head?.lastModified instanceof Date && !Number.isNaN(head.lastModified.getTime())
          ? head.lastModified
          : undefined,
    }
    if (headObj.contentEncoding) {
      throw ERRORS.ImageProcessingError(400, 'Cannot transform a content-encoded object')
    }
    const formatFollowsAccept = this.transformOptions?.format !== 'origin'
    const vary = formatFollowsAccept ? 'Accept' : undefined
    const transformations = ImageRenderer.applyTransformation(this.transformOptions || {})
    const transformLimits = ImageRenderer.applyTransformationLimits(this.limits || {})
    const accept = request.headers.accept ?? ''
    const formats = !formatFollowsAccept
      ? 'o'
      : `${accept.includes('image/avif') ? 'a' : ''}${accept.includes('image/webp') ? 'w' : ''}${accept.includes('image/jxl') ? 'j' : ''}`
    const eTag = ImageRenderer.representationETag(headObj.eTag, [
      ...transformations,
      ...transformLimits,
      formats,
      imgProxyEtagBuster,
    ])

    // RFC 9110 13.1.1 / 13.1.4: If-Match uses strong comparison (a weak ETag never
    // matches anything except '*') and takes precedence over If-Unmodified-Since.
    const preconditionFailed =
      ifMatch !== undefined
        ? ifMatch.trim() !== '*'
        : unmodifiedSince !== undefined &&
          headObj.lastModified !== undefined &&
          toSeconds(headObj.lastModified) > toSeconds(unmodifiedSince)

    if (preconditionFailed) {
      throw StorageBackendError.withStatusCode(412, {
        error: 'PreconditionFailed',
        code: ErrorCode.PreconditionFailed,
        httpStatusCode: 412,
        message: 'PreconditionFailed',
      })
    }

    const ifNoneMatch = request.headers['if-none-match']
    if (ifNoneMatch && eTag && matchesETag(ifNoneMatch, eTag, { allowWildcard: false })) {
      const metadata: AssetMetadata = {
        httpStatusCode: 304,
        eTag,
        cacheControl: headObj.cacheControl,
        vary,
      }
      return { metadata, transformations }
    }

    const privateURL = await this.backend.privateAssetUrl(
      options.bucket,
      options.key,
      options.version
    )

    const url = [
      '/public',
      ...transformations,
      ...transformLimits,
      'plain',
      privateURL.startsWith('local://') ? privateURL : encodeURIComponent(privateURL),
    ]
    let assetBody: Readable | undefined

    try {
      const acceptHeader = formatFollowsAccept
        ? sanitizeImgProxyAcceptHeader(request.headers['accept'])
        : undefined

      const response = await this.getClient().get(url.join('/'), {
        signal: options.signal,
        headers: acceptHeader
          ? {
              accept: acceptHeader,
            }
          : undefined,
      })
      assetBody = response.data

      const rawContentLength = response.headers['content-length']
      let contentLength: number | undefined
      if (rawContentLength !== undefined) {
        const parsedContentLength = Number(rawContentLength)
        if (/^\d+$/.test(rawContentLength) && Number.isSafeInteger(parsedContentLength)) {
          contentLength = parsedContentLength
        } else {
          logInvalidContentLength(request, rawContentLength)
        }
      }
      const lastModified = parseLastModifiedHeader(response.headers['last-modified'])
      // Concrete ETags already prove this variant rendered and short-circuit before imgproxy;
      // wildcard '*' renders first so invalid or missing source images still surface their error.
      if (ifNoneMatch?.trim() === '*') {
        assetBody?.destroy()
        return {
          transformations,
          metadata: {
            httpStatusCode: 304,
            lastModified,
            eTag,
            cacheControl: headObj.cacheControl,
            vary,
          },
        }
      }

      const metadata: AssetMetadata = {
        httpStatusCode: response.status,
        lastModified,
        eTag,
        cacheControl: headObj.cacheControl,
        mimetype: response.headers['content-type'],
        vary,
        ...(contentLength !== undefined
          ? {
              contentLength,
              size: contentLength,
            }
          : {}),
      }

      return {
        body: assetBody,
        transformations,
        metadata,
      }
    } catch (e) {
      if (e instanceof ImageRendererRequestError) {
        const error = await this.handleRequestError(e, options.signal)
        throw error.withMetadata({
          transformations,
        })
      }

      assetBody?.destroy()
      throw e
    }
  }

  protected async handleRequestError(error: ImageRendererRequestError, signal?: AbortSignal) {
    const stream = error.response?.data
    if (!stream) {
      return ERRORS.InternalError(error, error.message)
    }

    let errorResponse: string
    try {
      errorResponse = await text(stream)
    } catch (e) {
      if (signal?.aborted) {
        throw getAbortReason(signal, e)
      }

      return ERRORS.InternalError(e instanceof Error ? e : undefined, formatRequestErrorMessage(e))
    }

    const processingError = getImageProcessingError(
      error.response?.status || 500,
      normalizeImgProxyErrorMessage(errorResponse) || error.message
    )
    return ERRORS.ImageProcessingError(processingError.statusCode, processingError.message)
  }
}

function asString(value: unknown): string | undefined {
  return typeof value === 'string' ? value : undefined
}

function isValidFocalPointCoordinate(value: number | undefined): value is number {
  return value !== undefined && Number.isFinite(value) && value >= 0 && value <= 1
}

const IMGPROXY_STACK_TRACE_SEPARATOR = /\r?\n\r?\n(?=\S+\.go:\d+\s)/

function sanitizeImgProxyAcceptHeader(accept: string | string[] | undefined): string | undefined {
  if (!accept) {
    return undefined
  }

  // Strip text/html so imgproxy v4 development errors mode never returns an HTML error page.
  const raw = Array.isArray(accept) ? accept.join(', ') : accept
  const filtered = raw
    .split(',')
    .map((part) => part.trim())
    .filter((part) => part.length > 0 && !/text\/html/i.test(part))

  return filtered.length > 0 ? filtered.join(',') : undefined
}

function normalizeImgProxyErrorMessage(raw: string): string {
  return raw.split(IMGPROXY_STACK_TRACE_SEPARATOR, 1)[0].trim()
}

function getImageProcessingError(statusCode: number, message: string) {
  const sourceImageError = getImgProxySourceImageValidationError(message)
  if (sourceImageError) {
    return {
      message: sourceImageError.message,
      statusCode: 400,
    }
  }

  if (statusCode === 408) {
    return {
      message: IMGPROXY_REQUEST_TIMED_OUT_MESSAGE,
      statusCode,
    }
  }

  if (statusCode === 429) {
    return {
      message: IMGPROXY_TOO_MANY_REQUESTS_MESSAGE,
      statusCode,
    }
  }

  const publicError = getImgProxyPublicError(message)
  if (publicError) {
    return {
      message: publicError.message,
      statusCode,
    }
  }

  if (statusCode >= 500) {
    return {
      message: IMGPROXY_INTERNAL_ERROR_MESSAGE,
      statusCode,
    }
  }

  if (isImgProxySourceImageError(message)) {
    return {
      message: IMGPROXY_SOURCE_IMAGE_ERROR_MESSAGE,
      statusCode,
    }
  }

  return {
    message: IMGPROXY_INVALID_TRANSFORMATION_MESSAGE,
    statusCode,
  }
}

function getImgProxySourceImageValidationError(message: string) {
  return IMGPROXY_SOURCE_IMAGE_BAD_REQUESTS.find((badRequest) => badRequest.pattern.test(message))
}

function getImgProxyPublicError(message: string) {
  return IMGPROXY_PUBLIC_ERRORS.find((publicError) => publicError.pattern.test(message))
}

function isImgProxySourceImageError(message: string) {
  return IMGPROXY_SOURCE_IMAGE_ERROR_PATTERN.test(message)
}

function createHeaders(headers?: ImageRendererRequestOptions['headers']) {
  const result = new Headers()

  for (const [name, value] of Object.entries(headers || {})) {
    if (value == null) {
      continue
    }

    result.set(name, Array.isArray(value) ? value.join(', ') : value)
  }

  return result
}

function resolveImgProxyUrl(url: string) {
  if (isAbsoluteUrl(url) || !imgProxyURL) {
    return url
  }

  return `${imgProxyURL.replace(/\/+$/, '')}/${url.replace(/^\/+/, '')}`
}

function isAbsoluteUrl(url: string) {
  return /^[a-z][a-z\d+\-.]*:\/\//i.test(url)
}

function toImageRendererResponse(
  response: Response,
  abortSignals: ReadonlyArray<AbortSignal | undefined>
): ImageRendererResponse {
  let data: Readable
  try {
    data = response.body ? readableFromWeb(response.body, abortSignals) : Readable.from([])
  } catch (error) {
    void cancelResponseBody(response)
    throw error
  }

  return {
    data,
    status: response.status,
    headers: imageRendererResponseHeaders(response.headers),
  }
}

function readableFromWeb(
  body: ReadableStream<Uint8Array>,
  abortSignals: ReadonlyArray<AbortSignal | undefined>
): Readable {
  const reader = body.getReader()
  let reading = false
  let released = false

  const releaseLock = () => {
    if (released) {
      return
    }

    released = true
    try {
      reader.releaseLock()
    } catch {}
  }

  const cancelReader = (reason: unknown) => {
    try {
      void reader
        .cancel(reason)
        .catch(() => {})
        .finally(releaseLock)
    } catch {
      releaseLock()
    }
  }

  const stream = new Readable({
    async read() {
      if (reading) {
        return
      }

      reading = true
      try {
        while (!stream.destroyed) {
          const { done, value } = await reader.read()
          if (stream.destroyed) {
            return
          }

          if (done) {
            releaseLock()
            const abortedSignal = abortSignals.find((s) => s?.aborted)
            if (abortedSignal) {
              // defensively handle abort during stream end
              stream.destroy(
                normalizeStreamError(getAbortReason(abortedSignal, new Error('aborted')))
              )
              return
            }

            stream.push(null)
            return
          }

          if (!stream.push(value)) {
            return
          }
        }
      } catch (error) {
        stream.destroy(normalizeStreamError(error))
      } finally {
        reading = false
      }
    },
    destroy(error, callback) {
      if (!released) {
        cancelReader(error)
      }

      callback(error)
    },
  })

  return stream
}

async function cancelResponseBody(response: Response) {
  try {
    await response.body?.cancel()
  } catch {}
}

function normalizeStreamError(error: unknown) {
  if (isRetryResumeUnsupportedError(error)) {
    return new Error(formatRequestErrorMessage(error), { cause: error })
  }

  return error instanceof Error ? error : new Error(String(error))
}

function parseLastModifiedHeader(value: string | undefined) {
  if (!value) {
    return undefined
  }

  const lastModified = new Date(value)
  return Number.isNaN(lastModified.getTime()) ? undefined : lastModified
}

function getAbortReason(signal: AbortSignal, fallback: unknown) {
  return signal.reason === undefined ? fallback : signal.reason
}

function buildTotalTimeoutError() {
  return new Error(`imgproxy total request timeout of ${IMGPROXY_TOTAL_TIMEOUT_MS}ms exceeded`)
}

function imageRendererResponseHeaders(headers: Headers) {
  const result: Record<string, string | undefined> = {}

  IMAGE_RENDERER_RESPONSE_HEADERS.forEach((name) => {
    result[name] = headers.get(name) ?? undefined
  })

  return result
}

function logInvalidContentLength(request: FastifyRequest, value: string) {
  logSchema.warning(request.log, 'imgproxy returned invalid content-length', {
    type: 'imgproxy',
    tenantId: request.tenantId,
    project: request.tenantId,
    reqId: request.id,
    sbReqId: request.sbReqId,
    error: new Error(`Invalid content-length header value: ${value}`),
  })
}

function formatRequestErrorMessage(error: unknown) {
  if (isHeadersTimeoutError(error)) {
    return `imgproxy headers timeout of ${IMGPROXY_REQUEST_TIMEOUT_MS}ms exceeded`
  }

  if (isBodyTimeoutError(error)) {
    return `imgproxy body timeout of ${IMGPROXY_REQUEST_TIMEOUT_MS}ms exceeded`
  }

  if (isRetryResumeUnsupportedError(error)) {
    return 'imgproxy connection dropped mid-response: retry resume is not supported'
  }

  if (error instanceof Error) {
    return error.message
  }

  if (typeof error === 'string') {
    return error
  }

  if (error == null) {
    return 'Unknown request error'
  }

  return String(error)
}

function isHeadersTimeoutError(error: unknown): boolean {
  return errorHasCode(error, 'UND_ERR_HEADERS_TIMEOUT')
}

function isBodyTimeoutError(error: unknown): boolean {
  return errorHasCode(error, 'UND_ERR_BODY_TIMEOUT')
}

function isRetryResumeUnsupportedError(error: unknown): boolean {
  return errorHasCode(error, 'UND_ERR_REQ_RETRY')
}

function errorHasCode(error: unknown, code: string): boolean {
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

    if (readErrorProperty(current, 'code') === code) {
      return true
    }

    stack.push(readErrorProperty(current, 'cause'), readErrorProperty(current, 'originalError'))
  }

  return false
}

function readErrorProperty(error: object, property: 'cause' | 'code' | 'originalError') {
  try {
    return (error as Record<typeof property, unknown>)[property]
  } catch {
    return undefined
  }
}

const clamp = (num: number, min: number, max: number) => Math.min(Math.max(num, min), max)

function clampDimensions(
  width: number | undefined,
  height: number | undefined,
  resize: TransformOptions['resize']
): { width?: number; height?: number } {
  const { min, max } = imgLimits.size

  if (
    typeof width === 'number' &&
    typeof height === 'number' &&
    Number.isFinite(width) &&
    Number.isFinite(height) &&
    width > 0 &&
    height > 0 &&
    resize !== 'contain'
  ) {
    const effectiveMin = Math.max(1, min)

    if (width > max || height > max) {
      return width >= height
        ? { width: max, height: clamp(Math.round(max * (height / width)), effectiveMin, max) }
        : { width: clamp(Math.round(max * (width / height)), effectiveMin, max), height: max }
    }

    if (width < effectiveMin || height < effectiveMin) {
      return width <= height
        ? {
            width: effectiveMin,
            height: clamp(Math.round(effectiveMin * (height / width)), effectiveMin, max),
          }
        : {
            width: clamp(Math.round(effectiveMin * (width / height)), effectiveMin, max),
            height: effectiveMin,
          }
    }

    return { width, height }
  }

  return {
    width: width ? clamp(width, min, max) : undefined,
    height: height ? clamp(height, min, max) : undefined,
  }
}
