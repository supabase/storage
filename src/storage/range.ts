import { ERRORS, ErrorCode, StorageBackendError } from '@internal/errors'
import { parseObjectSize } from './schemas/object'

export interface ByteRange {
  fromByte: number
  size: number
  toByte: number
}

const MAX_S3_RANGE_INT = 2n ** 63n - 1n

function parseS3RangeBounds(range: string): RangeBounds | undefined {
  const bounds = parseBounds(/^bytes=(\d*)-(\d*)$/.exec(range))
  if (!bounds) {
    return undefined
  }

  if ((bounds.start ?? 0n) > MAX_S3_RANGE_INT || (bounds.end ?? 0n) > MAX_S3_RANGE_INT) {
    return undefined
  }

  return bounds
}

/**
 * Returns `range` when it is a well-formed S3 single byte range, or `undefined`
 * when S3 ignores the header. Unlike `parseS3RangeHeader`, well-formed
 * unsatisfiable ranges are kept so callers can evaluate preconditions first.
 */
export function normalizeS3RangeHeader(
  range: string | undefined,
  objectSize?: number
): string | undefined {
  if (range === undefined) {
    return undefined
  }

  const bounds = parseS3RangeBounds(range)
  if (!bounds) {
    return undefined
  }

  if (objectSize === 0 && bounds.start === undefined && bounds.end !== 0n) {
    return undefined
  }

  return range
}

/**
 * Parses an S3 `Range` header against an object's byte size.
 *
 * Returns `undefined` when S3 ignores the header (malformed, non-`bytes` or
 * non-lowercase unit, multi-range, inverted bounds, bounds exceeding signed
 * int64, or a positive suffix on a 0-byte object). Throws 416 `InvalidRange`
 * when a well-formed single byte range is unsatisfiable.
 */
export function parseS3RangeHeader(range: string, objectSize: number): ByteRange | undefined {
  if (!Number.isSafeInteger(objectSize) || objectSize < 0) {
    return undefined
  }

  const bounds = parseS3RangeBounds(range)
  if (!bounds) {
    return undefined
  }

  if (objectSize === 0 && bounds.start === undefined && bounds.end !== 0n) {
    return undefined
  }

  return resolveRange(bounds, objectSize)
}

export function parseRangeHeader(range: string, fileSize: number): ByteRange {
  if (!Number.isSafeInteger(fileSize) || fileSize <= 0) {
    throw invalidRangeHeaderError({ objectSize: parseObjectSize(fileSize) })
  }

  const bounds = parseBounds(/^bytes=(\d*)-(\d*)$/i.exec(range))
  if (!bounds) {
    throw invalidRangeHeaderError({ objectSize: fileSize })
  }

  return resolveRange(bounds, fileSize)
}

type RangeBounds = { start: bigint; end?: bigint } | { start?: undefined; end: bigint }

function parseBounds(match: RegExpExecArray | null): RangeBounds | undefined {
  if (!match || (!match[1] && !match[2])) {
    return undefined
  }

  if (!match[1]) {
    return { end: BigInt(match[2]) }
  }

  const start = BigInt(match[1])
  const end = match[2] ? BigInt(match[2]) : undefined
  return end !== undefined && start > end ? undefined : { start, end }
}

function resolveRange(bounds: RangeBounds, size: number): ByteRange {
  const total = BigInt(size)
  const from =
    bounds.start !== undefined ? bounds.start : bounds.end > total ? 0n : total - bounds.end
  if (from >= total) {
    throw invalidRangeHeaderError({ objectSize: size })
  }

  const fromByte = Number(from)
  const toByte =
    bounds.start === undefined || bounds.end === undefined || bounds.end >= total
      ? size - 1
      : Number(bounds.end)
  return { fromByte, size: toByte - fromByte + 1, toByte }
}

function invalidRangeHeaderError(options: {
  objectSize?: number
  originalError?: unknown
  message?: string
}) {
  const { objectSize, originalError, message = 'invalid range provided' } = options
  return StorageBackendError.withStatusCode(416, {
    error: 'invalid_range',
    code: ErrorCode.InvalidRange,
    httpStatusCode: 416,
    message,
    originalError,
  }).withMetadata({ objectSize })
}

type UpstreamRangeError = {
  ActualObjectSize?: unknown
  $response?: { headers?: Record<string, unknown> }
}

/**
 * Maps a 416 thrown by the S3 SDK. AWS reports the object's size in the error
 * body, and RFC 9110 puts it in Content-Range. A backend may send neither, so
 * the stored size is the fallback.
 */
export function upstreamInvalidRangeError(
  originalError: unknown,
  storedSize: unknown,
  message?: string
) {
  const upstream =
    originalError && typeof originalError === 'object'
      ? (originalError as UpstreamRangeError)
      : undefined
  const header = upstream?.$response?.headers?.['content-range']
  const contentRange = typeof header === 'string' ? /^bytes \*\/(\d+)$/i.exec(header) : null
  return invalidRangeHeaderError({
    objectSize:
      parseObjectSize(upstream?.ActualObjectSize) ??
      parseObjectSize(contentRange?.[1]) ??
      parseObjectSize(storedSize),
    originalError,
    message,
  })
}

export function getInvalidRangeObjectSize(error: unknown): number | undefined {
  return error instanceof StorageBackendError && error.httpStatusCode === 416
    ? parseObjectSize(error.metadata?.objectSize)
    : undefined
}

export function parseCopySourceRangeHeader(range: string, sourceSize: number): ByteRange {
  const match = /^bytes=(\d+)-(\d+)$/.exec(range)
  if (!match) {
    throw ERRORS.InvalidRange()
  }

  const [, startValue, endValue] = match
  const fromByte = Number(startValue)
  const toByte = Number(endValue)

  if (!isValidRange(fromByte, toByte, sourceSize) || toByte >= sourceSize) {
    throw ERRORS.InvalidRange()
  }

  return {
    fromByte,
    size: toByte - fromByte + 1,
    toByte,
  }
}

function isValidRange(fromByte: number, toByte: number, objectSize: number): boolean {
  return (
    Number.isSafeInteger(fromByte) &&
    Number.isSafeInteger(toByte) &&
    fromByte >= 0 &&
    toByte >= fromByte &&
    fromByte < objectSize
  )
}
