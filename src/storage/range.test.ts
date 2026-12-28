import { ErrorCode } from '@internal/errors'
import {
  getInvalidRangeObjectSize,
  normalizeS3RangeHeader,
  parseCopySourceRangeHeader,
  parseRangeHeader,
  parseS3RangeHeader,
  upstreamInvalidRangeError,
} from './range'

describe('byte range parsing', () => {
  describe('parseRangeHeader', () => {
    it.each([
      ['bytes=0-0', { fromByte: 0, size: 1, toByte: 0 }],
      ['bytes=2-5', { fromByte: 2, size: 4, toByte: 5 }],
      ['Bytes=2-5', { fromByte: 2, size: 4, toByte: 5 }],
      ['BYTES=7-', { fromByte: 7, size: 3, toByte: 9 }],
      ['bYtEs=-5', { fromByte: 5, size: 5, toByte: 9 }],
      ['bytes=7-', { fromByte: 7, size: 3, toByte: 9 }],
      ['bytes=-5', { fromByte: 5, size: 5, toByte: 9 }],
      ['bytes=8-99', { fromByte: 8, size: 2, toByte: 9 }],
      ['bytes=9-9', { fromByte: 9, size: 1, toByte: 9 }],
      ['bytes=0-9', { fromByte: 0, size: 10, toByte: 9 }],
      ['bytes=-99', { fromByte: 0, size: 10, toByte: 9 }],
      ['bytes=0-9007199254740992', { fromByte: 0, size: 10, toByte: 9 }],
      ['bytes=0-9223372036854775807', { fromByte: 0, size: 10, toByte: 9 }],
      ['bytes=-9223372036854775807', { fromByte: 0, size: 10, toByte: 9 }],
      ['bytes=0-99999999999999999999', { fromByte: 0, size: 10, toByte: 9 }],
    ])('parses %s', (range, expected) => {
      expect(parseRangeHeader(range, 10)).toEqual(expected)
    })

    it.each([
      'bytes=-0',
      'bytes=-00',
      'BYTES=10-12',
      'bytes=8-4',
      'bytes=9007199254740993-9007199254740992',
      'bytes=9223372036854775807-',
      'bytes=-',
      'BYTES=a-b',
      'ITEMS=0-1',
    ])('rejects invalid range %s', (range) => {
      expectInvalidRange(() => parseRangeHeader(range, 10), 416, 10)
    })

    it.each([-1, Number.NaN, 1.5])('rejects ranges when fileSize is invalid (%s)', (size) => {
      expectInvalidRange(() => parseRangeHeader('bytes=-3', size), 416)
      expectInvalidRange(() => parseRangeHeader('bytes=0-1', size), 416)
    })

    it('reports the size of an empty file', () => {
      expectInvalidRange(() => parseRangeHeader('bytes=-3', 0), 416, 0)
      expectInvalidRange(() => parseRangeHeader('bytes=0-1', 0), 416, 0)
    })
  })

  describe('parseCopySourceRangeHeader', () => {
    it.each([
      ['bytes=0-0', { fromByte: 0, size: 1, toByte: 0 }],
      ['bytes=2-5', { fromByte: 2, size: 4, toByte: 5 }],
      ['bytes=9-9', { fromByte: 9, size: 1, toByte: 9 }],
      ['bytes=0-9', { fromByte: 0, size: 10, toByte: 9 }],
    ])('parses inclusive explicit copy source range %s', (range, expected) => {
      expect(parseCopySourceRangeHeader(range, 10)).toEqual(expected)
    })

    it.each(['bytes=-5', 'bytes=7-', 'bytes=10-12', 'bytes=8-4', 'bytes=a-b', 'items=0-1'])(
      'rejects invalid copy source range %s',
      (range) => {
        expectInvalidRange(() => parseCopySourceRangeHeader(range, 10), 400)
      }
    )
  })

  describe('parseS3RangeHeader', () => {
    it.each([
      ['bytes=0-0', { fromByte: 0, size: 1, toByte: 0 }],
      ['bytes=0-1', { fromByte: 0, size: 2, toByte: 1 }],
      ['bytes=9-10', { fromByte: 9, size: 2, toByte: 10 }],
      ['bytes=5-', { fromByte: 5, size: 6, toByte: 10 }],
      ['bytes=0-99999999', { fromByte: 0, size: 11, toByte: 10 }],
      ['bytes=-3', { fromByte: 8, size: 3, toByte: 10 }],
      ['bytes=-50', { fromByte: 0, size: 11, toByte: 10 }],
      ['bytes=00-01', { fromByte: 0, size: 2, toByte: 1 }],
      ['bytes=0000000000000000000000001-2', { fromByte: 1, size: 2, toByte: 2 }],
      ['bytes=-003', { fromByte: 8, size: 3, toByte: 10 }],
      ['bytes=0-9007199254740992', { fromByte: 0, size: 11, toByte: 10 }],
      ['bytes=0-9223372036854775807', { fromByte: 0, size: 11, toByte: 10 }],
      ['bytes=-9223372036854775807', { fromByte: 0, size: 11, toByte: 10 }],
    ])('parses %s on an 11-byte object', (range, expected) => {
      expect(parseS3RangeHeader(range, 11)).toEqual(expected)
    })

    it.each([
      'Bytes=0-1',
      'BYTES=-3',
      'items=0-5',
      'bytes=0-1,4-5',
      'bytes=5-1',
      'bytes=-',
      'bytes= 0-1',
      'bytes=+0-1',
      'bytes=0-9223372036854775808',
      'bytes=-9223372036854775808',
      'bytes=9223372036854775808-',
      'bytes=9223372036854775807-9223372036854775808',
      'bytes=9007199254740993-9007199254740992',
      `bytes=0-${'9'.repeat(1000)}`,
    ])('ignores %s', (range) => {
      expect(parseS3RangeHeader(range, 11)).toBeUndefined()
    })

    it.each([
      'bytes=11-',
      'bytes=100-200',
      'bytes=9223372036854775807-',
      'bytes=9223372036854775807-9223372036854775807',
      'bytes=-0',
      'bytes=-00',
    ])('rejects unsatisfiable range %s on an 11-byte object with 416', (range) => {
      expectInvalidRange(() => parseS3RangeHeader(range, 11), 416, 11)
    })

    it.each(['bytes=-5', 'bytes=-003', 'bytes=-9223372036854775807'])(
      'ignores positive suffix range %s on a 0-byte object',
      (range) => {
        expect(parseS3RangeHeader(range, 0)).toBeUndefined()
      }
    )

    it.each(['bytes=0-0', 'bytes=0-1', 'bytes=0-', 'bytes=-0', 'bytes=-00'])(
      'rejects %s on a 0-byte object with 416',
      (range) => {
        expectInvalidRange(() => parseS3RangeHeader(range, 0), 416, 0)
      }
    )

    it.each([-1, Number.NaN, 1.5, Number.POSITIVE_INFINITY, Number.MAX_SAFE_INTEGER + 1])(
      'ignores ranges when objectSize is invalid (%s)',
      (size) => {
        expect(parseS3RangeHeader('bytes=-3', size)).toBeUndefined()
        expect(parseS3RangeHeader('bytes=0-1', size)).toBeUndefined()
      }
    )
  })

  describe('upstreamInvalidRangeError', () => {
    it.each([
      ['the upstream size over the stored one', '32357', 10, 32357],
      ['an upstream size of zero', '0', 10, 0],
      ['the stored size when upstream sends none', undefined, 10, 10],
      ['a stored size kept as a string', undefined, '10', 10],
      ['the stored size when the upstream one is unusable', 'n/a', 10, 10],
      ['no size when neither is known', undefined, undefined, undefined],
      ['no size when the stored one is negative', undefined, -1, undefined],
      ['the Content-Range size over the stored one', undefined, 10, 12, 'bytes */12'],
      ['a Content-Range size of zero', undefined, 10, 0, 'bytes */0'],
      ['the size in the body over the Content-Range one', '11', 10, 11, 'bytes */12'],
      ['the stored size when Content-Range has none', undefined, 10, 10, 'bytes 0-1/*'],
      ['the stored size when Content-Range is not a 416 one', undefined, 10, 10, 'bytes 0-1/12'],
      ['the stored size when Content-Range is too large', undefined, 10, 10, `bytes */${2 ** 53}`],
    ])('reports %s', (_name, ActualObjectSize, storedSize, expected, contentRange?: string) => {
      const upstream = {
        ActualObjectSize,
        $response: { headers: { 'content-range': contentRange } },
      }
      const error = upstreamInvalidRangeError(upstream, storedSize)

      expect(error.httpStatusCode).toBe(416)
      expect(error.originalError).toBe(upstream)
      expect(getInvalidRangeObjectSize(error)).toBe(expected)
    })

    it('falls back to the stored size when originalError is not an object', () => {
      const error = upstreamInvalidRangeError(null, 10)

      expect(error.httpStatusCode).toBe(416)
      expect(error.originalError).toBeNull()
      expect(getInvalidRangeObjectSize(error)).toBe(10)
    })
  })

  describe('normalizeS3RangeHeader', () => {
    it('returns undefined when range is undefined', () => {
      expect(normalizeS3RangeHeader(undefined, 11)).toBeUndefined()
    })

    it.each(['bytes=0-1', 'bytes=-5', 'bytes=100-200', 'bytes=-0'])(
      'keeps well-formed range %s on an 11-byte object',
      (range) => {
        expect(normalizeS3RangeHeader(range, 11)).toBe(range)
      }
    )

    it('keeps unsatisfiable non-suffix ranges on a 0-byte object', () => {
      expect(normalizeS3RangeHeader('bytes=0-1', 0)).toBe('bytes=0-1')
      expect(normalizeS3RangeHeader('bytes=-0', 0)).toBe('bytes=-0')
    })

    it.each([
      '',
      'Bytes=0-1',
      'items=0-5',
      'bytes=0-1,4-5',
      'bytes=5-1',
      'bytes=-',
      'bytes=0-9223372036854775808',
    ])('ignores invalid S3 range %s', (range) => {
      expect(normalizeS3RangeHeader(range, 11)).toBeUndefined()
      expect(normalizeS3RangeHeader(range, undefined)).toBeUndefined()
    })

    it('ignores positive suffix ranges on a 0-byte object but keeps them when size is unknown', () => {
      expect(normalizeS3RangeHeader('bytes=-5', 0)).toBeUndefined()
      expect(normalizeS3RangeHeader('bytes=-5', undefined)).toBe('bytes=-5')
    })
  })
})

function expectInvalidRange(fn: () => unknown, statusCode: number, objectSize?: number) {
  try {
    fn()
  } catch (error) {
    expect(error).toMatchObject({
      code: ErrorCode.InvalidRange,
      error: 'invalid_range',
      httpStatusCode: statusCode,
      userStatusCode: statusCode,
      message: 'invalid range provided',
    })
    expect(getInvalidRangeObjectSize(error)).toBe(objectSize)
    return
  }

  throw new Error('expected invalid range error')
}
