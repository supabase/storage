import { ErrorCode } from '@internal/errors'
import { parseCopySourceRangeHeader, parseRangeHeader, parseS3RangeHeader } from './range'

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
      expectInvalidRange(() => parseRangeHeader(range, 10), 416)
    })

    it.each([0, -1, Number.NaN, 1.5])('rejects ranges when fileSize is invalid (%s)', (size) => {
      expectInvalidRange(() => parseRangeHeader('bytes=-3', size), 416)
      expectInvalidRange(() => parseRangeHeader('bytes=0-1', size), 416)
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
      expectInvalidRange(() => parseS3RangeHeader(range, 11), 416)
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
        expectInvalidRange(() => parseS3RangeHeader(range, 0), 416)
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
})

function expectInvalidRange(fn: () => unknown, statusCode: number) {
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
    return
  }

  throw new Error('expected invalid range error')
}
