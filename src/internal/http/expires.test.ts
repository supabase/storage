import { formatExpiresHeader, parseExpiresHeader, readStoredExpires } from './expires'

describe('HTTP Expires helpers', () => {
  describe('parseExpiresHeader', () => {
    it.each([
      ['Tue, 01 Jan 2030 00:00:00 GMT', '2030-01-01T00:00:00.000Z'],
      ['Tue, 1 Jan 2030 00:00:00 GMT', '2030-01-01T00:00:00.000Z'],
      ['Tue, 01 Jan 2030 00:00:00 +0000', '2030-01-01T00:00:00.000Z'],
      ['Tue, 01 Jan 2030 00:00:00 -0000', '2030-01-01T00:00:00.000Z'],
      ['Tue, 01 Jan 2030 02:00:00 +0200', '2030-01-01T00:00:00.000Z'],
      ['Tue, 01 Jan 2030 00:00:00 UTC', '2030-01-01T00:00:00.000Z'],
      ['01 Jan 2030 00:00:00 GMT', '2030-01-01T00:00:00.000Z'],
      ['Sunday, 06-Nov-94 08:49:37 GMT', '1994-11-06T08:49:37.000Z'],
      ['Sun Nov  6 08:49:37 1994', '1994-11-06T08:49:37.000Z'],
      ['2030-01-01', '2030-01-01T00:00:00.000Z'],
      ['2030-01-01T00:00:00Z', '2030-01-01T00:00:00.000Z'],
      ['2030-01-01T00:00:00.250z', '2030-01-01T00:00:00.250Z'],
      ['2030-01-01T02:00:00+02:00', '2030-01-01T00:00:00.000Z'],
      ['2030-01-01T02:00:00+0200', '2030-01-01T00:00:00.000Z'],
      ['0000-01-01T00:00:00Z', '0000-01-01T00:00:00.000Z'],
    ])('accepts %j', (raw, expectedIso) => {
      expect(parseExpiresHeader(raw)?.toISOString()).toBe(expectedIso)
    })

    it.each([
      undefined,
      '',
      '   ',
      '0',
      '-1',
      '12345',
      'not-a-date 2099',
      'bad date',
      'Tue, 31 Feb 2030 00:00:00 GMT',
      'Tue, 00 Jan 2030 00:00:00 GMT',
      'Tue, 01 Jan 2030 00:00:00 +2500',
      '2030-02-30',
      '2030-01-01T00:00:00',
      '2030-02-30T00:00:00Z',
      '2030-01-01T25:00:00Z',
      '2030-01-01T00:00:00+25:00',
      '+010000-01-01T00:00:00Z',
      '9999-12-31T23:59:59-01:00',
      '0000-01-01T00:00:00+01:00',
    ])('rejects %j', (raw) => {
      expect(parseExpiresHeader(raw)).toBeUndefined()
    })
  })

  describe('formatExpiresHeader', () => {
    it('formats dates within 0000..9999 as IMF-fixdate', () => {
      expect(formatExpiresHeader(new Date('2030-01-01T00:00:00Z'))).toBe(
        'Tue, 01 Jan 2030 00:00:00 GMT'
      )
      expect(formatExpiresHeader(new Date('0000-01-01T00:00:00Z'))).toBe(
        'Sat, 01 Jan 0000 00:00:00 GMT'
      )
    })

    it.each([
      undefined,
      new Date('bad date'),
      new Date('+010000-01-01T00:00:00Z'),
      new Date('-000001-01-01T00:00:00Z'),
    ])('returns undefined for %s', (input) => {
      expect(formatExpiresHeader(input)).toBeUndefined()
    })
  })

  describe('readStoredExpires', () => {
    it('returns a valid stored string and ignores missing, empty, non-string, or header-invalid values', () => {
      expect(readStoredExpires({ expires: 'Tue, 01 Jan 2030 00:00:00 GMT' })).toBe(
        'Tue, 01 Jan 2030 00:00:00 GMT'
      )
      expect(readStoredExpires(null)).toBeUndefined()
      expect(readStoredExpires({})).toBeUndefined()
      expect(readStoredExpires({ expires: '' })).toBeUndefined()
      expect(readStoredExpires({ expires: 12345 })).toBeUndefined()
      expect(readStoredExpires({ expires: 'a\r\nx-injected: 1' })).toBeUndefined()
    })
  })
})
