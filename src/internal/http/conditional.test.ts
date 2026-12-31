import {
  matchesETag,
  parseHttpDate,
  readConditionalDate,
  toSeconds,
  unquoteETag,
} from './conditional'

describe('conditional HTTP helpers', () => {
  describe('parseHttpDate', () => {
    it.each([
      ['Sat, 01 Jan 0000 00:00:00 GMT', '0000-01-01T00:00:00.000Z'],
      ['Mon, 01 Jan 0001 00:00:00 GMT', '0001-01-01T00:00:00.000Z'],
      ['Sun, 06 Nov 1994 08:49:37 GMT', '1994-11-06T08:49:37.000Z'],
      ['Sat, 31 Dec 2016 23:59:60 GMT', '2016-12-31T23:59:59.000Z'],
      ['Sunday, 06-Nov-94 08:49:37 GMT', '1994-11-06T08:49:37.000Z'],
      ['Sunday, 06-Nov-26 08:49:37 GMT', '2026-11-06T08:49:37.000Z'],
      ['Wednesday, 01-Jan-70 00:00:00 GMT', '2070-01-01T00:00:00.000Z'],
      ['Monday, 01-Jun-76 00:00:00 GMT', '2076-06-01T00:00:00.000Z'],
      ['Monday, 01-Jun-76 00:00:01 GMT', '1976-06-01T00:00:01.000Z'],
      ['Friday, 31-Dec-76 00:00:00 GMT', '1976-12-31T00:00:00.000Z'],
      ['Sun Nov  6 08:49:37 1994', '1994-11-06T08:49:37.000Z'],
      ['Sun Nov 16 08:49:37 1994', '1994-11-16T08:49:37.000Z'],
    ])('parses RFC 9110 HTTP-date %j', (input, expectedIso) => {
      expect(parseHttpDate(input, new Date('2026-06-01T00:00:00.000Z'))?.toISOString()).toBe(
        expectedIso
      )
    })

    it.each([
      '0',
      '12345',
      '2022-10-01T00:00:00.000Z',
      'not-a-date',
      '',
      'Sun, 31 Feb 1994 08:49:37 GMT',
      'Sun, 06 Nov 1994 25:00:00 GMT',
      'Sun, 06 Nov 1994 08:49:61 GMT',
      'Sun, 06 Nov 1994 08:49:37 UTC',
    ])('rejects invalid HTTP-date %j', (input) => {
      expect(parseHttpDate(input)).toBeUndefined()
    })
  })

  describe('readConditionalDate', () => {
    const date = 'Sun, 06 Nov 1994 08:49:37 GMT'
    const other = 'Mon, 07 Nov 1994 08:49:37 GMT'

    it.each([
      { name: 'if-modified-since', rawName: 'If-Modified-Since' },
      { name: 'if-unmodified-since', rawName: 'If-Unmodified-Since' },
      {
        name: 'x-amz-copy-source-if-modified-since',
        rawName: 'X-Amz-Copy-Source-If-Modified-Since',
      },
      {
        name: 'x-amz-copy-source-if-unmodified-since',
        rawName: 'X-Amz-Copy-Source-If-Unmodified-Since',
      },
    ] as const)('reads $name', ({ name, rawName }) => {
      // without the raw request, and with one that received the field on one line
      expect(readConditionalDate({ headers: { [name]: date } }, name)?.toISOString()).toBe(
        '1994-11-06T08:49:37.000Z'
      )
      expect(
        readConditionalDate(
          {
            headers: { [name]: date },
            raw: { rawHeaders: ['Host', 'localhost', rawName, date] },
          },
          name
        )?.toISOString()
      ).toBe('1994-11-06T08:49:37.000Z')
    })

    it.each([
      { when: 'the header is absent', headers: {} },
      { when: 'the header is empty', headers: { 'if-modified-since': '' } },
      { when: 'the value is not an HTTP-date', headers: { 'if-modified-since': '0' } },
      { when: 'the value is a list', headers: { 'if-modified-since': [date, other] } },
    ])('ignores the field when $when', ({ headers }) => {
      expect(readConditionalDate({ headers }, 'if-modified-since')).toBeUndefined()
    })

    it.each([
      { when: 'with different dates', lines: [date, other] },
      { when: 'with the same date', lines: [date, date] },
      {
        when: 'with names in different case',
        lines: [date, other],
        secondName: 'IF-UNMODIFIED-SINCE',
      },
    ])('ignores a field sent on two lines $when', ({ lines, secondName }) => {
      // Node puts the first line in `headers` and every line in `rawHeaders`
      const request = {
        headers: { 'if-unmodified-since': lines[0] },
        raw: {
          rawHeaders: [
            'If-Unmodified-Since',
            lines[0],
            'Host',
            'localhost',
            secondName ?? 'If-Unmodified-Since',
            lines[1],
          ],
        },
      }

      expect(readConditionalDate(request, 'if-unmodified-since')).toBeUndefined()
    })

    it('counts lines for the requested field only', () => {
      const request = {
        headers: { 'if-modified-since': date, 'if-unmodified-since': date },
        raw: {
          rawHeaders: [
            'If-Modified-Since',
            date,
            'If-Unmodified-Since',
            date,
            'If-Unmodified-Since',
            other,
          ],
        },
      }

      expect(readConditionalDate(request, 'if-modified-since')?.toISOString()).toBe(
        '1994-11-06T08:49:37.000Z'
      )
      expect(readConditionalDate(request, 'if-unmodified-since')).toBeUndefined()
    })

    it.each([
      { when: 'split at its comma over two lines', lines: ['Sun', '06 Nov 1994 08:49:37 GMT'] },
      { when: 'with repeated spaces', lines: ['Sun,  06 Nov 1994 08:49:37  GMT'] },
      { when: 'with a tab', lines: ['Sun, 06 Nov 1994\t08:49:37 GMT'] },
      { when: 'as asctime', lines: ['Sun Nov  6 08:49:37 1994'] },
      { when: 'as asctime with the day padding collapsed', lines: ['Sun Nov 6 08:49:37 1994'] },
      { when: 'as asctime with extra day padding', lines: ['Sun Nov   6 08:49:37 1994'] },
    ])('reads a copy source date sent $when', ({ lines }) => {
      // Node joins repeated x-amz-* lines with ", ", and SigV4 signs that value with runs of
      // whitespace collapsed, so each of these verifies against the same signed date.
      const name = 'x-amz-copy-source-if-unmodified-since'
      const request = {
        headers: { [name]: lines.join(', ') },
        raw: { rawHeaders: lines.flatMap((line) => [name, line]) },
      }

      expect(readConditionalDate(request, name)?.toISOString()).toBe('1994-11-06T08:49:37.000Z')
    })

    it('reads a hoisted copy source date over repeated unsigned lines', () => {
      // hoistPresignedHeaders replaces the header value with the signed query value
      const name = 'x-amz-copy-source-if-unmodified-since'
      const request = {
        headers: { [name]: date },
        raw: { rawHeaders: [name, other, name, other] },
      }

      expect(readConditionalDate(request, name)?.toISOString()).toBe('1994-11-06T08:49:37.000Z')
    })

    it.each([
      { when: 'with different dates', lines: [date, other] },
      { when: 'with the same date', lines: [date, date] },
    ])('ignores a copy source date sent on two lines $when', ({ lines }) => {
      // Node joins the lines, and the joined value is not an HTTP-date
      const name = 'x-amz-copy-source-if-modified-since'
      const request = {
        headers: { [name]: lines.join(', ') },
        raw: { rawHeaders: lines.flatMap((line) => [name, line]) },
      }

      expect(readConditionalDate(request, name)).toBeUndefined()
    })

    it('does not count a value that looks like the field name', () => {
      const request = {
        headers: { 'if-modified-since': date, 'x-note': 'if-modified-since' },
        raw: { rawHeaders: ['X-Note', 'if-modified-since', 'If-Modified-Since', date] },
      }

      expect(readConditionalDate(request, 'if-modified-since')?.toISOString()).toBe(
        '1994-11-06T08:49:37.000Z'
      )
    })
  })

  describe('toSeconds', () => {
    it('truncates milliseconds to whole seconds', () => {
      expect(toSeconds(new Date('2026-01-01T00:00:01.999Z'))).toBe(
        Math.floor(Date.parse('2026-01-01T00:00:01.000Z') / 1000)
      )
    })

    it('returns NaN for an invalid date', () => {
      expect(toSeconds(new Date('not-a-date'))).toBeNaN()
    })
  })

  describe('unquoteETag', () => {
    it.each([
      ['"abc"', 'abc'],
      ['W/"abc"', 'abc'],
      ['  W/"abc"  ', 'abc'],
      ['abc', 'abc'],
      ['""', ''],
      ['W/""', ''],
      ['w/"abc"', 'w/"abc"'],
      ['W/ "abc"', ' "abc"'],
    ])('normalizes %j to %j', (input, expected) => {
      expect(unquoteETag(input)).toBe(expected)
    })
  })

  describe('matchesETag', () => {
    it.each([
      ['"abc"', '"abc"'],
      ['W/"abc"', '"abc"'],
      ['"abc"', 'W/"abc"'],
      ['W/"abc"', 'W/"abc"'],
      ['abc', 'W/"abc"'],
      ['"old", W/"abc", "other"', 'W/"abc"'],
      ['"a,b"', 'W/"a,b"'],
      ['"x,*,y", "a,b"', '"a,b"'],
      ['*', 'W/"abc"'],
      [' * ', '"abc"'],
      ['""', '""'],
      ['"old", ""', '""'],
    ])('matches %j against %j', (condition, eTag) => {
      expect(matchesETag(condition, eTag)).toBe(true)
    })

    it.each([
      ['"other"', '"abc"'],
      ['w/"abc"', '"abc"'],
      ['W/ "abc"', '"abc"'],
      ['"stale,*,etag"', '"abc"'],
      ['*, "other"', '"abc"'],
      ['"other", *', 'W/"abc"'],
      ['*, "other"', '"*"'],
      ['', '"abc"'],
      ['   ', '""'],
      ['"foo", ', '""'],
      [', ,', '""'],
      ['', '""'],
    ])('does not match %j against %j', (condition, eTag) => {
      expect(matchesETag(condition, eTag)).toBe(false)
    })

    it.each([
      ['"abc"', '"abc"'],
      ['abc', '"abc"'],
      ['"old", "abc", "other"', '"abc"'],
      ['W/"abc", "abc"', '"abc"'],
      ['"a,b"', '"a,b"'],
      ['""', '""'],
      ['*', '"abc"'],
      [' * ', 'W/"abc"'],
    ])('strongly matches %j against %j', (condition, eTag) => {
      expect(matchesETag(condition, eTag, { comparison: 'strong' })).toBe(true)
    })

    it.each([
      ['W/"abc"', '"abc"'],
      ['W/abc', '"abc"'],
      ['"old", W/"abc"', '"abc"'],
      ['"abc"', 'W/"abc"'],
      ['W/"abc"', 'W/"abc"'],
      ['W/""', '""'],
      ['""', 'W/""'],
      ['*, "other"', '"abc"'],
      ['*, "other"', 'W/"abc"'],
      ['', '"abc"'],
    ])('does not strongly match %j against %j', (condition, eTag) => {
      expect(matchesETag(condition, eTag, { comparison: 'strong' })).toBe(false)
    })

    it('can disable wildcard matching', () => {
      expect(matchesETag('*', 'W/"abc"', { allowWildcard: false })).toBe(false)
      expect(matchesETag('*', '"abc"', { allowWildcard: false, comparison: 'strong' })).toBe(false)
      expect(matchesETag('*', '"*"', { allowWildcard: false })).toBe(false)
      expect(matchesETag('*', '"*"', { allowWildcard: false, comparison: 'strong' })).toBe(false)
      expect(matchesETag('"*"', '"*"', { allowWildcard: false, comparison: 'strong' })).toBe(true)
      expect(matchesETag('*, W/"abc"', 'W/"abc"', { allowWildcard: false })).toBe(true)
    })
  })
})
