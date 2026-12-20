import { getConfig, mergeConfig } from '../../config'
import {
  ACTIVE_CONTENT_HEADERS,
  getActiveContentHeaders,
  isActiveContentType,
} from './active-content'

describe('isActiveContentType', () => {
  it.each([
    'text/html',
    'image/svg+xml',
    'application/xhtml+xml',
    'text/xml',
    'application/xml',
    // any +xml type is parsed as an XML document
    'application/atom+xml',
    'application/rdf+xml',
    'application/mathml+xml',
    'application/vnd.example.custom+xml',
    // XML aliases without the suffix
    'text/xsl',
    'text/rdf',
    'application/http-index-format',
    // every multipart type: its parts carry their own content types
    'multipart/x-mixed-replace',
    'multipart/mixed',
    'multipart/byteranges',
    'Multipart/Form-Data; boundary=x',
    // case-insensitive
    'TEXT/HTML',
    'Image/SVG+XML',
    'Application/XHTML+XML',
    'APPLICATION/XML',
    // parameters and surrounding whitespace are ignored
    'image/svg+xml; charset=utf-8',
    'image/svg+xml;charset=utf-8',
    'image/svg+xml ; charset=utf-8',
    '  application/xhtml+xml  ',
    'text/xml; charset="utf-8"; boundary=x',
    // types the browser replaces with a guess from the bytes
    'unknown/unknown',
    'application/unknown',
    'application/x-unknown-content-type',
    '*/*',
    // values that do not parse as a media type
    'svg',
    'image/',
    '/svg+xml',
    'image/svg+xml(comment)',
    'image/svg+xml charset=utf-8',
    'image/png/svg+xml',
    ' ',
    // only space and tab are stripped: other whitespace makes the value unparseable
    '\u00a0text/plain',
    'text/plain\u00a0',
    '\ufefftext/plain',
    'text/plain\u2028',
    '\ttext/html\t',
    // whitespace inside the value is not trimmed
    `text/plain${' '.repeat(200)}x`,
    // longer than 255 characters: not parsed
    `text/${'a'.repeat(251)}`,
    `text/plain${' '.repeat(246)}`,
    `text/plain; charset=${'a'.repeat(236)}`,
    // lists: browsers pick one entry
    'image/png, image/svg+xml',
    'application/xhtml+xml, image/png',
    'image/png,',
    // a comma after a quoted string still separates entries
    'application/json; profile="a,b", image/svg+xml',
    '"image/png", text/html',
    'text/plain; x="a,b",',
    'application/json; profile="a,b", not-a-type',
    // an escaped backslash does not escape the quote that closes the string
    'image/png; x="a\\\\", image/svg+xml',
    'text/plain; x="a\\\\", b',
    // an active type inside a quoted string: a parser that ignores quotes finds it
    'text/plain; x=", text/html, "',
    'image/png; x="a\\", image/svg+xml',
    'image/png; x="never closed, text/html',
    'image/png; x="a, multipart/mixed; boundary=b"',
    // that parser may end the type at a space, tab or parenthesis
    'text/plain; x=", text/html "',
    'text/plain; x=", text/html\t"',
    'text/plain; x=", image/svg+xml(x)"',
    'text/plain; x=", TEXT/HTML ; charset=utf-8"',
  ])('treats %j as active', (contentType) => {
    expect(isActiveContentType(contentType)).toBe(true)
  })

  it.each([
    undefined,
    '',
    'image/png',
    'image/jpeg',
    'image/webp',
    'video/mp4',
    'audio/mpeg',
    'application/pdf',
    'application/json',
    'application/ld+json',
    'application/octet-stream',
    'application/zip',
    'text/plain',
    'text/plain; charset=utf-8',
    'text/css',
    'text/csv',
    'text/javascript',
    'TEXT/PLAIN',
    ' \ttext/plain\t ',
    'text/plain \t; charset=utf-8',
    // exactly 255 characters
    `text/${'a'.repeat(250)}`,
    `${' '.repeat(245)}text/plain`,
    `text/plain${'\t'.repeat(245)}`,
    `text/plain; charset=${'a'.repeat(235)}`,
    'image/png, image/jpeg',
    // a comma inside a quoted string is part of the parameter
    'application/json; profile="urn:example:a,b"',
    'application/json;profile="a,b,c";charset=utf-8',
    'text/plain; title="a, b"; charset=utf-8',
    'application/json; profile="a,b", image/png',
    'text/plain; x=","',
    'text/plain; x="say \\"hi\\", then go"',
    // an escaped quote does not close the string
    'text/plain; x="a\\", b"',
    'text/plain; x="never closed, b',
    // an active type named in a parameter: no reading of the value makes it an entry
    'text/plain; title="notes, text/html"',
    'text/plain; x="text/html"',
    // contains "xml" but is not an XML media type
    'application/vnd.openxmlformats-officedocument.wordprocessingml.document',
    'application/xml-dtd',
    'image/svg',
  ])('treats %j as inert', (contentType) => {
    expect(isActiveContentType(contentType)).toBe(false)
  })
})

describe('isActiveContentType on a value that is not a string', () => {
  it.each([
    { kind: 'null', value: null },
    { kind: 'zero', value: 0 },
    { kind: 'a number', value: 5 },
    { kind: 'a boolean', value: true },
    { kind: 'an array', value: ['text/html'] },
    { kind: 'an object', value: { type: 'text/html' } },
  ])('treats $kind as inert', ({ value }) => {
    expect(isActiveContentType(value)).toBe(false)
  })
})

describe('isActiveContentType on oversized input', () => {
  const run = 64 * 1024

  it.each([
    ['spaces in the middle', `text/plain${' '.repeat(run)}x`],
    ['tabs in the middle', `text/plain${'\t'.repeat(run)}x`],
    ['spaces at the start', `${' '.repeat(run)}text/plain`],
    ['spaces at the end', `text/plain${' '.repeat(run)}`],
    ['commas', ','.repeat(run)],
    ['semicolons', `text/plain${';'.repeat(run)}`],
    ['a long type', `text/${'a'.repeat(run)}`],
  ])('classifies a 64 KB run of %s as active without scanning it', (_name, contentType) => {
    const start = performance.now()
    const active = isActiveContentType(contentType)
    const elapsed = performance.now() - start

    expect(active).toBe(true)
    // a quadratic scan of this input takes seconds
    expect(elapsed).toBeLessThan(1000)
  })

  it.each([
    ['spaces at the start', `${' '.repeat(245)}text/plain`, false],
    ['spaces at the end', `text/plain${' '.repeat(245)}`, false],
    ['spaces in the middle', `text/plain${' '.repeat(244)}x`, true],
    ['commas', ','.repeat(255), true],
  ])('still parses a 255 character value with %s', (_name, contentType, expected) => {
    expect(contentType).toHaveLength(255)
    expect(isActiveContentType(contentType)).toBe(expected)
  })
})

describe('getActiveContentHeaders', () => {
  const { responseActiveContentSandboxEnabled } = getConfig()

  afterEach(() => {
    mergeConfig({ responseActiveContentSandboxEnabled })
  })

  describe('when disabled', () => {
    beforeEach(() => {
      mergeConfig({ responseActiveContentSandboxEnabled: false })
    })

    it.each(['image/svg+xml', 'text/html', 'image/png', undefined])(
      'returns nothing for %j',
      (type) => {
        expect(getActiveContentHeaders(type)).toBeUndefined()
        expect(getActiveContentHeaders(type, true)).toBeUndefined()
      }
    )
  })

  describe('when enabled', () => {
    beforeEach(() => {
      mergeConfig({ responseActiveContentSandboxEnabled: true })
    })

    it('returns the sandbox headers for active types', () => {
      expect(getActiveContentHeaders('image/svg+xml')).toEqual({
        'content-security-policy': 'sandbox',
        'x-content-type-options': 'nosniff',
      })
      expect(getActiveContentHeaders('image/svg+xml')).toBe(ACTIVE_CONTENT_HEADERS)
    })

    it('returns nothing for inert types', () => {
      expect(getActiveContentHeaders('image/png')).toBeUndefined()
      expect(getActiveContentHeaders('image/png', true)).toBeUndefined()
    })

    it.each([undefined, ''])('treats a body sent with the type %j as active', (type) => {
      expect(getActiveContentHeaders(type, true)).toBe(ACTIVE_CONTENT_HEADERS)
    })

    it.each([
      { kind: 'null', value: null },
      { kind: 'a number', value: 5 },
      { kind: 'a boolean', value: true },
      { kind: 'an array', value: ['text/html'] },
      { kind: 'an object', value: { type: 'text/html' } },
    ])('counts $kind as no type', ({ value }) => {
      expect(getActiveContentHeaders(value)).toBeUndefined()
      expect(getActiveContentHeaders(value, true)).toBe(ACTIVE_CONTENT_HEADERS)
    })

    it.each([undefined, ''])('returns nothing for the type %j without a body', (type) => {
      expect(getActiveContentHeaders(type)).toBeUndefined()
      expect(getActiveContentHeaders(type, false)).toBeUndefined()
    })
  })
})

describe('RESPONSE_ACTIVE_CONTENT_SANDBOX_ENABLED', () => {
  afterEach(() => {
    vi.unstubAllEnvs()
    getConfig({ reload: true })
  })

  it.each([
    ['', false],
    ['false', false],
    ['1', false],
    ['true', true],
  ])('set to %j gives %s', (value, expected) => {
    vi.stubEnv('RESPONSE_ACTIVE_CONTENT_SANDBOX_ENABLED', value)

    expect(getConfig({ reload: true }).responseActiveContentSandboxEnabled).toBe(expected)
  })
})
