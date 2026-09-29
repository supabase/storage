import { afterEach, describe, expect, it, vi } from 'vitest'

afterEach(() => {
  vi.doUnmock('../internal/database/tenant')
  vi.resetModules()
})

// Bucket names still follow the stricter S3 bucket-naming rules and remain
// ASCII-only. The legacy oracle is kept only for bucket names — object keys
// intentionally accept a wider (UTF-8) charset now.
const LEGACY_VALID_BUCKET_NAME = /^(\w|!|-|\.|\*|'|\(|\)| |&|\$|@|=|;|:|\+|,|\?)*$/

function legacyIsValidBucketName(bucketName: string): boolean {
  return (
    bucketName.length > 0 && bucketName.length < 101 && LEGACY_VALID_BUCKET_NAME.test(bucketName)
  )
}

function findCharsetMismatches(
  currentValidator: (value: string) => boolean,
  legacyValidator: (value: string) => boolean
): string[] {
  const mismatches: string[] = []

  for (let codeUnit = 0; codeUnit <= 0xffff; codeUnit++) {
    const value = `a${String.fromCharCode(codeUnit)}b`
    if (currentValidator(value) !== legacyValidator(value)) {
      mismatches.push(`U+${codeUnit.toString(16).toUpperCase().padStart(4, '0')}`)
    }
  }

  const astralValue = 'a\u{1F600}b'
  if (currentValidator(astralValue) !== legacyValidator(astralValue)) {
    mismatches.push('U+1F600')
  }

  return mismatches
}

describe('enforceDeleteObjectsLimit', () => {
  it('does not enforce the object request cap until hard limits are enabled', async () => {
    vi.stubEnv('MULTI_TENANT', 'false')
    vi.stubEnv('REQUEST_HARD_LIMITS_ENABLED', 'false')
    vi.resetModules()

    const { enforceDeleteObjectsLimit, MAX_OBJECTS_PER_REQUEST } = await import('./limits')

    await expect(
      enforceDeleteObjectsLimit('tenant-id', MAX_OBJECTS_PER_REQUEST + 1)
    ).resolves.toBeUndefined()
  })

  it('enforces the default object request cap when hard limits are enabled', async () => {
    vi.stubEnv('MULTI_TENANT', 'false')
    vi.stubEnv('REQUEST_HARD_LIMITS_ENABLED', 'true')
    vi.resetModules()

    const { enforceDeleteObjectsLimit, MAX_OBJECTS_PER_REQUEST } = await import('./limits')

    await expect(
      enforceDeleteObjectsLimit('tenant-id', MAX_OBJECTS_PER_REQUEST + 1)
    ).rejects.toMatchObject({
      code: 'InvalidRequest',
      message: `Bulk object requests are limited to ${MAX_OBJECTS_PER_REQUEST} objects per request.`,
    })
  })

  it('uses the tenant delete objects limit in multitenant mode', async () => {
    vi.stubEnv('MULTI_TENANT', 'true')
    vi.stubEnv('REQUEST_HARD_LIMITS_ENABLED', 'true')
    const getDeleteObjectsLimit = vi.fn().mockResolvedValue(2000)
    vi.doMock('../internal/database/tenant', () => ({
      getDeleteObjectsLimit,
      getFeatures: vi.fn(),
      getFileSizeLimit: vi.fn(),
    }))
    vi.resetModules()

    const { enforceDeleteObjectsLimit } = await import('./limits')

    await expect(enforceDeleteObjectsLimit('tenant-id', 1500)).resolves.toBeUndefined()
    await expect(enforceDeleteObjectsLimit('tenant-id', 2001)).rejects.toMatchObject({
      code: 'InvalidRequest',
      message: 'Bulk object requests are limited to 2000 objects per request.',
    })
    expect(getDeleteObjectsLimit).toHaveBeenCalledWith('tenant-id')
  })
})

describe('getFileSizeLimit', () => {
  it.each([false, true])('caps bucket sizes with multitenant=%s', async (isMultitenant) => {
    vi.stubEnv('MULTI_TENANT', String(isMultitenant))
    vi.stubEnv('UPLOAD_FILE_SIZE_LIMIT', '16')
    vi.doMock('../internal/database/tenant', () => ({
      getDeleteObjectsLimit: vi.fn(),
      getFeatures: vi.fn(),
      getFileSizeLimit: vi.fn(async () => 32),
    }))
    vi.resetModules()
    const { getConfig } = await import('../config')
    getConfig({ reload: true })
    const { getFileSizeLimit } = await import('./limits')
    const globalLimit = isMultitenant ? 32 : 16

    for (const [bucketLimit, expected] of [
      [0, 0],
      [8, 8],
      [globalLimit, globalLimit],
      [64, globalLimit],
      [null, globalLimit],
      [undefined, globalLimit],
    ]) {
      await expect(getFileSizeLimit('tenant-id', bucketLimit)).resolves.toBe(expected)
    }
  })

  it('keeps enforcing bucket limits when the global limit is not configured', async () => {
    vi.stubEnv('MULTI_TENANT', 'false')
    vi.stubEnv('AUTH_JWT_SECRET', 'test-jwt-secret')
    vi.stubEnv('DATABASE_URL', 'postgresql://postgres:postgres@127.0.0.1/postgres')
    vi.stubEnv('UPLOAD_FILE_SIZE_LIMIT', undefined)
    vi.stubEnv('FILE_SIZE_LIMIT', undefined)
    vi.doMock('../internal/database/tenant', () => ({
      getDeleteObjectsLimit: vi.fn(),
      getFeatures: vi.fn(),
      getFileSizeLimit: vi.fn(),
    }))
    vi.resetModules()
    const { getConfig, setEnvPaths } = await import('../config')
    // Skip .env files so they cannot supply the variables this test leaves unset.
    setEnvPaths([])
    const { uploadFileSizeLimit } = getConfig({ reload: true })
    const { getFileSizeLimit } = await import('./limits')

    expect(uploadFileSizeLimit).toBe(524_288_000)
    await expect(getFileSizeLimit('tenant-id')).resolves.toBe(uploadFileSizeLimit)
    await expect(getFileSizeLimit('tenant-id', 0)).resolves.toBe(0)
    await expect(getFileSizeLimit('tenant-id', 8)).resolves.toBe(8)
    await expect(getFileSizeLimit('tenant-id', uploadFileSizeLimit + 1)).resolves.toBe(
      uploadFileSizeLimit
    )
  })
})

describe('isValidKey', () => {
  const allowedPunctuation = "/!-*'() &$=@;:+,?"
  const typicalKey = 'folder/file-name_01.jpg'

  it.each([
    // --- ASCII (backwards compatible) ---
    ['a typical object path', typicalKey],
    ['every accepted punctuation character', `file${allowedPunctuation}name`],
    ['underscore from the word-character set', 'file_name'],
    ['a single slash', '/'],
    ['a 1024-character key', `${'a'.repeat(1023)}/`],

    // --- Non-Latin scripts (real-world filenames) ---
    ['a Chinese filename', '文档.txt'],
    ['an Arabic filename', 'ملف.pdf'],
    ['a Cyrillic filename', 'документ.doc'],
    ['a Japanese mixed-script filename', 'ドキュメント.png'],
    ['a Korean Hangul filename', '문서.hwp'],
    ['a Hebrew filename', 'מסמך.txt'],
    ['a Thai filename', 'เอกสาร.pdf'],
    ['a Devanagari filename', 'दस्तावेज़.doc'],

    // --- Emoji & astral plane ---
    ['a BMP emoji', '😀.txt'],
    ['an astral-plane emoji (U+1F680)', '🚀.png'],
    ['a ZWJ family sequence', '👨‍👩‍👧‍👦.jpg'],
    ['a regional-indicator flag pair', '🇺🇸.txt'],
    ['combining diacritics (U+0301)', 'café.txt'],

    // --- Astral character in the original test list — now accepted ---
    ['a raw multi-script name', 'ファイル-emoji-😀.txt'],

    // --- Emoji variation selectors (U+FE0F etc.) intentionally NOT rejected ---
    // These are how emoji get their coloured presentation on modern platforms:
    // "warning ⚠️.txt" = U+26A0 + U+FE0F. Rejecting U+FE00-U+FE0F would break
    // every filename with a text-style emoji.
    ['emoji + VS-16 presentation selector (⚠️)', `warning${String.fromCodePoint(0x26a0, 0xfe0f)}.txt`],
    ['heart + VS-16 (❤️)', `heart${String.fromCodePoint(0x2764, 0xfe0f)}.txt`],
    ['sun + VS-16 (☀️)', `sun${String.fromCodePoint(0x2600, 0xfe0f)}.txt`],
  ])('accepts %s', async (_name, key) => {
    const { isValidKey } = await import('./limits')

    expect(isValidKey(key)).toBe(true)
  })

  it.each([
    // --- ASCII controls ---
    ['an empty string', ''],
    ['a tab', 'file\tname'],
    ['a newline', 'file\nname'],
    ['DEL (0x7F)', `file${String.fromCharCode(0x7f)}`],
    ['unit separator (0x1F)', `test${String.fromCharCode(0x1f)}.txt`],
    ['null byte', 'test\x00.txt'],

    // --- S3 "characters to avoid" (each in isolation) ---
    ['hash (#)', 'file#.txt'],
    ['left bracket', 'file[.txt'],
    ['right bracket', 'file].txt'],
    ['left brace', 'file{.txt'],
    ['right brace', 'file}.txt'],
    ['caret', 'file^.txt'],
    ['backtick', 'file`.txt'],
    ['double quote', 'file".txt'],
    ['less-than', 'file<.txt'],
    ['greater-than', 'file>.txt'],
    ['backslash', 'file\\.txt'],
    ['pipe', 'file|.txt'],
    ['percent', 'file%.txt'],
    ['tilde', 'file~.txt'],
    ['S3 characters to avoid (all together)', 'file#[]{}^~`"<>\\|'],
    ['a percent-encoded fragment', 'file%20name'],

    // --- Invisible-glyph attacks ---
    ['zero-width space (U+200B) hidden in name', 'test​.txt'],
    ['right-to-left override (U+202E) spoofing', 'test‮exe.txt'],
    ['BOM prefix (U+FEFF)', '﻿test.txt'],
    ['right-to-left mark (U+200F)', 'test‏.txt'],
    ['line separator (U+2028)', 'test .txt'],
    ['first strong isolate (U+2068)', 'test⁨.txt'],
    ['valid chars with a single ZWSP', 'valid​name.txt'],

    // --- C1 controls (U+0080-U+009F) ---
    ['C1 control U+0080', `file${String.fromCodePoint(0x80)}.txt`],
    ['C1 control U+009F (application program cmd)', `file${String.fromCodePoint(0x9f)}.txt`],

    // --- Additional invisible-format chars (per depthfirst-app review) ---
    ['combining grapheme joiner (U+034F)', `file${String.fromCodePoint(0x34f)}.txt`],
    ['Arabic letter mark (U+061C)', `file${String.fromCodePoint(0x61c)}.txt`],
    ['word joiner (U+2060)', `file${String.fromCodePoint(0x2060)}.txt`],

    // --- Default-ignorable format chars (per depthfirst-app round 2) ---
    ['soft hyphen (U+00AD)', `file${String.fromCodePoint(0x00ad)}.txt`],
    ['Mongolian vowel separator (U+180E)', `file${String.fromCodePoint(0x180e)}.txt`],
    ['function application (U+2061)', `file${String.fromCodePoint(0x2061)}.txt`],
    ['invisible times (U+2062)', `file${String.fromCodePoint(0x2062)}.txt`],
    ['invisible separator (U+2063)', `file${String.fromCodePoint(0x2063)}.txt`],
    ['invisible plus (U+2064)', `file${String.fromCodePoint(0x2064)}.txt`],

    // --- Unicode tag characters (per depthfirst-app round 3) ---
    ['tag char at start of range (U+E0001)', `file${String.fromCodePoint(0xe0001)}.txt`],
    ['tag char cancel (U+E007F)', `file${String.fromCodePoint(0xe007f)}.txt`],
    ['tag char letter A (U+E0041)', `file${String.fromCodePoint(0xe0041)}.txt`],

    // --- Path traversal ---
    ['double-dot at start', '../etc/passwd'],
    ['double-dot in middle', 'safe/../etc/passwd'],
    ['double-dot at end', 'foo/..'],
    ['single-dot segment', './file.txt'],
    ['bare single dot', 'foo/./bar'],
    ['bare double-dot', '..'],
    ['bare single-dot', '.'],
  ])('rejects %s', async (_name, key) => {
    const { isValidKey } = await import('./limits')

    expect(isValidKey(key)).toBe(false)
  })

  it('accepts a UTF-8 key up to the 1024-byte S3 limit', async () => {
    const { isValidKey } = await import('./limits')

    // Exactly 1024 ASCII bytes = 1024 chars
    const asciiMax = 'a'.repeat(1024)
    expect(isValidKey(asciiMax)).toBe(true)

    // Exactly 1023 bytes is still fine
    expect(isValidKey('a'.repeat(1023))).toBe(true)
  })

  it('rejects a key that exceeds the 1024-byte S3 limit', async () => {
    const { isValidKey } = await import('./limits')

    // 1025 ASCII bytes
    expect(isValidKey('a'.repeat(1025))).toBe(false)

    // A Chinese char is 3 UTF-8 bytes; 342 chars = 1026 bytes
    expect(isValidKey('文'.repeat(342))).toBe(false)

    // But 341 Chinese chars = 1023 bytes → accepted
    expect(isValidKey('文'.repeat(341))).toBe(true)
  })

  it('exports MAX_OBJECT_KEY_BYTES for callers that need the limit', async () => {
    const { MAX_OBJECT_KEY_BYTES } = await import('./limits')

    expect(MAX_OBJECT_KEY_BYTES).toBe(1024)
  })
})

describe('isValidBucketName', () => {
  it('matches the legacy charset for every UTF-16 code unit and an astral character', async () => {
    const { isValidBucketName } = await import('./limits')

    expect(findCharsetMismatches(isValidBucketName, legacyIsValidBucketName)).toEqual([])
  })

  it('accepts a 100-character name and rejects 101 characters', async () => {
    const { isValidBucketName } = await import('./limits')

    expect(isValidBucketName('a'.repeat(100))).toBe(true)
    expect(isValidBucketName('a'.repeat(101))).toBe(false)
  })

  it('rejects a slash that would be valid in an object key', async () => {
    const { isValidBucketName, isValidKey } = await import('./limits')

    expect(isValidBucketName('folder/name')).toBe(false)
    expect(isValidKey('folder/name')).toBe(true)
  })
})

describe('parseFileSizeToBytes', () => {
  it('keeps every significant figure of the size', async () => {
    const { parseFileSizeToBytes } = await import('./limits')

    expect(parseFileSizeToBytes('1024MB')).toBe(1_024_000_000)
    expect(parseFileSizeToBytes('2048KB')).toBe(2_048_000)
    expect(parseFileSizeToBytes('1234B')).toBe(1234)
  })

  it('returns whole bytes for every two-decimal size', async () => {
    const { parseFileSizeToBytes } = await import('./limits')
    const bytesPerHundredth = { GB: 10_000_000, MB: 10_000, KB: 10 }

    for (let hundredths = 1; hundredths <= 9999; hundredths++) {
      const size = (hundredths / 100).toFixed(2)
      for (const [unit, bytes] of Object.entries(bytesPerHundredth)) {
        expect(parseFileSizeToBytes(`${size}${unit}`)).toBe(hundredths * bytes)
      }
    }
  })

  it('accepts lowercase units', async () => {
    const { parseFileSizeToBytes } = await import('./limits')

    expect(parseFileSizeToBytes('1.5gb')).toBe(1_500_000_000)
    expect(parseFileSizeToBytes('50mb')).toBe(50_000_000)
  })

  it('rejects a size it cannot parse', async () => {
    const { parseFileSizeToBytes } = await import('./limits')

    for (const size of ['', 'MB', '10', '-1MB', '1.MB', '10TB', '10 MB']) {
      expect(() => parseFileSizeToBytes(size)).toThrow('Invalid file size format')
    }
  })
})

// -----------------------------------------------------------------------------
// UTF-16 ill-formedness: lone surrogates
//
// Rationale: JavaScript strings are UTF-16 internally. A high surrogate
// (U+D800–U+DBFF) without a matching low surrogate (U+DC00–U+DFFF) — or a
// low surrogate on its own — is ill-formed Unicode. When encoded to UTF-8
// (e.g. for XML serialisation in an S3 list response, or Buffer.byteLength
// counting), Node silently emits U+FFFD replacement bytes. That means a
// filename can pass validation once, be persisted as one byte sequence,
// then re-serialise as a *different* byte sequence — enabling identity
// splits and downstream lookup failures.
// -----------------------------------------------------------------------------

describe('isValidKey — UTF-16 well-formedness', () => {
  it('rejects a lone high surrogate', async () => {
    const { isValidKey } = await import('./limits')
    // U+D800 not followed by a low surrogate
    expect(isValidKey('file\uD800.txt')).toBe(false)
    expect(isValidKey('\uD800')).toBe(false)
    expect(isValidKey('a\uD83Db')).toBe(false) // high surrogate followed by regular char
  })

  it('rejects a lone low surrogate', async () => {
    const { isValidKey } = await import('./limits')
    expect(isValidKey('file\uDC00.txt')).toBe(false)
    expect(isValidKey('\uDFFF')).toBe(false)
    expect(isValidKey('a\uDC00b')).toBe(false)
  })

  it('accepts a well-formed surrogate pair', async () => {
    const { isValidKey } = await import('./limits')
    // U+1F600 😀 encoded as surrogate pair 😀
    expect(isValidKey('😀.png')).toBe(true)
    expect(isValidKey('😀')).toBe(true)
    // Emoji ZWJ sequence: 👨‍💻 (man + ZWJ + laptop)
    expect(isValidKey('👨‍💻.txt')).toBe(true)
  })

  it('rejects a surrogate at end-of-string', async () => {
    const { isValidKey } = await import('./limits')
    expect(isValidKey('file.txt\uD83D')).toBe(false)
  })

  it('rejects two high surrogates in a row', async () => {
    const { isValidKey } = await import('./limits')
    expect(isValidKey('\uD83D\uD83D')).toBe(false)
  })
})

// -----------------------------------------------------------------------------
// Unicode normalisation: NFC vs NFD
//
// Rationale: the string "café" can be encoded two ways:
//   NFC: [c, a, f, é]                              (4 code points)
//   NFD: [c, a, f, e, combining acute U+0301]      (5 code points)
// They render identically but are different byte sequences. Without a
// normalisation step, macOS clients (HFS+ enforces NFD) and Linux/S3
// (byte-transparent) can round-trip the same visual filename as *two
// different rows* in the database. This is the invisible-duplicate class
// of homograph attack on object listings.
//
// We expose `normalizeObjectKey()` as the canonical NFC gate. Callers that
// persist keys must run them through it. `isValidKey()` deliberately
// accepts *both* NFC and NFD so that validation is idempotent w.r.t.
// normalisation (all valid NFC inputs are also valid pre-normalisation).
// -----------------------------------------------------------------------------

describe('normalizeObjectKey — Unicode NFC canonicalisation', () => {
  it('collapses NFD → NFC for combining accents', async () => {
    const { normalizeObjectKey } = await import('./limits')
    const nfc = 'café.txt' // é as single code point U+00E9
    const nfd = 'café.txt' // e + combining acute U+0301
    expect(nfc).not.toBe(nfd) // sanity — they really are different byte sequences
    expect(normalizeObjectKey(nfd)).toBe(nfc)
    expect(normalizeObjectKey(nfc)).toBe(nfc) // idempotent
  })

  it('collapses Hangul jamo NFD to precomposed NFC', async () => {
    const { normalizeObjectKey } = await import('./limits')
    // "가" precomposed U+AC00 vs decomposed U+1100 U+1161
    const nfc = '가.txt'
    const nfd = '가.txt'
    expect(normalizeObjectKey(nfd)).toBe(nfc)
  })

  it('leaves ASCII keys byte-identical', async () => {
    const { normalizeObjectKey } = await import('./limits')
    const key = 'folder/subfolder/file.txt'
    expect(normalizeObjectKey(key)).toBe(key)
  })

  it('leaves emoji byte-identical (no NFC change)', async () => {
    const { normalizeObjectKey } = await import('./limits')
    expect(normalizeObjectKey('😀.png')).toBe('😀.png')
  })

  it('canonicalises Arabic composite forms', async () => {
    const { normalizeObjectKey } = await import('./limits')
    // Arabic letter alef with hamza above — NFC form U+0623, NFD form U+0627 + U+0654
    const nfc = 'أ.txt'
    const nfd = 'أ.txt'
    expect(normalizeObjectKey(nfd)).toBe(nfc)
  })
})

describe('isValidKey — accepts both NFC and NFD (normalisation-idempotent)', () => {
  it('accepts NFC composed form', async () => {
    const { isValidKey } = await import('./limits')
    expect(isValidKey('café.txt')).toBe(true)
  })

  it('accepts NFD decomposed form', async () => {
    const { isValidKey } = await import('./limits')
    // Callers still need to normalise before persisting; validation itself
    // stays permissive so `normalize → validate` and `validate → normalize`
    // both produce a consistent yes/no answer.
    expect(isValidKey('café.txt')).toBe(true)
  })

  it('normalisation preserves validity', async () => {
    const { isValidKey, normalizeObjectKey } = await import('./limits')
    const inputs = [
      'café.txt',
      'café.txt',
      '가.txt', // Hangul NFD
      'أ.pdf', // Arabic NFD
      '文档.txt',
      '😀.png',
    ]
    for (const input of inputs) {
      expect(isValidKey(input)).toBe(true)
      expect(isValidKey(normalizeObjectKey(input))).toBe(true)
    }
  })
})
