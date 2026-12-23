import { validateXRobotsTag } from './x-robots-tag'

describe('validateXRobotsTag', () => {
  describe('invalid inputs', () => {
    it('should throw error for empty string', () => {
      expect(() => validateXRobotsTag('')).toThrow(
        'X-Robots-Tag header value must be a non-empty string'
      )
    })

    it('should throw error for whitespace-only string', () => {
      expect(() => validateXRobotsTag('   ')).toThrow(
        'X-Robots-Tag header value must be a non-empty string'
      )
    })

    it('should throw error for non-string value', () => {
      expect(() => validateXRobotsTag(null as unknown as string)).toThrow(
        'X-Robots-Tag header value must be a non-empty string'
      )
    })

    it('should throw error for undefined', () => {
      expect(() => validateXRobotsTag(undefined as unknown as string)).toThrow(
        'X-Robots-Tag header value must be a non-empty string'
      )
    })

    it('should throw error for empty rule in comma-separated list', () => {
      expect(() => validateXRobotsTag('noindex,  , nofollow')).toThrow(
        'X-Robots-Tag header contains empty rule'
      )
    })

    it('should throw error for invalid rule', () => {
      expect(() => validateXRobotsTag('invalidrule')).toThrow(
        'Invalid X-Robots-Tag rule: "invalidrule"'
      )
    })
  })

  describe('valid simple rules', () => {
    it('should accept "all"', () => {
      expect(() => validateXRobotsTag('all')).not.toThrow()
    })

    it('should accept "noindex"', () => {
      expect(() => validateXRobotsTag('noindex')).not.toThrow()
    })

    it('should accept "nofollow"', () => {
      expect(() => validateXRobotsTag('nofollow')).not.toThrow()
    })

    it('should accept "none"', () => {
      expect(() => validateXRobotsTag('none')).not.toThrow()
    })

    it('should accept "nosnippet"', () => {
      expect(() => validateXRobotsTag('nosnippet')).not.toThrow()
    })

    it('should accept "indexifembedded"', () => {
      expect(() => validateXRobotsTag('indexifembedded')).not.toThrow()
    })

    it('should accept "notranslate"', () => {
      expect(() => validateXRobotsTag('notranslate')).not.toThrow()
    })

    it('should accept "noimageindex"', () => {
      expect(() => validateXRobotsTag('noimageindex')).not.toThrow()
    })
  })

  describe('multiple rules', () => {
    it('should accept multiple valid rules separated by commas', () => {
      expect(() => validateXRobotsTag('noindex, nofollow')).not.toThrow()
    })

    it('should accept multiple rules with extra whitespace', () => {
      expect(() => validateXRobotsTag('noindex,   nofollow,  noimageindex')).not.toThrow()
    })

    it('should accept rules with trailing comma and whitespace', () => {
      expect(() => validateXRobotsTag('noindex, nofollow,   ')).not.toThrow()
    })

    it('should accept single rule with trailing comma', () => {
      expect(() => validateXRobotsTag('noindex,')).not.toThrow()
    })

    it('should throw for invalid rule in multiple rules', () => {
      expect(() => validateXRobotsTag('noindex, invalidrule, nofollow')).toThrow(
        'Invalid X-Robots-Tag rule: "invalidrule"'
      )
    })
  })

  describe.each(['max-snippet', 'max-video-preview'])('%s parametric rule', (ruleName) => {
    it.each(['50', '0', '-1'])('should accept integer value "%s"', (value) => {
      expect(() => validateXRobotsTag(`${ruleName}: ${value}`)).not.toThrow()
    })

    it.each(['-2', 'abc', '-0.5', '-1.5', '50a', '0x10', '1e3'])(
      'should throw for invalid integer value "%s"',
      (value) => {
        expect(() => validateXRobotsTag(`${ruleName}: ${value}`)).toThrow(
          `X-Robots-Tag "${ruleName}" value must be an integer >= -1`
        )
      }
    )

    it.each(['', '   '])('should throw for missing value "%s"', (value) => {
      expect(() => validateXRobotsTag(`${ruleName}: ${value}`)).toThrow(
        `X-Robots-Tag rule "${ruleName}" requires a value`
      )
    })
  })

  describe('max-image-preview parametric rule', () => {
    it.each(['none', 'standard', 'large'])('should accept "%s"', (value) => {
      expect(() => validateXRobotsTag(`max-image-preview: ${value}`)).not.toThrow()
    })

    it('should throw for invalid value', () => {
      expect(() => validateXRobotsTag('max-image-preview: invalid')).toThrow(
        'X-Robots-Tag "max-image-preview" value must be one of: none, standard, large'
      )
    })

    it('should throw for missing value', () => {
      expect(() => validateXRobotsTag('max-image-preview:')).toThrow(
        'X-Robots-Tag rule "max-image-preview" requires a value'
      )
    })
  })

  describe('unavailable_after parametric rule', () => {
    it('should accept valid RFC 822 date', () => {
      expect(() =>
        validateXRobotsTag('unavailable_after: Wed, 03 Dec 2025 13:09:53 GMT')
      ).not.toThrow()
    })

    it('should accept valid ISO 8601 date', () => {
      expect(() => validateXRobotsTag('unavailable_after: 2025-12-03T13:09:53Z')).not.toThrow()
    })

    it('should accept other valid date format', () => {
      expect(() => validateXRobotsTag('unavailable_after: 2025-12-03')).not.toThrow()
      expect(() => validateXRobotsTag('unavailable_after: Dec 3, 2025')).not.toThrow()
      expect(() => validateXRobotsTag('unavailable_after: Dec 3, 2025, noindex')).not.toThrow()
    })

    it('should accept ISO 8601 date with trailing comma', () => {
      expect(() => validateXRobotsTag('unavailable_after: 2025-12-03T13:09:53Z,')).not.toThrow()
    })

    it('should accept RFC 822 date followed by another rule', () => {
      expect(() =>
        validateXRobotsTag('unavailable_after: Wed, 03 Dec 2025 13:09:53 GMT, noindex')
      ).not.toThrow()
    })

    it('should accept extra whitespace before an RFC 822 date followed by another rule', () => {
      expect(() =>
        validateXRobotsTag('unavailable_after:  Wed, 03 Dec 2025 13:09:53 GMT, noindex')
      ).not.toThrow()
    })

    it('should throw for invalid date', () => {
      expect(() => validateXRobotsTag('unavailable_after: not-a-date')).toThrow(
        'X-Robots-Tag "unavailable_after" value must be a valid date'
      )
    })

    it('should throw for missing value', () => {
      expect(() => validateXRobotsTag('unavailable_after:')).toThrow(
        'X-Robots-Tag rule "unavailable_after" requires a value'
      )
      expect(() => validateXRobotsTag('unavailable_after:, max-image-preview: 10')).toThrow(
        'X-Robots-Tag rule "unavailable_after" requires a value'
      )
    })

    it.each([
      'unavailable_after: 2025-12-03,, noindex',
      'unavailable_after: 2025-12-03,  , nofollow',
      'unavailable_after: Wed, 03 Dec 2025 13:09:53 GMT, , noindex',
    ])('should throw for empty rule after unavailable_after %j', (value) => {
      expect(() => validateXRobotsTag(value)).toThrow('X-Robots-Tag header contains empty rule')
    })
  })

  describe('user agent specific rules', () => {
    it('should accept single rule for specific user agent', () => {
      expect(() => validateXRobotsTag('googlebot: noindex')).not.toThrow()
    })

    it('should accept multiple rules for specific user agent', () => {
      expect(() => validateXRobotsTag('googlebot: noindex, nofollow')).not.toThrow()
    })

    it('should accept multiple user agents with different rules', () => {
      expect(() =>
        validateXRobotsTag('BadBot: noindex, nofollow, googlebot: nofollow')
      ).not.toThrow()
    })

    it('should throw for user agent with no rules', () => {
      expect(() => validateXRobotsTag('googlebot:')).toThrow(
        'X-Robots-Tag user agent "googlebot" has no rules specified'
      )
    })

    it('should throw for user agent with whitespace-only rules', () => {
      expect(() => validateXRobotsTag('googlebot:   ')).toThrow(
        'X-Robots-Tag user agent "googlebot" has no rules specified'
      )
    })

    it('should throw for invalid rule in user agent rules', () => {
      expect(() => validateXRobotsTag('googlebot: invalidrule')).toThrow(
        'Invalid X-Robots-Tag rule: "invalidrule"'
      )
    })

    it.each([
      '*: noindex',
      'noindex, *: nofollow',
      'archive.org_bot: noindex',
      'Mail.RU_Bot: noindex',
      'MistralAI-User/1.0: noindex',
      'googlebot: unavailable_after: Wed, 03 Dec 2025 13:09:53 GMT',
      'googlebot: unavailable_after: Wed, 03 Dec 2025 13:09:53 GMT, noindex',
      'noindex, googlebot: unavailable_after: Wed, 03 Dec 2025 13:09:53 GMT, bingbot: unavailable_after: Thu, 04 Dec 2025 13:09:53 GMT',
      'googlebot : unavailable_after: Wed, 03 Dec 2025 13:09:53 GMT',
      'googlebot: unavailable_after: Dec 3, 2025, noindex',
      'googlebot: unavailable_after: 2025-12-03T13:09:53Z,',
      'googlebot: unavailable_after: 2025-12-03, bingbot : noindex',
      'archive.org_bot: unavailable_after: Wed, 03 Dec 2025 13:09:53 GMT, noindex',
    ])('should accept user agent rule %j', (value) => {
      expect(() => validateXRobotsTag(value)).not.toThrow()
    })

    it.each([
      ['empty user agent', ': noindex', 'Invalid X-Robots-Tag user agent: ""'],
      ['space in user agent', 'bad bot: noindex', 'Invalid X-Robots-Tag user agent: "bad bot"'],
      [
        'nested user agent',
        'googlebot: bingbot: noindex',
        'Invalid X-Robots-Tag rule: "bingbot: noindex"',
      ],
      [
        'deeply colon-repeated input',
        `${'a:'.repeat(15_000)}noindex`,
        'Invalid X-Robots-Tag rule:',
      ],
      [
        'empty scoped unavailable_after before next directive',
        'googlebot: unavailable_after:, max-image-preview: 10',
        'X-Robots-Tag rule "unavailable_after" requires a value',
      ],
      [
        'empty rule after scoped ISO date',
        'googlebot: unavailable_after: 2025-12-03,, noindex',
        'X-Robots-Tag header contains empty rule',
      ],
      [
        'empty rule with spaces after scoped ISO date',
        'googlebot: unavailable_after: 2025-12-03,  , nofollow',
        'X-Robots-Tag header contains empty rule',
      ],
      [
        'empty rule after scoped RFC 822 date',
        'googlebot: unavailable_after: Wed, 03 Dec 2025 13:09:53 GMT, , noindex',
        'X-Robots-Tag header contains empty rule',
      ],
    ])('should reject %s', (_label, value, expectedMessage) => {
      expect(() => validateXRobotsTag(value)).toThrow(
        expect.objectContaining({
          error: 'invalid_x_robots_tag',
          code: 'InvalidRequest',
          message: expect.stringContaining(expectedMessage),
        })
      )
    })

    it.each([
      ['CRLF in user agent', 'bot\r\nX-Injected: 1: noindex'],
      ['trailing CRLF before colon', 'bot\r\n: noindex'],
      ['CRLF after colon', 'googlebot:\r\nnoindex'],
      ['CRLF between rules', 'noindex,\r\nnofollow'],
      ['trailing CRLF', 'noindex\r\n'],
      ['NUL inside unavailable_after', 'unavailable_after: 2025-12-03 (\u0000)'],
    ])('should reject control characters (%s)', (_label, value) => {
      expect(() => validateXRobotsTag(value)).toThrow(
        expect.objectContaining({
          error: 'invalid_x_robots_tag',
          code: 'InvalidRequest',
          message: expect.stringContaining('X-Robots-Tag header contains invalid characters'),
        })
      )
    })
  })

  describe('invalid parametric rule names', () => {
    it('should throw for unknown parametric rule', () => {
      // When an unknown parametric-looking rule is provided, it's treated as a user agent
      // and the value is validated as a rule, which should fail
      expect(() => validateXRobotsTag('unknown-rule: invalidvalue')).toThrow(
        'Invalid X-Robots-Tag rule: "invalidvalue"'
      )
    })
  })

  describe('complex mixed rules', () => {
    it('should accept mix of simple and parametric rules', () => {
      expect(() => validateXRobotsTag('noindex, max-snippet: 100')).not.toThrow()
    })

    it('should accept mix of user agent and parametric rules', () => {
      expect(() => validateXRobotsTag('googlebot: noindex, max-snippet: 50')).not.toThrow()
    })

    it('should accept complex real-world example', () => {
      expect(() =>
        validateXRobotsTag('noindex, nofollow, max-snippet: 100, max-image-preview: large')
      ).not.toThrow()
    })
  })

  describe('whitespace handling', () => {
    it('should accept rules with excessive whitespace between rules', () => {
      expect(() => validateXRobotsTag('noindex,     nofollow,   noimageindex')).not.toThrow()
    })

    it('should accept parametric rules with whitespace after colon', () => {
      expect(() => validateXRobotsTag('max-snippet:    50')).not.toThrow()
    })

    it('should reject rules with spaces in rule names', () => {
      expect(() => validateXRobotsTag('no index')).toThrow('Invalid X-Robots-Tag rule: "no index"')
    })

    it('should accept rules with leading and trailing whitespace', () => {
      expect(() => validateXRobotsTag('  noindex, nofollow  ')).not.toThrow()
    })
  })
})
