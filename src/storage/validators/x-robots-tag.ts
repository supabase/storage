import { ERRORS } from '@internal/errors'
import { hasInvalidHeaderValueChars } from '@internal/http/header'

const SIMPLE_RULES = [
  'all',
  'noindex',
  'nofollow',
  'none',
  'nosnippet',
  'indexifembedded',
  'notranslate',
  'noimageindex',
] as const

const PARAMETRIC_RULES = [
  'max-snippet',
  'max-image-preview',
  'max-video-preview',
  'unavailable_after',
] as const

const simpleRulesPattern = SIMPLE_RULES.join('|')
const parametricRulesPattern = PARAMETRIC_RULES.join('|')
const userAgentPattern = '[a-zA-Z0-9_.*/-]+'
const SIMPLE_RULE_REGEX = new RegExp(`^(${simpleRulesPattern})$`)
const PARAMETRIC_RULE_REGEX = new RegExp(`^(${parametricRulesPattern}):\\s*(.*)$`)
const USER_AGENT_REGEX = new RegExp(`^${userAgentPattern}$`)
const DECIMAL_INTEGER_REGEX = /^-?\d+$/
const UNAVAILABLE_AFTER_REGEX = new RegExp(
  `^(?:${userAgentPattern}\\s*:\\s*)?unavailable_after:\\s*[^,\\s].*?(?=,\\s*(?:${simpleRulesPattern}|${parametricRulesPattern}|${userAgentPattern}\\s*:|,|$)|$)`
)
const VALID_IMAGE_PREVIEW_VALUES = new Set(['none', 'standard', 'large'])

/**
 * Validates the X-Robots-Tag header value according to MDN specification
 * @see https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/X-Robots-Tag
 *
 * @param value - The X-Robots-Tag header value to validate
 * @throws {Error} If the header value is invalid
 */
export function validateXRobotsTag(value: string): void {
  if (!value || typeof value !== 'string') {
    throw ERRORS.InvalidXRobotsTag('X-Robots-Tag header value must be a non-empty string')
  }

  if (SIMPLE_RULE_REGEX.test(value)) {
    return
  }

  if (hasInvalidHeaderValueChars(value)) {
    throw ERRORS.InvalidXRobotsTag('X-Robots-Tag header contains invalid characters')
  }

  const trimmedValue = value.trim()
  if (!trimmedValue) {
    throw ERRORS.InvalidXRobotsTag('X-Robots-Tag header value must be a non-empty string')
  }

  const parts = splitRules(trimmedValue)

  for (const part of parts) {
    if (!part) {
      throw ERRORS.InvalidXRobotsTag('X-Robots-Tag header contains empty rule')
    }

    if (tryValidateDirective(part)) {
      continue
    }

    // Check if this has a colon (could be user agent prefix)
    const colonIndex = part.indexOf(':')
    if (colonIndex !== -1) {
      const beforeColon = part.substring(0, colonIndex).trim()
      const afterColon = part.substring(colonIndex + 1).trim()

      if (!USER_AGENT_REGEX.test(beforeColon)) {
        throw ERRORS.InvalidXRobotsTag(`Invalid X-Robots-Tag user agent: "${beforeColon}"`)
      }

      if (!afterColon) {
        throw ERRORS.InvalidXRobotsTag(
          `X-Robots-Tag user agent "${beforeColon}" has no rules specified`
        )
      }

      if (!tryValidateDirective(afterColon)) {
        throw ERRORS.InvalidXRobotsTag(`Invalid X-Robots-Tag rule: "${afterColon}"`)
      }
      continue
    }

    throw ERRORS.InvalidXRobotsTag(`Invalid X-Robots-Tag rule: "${part}"`)
  }
}

function tryValidateDirective(part: string): boolean {
  const parametricMatch = part.match(PARAMETRIC_RULE_REGEX)
  if (parametricMatch) {
    const [, ruleName, ruleValue] = parametricMatch
    validateParametricRule(ruleName, ruleValue.trim())
    return true
  }

  return SIMPLE_RULE_REGEX.test(part)
}

/**
 * Splits rules by comma, handling parametric rules with dates that contain commas
 */
function splitRules(value: string): string[] {
  const parts: string[] = []
  let remaining = value

  while (remaining) {
    remaining = remaining.trim()
    if (!remaining) break

    // For unavailable_after (optionally scoped to a user agent), extract date value (may contain commas)
    const dateMatch = remaining.match(UNAVAILABLE_AFTER_REGEX)
    if (dateMatch) {
      parts.push(dateMatch[0])
      remaining = remaining.substring(dateMatch[0].length).replace(/^,\s*/, '')
      continue
    }

    // Default: split by comma (for other parametric rules and simple rules)
    const nextComma = remaining.indexOf(',')
    if (nextComma === -1) {
      parts.push(remaining)
      remaining = ''
    } else {
      parts.push(remaining.substring(0, nextComma).trim())
      remaining = remaining.substring(nextComma + 1).trim()
    }
  }

  return parts
}

/**
 * Validates a parametric rule value
 */
function validateParametricRule(ruleName: string, ruleValue: string): void {
  if (!ruleValue) {
    throw ERRORS.InvalidXRobotsTag(`X-Robots-Tag rule "${ruleName}" requires a value`)
  }

  switch (ruleName) {
    case 'max-snippet':
    case 'max-video-preview': {
      const num = Number(ruleValue)
      // -1 ("no limit", the default) and 0 ("no snippet") are both valid per the
      // robots meta spec, alongside any positive length.
      if (!DECIMAL_INTEGER_REGEX.test(ruleValue) || !Number.isInteger(num) || num < -1) {
        throw ERRORS.InvalidXRobotsTag(
          `X-Robots-Tag "${ruleName}" value must be an integer >= -1, got: "${ruleValue}"`
        )
      }
      break
    }

    case 'max-image-preview': {
      if (!VALID_IMAGE_PREVIEW_VALUES.has(ruleValue)) {
        throw ERRORS.InvalidXRobotsTag(
          `X-Robots-Tag "max-image-preview" value must be one of: none, standard, large, got: "${ruleValue}"`
        )
      }
      break
    }

    case 'unavailable_after': {
      // Check if it's a valid date string (try parsing it)
      if (Number.isNaN(Date.parse(ruleValue))) {
        throw ERRORS.InvalidXRobotsTag(
          `X-Robots-Tag "unavailable_after" value must be a valid date, got: "${ruleValue}"`
        )
      }
      break
    }
  }
}
