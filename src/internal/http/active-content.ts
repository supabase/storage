import { getConfig } from '../../config'

/**
 * Headers sent with an object whose content type a browser can run script from.
 *
 * `sandbox` puts the document in an opaque origin with script disabled, so it
 * still renders (an SVG opened in a tab, an XML tree) but cannot act on the
 * origin it is served from. It is ignored when the object loads as a
 * subresource, so `<img src>` is unaffected.
 *
 * `nosniff` keeps the browser on the declared type instead of guessing one from
 * the bytes, which is how a type it does not recognize ends up rendered as HTML.
 */
export const ACTIVE_CONTENT_HEADERS: Readonly<Record<string, string>> = Object.freeze({
  'content-security-policy': 'sandbox',
  'x-content-type-options': 'nosniff',
})

// RFC 9110 media type without parameters: token "/" token
const MEDIA_TYPE = /^[!#$%&'*+\-.^_`|~0-9a-z]+\/[!#$%&'*+\-.^_`|~0-9a-z]+$/

const ACTIVE_MEDIA_TYPES = new Set([
  'text/html',
  // XML documents can embed script through the XHTML or SVG namespace
  'text/xml',
  'application/xml',
  // XML aliases without the +xml suffix (Chromium/WebKit and Firefox)
  'text/xsl',
  'text/rdf',
  // Firefox converts a directory listing in this format into an HTML page
  'application/http-index-format',
  // browsers treat these as "no type" and guess one from the bytes
  'unknown/unknown',
  'application/unknown',
  'application/x-unknown-content-type',
  '*/*',
])

// Where a lenient parser stops reading the media type of a list entry
const LENIENT_TYPE_END = /[; \t(]/

// Each part of a multipart body carries its own content type, which can be an active one
const MULTIPART_PREFIX = 'multipart/'

// The value comes from the uploader or the request, so it is not parsed past this
// length. No real media type gets close to it.
const MAX_CONTENT_TYPE_LENGTH = 255

const SPACE = 0x20
const TAB = 0x09
const QUOTE = 0x22
const COMMA = 0x2c
const BACKSLASH = 0x5c

/**
 * Removes the spaces and tabs around a media type, the only whitespace a header
 * allows there. String.prototype.trim would also drop characters such as NBSP
 * and BOM, which make the value unparseable for a browser.
 *
 * A loop over the char codes, so the cost stays linear on any input.
 */
function trimSpacesAndTabs(value: string): string {
  let start = 0
  let end = value.length

  while (start < end && isSpaceOrTab(value.charCodeAt(start))) {
    start++
  }

  while (end > start && isSpaceOrTab(value.charCodeAt(end - 1))) {
    end--
  }

  return value.slice(start, end)
}

function isSpaceOrTab(charCode: number): boolean {
  return charCode === SPACE || charCode === TAB
}

/**
 * Splits a Content-Type value into its list entries, at the commas outside
 * quoted strings. This is how the Fetch standard splits a header value: a comma
 * in a parameter such as profile="a,b" stays in its entry, and a backslash in a
 * quoted string escapes the character after it. A quoted string that never
 * closes runs to the end of the value.
 */
function splitListEntries(value: string): string[] {
  const entries: string[] = []
  let start = 0
  let inQuotedString = false

  for (let i = 0; i < value.length; i++) {
    const charCode = value.charCodeAt(i)

    if (inQuotedString) {
      if (charCode === BACKSLASH) {
        i++
      } else if (charCode === QUOTE) {
        inQuotedString = false
      }
    } else if (charCode === QUOTE) {
      inQuotedString = true
    } else if (charCode === COMMA) {
      entries.push(value.slice(start, i))
      start = i + 1
    }
  }

  entries.push(value.slice(start))
  return entries
}

/** The media type of a list entry: lower case, without parameters. */
function mediaTypeOf(entry: string): string {
  return trimSpacesAndTabs(entry.split(';', 1)[0]).toLowerCase()
}

function isScriptCapable(mediaType: string): boolean {
  return (
    mediaType.endsWith('+xml') ||
    mediaType.startsWith(MULTIPART_PREFIX) ||
    ACTIVE_MEDIA_TYPES.has(mediaType)
  )
}

/**
 * Tells whether a browser may run script from a response with this
 * Content-Type when it is opened as a document.
 *
 * Matching ignores case and parameters. A value the browser cannot parse as a
 * media type also counts, since it then guesses the type from the bytes. A
 * comma-separated list counts when any of its entries does, because browsers
 * pick one entry and do not agree on which. A value longer than
 * MAX_CONTENT_TYPE_LENGTH counts without being parsed.
 *
 * A value that is not a string is not a content type and does not count. The
 * stored type comes from a jsonb column, which can hold anything.
 */
export function isActiveContentType(contentType: unknown): boolean {
  if (typeof contentType !== 'string' || !contentType) {
    return false
  }

  if (contentType.length > MAX_CONTENT_TYPE_LENGTH) {
    return true
  }

  const active = splitListEntries(contentType).some((entry) => {
    const mediaType = mediaTypeOf(entry)
    return !MEDIA_TYPE.test(mediaType) || isScriptCapable(mediaType)
  })

  if (active || !contentType.includes('"')) {
    return active
  }

  // A parser that does not read quoted strings splits at every comma, so it can
  // find an active type inside a parameter: text/plain; x=", text/html, ". Count
  // the value under that reading too, and end the type where the most lenient
  // parser does: at a space, tab, semicolon or opening parenthesis. A piece that
  // is still not a media type, such as b" from profile="a,b", is left out.
  return contentType.split(',').some((piece) => {
    const mediaType = trimSpacesAndTabs(piece).split(LENIENT_TYPE_END, 1)[0].toLowerCase()
    return MEDIA_TYPE.test(mediaType) && isScriptCapable(mediaType)
  })
}

/**
 * Returns the headers to add to an object response with this Content-Type,
 * or undefined when active content sandboxing is disabled or the type is inert.
 *
 * Pass `hasBody` when the response sends a body. A body that goes out with no
 * Content-Type counts as active, because the browser then guesses its type
 * from the bytes. A response with neither a type nor a body gets nothing. A
 * value that is not a string counts as no type.
 */
export function getActiveContentHeaders(
  contentType: unknown,
  hasBody = false
): Readonly<Record<string, string>> | undefined {
  if (!getConfig().responseActiveContentSandboxEnabled) {
    return undefined
  }

  const active =
    typeof contentType === 'string' && contentType ? isActiveContentType(contentType) : hasBody

  return active ? ACTIVE_CONTENT_HEADERS : undefined
}
