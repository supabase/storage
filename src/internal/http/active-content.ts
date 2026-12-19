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

// Each part of a multipart body carries its own content type, which can be an active one
const MULTIPART_PREFIX = 'multipart/'

// The value comes from the uploader or the request, so it is not parsed past this
// length. No real media type gets close to it.
const MAX_CONTENT_TYPE_LENGTH = 255

const SPACE = 0x20
const TAB = 0x09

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
 * Tells whether a browser may run script from a response with this
 * Content-Type when it is opened as a document.
 *
 * Matching ignores case and parameters. A value the browser cannot parse as a
 * media type also counts, since it then guesses the type from the bytes. A
 * comma-separated list counts when any of its entries does, because browsers
 * pick one entry and do not agree on which. A value longer than
 * MAX_CONTENT_TYPE_LENGTH counts without being parsed.
 */
export function isActiveContentType(contentType: string | undefined): boolean {
  if (!contentType) {
    return false
  }

  if (contentType.length > MAX_CONTENT_TYPE_LENGTH) {
    return true
  }

  return contentType.split(',').some((entry) => {
    const mediaType = trimSpacesAndTabs(entry.split(';', 1)[0]).toLowerCase()

    return (
      !MEDIA_TYPE.test(mediaType) ||
      mediaType.endsWith('+xml') ||
      mediaType.startsWith(MULTIPART_PREFIX) ||
      ACTIVE_MEDIA_TYPES.has(mediaType)
    )
  })
}

/**
 * Returns the headers to add to an object response with this Content-Type,
 * or undefined when active content sandboxing is disabled or the type is inert.
 *
 * Pass `hasBody` when the response sends a body. A body that goes out with no
 * Content-Type counts as active, because the browser then guesses its type
 * from the bytes. A response with neither a type nor a body gets nothing.
 */
export function getActiveContentHeaders(
  contentType: string | undefined,
  hasBody = false
): Readonly<Record<string, string>> | undefined {
  if (!getConfig().responseActiveContentSandboxEnabled) {
    return undefined
  }

  const active = contentType ? isActiveContentType(contentType) : hasBody

  return active ? ACTIVE_CONTENT_HEADERS : undefined
}
