import { buildUtcDate, HTTP_MONTHS, parseHttpDate } from './conditional'
import { isValidHeader } from './header'

// Relaxed RFC 2822 / HTTP-date variants (single-digit day, UTC suffix, numeric offset)
// plus ISO-8601 date / date-time with explicit timezone. Kept specific to Expires so
// conditional request headers remain strict RFC 9110 via parseHttpDate.
const RFC_2822_EXPIRES =
  /^(?:(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun),\s*)?(\d{1,2})\s+(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\s+(\d{4})\s+(\d{2}):(\d{2}):(\d{2})\s+(GMT|UTC|([+-])(\d{2})(\d{2}))$/i
const ISO_8601_EXPIRES =
  /^(\d{4})-(\d{2})-(\d{2})(?:T(\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?(Z|([+-])(\d{2}):?(\d{2})))?$/i

function parseExtendedExpiresDate(value: string): Date | undefined {
  const rfc2822 = RFC_2822_EXPIRES.exec(value)
  if (rfc2822) {
    return buildUtcDate(
      Number(rfc2822[3]),
      HTTP_MONTHS[rfc2822[2].toLowerCase()],
      Number(rfc2822[1]),
      Number(rfc2822[4]),
      Number(rfc2822[5]),
      Number(rfc2822[6]),
      0,
      rfc2822[8],
      rfc2822[9],
      rfc2822[10]
    )
  }

  const iso = ISO_8601_EXPIRES.exec(value)
  if (iso) {
    const ms = iso[7] ? Number(iso[7].slice(0, 3).padEnd(3, '0')) : 0
    return buildUtcDate(
      Number(iso[1]),
      Number(iso[2]) - 1,
      Number(iso[3]),
      iso[4] ? Number(iso[4]) : 0,
      iso[5] ? Number(iso[5]) : 0,
      iso[6] ? Number(iso[6]) : 0,
      ms,
      iso[9],
      iso[10],
      iso[11]
    )
  }

  return undefined
}

export function parseExpiresHeader(value: string | undefined): Date | undefined {
  if (!value) {
    return undefined
  }
  const trimmed = value.trim()
  if (!trimmed) {
    return undefined
  }
  return parseHttpDate(trimmed) ?? parseExtendedExpiresDate(trimmed)
}

export function formatExpiresHeader(date: Date | undefined): string | undefined {
  if (!date || !Number.isFinite(date.getTime())) {
    return undefined
  }
  const year = date.getUTCFullYear()
  return year >= 0 && year <= 9999 ? date.toUTCString() : undefined
}

export function readStoredExpires(
  metadata: Record<string, unknown> | null | undefined
): string | undefined {
  const value = metadata?.expires
  return typeof value === 'string' && value && isValidHeader('expires', value) ? value : undefined
}
