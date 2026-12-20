import { ERRORS } from '@internal/errors'
import { isValidHeaderValue } from '@internal/http/header'

function validateHeaderValue(name: string, value: unknown): string | undefined {
  if (value === undefined || value === '') {
    return undefined
  }

  if (typeof value !== 'string' || !isValidHeaderValue(value)) {
    throw ERRORS.InvalidParameter(name)
  }

  return value
}

export function validateContentDisposition(value: unknown): string | undefined {
  return validateHeaderValue('contentDisposition', value)
}

export function validateContentLanguage(value: unknown): string | undefined {
  return validateHeaderValue('contentLanguage', value)
}
