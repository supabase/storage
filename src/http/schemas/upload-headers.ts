import { authHeadersSchema } from './auth'

const binaryBodyOnly = 'Ignored for multipart/form-data uploads.'

export const objectUploadDescription =
  'Send the file as the raw request body, or as the file part of a multipart/form-data request. For a raw body, the Content-Type header is stored as the media type and defaults to application/octet-stream. For multipart/form-data, the contentType form field or the media type of the file part is stored instead.'

export const objectUploadHeadersSchema = {
  type: 'object',
  properties: {
    ...authHeadersSchema.properties,
    'cache-control': {
      type: 'string',
      description: `Cache-Control value stored with the object. Defaults to no-cache. ${binaryBodyOnly}`,
      examples: ['max-age=3600'],
    },
    'content-encoding': {
      type: 'string',
      description: `Content coding of the stored bytes, stored with the object. ${binaryBodyOnly}`,
      examples: ['gzip'],
    },
    'x-metadata': {
      type: 'string',
      description: `Base64-encoded JSON object stored as the object's user metadata. ${binaryBodyOnly}`,
      examples: ['eyJrZXkiOiJ2YWx1ZSJ9'],
    },
    'x-robots-tag': {
      type: 'string',
      description: 'X-Robots-Tag value returned when the object is served. Defaults to none.',
      examples: ['noindex'],
    },
  },
  required: authHeadersSchema.required,
} as const
