import { authHeadersSchema } from './auth'

const binaryBodyOnly = 'Ignored for multipart/form-data uploads.'

export const objectUploadHeadersSchema = {
  type: 'object',
  properties: {
    ...authHeadersSchema.properties,
    'content-type': {
      type: 'string',
      description:
        'Media type stored with the object. Defaults to application/octet-stream. For multipart/form-data uploads, the contentType form field or the file part type is stored instead.',
      examples: ['image/png'],
    },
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
