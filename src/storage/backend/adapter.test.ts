import { ERRORS, ErrorCode, StorageBackendError } from '@internal/errors'
import { describe, expect, it } from 'vitest'
import {
  isMissingBackendMultipartUpload,
  isMissingBackendObject,
  SEPARATOR,
  splitOptionalVersion,
  withOptionalVersion,
} from './adapter'

describe('isMissingBackendObject', () => {
  it('recognizes confirmed object absence and filesystem ENOENT', () => {
    expect(isMissingBackendObject(Object.assign(new Error('missing'), { code: 'ENOENT' }))).toBe(
      true
    )
    expect(
      isMissingBackendObject(
        StorageBackendError.fromError(
          Object.assign(new Error('missing'), {
            name: 'NoSuchKey',
            $metadata: { httpStatusCode: 404 },
          })
        )
      )
    ).toBe(true)
  })

  it('recognizes an unwrapped S3 NoSuchKey', () => {
    const missing = { name: 'NoSuchKey', $metadata: { httpStatusCode: 404 } }
    expect(isMissingBackendObject(Object.assign(new Error('missing'), missing))).toBe(true)
  })

  it('does not infer backend absence from missing database metadata', () => {
    expect(isMissingBackendObject(ERRORS.NoSuchKey('key'))).toBe(false)
  })

  it.each(['NoSuchBucket', 'NotFound', 'AccessDenied'])(
    'does not treat %s as proven object absence',
    (name) => {
      const error = StorageBackendError.fromError(
        Object.assign(new Error(name), {
          name,
          $metadata: { httpStatusCode: 404 },
        })
      )
      expect(isMissingBackendObject(error)).toBe(false)
    }
  )

  it('does not trust a NoSuchKey label without a matching 404 status', () => {
    const error = StorageBackendError.fromError(
      Object.assign(new Error('missing'), {
        name: 'NoSuchKey',
        $metadata: { httpStatusCode: 503 },
      })
    )
    expect(isMissingBackendObject(error)).toBe(false)
  })
})

describe('isMissingBackendMultipartUpload', () => {
  it('recognizes confirmed S3 NoSuchUpload (raw or wrapped)', () => {
    const rawS3 = Object.assign(new Error('missing'), {
      name: 'NoSuchUpload',
      $metadata: { httpStatusCode: 404 },
    })

    expect(isMissingBackendMultipartUpload(rawS3)).toBe(true)
    expect(isMissingBackendMultipartUpload(StorageBackendError.fromError(rawS3))).toBe(true)
  })

  it('does not infer backend absence from filesystem ENOENT or missing database metadata', () => {
    const enoent = Object.assign(new Error('missing token file'), { code: 'ENOENT' })

    expect(isMissingBackendMultipartUpload(enoent)).toBe(false)
    expect(isMissingBackendMultipartUpload(StorageBackendError.fromError(enoent))).toBe(false)
    expect(isMissingBackendMultipartUpload(ERRORS.NoSuchUpload('upload-1'))).toBe(false)
  })

  it.each(['NoSuchBucket', 'NoSuchKey', 'NotFound', 'AccessDenied'])(
    'does not treat %s as proven multipart upload absence',
    (name) => {
      const error = Object.assign(new Error(name), {
        name,
        $metadata: { httpStatusCode: 404 },
      })
      expect(isMissingBackendMultipartUpload(error)).toBe(false)
      expect(isMissingBackendMultipartUpload(StorageBackendError.fromError(error))).toBe(false)
    }
  )

  it.each([503, undefined, null])(
    'does not trust a NoSuchUpload label with metadata status %s',
    (httpStatusCode) => {
      const error = Object.assign(new Error('missing'), {
        name: 'NoSuchUpload',
        $metadata:
          httpStatusCode === null ? null : httpStatusCode === undefined ? {} : { httpStatusCode },
      })
      const wrapped =
        httpStatusCode === null
          ? new StorageBackendError({
              code: ErrorCode.S3Error,
              httpStatusCode: 500,
              message: 'NoSuchUpload',
              originalError: error,
            })
          : StorageBackendError.fromError(error)

      expect(isMissingBackendMultipartUpload(error)).toBe(false)
      expect(isMissingBackendMultipartUpload(wrapped)).toBe(false)
    }
  )
})

describe('withOptionalVersion', () => {
  it('keeps legacy and absent versions on the unsuffixed physical key', () => {
    expect(withOptionalVersion('bucket/key')).toBe('bucket/key')
    expect(withOptionalVersion('bucket/key', null)).toBe('bucket/key')
  })

  it('suffixes ordinary internal versions', () => {
    expect(withOptionalVersion('bucket/key', 'version-id')).toBe(`bucket/key${SEPARATOR}version-id`)
  })

  it('splits a physical revision using the configured separator', () => {
    expect(splitOptionalVersion(`bucket/key${SEPARATOR}version-id`)).toEqual({
      key: 'bucket/key',
      version: 'version-id',
    })
  })

  it('treats a key without the configured separator as a legacy revision', () => {
    expect(splitOptionalVersion('object')).toEqual({
      key: 'object',
      version: null,
    })
  })
})
