import { ErrorCode } from '@internal/errors'
import { describe, expect, it } from 'vitest'
import { assertCopySourcePreconditions, needsCopySourceETag } from './copy-source-preconditions'

describe('copy-source preconditions', () => {
  const etag = '"source-etag"'

  it('only skips ETag calculation for standalone wildcards', () => {
    expect(needsCopySourceETag({ ifMatch: '*', ifNoneMatch: ' * ' })).toBe(false)
    expect(needsCopySourceETag({ ifMatch: '*', ifNoneMatch: etag })).toBe(true)
    expect(needsCopySourceETag({ ifMatch: `*, ${etag}` })).toBe(true)
  })

  it.each(['', '   '])('only wildcards match a missing ETag (%j)', (missing) => {
    const failed = expect.objectContaining({
      code: ErrorCode.PreconditionFailed,
      httpStatusCode: 412,
      userStatusCode: 412,
      message: 'PreconditionFailed',
    })
    expect(() => assertCopySourcePreconditions({ ifMatch: '""' }, missing)).toThrow(failed)
    expect(() => assertCopySourcePreconditions({ ifNoneMatch: '*' }, missing)).toThrow(failed)
    expect(() => assertCopySourcePreconditions({ ifMatch: '*' }, missing)).not.toThrow()
    expect(() => assertCopySourcePreconditions({ ifNoneMatch: '""' }, missing)).not.toThrow()
  })

  it.each([undefined, new Date(NaN)])('ignores an unavailable LastModified (%s)', (modified) => {
    const conditions = { ifModifiedSince: new Date('2027-01-01'), ifUnmodifiedSince: new Date(0) }
    expect(() => assertCopySourcePreconditions(conditions, etag, modified)).not.toThrow()
  })
})
