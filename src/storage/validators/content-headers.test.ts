import { ErrorCode } from '@internal/errors'
import { validateContentDisposition, validateContentLanguage } from './content-headers'

describe.each([
  ['Content-Disposition', validateContentDisposition, 'attachment; filename="report.pdf"'],
  ['Content-Language', validateContentLanguage, 'en-US, nl'],
] as const)('%s', (_name, validate, valid) => {
  it('preserves a valid value', () => {
    expect(validate(valid)).toBe(valid)
  })

  it.each([undefined, ''])('treats %j as unset', (value) => {
    expect(validate(value)).toBeUndefined()
  })

  it.each([
    `${valid}\r\nX-Foo: bar`,
    `${valid}\n`,
    `${valid}\u0000`,
    'éĀ',
    123,
    null,
    'v'.repeat(8193),
  ])('rejects invalid value %j', (value) => {
    expect(() => validate(value)).toThrow(
      expect.objectContaining({ code: ErrorCode.InvalidParameter })
    )
  })
})
