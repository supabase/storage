import Ajv from 'ajv'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { finiteKeyword } from '../finite'
import { transformationOptionsSchema } from './transformations'

vi.mock('../../config', () => ({
  getConfig: () => ({ imgLimits: { size: { min: 16, max: 2400 } } }),
}))

function createValidator(schema: object) {
  const ajv = new Ajv({
    allErrors: true,
    coerceTypes: true,
  })
  ajv.addKeyword(finiteKeyword)
  return { ajv, validate: ajv.compile(schema) }
}

async function loadSchema(size: { min: number; max: number }) {
  vi.resetModules()
  vi.doMock('../../config', () => ({
    getConfig: () => ({ imgLimits: { size } }),
  }))
  const mod = await import('./transformations')
  return mod.transformationOptionsSchema
}

describe('transformationOptionsSchema', () => {
  const { ajv, validate } = createValidator(transformationOptionsSchema)

  afterEach(() => {
    vi.doUnmock('../../config')
  })

  it.each([
    {},
    { width: '0', height: '100' },
    { width: 100, height: 0 },
    { width: 0, height: 0 },
    { width: 16, height: 2400 },
    { width: 2400, height: 16 },
    { width: 100, height: 100, resize: 'cover' },
    { gravity: 'sm' },
    { gravity: 'sm', x_offset: 12, y_offset: -4 },
    { gravity: 'ce' },
    { gravity: 'no', x_offset: 12, y_offset: -4 },
    { gravity: 'noea', x_offset: 0.25, y_offset: 0.75 },
    { gravity: 'fp', x_offset: 0, y_offset: 1 },
    { gravity: 'fp', x_offset: 0.5, y_offset: 0.75 },
    { x_offset: 0.5, y_offset: 0.5 },
  ])('accepts %j', (value) => {
    expect(validate(value)).toBe(true)
  })

  it.each([
    [{ width: -1 }, /width/],
    [{ width: 2401, height: 1200 }, /width must be <= 2400/],
    [{ width: 0, height: 2401 }, /height must be <= 2400/],
    [{ width: 15 }, /width must be >= 16/],
    [{ width: '0', height: '15' }, /height must be >= 16/],
    [{ gravity: 'fp' }, /x_offset|y_offset/],
    [{ gravity: 'fp', x_offset: 0.5 }, /y_offset/],
    [{ gravity: 'fp', x_offset: 1.1, y_offset: 0.5 }, /x_offset|<=/],
    [{ gravity: 'fp', x_offset: -0.1, y_offset: 0.5 }, /x_offset|>=/],
    [{ gravity: 'obj' }, /gravity/],
    [{ x_offset: Number.POSITIVE_INFINITY }, /finite|x_offset/],
  ])('rejects %j', (value, message) => {
    expect(validate(value)).toBe(false)
    expect(ajv.errorsText(validate.errors)).toMatch(message)
  })

  it.each([
    ['min=0 (sample env)', { min: 0, max: 2000 }],
    ['min=1 (default)', { min: 1, max: 2000 }],
    ['invalid limits fallback', { min: Number.NaN, max: Number.NaN }],
  ])('uses plain 0..2000 bounds without anyOf for %s', async (_label, limits) => {
    const schema = await loadSchema(limits)
    const { ajv: plainAjv, validate: validatePlain } = createValidator(schema)

    for (const axis of ['width', 'height'] as const) {
      expect(schema.properties[axis]).toMatchObject({ type: 'integer', minimum: 0, maximum: 2000 })
      expect(schema.properties[axis]).not.toHaveProperty('anyOf')
    }

    expect(validatePlain({ width: '0', height: '1' })).toBe(true)
    expect(validatePlain({ width: 1, height: 2000 })).toBe(true)

    expect(validatePlain({ width: -1 })).toBe(false)
    expect(plainAjv.errorsText(validatePlain.errors)).toBe('data/width must be >= 0')

    expect(validatePlain({ width: 0, height: 2001 })).toBe(false)
    expect(plainAjv.errorsText(validatePlain.errors)).toBe('data/height must be <= 2000')
  })
})
