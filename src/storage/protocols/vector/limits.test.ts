import {
  exceedsQueryFilterDepth,
  MAX_QUERY_FILTER_DEPTH,
  validateQueryFilterDepth,
  validateVectorKey,
} from './limits'

function nestLogicalFilter(
  depth: number,
  leaf: unknown,
  op: '$and' | '$or' | 'mixed' = '$and'
): unknown {
  let current = leaf
  for (let i = 0; i < depth; i++) {
    const key = op === 'mixed' ? (i % 2 === 0 ? '$and' : '$or') : op
    current = { [key]: [current] }
  }
  return current
}

describe('validateVectorKey', () => {
  test('accepts 1,024 Unicode characters even when UTF-16 uses more code units', () => {
    expect(() => validateVectorKey('😀'.repeat(1024), 'key')).not.toThrow()
  })

  test('rejects a key with more than 1,024 Unicode characters', () => {
    expect(() => validateVectorKey('😀'.repeat(1025), 'key')).toThrow(
      'key must be between 1 and 1024 characters'
    )
  })

  test('accepts 1,024 ASCII characters', () => {
    expect(() => validateVectorKey('a'.repeat(1024), 'key')).not.toThrow()
  })

  test('rejects an empty key', () => {
    expect(() => validateVectorKey('', 'key')).toThrow('key must be between 1 and 1024 characters')
  })

  test('rejects 1,025 ASCII characters', () => {
    expect(() => validateVectorKey('a'.repeat(1025), 'key')).toThrow(
      'key must be between 1 and 1024 characters'
    )
  })

  test('rejects 1,025 Unicode characters that fit in 2,048 UTF-16 code units', () => {
    expect(() => validateVectorKey('aa' + '😀'.repeat(1023), 'key')).toThrow(
      'key must be between 1 and 1024 characters'
    )
  })
})

describe('query filter depth validation', () => {
  test.each([undefined, null, 'text', 42, true, [], {}, { category: 'docs' }])(
    'accepts non-nested or non-object value %j',
    (filter) => {
      expect(exceedsQueryFilterDepth(filter)).toBe(false)
      expect(() => validateQueryFilterDepth(filter)).not.toThrow()
    }
  )

  test('accepts filters at the maximum logical nesting depth', () => {
    const atLimit = nestLogicalFilter(MAX_QUERY_FILTER_DEPTH, { category: 'docs' }, 'mixed')
    const siblingBranchesAtLimit = {
      $and: [
        nestLogicalFilter(MAX_QUERY_FILTER_DEPTH - 1, { category: 'docs' }),
        nestLogicalFilter(MAX_QUERY_FILTER_DEPTH - 1, { score: { $gte: 1 } }, '$or'),
      ],
    }

    expect(exceedsQueryFilterDepth(atLimit)).toBe(false)
    expect(exceedsQueryFilterDepth(siblingBranchesAtLimit)).toBe(false)
    expect(() => validateQueryFilterDepth(atLimit)).not.toThrow()
    expect(() => validateQueryFilterDepth(siblingBranchesAtLimit)).not.toThrow()
  })

  test('rejects filters exceeding the maximum logical nesting depth', () => {
    const overLimit = nestLogicalFilter(MAX_QUERY_FILTER_DEPTH + 1, { category: 'docs' }, 'mixed')
    const deepSibling = {
      $and: [{ category: 'docs' }, nestLogicalFilter(MAX_QUERY_FILTER_DEPTH, { score: 1 })],
    }
    const emptyLogicalOverLimit = nestLogicalFilter(MAX_QUERY_FILTER_DEPTH, { $and: [] })
    const bothLogicalKeys = {
      $and: [{ category: 'docs' }],
      $or: [nestLogicalFilter(MAX_QUERY_FILTER_DEPTH, { score: 1 })],
    }

    for (const filter of [overLimit, deepSibling, emptyLogicalOverLimit, bothLogicalKeys]) {
      expect(exceedsQueryFilterDepth(filter)).toBe(true)
      expect(() => validateQueryFilterDepth(filter)).toThrow(
        `filter exceeds maximum nesting depth of ${MAX_QUERY_FILTER_DEPTH}`
      )
    }
  })

  test('checks very deep, cyclic, and wide filters without overflowing the stack', () => {
    const veryDeep = nestLogicalFilter(10_000, { category: 'docs' })
    expect(exceedsQueryFilterDepth(veryDeep)).toBe(true)

    const cyclic: Record<string, unknown> = {}
    cyclic.$and = [cyclic]
    expect(exceedsQueryFilterDepth(cyclic)).toBe(true)

    const inheritedOverLimit = Object.create(
      nestLogicalFilter(MAX_QUERY_FILTER_DEPTH + 1, { category: 'docs' }) as object
    )
    expect(exceedsQueryFilterDepth(inheritedOverLimit)).toBe(true)

    const wide = { $and: Array.from({ length: 10_000 }, (_, i) => ({ [`k${i}`]: i })) }
    expect(exceedsQueryFilterDepth(wide)).toBe(false)
  })
})
