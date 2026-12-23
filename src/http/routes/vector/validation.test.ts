import { ErrorCode } from '@internal/errors'
import { MAX_QUERY_FILTER_DEPTH } from '@storage/protocols/vector/limits'
import Ajv, { type ValidateFunction } from 'ajv'
import fastify from 'fastify'
import { onTestFinished, vi } from 'vitest'
import { setErrorHandler } from '../../error-handler'
import { errorSchema } from '../../schemas/error'
import putVectors from './put-vectors'
import queryVectors from './query-vectors'
import { compileNoCoercionValidator } from './validation'

describe('compileNoCoercionValidator', () => {
  it('validates referenced schemas without coercing scalar types and stops on the first error', () => {
    const primitiveSchema = {
      $id: 'testVectorPrimitive',
      oneOf: [{ type: 'string' }, { type: 'boolean' }, { type: 'number' }],
    } as const
    const bodySchema = {
      type: 'object',
      properties: {
        flag: { type: 'boolean' },
        metadataValue: { $ref: 'testVectorPrimitive#' },
        score: { type: 'number' },
      },
      required: ['flag', 'metadataValue', 'score'],
      additionalProperties: false,
    } as const

    const validate = compileNoCoercionValidator(bodySchema, [primitiveSchema])({
      schema: bodySchema,
    } as never)
    const validBody = {
      flag: true,
      metadataValue: 0.75,
      score: 0.75,
    }
    const multipleInvalidBody = {
      flag: 'true',
      metadataValue: '0.75',
      score: '0.75',
    }
    const invalidNumberBody = {
      flag: true,
      metadataValue: '0.75',
      score: '0.75',
    }

    expect(validate(validBody)).toEqual({ value: validBody })
    expect(validate(multipleInvalidBody)).toEqual({
      error: [
        expect.objectContaining({
          instancePath: '/flag',
          keyword: 'type',
        }),
      ],
    })
    expect(validate(invalidNumberBody)).toEqual({
      error: [
        expect.objectContaining({
          instancePath: '/score',
          keyword: 'type',
        }),
      ],
    })
  })

  it('fails fast on large invalid arrays without accumulating per-item errors', () => {
    const schema = {
      type: 'object',
      properties: {
        values: { type: 'array', items: { type: 'number' } },
      },
      required: ['values'],
      additionalProperties: false,
    } as const
    const validate = compileNoCoercionValidator(schema)({ schema } as never)

    const result = validate({ values: Array(5_000).fill('') })
    expect(result).toEqual({
      error: [
        expect.objectContaining({
          instancePath: '/values/0',
          keyword: 'type',
        }),
      ],
    })
  })

  it.each([
    ['$gt', { $gt: JSON.parse('1e999') }, '/$gt'],
    ['$lt', { $lt: JSON.parse('1e999') }, '/$lt'],
    ['float32 item', { float32: [JSON.parse('1e999')] }, '/float32/0'],
  ])('rejects JSON numeric overflow for %s', (_name, body, instancePath) => {
    const schema = {
      type: 'object',
      properties: {
        $gt: { type: 'number' },
        $lt: { type: 'number' },
        float32: { type: 'array', items: { type: 'number' } },
      },
      additionalProperties: false,
    } as const
    const validate = compileNoCoercionValidator(schema)({ schema } as never)

    expect(validate(body)).toEqual({
      error: [expect.objectContaining({ instancePath, keyword: 'type' })],
    })
  })

  it('clears errors on root and referenced validators after both failed and successful runs', () => {
    const logicalSchema = {
      $id: 'testLogical',
      type: 'object',
      properties: {
        $and: { type: 'array', minItems: 1, items: { $ref: 'testFilter#' } },
      },
      required: ['$and'],
      additionalProperties: false,
    } as const
    const filterSchema = {
      $id: 'testFilter',
      anyOf: [
        { $ref: 'testLogical#' },
        {
          type: 'object',
          propertyNames: { not: { pattern: '^\\$' } },
          additionalProperties: { type: 'string' },
        },
      ],
    } as const
    const bodySchema = {
      type: 'object',
      properties: {
        filter: { $ref: 'testFilter#' },
      },
      additionalProperties: false,
    } as const

    const trackedRoot: ValidateFunction[] = []
    const trackedRefs = new Map<string, ValidateFunction>()
    const origCompile = Ajv.prototype.compile
    const origGetSchema = Ajv.prototype.getSchema
    vi.spyOn(Ajv.prototype, 'compile').mockImplementation(function (this: Ajv, ...args) {
      const fn = origCompile.apply(this, args)
      trackedRoot.push(fn)
      return fn
    })
    vi.spyOn(Ajv.prototype, 'getSchema').mockImplementation(function (this: Ajv, keyRef: string) {
      const fn = origGetSchema.call(this, keyRef)
      if (fn && (keyRef === 'testLogical' || keyRef === 'testFilter')) {
        trackedRefs.set(keyRef, fn)
      }
      return fn
    })

    const validate = compileNoCoercionValidator(bodySchema, [logicalSchema, filterSchema])({
      schema: bodySchema,
    } as never)

    expect(trackedRoot).toHaveLength(1)
    expect(trackedRefs.size).toBe(2)

    const failed = validate({ filter: { $and: [1] } })
    expect(failed).toEqual({
      error: [
        expect.objectContaining({
          instancePath: '/filter/$and/0',
          keyword: 'anyOf',
          params: {},
        }),
      ],
    })
    expect(trackedRoot[0].errors).toBeNull()
    for (const refValidator of trackedRefs.values()) {
      expect(refValidator.errors).toBeNull()
    }

    // Valid leaf filter fails the first anyOf branch (testLogical#) before succeeding.
    expect(validate({ filter: { category: 'docs' } })).toEqual({
      value: { filter: { category: 'docs' } },
    })
    expect(trackedRoot[0].errors).toBeNull()
    for (const refValidator of trackedRefs.values()) {
      expect(refValidator.errors).toBeNull()
    }
  })

  it('fails fast with bounded error bodies on PutVectors and QueryVectors', async () => {
    const app = fastify()
    app.addSchema(errorSchema)
    setErrorHandler(app, { respectStatusCode: true })
    await app.register(putVectors)
    await app.register(queryVectors)
    await app.ready()
    onTestFinished(() => app.close())

    const putRes = await app.inject({
      method: 'POST',
      url: '/PutVectors',
      payload: {
        vectorBucketName: 'bucket',
        indexName: 'index',
        vectors: [{ key: 'k', data: { float32: Array(10_000).fill('') } }],
      },
    })
    expect(putRes.statusCode).toBe(400)
    expect(putRes.json()).toMatchObject({
      statusCode: '400',
      code: ErrorCode.InvalidRequest,
      message: 'body/vectors/0/data/float32/0 must be number',
    })

    const queryRes = await app.inject({
      method: 'POST',
      url: '/QueryVectors',
      payload: {
        vectorBucketName: 'bucket',
        indexName: 'index',
        queryVector: { float32: [1] },
        topK: 1,
        filter: { $and: Array(10_000).fill(1) },
      },
    })
    expect(queryRes.statusCode).toBe(400)
    expect(queryRes.json()).toMatchObject({
      statusCode: '400',
      code: ErrorCode.InvalidRequest,
    })
    expect(queryRes.body.length).toBeLessThan(1_024)
  })

  it('bounds QueryVectors filter nesting depth before Ajv runs', async () => {
    const queryVectorsMock = vi.fn().mockResolvedValue({ vectors: [] })
    const app = fastify()
    app.addSchema(errorSchema)
    setErrorHandler(app, { respectStatusCode: true })
    app.addHook('onRequest', (request, _reply, done) => {
      request.s3Vector = { queryVectors: queryVectorsMock } as never
      done()
    })
    await app.register(queryVectors)
    await app.ready()
    onTestFinished(() => app.close())

    const nestFilter = (depth: number, leaf: unknown) => {
      let current = leaf
      for (let i = 0; i < depth; i++) {
        current = i % 2 === 0 ? { $and: [current] } : { $or: [current] }
      }
      return current
    }

    const basePayload = {
      vectorBucketName: 'bucket',
      indexName: 'index',
      queryVector: { float32: [1] },
      topK: 1,
    }

    const atLimit = await app.inject({
      method: 'POST',
      url: '/QueryVectors',
      payload: {
        ...basePayload,
        filter: nestFilter(MAX_QUERY_FILTER_DEPTH, { category: 'docs' }),
      },
    })
    expect(atLimit.statusCode).toBe(200)
    expect(queryVectorsMock).toHaveBeenCalledTimes(1)

    queryVectorsMock.mockClear()

    const invalidAtLimit = await app.inject({
      method: 'POST',
      url: '/QueryVectors',
      payload: {
        ...basePayload,
        filter: nestFilter(MAX_QUERY_FILTER_DEPTH, 1),
      },
    })
    expect(invalidAtLimit.statusCode).toBe(400)
    expect(invalidAtLimit.json()).toMatchObject({
      statusCode: '400',
      code: ErrorCode.InvalidRequest,
      message: `body/filter${'/$or/0/$and/0'.repeat(MAX_QUERY_FILTER_DEPTH / 2)} must match a schema in anyOf`,
    })
    expect(invalidAtLimit.body.length).toBeLessThan(1_024)

    for (const filter of [
      nestFilter(MAX_QUERY_FILTER_DEPTH + 1, { category: 'docs' }),
      nestFilter(2_000, { category: 'docs' }),
      nestFilter(2_000, 1),
    ]) {
      const res = await app.inject({
        method: 'POST',
        url: '/QueryVectors',
        payload: {
          ...basePayload,
          filter,
        },
      })
      expect(res.statusCode).toBe(400)
      expect(res.json()).toMatchObject({
        statusCode: '400',
        code: ErrorCode.InvalidRequest,
        message: `body/filter must not exceed maximum nesting depth of ${MAX_QUERY_FILTER_DEPTH}`,
      })
      expect(res.body.length).toBeLessThan(1_024)
    }

    expect(queryVectorsMock).not.toHaveBeenCalled()
  })

  it('reports the most specific error and bounds caller-supplied keys in paths and params', async () => {
    let lastValidationErrors: unknown[] | undefined
    const app = fastify()
    app.addSchema(errorSchema)
    setErrorHandler(app, { respectStatusCode: true })
    app.addHook('onResponse', (request, _reply, done) => {
      lastValidationErrors = (request.executionError as { validation?: unknown[] } | undefined)
        ?.validation
      done()
    })
    await app.register(putVectors)
    await app.register(queryVectors)
    await app.ready()
    onTestFinished(() => app.close())

    const baseQuery = {
      vectorBucketName: 'bucket',
      indexName: 'index',
      queryVector: { float32: [1] },
      topK: 1,
    }

    const filterCases: Array<[unknown, string]> = [
      [{ price: { $gt: '5' } }, 'body/filter/price/$gt must be number'],
      [{ $and: [{ a: 1 }, { b: { $lt: 'x' } }] }, 'body/filter/$and/1/b/$lt must be number'],
      [{ $and: [] }, 'body/filter/$and must NOT have fewer than 1 items'],
      [{ price: { $foo: 5 } }, 'body/filter/price must NOT have additional properties'],
      [{ price: null }, 'body/filter/price must match a schema in anyOf'],
      [{ tag: { $in: ['ok', null] } }, 'body/filter/tag/$in/1 must match a schema in anyOf'],
    ]

    for (const [filter, expectedMessage] of filterCases) {
      const res = await app.inject({
        method: 'POST',
        url: '/QueryVectors',
        payload: { ...baseQuery, filter },
      })
      expect(res.statusCode).toBe(400)
      expect(res.json()).toMatchObject({
        statusCode: '400',
        code: ErrorCode.InvalidRequest,
        message: expectedMessage,
      })
    }

    const nullMetaRes = await app.inject({
      method: 'POST',
      url: '/PutVectors',
      payload: {
        vectorBucketName: 'bucket',
        indexName: 'index',
        vectors: [{ key: 'k', data: { float32: [1] }, metadata: { category: null } }],
      },
    })
    expect(nullMetaRes.statusCode).toBe(400)
    expect(nullMetaRes.json()).toMatchObject({
      statusCode: '400',
      code: ErrorCode.InvalidRequest,
      message: 'body/vectors/0/metadata/category must match a schema in anyOf',
    })

    const hugeKey = 'k'.repeat(100_000)
    const hugeKeyPutRes = await app.inject({
      method: 'POST',
      url: '/PutVectors',
      payload: {
        vectorBucketName: 'bucket',
        indexName: 'index',
        vectors: [{ key: 'k', data: { float32: [1] }, metadata: { [hugeKey]: null } }],
      },
    })
    expect(hugeKeyPutRes.statusCode).toBe(400)
    expect(hugeKeyPutRes.json()).toMatchObject({
      statusCode: '400',
      code: ErrorCode.InvalidRequest,
    })
    expect(hugeKeyPutRes.body.length).toBeLessThan(1_024)

    const hugeKeyQueryRes = await app.inject({
      method: 'POST',
      url: '/QueryVectors',
      payload: {
        ...baseQuery,
        filter: { price: { [`$${hugeKey}`]: 1 } },
      },
    })
    expect(hugeKeyQueryRes.statusCode).toBe(400)
    expect(hugeKeyQueryRes.json()).toMatchObject({
      statusCode: '400',
      code: ErrorCode.InvalidRequest,
      message: 'body/filter/price must NOT have additional properties',
    })
    expect(hugeKeyQueryRes.body.length).toBeLessThan(1_024)
    expect(lastValidationErrors).toEqual([
      expect.objectContaining({
        instancePath: '/filter/price',
        keyword: 'additionalProperties',
        params: {},
      }),
    ])

    // Emoji crossing the 256-code-unit truncation boundary must stay well-formed UTF-16.
    const splitEmojiPutRes = await app.inject({
      method: 'POST',
      url: '/PutVectors',
      payload: {
        vectorBucketName: 'bucket',
        indexName: 'index',
        vectors: [
          { key: 'k', data: { float32: [1] }, metadata: { [`${'a'.repeat(235)}😀`]: null } },
        ],
      },
    })
    expect(splitEmojiPutRes.statusCode).toBe(400)
    expect((splitEmojiPutRes.json() as { message: string }).message.isWellFormed()).toBe(true)

    const splitEmojiQueryRes = await app.inject({
      method: 'POST',
      url: '/QueryVectors',
      payload: {
        ...baseQuery,
        filter: { [`${'a'.repeat(247)}😀`]: null },
      },
    })
    expect(splitEmojiQueryRes.statusCode).toBe(400)
    expect((splitEmojiQueryRes.json() as { message: string }).message.isWellFormed()).toBe(true)
  })
})
