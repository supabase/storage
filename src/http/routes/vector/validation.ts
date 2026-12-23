import Ajv, { type AnySchema, type ErrorObject, type ValidateFunction } from 'ajv'
import { FastifySchema, FastifySchemaCompiler } from 'fastify'

const MAX_ERROR_PATH_LENGTH = 256

function errorPathDepth(instancePath: string): number {
  let depth = 0
  for (let i = 0; i < instancePath.length; i++) {
    if (instancePath.charCodeAt(i) === 47) depth++
  }
  return depth
}

function errorSpecificityRank(keyword: string): number {
  if (keyword === 'type') return 0
  if (keyword === 'anyOf' || keyword === 'oneOf') return 1
  return 2
}

// Union schemas (anyOf/oneOf) report one error per branch. Return only the deepest
// one (preferring structural errors over union summaries, and union summaries over
// individual type branches on ties), while bounding caller-supplied paths and params.
function pickMostSpecificError(errors: ErrorObject[]): ErrorObject[] {
  if (errors.length === 0) return []

  let best = errors[0]
  let bestDepth = errorPathDepth(best.instancePath)
  let bestRank = errorSpecificityRank(best.keyword)

  for (let i = 1; i < errors.length; i++) {
    const error = errors[i]
    const depth =
      error.instancePath === best.instancePath ? bestDepth : errorPathDepth(error.instancePath)
    const rank = errorSpecificityRank(error.keyword)

    if (depth > bestDepth || (depth === bestDepth && rank >= bestRank)) {
      best = error
      bestDepth = depth
      bestRank = rank
    }
  }

  const sanitized: ErrorObject = {
    ...best,
    instancePath: best.instancePath.slice(0, MAX_ERROR_PATH_LENGTH).toWellFormed(),
    params: {},
  }
  delete sanitized.propertyName
  return [sanitized]
}

export function compileNoCoercionValidator(
  schema: AnySchema,
  refs: AnySchema[] = []
): FastifySchemaCompiler<FastifySchema> {
  const ajvNoCoercion = new Ajv({
    allErrors: false,
    allowUnionTypes: true,
    coerceTypes: false,
    removeAdditional: false,
    strictNumbers: true,
    useDefaults: true,
  })

  for (const ref of refs) {
    ajvNoCoercion.addSchema(ref)
  }

  const validateBody = ajvNoCoercion.compile(schema)
  const refValidators: ValidateFunction[] = []
  for (const ref of refs) {
    if (typeof ref === 'object' && ref !== null && '$id' in ref && typeof ref.$id === 'string') {
      const refValidator = ajvNoCoercion.getSchema(ref.$id)
      if (refValidator && refValidator !== validateBody) {
        refValidators.push(refValidator)
      }
    }
  }

  return () => (data: unknown) => {
    try {
      if (validateBody(data)) return { value: data }
      return { error: pickMostSpecificError(validateBody.errors ?? []) }
    } finally {
      validateBody.errors = null
      for (const refValidator of refValidators) {
        refValidator.errors = null
      }
    }
  }
}
