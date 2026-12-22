import Ajv, { type AnySchema, type ValidateFunction } from 'ajv'
import { FastifySchema, FastifySchemaCompiler } from 'fastify'

export function compileNoCoercionValidator(
  schema: AnySchema,
  refs: AnySchema[] = []
): FastifySchemaCompiler<FastifySchema> {
  const ajvNoCoercion = new Ajv({
    allErrors: false,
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
      // Keep only the final summary error so union schemas (anyOf/oneOf) cannot
      // amplify response or log size with per-branch errors.
      return { error: (validateBody.errors ?? []).slice(-1) }
    } finally {
      validateBody.errors = null
      for (const refValidator of refValidators) {
        refValidator.errors = null
      }
    }
  }
}
