import type { SwaggerTransform, SwaggerTransformObject } from '@fastify/swagger'
import type { FastifySchema, RouteOptions } from 'fastify'
import { finiteSwaggerTransform } from './finite'

const WILDCARD = '*'
const WILDCARD_NAME = 'wildcard'

interface ParamsSchema {
  properties?: Record<string, unknown>
  required?: readonly string[]
}

// The plugin builds the JSON and the YAML document separately, and an operationId must be unique
// in each one.
const usedIds = new WeakMap<object, Set<string>>()

/** `storage.object.list_v2` becomes `objectListV2`. */
function operationId(operation: string): string {
  return operation
    .replace(/^storage\./, '')
    .replace(/[._]+(\w)/g, (_match, letter: string) => letter.toUpperCase())
}

function uniqueOperationId(route: RouteOptions, document: object): string | undefined {
  const operation = route.config?.operation
  if (!operation) {
    return undefined
  }

  let used = usedIds.get(document)
  if (!used) {
    used = new Set()
    usedIds.set(document, used)
  }

  // Fastify gives the HEAD route that it adds for a GET the same operation.
  const base = operationId(operation) + (route.method === 'HEAD' ? 'Head' : '')
  let id = base
  for (let suffix = 2; used.has(id); suffix++) {
    id = `${base}${suffix}`
  }
  used.add(id)
  return id
}

// A parameter named `*` is not a legal name in a client. The route itself keeps it, so this copies
// what it changes.
function renameWildcard(schema: FastifySchema | undefined): FastifySchema | undefined {
  const params = schema?.params as ParamsSchema | undefined
  if (!params?.properties || !(WILDCARD in params.properties)) {
    return schema
  }

  const { [WILDCARD]: wildcard, ...properties } = params.properties
  return {
    ...schema,
    params: {
      ...params,
      properties: { ...properties, [WILDCARD_NAME]: wildcard },
      required: params.required?.map((name) => (name === WILDCARD ? WILDCARD_NAME : name)),
    },
  }
}

/** Prepares each route for the OpenAPI document. It never changes the route. */
export const documentTransform: SwaggerTransform = (options) => {
  const { schema, url } = finiteSwaggerTransform(options)
  const document = 'openapiObject' in options ? options.openapiObject : options.swaggerObject
  const id = uniqueOperationId(options.route, document)

  return {
    schema: { ...renameWildcard(schema), ...(id && { operationId: id }) },
    url: url.replace(/\/\*$/, `/:${WILDCARD_NAME}`),
  }
}

/** Names a component after the `$id` of its schema. The plugin's default is `def-<i>`. */
export function nameComponent(
  json: { $id?: unknown },
  _baseUri: unknown,
  _fragment: unknown,
  i: number
): string {
  return typeof json.$id === 'string' ? json.$id : `def-${i}`
}

/** Documents a path and its form with a slash at the end as one path, because both answer. */
export const mergeTrailingSlashPaths: SwaggerTransformObject = (document) => {
  if (!('openapiObject' in document)) {
    return document.swaggerObject
  }

  const { openapiObject } = document
  const paths: Record<string, object | undefined> = openapiObject.paths ?? {}
  for (const [url, operations] of Object.entries(paths)) {
    const shortUrl = url.slice(0, -1)
    if (url.endsWith('/') && paths[shortUrl]) {
      paths[shortUrl] = { ...operations, ...paths[shortUrl] }
      delete paths[url]
    }
  }
  return openapiObject
}
