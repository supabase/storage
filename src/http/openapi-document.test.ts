import fastifySwagger from '@fastify/swagger'
import fastify, { type FastifyInstance } from 'fastify'
import { describe, expect, it } from 'vitest'
import { documentTransform, mergeTrailingSlashPaths, nameComponent } from './openapi-document'

interface Operation {
  operationId?: string
  parameters?: unknown[]
}

interface OpenApiDocument {
  paths: Record<string, Record<string, Operation> | undefined>
  components?: { schemas?: Record<string, unknown> }
}

const reply = async () => ({})

async function buildApp(register: (app: FastifyInstance) => void): Promise<FastifyInstance> {
  const app = fastify()
  await app.register(fastifySwagger, {
    openapi: {},
    exposeHeadRoutes: true,
    transform: documentTransform,
    transformObject: mergeTrailingSlashPaths,
    refResolver: { buildLocalReference: nameComponent },
  })
  register(app)
  await app.ready()
  return app
}

async function documentOf(register: (app: FastifyInstance) => void): Promise<OpenApiDocument> {
  const app = await buildApp(register)
  const document = app.swagger() as unknown as OpenApiDocument
  await app.close()
  return document
}

describe('documentTransform', () => {
  it('names an operation after its route operation', async () => {
    const doc = await documentOf((app) => {
      app.post(
        '/object/list-v2/:bucketName',
        { config: { operation: 'storage.object.list_v2' } },
        reply
      )
    })

    expect(doc.paths['/object/list-v2/{bucketName}']?.post?.operationId).toBe('objectListV2')
  })

  it('leaves a route without an operation unnamed', async () => {
    const doc = await documentOf((app) => {
      app.post('/s3', reply)
    })

    expect(doc.paths['/s3']?.post).toBeDefined()
    expect(doc.paths['/s3']?.post).not.toHaveProperty('operationId')
  })

  it('gives the HEAD route of a GET its own name', async () => {
    const doc = await documentOf((app) => {
      app.get('/bucket/:bucketId', { config: { operation: 'storage.bucket.get' } }, reply)
    })

    const path = doc.paths['/bucket/{bucketId}']
    expect(path?.get?.operationId).toBe('bucketGet')
    expect(path?.head?.operationId).toBe('bucketGetHead')
  })

  it('keeps the names unique', async () => {
    const config = { operation: 'storage.bucket.create' }
    const doc = await documentOf((app) => {
      app.post('/a', { config }, reply)
      app.post('/b', { config }, reply)
    })

    expect(doc.paths['/a']?.post?.operationId).toBe('bucketCreate')
    expect(doc.paths['/b']?.post?.operationId).toBe('bucketCreate2')
  })

  it('gives the JSON and the YAML document the same names', async () => {
    const app = await buildApp((instance) => {
      instance.post('/bucket', { config: { operation: 'storage.bucket.create' } }, reply)
    })

    app.swagger()
    const yaml = app.swagger({ yaml: true })
    await app.close()

    expect(yaml).toContain('operationId: bucketCreate\n')
  })

  it('renames the wildcard, with or without a params schema', async () => {
    const params = {
      type: 'object',
      properties: { bucketName: { type: 'string' }, '*': { type: 'string' } },
      required: ['bucketName', '*'],
    }
    const doc = await documentOf((app) => {
      app.delete('/object/:bucketName/*', { schema: { params } }, reply)
      app.delete('/raw/*', reply)
    })

    expect(Object.keys(doc.paths).sort()).toEqual([
      '/object/{bucketName}/{wildcard}',
      '/raw/{wildcard}',
    ])
    const parameters = doc.paths['/object/{bucketName}/{wildcard}']?.delete?.parameters
    expect(parameters).toMatchObject([
      { name: 'bucketName', in: 'path', required: true },
      { name: 'wildcard', in: 'path', required: true },
    ])
  })

  it('leaves the request validation unchanged', async () => {
    const params = {
      type: 'object',
      properties: { '*': { type: 'string', pattern: '^a/' } },
      required: ['*'],
    }
    const app = await buildApp((instance) => {
      instance.delete<{ Params: { '*': string } }>(
        '/object/*',
        { schema: { params } },
        async (request) => ({ key: request.params['*'] })
      )
    })
    app.swagger()

    const accepted = await app.inject({ method: 'DELETE', url: '/object/a/b' })
    const refused = await app.inject({ method: 'DELETE', url: '/object/b' })
    await app.close()

    expect(accepted.json()).toEqual({ key: 'a/b' })
    expect(refused.statusCode).toBe(400)
  })

  it('removes the finite keyword', async () => {
    const querystring = { type: 'object', properties: { limit: { type: 'integer', finite: true } } }
    const app = fastify({ ajv: { customOptions: { strict: false } } })
    await app.register(fastifySwagger, { openapi: {}, transform: documentTransform })
    app.get('/bucket', { schema: { querystring } }, reply)
    await app.ready()
    const doc = app.swagger() as unknown as OpenApiDocument
    await app.close()

    expect(doc.paths['/bucket']?.get?.parameters).toMatchObject([{ name: 'limit', in: 'query' }])
    expect(JSON.stringify(doc)).not.toContain('finite')
  })
})

describe('mergeTrailingSlashPaths', () => {
  it('merges a path and its form with a slash at the end', async () => {
    const doc = await documentOf((app) => {
      app.get('/bucket/', reply)
      app.post('/bucket', reply)
      app.get('/cdn/', reply)
      app.get('/', reply)
    })

    expect(Object.keys(doc.paths).sort()).toEqual(['/', '/bucket', '/cdn/'])
    expect(Object.keys(doc.paths['/bucket'] ?? {}).sort()).toEqual(['get', 'head', 'post'])
  })

  it('keeps the operation without the slash when both have the method', async () => {
    const doc = await documentOf((app) => {
      app.post('/bucket', { config: { operation: 'storage.bucket.create' } }, reply)
      app.post('/bucket/', { config: { operation: 'storage.bucket.create' } }, reply)
    })

    expect(doc.paths['/bucket']?.post?.operationId).toBe('bucketCreate')
  })
})

describe('nameComponent', () => {
  it('names a component after its $id', async () => {
    const doc = await documentOf((app) => {
      app.addSchema({ $id: 'bucketSchema', type: 'object', properties: { id: { type: 'string' } } })
      app.get('/bucket', { schema: { response: { 200: { $ref: 'bucketSchema#' } } } }, reply)
    })

    expect(Object.keys(doc.components?.schemas ?? {})).toEqual(['bucketSchema'])
    expect(doc.paths['/bucket']?.get).toMatchObject({
      responses: {
        200: {
          content: {
            'application/json': { schema: { $ref: '#/components/schemas/bucketSchema' } },
          },
        },
      },
    })
  })

  it('numbers a component without an $id', () => {
    expect(nameComponent({}, {}, '', 3)).toBe('def-3')
  })
})
