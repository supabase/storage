import { ERRORS } from '@internal/errors'
import { Obj } from '@storage/schemas'
import { FastifyInstance, FastifyReply, FastifyRequest } from 'fastify'
import { FromSchema } from 'json-schema-to-ts'
import { getConfig } from '../../../config'
import { authHeadersSchema } from '../../schemas/auth'
import { sharedErrorResponseSchemas } from '../../schemas/error'
import { transformationOptionsSchema } from '../../schemas/transformations'
import { AuthenticatedRangeRequest } from '../../types'
import { ROUTE_OPERATIONS } from '../operations'

const { storageS3Bucket } = getConfig()

const getObjectParamsSchema = {
  type: 'object',
  properties: {
    bucketName: { type: 'string', examples: ['avatars'] },
    '*': { type: 'string', examples: ['folder/cat.png'] },
  },
  required: ['bucketName', '*'],
} as const

const getObjectInfoQuerySchema = {
  ...transformationOptionsSchema,
  properties: {
    ...transformationOptionsSchema.properties,
    versionId: { type: 'string', examples: ['eaa8bdb5-2e00-4767-b5a9-d2502efe2196'] },
  },
} as const

const headObjectQuerySchema = {
  ...getObjectInfoQuerySchema,
  properties: {
    ...getObjectInfoQuerySchema.properties,
    download: { type: 'string', examples: ['filename.jpg', null] },
  },
} as const

interface getObjectRequestInterface extends AuthenticatedRangeRequest {
  Params: FromSchema<typeof getObjectParamsSchema>
  Querystring: FromSchema<typeof getObjectInfoQuerySchema>
}

interface headObjectRequestInterface extends AuthenticatedRangeRequest {
  Params: FromSchema<typeof getObjectParamsSchema>
  Querystring: FromSchema<typeof headObjectQuerySchema>
}

type GetObjectInfoRequest =
  | FastifyRequest<getObjectRequestInterface>
  | FastifyRequest<headObjectRequestInterface>

async function requestHandler(
  request: GetObjectInfoRequest,
  response: FastifyReply,
  publicRoute: boolean,
  method: 'head' | 'info',
  download?: string
) {
  const { bucketName } = request.params
  const objectName = request.params['*']
  const { versionId } = request.query

  const s3Key = request.storage.location.getKeyLocation({
    tenantId: request.tenantId,
    bucketId: bucketName,
    objectName,
  })

  const bucket = await request.storage.asSuperUser().findBucket(bucketName, 'id,public', {
    dontErrorOnEmpty: true,
  })

  // Not Authenticated flow
  if (!request.isAuthenticated) {
    if (!bucket?.public) {
      throw ERRORS.NoSuchBucket(bucketName)
    }
  }

  // Authenticated flow
  if (!bucket) {
    throw ERRORS.NoSuchBucket(bucketName)
  }

  const hasVersioningColumns = await request.storage.db.hasMigration('object-versioning-core')
  const columns = hasVersioningColumns
    ? 'id,name,version,bucket_id,metadata,user_metadata,updated_at,created_at,archived_at,is_delete_marker,is_versioned'
    : 'id,name,version,bucket_id,metadata,user_metadata,updated_at,created_at'

  let obj: Obj

  if (bucket.public || publicRoute) {
    obj = await request.storage
      .asSuperUser()
      .from(bucketName)
      .findObject(objectName, columns, undefined, versionId)
  } else {
    obj = await request.storage
      .from(bucketName)
      .findObject(objectName, columns, undefined, versionId)
  }

  return request.storage.renderer(method).render(request, response, {
    bucket: storageS3Bucket,
    key: s3Key,
    version: obj.version,
    object: obj,
    xRobotsTag: obj.metadata?.['xRobotsTag'] as string | undefined,
    download,
  })
}

export async function publicRoutes(fastify: FastifyInstance) {
  fastify.head<headObjectRequestInterface>(
    '/public/:bucketName/*',
    {
      schema: {
        params: getObjectParamsSchema,
        querystring: headObjectQuerySchema,
        summary: 'Get object info',
        description: 'returns object info',
        tags: ['object'],
        response: sharedErrorResponseSchemas,
      },
      config: {
        operation: ROUTE_OPERATIONS.INFO_PUBLIC_OBJECT,
      },
    },
    async (request, response) => {
      return requestHandler(request, response, true, 'head', request.query.download)
    }
  )

  fastify.get<getObjectRequestInterface>(
    '/info/public/:bucketName/*',
    {
      exposeHeadRoute: false,
      schema: {
        params: getObjectParamsSchema,
        querystring: getObjectInfoQuerySchema,
        summary: 'Get object info',
        description: 'returns object info',
        tags: ['object'],
        response: sharedErrorResponseSchemas,
      },
      config: {
        operation: ROUTE_OPERATIONS.INFO_PUBLIC_OBJECT,
      },
    },
    async (request, response) => {
      return requestHandler(request, response, true, 'info')
    }
  )
}

export async function authenticatedRoutes(fastify: FastifyInstance) {
  const summary = 'Retrieve object info'
  fastify.head<headObjectRequestInterface>(
    '/authenticated/:bucketName/*',
    {
      schema: {
        params: getObjectParamsSchema,
        querystring: headObjectQuerySchema,
        headers: authHeadersSchema,
        summary,
        response: sharedErrorResponseSchemas,
        tags: ['object'],
      },
      config: {
        operation: ROUTE_OPERATIONS.HEAD_AUTH_OBJECT_INFO,
      },
    },
    async (request, response) => {
      return requestHandler(request, response, false, 'head', request.query.download)
    }
  )

  fastify.get<getObjectRequestInterface>(
    '/info/authenticated/:bucketName/*',
    {
      schema: {
        params: getObjectParamsSchema,
        querystring: getObjectInfoQuerySchema,
        headers: authHeadersSchema,
        summary,
        response: sharedErrorResponseSchemas,
        tags: ['object'],
      },
      config: {
        operation: ROUTE_OPERATIONS.GET_AUTH_OBJECT_INFO,
      },
    },
    async (request, response) => {
      return requestHandler(request, response, false, 'info')
    }
  )

  fastify.get<getObjectRequestInterface>(
    '/info/:bucketName/*',
    {
      schema: {
        params: getObjectParamsSchema,
        querystring: getObjectInfoQuerySchema,
        summary,
        description: 'Object Info',
        tags: ['object'],
        response: sharedErrorResponseSchemas,
      },
      config: {
        operation: ROUTE_OPERATIONS.GET_AUTH_OBJECT_INFO,
        allowInvalidJwt: true,
      },
    },
    async (request, response) => {
      return requestHandler(request, response, false, 'info')
    }
  )

  fastify.head<headObjectRequestInterface>(
    '/:bucketName/*',
    {
      schema: {
        params: getObjectParamsSchema,
        querystring: headObjectQuerySchema,
        summary,
        description: 'Head object info',
        tags: ['object'],
        response: sharedErrorResponseSchemas,
      },
      config: {
        operation: ROUTE_OPERATIONS.HEAD_AUTH_OBJECT_INFO,
        allowInvalidJwt: true,
      },
    },
    async (request, response) => {
      return requestHandler(request, response, false, 'head', request.query.download)
    }
  )
}
