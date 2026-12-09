import { FastifyReply } from 'fastify'
import { authHeadersSchema } from './schemas/auth'
import { sharedErrorResponseSchemas } from './schemas/error'

type BucketResponseType = { message: string; statusCode?: string; error?: string }
type SchemaObject = Record<string, unknown>

/**
 * Create generic response for all buckets
 * @param message {string} Main message
 * @param status {string=} StatusCode
 * @param error {string=} Error number (presented as a string)
 * @return {BucketResponseType} Object with all paramaters
 */
function createResponse(message: string, status?: string, error?: string): BucketResponseType {
  const response: BucketResponseType = {
    message,
  }

  if (status) {
    response.statusCode = status
  }

  if (error) {
    response.error = error
  }

  return response
}

function createDefaultSchema(
  successResponseSchema: SchemaObject,
  properties: SchemaObject
): SchemaObject {
  return {
    headers: authHeadersSchema,
    response: {
      200: { description: 'Successful response', ...successResponseSchema },
      ...sharedErrorResponseSchemas,
    },
    ...properties,
  }
}

const JSON_CONTENT_TYPE = 'application/json; charset=utf-8'

function serializeJson(payload: unknown): string {
  return JSON.stringify(payload)
}

/**
 * Avoids nested strings and metadata key loops. Payload must contain only public fields.
 */
function sendJson(response: FastifyReply, payload: unknown, statusCode = 200) {
  return response.status(statusCode).type(JSON_CONTENT_TYPE).serializer(serializeJson).send(payload)
}

export { createDefaultSchema, createResponse, sendJson }
