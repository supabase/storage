import { Readable } from 'node:stream'
import { ERRORS } from '@internal/errors'
import { hasInvalidHeaderValueChars } from '@internal/http/header'
import { FastifyInstance, FastifyReply, FastifyRequest } from 'fastify'
import fastifyPlugin from 'fastify-plugin'

interface HeaderValidatorOptions {
  excludeUrls?: Set<string>
}

const noop = () => {}

function isResponse(value: unknown): value is Response {
  // Fastify accepts both native and Undici responses, which have different constructors.
  return Object.prototype.toString.call(value) === '[object Response]'
}

/**
 * Releases a stream payload before rejecting in onSend, since Fastify's onSend
 * error path skips sendStream/sendWebStream and leaves unconsumed streams open.
 */
function discardPayload(value: unknown): void {
  const payload = isResponse(value) ? value.body : value
  if (payload instanceof Readable) {
    // A stream may emit 'error' asynchronously when destroyed before its end.
    payload.on('error', noop)
    payload.destroy()
  } else if (payload instanceof ReadableStream) {
    // Cancelling a locked stream rejects.
    void payload.cancel().catch(noop)
  }
}

/**
 * Validates response headers before they're sent to prevent ERR_INVALID_CHAR crashes.
 *
 * Node.js throws ERR_INVALID_CHAR during writeHead() if headers contain control characters.
 * This hook validates headers in onSend (before writeHead) and throws InvalidHeaderChar error
 */
export const headerValidator = (options: HeaderValidatorOptions = {}) =>
  fastifyPlugin(
    async function headerValidatorPlugin(fastify: FastifyInstance) {
      const excludeUrls = options.excludeUrls?.size ? options.excludeUrls : undefined

      fastify.addHook('onSend', (request: FastifyRequest, reply: FastifyReply, payload, done) => {
        if (excludeUrls?.has(request.url)) {
          done(null, payload)
          return
        }

        const headers = reply.getHeaders()
        for (const key in headers) {
          if (!Object.prototype.hasOwnProperty.call(headers, key)) {
            continue
          }
          const value = headers[key]
          if (typeof value === 'string') {
            if (hasInvalidHeaderValueChars(value)) {
              discardPayload(payload)
              throw ERRORS.InvalidHeaderChar(key, value)
            }
          } else if (Array.isArray(value)) {
            for (let j = 0; j < value.length; j++) {
              const item = value[j]
              if (typeof item === 'string' && hasInvalidHeaderValueChars(item)) {
                discardPayload(payload)
                throw ERRORS.InvalidHeaderChar(key, item)
              }
            }
          }
        }

        done(null, payload)
      })
    },
    { name: 'header-validator' }
  )
