import { FastifyInstance } from 'fastify'
import fastifyPlugin from 'fastify-plugin'
import { getConfig } from '../../config'

interface ApiKeyPluginOptions {
  additionalApiKeys: string
}

const apiKeyPlugin = fastifyPlugin(
  async (fastify, { additionalApiKeys }: ApiKeyPluginOptions) => {
    const { adminApiKeys } = getConfig()
    const apiKeys = new Set([adminApiKeys, additionalApiKeys].join(',').split(',').filter(Boolean))
    fastify.addHook('onRequest', (request, reply, done) => {
      if (typeof request.headers.apikey !== 'string' || !apiKeys.has(request.headers.apikey)) {
        reply.status(401).send()
        return
      }

      done()
    })
  },
  { name: 'auth-admin-api-key' }
)

export function registerApiKeyAuth(fastify: FastifyInstance, additionalApiKeys = '') {
  fastify.addHook('onRoute', (routeOptions) => {
    routeOptions.schema = routeOptions.schema || {}
    routeOptions.schema.security = [{ apiKeyAuth: [] }]
  })
  fastify.register(apiKeyPlugin, { additionalApiKeys })
}
