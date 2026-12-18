import { SUPPORTED_ICEBERG_ENDPOINTS } from '@storage/protocols/iceberg/catalog/tenant-catalog'
import fastify from 'fastify'
import namespace from './namespace'
import table from './table'

describe('iceberg advertised endpoints', () => {
  it('match the Iceberg REST routes registered by the router', async () => {
    // Auto-generated HEAD routes are not catalog endpoints, so only collect explicit ones.
    const app = fastify({ exposeHeadRoutes: false })
    app.setValidatorCompiler(() => () => true)
    app.setSerializerCompiler(() => (data) => JSON.stringify(data))
    const registered: string[] = []
    app.addHook('onRoute', (route) => {
      const methods = Array.isArray(route.method) ? route.method : [route.method]
      const path = route.url.replace(/:(\w+)/g, '{$1}')
      methods.forEach((method) => registered.push(`${method} ${path}`))
    })

    await app.register(namespace, { prefix: 'v1' })
    await app.register(table, { prefix: 'v1' })
    await app.ready()

    try {
      expect([...new Set(registered)].sort()).toEqual([...SUPPORTED_ICEBERG_ENDPOINTS].sort())
    } finally {
      await app.close()
    }
  })
})
