import Fastify from 'fastify'
import { vi } from 'vitest'
import { registerApiKeyAuth } from './apikey'

const config = vi.hoisted(() => ({ adminApiKeys: '' }))

vi.mock('../../config', () => ({ getConfig: () => config }))

function buildApp(adminApiKeys: string, additionalApiKeys?: string) {
  config.adminApiKeys = adminApiKeys
  const app = Fastify()
  const handler = vi.fn(async () => ({ authenticated: true }))

  registerApiKeyAuth(app, additionalApiKeys)
  app.get('/protected', handler)

  return { app, handler }
}

describe('admin API key authentication', () => {
  it.each(['', ',', ',,', 'key-a,', ',key-a', 'key-a,,key-b', 'key-a'])(
    'rejects unauthorized requests with configured keys %j',
    async (adminApiKeys) => {
      const { app, handler } = buildApp(adminApiKeys)

      try {
        for (const headers of [undefined, { apikey: '' }, { apikey: 'wrong-key' }]) {
          const response = await app.inject({ url: '/protected', headers })

          expect(response.statusCode).toBe(401)
          expect(handler).not.toHaveBeenCalled()
        }
      } finally {
        await app.close()
      }
    }
  )

  it.each([
    { adminApiKeys: 'key-a', acceptedKeys: ['key-a'] },
    { adminApiKeys: 'key-a,key-b', acceptedKeys: ['key-a', 'key-b'] },
    { adminApiKeys: ',key-a,,key-b,', acceptedKeys: ['key-a', 'key-b'] },
  ])(
    'accepts configured nonempty keys in $adminApiKeys',
    async ({ adminApiKeys, acceptedKeys }) => {
      const { app, handler } = buildApp(adminApiKeys)

      try {
        for (const apikey of acceptedKeys) {
          const response = await app.inject({ url: '/protected', headers: { apikey } })

          expect(response.statusCode).toBe(200)
          expect(response.json()).toEqual({ authenticated: true })
        }
        expect(handler).toHaveBeenCalledTimes(acceptedKeys.length)
      } finally {
        await app.close()
      }
    }
  )

  it('accepts both admin keys and scoped additional keys, but rejects unknown keys', async () => {
    const { app, handler } = buildApp('admin-key', 'scoped-key-a,scoped-key-b')

    try {
      for (const apikey of ['admin-key', 'scoped-key-a', 'scoped-key-b']) {
        const response = await app.inject({ url: '/protected', headers: { apikey } })
        expect(response.statusCode).toBe(200)
      }

      const rejected = await app.inject({
        url: '/protected',
        headers: { apikey: 'not-a-configured-key' },
      })
      expect(rejected.statusCode).toBe(401)
      expect(handler).toHaveBeenCalledTimes(3)
    } finally {
      await app.close()
    }
  })

  it('accepts scoped additional keys even when no admin keys are configured', async () => {
    const { app, handler } = buildApp('', 'scoped-key')

    try {
      const response = await app.inject({ url: '/protected', headers: { apikey: 'scoped-key' } })
      expect(response.statusCode).toBe(200)
      expect(handler).toHaveBeenCalledOnce()
    } finally {
      await app.close()
    }
  })
})
