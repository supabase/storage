import { ErrorCode } from '@internal/errors'
import fastify from 'fastify'
import { onTestFinished, vi } from 'vitest'
import { setErrorHandler } from '../../error-handler'
import { withFiniteAjv } from '../../finite'
import { authSchema } from '../../schemas/auth'
import { errorSchema } from '../../schemas/error'
import listObjects from './listObjects'

const searchRows = [
  {
    name: 'nested',
    id: null,
    updated_at: null,
    created_at: null,
    last_accessed_at: null,
    metadata: null,
  },
  {
    name: 'photo.png',
    id: 'eaa8bdb5-2e00-4767-b5a9-d2502efe2196',
    updated_at: new Date('2024-01-02T00:00:00.000Z'),
    created_at: new Date('2024-01-02T00:00:00.000Z'),
    last_accessed_at: new Date('2024-01-03T00:00:00.000Z'),
    metadata: {
      eTag: '"abc123"',
      size: 1234,
      mimetype: 'image/png',
      cacheControl: 'max-age=3600',
    },
    version: 'v1',
    archived_at: null,
    is_delete_marker: false,
    is_versioned: true,
  },
]

async function createApp({ hasVersioningMigration = true } = {}) {
  const searchObjects = vi.fn().mockResolvedValue(searchRows)
  const hasMigration = vi.fn().mockResolvedValue(hasVersioningMigration)
  const app = fastify(withFiniteAjv({}))
  onTestFinished(() => app.close())

  app.addSchema(authSchema)
  app.addSchema(errorSchema)
  setErrorHandler(app)
  app.decorateRequest('storage')
  app.addHook('preHandler', async (request) => {
    request.storage = {
      db: { hasMigration },
      from: () => ({ searchObjects }),
    } as never
  })
  app.register(listObjects)
  await app.ready()

  return { app, searchObjects, hasMigration }
}

const headers = { authorization: 'Bearer route-test' }

describe('listObjects route serialization', () => {
  it('serializes folder and object entries with JSON content-type', async () => {
    const { app, searchObjects } = await createApp()

    const response = await app.inject({
      method: 'POST',
      url: '/list/avatars',
      headers,
      payload: { prefix: 'folder/' },
    })

    expect(response.statusCode).toBe(200)
    expect(response.headers['content-type']).toBe('application/json; charset=utf-8')
    expect(response.json()).toEqual(JSON.parse(JSON.stringify(searchRows)))
    expect(searchObjects).toHaveBeenCalledOnce()
  })

  it('keeps error responses on the shared error schema contract', async () => {
    const { app, searchObjects } = await createApp({ hasVersioningMigration: false })

    const response = await app.inject({
      method: 'POST',
      url: '/list/avatars',
      headers,
      payload: { prefix: '', noncurrentVersions: 'include' },
    })

    expect(response.statusCode).toBe(400)
    expect(response.headers['content-type']).toBe('application/json; charset=utf-8')
    expect(response.json()).toEqual({
      statusCode: '409',
      error: 'FeatureNotEnabled',
      code: ErrorCode.FeatureNotEnabled,
      message: expect.any(String),
    })
    expect(searchObjects).not.toHaveBeenCalled()
  })
})
