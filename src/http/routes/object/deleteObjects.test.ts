import { bucketSchema } from '@storage/schemas'
import fastify from 'fastify'
import { expect, it, onTestFinished, vi } from 'vitest'
import { withFiniteAjv } from '../../finite'
import { authSchema } from '../../schemas/auth'
import { errorSchema } from '../../schemas/error'
import deleteObjects from './deleteObjects'

it('returns the documented fields of each deleted object', async () => {
  const deleted = {
    name: 'folder/cat.png',
    bucket_id: 'avatars',
    owner: 'owner-id',
    owner_id: 'owner-id',
    version: 'v1',
    id: 'eaa8bdb5-2e00-4767-b5a9-d2502efe2196',
    updated_at: '2026-08-18T00:00:00.000Z',
    created_at: '2026-08-18T00:00:00.000Z',
    last_accessed_at: null,
    metadata: { size: 1234 },
    user_metadata: null,
    archived_at: null,
    is_delete_marker: false,
    is_versioned: true,
    buckets: { id: 'avatars', name: 'avatars', file_size_limit: null },
  }
  const app = fastify(withFiniteAjv({}))
  onTestFinished(() => app.close())
  app.addSchema(authSchema)
  app.addSchema(errorSchema)
  // The app shares this schema, so the response schema of this route must not add it again.
  app.addSchema(bucketSchema)
  app.decorateRequest('storage')
  app.addHook('preHandler', async (request) => {
    request.storage = {
      from: () => ({ deleteObjects: vi.fn().mockResolvedValue([{ ...deleted, internal: 'x' }]) }),
    } as never
  })
  app.register(deleteObjects)

  const response = await app.inject({
    method: 'DELETE',
    url: '/avatars',
    headers: { authorization: 'Bearer test' },
    payload: { prefixes: ['folder/cat.png'] },
  })

  expect(response.json()).toEqual([deleted])
  expect(response.statusCode).toBe(200)
})
