import { type Bucket, bucketSchema } from '@storage/schemas'
import fastify, { type FastifyInstance } from 'fastify'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { withFiniteAjv } from '../../finite'
import { authSchema } from '../../schemas/auth'
import { errorSchema } from '../../schemas/error'
import getAllBuckets from './getAllBuckets'
import getBucket from './getBucket'

const bucket: Required<Bucket> = {
  id: 'avatars',
  name: 'avatars',
  owner: 'owner-id',
  owner_id: 'owner-id',
  public: false,
  type: 'STANDARD',
  versioning_status: 'ENABLED',
  file_size_limit: null,
  allowed_mime_types: ['image/png'],
  created_at: '2026-08-18T00:00:00.000Z',
  updated_at: '2026-08-18T00:00:00.000Z',
}

describe('bucket responses', () => {
  let app: FastifyInstance

  beforeEach(async () => {
    app = fastify(withFiniteAjv({}))
    app.addSchema(authSchema)
    app.addSchema(errorSchema)
    app.addSchema(bucketSchema)
    app.decorateRequest('storage')
    app.addHook('preHandler', async (request) => {
      // The extra column must not reach the client.
      const row = { ...bucket, internal: 'hidden' }
      request.storage = {
        db: { hasMigration: vi.fn().mockResolvedValue(true) },
        findBucket: vi.fn().mockResolvedValue(row),
        listBuckets: vi.fn().mockResolvedValue([row]),
      } as never
    })
    app.register(getAllBuckets, { prefix: 'bucket' })
    app.register(getBucket, { prefix: 'bucket' })
    await app.ready()
  })

  afterEach(async () => {
    await app.close()
  })

  it('returns every documented field of one bucket', async () => {
    const response = await app.inject({
      method: 'GET',
      url: '/bucket/avatars',
      headers: { authorization: 'Bearer test' },
    })

    expect(response.statusCode).toBe(200)
    expect(response.json()).toEqual(bucket)
  })

  it('returns every documented field of each bucket in the list', async () => {
    const response = await app.inject({
      method: 'GET',
      url: '/bucket',
      headers: { authorization: 'Bearer test' },
    })

    expect(response.statusCode).toBe(200)
    expect(response.json()).toEqual([bucket])
  })
})
