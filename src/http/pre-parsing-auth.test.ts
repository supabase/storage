import { signJWT } from '@internal/auth'
import { ErrorCode } from '@internal/errors'
import { Hash } from '@smithy/hash-node'
import { HttpRequest } from '@smithy/protocol-http'
import { SignatureV4 } from '@smithy/signature-v4'
import Fastify from 'fastify'
import { vi } from 'vitest'
import { withFiniteAjv } from './finite'
import iceberg from './routes/iceberg'
import vector from './routes/vector'
import { errorSchema } from './schemas/error'

vi.mock('../config', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../config')>()
  const config = {
    ...actual.getConfig(),
    isMultitenant: false,
    vectorEnabled: true,
    icebergEnabled: true,
    dbServiceRole: 'service_role',
    anonKeyAsync: Promise.resolve('anon-key'),
    storageS3Region: 'us-east-1',
    s3ProtocolPrefix: '',
    storagePublicUrl: undefined,
  }
  return { ...actual, getConfig: () => config }
})

vi.mock('@internal/database', () => ({
  getJwtSecret: async () => ({ secret: jwtSecret, jwks: null }),
}))
vi.mock('./plugins/db', () => ({ db: async () => {}, dbSuperUser: async () => {} }))
vi.mock('./plugins/storage', () => ({ storage: async () => {} }))
vi.mock('./plugins/vector', () => ({ s3vector: async () => {} }))
vi.mock('./plugins/iceberg', () => ({ icebergRestCatalog: async () => {} }))

const jwtSecret = 'pre-parsing-test-secret-0123456789abcdef'
const tenantId = 'tenant-ref'

describe('authorization before body parsing', () => {
  const app = Fastify(withFiniteAjv({}))
  const queryVectors = vi.fn().mockResolvedValue({ vectors: [] })
  const updateTable = vi.fn().mockResolvedValue({})

  beforeAll(async () => {
    app.addSchema(errorSchema)
    app.decorateRequest('tenantId', tenantId)
    app.addHook('preHandler', async (request) => {
      Object.assign(request, { s3Vector: { queryVectors }, icebergCatalog: { updateTable } })
    })
    app.register(vector, { prefix: '/vector' })
    app.register(iceberg, { prefix: '/iceberg' })
    await app.ready()
  })

  afterAll(() => app.close())

  async function commitTable(role: string, payload: string) {
    const token = await signJWT({ role }, jwtSecret, 60)
    return app.inject({
      method: 'POST',
      url: '/iceberg/v1/warehouse/namespaces/ns/tables/events',
      headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
      payload,
    })
  }

  it('passes the SigV4 replay stream through JWT auth to QueryVectors', async () => {
    const url = '/vector/QueryVectors'
    const input = {
      vectorBucketName: 'bucket',
      indexName: 'index',
      queryVector: { float32: [1, 2] },
      topK: 1,
      filter: { active: true },
    }
    const body = JSON.stringify(input)
    const signer = new SignatureV4({
      credentials: {
        accessKeyId: tenantId,
        secretAccessKey: 'anon-key',
        sessionToken: await signJWT({ role: 'service_role' }, jwtSecret, 60),
      },
      region: 'us-east-1',
      service: 's3vectors',
      sha256: Hash.bind(null, 'sha256'),
      // Omit the checksum header so Storage has to hash and replay the body.
      applyChecksum: false,
    })
    const { headers } = await signer.sign(
      new HttpRequest({
        method: 'POST',
        hostname: 'storage.test',
        path: url,
        headers: { host: 'storage.test', 'content-type': 'application/json' },
        body,
      })
    )

    expect(headers['x-amz-content-sha256']).toBeUndefined()
    const response = await app.inject({ method: 'POST', url, headers, payload: body })

    expect(response.statusCode, response.body).toBe(200)
    expect(queryVectors).toHaveBeenCalledWith(expect.objectContaining(input))
  })

  it('returns an Iceberg access error before parsing a malformed commit', async () => {
    const response = await commitTable('anon', '{not-valid-json')

    expect(response.statusCode).toBe(403)
    expect(response.json()).toEqual({
      error: { code: 403, type: ErrorCode.AccessDenied, message: 'Access denied: Invalid role' },
    })
    expect(updateTable).not.toHaveBeenCalled()
  })

  it('preserves a snapshot ID above Number.MAX_SAFE_INTEGER in an authorized Iceberg commit', async () => {
    const snapshotId = '9007199254740993'
    const payload = JSON.stringify({
      requirements: [],
      updates: [
        {
          action: 'set-snapshot-ref',
          'ref-name': 'main',
          type: 'branch',
          'snapshot-id': JSON.rawJSON(snapshotId),
        },
      ],
    })
    const response = await commitTable('service_role', payload)

    expect(response.statusCode, response.body).toBe(200)
    expect(updateTable).toHaveBeenCalledTimes(1)
    expect(String(updateTable.mock.calls[0][0].updates[0]['snapshot-id'])).toBe(snapshotId)
  })
})
