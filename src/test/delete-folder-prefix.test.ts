import { signJWT } from '@internal/auth'
import { getPostgresConnection, getServiceKeyUser } from '@internal/database'
import { StoragePgDB } from '@storage/database'
import { ObjectAdminDeleteByPrefixHandler } from '@storage/events'
import { randomUUID } from 'crypto'
import { FastifyInstance } from 'fastify'
import { Pool } from 'pg'
import app from '../app'
import { getConfig } from '../config'

const serviceKey = process.env.SERVICE_KEY || ''
const { databaseURL, jwtSecret, tenantId } = getConfig()

let appInstance: FastifyInstance
let adminDb: StoragePgDB
let superPool: Pool

beforeAll(async () => {
  superPool = new Pool({ connectionString: databaseURL })
  const serviceKeyUser = await getServiceKeyUser(tenantId)
  const pg = await getPostgresConnection({
    superUser: serviceKeyUser,
    user: serviceKeyUser,
    tenantId,
    host: 'localhost',
  })

  adminDb = new StoragePgDB(pg, {
    host: 'localhost',
    tenantId,
  })
})

beforeEach(() => {
  appInstance = app()
})

afterEach(async () => {
  await appInstance.close()
})

afterAll(async () => {
  adminDb.destroyConnection()
  await superPool.end()
})

async function createBucket(id: string) {
  const res = await appInstance.inject({
    method: 'POST',
    url: '/bucket',
    headers: { authorization: `Bearer ${serviceKey}` },
    payload: { id, name: id, public: false },
  })
  expect(res.statusCode).toBe(200)
}

async function uploadObject(bucketId: string, name: string, token = serviceKey) {
  const res = await appInstance.inject({
    method: 'POST',
    url: `/object/${bucketId}/${name}`,
    headers: {
      authorization: `Bearer ${token}`,
      'content-type': 'text/plain',
    },
    payload: Buffer.from(`content:${name}`),
  })
  expect(res.statusCode).toBe(200)
}

async function listAllNames(bucketId: string): Promise<string[]> {
  const rows = await adminDb.listObjects(bucketId, 'name', 100)
  return rows.map((row) => row.name)
}

async function removeBucketWithObjects(bucketId: string) {
  const names = await listAllNames(bucketId)
  if (names.length > 0) {
    await adminDb.deleteObjects(bucketId, names, 'name')
  }
  await adminDb.deleteBucket(bucketId).catch(() => {})
}

describe('recursive folder deletion and prefix empty', () => {
  test('DELETE /object/:bucketName with recursive: true removes folder subtree without sibling collisions', async () => {
    const bucketId = `delete-recursive-${randomUUID()}`
    try {
      await createBucket(bucketId)
      await uploadObject(bucketId, 'folder/a.txt')
      await uploadObject(bucketId, 'folder/nested/b.txt')
      await uploadObject(bucketId, 'folder-2/sibling.txt')
      await uploadObject(bucketId, 'root.txt')

      // Without recursive, passing folder name leaves objects untouched
      const nonRecursiveRes = await appInstance.inject({
        method: 'DELETE',
        url: `/object/${bucketId}`,
        headers: { authorization: `Bearer ${serviceKey}` },
        payload: { prefixes: ['folder'] },
      })
      expect(nonRecursiveRes.statusCode).toBe(200)
      expect(nonRecursiveRes.json()).toEqual([])
      expect(await listAllNames(bucketId)).toHaveLength(4)

      // With recursive: true, folder subtree is deleted while sibling folder-2 and root remain
      const recursiveRes = await appInstance.inject({
        method: 'DELETE',
        url: `/object/${bucketId}`,
        headers: { authorization: `Bearer ${serviceKey}` },
        payload: { prefixes: ['folder'], recursive: true },
      })
      expect(recursiveRes.statusCode).toBe(200)
      const deletedNames = (recursiveRes.json() as Array<{ name: string }>).map((o) => o.name)
      expect(deletedNames.sort()).toEqual(['folder/a.txt', 'folder/nested/b.txt'])

      expect(await listAllNames(bucketId)).toEqual(['folder-2/sibling.txt', 'root.txt'])

      // Deleted file content is gone from backend
      const downloadDeleted = await appInstance.inject({
        method: 'GET',
        url: `/object/${bucketId}/folder/a.txt`,
        headers: { authorization: `Bearer ${serviceKey}` },
      })
      expect(downloadDeleted.statusCode).toBe(400)

      // Sibling file content remains readable
      const downloadSibling = await appInstance.inject({
        method: 'GET',
        url: `/object/${bucketId}/folder-2/sibling.txt`,
        headers: { authorization: `Bearer ${serviceKey}` },
      })
      expect(downloadSibling.statusCode).toBe(200)
    } finally {
      await removeBucketWithObjects(bucketId)
    }
  })

  test('DELETE /object/:bucketName with recursive: true enforces per-user RLS on expanded objects', async () => {
    const bucketId = `delete-recursive-rls-${randomUUID()}`
    const user1Id = randomUUID()
    const user2Id = randomUUID()
    const policyPrefix = `p_${randomUUID().replace(/-/g, '').slice(0, 12)}`

    const user1Jwt = await signJWT({ sub: user1Id, role: 'authenticated' }, jwtSecret, '1h')
    const user2Jwt = await signJWT({ sub: user2Id, role: 'authenticated' }, jwtSecret, '1h')

    await superPool.query(
      `INSERT INTO auth.users (instance_id, id, aud, role, email)
       VALUES ($1, $2, 'authenticated', 'authenticated', $3),
              ($1, $4, 'authenticated', 'authenticated', $5)`,
      [
        '00000000-0000-0000-0000-000000000000',
        user1Id,
        `${user1Id}@test.local`,
        user2Id,
        `${user2Id}@test.local`,
      ]
    )

    try {
      await createBucket(bucketId)

      await superPool.query(`
        CREATE POLICY "${policyPrefix}_select" ON storage.objects
          FOR SELECT TO authenticated
          USING (bucket_id = '${bucketId}');
        CREATE POLICY "${policyPrefix}_insert" ON storage.objects
          FOR INSERT TO authenticated
          WITH CHECK (bucket_id = '${bucketId}');
        CREATE POLICY "${policyPrefix}_delete" ON storage.objects
          FOR DELETE TO authenticated
          USING (bucket_id = '${bucketId}' AND owner = auth.uid());
      `)

      await uploadObject(bucketId, 'shared/user1.txt', user1Jwt)
      await uploadObject(bucketId, 'shared/user2.txt', user2Jwt)

      const res = await appInstance.inject({
        method: 'DELETE',
        url: `/object/${bucketId}`,
        headers: { authorization: `Bearer ${user1Jwt}` },
        payload: { prefixes: ['shared'], recursive: true },
      })

      expect(res.statusCode).toBe(200)
      const deletedNames = (res.json() as Array<{ name: string }>).map((o) => o.name)
      expect(deletedNames).toEqual(['shared/user1.txt'])

      // User 2's file in the same folder remains untouched
      expect(await listAllNames(bucketId)).toEqual(['shared/user2.txt'])
    } finally {
      await superPool.query(`
        DROP POLICY IF EXISTS "${policyPrefix}_select" ON storage.objects;
        DROP POLICY IF EXISTS "${policyPrefix}_insert" ON storage.objects;
        DROP POLICY IF EXISTS "${policyPrefix}_delete" ON storage.objects;
      `)
      await removeBucketWithObjects(bucketId)
      await superPool.query('DELETE FROM auth.users WHERE id = ANY($1::uuid[])', [
        [user1Id, user2Id],
      ])
    }
  })

  test('POST /bucket/:bucketId/empty with prefix deletes only matching prefix asynchronously', async () => {
    const bucketId = `empty-prefix-${randomUUID()}`
    try {
      await createBucket(bucketId)
      await uploadObject(bucketId, 'logs/2026/jan.txt')
      await uploadObject(bucketId, 'logs/2026/feb.txt')
      await uploadObject(bucketId, 'logs-archive/keep.txt')

      const res = await appInstance.inject({
        method: 'POST',
        url: `/bucket/${bucketId}/empty`,
        headers: { authorization: `Bearer ${serviceKey}` },
        payload: { prefix: 'logs/2026' },
      })
      expect(res.statusCode).toBe(200)
      expect(res.json()).toEqual({
        message: 'Empty bucket has been queued. Completion may take up to an hour.',
      })

      // Ensure the queued prefix deletion worker ran (or process job directly if queue is lazy)
      const remaining = await listAllNames(bucketId)
      if (remaining.includes('logs/2026/jan.txt')) {
        await new ObjectAdminDeleteByPrefixHandler().handle({
          queue: 'object-admin-delete-by-prefix',
          message: {
            id: 'manual-flush',
            data: {
              before: new Date().toISOString(),
              bucketId,
              prefix: 'logs/2026',
              tenant: { ref: tenantId, host: 'localhost' },
              reqId: 'test',
              sbReqId: 'test',
              region: 'local',
            },
            headers: {},
            timestamp: 0,
            attempt: 1,
          },
          signal: new AbortController().signal,
          heartbeat: async () => {},
        })
      }

      expect(await listAllNames(bucketId)).toEqual(['logs-archive/keep.txt'])
    } finally {
      await removeBucketWithObjects(bucketId)
    }
  })

  test('prefix range predicates stay leakproof and push into indexes under active RLS', async () => {
    const bucketId = `delete-rls-plan-${randomUUID()}`
    const policyName = `p_plan_${randomUUID().replace(/-/g, '').slice(0, 12)}`

    try {
      await createBucket(bucketId)

      await superPool.query(
        `INSERT INTO storage.objects (bucket_id, name, version)
         SELECT $1,
                CASE WHEN i <= 2 THEN 'target/item-' || i || '.txt'
                     ELSE 'other/item-' || i || '.txt'
                END,
                gen_random_uuid()::text
         FROM generate_series(1, 2002) AS s(i)`,
        [bucketId]
      )
      await superPool.query('ANALYZE storage.objects')
      await superPool.query(
        `CREATE POLICY "${policyName}" ON storage.objects
           FOR SELECT TO authenticated
           USING (bucket_id = '${bucketId}')`
      )

      const client = await superPool.connect()
      try {
        await client.query('BEGIN')
        await client.query('SET LOCAL ROLE authenticated')
        const explainRes = await client.query<{
          'QUERY PLAN': Array<{ Plan: Record<string, unknown> }>
        }>(
          `EXPLAIN (ANALYZE, FORMAT JSON)
           SELECT name
           FROM storage.objects
           WHERE bucket_id = $1
             AND (name COLLATE "C" >= $2 AND name COLLATE "C" < $4 AND (name COLLATE "C" = $2 OR name COLLATE "C" >= $3))
             AND archived_at IS NULL
             AND NOT is_delete_marker
           ORDER BY name COLLATE "C"
           LIMIT $5`,
          [bucketId, 'target', 'target/', 'target0', 1001]
        )
        await client.query('ROLLBACK')

        const planJson = JSON.stringify(explainRes.rows[0]['QUERY PLAN'])
        expect(planJson).toContain('Index')
        expect(planJson).not.toContain('Seq Scan')

        const indexConds: string[] = []
        const collectIndexConds = (node: Record<string, unknown>) => {
          if (typeof node['Index Cond'] === 'string') {
            indexConds.push(node['Index Cond'])
          }
          if (Array.isArray(node.Plans)) {
            for (const child of node.Plans) {
              if (child && typeof child === 'object') {
                collectIndexConds(child as Record<string, unknown>)
              }
            }
          }
        }
        collectIndexConds(explainRes.rows[0]['QUERY PLAN'][0].Plan)
        const combinedIndexCond = indexConds.join(' ')
        expect(combinedIndexCond).toContain(">= 'target'")
        expect(combinedIndexCond).toContain("< 'target0'")
      } finally {
        client.release()
      }
    } finally {
      await superPool.query(`DROP POLICY IF EXISTS "${policyName}" ON storage.objects`)
      await superPool
        .query(
          `
        SELECT set_config('storage.allow_delete_query', 'true', true);
        DELETE FROM storage.objects WHERE bucket_id = $1;
        DELETE FROM storage.buckets WHERE id = $1;
      `,
          [bucketId]
        )
        .catch(async () => {
          await removeBucketWithObjects(bucketId)
        })
    }
  })
})
