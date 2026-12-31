import { createHmac, randomUUID } from 'node:crypto'
import { createServer } from 'node:http'
import type { AddressInfo } from 'node:net'
import {
  closeMultitenantPg,
  deleteTenantConfig,
  getTenantConfig,
  getTenantWebhook,
  multitenantPgExecutor,
} from '@internal/database'
import * as migrations from '@internal/database/migrations'
import { ObjectCreatedPostEvent, WebhookHandler } from '@storage/events'
import { getConfig, mergeConfig } from '../config'
import { adminApp } from './common'

describe('admin tenant webhook configuration and delivery', () => {
  const tenantId = `webhook-tenant-${randomUUID().slice(0, 8)}`
  const createdTenantIds: string[] = []

  beforeAll(async () => {
    await migrations.runMultitenantMigrations()
  })

  afterEach(async () => {
    for (const id of createdTenantIds.splice(0)) {
      deleteTenantConfig(id)
      await multitenantPgExecutor.query({
        text: 'DELETE FROM tenants WHERE id = $1',
        values: [id],
      })
    }
  })

  afterAll(async () => {
    await adminApp.close()
    await closeMultitenantPg()
  })

  it('stores encrypted webhook secret via admin API, masks secret when flag is disabled, and delivers signed events', async () => {
    const captured: Array<{
      body: string
      headers: Record<string, string | string[] | undefined>
    }> = []
    const server = createServer((req, res) => {
      let body = ''
      req.setEncoding('utf8')
      req.on('data', (chunk) => {
        body += chunk
      })
      req.on('end', () => {
        captured.push({ body, headers: req.headers })
        res.writeHead(204).end()
      })
    })
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))

    const webhookUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}/events`
    const rawSecret = Buffer.from('tenant-e2e-signing-secret-32byte')
    const signingSecret = `whsec_${rawSecret.toString('base64')}`

    try {
      createdTenantIds.push(tenantId)
      const createRes = await adminApp.inject({
        method: 'POST',
        url: `/tenants/${tenantId}`,
        headers: { apikey: process.env.ADMIN_API_KEYS! },
        payload: {
          anonKey: 'anon-key',
          databaseUrl: process.env.DATABASE_URL!,
          jwtSecret: 'jwt-secret-that-is-at-least-32-chars',
          serviceKey: 'service-key',
          webhook: {
            url: webhookUrl,
            secret: signingSecret,
            buckets: ['media'],
            prefixes: ['avatars/'],
            events: [ObjectCreatedPostEvent.eventType, 'v1.storage.object.created'],
          },
        },
      })
      expect(createRes.statusCode).toBe(201)

      // Secret is stored encrypted in the database
      const { rows } = await multitenantPgExecutor.query<{ webhook_secret: string | null }>({
        text: 'SELECT webhook_secret FROM tenants WHERE id = $1',
        values: [tenantId],
      })
      expect(rows[0].webhook_secret).toBeTruthy()
      expect(rows[0].webhook_secret).not.toBe(signingSecret)

      // GET omits secret unless ADMIN_RETURN_TENANT_SENSITIVE_DATA is true
      const getRes = await adminApp.inject({
        method: 'GET',
        url: `/tenants/${tenantId}`,
        headers: { apikey: process.env.ADMIN_API_KEYS! },
      })
      const { adminReturnTenantSensitiveData } = getConfig()
      expect(getRes.statusCode).toBe(200)
      expect(getRes.json().webhook).toEqual({
        url: webhookUrl,
        ...(adminReturnTenantSensitiveData ? { secret: signingSecret } : {}),
        hasSecret: true,
        buckets: ['media'],
        prefixes: ['avatars/'],
        events: [ObjectCreatedPostEvent.eventType, 'v1.storage.object.created'],
      })

      // PATCH rejects invalid webhook URL scheme
      const badPatch = await adminApp.inject({
        method: 'PATCH',
        url: `/tenants/${tenantId}`,
        headers: { apikey: process.env.ADMIN_API_KEYS! },
        payload: {
          webhook: {
            url: 'file:///etc/passwd',
          },
        },
      })
      expect(badPatch.statusCode).toBe(400)

      // Enable multitenant lookup to deliver a signed Standard Webhook
      mergeConfig({ isMultitenant: true })
      deleteTenantConfig(tenantId)
      await getTenantConfig(tenantId)
      const webhookCfg = await getTenantWebhook(tenantId)
      expect(webhookCfg?.secret).toBe(signingSecret)

      await new WebhookHandler().handle({
        queue: 'webhooks',
        message: {
          id: 'e2e-job-1',
          data: {
            region: 'local',
            tenant: { ref: tenantId, host: 'localhost' },
            event: {
              $version: 'v1',
              type: 'ObjectCreated:Post',
              region: 'local',
              applyTime: 1700000100,
              payload: {
                bucketId: 'media',
                name: 'avatars/user-1.png',
                version: 'v-123',
                uploadType: 'standard',
                owner: 'user-1',
                metadata: { size: 4096, mimetype: 'image/png', eTag: '"e2e-etag"' },
              },
            },
          },
          headers: {},
          timestamp: 0,
          attempt: 1,
        },
        signal: new AbortController().signal,
        heartbeat: async () => {},
      })

      expect(captured).toHaveLength(1)
      const { body, headers } = captured[0]
      const expectedSig = createHmac('sha256', rawSecret)
        .update(`${headers['webhook-id']}.${headers['webhook-timestamp']}.${body}`)
        .digest('base64')
      expect(headers['webhook-signature']).toBe(`v1,${expectedSig}`)
      expect(JSON.parse(body)).toMatchObject({
        id: 'msg_e2e-job-1',
        type: 'v1.storage.object.created',
        data: {
          bucket_id: 'media',
          name: 'avatars/user-1.png',
          version: 'v-123',
          upload_type: 'standard',
          size: 4096,
          mimetype: 'image/png',
          etag: '"e2e-etag"',
          owner: 'user-1',
        },
      })

      // PATCH webhook: null clears webhook settings
      mergeConfig({ isMultitenant: false })
      const clearRes = await adminApp.inject({
        method: 'PATCH',
        url: `/tenants/${tenantId}`,
        headers: { apikey: process.env.ADMIN_API_KEYS! },
        payload: { webhook: null },
      })
      expect(clearRes.statusCode).toBe(204)

      const afterClear = await adminApp.inject({
        method: 'GET',
        url: `/tenants/${tenantId}`,
        headers: { apikey: process.env.ADMIN_API_KEYS! },
      })
      expect(afterClear.statusCode).toBe(200)
      expect(afterClear.json().webhook).toBeUndefined()
    } finally {
      mergeConfig({ isMultitenant: false })
      server.closeAllConnections()
      await new Promise<void>((resolve) => server.close(() => resolve()))
    }
  })
})
