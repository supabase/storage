import { createHmac } from 'node:crypto'
import { describe, expect, it } from 'vitest'
import {
  assertValidWebhookUrl,
  matchesTenantWebhookFilter,
  normalizeStorageEventType,
  signStandardWebhook,
  toStandardWebhookEnvelope,
  toStandardWebhookId,
} from './standard-webhook'

describe('standard-webhook', () => {
  it('signs Standard Webhooks payloads with whsec_ base64 secrets', () => {
    const rawSecret = Buffer.from('super-secret-signing-material-32b')
    const secret = `whsec_${rawSecret.toString('base64')}`
    const body = '{"hello":"world"}'
    const headers = signStandardWebhook(secret, 'msg_123', '1700000000', body)

    const expectedSig = createHmac('sha256', rawSecret)
      .update('msg_123.1700000000.{"hello":"world"}')
      .digest('base64')

    expect(headers).toEqual({
      'webhook-id': 'msg_123',
      'webhook-timestamp': '1700000000',
      'webhook-signature': `v1,${expectedSig}`,
    })
  })

  it('normalizes ObjectCreated and ObjectRemoved event types and payloads', () => {
    const envelope = toStandardWebhookEnvelope(
      toStandardWebhookId('job-99'),
      new Date('2026-12-18T10:00:00.000Z'),
      'proj-ref',
      {
        type: 'ObjectCreated:Post',
        applyTime: 1700000000,
        payload: {
          bucketId: 'uploads',
          name: 'avatars/me.png',
          version: 'ver-1',
          uploadType: 'standard',
          owner: 'user-123',
          metadata: {
            size: 2048,
            mimetype: 'image/png',
            eTag: '"abc"',
          },
        },
      }
    )

    expect(envelope).toEqual({
      id: 'msg_job-99',
      type: 'v1.storage.object.created',
      timestamp: '2026-12-18T10:00:00.000Z',
      data: {
        bucket_id: 'uploads',
        name: 'avatars/me.png',
        version: 'ver-1',
        upload_type: 'standard',
        size: 2048,
        mimetype: 'image/png',
        etag: '"abc"',
        owner: 'user-123',
        action: 'ObjectCreated:Post',
        tenant_ref: 'proj-ref',
        apply_time: 1700000000,
      },
    })

    expect(normalizeStorageEventType('ObjectRemoved:Delete')).toBe('v1.storage.object.removed')
  })

  it('filters tenant webhooks by bucket, prefix, and event type', () => {
    const config = {
      url: 'https://example.com/hook',
      buckets: ['uploads'],
      prefixes: ['public/'],
      events: ['v1.storage.object.created'],
    }

    expect(
      matchesTenantWebhookFilter(
        config,
        'ObjectCreated:Post',
        'v1.storage.object.created',
        'uploads',
        'public/avatar.png'
      )
    ).toBe(true)

    expect(
      matchesTenantWebhookFilter(
        config,
        'ObjectCreated:Post',
        'v1.storage.object.created',
        'private',
        'public/avatar.png'
      )
    ).toBe(false)

    expect(
      matchesTenantWebhookFilter(
        config,
        'ObjectCreated:Post',
        'v1.storage.object.created',
        'uploads',
        'internal/avatar.png'
      )
    ).toBe(false)

    expect(
      matchesTenantWebhookFilter(
        config,
        'ObjectRemoved:Delete',
        'v1.storage.object.removed',
        'uploads',
        'public/avatar.png'
      )
    ).toBe(false)
  })

  it('accepts http/https URLs and rejects invalid or non-HTTP schemes', () => {
    expect(() => assertValidWebhookUrl('https://app.example.com/hook')).not.toThrow()
    expect(() => assertValidWebhookUrl('http://127.0.0.1:4000/hook')).not.toThrow()
    expect(() => assertValidWebhookUrl('not-a-url')).toThrow()
    expect(() => assertValidWebhookUrl('file:///etc/passwd')).toThrow()
  })
})
