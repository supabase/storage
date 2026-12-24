import { createHmac } from 'node:crypto'
import type { TenantWebhookConfig } from '@internal/database'
import { ERRORS } from '@internal/errors'

const STANDARD_WEBHOOK_SECRET_PREFIX = 'whsec_'

export interface StandardWebhookHeaders {
  'webhook-id': string
  'webhook-timestamp': string
  'webhook-signature': string
}

export interface StorageWebhookEnvelope {
  id: string
  type: string
  timestamp: string
  data: {
    bucket_id: string
    name: string
    version: string | null
    upload_type: string | null
    size: number | null
    mimetype: string | null
    etag: string | null
    owner: string | null
    action: string
    tenant_ref: string
    apply_time: number
  }
}

export function assertValidWebhookUrl(rawUrl: string): void {
  let parsed: URL
  try {
    parsed = new URL(rawUrl)
  } catch {
    throw ERRORS.InvalidParameter('webhook.url', {
      message: 'webhook.url must be a valid HTTP or HTTPS URL',
    })
  }

  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    throw ERRORS.InvalidParameter('webhook.url', {
      message: 'webhook.url must use http or https protocol',
    })
  }
}

function decodeWebhookSecret(secret: string): Buffer {
  if (secret.startsWith(STANDARD_WEBHOOK_SECRET_PREFIX)) {
    const decoded = Buffer.from(secret.slice(STANDARD_WEBHOOK_SECRET_PREFIX.length), 'base64')
    if (decoded.length === 0) {
      throw new Error('Invalid Standard Webhooks signing secret')
    }
    return decoded
  }

  if (!secret) {
    throw new Error('Webhook signing secret must not be empty')
  }

  return Buffer.from(secret, 'utf8')
}

export function toStandardWebhookId(jobId: string): string {
  return jobId.startsWith('msg_') ? jobId : `msg_${jobId}`
}

export function signStandardWebhook(
  secret: string,
  webhookId: string,
  timestampSeconds: string,
  body: string
): StandardWebhookHeaders {
  const key = decodeWebhookSecret(secret)
  const signature = createHmac('sha256', key)
    .update(`${webhookId}.${timestampSeconds}.${body}`)
    .digest('base64')

  return {
    'webhook-id': webhookId,
    'webhook-timestamp': timestampSeconds,
    'webhook-signature': `v1,${signature}`,
  }
}

export function normalizeStorageEventType(rawType: string): string {
  if (rawType.startsWith('ObjectCreated:')) {
    return 'v1.storage.object.created'
  }
  if (rawType.startsWith('ObjectRemoved:')) {
    return 'v1.storage.object.removed'
  }
  if (rawType.startsWith('ObjectPromoted:')) {
    return 'v1.storage.object.promoted'
  }
  const slug = rawType
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '.')
    .replace(/^\.+|\.+$/g, '')
  return `v1.storage.${slug || 'event'}`
}

export function matchesTenantWebhookFilter(
  config: TenantWebhookConfig,
  rawType: string,
  normalizedType: string,
  bucketId?: string,
  objectName?: string
): boolean {
  if (config.buckets && config.buckets.length > 0) {
    if (!bucketId || !config.buckets.includes(bucketId)) {
      return false
    }
  }

  if (config.prefixes && config.prefixes.length > 0) {
    if (!objectName || !config.prefixes.some((prefix) => objectName.startsWith(prefix))) {
      return false
    }
  }

  if (config.events && config.events.length > 0) {
    if (!config.events.includes(normalizedType) && !config.events.includes(rawType)) {
      return false
    }
  }

  return true
}

function readNumericSize(value: unknown): number | null {
  if (typeof value === 'number' && Number.isFinite(value)) {
    return value
  }
  if (typeof value === 'string' && value.trim().length > 0) {
    const parsed = Number(value)
    return Number.isFinite(parsed) ? parsed : null
  }
  return null
}

function readStringField(value: unknown): string | null {
  return typeof value === 'string' ? value : null
}

export function toStandardWebhookEnvelope(
  webhookId: string,
  sentAt: Date,
  tenantRef: string,
  event: {
    type: string
    applyTime: number
    payload: {
      bucketId: string
      name: string
      version?: string | null
      uploadType?: string
      owner?: string | null
      metadata?: Record<string, unknown> | null
    }
  }
): StorageWebhookEnvelope {
  const { payload } = event
  const metadata = payload.metadata ?? undefined

  return {
    id: webhookId,
    type: normalizeStorageEventType(event.type),
    timestamp: sentAt.toISOString(),
    data: {
      bucket_id: payload.bucketId,
      name: payload.name,
      version: payload.version ?? null,
      upload_type: payload.uploadType ?? null,
      size: readNumericSize(metadata?.size ?? metadata?.contentLength),
      mimetype: readStringField(metadata?.mimetype),
      etag: readStringField(metadata?.eTag ?? metadata?.etag),
      owner: payload.owner ?? null,
      action: event.type,
      tenant_ref: tenantRef,
      apply_time: event.applyTime,
    },
  }
}
